#!/usr/bin/env python3
"""Tests for queue/jobs.py: start, states (running, done, failed, stopped, lost), one running job per name, stop reaching only the
command's main process, stop_all reaching every process the command started (also after it ended) and nothing once its pid is
another process's, a job outliving its caller, pruning, the wake file a job leaves when it ends, the command line. Everything runs in a temporary dir."""
import json
import os
import shutil
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import jobs as J  # noqa: E402
import proto as P  # noqa: E402

CLI = [sys.executable, os.path.join(HERE, "jobs.py")]


def expired_pids():
    previous = [os.getpid(), J.ticks(os.getpid()) + 1]
    return dict(main=previous, wrapper=previous)


def wait_state(d, jid, want, t=10):
    t0 = time.time()
    while time.time() - t0 < t:
        j = J.get(d, jid)
        if j and j["state"] == want:
            return j
        time.sleep(0.05)
    raise AssertionError(f"job {jid} not {want}: {J.get(d, jid)}")


class Jobs(unittest.TestCase):
    def test_transfer_history_only_blocks_its_original_placement(self):
        job = dict(name="relay_stage:k", step="relay_stage", key="k", to="one", claim_token="a")
        leases = {"k": dict(assigned="one", token="a")}
        for state in ("failed", "lost", "stopped"):
            rows = [dict(job, state=state)]
            self.assertEqual(J.current(rows, claim=leases.get), [] if state == "lost" else rows)
            for old in (None, dict(assigned="one", token="b"), dict(assigned="two", token="a")):
                self.assertEqual(J.current(rows, claim=lambda _: old), [])
        live = dict(job, state="running")
        self.assertEqual(J.current([live], claim=lambda _: None), [live])
        self.assertEqual(J.current([*rows, dict(job, state="done")], claim=leases.get), [])

    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="test_jobs_")
        self.pids = []

    def tearDown(self):
        for j in J.jobs(self.d):
            pids = J.read_json(J.path(self.d, j["id"], "pid")) or {}
            for k in ("main", "wrapper"):
                if J.alive(pids.get(k)):
                    try:
                        os.killpg(pids[k][0], signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass
        shutil.rmtree(self.d, ignore_errors=True)

    def test_done_failed_log_and_meta(self):
        a = J.start(self.d, "fetch:k1", shlex.join(["python3", "-c", "print('out'); print('err')"]), step="relay_fetch", key="k1")
        b = J.start(self.d, "other", "exit 3")
        self.assertEqual((a, b), (1, 2))
        ja, jb = wait_state(self.d, a, "done"), wait_state(self.d, b, "failed")
        self.assertEqual((ja["rc"], ja["step"], ja["key"], jb["rc"]), (0, "relay_fetch", "k1", 3))
        self.assertIsNotNone(ja["ended"])
        self.assertEqual(J.tail(self.d, a), "out\nerr\n")
        self.assertEqual(sorted(os.listdir(self.d)), sorted([P.JOB_LOCK, P.JOB_NEXT] + [f"{i}{F}" for i in (1, 2) for F in (".json", ".pid", ".log", ".rc")]))

    def test_transfer_identity(self):
        secret = "canary-private-654"
        script = os.path.join(self.d, "probe.py")
        with open(script, "w") as f:
            f.write(f"""import os, sys, json
sys.path.insert(0, {HERE!r})
import jobs
d = os.path.dirname(__file__)
cmd = 'exec python3 ' + __file__
a = [d, 'relay_stage', 'site', 'key', cmd, None]
meta = jobs.transfer_record(*a)
assert meta['claim_token'] not in str(sys.argv) + str(os.environ)
for i, bad in [(1, 'relay_fetch'), (2, 'wrong'), (3, 'other'), (4, cmd+' extra'), (5, 'partial')]:
    attempt = a.copy()
    attempt[i] = bad
    try: jobs.transfer_record(*attempt)
    except RuntimeError: continue
    raise AssertionError
orig = os.environ['TASKQ_XFER']
path, started = json.loads(orig)
for target in [(path, started-1), (path+'other', started)]:
    os.environ['TASKQ_XFER'] = json.dumps(target)
    try: jobs.transfer_record(*a)
    except RuntimeError: continue
    raise AssertionError
os.environ['TASKQ_XFER'] = orig
jobs.write_json(jobs.path(d, meta['id'], 'meta'), dict(meta, claim_token='replacement'))
try: jobs.transfer_record(*a)
except RuntimeError: print('change refused')
else: raise AssertionError
""")
        cmd = "exec python3 " + script
        jid = J.start(self.d, "relay_stage:key", cmd, step="relay_stage", to="site", key="key", claim_token=secret)
        j = wait_state(self.d, jid, "done")
        self.assertEqual(os.stat(J.path(self.d, jid, "meta")).st_mode & 0o777, 0o600)
        self.assertEqual(J.tail(self.d, jid), "change refused\n")
        self.assertNotIn(secret, j["cmd"])
        with self.assertRaises(RuntimeError):
            J.transfer_record(self.d, "relay_stage", "site", "key", cmd, None)
        J.write_json(J.path(self.d, jid, "meta"), dict(j, cmd="stage --token "+secret, claim_token=secret))
        with open(J.path(self.d, jid, "log"), "a") as f:
            f.write(f"stage --token {secret}\n{secret}\n")
        self.assertNotIn(secret, J.tail(self.d, jid))
        self.assertNotIn(secret, subprocess.check_output([*CLI, "list", self.d, "--json"], text=True))
        subprocess.run([*CLI, "_run", self.d, str(jid), json.dumps(J._source(self.d, jid))], check=True)
        self.assertEqual(J.get(self.d, jid)["rc"], 0)

    def test_stop_before_pid_publication(self):
        for jid, stop in enumerate((J.stop, J.stop_all), start=1):
            flag = os.path.join(self.d, "unexpected")
            J.write_json(J.path(self.d, jid, "meta"), dict(id=jid, name="pending", started=time.time(), cmd=f"touch {flag}"))
            self.assertIsNotNone(stop(self.d, jid))
            subprocess.run([*CLI, "_run", self.d, str(jid), json.dumps(J._source(self.d, jid))], check=True)
            self.assertIsNone(wait_state(self.d, jid, "stopped")["pid"])
            self.assertFalse(os.path.exists(flag))

    def test_no_untracked_job_if_pid_publication_fails(self):
        flag = os.path.join(self.d, "unexpected")
        J.write_json(J.path(self.d, 1, "meta"), dict(id=1, name="pending", started=time.time(), cmd=f"touch {flag}"))
        os.mkdir(J.path(self.d, 1, "pid"))  # publication fails after process creation
        subprocess.run([*CLI, "_run", self.d, "1", json.dumps(J._source(self.d, 1))], check=True)
        self.assertEqual(wait_state(self.d, 1, "failed")["rc"], 127)
        self.assertFalse(os.path.exists(flag))

    def test_one_running_per_name_and_stop(self):
        a = J.start(self.d, "w1", "trap 'echo term; exit 0' TERM; sleep 30 & wait")
        self.assertEqual(J.get(self.d, a)["state"], "running")
        with self.assertRaises(J.Busy):
            J.start(self.d, "w1", "true")
        b = J.start(self.d, "w2", "sleep 30")
        self.assertEqual(J.stop(self.d, "w1")["id"], a)
        j = wait_state(self.d, a, "stopped")
        self.assertEqual(j["rc"], 0)
        self.assertIn("term", J.tail(self.d, a))
        self.assertEqual(J.get(self.d, b)["state"], "running")
        self.assertEqual(J.start(self.d, "w1", "true"), b + 1)
        self.assertIsNone(J.stop(self.d, "nothing"))
        J.stop(self.d, str(b), "KILL")
        self.assertEqual(wait_state(self.d, b, "stopped")["rc"], 128 + signal.SIGKILL)

    def test_stop_reaches_only_the_main_process(self):
        flag = os.path.join(self.d, "child_alive")
        a = J.start(self.d, "w", f"(trap '' TERM; sleep 2; touch {flag}) & trap 'exit 0' TERM; sleep 30 & wait")
        time.sleep(0.3)
        J.stop(self.d, "w")
        wait_state(self.d, a, "stopped")
        t0 = time.time()
        while not os.path.exists(flag) and time.time() - t0 < 6:
            time.sleep(0.1)
        self.assertTrue(os.path.exists(flag))

    def test_stop_all_reaches_the_whole_group(self):
        a = J.start(self.d, "t", "(trap '' TERM; sleep 30) & sleep 30 & wait")
        time.sleep(0.3)
        main = J.read_json(J.path(self.d, a, "pid"))["main"][0]
        self.assertEqual(len(J.group(main)), 3)
        old, J.STOP_WAIT = J.STOP_WAIT, 1
        try:
            j, pids, left = J.stop_all(self.d, str(a))
        finally:
            J.STOP_WAIT = old
        self.assertEqual((j["id"], len(pids), len(left)), (a, 3, 1))
        self.assertEqual(wait_state(self.d, a, "stopped")["rc"], 128 + signal.SIGTERM)
        t0 = time.time()
        while J.group(main) and time.time() - t0 < 5:
            time.sleep(0.05)
        self.assertEqual(J.group(main), [])
        self.assertIsNone(J.stop_all(self.d, str(a)))

    def test_stop_all_after_the_main_process_ended(self):
        a = J.start(self.d, "t", "sleep 30 & exit 0")
        self.assertEqual(wait_state(self.d, a, "done")["rc"], 0)
        main = J.read_json(J.path(self.d, a, "pid"))["main"][0]
        self.assertEqual(len(J.group(main)), 1)
        j, pids, left = J.stop_all(self.d, str(a))
        self.assertEqual((len(pids), left), (1, []))
        t0 = time.time()
        while J.group(main) and time.time() - t0 < 5:
            time.sleep(0.05)
        self.assertEqual((J.group(main), J.get(self.d, a)["state"]), ([], "done"))

    def test_stop_all_leaves_a_reused_pid_alone(self):
        p = subprocess.Popen(["sleep", "30"], start_new_session=True)
        try:
            os.makedirs(self.d, exist_ok=True)
            J.write_json(J.path(self.d, 7, "meta"), dict(id=7, name="old", cmd="true", cwd=self.d, started=time.time() - 3600))
            J.write_json(J.path(self.d, 7, "pid"), dict(wrapper=[p.pid, 1], main=[p.pid, 1]))
            J.write_json(J.path(self.d, 7, "rc"), dict(rc=0, ended=time.time() - 3500))
            self.assertIsNone(J.stop_all(self.d, "7"))
            self.assertIsNone(p.poll())
        finally:
            p.kill()
            p.wait()

    def test_stop_checks_generation_and_never_escalates_to_a_new_session(self):
        jid = J.start(self.d, "x", "sleep 30")
        j, ref = J.record(self.d, jid)
        meta = J.path(self.d, jid, "meta")
        J.write_json(meta, J.read_json(meta))
        self.assertNotEqual(ref, J.record(self.d, jid)[1])
        with patch.object(J.os, "killpg") as send:
            self.assertIsNone(J.stop_all(self.d, jid, expected=ref))
            os.utime(meta, (time.time() + 1, time.time() + 1))
            with self.assertRaisesRegex(ValueError, "stale process"):
                J.stop_all(self.d, jid)
            send.assert_not_called()
            self.assertFalse(os.path.exists(J.path(self.d, jid, "stop")))
        os.utime(meta, (j["started"], j["started"]))
        main = J.read_json(J.path(self.d, jid, "pid"))["main"]
        row = J.C.proc_stat(main[0])
        replacement = row[:]
        replacement[19] = str(main[1] + 1)
        with patch.object(J, "STOP_WAIT", 0), patch.object(J.os, "killpg") as send, \
                patch.object(J.C, "proc_scan", side_effect=[[(j["pid"], row)], [(j["pid"], replacement)]]):
            self.assertEqual(J.stop_all(self.d, jid)[2], [])
            send.assert_called_once_with(main[0], signal.SIGTERM)

    def test_outlives_its_caller(self):
        out = subprocess.run(CLI + ["start", self.d, "--name", "bg", "--set", "to=box", "--", "sleep 1; echo late"],
                             capture_output=True, text=True, timeout=30)
        self.assertEqual((out.returncode, out.stdout.strip()), (0, "1"))
        self.assertEqual(J.get(self.d, 1)["to"], "box")
        wait_state(self.d, 1, "done")
        self.assertEqual(J.tail(self.d, 1), "late\n")

    def test_lost(self):
        a = J.start(self.d, "w", "sleep 30")
        pids = J.read_json(J.path(self.d, a, "pid"))
        os.kill(pids["wrapper"][0], signal.SIGKILL)
        os.killpg(pids["main"][0], signal.SIGKILL)
        j = wait_state(self.d, a, "lost")
        self.assertIsNone(j["rc"])
        J.prune(self.d, time.time()+P.JOB_KEEP+1)
        self.assertIsNotNone(J.get(self.d, a))
        self.assertEqual(J.start(self.d, "w", "true"), a + 1)

    def test_main_alive_after_wrapper_died_still_running(self):
        a = J.start(self.d, "w", "sleep 30")
        os.kill(J.read_json(J.path(self.d, a, "pid"))["wrapper"][0], signal.SIGKILL)
        time.sleep(0.2)
        self.assertEqual(J.get(self.d, a)["state"], "running")
        with self.assertRaises(J.Busy):
            J.start(self.d, "w", "true")

    def test_did_not_start(self):
        with self.assertRaises(RuntimeError) as e:
            J.start(self.d, "x", "true", cwd=os.path.join(self.d, "nowhere"))
        self.assertIn("nowhere", str(e.exception))
        self.assertEqual(J.get(self.d, 1)["state"], "failed")

    def test_wrapper_failure_and_handshake_timeout(self):
        with patch.object(J.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)):
            with self.assertRaisesRegex(RuntimeError, "wrapper failed"):
                J.start(self.d, "w", "true")
        self.assertEqual(J.get(self.d, 1)["state"], "failed")
        with patch.object(J.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), patch.object(J, "START_WAIT", 0):
            with self.assertRaisesRegex(RuntimeError, "timed out"):
                J.start(self.d, "w", "true")
            with self.assertRaises(J.Busy):
                J.start(self.d, "w", "true")
        after = time.time() + P.JOB_KEEP + J.STARTING + 1
        job = J.get(self.d, 2, now=after)
        self.assertTrue(job["unconfirmed"] and job["state"] == "running")
        J.prune(self.d, now=after)
        with patch.object(J.time, "time", return_value=after), self.assertRaisesRegex(RuntimeError, "ever started"):
            J.start(self.d, "w", "true")

    def test_stopped_before_reboot(self):
        from relay_flow import History, FETCH, Phase
        started = time.time() - P.JOB_KEEP - 30
        J.write_json(J.path(self.d, 1, "meta"), dict(id=1, name="relay_fetch:k", step=FETCH.step, key="k",
                                                     to="site", started=started, claim_token="token"))
        J.write_json(J.path(self.d, 1, "stop"), dict(t=started + 10, signal="TERM"))
        J.write_json(J.path(self.d, 1, "pid"), expired_pids())
        J.prune(self.d)
        history = History(J.jobs(self.d), {"k": dict(claim_token="token")}, "site", time.time())
        phase, job = history.status(FETCH, "k", time.time())
        self.assertIs(phase, Phase.STUCK)
        self.assertEqual((job["state"], job["ended"]), ("stopped", started + 10))

    def test_concurrent_clocks(self):
        filename = J.path(self.d, 7, "xfer")
        env = dict(os.environ, TASKQ_XFER=json.dumps([filename, 1]))
        script = f"""import sys
sys.path.insert(0, {HERE!r})
import jobs
for n in range(1, 21):
    jobs.transfer_update(dict(channel="m", phase="copying", stream_started=int(sys.argv[1]),
                              receiving=sys.argv[1]=="1", round=0, moved=n, traffic=n))
"""
        writers = [subprocess.Popen([sys.executable, "-c", script, str(i)], env=env) for i in (1, 2)]
        for writer in writers:
            self.assertEqual(writer.wait(timeout=10), 0)
        sample = J.sample_for(self.d, dict(id=7, started=1))
        self.assertEqual(sample["sent"], 40)
        for direction in (True, False):
            self.assertEqual(sum(b[3] for b in sample["traffic_bins"] if b[2] == direction), 20)
        with patch.dict(os.environ, TASKQ_XFER=json.dumps([filename, 2])):
            J.transfer_update(dict(body="links"))
        self.assertEqual(J.read_json(filename), sample)

    def test_unmetered_history(self):
        from relay_flow import STAGE, retry_records
        for i in (2090, 2095, 2102):
            J.write_json(J.path(self.d, i, "meta"), dict(id=i, step=STAGE.step, key="x", name="relay_stage:x",
                                                         to="site", started=i, claim_token="fixture"))
            J.write_json(J.path(self.d, i, "rc"), dict(rc=1, ended=i+1))
            J.write_json(J.path(self.d, i, "xfer"), dict(started=i, phase="scanning", scanned=12))
        before = J.jobs(self.d)
        self.assertEqual(retry_records(before), {2090, 2095, 2102})
        with patch("relay_flow.retry_records", return_value=set()):
            J.prune(self.d)
        self.assertEqual(before, J.jobs(self.d))
        self.assertTrue(all(not J.sample_for(self.d, j) for j in before))

    def test_prune(self):
        ids = []
        # A job must finish before the next one of the same name can start.
        for name, rc in (("a", 0), ("a", 1), ("b", 1), ("c", 1), ("c", 0)):
            jid = J.start(self.d, name, f"exit {rc}")
            wait_state(self.d, jid, "failed" if rc else "done")
            ids.append(jid)
        J.prune(self.d, now=time.time() + P.JOB_KEEP + 10)
        self.assertEqual([j["id"] for j in J.jobs(self.d)], [ids[1], ids[2]])
        self.assertEqual(subprocess.run([*CLI, "rm", self.d, str(ids[1])], capture_output=True).returncode, 2)
        self.assertEqual([j["id"] for j in J.jobs(self.d)], [ids[1], ids[2]])
        self.assertEqual(J.start(self.d, "d", "true"), ids[-1] + 1)

    def test_relay_retry_history_survives_prune_in_same_generation(self):
        from relay_flow import History, STAGE, Phase
        key, site = "fixture/wait", "site-res"
        name = f"{STAGE.step}:{key}"
        started = time.time()
        def failure(token):
            jid = J.start(self.d, name, "false", step=STAGE.step, to=site, key=key, claim_token=token)
            wait_state(self.d, jid, "failed")
            return jid

        old = [failure("first") for _ in range(len(P.XFER_WAITS) + 1)]
        after = time.time() + P.JOB_KEEP + 10
        J.prune(self.d, now=after)
        rows = J.jobs(self.d)
        self.assertEqual([j["id"] for j in rows], old)
        history = History(rows, {key: {"claim_token": "first"}}, site, started - 1)
        self.assertIs(history.status(STAGE, key, after)[0], Phase.STUCK)
        self.assertIs(History(rows, {key: {"claim_token": "next"}}, site, started - 1)
                      .status(STAGE, key, after)[0], Phase.START)
        self.assertIs(History(rows, {key: {"claim_token": "first"}}, site, after)
                      .status(STAGE, key, after)[0], Phase.START)
        newer = failure("second")
        J.prune(self.d, now=after)
        self.assertEqual([j["id"] for j in J.jobs(self.d)], [newer])
        stopped = J.start(self.d, "relay_fetch:fixture/stop", "sleep 10", step="relay_fetch", to=site, key="fixture/stop", claim_token="third")
        J.stop(self.d, str(stopped))
        wait_state(self.d, stopped, "stopped")
        J.prune(self.d, now=after)
        self.assertEqual(J.get(self.d, stopped)["state"], "stopped")
        from relay_flow import FETCH
        stop_key = "fixture/stop"
        history = History(J.jobs(self.d), {stop_key: {"claim_token": "third"}}, site, started - 1)
        self.assertIs(history.status(FETCH, stop_key, after)[0], Phase.STUCK)
        with J.Lock(self.d):
            J.consume(self.d, [J.get(self.d, stopped)])
        history = History(J.jobs(self.d), {stop_key: {"claim_token": "third"}}, site, started - 1)
        self.assertIs(history.status(FETCH, stop_key, after)[0], Phase.START)

    def test_start_refuses_unreadable_job_state(self):
        name = "fixture-worker"
        meta, pid = (J.path(self.d, 1, field) for field in ("meta", "pid"))
        with patch.object(J.os, "listdir", side_effect=PermissionError("fixture directory unreadable")):
            with self.assertRaises(PermissionError):
                J.jobs(self.d, strict=True)
            with self.assertRaisesRegex(RuntimeError, "cannot confirm existing jobs"):
                J.start(self.d, name, "true")
        with open(meta, "w") as f:
            f.write("unreadable job record")
        with self.assertRaisesRegex(RuntimeError, "cannot confirm existing jobs"):
            J.start(self.d, name, "true")
        J.write_json(meta, dict(id=1, name=name, started=time.time() - J.STARTING - 1))
        J.write_json(pid, [])
        self.assertTrue(J.get(self.d, 1)["unconfirmed"])
        with self.assertRaises(ValueError):
            J.jobs(self.d, strict=True)
        with self.assertRaises(ValueError):
            J.stop_all(self.d, 1)
        J.prune(self.d)
        self.assertTrue(os.path.isfile(meta))
        with self.assertRaisesRegex(RuntimeError, "cannot confirm existing jobs"):
            J.start(self.d, name, "true")
        J.write_json(pid, dict(main=[61023, 123], wrapper=[61024, 123]))
        with patch.object(J.C, "proc_stat", side_effect=PermissionError("fixture process unreadable")):
            self.assertTrue(J.get(self.d, 1)["unconfirmed"])
            with self.assertRaisesRegex(RuntimeError, "cannot confirm existing jobs"):
                J.start(self.d, name, "true")
        self.assertFalse(os.path.exists(os.path.join(self.d, P.JOB_NEXT)))
        self.assertFalse(os.path.exists(J.path(self.d, 2, "meta")))
        J.write_json(J.path(self.d, 1, "rc"), dict(rc=0, ended=time.time()))
        self.assertEqual(J.start(self.d, name, "true"), 2)

    def test_keep_prior_failures_while_last_retry_runs(self):
        from relay_flow import History, STAGE, Phase
        started = time.time() - P.JOB_KEEP - 100
        meta = dict(name="relay_stage:k", step=STAGE.step, key="k", to="site", claim_token="token")
        for jid in range(1, len(P.XFER_WAITS) + 1):
            J.write_json(J.path(self.d, jid, "meta"), dict(meta, id=jid, started=started + jid))
            J.write_json(J.path(self.d, jid, "rc"), dict(rc=1, ended=started + jid))
        # start() prunes old records after the wrapper reports its pid.
        last = J.start(self.d, cmd=shlex.join(["python3", "-c", "import os,time\nwhile not os.path.exists('go'): time.sleep(.05)\nexit(1)"]), cwd=self.d, **meta)
        try:
            self.assertEqual(J.ids(self.d), list(range(1, last + 1)))
        finally:
            with open(os.path.join(self.d, "go"), "w"):
                pass
        wait_state(self.d, last, "failed")
        history = History(J.jobs(self.d), {"k": dict(claim_token="token")}, "site")
        self.assertIs(history.status(STAGE, "k", time.time())[0], Phase.STUCK)

    def test_consumed_repair(self):
        from relay_flow import STAGE, repair, unresolved, retry_records
        def claim(key):
            return dict(assigned="site", token="lease")
        def fail(i, event):
            J.write_json(J.path(self.d, i, "meta"), dict(id=i, started=100, name="relay_stage:k", key="k",
                         step=STAGE.step, claim_token="lease", to="site", placement=repair(10, event)))
            J.write_json(J.path(self.d, i, "rc"), dict(rc=1, ended=101))
        fail(1, 21)
        fail(2, 22)
        fail(3, 22)
        rows = J.jobs(self.d, strict=True)
        group, = unresolved(rows, claim)
        self.assertEqual([j["id"] for j in group], [3, 2])
        with J.Lock(self.d):
            J.consume(self.d, group)
        # Preserve older evidence past expiry, then allow both generations to retire.
        J.write_json(J.path(self.d, 1, "xfer"), dict(started=100, phase="scanning"))
        for step in range(3):
            rows = J.jobs(self.d, strict=True)
            self.assertFalse(J.current(rows, claim=claim))
            self.assertFalse(retry_records(rows))
            self.assertFalse(unresolved(rows, claim))
            if step == 1:
                os.unlink(J.path(self.d, 1, "xfer"))
            J.prune(self.d)
        self.assertFalse(rows)

    def test_retry_clocks(self):
        from relay_flow import History, STAGE, RESTAGE, FETCH, Phase
        from relay_flow import repair
        q = {"key": dict(claim_token="t")}
        for offset in (0, 61, -120):
            proof = repair(900, 500+offset)
            row = dict(step=STAGE.step, key="key", to="site", claim_token="t", state="failed", started=490, ended=499)
            before = [row] * (len(P.XFER_WAITS)+1)
            attempt = dict(row, placement=proof)
            history = History([*before, dict(row, state="done"), attempt], q, "site")
            self.assertIs(history.status(RESTAGE, "key", 9999, proof)[0], Phase.START)
            self.assertIs(history.status(STAGE, "key", 600)[0], Phase.DONE)
            history = History([attempt] * len(before), q, "site")
            self.assertIs(history.status(RESTAGE, "key", 9999, proof)[0], Phase.STUCK)
            self.assertIs(history.status(RESTAGE, "key", 600, repair(900, 501+offset))[0], Phase.START)
            self.assertIs(History([attempt], q, "site", code=500).status(RESTAGE, "key", 500, proof)[0], Phase.START)
            self.assertIs(History([dict(row, step=FETCH.step, claim_token=None)], {}, "site").status(FETCH, "key", 500)[0], Phase.START)

    def test_transfer_arguments(self):
        for cmd in ("bash -c 'stage --token secret'", "exec sh -c 'stage --token=secret'"):
            with self.assertRaises(RuntimeError):
                J.start(self.d, "x", cmd, step="relay_stage")
        for key in ("project-tokenizer@1", "project--tokenizer@1", "dir name/--tokenizer"):
            cmd = shlex.join(["exec", "/usr/bin/true", "stage", "site", "--", key])
            jid = J.start(self.d, key, cmd, step="relay_stage", key=key)
            wait_state(self.d, jid, "done")
        for bad in ("--token secret", "--token=secret", "--token - --token -", "--token -", "a; true"):
            with self.assertRaises(RuntimeError):
                J.start(self.d, "x", "stage " + bad, step="relay_stage")

    def test_pruning_separates_normal_partial_and_orphan_fetches(self):
        from relay_flow import FETCH, retry_records
        fetch = dict(step=FETCH.step, key="fixture/key", to="site", claim_token="token", state="failed")
        rows = [dict(fetch, id=1), dict(fetch, id=2, placement="failed-8"),
                dict(fetch, id=3, placement="orphan", claim_token=None), dict(fetch, id=4, state="lost")]
        self.assertEqual(retry_records(rows), {1, 2, 3})
        rows.append(dict(fetch, id=5, placement="failed-8", state="done"))
        self.assertEqual(retry_records(rows), {1, 3})
        rows.append(dict(fetch, id=6, claim_token="next"))
        self.assertEqual(retry_records(rows), {3, 6})

    def test_late_terminal_record_is_not_lost_or_pruned(self):
        now = time.time()
        for jid, rc, stop, state in ((1, 0, None, "done"), (2, 2, None, "failed"), (3, 2, {"t": now}, "stopped")):
            J.write_json(J.path(self.d, jid, "meta"), dict(id=jid, name=f"fixture-{jid}", started=now - P.JOB_KEEP - 20))
            J.write_json(J.path(self.d, jid, "pid"), expired_pids())
            old = J.get(self.d, jid, now)
            self.assertEqual(old["state"], "lost")

            def finish(*args, **kwargs):
                if stop:
                    J.write_json(J.path(self.d, jid, "stop"), stop)
                J.write_json(J.path(self.d, jid, "rc"), dict(rc=rc, ended=now))
                return False

            with patch.object(J, "alive", side_effect=finish):
                j = J.get(self.d, jid, now)
            self.assertEqual((j["state"], j["ended"]), (state, now))
            with patch.object(J, "jobs", return_value=[old]):
                J.prune(self.d, now)
            self.assertEqual(J.get(self.d, jid, now), j)

    def test_wake_when_it_ends(self):
        w = os.path.join(self.d, "wake")
        release = os.path.join(self.d, "release")
        i = J.start(self.d, "w", "while [ ! -f release ]; do sleep 0.05; done", wake=w, cwd=self.d)
        self.assertFalse(os.path.isdir(w) and os.listdir(w))
        with open(release, "w"):
            pass
        wait_state(self.d, i, "done")
        t0 = time.time()
        while not (os.path.isdir(w) and os.listdir(w)) and time.time() - t0 < 5:
            time.sleep(0.05)
        self.assertEqual([n.rsplit(".", 1)[0] for n in os.listdir(w)], [f"job.{i}"])
        j = J.start(self.d, "x", "true")
        wait_state(self.d, j, "done")
        self.assertEqual(len(os.listdir(w)), 1)

    def test_cli_list_log_rm(self):
        J.start(self.d, "a", "echo hi")
        wait_state(self.d, 1, "done")
        J.start(self.d, "b", "sleep 30")

        def cli(*a):
            return subprocess.run(CLI + list(a), capture_output=True, text=True, timeout=30)
        js = json.loads(cli("list", self.d, "--json").stdout)
        self.assertEqual([(j["id"], j["state"]) for j in js], [(1, "done"), (2, "running")])
        self.assertIn("running", cli("list", self.d).stdout)
        self.assertEqual(cli("log", self.d, "1").stdout, "hi\n")
        real = J.record(self.d, 1)
        with patch.object(J, "record", side_effect=[real, (real[0], "other")]):
            with self.assertRaisesRegex(ValueError, "changed while reading"):
                J.tail(self.d, 1)
        self.assertEqual(cli("rm", self.d, "2").returncode, 2)
        self.assertEqual(cli("start", self.d, "--name", "b", "--", "true").returncode, P.EXIT["job_busy"])
        self.assertEqual(cli("stop", self.d, "b").returncode, 0)
        wait_state(self.d, 2, "stopped")
        self.assertEqual(cli("stop", self.d, "b").returncode, P.EXIT["job_none"])
        self.assertEqual(cli("start", self.d, "--name", "c", "--cwd", os.path.join(self.d, "no-such-dir"), "--", "true").returncode,
                         P.EXIT["job_failed"])
        self.assertEqual(cli("rm", self.d, "2").returncode, 2)
        js = json.loads(cli("list", self.d, "--json").stdout)
        self.assertEqual([(j["id"], j["state"]) for j in js], [(1, "done"), (2, "stopped"), (3, "failed")])



class Merge(unittest.TestCase):
    base = dict(started=1.0, model=P.XFER_MODEL)

    def test_pure_and_rejecting(self):
        old = dict(self.base)
        row = dict(channel="m", phase="copying", receiving=False, round=0, moved=5, traffic=5, total=None, speed=None,
                   stream_started=2.0)
        new = J.merge(old, row, 10.0, 1.0)
        self.assertEqual(old, self.base)
        self.assertEqual((new["sent"], new["bytes"]["moved"], new["bytes"]["at"]), (5, 5, 10.0))
        for bad in (dict(row, moved=6), dict(row, traffic=4), dict(row, receiving=None), dict(row, phase="moving"),
                    dict(channel="m", phase="checking", op="check", checked=-1), dict(channel="m", phase="waiting", waiting="x"),
                    dict(channel="m", phase="checking", checked=7), dict(channel="m", phase="checking", op="unknown", checked=7),
                    dict(channel="m", phase="checking", op="scan", scanned=7), dict(outcome="done")):
            self.assertIsNone(J.merge(new, bad, 11.0, 2.0), bad)
        self.assertEqual(J.merge(new, row, 12.0, 3.0)["sent"], 5)

    def test_file_rate_restarts_with_the_operation(self):
        s = dict(self.base)
        for i, n in enumerate((0, 10, 20)):
            s = J.merge(s, dict(channel="m", phase="checking", op="check", checked=n), 10.0 + i, float(i))
        self.assertEqual(s["files"]["rate"], 10.0)
        s = J.merge(s, dict(channel="m", phase="checking", op="recheck", checked=0, check_total=5), 13.0, 3.0)
        self.assertEqual((s["files"]["op"], s["files"]["rate"], s["files"]["total"]), ("recheck", None, 5))

    def checks(self, events):
        s = dict(self.base)
        for i, (batch, op, n, total) in enumerate(events):
            s = J.merge(s, dict(channel="m", phase="checking", op=op, checked=n, check_total=total, batch=batch),
                        10.0 + i, float(i)) or s
        return s["files"]["op"], s["files"]["n"], s["files"]["total"]

    def test_batches_follow_arrival_not_machine_clocks(self):
        hub = [(100.0, "check", 10, 10)]
        recheck = [(102.0, "recheck", 1, 10), (102.0, "recheck", 10, 10)]
        for store in (110.0, 50.0):
            self.assertEqual(self.checks(hub + [(store, "send", 2, 2)] + recheck), ("recheck", 10, 10), store)
        self.assertEqual(self.checks(hub + [(103.0, "recheck", 0, 10), (103.0, "recheck", 10, 10)]), ("recheck", 10, 10))
        self.assertEqual(self.checks(hub + recheck + [(100.0, "check", 4, 10)]), ("recheck", 10, 10))

    def test_traffic_and_no_body_exclude_each_other(self):
        row = dict(channel="m", phase="finished", receiving=True, round=0, moved=8, traffic=8, total=8, stream_started=2.0)
        first = J.merge(J.merge(dict(self.base), dict(body="none"), 10.0, 1.0), row, 11.0, 2.0)
        self.assertEqual((first["body"], first["sent"]), (None, 8))
        self.assertIsNone(J.merge(J.merge(dict(self.base), row, 10.0, 1.0), dict(body="none"), 11.0, 2.0))

    def test_reading_follows_the_latest_stream_to_arrive(self):
        a = dict(channel="m", phase="copying", receiving=False, round=0, moved=1, traffic=1, stream_started=50.0)
        b = dict(a, channel="n", stream_started=40.0)
        s = J.merge(J.merge(dict(self.base), a, 10.0, 1.0), b, 11.0, 2.0)
        self.assertEqual(s["bytes"]["channel"], "n")
        self.assertEqual(J.merge(s, dict(a, moved=2, traffic=2), 12.0, 3.0)["bytes"]["channel"], "n")


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Deterministic worker signal, process identity and stop deadline tests."""
import signal
from pathlib import Path
from unittest.mock import mock_open, patch

from testdata import fixture

fixture.use()
import consume as C  # noqa: E402

w = C.Worker.__new__(C.Worker)
w.qdir = fixture.tmpdir()
w.term_rc, w.term_why = 143, "end of allocation"
w.runs = {}
a, b, c = [C.Run(i, str(i), token=str(i)) for i in (101, 102, 103)]
with patch.object(w, "shutdown") as stop:
    with w.defer_shutdown():
        w.on_signal()
        w.on_signal()
        fixture.ok("shutdown waits for the unregistered task", w.termination_pending and not stop.called)
        w.runs[a.pid] = a
    fixture.ok("shutdown runs once on leaving the launch section", stop.call_count == 1 and stop.call_args.args[1] == 143)

w.termination_pending = False
w.STOP_WAIT, w.GIVEUP, w.TERM_WAIT = 4, 180, 15
w.runs = {r.pid: r for r in (a, b, c)}
stops = Path(w.qdir, C.proto.QUEUE["stopped"])
stops.mkdir()
for r in (a, b):
    (stops / r.key).touch()
clock = [0]
sent = []


def send(r, sig=signal.SIGTERM):
    sent.append((clock[0], r.key, sig))
    if sig == signal.SIGKILL:
        r.ended = True


def sleep(secs):
    clock[0] += secs


with (patch.object(w, "stop_tree", send), patch.object(w, "ended", lambda r: r.ended),
      patch.object(w, "state", lambda r: not r.ended), patch.object(w, "record_exit") as release,
      patch.object(C.time, "monotonic", lambda: clock[0])):
    w.check_stops()
    fixture.ok("a stop request signals both at once and returns without waiting", sent == [(0, r.key, signal.SIGTERM) for r in (a, b)])
    while len(w.runs) > 1 and clock[0] < 20:
        sleep(1)
        w.supervise()
        w.reap(clock[0])
    fixture.ok("two unresponsive tasks consume only one stop deadline",
               sent == [(t, r.key, sig) for t, sig in ((0, signal.SIGTERM), (4, signal.SIGKILL)) for r in (a, b)])
    fixture.ok("only confirmed exits settle with their original tokens and the neighbor keeps running",
               w.runs == {c.pid: c} and [x.kwargs["token"] for x in release.call_args_list] == [a.token, b.token])

# A PID is not proof of identity after waitpid reports ECHILD. A session
# leader can also be reused, but only after its old session is gone.
with (patch.object(C.os, "waitpid", side_effect=ChildProcessError),
      patch.object(C.os, "killpg") as group, patch.object(C, "kill") as kill,
      patch.object(C.subprocess, "run") as pkill, patch.object(C.C, "proc_stat") as stat):
    stat.return_value = ["S", "71", "103", "103"] + ["0"] * 15 + ["45"]
    w.stop_tree(c)
    fixture.ok("a reused wrapper PID is never signalled", c.ended and not kill.called)
    c.sid, c.session_start = 103, None
    w.stop_tree(c)
    fixture.ok("a session leader whose birth was never recorded is kept unverified and never signalled",
               (c.sid, c.session_start) == (103, None) and not group.called and not pkill.called)
    c.session_start = "45"
    stat.return_value[-1] = "81"
    w.stop_tree(c)
    fixture.ok("a reused session is never signalled", c.sid is None and not group.called and not pkill.called)
    c.sid, stat.return_value = 104, None
    with patch.object(C.os, "getsid", return_value=1):
        w.stop_tree(c)
    fixture.ok("an orphaned session is still stopped across process groups",
               group.call_args.args == (104, signal.SIGTERM) and pkill.call_args.args[0][-2:] == ["-s", "104"])
hroot = Path(fixture.tmpdir())
henv = dict(TASKQ_DIR=str(hroot / "taskq"), TASKQ_DATA=str(hroot / "data"), TASKQ_MACHINE="site-slurm", SLURM_JOB_ID="123",
            WORKER_DEVICE="gpu")
wrapper = C.subprocess.Popen(["sleep", "60"])
session = C.subprocess.Popen(["sleep", "60"], start_new_session=True)
born = C.C.proc_stat(session.pid)[19]
seen = C.time.monotonic() - 3


def good(**top):
    task = dict(pid=wrapper.pid, key="handoff/run", token="secret-tok-9", started=C.time.time() - 50, outdir="", safe="handoff__run", jtag="123",
                stalled=None, why="", sid=session.pid, zomb=False, ended=False, ooms=0, quiet=None, session_start=born)
    d = dict(v=C.proto.HANDOFF, n=1, t0=int(C.time.time()) - 100, changed=1, excl=[], later={}, fail_at=[], idle_since=0, tasks=[task],
             lease_seen={str(wrapper.pid): seen}, lease_unknown={}, pending_missing={}, pending_stopped={})
    d.update(top)
    return d


def receive(text):
    env = dict(henv) if text is None else dict(henv, TASKQ_HANDOFF=text)
    with patch.dict(C.os.environ, env), patch.object(C, "say") as said, patch.object(C.C, "gpu_memory", return_value={"gpu": (0, 81920)}):
        C.os.environ.pop("TASKQ_HANDOFF", None) if text is None else None
        new = C.Worker()
        new.gpu_gb, new.next_beat = None, C.time.monotonic() + 60
        can = new.can_add()[0]
        with patch.object(new, "claim") as claim, patch.object(new, "beat"), patch.object(C.signal, "signal"):
            rc = new.loop() if not new.runs and (not can or new.handoff_error) else None
    return new, can, rc, claim.called, [c.args[0] for c in said.call_args_list]


try:
    new, can, *_ = receive(None)
    fixture.ok("cold start: nothing adopted, claiming allowed", not new.runs and can)
    new, can, *_ = receive(C.json.dumps(good(tasks=[], n=0, lease_seen={})))
    fixture.ok("a valid empty handoff: nothing adopted, claiming allowed", not new.runs and can)
    new, can, *_ = receive(C.json.dumps(good()))
    r = new.runs.get(wrapper.pid)
    fixture.ok("a valid handoff: the same wrapper, session, token and lease time continue, with no launch",
               r is not None and (r.sid, r.session_start, r.token, r.lease_seen, r.proc) == (session.pid, born, "secret-tok-9", seen, None) and can is False)
    bad = {"corrupt JSON": "{", "a wrong version": C.json.dumps(good(v=C.proto.HANDOFF + 1)),
           "a missing item": C.json.dumps(good(n=2)),
           "a duplicate PID": C.json.dumps(good(tasks=[good()["tasks"][0], dict(good()["tasks"][0], key="handoff/other", sid=None, session_start=None)])),
           "one malformed item": C.json.dumps(good(tasks=[dict(good()["tasks"][0], token=" ")])),
           "a duplicate field": C.json.dumps(good()).replace('"v": 1', '"v": 1, "v": 1'),
           "unsettled exits": C.json.dumps(good(pending_missing={"handoff/run": "secret-tok-9"})),
           "a wrapper that is not this worker's child": C.json.dumps(good(tasks=[dict(good()["tasks"][0], pid=C.os.getppid())],
                                                                         lease_seen={str(C.os.getppid()): seen}))}
    for name, text in bad.items():
        new, can, rc, claimed, said = receive(text)
        fixture.ok(f"case F, {name}: nothing adopted, no claim, the worker exits nonzero and says why without the token",
                   not new.runs and rc == 1 and not claimed and any("cannot take over" in m for m in said)
                   and not any("secret-tok-9" in m for m in said), (name, said))
    new, can, rc, claimed, said = receive(C.json.dumps(good(tasks=[dict(good()["tasks"][0], sid=None)])))
    lone = new.runs.get(wrapper.pid)
    fixture.ok("a handoff whose session was dropped but kept its start time (any worker before the fix): adopted, no session, no start",
               lone is not None and (lone.sid, lone.session_start) == (None, None) and not new.handoff_error, said)
    wrapper2 = C.subprocess.Popen(["sleep", "60"])
    stranger = C.subprocess.Popen(["sleep", "60"], start_new_session=True)
    second = dict(good()["tasks"][0], pid=wrapper2.pid, key="handoff/other", token="tok-2", sid=stranger.pid, session_start=None)
    new, can, rc, claimed, said = receive(C.json.dumps(good(n=2, tasks=[good()["tasks"][0], second],
                                                            lease_seen={str(wrapper.pid): seen, str(wrapper2.pid): seen})))
    r, u = new.runs.get(wrapper.pid), new.runs.get(wrapper2.pid)
    fixture.ok("a production handoff with a session but no recorded birth: both runs are adopted, the verified one as it was",
               r is not None and u is not None and (r.sid, r.session_start) == (session.pid, born) and u.token == "tok-2", said)
    with patch.object(C.os, "killpg") as group, patch.object(C.subprocess, "run") as pkill:
        if u is not None:
            new.stop_tree(u)
    fixture.ok("its session leader of unknown birth may be the training itself: kept unverified, never signalled, the slot stays held",
               u is not None and (u.sid, u.session_start) == (stranger.pid, None) and not group.called and not pkill.called
               and stranger.poll() is None and wrapper2.wait(5) is not None and new.state(u) is True)
    stranger.kill()
    stranger.wait()
    fixture.ok("once that leader is gone and its session empty, the run ends",
               u is not None and new.state(u) is False and u.session_start == "")
finally:
    for p in (wrapper, session, locals().get("wrapper2"), locals().get("stranger")):
        if p is not None:
            p.kill()
            p.wait()

# Session identity: a failed or short /proc read leaves the reported session pending verification. Only a leader whose
# birth matches, or a confirmed empty session, ends that protection; a number seen reused proves the old session gone.
import os  # noqa: E402
import subprocess  # noqa: E402

v = C.Worker.__new__(C.Worker)
v.termination_pending = v.deferring = False
v.runs = {}
settled = []


def reported(pid, text):
    r = C.Run(4000000 + pid, f"identity/{pid}", token="t")
    r.ended = True
    r.sid_fd, wr = os.pipe()
    os.write(wr, text.encode())
    os.close(wr)
    v.runs[r.pid] = r
    return r


def cycle(r, opener=None):
    """One reap and one stop attempt on r -> the session the stop signalled, or None."""
    with (patch.object(v, "settle", lambda x, now: settled.append(x.key)), patch.object(v, "detach"),
          patch.object(C.os, "killpg") as group, patch.object(C.subprocess, "run") as pkill):
        if opener:
            with patch("builtins.open", opener):
                v.reap(0)
                v.stop_tree(r)
        else:
            v.reap(0)
            v.stop_tree(r)
    return group.call_args.args[0] if group.called else int(pkill.call_args.args[0][-1]) if pkill.called else None


def failing(*a, **kw):
    raise OSError("injected /proc read failure")


def born_of(pid):
    return C.C.proc_stat(pid)[19]


kids = []
try:
    lead = subprocess.Popen(["sleep", "60"], start_new_session=True)
    kids.append(lead)
    r = reported(lead.pid, f"{lead.pid}\n")
    with patch("builtins.open", failing):
        v.sid_of(r)
    fixture.ok("a failed first read with no reported birth: the session is kept, still alive, and its run is not settled",
               r.sid == lead.pid and v.state(r) is True and cycle(r) is None and not settled)
    fixture.ok("its leader, present with an unrecorded birth, is never signalled", cycle(r) is None and r.sid == lead.pid)
    lead.kill()
    lead.wait()
    cycle(r)
    cycle(r)
    fixture.ok("once the real session is gone it settles exactly once", settled == [r.key] and r not in v.runs.values())

    settled.clear()
    lead = subprocess.Popen(["sleep", "60"], start_new_session=True)
    kids.append(lead)
    r = reported(lead.pid, f"{lead.pid} {born_of(lead.pid)}\n")
    sig = cycle(r, failing)
    fixture.ok("a birth reported by the launcher survives a failed read; no signal is sent on that read, no settlement",
               r.session_start == born_of(lead.pid) and sig is None and not settled and r.sid == lead.pid)
    short = mock_open(read_data=f"{lead.pid} (sleep) S 1 2\n")
    sig = cycle(r, short)
    fixture.ok("a short read is unknown: the session and its birth are kept, nothing signalled or settled",
               (r.sid, r.session_start) == (lead.pid, born_of(lead.pid)) and sig is None and not settled)
    fixture.ok("a verified read signals the session it reported", cycle(r) == lead.pid and not settled)
    lead.kill()
    lead.wait()
    cycle(r)
    cycle(r)
    fixture.ok("and it settles exactly once after that session ends", settled == [r.key])

    settled.clear()
    lead = subprocess.Popen(["bash", "-c", "sleep 60 & echo $!; read"], start_new_session=True, stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, text=True)
    kids.append(lead)
    member = int(lead.stdout.readline())
    r = reported(lead.pid, f"{lead.pid} {born_of(lead.pid)}\n")
    v.sid_of(r)
    lead.stdin.close()
    lead.wait()
    sig = cycle(r, failing)
    fixture.ok("a leader gone with a member left, read failing: the run is held and nothing is signalled", sig is None and not settled)
    sig = cycle(r)
    fixture.ok("leader gone, member still in the session: the run is held and the stop reaches that session",
               sig == lead.pid and r.session_start == "" and not settled and C.session_state(lead.pid) is True)
    os.kill(member, signal.SIGKILL)
    for _ in range(100):
        if not os.path.exists(f"/proc/{member}"):
            break
        C.time.sleep(0.05)
    cycle(r)
    cycle(r)
    fixture.ok("the run settles once its last member is gone", settled == [r.key])

    settled.clear()
    lead = subprocess.Popen(["sleep", "60"], start_new_session=True)
    kids.append(lead)
    r = reported(lead.pid, f"{lead.pid} 1\n")
    sig = cycle(r)
    fixture.ok("a session leader whose birth differs from the one reported is a reused number: dropped, never signalled, settled",
               sig is None and r.sid is None and r.session_start is None and settled == [r.key] and lead.poll() is None)
    settled.clear()
    plain = subprocess.Popen(["sleep", "60"])
    kids.append(plain)
    r = reported(plain.pid, f"{plain.pid} {born_of(plain.pid)}\n")
    sig = cycle(r)
    fixture.ok("a number now held by a process outside its own session is reused: dropped, never signalled",
               sig is None and r.sid is None and settled == [r.key] and plain.poll() is None)
finally:
    for p in kids:
        p.kill()
        p.wait()

# The sender: probe the target, dry-read the exact text, then exec; hold or back off otherwise.
code = hroot / "core" / "queue"
probe = code / "worker_start.sh"
code.mkdir(parents=True)
probe.write_text("#!/bin/bash\n# taskq-worker-preflight-v2\n[[ ${1:-} == --probe ]] || exit 9\n[[ $FAKE_PROBE == broken ]] && exit 1\n"
                 f"{C.sys.executable} - <<'PY'\nimport json, os, sys\nsys.path.insert(0, {str(C.HERE)!r})\nimport consume\n"
                 "out = {'python': sys.executable, 'env': {'A': '1'}}\nhand = os.environ.get('TASKQ_HANDOFF_FD')\n"
                 "if hand:\n    text = os.fdopen(int(hand)).read()\n"
                 "    out['handoff'] = consume.dry_read(text if os.environ['FAKE_PROBE'] == 'ok' else text.replace('tok', 'other'), int(os.environ['TASKQ_HANDOFF_PID']))\n"
                 "    open(os.environ['FAKE_SEEN'], 'w').write(text)\n"
                 "with os.fdopen(int(os.environ['TASKQ_PREFLIGHT_FD']), 'w') as f:\n    json.dump(out, f)\nPY\n")
seen_file = hroot / "seen.json"


def sender(mode, runs=True, marker="v2", on_probe=None, exec_fails=False):
    probe.write_text(probe.read_text().replace("-v2\n", "-v1\n") if marker == "v1" else probe.read_text().replace("-v1\n", "-v2\n"))
    s = C.Worker.__new__(C.Worker)
    s.t0 = s.changed = int(C.time.time()) - 10
    s.excl, s.later, s.fail_at, s.idle_since, s.pending_exits, s.commit = [], {}, [], 0, {}, "old"
    s.hold_until, s.held, s.held_since = {}, None, None
    s.termination_pending = s.deferring = False
    s.term_rc, s.term_why = 143, "test"
    s.runs = {}
    kid = C.subprocess.Popen(["sleep", "60"], start_new_session=True) if runs else None
    if kid:
        r = C.Run(kid.pid, "send/run", token="tok", sid=kid.pid, proc=kid)
        r.session_start = C.C.proc_stat(kid.pid)[19]
        s.runs[kid.pid] = r
    real = s.prepare_launcher

    def probing(*a):
        got = real(*a)
        if on_probe:
            on_probe(s)
        return got
    execs, said = [], []

    class Exec(Exception):
        pass

    def execvpe(*a):
        if exec_fails:
            raise OSError("boom")
        execs.append(a)
        raise Exec
    with (patch.dict(C.os.environ, FAKE_PROBE=mode, FAKE_SEEN=str(seen_file)), patch.object(s, "new_core", return_value=str(hroot / "core")),
          patch.object(s, "bundle_cur", return_value="target"), patch.object(s, "prepare_launcher", probing), patch.object(C, "say", said.append),
          patch.object(s, "shutdown"), patch.object(C.os, "execvpe", execvpe)):
        first = again = False
        try:
            first = s.switch("target")
            again = s.switch("target")
        except Exec:
            pass
    if kid:
        kid.kill()
        kid.wait()
    return s, first or again, execs, said


s, switched, execs, said = sender("ok")
fixture.ok("switch while running: the probe dry-reads the exact handoff, which the exec carries with --prepared",
           execs and execs[0][1][-1] == "--prepared" and execs[0][2]["TASKQ_HANDOFF"] == seen_file.read_text()
           and C.json.loads(seen_file.read_text())["n"] == 1 and execs[0][2]["A"] == "1", (execs, said))
s, switched, execs, said = sender("tamper")
fixture.ok("a handoff the new code refuses: no exec, the old worker holds (code_changed stays, claims stop) and says it once",
           not execs and s.hold_until["target"][0] > C.time.monotonic() and len([m for m in said if "cannot take over" in m]) == 1, said)
s, switched, execs, said = sender("broken")
fixture.ok("a new-version precheck failure (its environment): no exec, the worker holds (claims nothing new) and says it once",
           not execs and C.time.monotonic() < s.hold_until["target"][0] < C.time.monotonic() + 31
           and len([m for m in said if "could not validate" in m]) == 1 and len(said) == 1, said)
s, switched, execs, said = sender("ok", marker="v1")
fixture.ok("a target that cannot dry-read a handoff never gets running tasks: the worker holds", not execs and s.hold_until, said)
s, switched, execs, said = sender("ok", runs=False, marker="v1")
fixture.ok("a target that cannot dry-read takes over an idle worker", len(execs) == 1, said)
s, switched, execs, said = sender("ok", on_probe=lambda s: setattr(s, "termination_pending", True))
fixture.ok("a stop during the switch: no exec", not execs, said)
s, switched, execs, said = sender("ok", exec_fails=True)
fixture.ok("an exec failure: the old worker keeps running, holds (claims nothing new) and retries after a bounded wait",
           not switched and C.time.monotonic() < s.hold_until["target"][0] < C.time.monotonic() + 31 and any("cannot switch" in m for m in said), said)
fixture.ok("the probe runs behind a forking launcher: it names the switching worker by TASKQ_HANDOFF_PID, not by its parent",
           sender("ok")[2], said)
fixture.finish()

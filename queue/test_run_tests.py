#!/usr/bin/env python3
"""Tests for run_tests.py (taskq self test): small test files in a temp dir run through run_one: pass with PASS lines and
unittest's count, exit 77 = skip with its SKIP: reason, a passing file's SKIP: lines in its note, failure (its log kept as
log_<file>.fail.txt), timeout (the file's process group is stopped, its background child too), needs-gpu, files written to
HOME; the environment holds only PATH, LANG, HOME, TMPDIR and TQTEST_* settings; discover and patterns.
    python3 queue/test_run_tests.py
"""
import argparse
import json
import os
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

sys.path.insert(0, HERE)
import run_tests as RT  # noqa: E402

T = fixture.tmpdir(prefix="test_run_tests_")
OUT, BASE = os.path.join(T, "out"), os.path.join(T, "base")
os.makedirs(OUT)
os.makedirs(BASE)
n = 0


ok = fixture.ok


def run(name, text, gpu=False, timeout=60, env=None):
    """Write a test file and run it through run_tests.run_one -> (result, count, note, log text)."""
    global n
    n += 1
    p = os.path.join(T, name)
    with open(p, "w") as f:
        f.write(text)
    a = argparse.Namespace(gpu=gpu, timeout=timeout)
    t, res, _sec, cnt, note = RT.run_one(p, n, a, OUT, BASE, env or RT.child_env())
    log = os.path.join(OUT, RT.log_name(p))
    with open(log, encoding="utf-8") if os.path.exists(log) else open(os.devnull) as f:  # a file skipped without running has no log
        return res, cnt, note, f.read()


res, cnt, note, _ = run("test_a.py", 'print("PASS:one")\nprint("  PASS:two")\nprint("Ran 3 tests in 0.1s")\n')
ok("a passing file: PASS, count = PASS: lines + unittest's Ran N tests, no note", (res, cnt, note) == (RT.PASS, 5, ""))
res, cnt, note, _ = run("test_b.sh", 'echo "PASS:x"\necho "SKIP:no frob here"\necho "SKIP: no rsync on PATH"\necho "SKIP:no frob here"\n')
ok("a passing file that left out some checks: PASS, its SKIP: reasons (once each) in the note",
   (res, cnt) == (RT.PASS, 1) and note == "skipped part: no frob here | no rsync on PATH")
res, cnt, note, _ = run("test_c.sh", 'echo "PASS:x"\necho "SKIP:no rsync on PATH (copies with it)"\nexit 77\n')
ok("exit 77: SKIP with the reason from its SKIP: line", (res, note) == (RT.SKIPPED, "no rsync on PATH (copies with it)"))
res, cnt, note, _ = run("test_d.py", "import sys\nprint('FAIL:x')\nsys.exit(3)\n")
ok("a failing file: failed (exit code)", res == "failed (3)")
FAIL_LOG = os.path.join(OUT, RT.log_name(os.path.join(T, "test_d.py"), fail=True))
res, _, _, text = run("test_d.py", "print('PASS:now')\n")
ok("a failing file's log is kept as log_<file>.fail.txt, and a later passing run leaves it",
   res == RT.PASS and "PASS:now" in text and "FAIL:x" in open(FAIL_LOG).read())
res, _, note, _ = run("test_e.sh", "# needs-gpu\necho PASS:x\n")
ok("# needs-gpu without --gpu: skipped without running", res == RT.SKIPPED and "GPU" in note)
res, _, _, _ = run("test_e2.sh", "# needs-gpu\necho PASS:x\n", gpu=True)
ok("# needs-gpu with --gpu: runs", res == RT.PASS)
pidf = os.path.join(T, "child.pid")
t0 = time.time()
res, _, _, _ = run("test_f.sh", f"sleep 300 &\necho $! > {pidf}\nwait\n", timeout=2)
took = time.time() - t0
pid = int(open(pidf).read())
time.sleep(0.5)
try:
    os.kill(pid, 0)
    alive = not open(f"/proc/{pid}/stat").read().split()[2] == "Z"
except (ProcessLookupError, FileNotFoundError):
    alive = False
ok("timeout: result says so, the file's background child is stopped with it", res == "timeout (2s)" and took < 20 and not alive)
res, _, note, _ = run("test_g.sh", 'touch "$HOME/left_here"\necho PASS:x\n')
ok("a file that writes to HOME: noted", res == RT.PASS and "wrote HOME: left_here" in note)

caller = os.path.join(T, "caller")
os.makedirs(os.path.join(caller, "envs", "private"))
os.makedirs(os.path.join(caller, "miniforge3"))
with open(os.path.join(caller, ".gitconfig"), "w") as f:
    f.write("[user]\nname = Private\n")
with patch.dict(os.environ, HOME=caller):
    res, _, _, log = run("test_home.sh", 'ls -A "$HOME"\ngit config --global user.name\n')
ok("tests inherit neither local environments nor Git settings", res == RT.PASS and log.splitlines() == [".gitconfig", "Test"])

os.environ.update(TQTEST_SOMETHING="v 1", TASKQ_CONFIG="/should/not/pass", SOME_OTHER="x")
expected = {"PATH", "LANG", "HOME", "TMPDIR"} | {k for k in os.environ if k.startswith("TQTEST_")}
env = RT.child_env()
_, _, _, log = run("test_h.py", "import json, os\nprint(json.dumps(sorted(os.environ)))\nprint(os.environ.get('TQTEST_SOMETHING'))\n", env=env)
seen = json.loads(log.splitlines()[0])
ok("environment: only PATH, LANG, HOME, TMPDIR and TQTEST_* settings (no TASKQ_*, nothing else from the caller)",
   set(seen) - {"PWD", "SHLVL", "_"} == expected and log.splitlines()[1] == "v 1")

found = RT.discover()
ok("discover: test files under queue/, sites/, sync/ and monitor/, this one included",
   "queue/test_run_tests.py" in found and all(f.split("/")[0] in RT.DIRS for f in found))
ok("patterns: part of a path, a glob, a file name", RT.pick(found, ["run_tests"]) == ["queue/test_run_tests.py"]
   and RT.pick(found, ["queue/test_run_t*.py"]) == ["queue/test_run_tests.py"] and RT.pick(found, ["test_run_tests.py"]) == ["queue/test_run_tests.py"])

unrelated = os.path.join(OUT, "log_operator_notes.txt")
with open(unrelated, "w") as f:
    f.write("not generated by self test")
with patch.object(RT, "discover", return_value=[os.path.join(T, "test_a.py")]):
    result = RT.main(["--out", OUT, "-j", "1", "test_a.py"])
with open(unrelated) as f:
    ok("an explicit test output directory keeps unrelated log files", result == 0 and f.read() == "not generated by self test")

fixture.finish()

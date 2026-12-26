#!/usr/bin/env python3
"""Real ssh instead of a fake one: the commands the core sends over ssh, through a real sshd that logs into this same machine.
Skipped (SKIP line, exit 77) unless TQTEST_SSH_HOST names one: an ssh destination (an alias in ~/.ssh/config works; ssh reads the
real user's config even under the test's temp HOME) that reaches this machine as this user with key auth and no prompt, such as a
local sshd on 127.0.0.1 (CI's ssh job starts one). Set but unusable (unreachable, asks for a password, another machine) -> fail.

  common.run       quoting ($, quotes, newlines; ~ expanded on the other side), stdin, exit codes, ssh failure 255, the remote
                   timeout ends a stuck command over there by itself
  health.run_on    a script on stdin through bash -s
  relay_remote     op (prepare_copy and queue edits in a temporary bundle, including an unsupported operation)
  tunnel.listing   the size and mtime of files there through one ssh command (names with spaces and quotes)

Uses the production ssh command line (common.argv_on; TASKQ_SSH unset), not test options. Writes only
temp dirs on this machine (also reached through ssh); kills nothing.
    TQTEST_SSH_HOST=<destination> python3 queue/test_real_ssh.py
"""
import hashlib
import os
import secrets
import shlex
import shutil
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
HOST = os.environ.get("TQTEST_SSH_HOST", "").strip()
if not HOST:
    print("SKIP:no real sshd to test against (TQTEST_SSH_HOST unset)")
    sys.exit(77)
from testdata import fixture  # noqa: E402

fixture.use()
# fixture.use() puts noremote/ (ssh that always fails) before the real ssh; this test is the one place that wants the real one
os.environ["PATH"] = os.pathsep.join(p for p in os.environ["PATH"].split(os.pathsep) if p != fixture.NOREMOTE)
os.environ.pop("TASKQ_SSH", None)
sys.path.insert(0, HERE)
import cfg  # noqa: E402

cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "sites"))
sys.path.insert(0, os.path.join(CORE, "monitor"))
import common as C  # noqa: E402
import proto  # noqa: E402
import relay_remote as RM  # noqa: E402
import remote as R  # noqa: E402
from testdata.sample import mounted_step  # noqa: E402

T = fixture.tmpdir(prefix="test_real_ssh_")


ok = fixture.ok


# ---------------- the destination is this machine ----------------
NAME = next(n for n, m in RM.M.MACHINES.items() if m.get("scheduler") == "resident")
ROOT = os.path.join(T, "root dir")
RM.M.MACHINES[NAME].update(ssh=HOST, root=ROOT, ssh_master=False, agent=False)
mark = os.path.join(T, "this machine")
token = secrets.token_hex(16)
with open(mark, "w") as f:
    f.write(token)
rc, out, err = C.run_on(NAME, f"cat {shlex.quote(mark)}", timeout=60)
if rc != 0 or out != token:
    print(f"FAIL:TQTEST_SSH_HOST={HOST} must log into this machine as this user without a prompt "
          f"(exit {rc}: {(err or out).strip()[-300:]})")
    sys.exit(1)
ok(f"{HOST} reaches this machine (reads a file just written here) with the production ssh options {C.SSH_OPTS}", True)

# Use an isolated ControlPath, so this check cannot reuse or terminate a pre-existing master.
socket_path = os.path.join(T, "control")
with patch.object(C, "SSH_OPTS", [*C.SSH_OPTS, "-S", socket_path]), patch.dict(RM.M.MACHINES[NAME], ssh_master=True):
    master = subprocess.Popen([*C.real_ssh_argv(), "-M", "-N", "-o", "ControlPersist=no", HOST], stdin=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 15
        while not os.path.exists(socket_path) and master.poll() is None and time.monotonic() < deadline:
            time.sleep(.05)
        rc, out, err = C.run_on(NAME, "echo reused", timeout=10)
        ok("ssh_master: commands can reuse the configured master", rc == 0 and out == "reused\n")
    finally:
        master.terminate()
        master.wait(timeout=10)
    rc, out, err = C.run_on(NAME, "echo unexpected", timeout=10)
    ok("ssh_master: a lost master cannot trigger a new login", rc == 255 and not out)

# ---------------- common.run ----------------
tricky = "x='a b'; printf '%s|' \"$x\" '$HOME' \"it's\" \"$((6*7))\"\necho\necho line2"
lo, rem = C.run(tricky), C.run_on(NAME, tricky)
ok("common.run_on: quotes, $ and newlines come out the same as running locally", rem[0] == 0 and rem[1] == lo[1] == "a b|$HOME|it's|42|\nline2\n")
rc, home, _ = C.run_on(NAME, 'printf %s "$HOME"')
rc2, out, _ = C.run_on(NAME, "printf %s " + R.q("~/a b"))
ok("common.run_on: a leading ~ (remote.q) is expanded by the other side, the rest stays quoted", rc == rc2 == 0 and home.startswith("/")
   and out == home + "/a b")
data = "".join(f"line {i} ü\n" for i in range(20000))
rc, out, _ = C.run_on(NAME, "sha256sum", input=data)
ok("common.run_on: stdin reaches the other side whole", rc == 0 and out.split()[0] == hashlib.sha256(data.encode()).hexdigest())
ok("common.run_on: exit codes pass through", [C.run_on(NAME, f"exit {n}")[0] for n in (0, 1, 7)] == [0, 1, 7])
with patch.dict(RM.M.MACHINES[NAME], ssh="taskq-no-such-host.invalid"):
    ok("common.run_on: an ssh destination that does not resolve -> 255", C.run_on(NAME, "true", timeout=60)[0] == 255)
nap = f"sleep 300.{os.getpid()}"  # a command line only this test runs
t0 = time.time()
rc, out, _ = C.run_on(NAME, f"{nap}; echo late", timeout=25)
took = time.time() - t0
left = subprocess.run(["pgrep", "-f", "-x", nap], capture_output=True, text=True).stdout.split()
ok(f"common.run_on: the remote timeout ends a stuck command over there ({int(took)} s, exit 124), nothing left running",
   rc == proto.EXIT["timeout"] and "late" not in out and took < 24 and not left)

# ---------------- health.run_on ----------------
import health as H  # noqa: E402

_pm = next(n for n, m in H.M.MACHINES.items() if m.get("scheduler") == "resident")
H.M.MACHINES[_pm] = dict(H.M.MACHINES[_pm], ssh=HOST, agent=False)  # reached over the real ssh (mtab.via)
rc, out = H.run_on(_pm, 'a=$(echo "hi there")\necho "A|$a"\necho "B|$((6*7))"\n', timeout=60)
ok("health.run_on: a script on stdin through bash -s", rc == 0 and out == "A|hi there\nB|42\n")

# ---------------- deploy and operate a bundle in a remote root with spaces ----------------
import relay  # noqa: E402

source = os.path.join(T, "bundle")
fixture.store_bundle(source)
relay.deploy(NAME, "a" * 16, os.path.join(source, proto.ROOT["current"]))
rc, out, err = C.run_on(NAME, 'printf "%s|%s" "$(pwd)" "$PATH"', input="")
ok("common.run_on: runs over ssh in the login dir", rc == 0 and out.split("|")[0] == home)
key = "ssh/a@1"
sp = dict(mounted_step(key), cmd="echo 'hi there' > out.txt")
copy = sp["out"]
path = os.path.join(ROOT, proto.ROOT["data"], copy, "a.txt")
os.makedirs(os.path.dirname(path))
with open(path, "wb") as f:
    f.write(b"12345")
meta = [5, os.stat(path).st_mtime_ns, C.sha256(path)]
files = [[copy + "/" + name, *meta] for name in ("a.txt", "absent.txt")]
fixture.delivered(ROOT, copy)
request = fixture.copy_request(key, copy, files)
res = RM.op(NAME, "prepare_copy", request, timeout=120)
ok("relay_remote.op prepare_copy: the bundle checks a workspace inventory over ssh and requests the whole unaccepted root",
   set(res["missing"]) == {copy + "/absent.txt", copy + "/a.txt"})
# Both ends are on this machine. Stage the requested files locally, then verify the delivery over ssh.
workspace = os.path.join(T, "workspace")
os.mkdir(workspace)
for rel, *_ in files:
    shutil.copy2(path, os.path.join(workspace, os.path.basename(rel)))
fixture.receive(ROOT, dict(res, files=res["missing"]), request, dict(sp, ws=workspace))
receipt = RM.op(NAME, "prepare_copy", dict(request, inbox=res["inbox"]), timeout=120, check="recheck")
try:
    RM.op(NAME, "no_such_operation", {}, timeout=120)
    got = None
except RuntimeError as e:
    got = e
ok("relay_remote.op: an operation the bundle there lacks -> RuntimeError with site_ops' usage line", got is not None and "usage: site_ops.py" in str(got))
r1 = RM.edit(NAME, "add", key, nice=0, spec=sp, proof=receipt["proof"])
r2 = RM.verify(NAME, [sp], {key: dict(added=r1.added)})[key]
st = RM.op(NAME, "status", dict(sched="resident"))["taskq"]
keys = [t["key"] for t in st["tasks"]]
ok("relay_remote.edit: add and verify one frozen definition over ssh, status reads it back",
   r1.status == r2.status == "ok" and r1.added == r2.added and keys == [key]
   and st["tasks"][0]["spec"]["cmd"] == sp["cmd"], (r1, r2, keys))

# ---------------- tunnel.listing: size and mtime of files there, in one ssh command ----------------
sys.path.insert(0, os.path.join(CORE, "sync"))
import tunnel  # noqa: E402

src = os.path.join(T, "src dir")
files = {"a/b c.bin": os.urandom(3000), "top's.txt": b"top\n", "d e/f.txt": b"x" * 10}
for p, b in files.items():
    os.makedirs(os.path.dirname(os.path.join(src, p)), exist_ok=True)
    with open(os.path.join(src, p), "wb") as f:
        f.write(b)
want = {p: (len(b), os.stat(os.path.join(src, p)).st_mtime_ns) for p, b in files.items()}
kind, got = tunnel.listing(_pm, src)
kind2, got2 = tunnel.listing(_pm, src, ["top's.txt", "nosuch"])
ok("tunnel.listing over ssh: every file there with its size and mtime (names with spaces and quotes); only the ones asked for",
   kind == "dir" and got == want and got2 == {"top's.txt": want["top's.txt"]})

fixture.finish()

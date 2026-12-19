"""Remote operations for executors and the store: rsh (one shell command), edit (remote queue), op (one site_ops.py
operation) and store_op. Hub-side bookkeeping is in relay_store.py, staging and fetching in relay_transfer.py, planning in
relay.py.
The remote root R layout, marker files and timing constants are in proto.py (ROOT, MKDIRS, QUEUE, claim_alive); operations
run inside the bundle in use (code/current), local machines too (ssh=None)."""
import json
import os
import re
import shlex
import subprocess
import sys
from typing import NamedTuple

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import proto  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import common as C  # noqa: E402
import remote as R  # noqa: E402


class OperationError(RuntimeError):
    """Keep the remote diagnostic local. Only reason is suitable for an alert."""

    def __init__(self, message, reason):
        super().__init__(message)
        self.reason = reason


def failure_reason(rc, err):
    if rc in (124, proto.EXIT["timeout"]):
        return "operation timed out"
    if rc == 255:
        return "transport or command launch failed"
    if "ModuleNotFoundError:" in err:
        return "executor program failed (ModuleNotFoundError)"
    if "Traceback (most recent call last):" in err:
        return "executor program raised an exception"
    if "cannot read a complete task queue" in err:
        return "executor queue is incomplete"
    return f"executor command failed (exit {rc})"


class OldBundle(RuntimeError):
    """The bundle in use on that machine has no such script (it is older than this core); bundle None: there is no bundle in use
    there yet (a new root, before a pass first pushes one)."""

    def __init__(self, bundle, script, what):
        self.bundle = bundle
        super().__init__(f"the bundle {bundle} on that machine has no {script} {what}" if bundle else
                         f"that machine has no bundle in use yet, so no {script} {what} (the next pass pushes one)")


ERR_LINE = re.compile(r"(?:[\w.]*(?:Error|Exception)\b|错误|[\w.-]+: (?:error|错误))")  # start of an error line: exception name (last line of a Traceback), the Chinese word for error, "<program>: error"; the Chinese alternative stays because other programs print it, not our format


def err_tail(text, n=300, own=()):
    """Output from a remote failure → a readable excerpt: the last n chars; when the last error line (matching ERR_LINE, or
    starting with one of own: site_ops reports its own errors as "<op>: reason") is not in there (pushed out by later progress
    output), put it in front."""
    t = (text or "").strip()
    tail = t[-n:]
    hit = next((x for x in (ln.strip() for ln in reversed(t.splitlines())) if ERR_LINE.match(x) or x.startswith(tuple(own))), None)
    return f"{hit[:n]} …… {tail}" if hit and hit not in tail else tail


def root(name):
    return M.machine(name)["root"].rstrip("/")


def unreachable(name):
    """Why not to contact that machine now, None to go ahead: paused (taskq pause); its agent has not called lately (agent=True);
    its persistent ssh connection is down (ssh_master: opening another could fail its sign-in, and repeated failures lock the
    account). Other ways there count as reachable: a failed connection shows where it is used."""
    m = M.machine(name)
    if M.paused(name):
        return "paused"
    if name == M.whoami():
        return None
    try:
        if m.get("agent"):
            down = subprocess.run([C.XSSH, "--machine", name, "-O", "check"], capture_output=True, timeout=30).returncode
            return "its agent has not called lately" if down else None
        if m.get("ssh_master") and m.get("ssh"):
            return None if C.master_up(m["ssh"]) else "its persistent ssh connection is down"
    except subprocess.TimeoutExpired:
        return "its connectivity check timed out"
    except OSError:
        return "its connectivity check could not start"
    return None


def current_bundle(name):
    """Remote code/current → bundle name; no bundle yet (first time on a new machine) → ""; unreachable → None."""
    if unreachable(name):
        return None
    cur = f"{R.q(root(name))}/{proto.ROOT['current']}"
    rc, out, _ = rsh(name, f'if [ -e {cur} ]; then basename "$(readlink -f {cur})"; fi', timeout=30)
    return out.strip() if rc == 0 else None


def site_argv(name, cmd, timeout=300):
    """Argument list for running one shell command on an executor, the way mtab.via says (common.argv_on): here in the home dir
    with hub-only variables removed (proto.HUB_ONLY_ENV), the same as when logging in over ssh; through its resident agent
    (agent=True, xssh, sync/agent_box.py); or over ssh, with a remote timeout too. No way there: mtab.Unreachable."""
    return C.argv_on(name, cmd, timeout)


def rsh(name, cmd, input=None, timeout=300):
    return C.run_on(name, cmd, timeout, input=input)


def prefix(name, guard=None):
    """Enter the active bundle. An optional guard checks the requested script first."""
    return (f"cd {code_dir(name)} && " + (f"{guard} && " if guard else "")
            + f"TASKQ_ROOT={R.q(root(name))} TASKQ_MACHINE={shlex.quote(name)}")


def code_dir(name):
    return f"{R.q(root(name))}/{proto.ROOT['current']}"


class Edit(NamedTuple):
    status: str
    message: str = ""
    bundle: str | None = None
    added: float | None = None


def _edits(name, action, requests):
    """Only an explicit, matching reply can confirm an edit or a refusal."""
    try:
        result = op(name, "queue", dict(action=action, requests=requests), timeout=180)
        bundle, rows = result["bundle"], result["rows"]
        if (result["action"] != action or not isinstance(bundle, str) or not bundle
                or not isinstance(rows, dict) or rows.keys() != requests.keys()):
            raise ValueError("mismatched queue reply")
        replies = {}
        for key, row in rows.items():
            reply = Edit(bundle=bundle, **row)
            if (reply.status not in ("ok", "absent", "refused", "spec_refused")
                    or reply.status == "spec_refused" and action not in ("add", "verify")
                    or reply.status == "absent" and action == "add"
                    or not isinstance(reply.message, str)):
                raise ValueError("invalid queue result")
            if reply.status == "ok" or action == "remove" and reply.status == "absent":
                request = requests[key]
                expected = request["idle"][0] if request.get("idle") is not None else request.get("added", reply.added)
                if type(reply.added) not in (int, float) or not 0 < reply.added < float("inf") or reply.added != expected:
                    raise ValueError("unconfirmed executor task")
            replies[key] = reply
        return replies
    except (RuntimeError, OSError, LookupError, ValueError, TypeError, subprocess.SubprocessError) as e:
        return dict.fromkeys(requests, Edit("unknown", err_tail(str(e))))


def edit(name, action, key, **args):
    return _edits(name, action, {key: args})[key]


def verify(name, specs):
    return _edits(name, "verify", {spec["key"]: dict(spec=spec) for spec in specs})


def run_lines(argv, input, timeout, say):
    """Run a command → (exit code, stdout, stderr); pass stderr to say line by line (long transfers and backups show progress
    while running). Timeout → 124. stdin, stdout and stderr each get their own thread (communicate also reads stderr and drops
    lines when competing with the line-by-line reader)."""
    import subprocess
    import threading
    try:
        p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             encoding="utf-8", errors="replace")
    except OSError as e:
        return 255, "", f"could not start command: {e}"
    err, out, observer = [], [], []

    def pump():
        with p.stderr:
            for ln in p.stderr:
                err.append(ln)
                if not observer:
                    try:
                        say(ln.rstrip("\n"))
                    except Exception as e:  # the presentation callback must not stop pipe drainage
                        observer.append(type(e).__name__)

    def feed():
        try:
            with p.stdin:
                p.stdin.write(input or "")
        except (BrokenPipeError, OSError):
            pass

    def read():
        with p.stdout:
            out.append(p.stdout.read())

    ths = [threading.Thread(target=f, daemon=True) for f in (pump, feed, read)]
    for th in ths:
        th.start()
    rc = None
    try:
        rc = p.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            p.kill()
            p.wait(timeout=1)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            pass
    for th in ths:
        th.join(1 if rc is None else 10)
    if rc is None:
        return proto.EXIT["timeout"], "".join(out), "".join(err) + f"\ntimed out after {timeout} s"
    if any(th.is_alive() for th in ths):
        return 255, "".join(out), "".join(err) + "\ncommand exited but its output did not close"
    if observer:
        err.append(f"\nprogress callback stopped ({observer[0]}); remote diagnostics were still collected")
    return rc, "".join(out), "".join(err)


def operation_reply(out):
    """An escaped replacement character is legal data; a lossy decoded raw frame is not."""
    frames = [line for line in out.splitlines() if line.startswith(proto.JSON_MARK)]
    if len(frames) != 1 or "\ufffd" in frames[0]:
        raise ValueError("missing, ambiguous or invalid UTF-8 operation reply")
    value = json.loads(frames[0][len(proto.JSON_MARK):])
    if value is None:
        raise ValueError("empty operation reply")
    return value


def op(name, what, data=None, timeout=600, say=None):
    """Run one site_ops.py operation in the bundle in use on that machine (data as JSON on stdin) → its result.
    Failure → RuntimeError; the bundle there has no such script, or there is none → OldBundle. Local machines
    (ssh=None) run the bundle in their own root too, same as remote ones.
    say: if given, pass remote progress (stderr) to it line by line while running."""
    sh = cfg.bundle_rel("queue", "site_ops.py")
    cd = code_dir(name)
    guard = f"[ -f {shlex.quote(sh)} ] || {{ [ -d {cd} ] && basename \"$(readlink -f {cd})\"; exit {proto.EXIT['old_bundle']}; }}"
    cmd = f"{prefix(name, guard)} python3 {sh} {what}"
    argv, inp = site_argv(name, cmd, timeout), json.dumps(data)
    rc, out, err = run_lines(argv, inp, timeout, say) if say else C.run(argv, None, timeout, input=inp)
    if rc == proto.EXIT["old_bundle"]:
        raise OldBundle(out.strip().splitlines()[-1] if out.strip() else None, "site_ops.py", what)
    if rc:
        raise OperationError(f"{what} failed on {M.label(name)} ({rc}): {err_tail(err or out, own=(f'{what}: ',))}",
                             failure_reason(rc, err))
    try:
        return operation_reply(out)
    except ValueError as e:
        raise OperationError(f"{what}: {M.label(name)} returned an invalid operation reply; outcome unknown",
                             "invalid executor reply") from e


def store_op(what, data, timeout=600, say=None):
    """Run a store operation only while maintenance controls allow access."""
    name = M.store()
    if paused := M.paused(name):
        raise RuntimeError(f"store {name} is paused ({paused})")
    return op(name, what, dict(data, data=M.data()), timeout, say=say)


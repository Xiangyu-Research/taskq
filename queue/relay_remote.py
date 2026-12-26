"""Remote operations for executors and the store: edit (remote queue), op (one site_ops.py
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
import time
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


def unreachable(name, *, timeout=30):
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
            down = subprocess.run([C.XSSH, "--machine", name, "-O", "check"], capture_output=True, timeout=timeout).returncode
            return "its agent has not called lately" if down else None
        if m.get("ssh_master") and m.get("ssh"):
            return None if C.master_up(m["ssh"], timeout=timeout) else "its persistent ssh connection is down"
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
    rc, out, _ = C.run_on(name, f'if [ -e {cur} ]; then basename "$(readlink -f {cur})"; fi', timeout=30)
    return out.strip() if rc == 0 else None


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
            if reply.status == "ok" or action in ("remove", "remove-held") and reply.status == "absent":
                request = requests[key]
                expected = request["idle"][0] if request.get("idle") is not None else request.get("added", reply.added)
                if not proto.same_submission(row, expected):
                    raise ValueError("unconfirmed executor task")
            replies[key] = reply
        return replies
    except (RuntimeError, OSError, LookupError, ValueError, TypeError, subprocess.SubprocessError) as e:
        return dict.fromkeys(requests, Edit("unknown", err_tail(str(e))))


def edit(name, action, key, **args):
    return _edits(name, action, {key: args})[key]


def verify(name, specs, identities=None):
    return _edits(name, "verify", {spec["key"]: dict(spec=spec, **(identities or {}).get(spec["key"], {})) for spec in specs})


def op(name, what, data=None, timeout=600, say=None, on_items=None, check="precheck"):
    """Run one site_ops.py operation in the bundle in use on that machine (data as JSON on stdin) → its result.
    Failure → RuntimeError; the bundle there has no such script, or there is none → OldBundle. Local machines
    (ssh=None) run the bundle in their own root too, same as remote ones.
    say: if given, pass remote progress (stderr) to it line by line while running.
    check: the file operation a prepare_copy reports (proto.XFER_OPS), which only the caller knows."""
    sh = cfg.bundle_rel("queue", "site_ops.py")
    cd = code_dir(name)
    guard = f"[ -f {shlex.quote(sh)} ] || {{ [ -d {cd} ] && basename \"$(readlink -f {cd})\"; exit {proto.EXIT['old_bundle']}; }}"
    cmd = f"{prefix(name, guard)} python3 {sh} {shlex.join(proto.site_args(what))}"
    import transfer_job
    release = transfer_job.on_received(data["frm"], data.get("transfer_session")) if what == "publish" else None
    if what == "prepare_copy":
        data = dict(data, check=check)
    batch = time.time()

    def forward(line):
        if line.startswith(proto.XFER_MARK):
            import jobs
            try:
                event = json.loads(line[len(proto.XFER_MARK):])
            except ValueError:
                return
            if not isinstance(event, dict):
                return
            if release and event.get("received_session") == data["transfer_session"]:
                release()
                return
            files = event.get("phase") in ("scanning", "checking", "finalizing")
            if what == "list" and on_items:
                if "items" in event:
                    on_items(event["items"])
                if files or "items" in event:
                    return
            if what in ("inventory", "list", "prepare_copy", "publish") and files:
                channel = data["frm"] if what == "publish" else "" if what == "inventory" else name
                if event.get("op") not in {"prepare_copy": (check,), "inventory": ("scan",), "list": ("scan",),
                                           "publish": ("compare", "verify")}[what]:
                    return
                event.update(channel=channel, receiving=what in ("list", "publish"), batch=batch, last=time.time())
            jobs.transfer_update(event)
        elif say:
            say(line)

    if what in ("prepare_copy", "list"):
        with transfer_job.scope(name, sending=what == "prepare_copy"):
            rc, out, err = transfer_job.run_on(name, cmd, timeout, input=json.dumps(data), say=forward)
    else:
        rc, out, err = C.run_on(name, cmd, timeout=timeout, input=json.dumps(data), say=forward if say or what in ("inventory", "publish") else None)
    if rc == proto.EXIT["old_bundle"]:
        raise OldBundle(out.strip().splitlines()[-1] if out.strip() else None, "site_ops.py", what)
    if rc:
        raise OperationError(f"{what} failed on {M.label(name)} ({rc}): {err_tail(err or out, own=(f'{what}: ',))}",
                             failure_reason(rc, err))
    try:
        return C.json_frame(out)
    except ValueError as e:
        raise OperationError(f"{what}: {M.label(name)} returned an invalid operation reply; outcome unknown",
                             "invalid executor reply") from e


def store_op(what, data, timeout=600, say=None):
    """Run a store operation only while maintenance controls allow access."""
    name = M.store()
    if paused := M.paused(name):
        raise RuntimeError(f"store {name} is paused ({paused})")
    if what in ("send", "publish"):
        import transfer_job
        if address := transfer_job.current(data.get("to" if what == "send" else "frm")):
            data = dict(data, transfer_session=address)
    return op(name, what, dict(data, data=M.data()), timeout, say=say)


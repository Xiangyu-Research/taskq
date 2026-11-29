#!/usr/bin/env python3
"""taskq hub do: run one action of the hub API on the hub, as the file service does for a caller (sync/web.py).

    taskq hub do <action> [--by WHO] [--scope SCOPE] < parameters.json

An action is a change to the hub queue (proto.API_ACTIONS): its parameters, a JSON object on stdin (proto.API_ARGS), become
the arguments of taskq <action>, run here for WHO (TASKQ_BY, so its EV_OP events and switches name the caller). Prints one
line of JSON, API_DONE: the command's exit code and the lines it printed. A request that cannot be run prints
{version, error: {kind, text}} instead and exits with 2 (bad_request, not_allowed), 3 (forbidden: SCOPE does not cover the
action) or 4 (not_found). WHO defaults to this account at this machine, SCOPE to the widest.
"""
import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402

CODES = dict(bad_request=P.EXIT["api_bad"], not_allowed=P.EXIT["api_bad"], forbidden=P.EXIT["api_forbidden"], not_found=P.EXIT["api_none"])


class Refused(Exception):
    def __init__(self, kind, text):
        super().__init__(text)
        self.kind, self.text = kind, text


def value(k, v):
    """One parameter's value -> it as taskq <action> takes it; raises Refused."""
    kind, _, _ = P.API_ARGS[k]
    longest = P.API_PARAMS[1]

    def text(x):
        return isinstance(x, str) and x != "" and len(x) <= longest and x.isprintable()
    ok = {"int": isinstance(v, int) and not isinstance(v, bool), "bool": isinstance(v, bool), "text": text(v),
          "[text]": isinstance(v, list) and len(v) > 0 and all(map(text, v))}[kind]
    if not ok:
        what = dict(int="a whole number", bool="true or false", text=f"text of 1 to {longest} printable characters",
                    **{"[text]": f"a list of texts of 1 to {longest} printable characters"})[kind]
        raise Refused("bad_request", f"{k} must be {what}")
    return v


def argv_of(name, params, scope=None):
    """An action and the parameters of its request -> the arguments of taskq <name>; raises Refused."""
    if name not in P.API_ACTIONS:
        if name in P.API_DOCS:
            raise Refused("not_allowed", f"{name} is a document: read it (GET)")
        raise Refused("not_found", f"no action {name} (there are: {', '.join(P.API_ACTIONS)})")
    needs, takes, need, _ = P.API_ACTIONS[name]
    if scope is not None and not P.covers(scope, need):
        raise Refused("forbidden", f"{name} needs the scope {need}; this caller has {scope}")
    if not isinstance(params, dict):
        raise Refused("bad_request", "the body must be a JSON object of parameters")
    for k in params:
        if k not in needs + takes:
            raise Refused("bad_request", f"{name} takes no parameter {k} (it takes: {', '.join(needs + takes)})")
    for k in needs:
        if k not in params:
            raise Refused("bad_request", f"{name} needs {k}")
    out, rest = [], []
    for k in needs + takes:
        if k not in params:
            continue
        v, (kind, flags, _) = value(k, params[k]), P.API_ARGS[k]
        if not flags:
            rest = list(v) if kind == "[text]" else [str(v)]
        elif kind == "bool":
            out += [flags[0]] if v else []
        else:
            out += [flags[0], str(v)]
    return out + (["--", *rest] if rest else [])


def run(name, args, who):
    """taskq <name> <args> here for who -> API_DONE."""
    env = dict(os.environ, TASKQ_BY=who)
    env.pop("TASKQ_DRY", None)
    try:
        r = subprocess.run([sys.executable, os.path.join(CORE, "bin", "taskq"), name, *args], env=env, stdin=subprocess.DEVNULL,
                           capture_output=True, timeout=P.API_DO_TIMEOUT)
        rc, out, err = r.returncode, r.stdout, r.stderr
    except subprocess.TimeoutExpired as e:
        rc, out, err = 124, e.stdout or b"", (e.stderr or b"") + f"taskq {name} did not finish within {P.API_DO_TIMEOUT} s and was stopped\n".encode()

    def lines(b):
        return b.decode("utf-8", "replace").splitlines()
    return dict(zip(P.API_DONE, (P.API_VERSION, name, rc, lines(out), lines(err))))


def refusal(kind, text):
    return dict(zip(P.API_ERROR, (P.API_VERSION, dict(kind=kind, text=text))))


def out(o):
    sys.stdout.flush()
    sys.stdout.buffer.write(json.dumps(o, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
    sys.stdout.buffer.flush()


def main(argv):
    import views
    ap = argparse.ArgumentParser(prog="taskq hub do", formatter_class=argparse.RawDescriptionHelpFormatter,
                                 description=__doc__.split("\n\n")[0].split(": ", 1)[1] + "\nIts parameters: a JSON object on stdin.",
                                 epilog="\n".join(["actions:", *views.action_list(), "", f"Fields: queue/proto.py (API_ACTIONS, API_ARGS, API_DONE). Exit "
                                                   f"codes: 0 the action ran (its own exit code is rc), {CODES['bad_request']} bad_request or not_allowed, "
                                                   f"{CODES['forbidden']} forbidden, {CODES['not_found']} not_found."]))
    ap.add_argument("action")
    ap.add_argument("--by", help="who it runs for (default: this account at this machine)")
    ap.add_argument("--scope", choices=list(P.API_SCOPES), default=list(P.API_SCOPES)[-1], help="the caller's scope (default: the widest)")
    a = ap.parse_args(argv)
    import switches
    import taskq
    if taskq.here() != taskq.queue_host():
        print(f"taskq hub do: runs on the hub ({taskq.queue_host()}); this is {taskq.here()}", file=sys.stderr)
        return P.EXIT["no_queue"]
    if sys.stdin.isatty():
        print("taskq hub do: reading the parameters (a JSON object) from stdin; end with Ctrl-D", file=sys.stderr)
    raw = sys.stdin.buffer.read(P.API_BODY + 1)
    try:
        if len(raw) > P.API_BODY:
            raise Refused("bad_request", f"the parameters are longer than {P.API_BODY} bytes")
        try:
            params = json.loads(raw.decode("utf-8")) if raw.strip() else {}
        except (UnicodeDecodeError, ValueError):
            raise Refused("bad_request", "the parameters are not JSON (UTF-8)") from None
        args = argv_of(a.action, params, a.scope)
    except Refused as e:
        out(refusal(e.kind, e.text))
        return CODES[e.kind]
    out(run(a.action, args, a.by or switches.by()))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

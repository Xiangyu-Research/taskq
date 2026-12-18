#!/usr/bin/env python3
"""Read-only JSON commands: tests and scripts read config-derived values without importing core modules.
One JSON line with version; fields are proto MSHOW_*, EXP_STEPS_*, RELAY_* (add-only); --json is optional.
Errors: bad spec or plugin check exit 1 on stderr, bad args 2, not in a table 4 (proto.EXIT["gone"]).
"""
import argparse
import json
import math
import os
import sys
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for d in ("sites", "monitor"):
    sys.path.insert(0, os.path.join(CORE, d))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402


def _line(obj):
    print(json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str, allow_nan=False))


def _fail(msg, rc=1):
    print(msg, file=sys.stderr)
    return rc


# ---------------- taskq machines show ----------------
def machine_json(n):
    import remote as R
    import spec as S
    M = cfg.mtab()
    m = M.machine(n)
    ws = M.workers(n)
    t = cfg.executors().get(m["scheduler"]) if m["root"] else None
    cmds = {w["id"]: c for w in ws if t and (c := t.worker_cmd(n, w))}
    return dict(name=n, label=m["label"], scheduler=m["scheduler"], roles=list(M.roles(n)), executor=M.is_exec(n),
                paused=M.paused(n), kinds=list(M.kinds(n)), workers=ws, worker_cmds=cmds,
                root=m["root"], root_q=R.q(m["root"]) if m["root"] else None, ready_envs=sorted(M.ready_envs(n)),
                activate={e: M.activate(n, e) for e in m["envs"] or {}}, task_sh=S.machine_vars(n))


def spec_json(env):
    import envs as EV
    M = cfg.mtab()
    errors, base, torch = [], None, {}
    try:
        sp = EV.load(env)
        base = sp.get("base")
        torch = {k: (v or {}).get("index_url") for k, v in (sp.get("torch") or {}).items()}
    except Exception as e:  # noqa: BLE001  a description must not break unrelated environments
        errors.append(f"{type(e).__name__}: {e}")
    try:
        digest = M.spec_hash(env)
    except Exception as e:  # noqa: BLE001  hashes include transitive lock files
        digest = None
        errors.append(f"cannot calculate hash ({type(e).__name__})")
    return dict(hash=digest, base=base, torch=torch, error="; ".join(errors) or None)


def machines_show(argv):
    ap = argparse.ArgumentParser(prog="taskq machines show", description="values the core computes from the machine table (one JSON line, proto.MSHOW_*)")
    ap.add_argument("names", nargs="*", metavar="NAME", help="only these machines (default: all in the machine table)")
    ap.add_argument("--json", action="store_true", help="one JSON line (this is the default)")
    a = ap.parse_args(argv)
    import glob
    M = cfg.mtab()
    every = list(M.MACHINES)
    bad = [n for n in a.names if n not in every]
    if bad:
        return _fail(f"not in the machine table: {', '.join(bad)} (have: {', '.join(every)})", proto.EXIT["gone"])
    specs = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(M.SPECS, "*.yml")))
    return dict(version=proto.VERSION, hub=M.hub(), machines={n: machine_json(n) for n in a.names or every},
                specs={s: spec_json(s) for s in specs})


def nonfinite(_):
    raise ValueError("non-finite numbers are not valid spec values")


def finite_float(text):
    x = float(text)
    return x if math.isfinite(x) else nonfinite(text)

def _spec_arg(text):
    import spec as S
    raw = json.loads(sys.stdin.read() if text == "-" else text, parse_constant=nonfinite, parse_float=finite_float)
    if not isinstance(raw, dict) or "key" not in raw:
        raise ValueError("expected a resolved spec (the output of taskq spec resolve)")
    s = S.from_sent(raw)
    if not isinstance(s.get("params"), dict):
        raise ValueError("params must be an object")
    for name in ("pick", "verify", "inputs_cmd"):
        if s.get(name) is not None and not isinstance(s[name], str):
            raise ValueError(f"{name} must be a string")
    return s


def spec_relay(argv, which):
    ap = argparse.ArgumentParser(prog=f"taskq spec {which}",
                                 description=("what sending this task needs (read-only)" if which == "export" else "check fetched results, place them in --dst") + " (one JSON line)")
    ap.add_argument("--spec", required=True, help="resolved spec (JSON; - = stdin)")
    ap.add_argument("--root", required=True, help="hub data dir")
    if which == "import":
        ap.add_argument("--src", required=True, help="fetched files (real relative paths)")
        ap.add_argument("--dst", required=True, help="checked files go here")
    ap.add_argument("--json", action="store_true", help="one JSON line (this is the default)")
    a = ap.parse_args(argv)
    import names as N
    import spec as S
    try:
        sp = _spec_arg(a.spec)
    except (ValueError, RecursionError) as e:  # includes JSONDecodeError
        ap.error(f"--spec: {e}")
    try:
        if which == "export":
            ex = N.export(sp, a.root)
            return dict(version=proto.VERSION, params=ex["params"], files=[list(f) for f in ex["files"]],
                        texts=ex["texts"], views=ex["views"], outs=ex["outs"], cleanup=ex["cleanup"], logs=S.outputs(sp)["logs"])
        return dict(version=proto.VERSION, written=N.import_(sp, a.src, a.dst, a.root))
    except (N.RelayError, S.SpecError, ValueError, KeyError) as e:
        return _fail(f"{type(e).__name__}: {e}")


CMDS = {"machines-show": machines_show,
        "spec-export": lambda argv: spec_relay(argv, "export"), "spec-import": lambda argv: spec_relay(argv, "import")}


def main(argv):
    if not argv or argv[0] not in CMDS:
        print(__doc__, file=sys.stderr)
        return 2
    cmd, args = CMDS[argv[0]], argv[1:]
    if proto.given(args, ("--help", "-h")):  # parse and display help before reading extensions
        return cmd(args)
    with redirect_stdout(sys.stderr):
        cfg.use_config()
        result = cmd(args)
    if isinstance(result, int):
        return result
    try:
        _line(result)
    except (ValueError, TypeError, RecursionError):
        return _fail("cannot produce a standard JSON document from the configured values")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

#!/usr/bin/env python3
"""Read-only JSON commands: tests and scripts read config-derived values without importing core modules.
One JSON line with version; fields are proto MSHOW_*; --json is optional.
Errors: bad spec or plugin check exit 1 on stderr, bad args 2, not in a table 4 (proto.EXIT["gone"]).
"""
import argparse
import json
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
    M = cfg.mtab()
    m = M.machine(n)
    ws = M.workers(n)
    t = M.capability(m)
    cmds = {w["id"]: c for w in ws if t and (c := t.worker_cmd(n, w))}
    return dict(name=n, label=M.label(n), scheduler=m["scheduler"], roles=list(M.roles(n)), executor=t is not None,
                paused=M.paused(n), kinds=list(M.worker_kinds(ws)), workers=ws, worker_cmds=cmds,
                root=m["root"], root_q=R.q(m["root"]) if m["root"] else None, manual_envs=sorted(M.ready_envs(n)),
                activate={e: M.activate(n, e) for e in m["envs"] or {}})


def spec_json(env):
    import envs as EV
    errors, base, torch = [], None, {}
    try:
        sp = EV.load(env)
        base = sp.get("base")
        torch = {k: (v or {}).get("index_url") for k, v in (sp.get("torch") or {}).items()}
    except Exception as e:  # noqa: BLE001  a description must not break unrelated environments
        errors.append(f"{type(e).__name__}: {e}")
    try:
        digest = EV.spec_hash(env)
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
    import machine_name
    M = cfg.mtab()
    every = list(M.MACHINES)
    try:
        a.names = [machine_name.user_key(n) for n in a.names]
    except ValueError as e:
        ap.error(str(e))
    bad = [n for n in a.names if n not in every]
    if bad:
        return _fail(f"not in the machine table: {', '.join(bad)} (have: {', '.join(every)})", proto.EXIT["gone"])
    specs = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(M.SPECS, "*.yml")))
    return dict(version=proto.MSHOW_VERSION, hub=M.hub(), machines={n: machine_json(n) for n in a.names or every},
                specs={s: spec_json(s) for s in specs})


CMDS = {"machines-show": machines_show}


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

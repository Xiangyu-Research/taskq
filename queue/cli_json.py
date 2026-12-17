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
from concurrent.futures import ThreadPoolExecutor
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


# ---------------- taskq exp steps ----------------
LEVELS = ("task", "group", "final")


def exp_steps(argv):
    ap = argparse.ArgumentParser(prog="taskq exp steps", description="experiment table steps with commands filled from names (one JSON line, proto.EXP_STEPS_*)")
    ap.add_argument("--exp", nargs="+", metavar="ID", help="only these experiments (FINAL is not listed)")
    ap.add_argument("--key", nargs="+", metavar="KEY", help="for per-task steps, only these tasks (experiment-level steps and FINAL are not listed)")
    ap.add_argument("--level", nargs="+", choices=LEVELS, help="only these levels: task (per task), group (experiment level), final")
    ap.add_argument("--data", help="{data} in commands (default: this machine's data dir; left as {data} when absent)")
    ap.add_argument("--done", action="store_true", help="check under --data whether each step is done (all done files under the first output exist)")
    ap.add_argument("--needs", action="store_true", help="really run steps with inputs_cmd and list the inputs they print")
    ap.add_argument("--json", action="store_true", help="one JSON line (this is the default)")
    a = ap.parse_args(argv)
    import experiments as E
    import spec as S
    from flow import compile as FC
    from flow.model import EACH, GATHER, GLOBAL
    data = a.data or S.local_data()
    if (a.done or a.needs) and not data:
        return _fail("--done and --needs need the data dir: pass --data, or set TASKQ_DATA")
    data = os.path.abspath(os.path.expanduser(data)) if data else "{data}"
    if a.done:
        try:
            with os.scandir(data) as entries:
                next(entries, None)
        except (OSError, ValueError) as e:
            return _fail(f"cannot read data dir {data}: {e}", proto.EXIT["done_unreadable"])
    levels = set(a.level or LEVELS)
    if a.key:
        levels &= {"task"}
    level = {EACH: "task", GATHER: "group", GLOBAL: "final"}
    try:
        bad = [x for x in a.exp or [] if E.experiment(x) is None]
        bad += [k for k in a.key or [] if k not in E.tasks()]
        if bad:
            return _fail(f"not in the experiment table: {', '.join(bad)}", proto.EXIT["gone"])
        flow = FC.build()
    except S.SpecError as err:
        return _fail(str(err))
    out = []
    for i in flow.instances.values():
        lv = level.get(i.scope)
        if lv not in levels or (a.exp and i.exp not in a.exp) or (a.key and i.task not in a.key):
            continue
        try:
            out.append(step_row(i, lv, a.done, data))
        except OSError as e:
            return _fail(f"cannot read completion markers for {i.id}: {e}", proto.EXIT["done_unreadable"])
    if a.needs:
        need_rows(out, [flow.instances[r["id"]] for r in out], data)
    return dict(version=proto.VERSION, data=data, steps=out, errors=flow.errors)


def _fill_data(text, data):
    """A step's cmd (names filled by flow/compile.py) -> {data} and {repo} expanded too."""
    import spec as S
    return S.fill(text, dict(data=data, repo=cfg.REPO), keep=())


def step_row(i, lv, done, data):
    import experiments as E
    import site_ops as SO
    st = i.step
    row = dict(level=lv, exp=i.exp or None, key=i.task or None, id=i.id, name=st["name"], cmd=None, names=E.jsonable(i.names),
               out=list(i.outputs), inputs=list(i.inputs), done=None, needs=None, error="; ".join(i.errors) or None)
    try:
        row["cmd"] = _fill_data(st["cmd"], data)
    except Exception as e:  # noqa: BLE001
        row["error"] = row["error"] or f"cannot fill cmd: {e}"
    if done and i.outputs and not i.errors:
        row["done"] = not SO.done_missing(data, i.outputs[0], proto.done_items(st["done"]))
    return row


def need_rows(rows, insts, data):
    """Steps with inputs_cmd: really run once (spec.listed_inputs, {data} = data); needs = the inputs it prints."""
    import spec as S

    def one(x):
        r, i = x
        try:
            r["needs"] = S.listed_inputs(i.step["inputs_cmd"], data, i.step.get("vars"))
        except Exception as e:  # noqa: BLE001
            r["error"] = str(e)
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(one, [(r, i) for r, i in zip(rows, insts) if i.step.get("inputs_cmd")]))


# ---------------- taskq spec export / import ----------------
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


CMDS = {"machines-show": machines_show, "exp-steps": exp_steps,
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

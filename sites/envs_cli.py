#!/usr/bin/env python3
"""Executor envs: the command line of envs.py. Runs on the hub.

    taskq site env <machine> [<env>...] [--variant V] [--wait] [-n]
                                      build envs on that machine: <env>.yml in the envs directory on its CPU, offline from its
                                      lock <env>.<variant>.lock.json, run its check, then write <env>.ok. No env
                                      named: every spec env the machine needs that is not ready, base envs first. Starts one hub
                                      job (taskq jobs; one per machine at a time) and returns; --wait builds here instead (what
                                      the job runs). Also builds a spec for an entry still listed as a venv in the machine table
                                      (before switching it). The variant comes from the table entry, default when the entry is not
                                      "spec" (--variant: one env only). -n / --dry-run: print the commands and script only
    taskq site env <machine> -n       each env's state there (ok / spec changed / not built / check failed / no space /
                                      building); builds nothing
"""
import os
import shlex
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import envs as E  # noqa: E402
import machine_name  # noqa: E402
from proto import ENV_STATE as ES  # noqa: E402


def command(name, envs, variant=None):
    """The command of the hub job that builds envs on that machine (this command with --wait)."""
    import cfg
    return " ".join(["python3", shlex.quote(cfg.local("sites", "envs_cli.py")), "env", shlex.quote(name), *map(shlex.quote, envs),
                     *(["--variant", shlex.quote(variant)] if variant else []), "--wait"])


def start(name, envs, variant, say):
    """Start one hub job (step proto.ENV_BUILD, named after the machine, the envs named in its envs) that runs this command
    with --wait → exit code."""
    import jobs
    import proto
    import refill
    cmd = command(name, envs, variant)
    what = f"{', '.join(envs) if envs else 'the envs not ready'} on {E.M.machine(name)['label']}"
    try:
        jid = refill.add(proto.ENV_BUILD, name, cmd, name, f"build of {what}", envs=list(envs))
    except jobs.Busy as e:
        say(f"an env build for {name} is running already ({e}); see taskq jobs")
        return proto.EXIT["job_busy"]
    print(f"started the build of {what}: {E.M.hub()} job {jid}. Follow it with taskq jobs (output: taskq jobs log {jid}); "
          f"states: taskq site env {name} -n")
    return 0


def wait(name, envs, variant, say):
    """Build here, one env after another (a base env must be ok before an env built on it) → exit code (the first failure's)."""
    st = E.states(name)
    if st is None:
        say(f"cannot reach {name}")
        return 1
    todo = [(k, variant or v) for k, v in E.todo(name, st, envs)]
    if not todo:
        print(f"every spec env {name} needs is ready")
        return 0
    rc = 0
    for env, v in todo:
        b = E.base_of(env)
        if b in st and st[b] != ES["ok"]:
            print(f"== {env} ({v}): not built, its base env {b} is not ready ({st[b]})", flush=True)
            rc = rc or 1
            continue
        print(f"== {env} ({v})", flush=True)
        try:
            r, out = E.build(name, env, v=v, say=lambda x: print(x, flush=True))
        except (E.EnvError, KeyError, OSError) as e:
            r, out = 2, str(e)
        print(out, flush=True)
        st[env] = ES["ok"] if r == 0 else ES["failed"]
        rc = rc or r
    return rc


def main(argv):
    import argparse
    ap = argparse.ArgumentParser(description="executor envs (runs on the hub)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("env", help="build envs on that machine as a hub job (none named: those not ready); -n without an env: each env's state")
    p.add_argument("machine")
    p.add_argument("env", nargs="*", help="<env>.yml under 'taskq path envs' (also for a venv entry of the machine table); none: every "
                   "spec env that is not ready (with -n: each env's state)")
    p.add_argument("--variant", help="variant of the one env named (default from the table entry, or default when the entry is not \"spec\")")
    p.add_argument("--wait", action="store_true", help="build here and now instead of starting a hub job")
    p.add_argument("-n", "--dry-run", action="store_true", help="print the commands and script only (without an env: each env's state)")
    a = ap.parse_args(argv)
    if a.variant and len(a.env) != 1:
        p.error("--variant needs exactly one env")
    if a.dry_run and len(a.env) > 1:
        p.error("-n takes one env at most")
    try:
        a.machine = machine_name.user_key(a.machine)
    except ValueError as e:
        p.error(str(e))
    from proto import EXIT
    say = lambda msg: print(f"{ap.prog} {a.cmd}: {msg}", file=sys.stderr)  # noqa: E731
    try:
        m = E.M.machine(a.machine)
    except KeyError:
        say(f"no {a.machine} in the machine table")
        return EXIT["gone"]
    for env in a.env:
        if env not in (m.get("envs") or {}) and E.M.spec_hash(env) is None:
            say(f"{a.machine}'s envs has no {env} and there is no spec for it (have: {', '.join(m.get('envs') or {}) or 'none'})")
            return EXIT["gone"]
    if a.dry_run and a.env:
        try:
            rc, out = E.build(a.machine, a.env[0], dry=True, v=a.variant)
        except (E.EnvError, KeyError, OSError) as e:
            say(e)
            return 2
        print(out)
        return rc
    if a.dry_run:
        st = E.states(a.machine)
        if st is None:
            say(f"cannot reach {a.machine}")
            return 1
        for k, v in st.items():
            print(f"{k}\t{v}")
        return 0
    if a.wait:
        return wait(a.machine, a.env, a.variant, say)
    return start(a.machine, a.env, a.variant, say)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

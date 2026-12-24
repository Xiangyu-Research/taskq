#!/usr/bin/env python3
"""Read environment readiness on the Hub. Only --build starts a build."""
import os
import shlex
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import envs as E  # noqa: E402
import cfg  # noqa: E402
import jobs  # noqa: E402
import machine_name  # noqa: E402
import proto  # noqa: E402

ES = proto.ENV_STATE


def sealed(name):
    """Why no environment build may start on name now (its pause, or unreadable controls), else None."""
    why = E.M.pause_set(name)
    return why and f"{E.M.machine(name)['label']} is pausing or paused ({why}): no environment build starts there"


def submit(name, envs, variant=None, *, add=None, previous=()):
    """One build job per machine, none on a pausing machine (PermissionError). Automatic retries wait a pass after an unsuccessful
    batch."""
    if why := sealed(name):
        raise PermissionError(why)
    last = next((j for j in reversed(previous or ()) if j.get("name") == f"{proto.ENV_BUILD}:{name}"), None)
    if last and last["state"] in ("failed", "stopped", "lost") and set(envs).intersection(last.get("envs") or ()):
        if time.time() - (last.get("ended") or last.get("started") or 0) < proto.PASS_EVERY:
            return None
    cmd = shlex.join(["python3", cfg.local("sites", "envs_cli.py"), "env", f"key:{name}", "--build", *envs,
                      *(["--variant", variant] if variant else []), "--wait"])
    what = f"{', '.join(envs) if envs else 'the envs not ready'} on {E.M.machine(name)['label']}"
    return (add or jobs.add)(proto.ENV_BUILD, name, cmd, name, f"build of {what}", envs=list(envs))


def start(name, envs, variant, say):
    try:
        jid = submit(name, envs, variant)
    except jobs.Busy as e:
        say(f"an env build for {name} is running already ({e}); see taskq jobs")
        return proto.EXIT["job_busy"]
    except PermissionError as e:
        say(e)
        return proto.EXIT["paused"]
    print(f"started the build on {name}: {E.M.hub()} job {jid}. Follow it with taskq jobs (output: taskq jobs log {jid}); "
          f"states: taskq site env {name}")
    return 0


def wait(name, envs, variant, say):
    """Build here, one env after another (a base env must be ok before an env built on it) → exit code (the first failure's)."""
    if why := sealed(name):
        say(why)
        return proto.EXIT["paused"]
    st = E.states(name)
    if st is None:
        say(f"cannot reach {name}")
        return 1
    todo = E.todo(name, st, envs)
    if not todo:
        print(f"every spec env {name} needs is ready")
        return 0
    rc = 0
    for env, v in todo:
        v = variant or v
        if not envs and st.get(env) == ES["unobserved"]:
            say(f"cannot verify {env} on {name}, skipping this build")
            rc = rc or 1
            continue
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
    p = sub.add_parser("env", allow_abbrev=False, description="Show each environment's state on the machine.")
    p.add_argument("machine")
    p.add_argument("--build", dest="env", nargs="*", metavar="ENV",
                   help="build named specs in one Hub job (no names: all missing specs, base environments first)")
    p.add_argument("--variant", help="override the configured variant for one named environment")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--wait", action="store_true", help="build here and now instead of starting a Hub job")
    mode.add_argument("-n", "--dry-run", action="store_true", help="preview a build (name one environment to see its script)")
    a = ap.parse_args(argv)
    if a.env is None and (a.variant is not None or a.wait or a.dry_run):
        p.error("--variant, --wait and -n require --build")
    if a.variant is not None and not E.M.base_label(a.variant):
        p.error("invalid variant name")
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
        E.M.machine(a.machine)
    except KeyError:
        say(f"no {a.machine} in the machine table")
        return EXIT["gone"]
    if a.env is None or (a.dry_run and not a.env):
        st = E.states(a.machine)
        if st is None:
            say(f"cannot reach {a.machine}")
            return 1
        if a.dry_run:
            for name, variant in E.todo(a.machine, st):
                if st.get(name) != ES["unobserved"]:
                    print(f"would build {name} ({variant})")
        else:
            for name, state in st.items():
                print(f"{name}\t{state}")
        return 0
    for env in a.env:
        if not E.M.base_label(env) or not os.path.isfile(E.M.spec_path(env)):
            say(f"no environment spec for {env!r} on {a.machine}")
            return EXIT["gone"]
    if a.dry_run:
        try:
            rc, out = E.build(a.machine, a.env[0], dry=True, v=a.variant)
        except (E.EnvError, KeyError, OSError) as e:
            say(e)
            return 2
        print(out)
        return rc
    if a.wait:
        return wait(a.machine, a.env, a.variant, say)
    return start(a.machine, a.env, a.variant, say)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

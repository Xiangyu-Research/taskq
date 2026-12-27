#!/usr/bin/env python3
"""The machine table: the project's machines.py holds data only (MACHINES, one entry per physical machine; fields in
queue/schema.py), and this module says how to use it. Core code imports mtab as M, never machines directly.

Roles: hub (hub queue, scheduling passes, no tasks), store (data dir, operated through site_ops.py), backup (directory backups),
executor (has root and scheduler, an executor type in sites/executors.py: resident workers or Slurm jobs). Worker names
(gpu<card>, cpu) and ids (<machine>-<name>) come from the executor type.

Commands:
  mtab.py whoami                 this machine's name (exit 1 when unrecognised)
  mtab.py via <name>             how this machine runs commands there: here, agent <name> or ssh <host> (via()); exit 1
                                 when it cannot, 4 when the machine is unknown
  mtab.py run <name> <command>   run one shell command through that route
  mtab.py get <name|.> <field>   field value (defaults filled in); tuples and lists joined by spaces; on this machine
                                 the path fields expand ~ (EXPAND); also code (<root>/code/current) and core (the
                                 scheduler code's root).
                                 Exit 4 when the machine is unknown, 1 when the field is unknown
  mtab.py names [role|scheduler] machine names, one per line (names resident, names exec, names hub, names backup)
  mtab.py activate <env> [name|.] shell statements that activate the env (eval "$(...)"); exit 4 when the machine or
                                 env is unknown
  mtab.py worker-activate [name|.] shell statements that activate the env the worker and its GPU fill helpers run in (worker_env);
                                 exit 4 when the machine is unknown or has no worker_env
  mtab.py fields [table...]      the config field tables (schema.TABLES names, default all)
  (taskq machines show [name...]: values computed from the table by the core, one JSON line, in queue/cli_json.py)
"""
import os
import re
import socket
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "queue"))
import cfg  # noqa: E402
cfg.use_config()
import machines as _data  # noqa: E402
import proto  # noqa: E402
import schema  # noqa: E402
from common import q  # noqa: E402

MACHINES = _data.MACHINES
KINDS = ("gpu", "cpu")
SPECS = cfg.specs_dir()
DEACT = 'if [[ -n ${VIRTUAL_ENV:-} ]]; then PATH=${PATH//"$VIRTUAL_ENV/bin:"/}; unset VIRTUAL_ENV; fi'


class FieldError(KeyError):
    """The machine table has no such field."""

    def __str__(self):
        return self.args[0]


def machine(name):
    """One machine's entry, with defaults filled in."""
    row = MACHINES[name]
    if problem := next(schema.env_errors(row.get("envs", {})), None):
        raise ValueError(f"MACHINES[{name!r}]: {problem}")
    return schema.defaults(schema.MACHINE_FIELDS, row)


def by_ssh(host):
    """Prefer a machine key, then a full destination, then a unique short hostname."""
    if host in MACHINES:
        return host
    exact = [n for n, m in MACHINES.items() if m.get("ssh") == host]
    if len(exact) > 1:
        raise ValueError(f"{host!r} is the SSH destination of several machines; choose a machine key")
    if exact:
        return exact[0]
    if "@" in host:
        return None  # an explicit username is never guessed from a hostname
    short = [n for n, m in MACHINES.items() if (m.get("ssh") or "").rsplit("@", 1)[-1] == host]
    if len(short) > 1:
        raise ValueError(f"{host!r} matches several SSH destinations; choose a machine key or the full destination")
    return short[0] if short else None


def label(name):
    """The machine's label; a name not in the table as it is."""
    return MACHINES[name]["label"] if name in MACHINES else name


def expand(path):
    return os.path.expanduser(path)


# ---------------- roles ----------------

def roles(name):
    return tuple(MACHINES[name].get("roles") or ())


def _role(r):
    got = [n for n in MACHINES if r in roles(n)]
    if len(got) != 1:
        raise LookupError(f"role {r} must match exactly one machine (now: {got or 'none'})")
    return got[0]


def hub():
    return _role("hub")


def store():
    return _role("store")


def backup_host():
    """Physical source when the store runs in a container on another machine in the table."""
    st = store()
    host = MACHINES[st].get("backup_host") or st
    if host != st and (host not in MACHINES or not local(host) or not local(st)):
        raise ValueError(f"backup_host {host!r} must share the store's filesystem")
    return host


def data():
    """The store's data dir (where results live; ~ not expanded)."""
    return MACHINES[store()]["data"]


def capability(entry):
    """The executor type supported by this entry, or None for an incomplete configuration."""
    scheduler = entry.get("scheduler")
    return cfg.executors().get(scheduler) if entry.get("root") and isinstance(scheduler, str) else None


def is_exec(name):
    return capability(MACHINES.get(name, {})) is not None


def executors():
    return [n for n in MACHINES if is_exec(n)]


def names(kind=None):
    """Machine names: kind is a role (hub, store, backup), exec (executors) or an executor type (scheduler); None = all."""
    if kind == "exec":
        return executors()
    return [n for n in MACHINES if kind is None or kind in roles(n) or (kind == MACHINES[n].get("scheduler") and is_exec(n))]


def backups():
    return names("backup")


def resident(name):
    """Its executor type keeps resident workers (RESIDENT in sites/executors.py)."""
    return getattr(capability(MACHINES[name]), "RESIDENT", False)


def probed():
    """Machines each pass probes for boots, disk and GPUs: executors with resident workers, the hub and the store."""
    return [n for n in MACHINES if resident(n) or {"hub", "store"} & set(roles(n))]


def local(name):
    """This machine shares the hub's files (ssh is None): its paths are reached directly; where its commands run, via() says."""
    return MACHINES[name].get("ssh") is None


def shares_files(name):
    """A target shares this process's filesystem only with matching identities or two Hub-local machines."""
    me = whoami()
    return me is not None and (name == me or local(name) and local(me))


class Unreachable(LookupError):
    """This machine cannot run commands on that machine."""

    def __str__(self):
        return self.args[0]


def via(name):
    """How this machine runs a command on machine name: ("here", None) when name is this machine, or when both have no ssh and
    name no agent (this machine shares the hub's host and files: commands for the hub run here); ("agent", name) through its
    resident agent (agent=True, sync/agent_box.py), as for a machine without ssh, which shares the hub's files but not its
    processes; ("ssh", host) over ssh. No way there raises Unreachable."""
    m = MACHINES[name]
    me = whoami()
    if name == me:
        return "here", None
    if m.get("agent"):
        return "agent", name
    if m.get("ssh"):
        return "ssh", m["ssh"]
    if me is not None and MACHINES[me].get("ssh") is None:
        return "here", None
    raise Unreachable(f"{name} has neither ssh nor an agent: nothing runs commands there from {me or 'a machine not in the table'}")


# ---------------- workers ----------------

def workers(name, kind=None):
    """This machine's workers (ordered): [dict(name, id, kind, gpu, cpus, slots)], as its executor type gives them
    (sites/executors.py; resident: one per workers entry; slurm: one per jobs entry); not an executor → []."""
    m = machine(name)
    t = capability(m)
    out = t.workers(name, m) if t else []
    return [w for w in out if kind is None or w["kind"] == kind]


def worker_kinds(ws):
    have = {w["kind"] for w in ws}
    return tuple(k for k in KINDS if k in have)


def kinds(name):
    """Task kinds this machine can run (ordered)."""
    return worker_kinds(workers(name))


def worker_env(w):
    """A resident worker's env vars {name: value} (cards; the worker reads its slots and cpus from the machine table itself)."""
    V = proto.RUN_VARS
    return {V["worker"]: w["id"], V["device"]: w["kind"], "CUDA_VISIBLE_DEVICES": w["gpu"] or ""}


# ---------------- pause ----------------

def paused(name, t=None):
    """Why the hub makes no regular contact with this machine now: its pause is complete (or the controls cannot be read);
    None when it is not paused or still winding down (pausing)."""
    try:
        import switches
    except ImportError:
        return None
    return switches.Controls.read(t).contact(name)


def pause_set(name, t=None):
    """Why nothing new starts on this machine for a pause (pausing or paused, or the controls cannot be read), else None."""
    try:
        import switches
    except ImportError:
        return None
    p = switches.pause(name, t)
    return p and p["why"]


# ---------------- this machine, paths ----------------

def whoami():
    """This machine's name: env var TASKQ_MACHINE (set by bundles and workers); else the hostname if it matches exactly
    one machine; else None."""
    e = os.environ.get("TASKQ_MACHINE")
    if e:
        return e if e in MACHINES else None
    h = socket.gethostname().split(".")[0]
    hit = [n for n, m in MACHINES.items() if re.fullmatch(m["hostname"], h)]
    return hit[0] if len(hit) == 1 else None


def code(name):
    """This machine's bundle (~ not expanded): <root>/code/current; machines without a root (hub only) → None (run from the repo)."""
    r = MACHINES[name].get("root")
    return r.rstrip("/") + "/" + proto.ROOT["current"] if r else None


def core(name):
    """The scheduler code's root on this machine (~ not expanded): with a root → <code>/scripts/taskq inside the bundle
    (cfg.bundle_rel); without → the repo clone's same place as here; neither → None."""
    c = code(name)
    if c:
        return c + "/" + cfg.bundle_rel()
    r = machine(name)["repo"]
    return r.rstrip("/") + "/" + cfg.CORE_REL if r else None


def env_root(name):
    """"spec" envs are built under this dir (~ not expanded): <root>/envs."""
    return MACHINES[name]["root"].rstrip("/") + "/" + proto.ROOT["envs"]


def machine_of_jobtag(tag):
    """A job name from the task logs → the label of the machine whose executor type owns it (owns_jobtag in sites/executors.py);
    several machines (a job id any of them could have given) → their labels' common prefix, else their type's name; none → the tag."""
    own = [n for n, m in MACHINES.items() if (owns := getattr(capability(m), "owns_jobtag", None)) and owns(n, tag)]
    labels = sorted({MACHINES[n]["label"] for n in own})
    if len(labels) <= 1:
        return labels[0] if labels else tag
    return os.path.commonprefix(labels).strip() or "/".join(sorted({MACHINES[n]["scheduler"] for n in own})).title()


# ---------------- envs ----------------

is_spec = schema.is_spec
base_label = schema.env_label


def spec_dir(env):
    """Where env's spec and locks are: the configured specs directory or, for a workspace env (proto.is_ws_env), the
    hub state dir's proto.WS_ENVS."""
    return cfg.state(proto.WS_ENVS) if proto.is_ws_env(env) else SPECS


def spec_path(env):
    return os.path.join(spec_dir(env), f"{env}.yml")


def lock_path(env, variant="default"):
    """The lock next to the spec: <spec_dir>/<env>.<variant>.lock.json (written by sites/envlock.py)."""
    return os.path.join(spec_dir(env), f"{env}.{variant}{proto.LOCK_SUFFIX}")


def ready_envs(name, states=None):
    """Usable declared envs: venv entries and spec entries classified as ready by envs.classify."""
    return {env for env, e in (machine(name)["envs"] or {}).items()
            if not is_spec(e) or (states or {}).get(env) == proto.ENV_STATE["ok"]}


def managed_envs(name, envs):
    """Names that need immutable versions for a task on this machine."""
    entries = machine(name)["envs"] or {}
    return {e for e in envs if is_spec(entries.get(e)) or proto.is_ws_env(e)}


def marker_state(row, digest, now):
    """The same version and publication evidence is required for dispatch, claim and launch."""
    states = proto.ENV_STATE
    if not isinstance(row, dict) or any(not isinstance(row.get(k, ""), str) for k in ("building", "failed", "ok")):
        return states["unobserved"]
    if bd := row.get("building"):
        parts = bd.split()
        if len(parts) == 2 and re.fullmatch(r"[0-9]{1,12}", parts[1]) and -60 <= now - int(parts[1]) < proto.ENV_STALE:
            return states["building"]
        return states["stopped"]
    failed = row.get("failed", "").split()
    if failed and failed[0] == digest:
        return states["nospace"] if len(failed) > 2 and failed[2] == proto.ENV_NOSPACE else states["failed"]
    if not row.get("ok"):
        return states["missing"]
    if row["ok"] != digest:
        return states["changed"]
    if "built" not in row or "active" not in row:
        return states["unobserved"]
    return states["ok"] if row["built"] == digest and row["active"] is True else states["missing"]


def spec_activation(name, env):
    return f"{DEACT}\nsource {q(env_root(name))}/{q(env)}/{proto.ENV_ACTIVATE}"


def activate(name, env):
    """Shell statements that activate env on this machine (leaving any active venv first); no such env → None."""
    e = (machine(name)["envs"] or {}).get(env) or ("spec" if proto.is_ws_env(env) else None)
    if e is None:
        return None
    return spec_activation(name, env) if is_spec(e) else f"{DEACT}\nsource {q(e[1])}/bin/activate"


def pinned_activation(name, primary, pins):
    """Validate every required managed env and activate the immutable primary prefix."""
    import time
    from common import env_markers
    if not isinstance(pins, dict) or not pins:
        raise ValueError("no pinned managed environments")
    if name not in MACHINES or not MACHINES[name].get("root"):
        raise ValueError("cannot resolve the pinned environment root")
    if managed_envs(name, [*pins, primary]) != pins.keys():
        raise ValueError("invalid pinned managed environment")
    env_dir = os.path.expanduser(env_root(name))
    state = os.path.expanduser(os.path.join(machine(name)["root"], proto.ROOT["envs_ok"]))
    for env, digest in pins.items():
        if not base_label(env) or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise ValueError("invalid pinned managed environment")
        row = env_markers(state, env_dir, env)
        if marker_state(row, digest, time.time()) != proto.ENV_STATE["ok"]:
            raise ValueError(f"{env} is not ready at the version recorded for this task")
    if primary in pins:
        primary_path = proto.env_prefix(env_dir, primary, pins[primary])
        return f"{DEACT}\nsource {q(primary_path)}/{proto.ENV_ACTIVATE}"
    old = activate(name, primary) if primary else ""
    if old is None:
        raise ValueError("the primary manual environment is not available")
    return old


def worker_activate(name):
    """Shell statements that activate the env the worker and its GPU fill helpers run in: worker_env, activated the same way as
    for tasks; none → None."""
    w = machine(name).get("worker_env")
    return activate(name, w) if w else None


# ---------------- command line ----------------

EXPAND = ("repo", "root", "data", "code", "core", "backup")  # fields mtab get expands ~ for on this machine


def _value(name, field):
    if field in ("code", "core"):  # computed: the bundle's current, this machine's scheduler code root (core())
        v = code(name) if field == "code" else core(name)
    else:
        if field not in schema.MACHINE_FIELDS:
            raise FieldError(f"no field {field} in the machine table (have: {', '.join(schema.MACHINE_FIELDS)})")
        v = machine(name)[field]
    if field in EXPAND and name == whoami() and v:
        v = expand(v) if isinstance(v, str) else (expand(v[0]),) + tuple(v[1:])
    if v is None or v is False:
        return ""
    if v is True:
        return "1"
    if isinstance(v, (tuple, list)):
        return " ".join(str(x) for x in v if x is not None)
    if isinstance(v, dict):
        return " ".join(v)
    return str(v)


def fields_text(names=None):
    """The field tables as text (taskq machines fields)."""
    def show(d):
        return "\n".join(f"  {k:<14} {t:<10} {'required' if df is schema.REQUIRED else repr(df):<22} {doc}" for k, (t, df, doc) in d.items())
    return "\n\n".join(f"{n}: {schema.TABLES[n]}\n{show(getattr(schema, n))}" for n in names or schema.TABLES)


def main(argv):
    from proto import EXIT
    prog = os.path.basename(sys.argv[0])  # mtab.py, or taskq machines
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__.split("Commands:\n")[1].replace("mtab.py", prog), file=sys.stderr if not argv else sys.stdout)
        return 2 if not argv else 0
    cmd, args = argv[0], argv[1:]
    me = whoami()

    def err(msg, rc):
        print(f"{prog} {cmd}: {msg}", file=sys.stderr)
        return rc

    def gone(name):
        if name in (".", None):
            return err("cannot tell which machine this is", 1)
        return err(f"no {name} in the machine table (have: {', '.join(MACHINES)}; this machine: {me or 'unrecognised'})", EXIT["gone"])
    usage = {"fields": "[table...]", "run": "<name> <command>", "via": "<name>", "get": "<name|.> <field>", "activate": "<env> [name|.]", "pinned-activate": "<env> <versions>", "worker-activate": "[name|.]", "names": "[role|scheduler]"}
    nargs = {"run": (2, 2), "whoami": (0, 0), "via": (1, 1), "get": (2, 2), "names": (0, 1), "activate": (1, 2), "pinned-activate": (2, 2), "worker-activate": (0, 1), "fields": (0, len(schema.TABLES))}
    if cmd not in nargs:
        return err(f"unknown command ({prog} --help)", 2)
    if proto.given(args, ("--help", "-h")):
        print(f"usage: {prog} {cmd} {usage.get(cmd, '')}".rstrip())
        return 0
    if "--" in args:
        args.remove("--")
    lo, hi = nargs[cmd]
    if not lo <= len(args) <= hi:
        print(f"usage: {prog} {cmd} {usage.get(cmd, '')}".rstrip(), file=sys.stderr)
        return 2
    if cmd == "whoami":
        if not me:
            return 1
        print(me)
    elif cmd == "run":
        import common
        if args[0] not in MACHINES:
            return gone(args[0])
        rc, out, diagnostic = common.run_on(*args, timeout=900)
        sys.stdout.write(out)
        sys.stderr.write(diagnostic)
        return rc
    elif cmd == "via":
        if args[0] not in MACHINES:
            return gone(args[0])
        try:
            how, to = via(args[0])
        except Unreachable as e:
            return err(str(e), 1)
        print(how if to is None else f"{how} {to}")
    elif cmd == "fields":
        if any(n not in schema.TABLES for n in args):
            return err(f"usage: {prog} fields [{' '.join(schema.TABLES)}]", 2)
        print(fields_text(args))
    elif cmd == "get":
        name = me if args[0] == "." else args[0]
        if name not in MACHINES:
            return gone(name)
        try:
            print(_value(name, args[1]))
        except (FieldError, ValueError) as e:
            return err(str(e), 1)
    elif cmd == "names":
        print("\n".join(names(args[0] if args else None)))
    elif cmd == "activate":
        name = me if len(args) < 2 or args[1] == "." else args[1]
        if name not in MACHINES:
            return gone(name)
        a = activate(name, args[0])
        if a is None:
            return err(f"no env {args[0]} on {name} (have: {', '.join(machine(name)['envs'] or {}) or 'none'})", EXIT["gone"])
        print(a)
    elif cmd == "pinned-activate":
        if me not in MACHINES or len(args) != 2:
            return err("cannot resolve the pinned activation on this machine", 2)
        try:
            import json
            print(pinned_activation(me, args[0], json.loads(args[1])))
        except (ValueError, KeyError) as e:
            return err(str(e), 2)
    elif cmd == "worker-activate":
        name = me if not args or args[0] == "." else args[0]
        if name not in MACHINES:
            return gone(name)
        a = worker_activate(name)
        if a is None:
            return err(f"{name} has no worker_env in the machine table", EXIT["gone"])
        print(a)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

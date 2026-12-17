#!/usr/bin/env python3
"""The machine table: the project's machines.py holds data only (MACHINES, one entry per physical machine; fields in
queue/schema.py), and this module says how to use it. Core code imports mtab as M, never machines directly.

Roles: hub (hub queue, scheduling passes, no tasks), store (data dir, operated through site_ops.py), backup (archives),
executor (has root and scheduler, an executor type in sites/executors.py: resident workers or Slurm jobs). Worker names
(gpu<card>, cpu) and ids (<machine>-<name>) come from the executor type.

Commands:
  mtab.py whoami                 this machine's name (exit 1 when unrecognised)
  mtab.py via <name>             how this machine runs commands there: here, agent <name> or ssh <host> (via()); exit 1
                                 when it cannot, 4 when the machine is unknown
  mtab.py get <name|.> <field>   field value (defaults filled in); tuples and lists joined by spaces; on this machine
                                 the path fields expand ~ (EXPAND); also code (<root>/code/current) and core (the
                                 scheduler code's root), archive (the store's destination on this backup machine).
                                 Exit 4 when the machine is unknown, 1 when the field is unknown
  mtab.py names [role|scheduler] machine names, one per line (names resident, names exec, names hub)
  mtab.py backups                machines with the backup role, one per line
  mtab.py activate <env> [name|.] shell statements that activate the env (eval "$(...)"); exit 4 when the machine or
                                 env is unknown
  mtab.py worker-activate [name|.] shell statements that activate the env the worker and GPU pad run in (worker_env);
                                 exit 4 when the machine is unknown or has no worker_env
  mtab.py fields [table...]      the config field tables (schema.TABLES names, default all)
  (taskq machines show [name...]: values computed from the table by the core, one JSON line, in queue/cli_json.py)
"""
import hashlib
import json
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
    return schema.defaults(schema.MACHINE_FIELDS, MACHINES[name])


def by_ssh(host, among=None):
    """Full configured destination first; a short hostname is usable only when unique."""
    names = tuple(MACHINES if among is None else among)
    exact = [n for n in names if MACHINES[n].get("ssh") == host]
    if len(exact) > 1:
        raise ValueError(f"{host!r} is the SSH destination of several machines; choose a machine key")
    if exact:
        return exact[0]
    if "@" in host:
        return None  # an explicit username is never guessed from a hostname
    short = [n for n in names if (MACHINES[n].get("ssh") or "").rsplit("@", 1)[-1] == host]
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


def is_exec(name):
    """Executor: has root and scheduler. A name that is not in the table → False."""
    m = MACHINES.get(name) or {}
    return bool(m.get("root") and m.get("scheduler"))


def executors():
    return [n for n in MACHINES if is_exec(n)]


def names(kind=None):
    """Machine names: kind is a role (hub, store, backup), exec (executors) or an executor type (scheduler); None = all."""
    if kind == "exec":
        return executors()
    return [n for n in MACHINES if kind is None or kind in roles(n) or kind == MACHINES[n].get("scheduler")]


def backups():
    return names("backup")


def resident(name):
    """Its executor type keeps resident workers (RESIDENT in sites/executors.py)."""
    import executors as X
    return MACHINES[name].get("scheduler") in X.resident()


def probed():
    """Machines each pass probes for boots, disk and GPUs: executors with resident workers, the hub and the store."""
    return [n for n in MACHINES if resident(n) or {"hub", "store"} & set(roles(n))]


def local(name):
    """This machine shares the hub's files (ssh is None): its paths are reached directly; where its commands run, via() says."""
    return MACHINES[name].get("ssh") is None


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
    import executors as X
    m = machine(name)
    t = X.get(m.get("scheduler"))
    out = t.workers(name, m) if t else []
    return [w for w in out if kind is None or w["kind"] == kind]


def worker(name, wid):
    """The worker with id wid on this machine; none → None."""
    return next((w for w in workers(name) if w["id"] == wid), None)


def kinds(name):
    """Task kinds this machine can run (ordered)."""
    have = {w["kind"] for w in workers(name)}
    return tuple(k for k in KINDS if k in have)


def worker_env(w):
    """A resident worker's env vars {name: value} (cards; the worker reads its slots and cpus from the machine table itself)."""
    V = proto.RUN_VARS
    return {V["worker"]: w["id"], V["device"]: w["kind"], "CUDA_VISIBLE_DEVICES": w["gpu"] or ""}


# ---------------- pause ----------------

def paused(name, t=None):
    """Reason if this machine is paused right now (taskq pause); None when absent or expired."""
    try:
        import switches
    except ImportError:
        return None
    return switches.paused(name, t)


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
    import executors as X
    own = [n for n in MACHINES if getattr(X.get(MACHINES[n].get("scheduler")), "owns_jobtag", lambda n, t: False)(n, tag)]
    labels = sorted({MACHINES[n]["label"] for n in own})
    if len(labels) <= 1:
        return labels[0] if labels else tag
    return os.path.commonprefix(labels).strip() or "/".join(sorted({MACHINES[n]["scheduler"] for n in own})).title()


# ---------------- envs ----------------

def is_spec(e):
    return e == "spec" or (isinstance(e, (tuple, list)) and len(e) > 0 and e[0] == "spec")


def spec_dir(env):
    """Where env's spec and locks are: the configured specs directory or, for a workspace env (proto.is_ws_env), the
    hub state dir's proto.WS_ENVS."""
    return cfg.state(proto.WS_ENVS) if proto.is_ws_env(env) else SPECS


def spec_path(env):
    return os.path.join(spec_dir(env), f"{env}.yml")


def lock_path(env, variant="default"):
    """The lock next to the spec: <spec_dir>/<env>.<variant>.lock.json (written by sites/envlock.py)."""
    return os.path.join(spec_dir(env), f"{env}.{variant}{proto.LOCK_SUFFIX}")


def read_lock(path):
    """One lock snapshot. Absent or malformed locks cannot establish readiness."""
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        return None
    if isinstance(d, dict) and (d.get("base") is None or isinstance(d["base"], dict) and d["base"].get("name")):
        return d


def lock_bytes(path):
    """Canonical bytes of a path or already parsed lock, excluding LOCK_UNHASHED keys."""
    d = path if isinstance(path, dict) else read_lock(path)
    if d is None:
        return None
    d = {k: v for k, v in d.items() if k not in proto.LOCK_UNHASHED}
    return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _spec_bytes(env):
    try:
        with open(spec_path(env), "rb") as f:
            return f.read()
    except OSError:
        return None


def lock_variants(env):
    """The variants of env that have a lock (sorted)."""
    import glob
    out = []
    for p in glob.glob(os.path.join(spec_dir(env), glob.escape(env) + ".*" + proto.LOCK_SUFFIX)):
        v = os.path.basename(p)[len(env) + 1:-len(proto.LOCK_SUFFIX)]
        if (read_lock(p) or {}).get("name") == env:
            out.append(v)
    return sorted(out)


MAX_BASE_CHAIN = 64
ENV_LABEL = re.compile(r"[A-Za-z0-9._+!-]+")


def base_label(x):
    return isinstance(x, str) and x not in (".", "..") and bool(ENV_LABEL.fullmatch(x))


def lock_stale(env, variant="default", *, lock=None, yml=None, _seen=(), snapshots=None):
    """Why this variant's lock no longer describes what it was made from → str; None when it does (or there is no lock): the
    spec changed after locking (spec_sha256), or for a venv the base's lock is not the one it was locked on (its base entry's
    lock_sha256) or is itself stale. Building from a stale lock would build the old env under the new hash."""
    d = lock if lock is not None else read_lock(lock_path(env, variant))
    if d is None:
        return None
    fn, again = os.path.basename(lock_path(env, variant)), f"lock it again: taskq env lock {env} --variant {variant}"
    yml = _spec_bytes(env) if yml is None else yml
    if yml is None or d.get("spec_sha256") != hashlib.sha256(yml).hexdigest():
        return f"{fn} is from an older {env}.yml ({env}.yml changed after locking); {again}"
    if snapshots is not None:
        snapshots[env, variant] = (yml, d)
    b = d.get("base")
    if b is None:
        return None
    bv = b.get("variant") or variant
    bn = b.get("name")
    if not (base_label(bn) and base_label(bv)):
        return f"{fn} has an invalid base name or variant; {again}"
    chain = (*_seen, (env, variant))
    if (bn, bv) in chain:
        return f"{fn} has a cycle in its base lock chain; {again}"
    if len(chain) >= MAX_BASE_CHAIN:
        return f"{fn} exceeds the {MAX_BASE_CHAIN}-environment base lock limit; {again}"
    bl = read_lock(lock_path(bn, bv))
    if bl is None or hashlib.sha256(lock_bytes(bl)).hexdigest() != b.get("lock_sha256"):
        return f"{fn} was locked on another lock of its base {bn} ({bn} was locked again since); {again}"
    why = lock_stale(bn, bv, lock=bl, _seen=chain, snapshots=snapshots)
    return f"{fn}: its base's lock is stale ({why})" if why else None


def locked_hash(yml, lock):
    """A validated lock pins the spec and all its bases."""
    # The child activation recipe changed: never overwrite the (older, unpinned) live prefix.
    recipe = b"\0pinned-base-v1" if lock.get("base") else b""
    return hashlib.sha256(yml + lock_bytes(lock) + recipe).hexdigest()


def spec_hash(env, variant="default", _seen=()):
    """What env is built from, as a sha256 (.ok records it, readiness compares it): the bytes of <env>.yml + the canonical
    bytes of this variant's lock. Without a lock nothing pins the rest, so the variant counts too (unless default) and, for a
    venv (base in the spec), the hashes of its base (default and every locked variant). A venv with a stale lock (lock_stale)
    takes its base's current hash too: built on an older base it is not ok, and building it says to lock it again. With
    a current lock nothing more is added (the lock pins its base's lock, which pins the base's spec). No such spec → None."""
    yml = _spec_bytes(env)
    if yml is None:
        return None
    lk = read_lock(lock_path(env, variant))
    chain = (*_seen, (env, variant))
    if len(chain) > MAX_BASE_CHAIN or (env, variant) in _seen:
        return None
    if lk is not None:
        why = lock_stale(env, variant, lock=lk, yml=yml)
        if not why:
            return locked_hash(yml, lk)
        h = hashlib.sha256(yml + lock_bytes(lk))
        base = lk.get("base") or {}
        b = base.get("name")
        variants = [base.get("variant") or variant]
        if b:
            h.update(b"\0stale base")
    else:
        h = hashlib.sha256(yml)
        if variant != "default":
            h.update(f"\0variant {variant}".encode())
        b = _base_in(yml)
        variants = ["default"] + [x for x in lock_variants(b) if x != "default"] if b else []
    if base_label(b):
        for bv in variants:
            if base_label(bv):
                h.update(f"\0base {b} {bv} {spec_hash(b, bv, chain)}".encode())
    return h.hexdigest()


def _base_in(yml):
    try:
        import yaml  # Optional on executors: valid locks already carry their structured base.
    except ImportError:
        m = re.search(r"""^base:[ \t]*["']?([^\s"'#]+)""", yml.decode("utf-8", "replace"), re.M)
        return m.group(1) if m and base_label(m.group(1)) else None
    try:
        obj = yaml.safe_load(yml)
    except yaml.YAMLError:
        return None
    b = obj.get("base") if isinstance(obj, dict) else None
    return b if base_label(b) else None


def spec_base(env):
    """The spec's base (which env a venv builds on); none → None."""
    yml = _spec_bytes(env)
    return _base_in(yml) if yml is not None else None


def spec_variant(name, env, _seen=()):
    """Which variant of env this machine uses: ("spec", variant) in the entry is it; a venv (has base) follows the
    base env's variant here, even if the matching child lock still needs to be made."""
    envs = machine(name)["envs"] or {}
    e = envs.get(env)
    if env in _seen or not (is_spec(e) or proto.is_ws_env(env)):
        return "default"
    if isinstance(e, (tuple, list)) and len(e) > 1:
        return e[1]
    b = spec_base(env)
    if b and is_spec(envs.get(b)):
        return spec_variant(name, b, (*_seen, env))
    return "default"


def ready_envs(name, states=None):
    """Usable declared envs: venv entries and spec entries classified as ready by envs.classify."""
    return {env for env, e in (machine(name)["envs"] or {}).items()
            if not is_spec(e) or (states or {}).get(env) == proto.ENV_STATE["ok"]}


def spec_activation(name, env):
    return f"{DEACT}\nsource {q(env_root(name))}/{q(env)}/{proto.ENV_ACTIVATE}"


def activate(name, env):
    """Shell statements that activate env on this machine (leaving any active venv first); no such env → None."""
    e = (machine(name)["envs"] or {}).get(env) or ("spec" if proto.is_ws_env(env) else None)
    if e is None:
        return None
    return spec_activation(name, env) if is_spec(e) else f"{DEACT}\nsource {q(e[1])}/bin/activate"


def environment_pins(name, envs):
    """Resolve immutable managed versions on the Hub, leaving manual venvs alone."""
    configured = machine(name)["envs"] or {}
    return {env: spec_hash(env, spec_variant(name, env)) for env in envs
            if is_spec(configured.get(env)) or proto.is_ws_env(env)}


def pinned_activation(name, primary, pins):
    """Validate every required managed env and activate the immutable primary prefix."""
    if not isinstance(pins, dict) or not pins:
        raise ValueError("no pinned managed environments")
    configured = machine(name)["envs"] or {}
    env_dir = os.path.expanduser(env_root(name))
    state = os.path.expanduser(os.path.join(machine(name)["root"], proto.ROOT["envs_ok"]))
    primary_path = None
    for env, digest in pins.items():
        if (not re.fullmatch(r"[A-Za-z0-9_.-]+", env) or env in (".", "..")
                or not (is_spec(configured.get(env)) or proto.is_ws_env(env))
                or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None):
            raise ValueError("invalid pinned managed environment")
        prefix = os.path.join(env_dir, f"{env}-{digest[:12]}")
        try:
            for path in (os.path.join(state, env + proto.ENV_MARK["ok"]), os.path.join(prefix, ".built")):
                with open(path) as f:
                    if f.read(128).strip() != digest:
                        raise ValueError(f"{env} is not ready at the version recorded for this task")
            if not os.path.isfile(os.path.join(prefix, proto.ENV_ACTIVATE)):
                raise ValueError(f"{env} is missing its activation script")
        except OSError:
            raise ValueError(f"{env} is not ready at the version recorded for this task") from None
        if env == primary:
            primary_path = prefix
    if primary_path:
        return f"{DEACT}\nsource {q(primary_path)}/{proto.ENV_ACTIVATE}"
    if primary and (is_spec(configured.get(primary)) or proto.is_ws_env(primary)):
        raise ValueError("the primary managed environment does not have a version in this placement")
    old = activate(name, primary) if primary else ""
    if old is None:
        raise ValueError("the primary manual environment is not available")
    return old


def worker_activate(name):
    """Shell statements that activate the env the worker (and the GPU pad) runs in: worker_env, activated the same way as
    for tasks; none → None."""
    w = machine(name).get("worker_env")
    return activate(name, w) if w else None


# ---------------- command line ----------------

EXPAND = ("repo", "root", "data", "code", "core", "backup")  # fields mtab get expands ~ for on this machine


def _value(name, field):
    if field == "archive":
        root = machine(name)["backup"]
        if not root or os.path.normpath(root) == "/":
            raise FieldError(f"{name} needs a backup directory other than /")
        return os.path.join(root, schema.backup_rel(backup_host(), expand(data())))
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
    usage = {"via": "<name>", "get": "<name|.> <field>", "activate": "<env> [name|.]", "pinned-activate": "<env> <versions>", "worker-activate": "[name|.]", "names": "[role|scheduler]"}
    nargs = {"whoami": (0, 0), "via": (1, 1), "get": (2, 2), "names": (0, 1), "backups": (0, 0), "activate": (1, 2), "pinned-activate": (2, 2), "worker-activate": (0, 1), "fields": (0, len(schema.TABLES))}
    if cmd not in nargs:
        return err(f"unknown command ({prog} --help)", 2)
    lo, hi = nargs[cmd]
    if not lo <= len(args) <= hi:
        print(f"usage: {prog} {cmd} {usage.get(cmd, '')}".rstrip(), file=sys.stderr)
        return 2
    if cmd == "whoami":
        if not me:
            return 1
        print(me)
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
    elif cmd == "backups":
        print("\n".join(backups()))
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

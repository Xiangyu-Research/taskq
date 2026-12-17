#!/usr/bin/env python3
"""Check a user's config: machine table, project file, plugins, experiment table (fields against schema.py's tables), order (dependencies),
that every task and step turns into a command to run, that a step's inputs_cmd lists its inputs, that raw data is on the store and
that an executor bundle can be built. Changes nothing; only the raw group connects to the store (read-only).

    python3 queue/check.py [--quick] [--only group...]

  --quick  skip inputs, raw and bundle (the slowest groups, which need the store)
  --only   only these groups (machines project plugins experiments flow tasks steps inputs raw bundle)
Exit code 0 = no problems, 1 = problems. Problems (and notes) go to stderr, each group's result to stdout.
"""
import argparse
import ast
import fnmatch
import glob
import json
import os
import re
import shlex
import shutil
import sys
import tempfile
import traceback
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for d in ("sites", "monitor", "sync"):
    sys.path.insert(0, os.path.join(CORE, d))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto as PR  # noqa: E402
cfg.use_config()
# Import core modules first: a project's experiment table may add plugin dirs to sys.path with a same-named recipes.py
try:  # wrong or duplicate plugin tables raise on import; report them as a plugins problem
    import recipes  # noqa: E402
    PLUGIN_ERR = None
except Exception as e:  # noqa: BLE001
    PLUGIN_ERR = e
import schema  # noqa: E402
from schema import TYPES, wrong_types, _tup, _sched  # noqa: E402

GROUPS = ("machines", "project", "plugins", "experiments", "flow", "tasks", "steps", "inputs", "raw", "bundle")
SLOW = ("inputs", "raw", "bundle")
NEED_EXPS = ("flow", "tasks", "steps", "inputs", "raw")


class Report:
    def __init__(self):
        self.problems, self.notes, self.counts = [], [], {}

    def bad(self, group, msg):
        self.problems.append((group, msg))

    def note(self, group, msg):
        self.notes.append((group, msg))

    def checked(self, group, n=1):
        self.counts[group] = self.counts.get(group, 0) + n


def _etype(t):
    """Executor type t's module; not one → None."""
    return cfg.executors().get(t)


def fields(r, g, where, d, table):
    """The fields of d: unknown, missing required and wrongly typed ones are all reported."""
    r.checked(g)
    for k in sorted(set(d) - set(table)):
        r.bad(g, f"{where}: unknown field {k} (taskq machines fields shows what may be written)")
    bad = wrong_types(d, table)
    for k, (_, df, _) in table.items():
        if k not in d and df is schema.REQUIRED:
            r.bad(g, f"{where}: missing required field {k}")
        elif k in bad:
            r.bad(g, f"{where}: {k} must be {bad[k]}, got {d[k]!r}")


# ---------------- machine table ----------------
def check_backup_paths(r, M, g):
    """Inspect local sources only. Remote directories are checked before copying."""
    local = M.whoami()
    try:
        host = M.backup_host()
        if local == M.store():
            local = host
    except LookupError:
        pass  # missing or ambiguous store reported separately
    except ValueError as e:
        r.bad(g, str(e))
    for n, m in M.MACHINES.items():
        paths = m.get("backup_paths")
        if not paths or not TYPES["strs"][0](paths):
            continue
        where = f"MACHINES[{n!r}] backup_paths"
        if "backup" not in (m.get("roles") or ()):
            r.bad(g, f"{where}: only a backup machine (role backup) takes backup_paths")
        _, errors = schema.backup_paths(paths, M.MACHINES, n, local)
        for problem in errors:
            r.bad(g, f"{where}: {problem}")


def check_machines(r):
    M = cfg.mtab()
    import tunnel as TU
    from agent import machine_id
    import machine_name
    g = "machines"
    for owner, key, label in machine_name.cross_kind_conflicts():
        r.bad(g, f"{owner}: label {label!r} is also the key of {key}; use a distinct display label")
    for n, m in M.MACHINES.items():
        where = f"MACHINES[{n!r}]"
        if m.get("agent") and not machine_id(n):
            r.bad(g, f"{where}: an agent needs a single ASCII identifier of up to 64 characters; use label for display")
        fields(r, g, where, m, schema.MACHINE_FIELDS)
        for i, w in enumerate(m.get("workers") or ()):
            if isinstance(w, dict):
                fields(r, g, f"workers[{i}] of {where}", w, schema.WORKER_FIELDS)
    for role in ("hub", "store"):
        got = [n for n in M.MACHINES if role in (M.MACHINES[n].get("roles") or ())]
        if len(got) != 1:
            r.bad(g, f"exactly one machine must have role {role}, now {got or 'none'}")
    for n in M.names("backup"):
        if not M.MACHINES[n].get("backup"):
            r.bad(g, f"MACHINES[{n!r}] is backup but has no backup set (where backups go)")
    check_backup_paths(r, M, g)
    try:
        st, hub = M.store(), M.hub()
    except LookupError:
        st = hub = None
    remote = [n for n in M.executors() if M.MACHINES[n].get("ssh") and n != st]
    locked = [n for n in M.executors() if any(M.is_spec(ev) for ev in (M.MACHINES[n].get("envs") or {}).values())]
    if hub and M.MACHINES[hub].get("ssh") is not None:
        r.bad(g, f"hub ({hub}) must have ssh None: the hub is the machine that runs the scheduler")
    if hub and M.MACHINES[hub].get("agent"):
        r.bad(g, f"hub ({hub}) has agent=True: taskq hub run runs the hub's own clock and services; agents are for other machines")
    unreached = [n for n, m in M.MACHINES.items() if n != hub and m.get("ssh") is None and not m.get("agent")
                 and (m.get("scheduler") or m.get("roles"))]
    if unreached:
        r.bad(g, f"{', '.join(unreached)} have neither ssh nor agent=True: nothing runs commands there (a machine without ssh shares "
                 f"the hub's files, not its processes)")
    clash = [n for n in M.MACHINES if any(m.get("ssh") == n for k, m in M.MACHINES.items() if k != n)]
    if clash:
        r.bad(g, f"{', '.join(clash)}: also another machine's ssh name; xssh takes a machine name first, so rename one of them")
    if st:
        sm = M.MACHINES[st]
        for k, why in (("data", "data dir (home of results)"), ("root", "where site_ops bundles and temp files go")):
            if not sm.get(k):
                r.bad(g, f"store ({st}) needs {k}: {why}")
        if remote and not sm.get("transfer"):
            r.bad(g, f"store ({st}) needs transfer: {', '.join(remote)} exchange files with the store through the tunnel, whose file service "
                     f"runs on the store")
        agents = [n for n in M.MACHINES if M.MACHINES[n].get("agent")]
        if agents and (not sm.get("transfer") or st != hub):
            r.bad(g, f"{', '.join(agents)} have agent=True: their agents call the file service on the store, and the hub and the "
                  f"store send them commands from the same mailbox, so the store ({st}) must be the hub's machine and have transfer")
        for n in [n for n in M.MACHINES if M.MACHINES[n].get("ui_proxy")]:
            if n != hub or n != st or not sm.get("transfer"):
                r.bad(g, f"{n} has ui_proxy: the hub API and web console are on the store's file service and read the hub's own files, "
                      f"so it belongs to the hub's machine ({hub}), which must be the store too and have transfer")
            import ipaddress
            v = M.MACHINES[n]["ui_proxy"]
            for a in schema.strings(v) if TYPES["strs"][0](v) else ():
                try:
                    plain = str(ipaddress.ip_address(a)) == a
                except ValueError:
                    plain = False
                if not plain:
                    r.bad(g, f"{n}: ui_proxy {a!r} is not an IP address as the file service sees it (requests are matched by their source address)")
        local = [n for n in M.executors() if M.MACHINES[n].get("ssh") is None]
        if local and sm.get("ssh") is not None:
            r.bad(g, f"{', '.join(local)} share the hub's machine (ssh is None); store ({st}) on another machine cannot reach it, so the store must also be here")
    if hub and locked:
        hm = M.MACHINES[hub]
        for k in ("root", "transfer") if any(M.MACHINES[n].get("ssh") and n != hub for n in locked) else ("root",):
            if not hm.get(k):
                r.bad(g, f"hub ({hub}) needs {k}: {', '.join(locked)} use locked envs, whose packages are in the hub's wheelhouse and sent by the hub")
    for n, m in M.MACHINES.items():
        where = f"MACHINES[{n!r}]"
        if m.get("scheduler") and not m.get("root"):
            r.bad(g, f"{where}: an executor (scheduler is set) needs root")
        if m.get("root") and not m.get("scheduler") and n not in (st, hub):
            r.bad(g, f"{where}: root is set but scheduler is not (only the store and hub may have just a root)")
        t = _etype(m.get("scheduler"))
        for p in t.check(n, m) if t else ():
            r.bad(g, f"{where}: {p}")
        if not getattr(t, "RESIDENT", False) and m.get("workers"):
            r.bad(g, f"{where}: only a {' or '.join(x for x in _sched() if getattr(_etype(x), 'RESIDENT', False))} executor writes workers")
        if M.is_exec(n):
            ws = M.workers(n)
            ids = [w["name"] for w in ws]
            if len(set(ids)) != len(ids):
                r.bad(g, f"{where}: duplicate worker names {ids} (one GPU written twice)")
            if TYPES["int"][0](m.get("ready", 1)) and m.get("ready", 1) < 0:
                r.bad(g, f"{where}: ready must be 0 or more, got {m['ready']}")
        elif m.get("ready") is not None:
            r.bad(g, f"{where}: ready is for executors")
        for en, ev in (m.get("envs") or {}).items():
            if M.is_spec(ev):
                if M.spec_hash(en) is None:
                    r.bad(g, f"env {en} in {where} is a spec but has no description {en}.yml")
                elif not os.path.isfile(M.lock_path(en, M.spec_variant(n, en))):
                    r.bad(g, f"env {en} in {where} has no lock {os.path.basename(M.lock_path(en, M.spec_variant(n, en)))}, so it "
                             f"cannot be built (taskq env lock {en} --variant {M.spec_variant(n, en)})")
            elif not (_tup(ev, 2) and ev[0] == "venv"):
                r.bad(g, f"env {en} in {where} must be \"spec\", (\"spec\", variant) or (\"venv\", dir), got {ev!r}")
        if m.get("worker_env") is not None and m["worker_env"] not in (m.get("envs") or {}):
            r.bad(g, f"{where}: worker_env {m['worker_env']!r} is not among this machine's envs")
        if m.get("gpu_pad") and not m.get("worker_env"):
            r.bad(g, f"{where}: gpu_pad needs worker_env (the pad runs in that env and needs torch)")
        if m.get("transfer") and _tup(m["transfer"], 2) and not TU.url_ok(m["transfer"][0]):
            r.bad(g, f"{where}: transfer's address {m['transfer'][0]!r} is not https (session tokens and files cross the network; "
                     f"plain http only to localhost)")
    local = [n for n in M.executors() if M.MACHINES[n].get("ssh") is None]
    if len(local) > 1:
        r.bad(g, f"at most one executor may have ssh=None (same machine as the hub), now {local}")
    if st and M.MACHINES[st].get("data"):
        check_data_dirs(r, M, st)
    check_specs(r, M)


def check_data_dirs(r, M, st):
    """An executor that sees the store's files (the store itself, or both on the hub's machine, or the same ssh host): its
    root is not inside the store's data dir, and its data dir (<root>/data) and the store's data dir do not overlap either way
    (one is the other or inside it), paths compared after resolving (~ and symlinks, for machines on this one). With an
    overlap a worker's done markers make the results count as already on the store, and the hub deletes the executor's copy:
    the only one."""
    g = "machines"
    ssh = lambda n: M.MACHINES[n].get("ssh")  # noqa: E731

    def where(n, p):
        return os.path.realpath(os.path.expanduser(p)) if ssh(n) is None else os.path.normpath(p)

    sd = where(st, M.MACHINES[st]["data"])
    for n in M.executors():
        if n != st and ssh(n) != ssh(st):
            continue
        root = M.MACHINES[n]["root"].rstrip("/")
        rd, ed = where(n, root), where(n, f"{root}/{PR.ROOT['data']}")
        if C.under(rd, sd):
            r.bad(g, f"root of MACHINES[{n!r}] is inside the store's data dir: an executor's data must be separate from the home of results")
        elif C.under(ed, sd) or C.under(sd, ed):
            r.bad(g, f"MACHINES[{n!r}]: its data dir {ed} and the store's data dir {sd} overlap (one is the other or inside it): "
                     "results written there would count as already on the store and the executor's copy, the only one, would be "
                     "deleted; give the store a data dir of its own")


PLACEHOLDERS = {"torch_mm", "abi", "cp"}  # placeholders allowed in pip packages of an env description (sites/envlock.py fill)


def check_specs(r, M):
    """Every configured *.yml: readable, with a compilable <name>.check.py, only known placeholders in pip, and every torch variant
    can generate an env build script on a fake executor. Counted in the machines group."""
    g = "machines"
    try:
        import envs as EV
    except ImportError as e:
        r.note(g, f"cannot read env descriptions ({e}), not checking {M.SPECS}")
        return
    names = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(M.SPECS, "*.yml")))
    check_locks(r, M, names)
    fake = "_check_specs"
    for n in names:
        r.checked(g)
        try:
            sp = EV.load(n)
            p = EV.check_file(n)
            compile(open(p, encoding="utf-8").read(), p, "exec")
        except ImportError as e:
            r.note(g, f"cannot read env descriptions ({e}), not checking {M.SPECS}")
            return
        except Exception as e:  # noqa: BLE001  EnvError, SyntaxError, yaml errors
            r.bad(g, f"env description {n}: {type(e).__name__}: {e}")
            continue
        odd = sorted({x for pkg in (sp.get("pip") or []) + (sp.get("pip_no_deps") or []) for x in re.findall(r"\{(\w+)\}", str(pkg))}
                     - PLACEHOLDERS)
        if odd:
            r.bad(g, f"env description {n}.yml has unknown pip placeholders {odd} (allowed: {sorted(PLACEHOLDERS)})")
        for v in list(sp.get("torch") or {}) or ["default"]:
            if not os.path.isfile(M.lock_path(n, v)) or M.lock_stale(n, v):  # a build script needs a current lock (check_locks)
                continue
            envs = {x: "spec" for x in names}
            envs[n] = ("spec", v)
            M.MACHINES[fake] = dict(label=fake, hostname=r"\A\Z", ssh="-", scheduler="resident", root="/check/root",
                                    envs=envs, workers=[dict(cpus=1)])
            try:
                EV.build_script(fake, n, store="/check/root/pkgs")
            except Exception as e:  # noqa: BLE001
                r.bad(g, f"env description {n} (torch variant {v}) cannot generate an env build script: {type(e).__name__}: {e}")
            finally:
                M.MACHINES.pop(fake, None)


def check_locks(r, M, names):
    """<name>.<variant>.lock.json: the description exists and the lock is current (mtab.lock_stale: the recorded spec_sha256 is
    the description's, a venv's base lock is the one it was locked on; relock after a change)."""
    g = "machines"
    for p in sorted(glob.glob(os.path.join(M.SPECS, "*" + PR.LOCK_SUFFIX))):
        r.checked(g)
        f = os.path.basename(p)
        try:
            with open(p, encoding="utf-8") as src:
                d = json.load(src)
        except (OSError, ValueError) as e:
            r.bad(g, f"lock {f} is unreadable: {e}")
            continue
        if not isinstance(d, dict):
            r.bad(g, f"lock {f} is unreadable: expected a JSON object")
            continue
        n, v = d.get("name"), d.get("variant")
        if f != f"{n}.{v}{PR.LOCK_SUFFIX}" or n not in names:
            r.bad(g, f"lock {f} has name / variant ({n} / {v}) that do not match the filename, or has no description {n}.yml")
            continue
        if d.get("format") != PR.LOCK_FORMAT:
            r.bad(g, f"lock {f} has format {d.get('format')}, not {PR.LOCK_FORMAT}; lock it again: taskq env lock {n} --variant {v}")
            continue
        why = M.lock_stale(n, v)
        if why:
            r.bad(g, f"lock {why}")


# ---------------- project file ----------------
def check_project(r):
    import spec as S
    M = cfg.mtab()
    g = "project"
    source = ".taskq.toml"
    try:
        conf = cfg.project_conf()
        if conf is None:
            source = PR.WORKFLOW_FILE
            conf = cfg.workflow().get("settings", {})
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"cannot read {source}: {type(e).__name__}: {e}")
        return
    fields(r, g, source, conf, schema.PROJECT_FIELDS)
    auto = conf.get("auto")
    for k, v in (auto if isinstance(auto, dict) else {}).items():
        if k not in PR.AUTO_SWITCHES:
            r.bad(g, f".taskq.toml [auto] {k} is not an automatic part (may write: {', '.join(PR.AUTO_SWITCHES)})")
        elif not isinstance(v, bool):
            r.bad(g, f".taskq.toml [auto] {k} must be true or false, got {v!r}")
    every = set(M.MACHINES)
    for e in conf.get("cron") or () if TYPES["cron"][0](conf.get("cron") or ()) else ():
        mn = e[2] if len(e) > 2 else M.hub()
        if mn not in every:
            r.bad(g, f".taskq.toml cron entry {list(e)!r} runs on {mn!r}, not a machine")
        elif conf.get("entry") and not M.MACHINES[mn].get("repo"):
            r.bad(g, f".taskq.toml cron entry {list(e)!r} runs on {mn}, which has no repo to run entry from")
    for k in ("task_vars", "task_unset"):
        v = conf.get(k) or {}
        for mn, names in sorted(v.items()) if TYPES[schema.PROJECT_FIELDS[k][0]][0](v) else ():
            if mn not in every:
                r.bad(g, f"{source} {k} names {mn!r}, not a machine in the machine table")
            bad = [x for x in schema.strings(names) if not S.VAR_NAME.fullmatch(x)]
            if bad:
                r.bad(g, f"{source} {k} {mn}: not shell variable names (letters, digits and _, not starting with a digit): {', '.join(map(repr, bad))}")


# ---------------- plugins ----------------
def core_modules():
    return {os.path.splitext(os.path.basename(p))[0] for d in ("queue", "sites", "monitor", "sync")
            for p in glob.glob(os.path.join(CORE, d, "*.py"))}


def check_labels(r):
    """The labels plugin (progress report wording): PLAN_TITLES() runs and returns {number: title}."""
    g = "plugins"
    ns = {"PLAN_TITLES": None}
    try:
        cfg.extend(ns, "labels")
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"merging the labels plugin into the core failed: {e}")
        return
    r.checked(g)
    if ns["PLAN_TITLES"]:
        try:
            got = ns["PLAN_TITLES"]()
        except Exception as e:  # noqa: BLE001
            r.bad(g, f"PLAN_TITLES() in the labels plugin failed: {type(e).__name__}: {e}")
            return
        if not isinstance(got, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in got.items()):
            r.bad(g, f"PLAN_TITLES() in the labels plugin must return {{number: title}} (all strings), got {type(got).__name__}")


def check_functions(r):
    """recipes.py VERIFY and PICK hold functions, and every recipe's verify and pick name one of them."""
    g = "plugins"
    for what in ("verify", "pick"):
        table = getattr(recipes, what.upper())
        r.checked(g)
        for k, v in table.items():
            if not callable(v):
                r.bad(g, f"recipes plugin {what.upper()}[{k!r}] is not a function")
        for name, rc in recipes.RECIPES.items():
            if rc.get(what) is not None and rc[what] not in table:
                r.bad(g, f"recipe {name}: {what} {rc[what]} is not in recipes.py {what.upper()} (have: {', '.join(table) or 'none'})")


def check_plugins(r):
    g = "plugins"
    core = core_modules() - {"taskq_api"}
    r.checked(g, 2)
    if PLUGIN_ERR is not None:
        r.bad(g, f"merging plugins into the core failed: {PLUGIN_ERR}")
    else:
        check_functions(r)
    check_labels(r)
    for d in cfg.plugin_dirs():
        for p in sorted(glob.glob(os.path.join(d, "*.py")) + glob.glob(os.path.join(d, "readers", "*.py"))):
            if "/tests/" in p or os.path.basename(p).startswith("test_"):
                continue
            r.checked(g)
            try:
                tree = ast.parse(open(p, encoding="utf-8").read(), p)
            except SyntaxError as e:
                r.bad(g, f"{p} has a syntax error: {e}")
                continue
            used = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    used |= {a.name.split(".")[0] for a in node.names}
                elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                    used.add(node.module.split(".")[0])
            local = {os.path.splitext(os.path.basename(x))[0] for x in glob.glob(os.path.join(os.path.dirname(p), "*.py"))}
            bad = sorted((used & core) - local)
            if bad:
                r.bad(g, f"{os.path.relpath(p, cfg.REPO)} imports core {bad} directly: a plugin imports taskq_api only")


# ---------------- experiment table ----------------
def check_experiments(r):
    import experiments as E
    g = "experiments"
    try:
        exps, final = E.load()  # fields (EXP_FIELDS, STEP_FIELDS) are checked on load; an entry with an error is left out (E.errors)
        ts = E.tasks()
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"cannot read the experiment tables: {e}")
        return False
    for x in E.errors():  # the later groups check what loaded
        r.bad(g, x)
    if not exps:
        r.note(g, f"no experiments (.taskq.toml experiments = {cfg.setting('experiments')!r})")
    for e in exps:
        r.checked(g)
        for error in E.field_errors(e, schema.EXP_FIELDS):
            r.bad(g, f"experiment {e['id']}: {error}")
    for st in [st for e in exps for st in e["after"] + e["group_after"]] + final:
        r.checked(g)
        for error in E.field_errors(st, schema.STEP_FIELDS):
            r.bad(g, f"step {st['name']}: {error}")
    named = E.named_steps()
    for st in [st for e in exps for st in e["after"] + e["group_after"]] + final:
        first = named.get(st["name"])
        diff = [k for k in ("place", "label", "quiet") if first is not None and st.get(k) != first.get(k)]
        if diff:
            r.bad(g, f"steps named {st['name']} differ in {', '.join(diff)} ({', '.join(f'{k} {first.get(k)!r} and {st.get(k)!r}' for k in diff)}): "
                     f"steps with one name share them")
            named = {**named, st["name"]: st}
    labels = {}
    for k, t in ts.items():
        labels.setdefault(E.label(E.experiment(t["exp"]), t), []).append(k)
    dup = {lb: ks for lb, ks in labels.items() if len(ks) > 1}
    if dup:
        r.bad(g, f"duplicate task short names (step instance ids would collide): {dict(list(dup.items())[:5])}")
    return True


# ---------------- order ----------------
_FLOW = {}


def flow():
    if "f" not in _FLOW:
        from flow import compile as FC
        _FLOW["f"] = FC.build()
    return _FLOW["f"]


def check_flow(r):
    """Instances and order: overlapping outputs, an input inside its own output, cycles, names a template cannot fill (errors from
    flow/compile.py); a step's place names executors, one of which has a worker of its device."""
    M = cfg.mtab()
    import experiments as E
    g = "flow"
    f = flow()
    r.checked(g, len(f.instances))
    for e in f.errors:
        if e not in E.errors():  # entries left out of the tables: reported under experiments
            r.bad(g, e)
    exps, final = E.load()
    steps = {st["name"]: st for e in exps for st in e["after"] + e["group_after"]} | {st["name"]: st for st in final}
    ex = M.executors()
    for k, st in steps.items():
        p, dev = st.get("place"), st["device"]
        if p is None:
            if not any(M.workers(n, dev) for n in ex):
                r.bad(g, f"step {k} needs a {dev} worker but no executor has one")
            continue
        bad = [n for n in p if n not in ex]
        if bad:
            r.bad(g, f"step {k}: place has {bad}, not executors")
        cand = [n for n in p if n in ex]
        if cand and not any(M.workers(n, dev) for n in cand):
            r.bad(g, f"step {k}: none of its place {cand} has a {dev} worker")
    for i in f.instances.values():
        if i.step and not i.inputs and not i.step.get("inputs_cmd"):
            r.note(g, f"{i.id} has no inputs: it only follows the previous step of the same task and gets no other inputs on the executor")
            break


# ---------------- each task ----------------
def check_destination(r, g, spec, memo):
    """Intersect constraints on each machine, memoizing repeated routes across expanded instances."""
    import refill
    import spec as S
    if not refill.static_options(spec, memo):
        r.bad(g, f"{spec['key']}: no executor satisfies place {spec.get('step_place')}, allowed sites {spec.get('place')}, "
              f"{S.kind_of(spec)} worker, resources {spec.get('res')}, envs {S.envs_of(spec)} and job time together")


def check_tasks(r):
    import experiments as E
    import spec as S
    g, memo = "tasks", {}
    for k, t in E.tasks().items():
        r.checked(g)
        sp = t["spec"]
        for name, fn in (("spec", lambda: sp),
                         ("the spec sent to an executor (--spec)", lambda: S.from_sent(json.dumps(S.sendable(sp))))):
            try:
                S.shell_lines(fn(), "/d")
            except Exception as e:  # noqa: BLE001
                r.bad(g, f"{k}: cannot turn {name} into shell variables: {type(e).__name__}: {e}")
        try:
            S.export_dirs(sp)
            check_destination(r, g, sp, memo)
        except Exception as e:  # noqa: BLE001
            r.bad(g, f"{k}: cannot export: {e}")


# ---------------- each step ----------------
def one_per_step():
    """One instance of each step of each experiment (one of each FINAL step); instances with errors are left out (check_flow reports them)."""
    seen = {}
    for i in flow().instances.values():
        if i.step and not i.errors:
            seen.setdefault((i.exp, i.rule), i)
    return list(seen.values())


def check_steps(r):
    """Check every expanded step, including its actual frozen placement preferences."""
    import experiments as E
    import spec as S
    g, memo = "steps", {}
    for i in flow().instances.values():
        if not i.step or i.errors:
            continue
        r.checked(g)
        try:
            s = E.resolve_task("command", E.queue_params(i))
            S.shell_lines(s, "/d")
            S.export_dirs(s)
            check_destination(r, g, s, memo)
        except Exception as e:  # noqa: BLE001
            r.bad(g, f"{i.id} cannot become a hub queue task: {type(e).__name__}: {e}")


def check_inputs(r):
    """Run each step's inputs_cmd once per experiment (in an empty temp data dir, listing inputs only, reading and writing no data);
    it must list inputs."""
    import spec as S
    g = "inputs"
    root = tempfile.mkdtemp(prefix="check_data.")
    todo = [i for i in one_per_step() if i.step.get("inputs_cmd")]

    def run(i):
        try:
            return S.listed_inputs(i.step["inputs_cmd"], root, i.step.get("vars"), timeout=120), None
        except Exception as e:  # noqa: BLE001
            return None, str(e)
    try:
        with ThreadPoolExecutor(8) as ex:
            res = list(ex.map(run, todo))
    finally:
        shutil.rmtree(root, ignore_errors=True)
    for i, (got, err) in zip(todo, res):
        r.checked(g)
        if err:
            r.bad(g, f"{i.id}: {err}")
        elif not got:
            r.note(g, f"{i.id}: inputs_cmd listed no inputs")


def check_raw(r):
    """Inputs in no output (raw data) all exist on the store (via site_ops probe, read-only)."""
    import relay_remote as RM
    g = "raw"
    raw = sorted({p for i in flow().instances.values() for p in i.raw})
    r.checked(g, len(raw))
    if not raw:
        return
    try:
        got = RM.store_op("probe", dict(pats=raw, inputs=True))
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"cannot connect to the store to check raw data: {e}")
        return
    for p in raw:
        if not (got.get(p) or {}).get("n"):
            who = [i.id for i in flow().instances.values() if p in i.raw]
            r.bad(g, f"raw data {p} is not on the store ({', '.join(who[:3])}{' and others' if len(who) > 3 else ''} need it; it is no step's output)")


# ---------------- bundle ----------------
def check_bundle(r):
    import relay_bundle as B
    g = "bundle"
    skip = ("*/test_*", "*/tests/*", "*/testdata/*")
    r.checked(g)
    out = tempfile.mkdtemp(prefix="check_bundle.")
    try:
        files = B.contents(None)
        tests = sorted(f for f in files if any(fnmatch.fnmatch(f, p) for p in skip))
        B.build(None, out=out)
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"cannot build a bundle: {e}")
        return
    finally:
        shutil.rmtree(out, ignore_errors=True)
    if tests:
        r.note(g, f"the bundle has test files ({len(tests)}, e.g. {tests[0]}); add unwanted ones to .taskq.toml bundle_skip")
    for f in missing_plugins(files):
        r.bad(g, f"plugin {f} is not in the bundle: executors and the store load plugins from their bundle")
    for f, why, by in named_but_left_out(files, B.left_out(None)):
        r.bad(g, f"{f} is named in {by}, but the bundle leaves it out ({why}): executors would not have it; "
                 + ("give it a suffix the bundle takes (.txt, .json, …)" if why == "suffix" else f"keep it under {B.SMALL_MAX >> 20} MB"))


def preflight(specs, ref="origin/main"):
    return [msg for messages in preflight_by_key(specs, ref).values() for msg in messages]


def preflight_by_key(specs, ref="origin/main"):
    """Specs about to be added to the hub queue -> [problems that would only show on the executor]: a {name} left unfilled in cmd or
    inputs_cmd ({data} and {repo} are filled there), a repo file named there that the bundle (built from ref) leaves out or does not
    have. Grouped by key. Missing Git/bundle rules skip bundle checks but never the remote path checks."""
    import relay_bundle as B
    import spec as S
    problems = {}
    for sp in specs:
        if "out" in sp and not sp.get("ws"):
            try:
                S.export_dirs(sp)
            except S.SpecError as e:
                problems[sp["key"]] = [str(e)]
    try:
        tops, skip = B.rules(ref)
        shipped = {e[0] for e in B.project_entries(ref, tops=tops) if e[1].startswith("100") and B._wanted(e[0], e[3], skip)}
        gone = B.left_out(ref)
    except Exception:  # noqa: BLE001
        return problems
    for sp in specs:
        out = problems.get(sp["key"], [])
        for field in ("cmd", "inputs_cmd"):
            cmd = sp.get(field) or ""
            for name in sorted(set(re.findall(r"(?<!\$)\{([A-Za-z_]\w*)\}", cmd)) - {"data", "repo"}):
                out.append(f"{sp['key']}: {{{name}}} in its {field} is not filled in (no param or name {name})")
            try:
                words = shlex.split(cmd)
            except ValueError:
                words = cmd.split()
            for w in words:
                w = w.split("=", 1)[1] if "=" in w else w
                w = w.removeprefix("{repo}/")
                w = os.path.normpath(w) if w and not w.startswith(("-", "/", "~")) and "{" not in w and "$" not in w else ""
                if not w or w.startswith(".."):
                    continue
                if w in gone:
                    out.append(f"{sp['key']}: {w} in its {field} is left out of the bundle ({gone[w]}); executors would not have it")
                elif os.path.isfile(os.path.join(B.REPO, w)) and w not in shipped:
                    source = ref if B.git_project() else B.REPO
                    out.append(f"{sp['key']}: {w} in its {field} is not in the bundle built from {source} (check bundle and bundle_skip)")
        if out:
            problems[sp["key"]] = list(dict.fromkeys(out))
    return problems


def named_but_left_out(files, gone):
    """Tracked files the bundle leaves out by suffix or size (gone: {path: why}; bundle_skip is deliberate) whose name appears in a code file
    in the bundle -> [(path, why, that file)]."""
    import relay_bundle as B
    code = [(p, t) for p, (t, _) in files.items() if p.endswith(B.CODE)]
    out = []
    for f, why in sorted(gone.items()):
        ext = os.path.splitext(f)[1].lower()
        if why == "bundle_skip" or not ext or ext in PR.BUNDLE_DOCS:
            continue
        base = os.path.basename(f)
        hit = next((p for p, t in code if base in t), None)
        if hit:
            out.append((f, why, hit))
    return out


def missing_plugins(files):
    """Required plugin files missing from a bundle, using the same mapping as the builder."""
    import relay_bundle as B
    expected = (os.path.normpath(os.path.join(d, name)) for d, names, _ in B.plugin_paths() for name in names)
    return [p for p in expected if p not in files]


CHECKS = dict(machines=check_machines, project=check_project, plugins=check_plugins, experiments=check_experiments, flow=check_flow,
              tasks=check_tasks, steps=check_steps, inputs=check_inputs, raw=check_raw, bundle=check_bundle)


def run(only=None, quick=False):
    """-> Report."""
    r = Report()
    groups = [x for x in GROUPS if (not only or x in only) and not (quick and x in SLOW and not only)]
    ok_exps, blocked = None, []
    for x in groups:
        if x in NEED_EXPS and (ok_exps is False or PLUGIN_ERR is not None):
            r.note(x, "blocked: cannot read the experiment tables")
            blocked.append(x)
            continue
        try:
            got = CHECKS[x](r)
            if x == "experiments":
                ok_exps = got
        except Exception as e:  # noqa: BLE001
            r.bad(x, f"the check of this group failed: {type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}")
        r.counts.setdefault(x, 0)
    if blocked and PLUGIN_ERR is not None and "plugins" not in groups:
        r.bad(blocked[0], f"blocked checks ({', '.join(blocked)}): plugin loading failed: {PLUGIN_ERR}")
    return r


def main(argv):
    ap = argparse.ArgumentParser(description="check machine table, project file, plugins, experiment table, order, tasks, steps, raw data and bundle (read-only)")
    ap.add_argument("--quick", action="store_true", help="do not run inputs, raw, bundle")
    ap.add_argument("--only", nargs="+", choices=GROUPS, metavar="group", help=" ".join(GROUPS))
    a = ap.parse_args(argv)
    r = run(a.only, a.quick)
    for grp, msg in r.problems:
        print(f"ERROR [{grp}] {msg}", file=sys.stderr)
    for grp, msg in r.notes:
        print(f"NOTE  [{grp}] {msg}", file=sys.stderr)
    per = {}
    for grp, _ in r.problems:
        per[grp] = per.get(grp, 0) + 1
    for grp, n in r.counts.items():
        print(f"{grp:<12} checked {n:>4}  " + (f"{per[grp]} problems" if per.get(grp) else "pass"))
    print(f"{cfg.config_dir()}: " + (f"{len(r.problems)} problems" if r.problems else "no problems"))
    return 1 if r.problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

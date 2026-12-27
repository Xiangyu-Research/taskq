#!/usr/bin/env python3
"""Check the machine table, settings, plugins and executor runtime without running tasks.

    python3 queue/check.py [--quick] [--only group...]

  --quick  skip building the executor runtime
  --only   only these groups (machines project plugins bundle)
Exit code 0 = no problems, 1 = problems. Problems (and notes) go to stderr, each group's result to stdout.
"""
import argparse
import ast
import glob
import os
import shutil
import sys
import tempfile
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for d in ("sites", "monitor", "sync"):
    sys.path.insert(0, os.path.join(CORE, d))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto as PR  # noqa: E402
cfg.use_config()
import schema  # noqa: E402
from schema import TYPES  # noqa: E402

GROUPS = ("machines", "project", "plugins", "bundle")
SLOW = ("bundle",)


class Report:
    def __init__(self):
        self.problems, self.notes, self.counts = [], [], {}

    def bad(self, group, msg):
        self.problems.append((group, msg))

    def note(self, group, msg):
        self.notes.append((group, msg))

    def checked(self, group, n=1):
        self.counts[group] = self.counts.get(group, 0) + n


def fields(r, g, where, d, table):
    """The fields of d: unknown, missing required and wrongly typed ones are all reported."""
    r.checked(g)
    for k in sorted(set(d) - set(table), key=str):
        r.bad(g, f"{where}: unknown field {k} (taskq machines fields shows what may be written)")
    bad = set()
    for k, (kind, default, _) in table.items():
        valid, description = TYPES[kind]
        if k not in d and default is schema.REQUIRED:
            r.bad(g, f"{where}: missing required field {k}")
        elif k in d and not valid(d[k]):
            if kind == "envs":
                for problem in schema.env_errors(d[k]):
                    r.bad(g, f"{where}: {problem}")
            else:
                r.bad(g, f"{where}: {k} must be {description}, got {d[k]!r}")
        else:
            continue
        bad.add(k)
    return bad


# ---------------- machine table ----------------
def check_backup_paths(r, M, g, local):
    """Inspect local sources only. Remote directories are checked before copying."""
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
    invalid, labels, managed = {}, {}, {}
    for n, m in M.MACHINES.items():
        where = f"MACHINES[{n!r}]"
        if not isinstance(n, str) or not n.strip() or not isinstance(m, dict):
            r.bad(g, f"{where}: expected a machine name and a dictionary")
            continue
        bad = invalid[n] = fields(r, g, where, m, schema.MACHINE_FIELDS)
        if m.get("agent") and not machine_id(n):
            r.bad(g, f"{where}: an agent needs a single ASCII identifier of up to 64 characters; use label for display")
        if "label" not in bad:
            other = labels.setdefault(m["label"].casefold(), n)
            if n != other:
                r.bad(g, f"{where}: duplicate display label {m['label']!r} with {other}")
        if "workers" not in bad:
            for i, w in enumerate(m.get("workers", ())):
                fields(r, g, f"workers[{i}] of {where}", w, schema.WORKER_FIELDS)
        envs = m.get("envs", {})
        if isinstance(envs, dict) and "worker_env" not in bad and m.get("worker_env") is not None and m["worker_env"] not in envs:
            r.bad(g, f"{where}: worker_env {m['worker_env']!r} is not among this machine's envs")
        if "envs" not in bad and (names := [key for key, entry in envs.items() if M.is_spec(entry)]):
            managed[n] = names
        if m.get("scheduler") and not m.get("root"):
            r.bad(g, f"{where}: an executor (scheduler is set) needs root")
        if m.get("root") and not m.get("scheduler") and "roles" not in bad and not {"hub", "store"}.intersection(m.get("roles", ())):
            r.bad(g, f"{where}: root is set but scheduler is not (only the store and hub may have just a root)")
        adapter = None if "scheduler" in bad else cfg.executors().get(m.get("scheduler"))
        if adapter and not bad.intersection(("workers", "jobs", "job_names")):
            for p in adapter.check(n, m):
                r.bad(g, f"{where}: {p}")
        if not m.get("scheduler") and m.get("workers"):
            r.bad(g, f"{where}: workers require a resident executor")
        if M.capability(m):
            ids = ([w["name"] for w in adapter.workers(n, schema.defaults(schema.MACHINE_FIELDS, m))]
                   if adapter.RESIDENT and "workers" not in bad else [])
            if len(set(ids)) != len(ids):
                r.bad(g, f"{where}: duplicate worker names {ids} (one GPU written twice)")
            if TYPES["int"][0](m.get("ready", 1)) and m.get("ready", 1) < 0:
                r.bad(g, f"{where}: ready must be 0 or more, got {m['ready']}")
        elif m.get("ready") is not None:
            r.bad(g, f"{where}: ready is for executors")
        if m.get("gpu_fill") and not m.get("worker_env"):
            r.bad(g, f"{where}: gpu_fill needs worker_env (the pad and idle matrix multiplication run in that env and need torch)")
        if m.get("transfer") and "transfer" not in bad:
            url, bind = m["transfer"]
            try:
                valid = TU.url_ok(url)
            except ValueError:
                valid = False
            if not valid:
                r.bad(g, f"{where}: transfer's address {url!r} is not https (session tokens and files cross the network; plain http only to localhost)")
            port = bind.rsplit(":", 1)[1] if isinstance(bind, str) and ":" in bind else ""
            if not (port.isascii() and port.isdecimal() and len(port) <= 5 and 0 < int(port) <= 65535):
                r.bad(g, f"{where}: transfer must listen on a host:port, got {bind!r}")

    if len(invalid) != len(M.MACHINES) or any("roles" in bad for bad in invalid.values()):
        return check_specs(r, M, managed)
    for owner, key, label in machine_name.cross_kind_conflicts():
        r.bad(g, f"{owner}: label {label!r} is also the key of {key}; use a distinct display label")

    def role(get):
        try:
            return get()
        except LookupError as e:
            r.bad(g, str(e))

    st, hub = role(M.store), role(M.hub)
    for n, m in M.MACHINES.items():
        if m.get("backup_transfer_job") and not m.get("transfer_job"):
            r.bad(g, f"{n}: backup_transfer_job requires transfer_job")
        if m.get("transfer_job") and (n not in M.names("slurm") or st != hub or not m.get("agent")):
            r.bad(g, f"{n}: transfer_job needs a Slurm Agent and the Store on the Hub")
    for n in M.names("backup"):
        if not M.MACHINES[n].get("backup"):
            r.bad(g, f"MACHINES[{n!r}] is backup but has no backup set (where backups go)")
    local_host = M.whoami() if all("hostname" not in bad for bad in invalid.values()) else None
    check_backup_paths(r, M, g, local_host)
    executors = M.executors()
    local = [n for n in executors if M.MACHINES[n].get("ssh") is None]
    remote = [n for n in executors if M.MACHINES[n].get("ssh") and n != st]
    locked = [n for n in executors if n in managed]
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
        if local and sm.get("ssh") is not None:
            r.bad(g, f"{', '.join(local)} share the hub's machine (ssh is None); store ({st}) on another machine cannot reach it, so the store must also be here")
    if hub and locked:
        hm = M.MACHINES[hub]
        for k in ("root", "transfer") if any(M.MACHINES[n].get("ssh") and n != hub for n in locked) else ("root",):
            if not hm.get(k):
                r.bad(g, f"hub ({hub}) needs {k}: {', '.join(locked)} use locked envs, whose packages are in the hub's wheelhouse and sent by the hub")
    if len(local) > 1:
        r.bad(g, f"at most one executor may have ssh=None (same machine as the hub), now {local}")
    if st and M.MACHINES[st].get("data") and "data" not in invalid[st]:
        check_data_dirs(r, M, st)
    check_specs(r, M, managed)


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
        if not isinstance(M.MACHINES[n].get("root"), str) or n != st and ssh(n) != ssh(st):
            continue
        root = M.MACHINES[n]["root"].rstrip("/")
        rd, ed = where(n, root), where(n, f"{root}/{PR.ROOT['data']}")
        if C.under(rd, sd):
            r.bad(g, f"root of MACHINES[{n!r}] is inside the store's data dir: an executor's data must be separate from the home of results")
        elif C.under(ed, sd) or C.under(sd, ed):
            r.bad(g, f"MACHINES[{n!r}]: its data dir {ed} and the store's data dir {sd} overlap (one is the other or inside it): "
                     "results written there would count as already on the store and the executor's copy, the only one, would be "
                     "deleted; give the store a data dir of its own")


def check_specs(r, M, managed):
    """Check every description and lock, then prepare the actual builds without executing them."""
    import envs as EV
    g = "machines"
    old = os.path.expanduser(os.path.join(PR.BASE_DIR, "envs"))
    if (not cfg._BUNDLED and not os.environ.get("TASKQ_CONFIG") and not (cfg.project_conf() or {}).get("config")
            and os.path.realpath(old) != os.path.realpath(M.SPECS) and glob.glob(os.path.join(old, "*.yml"))):
        r.note(g, f"{old} contains environment descriptions outside the active directory {M.SPECS}")
    names = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(glob.escape(M.SPECS), "*.yml")))
    check_locks(r, M, names)
    for name in names:
        r.checked(g)
        try:
            if not M.base_label(name):
                raise EV.EnvError("invalid environment name")
            EV.load(name)
            if path := EV.check_file(name):
                with open(path, encoding="utf-8") as src:
                    compile(src.read(), path, "exec")
        except (OSError, ValueError, SyntaxError, EV.EnvError) as e:
            r.bad(g, f"env description {name}: {type(e).__name__}: {e}")
    for machine, envs in managed.items():
        for env in envs:
            try:
                if not os.path.isfile(M.spec_path(env)):
                    raise EV.EnvError(f"no description {env}.yml")
                if M.is_exec(machine) and isinstance(M.MACHINES[machine]["root"], str):
                    EV.build_script(machine, env, store="/check/pkgs")
                else:
                    EV.resolve(machine, env)
            except (EV.EnvError, OSError, ValueError, LookupError) as e:
                r.bad(g, f"env {env} in MACHINES[{machine!r}]: {e}")


def check_locks(r, M, names):
    """Check even unused locks through the build path, including package metadata and base chains."""
    import envs as EV
    g = "machines"
    for p in sorted(glob.glob(os.path.join(glob.escape(M.SPECS), "*" + PR.LOCK_SUFFIX))):
        r.checked(g)
        f = os.path.basename(p)
        d = EV.read_lock(p)
        if d is None:
            r.bad(g, f"lock {f} is unreadable: expected a JSON object with a valid base")
            continue
        n, v = d.get("name"), d.get("variant")
        if f != f"{n}.{v}{PR.LOCK_SUFFIX}" or n not in names:
            r.bad(g, f"lock {f} has name / variant ({n} / {v}) that do not match the filename, or has no description {n}.yml")
            continue
        try:
            EV.load_lock(n, v)
        except EV.EnvError as e:
            r.bad(g, f"lock {e}")


# ---------------- project file ----------------
def check_project(r):
    g = "project"
    source = ".taskq.toml"
    try:
        conf = cfg.project_conf()
        if conf is None:
            source = PR.SETTINGS_FILE
            cfg.account_settings()
            r.checked(g)
            return
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"cannot read {source}: {type(e).__name__}: {e}")
        return
    bad = fields(r, g, source, {k: v for k, v in conf.items() if k not in ("auto", "state")}, schema.PROJECT_FIELDS)
    for issue in schema.project_errors(conf):
        r.bad(g, f"{source} {issue}")
    if "cron" in bad or not conf.get("cron"):
        return
    M = cfg.mtab()
    for e in conf["cron"]:
        try:
            mn = e[2] if len(e) > 2 else M.hub()
        except LookupError as err:
            r.bad(g, f"{source} cron entry {list(e)!r}: {err}")
            continue
        if mn not in M.MACHINES:
            r.bad(g, f".taskq.toml cron entry {list(e)!r} runs on {mn!r}, not a machine")
        elif conf.get("entry") and not M.MACHINES[mn].get("repo"):
            r.bad(g, f".taskq.toml cron entry {list(e)!r} runs on {mn}, which has no repo to run entry from")


# ---------------- plugins ----------------
def core_modules():
    return {os.path.splitext(os.path.basename(p))[0] for d in ("queue", "sites", "monitor", "sync")
            for p in glob.glob(os.path.join(CORE, d, "*.py"))}


def check_labels(r):
    """The labels plugin (progress report wording): PLAN_TITLES() runs and returns {number: title}."""
    g = "plugins"
    r.checked(g)
    try:
        titles = cfg.plan_titles()
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"loading the labels plugin failed: {e}")
        return
    if titles is not None:
        try:
            got = titles()
        except Exception as e:  # noqa: BLE001
            r.bad(g, f"PLAN_TITLES() in the labels plugin failed: {type(e).__name__}: {e}")
            return
        if not isinstance(got, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in got.items()):
            r.bad(g, f"PLAN_TITLES() in the labels plugin must return {{number: title}} (all strings), got {type(got).__name__}")


def check_plugins(r):
    g = "plugins"
    core = core_modules() - {"taskq_api"}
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


def check_bundle(r):
    import relay_bundle as B
    g = "bundle"
    r.checked(g)
    out = tempfile.mkdtemp(prefix="check_bundle.")
    try:
        files = B.contents(None)
        B.publish(files, out)
    except Exception as e:  # noqa: BLE001
        r.bad(g, f"cannot build a bundle: {e}")
        return
    finally:
        shutil.rmtree(out, ignore_errors=True)
    for f in missing_plugins(files):
        r.bad(g, f"plugin {f} is not in the bundle: executors and the store load plugins from their bundle")


def missing_plugins(files):
    """Required plugin files missing from a bundle, using the same mapping as the builder."""
    import relay_bundle as B
    expected = (os.path.normpath(os.path.join(d, name)) for d, names, _ in B.plugin_paths() for name in names)
    return [p for p in expected if p not in files]


CHECKS = dict(machines=check_machines, project=check_project, plugins=check_plugins, bundle=check_bundle)


def run(only=None, quick=False):
    """-> Report."""
    r = Report()
    groups = [x for x in GROUPS if (not only or x in only) and not (quick and x in SLOW and not only)]
    for x in groups:
        try:
            CHECKS[x](r)
        except Exception as e:  # noqa: BLE001
            r.bad(x, f"the check of this group failed: {type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}")
        r.counts.setdefault(x, 0)
    return r


def main(argv):
    ap = argparse.ArgumentParser(description="check machine table, project file, plugins and bundle (read-only)")
    ap.add_argument("--quick", action="store_true", help="do not check the bundle")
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

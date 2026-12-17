"""Account directories. Show effective paths, or add local aliases without moving open files."""
import argparse
import os
from pathlib import Path
import sys

import cfg
import proto as P


def machine(name=None):
    """Use the table only when available. Looking up another account never opens a connection."""
    if os.path.isfile(os.path.join(cfg.config_dir(), "machines.py")):
        table = cfg.mtab()
        name = name or table.whoami()
        if name in table.MACHINES:
            return name, table.machine(name)
    if name:
        raise ValueError(f"unknown machine: {name}")
    return None, {}


def roots(entry):
    root = entry.get("root")
    roles = entry.get("roles") or ()
    if root and entry.get("scheduler"):
        yield "executor", root
    if root and "store" in roles:
        yield "store", root


def machine_data(entry):
    if entry.get("data"):
        return Path(entry["data"])
    if entry.get("root") and entry.get("scheduler"):
        return Path(entry["root"]) / P.ROOT["data"]


def database():
    """A container host can expose the hub database for path lookup without directing local writes there."""
    view = Path(P.HUB_VIEW).expanduser()
    if (view.is_symlink() and (view / P.DB).is_file() and not (cfg.project_conf() or {}).get("state")
            and not any(os.environ.get(k) for k in ("TASKQ_DB", "TASKQ_STATE", "TASKQ_ROOT"))):
        return str(view / P.DB)
    return cfg.db_path()


def show(args):
    ap = argparse.ArgumentParser(description="Show account paths. --machine uses configured paths and leaves ~ unexpanded.")
    ap.add_argument("name", nargs="?", choices=["home", "site", "project", "data", "db", "api", *P.BASE_PATHS])
    ap.add_argument("--machine")
    a = ap.parse_args(args)
    remote = bool(a.machine)
    if not remote and a.name in ("site", "home", "db"):
        print(P.path("config") if a.name == "site" else database() if a.name == "db" else os.path.expanduser(P.BASE_DIR))
        return
    try:
        name, entry = machine(a.machine)
    except ValueError as e:
        ap.error(str(e))
    paths = dict(home=P.BASE_DIR, **P.BASE_PATHS)
    roles = entry.get("roles") or ()
    if not remote:
        paths.update({k: P.path(k) for k in P.BASE_PATHS})
        paths.update(core=cfg.CORE, config=cfg.config_dir(), site=P.path("config"), state=cfg.local_state().rstrip("/") or "/")
        paths["envs"] = cfg.specs_dir()
        if not cfg.standalone():
            paths["project"] = cfg.project_dir()
        if "hub" in roles or Path(P.HUB_VIEW).expanduser().is_symlink():
            paths["db"] = database()
    if remote and entry.get("repo"):
        paths["project"] = entry["repo"]
    for key in ("hub", "store", "executor"):
        if key not in roles and (remote or not os.path.isdir(paths[key])):
            paths.pop(key)
    paths.update(roots(entry))
    if data := machine_data(entry):
        paths["data"] = str(data)
    if remote and "hub" in roles:
        paths["db"] = os.path.join(P.HUB_STATE_DIR, P.DB)
    if not remote:
        if os.environ.get("TASKQ_ROOT"):
            paths["executor"] = os.environ["TASKQ_ROOT"]
        if os.environ.get("TASKQ_DATA") or os.environ.get("TASKQ_ROOT"):
            paths["data"] = cfg.data_dir()
        paths = {k: os.path.expanduser(v) for k, v in paths.items()}
        for key in ("executor", "store"):
            alias = P.path(key)
            if key in paths and os.path.isdir(alias) and os.path.isdir(paths[key]) and os.path.samefile(alias, paths[key]):
                paths[key] = alias
    paths["api"] = os.path.join(paths["core"], "queue")
    if a.name:
        if a.name not in paths:
            ap.error(f"no {a.name} path configured here")
        print(paths[a.name])
        return
    if name:
        print(f"machine    {name}")
    for key, value in paths.items():
        if key == "api" or key == "site" and value == paths["config"]:
            continue
        target = value if remote else os.path.realpath(value)
        print(f"{key:10} {value}" + (f" -> {target}" if value != target else ""))


def aliases(entry):
    """Destinations relative to the account home tree. Use existing sources only."""
    for name, path in P.LEGACY_DIRS.items():
        yield name, Path(path).expanduser()
    yield "envs", Path(P.path("config", "specs"))
    old = Path(P.LEGACY_DIRS["state"]).expanduser()
    for log in sorted(old.glob("agent-*.log")):
        yield "logs/" + log.name, log
    for name, path in roots(entry):
        yield name, Path(path).expanduser()
    data = machine_data(entry)
    if data:
        yield P.TASK_LOGS, data.expanduser() / P.TASK_LOGS
        colocated = entry.get("root") and entry.get("scheduler") and "store" in (entry.get("roles") or ())
        worker_data = Path(entry["root"]) / P.ROOT["data"] if colocated else data
        yield P.WORKER_LOGS, worker_data.expanduser() / P.WORKER_LOGS
    if entry.get("repo"):
        repo = Path(entry["repo"]).expanduser()
        if (repo / ".taskq.toml").is_file():
            yield "projects/" + repo.name, repo
    if "hub" in (entry.get("roles") or ()):
        yield "hub/state", old


def link_existing(pairs, apply=False):
    """Preflight all conflicts. Never replace a file, even if someone creates it after preflight."""
    base = Path(P.BASE_DIR).expanduser()
    if (base.parent / P.WS_SENT).exists() or (base.parent / P.WS_DONE).is_dir():
        raise ValueError(f"{base} contains workspace metadata")
    pending = []
    for rel, source in pairs:
        dest = base / rel
        if dest == source or not source.exists():
            continue
        if not source.is_dir() and not (source.is_file() and source.suffix == ".log"):
            raise ValueError(f"expected a directory: {source}")
        if dest.exists() and dest.samefile(source):
            continue
        if dest.is_symlink() or dest.exists():
            raise ValueError(f"{dest} already exists and differs from {source}")
        if dest.parent != base and (dest.parent.is_symlink() or dest.parent.exists() and not dest.parent.is_dir()):
            raise ValueError(f"cannot add links under {dest.parent}")
        if not source.is_absolute() or source.resolve() in dest.resolve().parents:
            raise ValueError(f"invalid source for {dest}: {source}")
        pending.append((dest, source))
    for dest, source in pending:
        print(f"{'link' if apply else 'would link'} {dest} -> {source}")
        if apply:
            base.mkdir(mode=0o700, exist_ok=True)
            dest.parent.mkdir(mode=0o700, exist_ok=True)
            dest.symlink_to(os.path.relpath(source, dest.parent.resolve()))
            if not dest.samefile(source):
                raise OSError(f"check failed for {dest}")
    if not pending:
        print("no links needed")


def main(argv):
    ap = argparse.ArgumentParser(description="Link existing local files into the account layout. Leaves all sources in place.")
    ap.add_argument("--apply", action="store_true", help="create missing links (default: preview)")
    a = ap.parse_args(argv)
    try:
        _, entry = machine()
        link_existing(aliases(entry), a.apply)
    except (OSError, ValueError) as e:
        print(f"{sys.argv[0]}: {e}", file=sys.stderr)
        return 1

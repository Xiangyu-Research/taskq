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
    """The configured roots and data paths, without expanding the machine's home."""
    paths = {}
    root = entry.get("root")
    if root and cfg.mtab().capability(entry) is not None:
        paths["executor"] = root
        paths["data"] = os.path.join(root, P.ROOT["data"])
    if root and "store" in (entry.get("roles") or ()):
        paths["store"] = root
    if entry.get("data"):
        paths["data"] = entry["data"]
    return paths


def database():
    """A container host can expose the hub database for path lookup without directing local writes there."""
    view = Path(P.HUB_VIEW).expanduser()
    if (view.is_symlink() and (view / P.DB).is_file() and not (cfg.project_conf() or {}).get("state")
            and not any(os.environ.get(k) for k in ("TASKQ_DB", "TASKQ_STATE", "TASKQ_ROOT"))):
        return str(view / P.DB)
    return cfg.db_path()


def account_paths(entry, remote):
    """Only local paths use this process's overrides, project, and existing aliases."""
    roles = entry.get("roles") or ()
    paths = {"home": P.BASE_DIR, **roots(entry)}
    if remote:
        paths.update(site=P.CONFIG_DIR, envs=os.path.join(P.CONFIG_DIR, "specs"))
        if "hub" in roles:
            paths["db"] = os.path.join(P.HUB_STATE_DIR, P.DB)
        if entry.get("repo"):
            paths["project"] = entry["repo"]
    else:
        paths.update(core=cfg.CORE, config=cfg.config_dir(), site=P.path("config"), envs=cfg.specs_dir(),
                     state=cfg.local_state().rstrip("/") or "/")
        if not cfg.standalone():
            paths["project"] = cfg.project_dir()
        if "hub" in roles or Path(P.HUB_VIEW).expanduser().is_symlink():
            paths["db"] = database()
        if root := os.environ.get("TASKQ_ROOT"):
            paths["executor"] = root
        if root or os.environ.get("TASKQ_DATA"):
            paths["data"] = cfg.data_dir()
    for key, default in P.BASE_PATHS.items():
        if key in paths:
            continue
        value = default if remote else P.path(key)
        if key in ("hub", "store", "executor") and key not in roles and (remote or not os.path.isdir(value)):
            continue
        paths[key] = value
    if not remote:
        paths = {k: os.path.expanduser(v) for k, v in paths.items()}
        for key in ("executor", "store"):
            alias = P.path(key)
            if key in paths and os.path.isdir(alias) and os.path.isdir(paths[key]) and os.path.samefile(alias, paths[key]):
                paths[key] = alias
    paths["api"] = os.path.join(paths["core"], "queue")
    return paths


def show(args):
    ap = argparse.ArgumentParser(description="Show account paths. --machine uses configured paths and leaves ~ unexpanded.")
    ap.add_argument("name", nargs="?", choices=["home", "site", "project", "data", "db", "api", "envs", *P.BASE_PATHS])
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
    paths = account_paths(entry, remote)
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
    old = Path(P.LEGACY_DIRS["state"]).expanduser()
    for log in sorted(old.glob("agent-*.log")):
        yield "logs/" + log.name, log
    paths = roots(entry)
    for key in ("executor", "store"):
        if key in paths:
            yield key, Path(paths[key]).expanduser()
    if "data" in paths:
        data = Path(paths["data"])
        yield P.TASK_LOGS, data.expanduser() / P.TASK_LOGS
        worker_data = Path(paths["executor"]) / P.ROOT["data"] if "executor" in paths and "store" in paths else data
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

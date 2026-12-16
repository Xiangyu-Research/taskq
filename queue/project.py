#!/usr/bin/env python3
"""Find the user's project: the project root holds .taskq.toml, the project's settings (fields: schema.PROJECT_FIELDS, taskq
machines fields PROJECT_FIELDS; dirs relative to the project root), e.g.

    config = "config"
    plugins = ["plugins"]
    experiments = "exps/*/experiments.py"

    [auto]
    advance = false

Lookup order: an explicit dir (--project; taskq passes it to child processes via TASKQ_PROJECT) > find .taskq.toml upwards from the
current dir. Standard library only, no core modules imported.

    python3 project.py sh [--project dir]   export statements for bash (TASKQ_REPO, TASKQ_PROJECT, TASKQ_CONFIG, TASKQ_PLUGINS; ones already set
                                            are not printed; with --project all are, and those it does not state are unset); no
                                            project found, or a dir without .taskq.toml, prints nothing and exits 1
"""
import json
import os
import re
import shlex
import subprocess
import sys
import time
from tomllib import loads

NAME = ".taskq.toml"


def find(explicit=None, start=None):
    """The project root (absolute path); not found -> None."""
    if not explicit and os.environ.get("TASKQ_STANDALONE") == "1":
        return None
    for v in (explicit, os.environ.get("TASKQ_PROJECT")):
        if v:
            return os.path.abspath(os.path.expanduser(v))
    d = os.path.abspath(start or os.getcwd())
    while True:
        if os.path.isfile(os.path.join(d, NAME)):
            return d
        up = os.path.dirname(d)
        if up == d:
            return None
        d = up


def dump(d):
    """{key: str, bool, int, list of them, or a table {key: ...} (nested ones too)} -> TOML text (tables last, [a.b] for nested)."""
    def val(v):
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, int):
            return str(v)
        if isinstance(v, str):
            return json.dumps(v, ensure_ascii=False)
        if isinstance(v, (list, tuple)):
            return "[" + ", ".join(val(x) for x in v) + "]"
        raise TypeError(f"{NAME} cannot hold {v!r}")

    def table(t, path):
        plain = "".join(f"{k} = {val(v)}\n" for k, v in t.items() if not isinstance(v, dict))
        sub = [(k, v) for k, v in t.items() if isinstance(v, dict)]
        head = f"\n[{'.'.join(path)}]\n" if path and (plain or not sub) else ""
        return head + plain + "".join(table(v, path + (k,)) for k, v in sub)
    return table(d, ())


def load(root):
    """The project root's .taskq.toml -> dict; no such file -> {}."""
    p = os.path.join(root, NAME)
    if not os.path.isfile(p):
        return {}
    with open(p, "rb") as f:
        return loads(f.read().decode("utf-8"))


def resolve(root, path):
    return os.path.normpath(os.path.join(root, os.path.expanduser(path)))


def plugin_paths(root, paths):
    return [resolve(root, p) for p in ([paths] if isinstance(paths, str) else paths or [])]


def env_of(root):
    """The project's env vars {name: value}: always TASKQ_REPO and TASKQ_PROJECT; TASKQ_CONFIG and TASKQ_PLUGINS only when
    .taskq.toml states them (without config, cfg.py takes the site settings dir)."""
    conf = load(root)
    out = {"TASKQ_REPO": root, "TASKQ_PROJECT": root}
    if conf.get("config"):
        out["TASKQ_CONFIG"] = resolve(root, conf["config"])
    if "plugins" in conf:
        out["TASKQ_PLUGINS"] = os.pathsep.join(plugin_paths(root, conf["plugins"]))
    return out


def origin(root):
    """The git origin of the repo at root, as host/path (no scheme, user or .git; lower case); None when unknown."""
    try:
        url = subprocess.run(["git", "-C", root, "remote", "get-url", "origin"], capture_output=True, text=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.fullmatch(r"(?:[a-z+]+://)?(?:[^@/]+@)?([^:/]+)[:/](.+?)(?:\.git)?/?", url)
    return f"{m.group(1)}/{m.group(2)}".lower() if m else (url.lower() or None)


def fast_forward(root, tries=1):
    """Fetch only main. A second fetch in this checkout must not change our merge via FETCH_HEAD."""
    def git(*args):
        try:
            r = subprocess.run(["git", "-C", root, *args], capture_output=True, text=True, timeout=60)
        except subprocess.TimeoutExpired as e:
            raise RuntimeError(f"git {args[0]} in {root} timed out") from e
        if r.returncode:
            raise RuntimeError(f"git {args[0]} in {root}: {(r.stderr or r.stdout).strip()[-200:]}")
        return r.stdout.strip()

    remote = "refs/remotes/origin/main"
    for attempt in range(1, tries + 1):
        try:
            git("fetch", "-q", "--no-write-fetch-head", "origin", f"refs/heads/main:{remote}")
            break
        except RuntimeError:
            if attempt == tries:
                raise
            time.sleep(attempt * 5)
    head, target = git("rev-parse", "HEAD", remote).splitlines()
    if target != head:
        if git("status", "--porcelain"):
            raise RuntimeError(f"{root} has local changes, refusing to update")
        if git("merge-base", "HEAD", target) != head:
            raise RuntimeError(f"{root} has local commits, refusing to update")
        git("merge", "-q", "--ff-only", target)
    return head, target


def export(root, force=False):
    """Set the project's env vars in os.environ (ones already set are unchanged; force: --project was explicit, overwrite) -> the
    newly set {name: value}. With force, the ENV_VARS this project does not state are removed (left over from another project)."""
    env = env_of(root)
    new = {k: v for k, v in env.items() if force or k not in os.environ}
    if force:
        for k in set(ENV_VARS) - set(env):
            os.environ.pop(k, None)
    os.environ.update(new)
    return new


ENV_VARS = ("TASKQ_REPO", "TASKQ_PROJECT", "TASKQ_CONFIG", "TASKQ_PLUGINS")


def main(argv):
    if not argv or argv[0] != "sh" or len(argv) not in (1, 3) or (len(argv) == 3 and argv[1] != "--project"):
        print(__doc__.split("\n\n")[-1].rstrip(), file=sys.stderr)
        return 2
    force = len(argv) == 3
    root = find(argv[2] if force else None)
    if not root:
        print(f"project.py: no {NAME} above {os.getcwd()} and TASKQ_PROJECT is not set", file=sys.stderr)
        return 1
    if not os.path.isfile(os.path.join(root, NAME)):
        print(f"project.py: {root} has no {NAME}", file=sys.stderr)
        return 1
    env = export(root, force=force)
    for k in sorted(set(ENV_VARS) - set(env)) if force else ():
        print(f"unset {k}")
    for k, v in env.items():
        print(f"export {k}={shlex.quote(v)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

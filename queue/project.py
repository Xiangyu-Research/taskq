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


_ESC = {"b": "\b", "t": "\t", "n": "\n", "f": "\f", "r": "\r", '"': '"', "\\": "\\"}
_BASIC = re.compile(r'"((?:[^"\\\n]|\\.)*)"')
_KEY = re.compile(r"([A-Za-z0-9_-]+)[ \t]*=[ \t]*")
_HEAD = re.compile(r"\[[ \t]*([A-Za-z0-9_-]+(?:[ \t]*\.[ \t]*[A-Za-z0-9_-]+)*)[ \t]*\]")
_ATOM = re.compile(r"(true|false|[+-]?\d[\d_]*)(?=[ \t\r\n,\]#]|$)")


def _unq(s):
    return re.sub(r"\\(u[0-9a-fA-F]{4}|U[0-9a-fA-F]{8}|.)",
                  lambda m: chr(int(m.group(1)[1:], 16)) if len(m.group(1)) > 1 else _ESC.get(m.group(1), m.group(0)), s)


def parse(text):
    """The part of TOML a .taskq.toml uses, for when tomllib is absent (Python < 3.11): key = value with strings ("..." or
    '...'), true / false, integers and arrays of them (nested, over several lines), [table] and [table.sub] headers, comments.
    Anything else is an error naming the line."""
    out, n = {}, len(text)
    tab, heads = out, set()

    def err(p, what):
        raise ValueError(f"{NAME} line {text.count(chr(10), 0, p) + 1}: {what}")

    def skip(p, lines=True):
        while p < n:
            if text[p] in " \t\r" or (lines and text[p] == "\n"):
                p += 1
            elif text[p] == "#":
                while p < n and text[p] != "\n":
                    p += 1
            else:
                break
        return p

    def value(p):
        c = text[p] if p < n else ""
        if c == '"':
            m = _BASIC.match(text, p)
            if not m:
                err(p, "unterminated string")
            return _unq(m.group(1)), m.end()
        if c == "'":
            e = text.find("'", p + 1)
            if e < 0 or "\n" in text[p:e]:
                err(p, "unterminated string")
            return text[p + 1:e], e + 1
        if c == "[":
            arr, p = [], skip(p + 1)
            while p < n and text[p] != "]":
                v, p = value(p)
                arr.append(v)
                p = skip(p)
                if p < n and text[p] == ",":
                    p = skip(p + 1)
                elif p < n and text[p] != "]":
                    err(p, "expected , or ] in an array")
            if p >= n:
                err(p, "unterminated array")
            return arr, p + 1
        m = _ATOM.match(text, p)
        if not m:
            err(p, f"cannot parse the value {text[p:text.find(chr(10), p) if chr(10) in text[p:] else n]!r}")
        v = m.group(1)
        return (v == "true") if v in ("true", "false") else int(v.replace("_", "")), m.end()

    p = 0
    while True:
        p = skip(p)
        if p >= n:
            return out
        m = _HEAD.match(text, p)
        if m:
            path = tuple(x.strip() for x in m.group(1).split("."))
            if path in heads:
                err(p, f"{'.'.join(path)} defined twice")
            heads.add(path)
            tab = out
            for k in path:
                tab = tab.setdefault(k, {})
                if not isinstance(tab, dict):
                    err(p, f"{k} is not a table")
        else:
            m = _KEY.match(text, p)
            if not m:
                err(p, f"cannot parse: {text[p:].splitlines()[0]}")
            if m.group(1) in tab:
                err(p, f"{m.group(1)} set twice")
            tab[m.group(1)], end = value(m.end())
        p = skip(m.end() if m.re is _HEAD else end, lines=False)
        if p < n and text[p] != "\n":
            err(p, "expected the end of the line")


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


def loads(text):
    """.taskq.toml text -> dict (tomllib when present, else parse)."""
    try:
        import tomllib
    except ImportError:
        return parse(text)
    return tomllib.loads(text)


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

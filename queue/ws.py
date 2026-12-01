"""Workspaces: a task is a workspace dir on the hub's disk with a pipeline file (proto.WS_FILE; fields schema.WS_FIELDS, steps
schema.WS_STEP_FIELDS). Each step is one task in the hub queue (recipe proto.WS_RECIPE, key <workspace dir path without the leading />@<step>):
the workspace dir is sent to the chosen executor (under its data dir at exec_rel), the step's commands run there one after another in that
copy, and the whole copy comes back to the workspace dir, merged against what was sent (proto.WS_SENT); a done marker under proto.WS_DONE
is written last. The next step is queued once the step before is back.
"""
import base64
import os
import re

import proto as P


def key_of(path, step):
    """Workspace dir (real absolute path) and step (from 1) -> task key."""
    return f"{path.lstrip('/')}{P.WS_SEP}{step}"


def parse_key(key):
    """Task key -> (workspace dir path, step), or None when it is not a workspace step's key."""
    path, sep, step = (key or "").rpartition(P.WS_SEP)
    if not sep or not path or not step.isdigit() or int(step) < 1:
        return None
    return "/" + path, int(step)


def exec_rel(path, data):
    """Workspace dir (real absolute path) -> its copy's path relative to an executor's data dir: inside the store data dir `data`, the same
    relative path; elsewhere proto.ABS/<path without the leading />."""
    data = os.path.realpath(data)
    if path == data or path.startswith(data.rstrip("/") + "/"):
        return os.path.relpath(path, data)
    return f"{P.ABS}/{path.lstrip('/')}"


def store_path(rel, data):
    """A path relative to the data dir as the store sees it: proto.ABS/<p> is /<p>, anything else is under `data`."""
    head, _, rest = rel.partition("/")
    return "/" + rest if head == P.ABS and rest else os.path.join(data, rel)


def done_rel(step):
    """The done marker of a step, relative to the workspace dir (and to its copy)."""
    return f"{P.WS_DONE}/{step}"


_RUN = 'bash -c "$(printf %s {} | base64 -d)"'
_RUN_RE = re.compile(r'bash -c "\$\(printf %s ([A-Za-z0-9+/=]+) \| base64 -d\)"')


def step_cmd(cmds, step):
    """A step's commands -> the one shell command the task runs in the copy: each command with bash in turn, stopping at the first
    that exits non-zero; the done marker is written (temp file, then rename) only once all of them exited 0. Each command travels
    base64-encoded, so no {name} in it is read as a template."""
    marker = done_rel(step)
    run = " && ".join(_RUN.format(base64.b64encode(c.encode()).decode()) for c in cmds)
    return f"{run} && mkdir -p {P.WS_DONE} && : > {marker}.part && mv -f {marker}.part {marker}"


def commands_of(cmd):
    """step_cmd's output -> the step's commands (for display)."""
    return [base64.b64decode(b).decode() for b in _RUN_RE.findall(cmd or "")]


def as_list(v):
    return [v] if isinstance(v, str) else list(v or [])


def params_for(path, step, steps, data, label=None):
    """Hub queue params of step `step` (from 1) of the workspace dir `path` (real absolute path), whose pipeline steps are `steps` (dicts with
    schema.WS_STEP_FIELDS, defaults filled), for a store whose data dir is `data`."""
    s = steps[step - 1]
    p = dict(key=key_of(path, step), ws=path, step=step, n=len(steps), cmd=step_cmd(as_list(s["cmd"]), step),
             env=as_list(s["env"]), out=exec_rel(path, data), done=[done_rel(step)], device=s.get("device") or "gpu")
    for k in ("res", "place", "out_gb"):
        if s.get(k):
            p[k] = s[k]
    if label:
        p["label"] = label
    if s.get("name"):
        p["name"] = s["name"]
    return p

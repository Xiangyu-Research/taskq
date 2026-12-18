"""Pipeline identity, frozen workspace steps and sequential advancement.
Only rw mounts persist between steps. A returned success marker unlocks the next step.
"""
import base64
import hashlib
import json
import math
import os
import re
import shlex

import frozen
import proto as P
import schema


def source(path):
    """Pipeline identity: a real directory for pipeline.toml, the real filename for any other TOML."""
    return os.path.dirname(path) if os.path.basename(path) == P.WS_FILE and not os.path.isdir(path) else path


def pipeline(path):
    return path if path.endswith(".toml") and not os.path.isdir(path) else os.path.join(path, P.WS_FILE)


def directory(path):
    return os.path.dirname(pipeline(path))


def step_id(path, step):
    """The step token travels with the copy in sent.json. Keep the original number for pipeline.toml."""
    name = os.path.basename(pipeline(path))
    return step if name == P.WS_FILE else f"{name}{P.WS_SEP}{step}"


def key_of(path, step):
    """Pipeline identity and step (from 1) -> task key."""
    return f"{source(path).lstrip('/')}{P.WS_SEP}{step}"


def parse_key(key):
    """Task key -> (pipeline identity, step), or None when it is not a workspace step's key."""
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


def done_rel(step):
    """The done marker of a step, relative to the workspace dir (and to its copy)."""
    return f"{P.WS_DONE}/{step}"


_RUN = 'bash -c "$(printf %s {} | base64 -d)"'
_RUN_RE = re.compile(r'bash -c "\$\(printf %s ([A-Za-z0-9+/=]+) \| base64 -d\)"')


def step_cmd(cmds, step):
    """A step's commands -> the one shell command the task runs in the copy: each command with bash in turn, stopping at the first
    that exits non-zero; the done marker is written (temp file, then rename) only once all of them exited 0. Each command travels
    base64-encoded, so no {name} in it is read as a template."""
    marker = shlex.quote(done_rel(step))
    run = " && ".join(_RUN.format(base64.b64encode(c.encode()).decode()) for c in cmds)
    return f"{run} && mkdir -p {P.WS_DONE} && : > {marker}.part && mv -f {marker}.part {marker}"


def commands_of(cmd):
    """step_cmd's output -> the step's commands (for display)."""
    return [base64.b64decode(b).decode() for b in _RUN_RE.findall(cmd or "")]


def params_for(path, step, steps, mounted, label=None):
    """Build the executor copy identity and parameters for a single step."""
    s = steps[step - 1]
    root, token = directory(path), step_id(path, step)
    p = dict(key=key_of(path, step), ws=root, step=token, n=len(steps), cmd=step_cmd(schema.strings(s["cmd"]), token),
             env=schema.strings(s["env"]), out=mounted_copy(key_of(path, step)), mounted=mounted, done=[done_rel(token)], device=s["device"])
    for k in ("res", "out_gb", "vars"):
        if s.get(k):
            p[k] = s[k]
    if label:
        p["label"] = label
    if s.get("name"):
        p["name"] = s["name"]
    return p


class WsError(ValueError):
    """A workspace that cannot be queued: the one-line reason."""


HEADROOM = 1.2  # room a step needs on the executor: this many times the workspace's GB plus the step's out_gb, rounded up
_BAD_PATH = re.compile(r"[\s\x00-\x1f\x7f*?\[{}]")


def store_data():
    """The store's data dir as the hub sees it (real path)."""
    import cfg
    M = cfg.mtab()
    return os.path.realpath(M.expand(M.data()))


def validate_identity(path, data=None):
    """Validate workspace identity without reading definitions or writing environment locks."""
    import spec as S
    path = source(path)
    root, f = directory(path), pipeline(path)
    if _BAD_PATH.search(path) or "|" in os.path.basename(f):
        raise WsError(f"{path!r}: no whitespace, control characters, *, ?, [ or braces in a workspace's path or | in its pipeline name")
    why = S.bad_key(key_of(path, 1))
    if why:
        raise WsError(f"{path} cannot be a task name: {why}")
    data = store_data() if data is None else data
    rel = exec_rel(root, data)
    if rel == "." or len(rel.split("/")) < 2:
        raise WsError(f"{root} is the store's data dir or directly in it: put the workspace at least one dir further down")
    return rel


def load(path, data=None, doc=None, lock=True):
    """Pipeline identity -> label, expanded steps, size and dependencies. lock=False leaves env files unlocked."""
    path = source(path)
    root, f = directory(path), pipeline(path)
    if not os.path.isdir(root):
        raise WsError(f"{root} is not an existing dir")
    data = store_data() if data is None else data
    validate_identity(path, data)
    if doc is None and not os.path.isfile(f):
        raise WsError(f"no {os.path.basename(f)} in {root}")
    if doc is None:
        doc = definition(path)
    import pipeline as pipelines
    return pipelines.load(path, data, doc, lock)


def size_of(root, links=None):
    import ws_files as W
    try:
        return sum(n for n, _ in W.scan(root, links, sendable=True).values())
    except (W.Unsent, OSError) as e:
        raise WsError(str(e)) from None


def env_files(path, envs, lock=True):
    """A step's envs -> the same with each env file of the workspace (envs.ws_file) replaced by the env made from it (envs.ws_env,
    locked there unless lock=False); one that does not lock -> WsError."""
    import cfg
    cfg.mtab()
    import envs as EV
    try:
        return [EV.ws_env(path, e, lock) if EV.ws_file(e) else e for e in envs]
    except EV.EnvError as e:
        raise WsError(str(e)) from None


def plan_key(path):
    return frozen.WS_PREFIX + path


def saved(path, db=None):
    """One plan per absolute pipeline identity. No plan yet for a dependency that has never been submitted."""
    import db as D
    if db is None:
        import taskq
        store = taskq.ST()
        db = store.conn() if store.db and store.exists() else D.connect(ro=True)
    return D.get_meta(db, plan_key(path))


def definition(path):
    """A pipeline file at submission time, including a prerequisite that has not been submitted yet."""
    import tomllib
    f = pipeline(path)
    try:
        with open(f, "rb") as fh:
            doc = tomllib.load(fh)
        if not schema.is_strs(doc.get("after", [])):
            raise WsError("after must name pipeline files or directories")
        return doc
    except (OSError, ValueError) as e:
        raise WsError(f"cannot read {f}: {e}") from None


def count(path, db=None):
    plan = saved(path, db)
    if plan:
        return len(plan["steps"])
    import pipeline as pipelines
    doc = definition(path)
    return len(pipelines.steps(doc))


def waits_of(path, db=None):
    """Scheduling reads only the frozen plan, even if the workspace still exists."""
    plan = saved(path, db)
    if plan is None:
        raise WsError(f"missing submitted plan for {path}")
    needs = plan.get("needs")
    if not isinstance(needs, dict) or any(type(n) is not int or n < 1 for n in needs.values()):
        raise WsError(f"invalid frozen dependencies for {path}")
    return dict(needs)


def traverse(roots, dependencies, *, ordered=True):
    """Yield dependency-order nodes and exact cycle rings, or just nodes in visit order."""
    end = object()
    frames, seen, path = [(end, iter(roots))], set(), {}
    while frames:
        parent, children = frames[-1]
        key = next(children, end)
        if key is end:
            frames.pop()
            if ordered and parent is not end:
                del path[parent]
                yield parent, None
        elif key in path:
            yield key, list(path)[path[key]:]
        elif key not in seen:
            seen.add(key)
            if (deps := dependencies(key)) is not None:
                if ordered:
                    path[key] = len(path)
                else:
                    yield key, None
                frames.append((key, iter(deps)))


def cycle(path, w, db=None):
    """Check the whole graph. Only submission can read unsubmitted prerequisites."""
    import pipeline as pipelines

    def deps(node):
        if node == path:
            return sorted(set(w["after"]), reverse=True)
        plan = saved(node, db)
        if plan is not None:
            return list(plan["needs"])[::-1]
        doc = definition(node)
        pipelines.steps(doc)
        return [pipelines.dependency(directory(node), a) for a in schema.strings(doc.get("after"))]

    for _, ring in traverse((path,), deps):
        if ring:
            trail = " -> ".join([*ring, ring[0]])
            raise WsError(f"after dependencies make a cycle ({trail}): none of them would ever be sent")


def left(d, n, tasks, relay, failed):
    """Done markers and removal of the final copy determine whether a prerequisite is satisfied."""
    k = len(done_steps(d, n))
    bad = sorted(t["key"] for t in tasks if t["key"] in failed or t.get("state") in (P.S_FAILED, P.S_BAD) or t.get("bad"))
    if bad and k < n:
        return f"waiting for {d}, whose step {parse_key(bad[0])[1]} failed ({k}/{n} steps done; taskq show {bad[0]})"
    if k < n:
        return f"waiting for {d} ({k}/{n} steps done{'' if tasks else '; none of its steps is in the hub queue'})"
    if any((parse_key(r) or ("",))[0] == d for r in relay):
        return f"waiting for {d} ({k}/{n} steps done; its last copy is not removed from the executor yet)"
    return None


def wait_reasons(keys, tasks, relay, failed=()):
    """Workspace steps (task keys) -> {key: why it is not sent} for those whose workspace waits for another (waits_of, left).
    tasks: the hub queue's tasks; relay: keys with a relay record; failed: keys failed on an executor."""
    by, memo, out, failed = {}, {}, {}, set(failed)
    # Removing an old done marker can make two steps runnable. Only one copy may own sent.json.
    active = staged_dirs(relay)
    for t in tasks:
        x = parse_key(t["key"])
        if x:
            by.setdefault(x[0], []).append(t)
            if t.get("state") in (P.S_CLAIMED, P.S_BUSY) and t.get("recipe") == P.WS_RECIPE:
                active.setdefault(directory(x[0]), t["key"])
    for key in keys:
        path = parse_key(key)[0]
        root = directory(path)
        if root in active and active[root] != key:
            out[key] = f"waiting for {active[root]} to release the workspace {root}"
            continue
        try:
            why = []
            for d, n in sorted(waits_of(path).items()):
                if (d, n) not in memo:
                    memo[d, n] = left(d, n, by.get(d, []), relay, failed)
                if memo[d, n]:
                    why.append(memo[d, n])
        except WsError as e:
            out[key] = f"held: {e}"
            continue
        if why:
            out[key] = "; ".join(why)
        else:
            active[root] = key
    return out


def mounted_copy(key):
    return f"{P.WS_COPIES}/{hashlib.sha256(key.encode()).hexdigest()}"


def freeze(path, w, data, db=None):
    """Resolve once, including the number of steps required from each external pipeline."""
    import spec as S
    cycle(path, w, db)
    needs = {d: count(d, db) for d in sorted(set(w["after"]))}
    steps = []
    for i in range(1, len(w["steps"]) + 1):
        p = params_for(path, i, w["steps"], w["mounted"], w["label"])
        try:
            sp = S.resolve(P.WS_RECIPE, p)
        except S.SpecError as e:
            raise WsError(f"step {i}: {e}") from None
        steps.append(sp)
    plan = dict(steps=steps, needs=needs)
    version = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()[:24]
    for sp in steps:
        sp["plan_id"] = version
    return plan


def with_size(sp, size):
    """The output allowance is fixed. The size of the copy can change after every step."""
    reserve = max(1, math.ceil(size * HEADROOM / 1e9 + float(sp.get("out_gb") or 0)))
    return dict(sp, out_gb=reserve, params=dict(sp["params"], out_gb=reserve))


def done_steps(path, n):
    """Steps (from 1) whose done marker is in the workspace dir."""
    root = directory(path)
    return [i for i in range(1, n + 1) if os.path.isfile(os.path.join(root, done_rel(step_id(path, i))))]


def step_source(root, token):
    """Reverse step_id using just the directory and the persisted token, even if the file has moved."""
    name, sep, i = str(token).rpartition(P.WS_SEP)
    if sep and (not name.endswith(".toml") or "/" in name) or not i.isdecimal() or int(i) <= 0:
        raise ValueError("invalid workspace step")
    return os.path.join(root, name) if name else root, int(i)


def busy(tasks, root):
    """Recheck under the hub queue lock, so concurrent submissions cannot write the same workspace."""
    for t in tasks:
        p = t.get("params") or {}
        if t.get("recipe") == P.WS_RECIPE and p.get("ws") == root and not os.path.isfile(os.path.join(root, done_rel(p.get("step")))):
            return t["key"]
    return None


def of_task(t):
    """A hub queue task -> dict(ws, step, n, label, name) when it is a workspace step, else None."""
    p = (t or {}).get("params") or {}
    if (t or {}).get("recipe") != P.WS_RECIPE or not p.get("ws"):
        return None
    try:
        _, i = step_source(p["ws"], p["step"])
        n = int(p["n"])
    except (KeyError, TypeError, ValueError):
        return None
    return dict(ws=p["ws"], step=i, n=n, label=p.get("label") or os.path.basename(p["ws"]), name=p.get("name"))


def title(t):
    """A workspace step task -> "<label>, step i/n[ (name)]" for people; None for any other task."""
    x = of_task(t)
    return f"{x['label']}, step {x['step']}/{x['n']}" + (f" ({x['name']})" if x["name"] else "") if x else None


def describe(nice, p):
    """What adding these params does, on one line."""
    _, i = step_source(p["ws"], p["step"])
    bits = [f"step {i}/{p['n']}" + (f" ({p['name']})" if p.get("name") else ""), p["device"],
            f"env {','.join(p['env'])}" if p["env"] else "no env"]
    if p.get("res"):
        bits.append("res " + ",".join(f"{n}={v}" for n, v in p["res"].items()))
    return f"{p['key']} (nice {nice}): {', '.join(bits)}; " + " && ".join(commands_of(p["cmd"]))


def submit(argv):
    """Queue a directory, a pipeline file, or a directory-free command."""
    import argparse
    import sys
    import taskq
    ap = argparse.ArgumentParser(prog="taskq submit", description="queue a workspace: its first step without a done marker "
                                 f"({P.WS_DONE}/<step>); each later step is queued once the one before is back",
                                 epilog="Use --cmd to submit a command without a pipeline file.")
    ap.add_argument("dir", nargs="?", metavar="DIR|FILE.toml", help=f"workspace dir ({P.WS_FILE} at its top) or a pipeline TOML in that dir")
    ap.add_argument("--nice", type=int, default=0, help="nice of its steps (default 0)")
    ap.add_argument("-n", "--dry-run", action="store_true", help="print what would be added, change nothing")
    ap.add_argument("--cmd", action="append", help="one shell command, without DIR")
    ap.add_argument("--gpu", action="store_true", help="with --cmd: require one GPU")
    ap.add_argument("--env", action="append", help="with --cmd: one environment")
    ap.add_argument("--mount", action="append", help="with directory-free --cmd: SOURCE:TARGET:ro|rw")
    ap.add_argument("--after", action="append", help="pipeline directory or submitted workspace key")
    ap.add_argument("--memory-gb", type=int)
    ap.add_argument("--vram-gb", type=int)
    ap.add_argument("--name")
    a = ap.parse_args(argv)
    if taskq.off_hub("submit"):
        return P.EXIT["no_queue"]
    path = source(os.path.realpath(a.dir)) if a.dir else None

    import pipeline as pipelines
    try:
        if path and (a.gpu or any(x is not None for x in (a.cmd, a.env, a.mount, a.after, a.memory_gb, a.vram_gb, a.name))):
            raise WsError("use command flags with --cmd and no directory, or put the settings in the pipeline")
        doc = definition(path) if path and os.path.isfile(pipeline(path)) else None
        return pipelines.submit(a, path, doc)
    except (OSError, ValueError) as e:
        print(f"taskq submit: {e}", file=sys.stderr)
        return P.EXIT["spec_refused"]


def relay_keys():
    import relay_store as ST
    return {key for site in (ST.load_state().get("keys") or {}).values() for key in site}


def staged_dirs(keys):
    return {directory(x[0]): key for key in keys if (x := parse_key(key))}


def next_spec(t):
    """Get the successor of a completed workspace task without consulting the submitted files."""
    path, i = parse_key(t["key"])
    root = t["params"]["ws"]
    marker = done_rel(t["params"]["step"])
    if not os.path.isfile(os.path.join(root, marker)):
        raise WsError(f"{marker} is not in the workspace")
    plan = saved(path)
    if not plan or i >= len(plan["steps"]):
        raise WsError(f"missing submitted plan for {path} step {i + 1}: restore its saved pipeline from backup")
    sp = plan["steps"][i]
    version = (t.get("spec") or {}).get("plan_id")
    if sp["key"] != key_of(path, i + 1) or not version or version != sp["plan_id"]:
        raise WsError(f"submitted plan changed for {path}, refusing to mix versions")
    return with_size(sp, size_of(root))


def main(argv):
    if argv[:1] == ["submit"]:
        return submit(argv[1:])
    print(__doc__.strip())
    return 2

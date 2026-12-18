"""Workspaces: a pipeline TOML and its containing directory on the hub (fields schema.WS_FIELDS and WS_STEP_FIELDS).
Each step is one task in the hub queue (recipe proto.WS_RECIPE, key <pipeline identity without the leading />@<step>):
the workspace dir is sent to the chosen executor (under its data dir at exec_rel), the step's commands run there one after another in that
copy, and the whole copy comes back to the workspace dir, merged against what was sent (proto.WS_SENT); a done marker under proto.WS_DONE
is written last. The hub saves one resolved plan per pipeline at submit. advance.py queues a step once the previous copy is back. Internal links stay inside the copy. An external link's
target goes to its own place over there (exec_rel) and never comes back. Steps wait (are not sent) while a
workspace in the pipeline's after, or one its links point into (proto.WS_LINKED), has steps left.
"""
import base64
import hashlib
import json
import math
import os
import re
import shlex

import common as C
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


def params_for(path, step, steps, data, label=None):
    """Hub queue params of step `step` (from 1) of the workspace dir `path` (real absolute path), whose pipeline steps are `steps` (dicts with
    schema.WS_STEP_FIELDS, defaults filled), for a store whose data dir is `data`."""
    s = steps[step - 1]
    root, token = directory(path), step_id(path, step)
    p = dict(key=key_of(path, step), ws=root, step=token, n=len(steps), cmd=step_cmd(schema.strings(s["cmd"]), token),
             env=schema.strings(s["env"]), out=exec_rel(root, data), done=[done_rel(token)], device=s["device"])
    if s.get("place") is not None:
        p["place"] = s["place"]
    for k in ("res", "out_gb", "vars", "progress"):
        if s.get(k):
            p[k] = s[k]
    p.update(schema.time_params(s))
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


def expand(doc, filename):
    """Validate and expand in declaration order. Each combination runs its whole chain, then gather runs once."""
    import check
    import spec as S
    r = check.Report()
    check.fields(r, "ws", filename, doc, schema.WS_FIELDS)
    steps = doc.get("step")
    if not steps and "step" in doc:
        r.bad("ws", f"{filename}: no [[step]]")
    if r.problems:
        raise WsError("; ".join(m for _, m in r.problems))
    names, each, shared = set(), {}, {}
    for k, v in doc.get("params", {}).items():
        if not S.VAR_NAME.fullmatch(k) or k in S.BUILTIN:
            raise WsError(f"{filename}: invalid or reserved parameter {k!r}")
        vals = v if isinstance(v, list) else [v]
        if not vals or any(not isinstance(x, (str, int, float)) or isinstance(x, float) and not math.isfinite(x) for x in vals):
            raise WsError(f"{filename}: params.{k} must be a scalar or a nonempty array of scalars")
        if isinstance(v, list):
            each[k] = list(map(str, vals))
        else:
            shared[k] = str(v)
    regular, gather = [], []
    for i, raw in enumerate(steps, 1):
        where = f"{filename} step {i}"
        check.fields(r, "ws", where, raw, schema.WS_STEP_FIELDS)
        if r.problems:
            raise WsError("; ".join(m for _, m in r.problems))
        st = schema.defaults(schema.WS_STEP_FIELDS, raw)
        for k in ("cmd", "env"):
            if k in raw and not any(x.strip() for x in st[k]):
                raise WsError(f"{where}: {k} is empty")
        for prev in st["after"]:
            if prev not in names:
                raise WsError(f"{where}: after {prev!r} must name an earlier step")
        if st["name"]:
            if st["name"] in names:
                raise WsError(f"{where}: duplicate step name {st['name']!r}")
            names.add(st["name"])
        if st["gather"]:
            gather.append(st)
        elif gather:
            raise WsError(f"{where}: gather steps must come last")
        else:
            regular.append(st)
    if not (shared or each):
        return regular + gather  # ordinary bash braces are literal for pipelines without parameters
    lists = S.list_names(each)
    if lists.keys() & (shared.keys() | each.keys()):
        raise WsError(f"{filename}: a parameter conflicts with a generated _list name")
    out = []
    try:
        if regular:
            for combo in S.combinations(each):
                out.extend(S.fill(regular, shared | combo))
        out.extend(S.fill(gather, {**shared, **lists}))
    except S.SpecError as e:
        raise WsError(f"{filename}: {e}") from None
    if any(not any(c.strip() for c in st["cmd"]) for st in out):
        raise WsError(f"{filename}: cmd is empty after parameter expansion")
    return out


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
        raise WsError(f"no {os.path.basename(f)} in {root} (taskq submit {root} --cmd <command> writes {P.WS_FILE})")
    if doc is None:
        doc = definition(path)
    import pipeline as pipelines
    if pipelines.modern(doc):
        return pipelines.load(path, data, doc, lock)
    out = expand(doc, os.path.basename(f))
    envs = {}
    for st in out:
        k = tuple(st["env"])
        if k not in envs:
            envs[k] = env_files(root, st["env"], lock)
        st["env"] = envs[k]
    links = {}
    w = dict(label=doc.get("label") or (os.path.basename(path) if path != root else None), steps=out, bytes=size_of(root, links))
    w.update(waits_in(path, doc, links, data))
    return w


def size_of(root, links=None):
    import ws_merge as W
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


def owner(t):
    """A real path -> the nearest dir at or above it with a pipeline file (the workspace it lies in), or None."""
    d = t if os.path.isdir(t) else os.path.dirname(t)
    while not os.path.isfile(os.path.join(d, P.WS_FILE)):
        if d == "/":
            return None
        d = os.path.dirname(d)
    return d


def after_of(path, doc):
    """A pipeline file's after (doc) -> real paths (relative ones from the workspace dir path)."""
    root = directory(path)
    return [source(os.path.realpath(os.path.join(root, a))) for a in schema.strings(doc.get("after"))]


def waits_in(path, doc, links, data):
    """The pipeline file's after (doc) and the workspace's links (scan) checked -> dict(after: real paths, links, linked: the other
    workspaces the links point into). A dir in after that is not another workspace, or a link whose target has no place of its
    own over there (exec_rel: the store's data dir or directly in it, or overlapping the copy) -> WsError."""
    after, root = after_of(path, doc), directory(path)
    for a, d in zip(schema.strings(doc.get("after")), after):
        if d == path:
            raise WsError(f"after: {a} is this workspace")
        if not os.path.isfile(pipeline(d)):
            raise WsError(f"after: {a} is not a workspace (no {pipeline(d)})")
    out = exec_rel(root, data)
    external = {r: t for r, t in links.items() if not C.under(t, root)}
    for rel, t in sorted(external.items()):
        r = exec_rel(t, data)
        if r == "." or len(r.split("/")) < 2:
            raise WsError(f"{rel} links to {t}, the store's data dir or a path directly in it: link something further down")
        if r == out or r.startswith(out + "/") or out.startswith(r + "/"):
            raise WsError(f"{rel} links to {t}, whose place over there ({r}) overlaps the workspace's copy ({out})")
    return dict(after=after, links=links, linked=sorted({o for o in map(owner, external.values()) if o and o != root}))


def put_linked(path, dirs):
    """Record the other workspaces the links of the workspace dir path point into (proto.WS_LINKED; its steps wait for them)."""
    f = os.path.join(directory(path), P.WS_LINKED)
    if dirs or os.path.exists(f):
        C.atomic_write(f, json.dumps(sorted(dirs)))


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
    return len(pipelines.steps(doc) if pipelines.modern(doc) else expand(doc, os.path.basename(pipeline(path))))


def waits_of(path, db=None):
    """Frozen dependencies plus any new external link targets seen while staging the workspace."""
    plan = saved(path, db)
    if plan and plan.get("mounted"):
        return dict(plan["needs"])
    needs = dict(plan["needs"]) if plan else dict.fromkeys(after_of(path, definition(path)))
    try:
        with open(os.path.join(directory(path), P.WS_LINKED)) as fh:
            got = json.load(fh)
        if not isinstance(got, list) or not all(isinstance(d, str) for d in got):
            raise WsError("invalid linked workspaces")
        for d in got:
            needs.setdefault(d, None)
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as e:
        raise WsError(f"cannot read linked workspaces in {directory(path)}: {e}") from None
    needs.pop(path, None)
    return needs


def cycle(path, w, db=None):
    """Refuse only a dependency cycle through the workspace being submitted."""
    from flow.graph import traverse

    def deps(node):
        if node == path:
            return sorted(set(w["after"]) | set(w["linked"]), reverse=True)
        try:
            return list(waits_of(node, db))[::-1]
        except WsError:
            return ()

    for _, ring in traverse((path,), deps):
        if ring and ring[0] == path:
            trail = " -> ".join([*ring, path])
            raise WsError(f"after and links make a cycle ({trail}): none of them would ever be sent")


def left(d, n, tasks, relay, failed):
    """Done markers and removal of the final copy determine whether a prerequisite is satisfied."""
    n = n or count(d)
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


def freeze(path, w, data, warnings=None, db=None):
    """Resolve once, including the number of steps required from each external pipeline."""
    import spec as S
    cycle(path, w, db)
    needs = {d: count(d, db) for d in sorted(set(w["after"]) | set(w["linked"]))}
    steps = []
    for i in range(1, len(w["steps"]) + 1):
        p = params_for(path, i, w["steps"], data, w["label"])
        if "mounted" in w:
            p["mounted"] = w["mounted"]
            p["out"] = f"{P.WS_COPIES}/{hashlib.sha256(p['key'].encode()).hexdigest()}"
        try:
            sp = S.resolve(P.WS_RECIPE, p)
        except S.SpecError as e:
            raise WsError(f"step {i}: {e}") from None
        steps.append(sp)
        if warnings is not None and sp.get("hours"):
            import refill
            opts, limits = refill.destinations(sp)
            if not opts and limits:
                name = f" ({p['name']})" if p.get("name") else ""
                warnings.append(f"step {i}{name} {refill.long_why(sp, limits)}")
    plan = dict(steps=steps, needs=needs)
    if "mounted" in w:
        plan["mounted"] = True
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
    if p.get("place") is not None:
        bits.append(f"place {','.join(p['place']) or 'none'}")
    for k, values in (("res", schema.resources(p.get("res") or {})), ("vars", p.get("vars"))):
        if values:
            bits.append(f"{k} " + ",".join(f"{n}={v}" for n, v in values.items()))
    bits.append(f"out_gb {p['out_gb']}")
    bits += [f"{k} {p[k]}" for k in ("progress", "quiet_min", "hours") if p.get(k)] + (["resumable"] if p.get("resumable") else [])
    return f"{p['key']} (nice {nice}): {', '.join(bits)}; " + " && ".join(commands_of(p["cmd"]))


def queue_first(path, plan, sp, nice):
    """The initial task and plan commit together. A competing submission must never replace the winner's plan."""
    import db as D
    import taskq
    store = taskq.ST()
    with D.tx(store.conn() if store.db else D.connect(create=True)) as db:
        if store.db and db.execute("SELECT 1 FROM task WHERE key=?", (sp["key"],)).fetchone():
            return P.EXIT["refused"], f"{sp['key']} is already queued"
        task = dict(nice=nice, recipe=P.WS_RECIPE, params=sp["params"], exp=None, resolved=sp)
        rc, msgs, errors = taskq.add_tasks([task])
        if not rc:
            D.set_meta(db, plan_key(path), plan)
    return rc, "\n".join([*msgs, *errors.values()])


def one_step(a):
    """taskq submit's --cmd and the step flags (a) -> (pipeline file contents, its text): one step; a bad --var -> WsError."""
    import tomllib
    import spec as S
    st = dict(cmd=a.cmd[0] if len(a.cmd) == 1 else a.cmd, device="gpu" if a.gpu else "cpu")
    if a.env:
        st["env"] = a.env[0] if len(a.env) == 1 else a.env
    if a.hours is not None:
        st["hours"] = int(a.hours) if a.hours.is_integer() else a.hours
    if a.place:
        st["place"] = a.place
    for v in a.var or ():
        if not S.VAR_NAME.fullmatch(v.partition("=")[0]) or "=" not in v:
            raise WsError(f"--var {v}: write NAME=value (NAME: letters, digits and _, not starting with a digit)")
        st.setdefault("vars", {})[v.partition("=")[0]] = v.partition("=")[2]

    def val(v):
        if isinstance(v, dict):
            return "{" + ", ".join(f"{k} = {val(x)}" for k, x in v.items()) + "}"
        return "[" + ", ".join(map(val, v)) + "]" if isinstance(v, list) else json.dumps(v, ensure_ascii=False)
    doc, text = dict(step=[st]), "[[step]]\n" + "".join(f"{k} = {val(v)}\n" for k, v in st.items())
    try:
        same = tomllib.loads(text) == doc
    except tomllib.TOMLDecodeError:
        same = False
    if not same:
        raise WsError(f"the flags do not make a {P.WS_FILE} that reads back the same (a control character or a number that is not finite?)")
    return doc, text


def submit(argv):
    """taskq submit <dir> [--nice N] [-n] [--cmd C [--gpu] [--env E] [--hours H] [--place P] [--var N=V]]: queue the first step of a
    workspace whose done marker is missing; with --cmd, in a dir without a pipeline file, write a one-step one (one_step) first."""
    import argparse
    import sys
    import taskq
    ap = argparse.ArgumentParser(prog="taskq submit", description="queue a workspace: its first step without a done marker "
                                 f"({P.WS_DONE}/<step>); each later step is queued once the one before is back",
                                 epilog="Saved experiments: taskq submit [workflow.json] --exp NAME [--only PARAM=VALUE] [--nice N] [-n]")
    ap.add_argument("dir", nargs="?", metavar="DIR|FILE.toml", help=f"workspace dir ({P.WS_FILE} at its top) or a pipeline TOML in that dir")
    ap.add_argument("--nice", type=int, default=0, help="nice of its steps (default 0)")
    ap.add_argument("-n", "--dry-run", action="store_true", help="print what would be added, change nothing")
    ap.add_argument("--cmd", action="append", help=f"without DIR: run one command using --mount, without writing a local "
                    f"pipeline. With DIR: write a {P.WS_FILE} there before queueing (legacy mode)")
    ap.add_argument("--gpu", action="store_true", help="with --cmd: the step needs a GPU (default: CPU only)")
    ap.add_argument("--env", action="append", help="with --cmd: " + schema.WS_STEP_FIELDS["env"][2])
    ap.add_argument("--hours", type=float, help="with --cmd: " + schema.WS_STEP_FIELDS["hours"][2])
    ap.add_argument("--place", action="append", help="with --cmd: an executor it may run on (again for more, in preference order); "
                    "none = any with a worker of its device")
    ap.add_argument("--var", action="append", metavar="NAME=VALUE", help="with --cmd: an env var for its commands (again for more)")
    ap.add_argument("--mount", action="append", help="with directory-free --cmd: SOURCE:TARGET:ro|rw")
    ap.add_argument("--after", action="append", help="pipeline directory or submitted workspace key")
    ap.add_argument("--memory-gb", type=int)
    ap.add_argument("--vram-gb", type=int)
    ap.add_argument("--name")
    a = ap.parse_args(argv)
    if taskq.off_hub("submit"):
        return P.EXIT["no_queue"]
    path = source(os.path.realpath(a.dir)) if a.dir else None

    def refuse(msg, rc):
        print(f"taskq submit: {msg}", file=sys.stderr)
        return rc
    flags = [f"--{k}" for k in ("gpu", "env", "hours", "place", "var") if getattr(a, k) not in (None, False)]
    import pipeline as pipelines
    try:
        if path is None:
            return pipelines.submit(a, None)
        if any(x is not None for x in (a.mount, a.after, a.memory_gb, a.vram_gb, a.name)):
            raise WsError("use --mount/--after/--name/--memory-gb/--vram-gb with --cmd and no directory")
        if not a.cmd and not flags:
            if os.path.isfile(pipeline(path)):
                doc = definition(path)
                if pipelines.modern(doc):
                    return pipelines.submit(a, path, doc)
            elif os.path.isdir(path):
                return pipelines.submit(a, path)
    except (OSError, ValueError) as e:
        return refuse(str(e), P.EXIT["spec_refused"])
    if flags and not a.cmd:
        return refuse(f"{', '.join(flags)} go with --cmd (the step it writes); without it {P.WS_FILE} says how the steps run",
                      P.EXIT["spec_refused"])
    new, warnings = None, []
    try:
        data = store_data()
        if a.cmd and not os.path.isdir(os.path.realpath(a.dir)):
            raise WsError("--cmd needs a workspace directory")
        if a.cmd and os.path.lexists(os.path.join(path, P.WS_FILE)):
            raise WsError(f"{path} has a {P.WS_FILE} already, which --cmd does not overwrite: run taskq submit {path} without --cmd "
                          "to queue it as written, or change or delete that file")
        if a.cmd:
            new = one_step(a)
        w = load(path, data, new and new[0], lock=not a.dry_run)
        plan = freeze(path, w, data, warnings)
        n = len(plan["steps"])
    except WsError as e:
        return refuse(e, P.EXIT["spec_refused"])
    done = set(done_steps(path, n))
    i = next((i for i in range(1, n + 1) if i not in done), None)
    if i is None:
        return refuse(f"every step of {path} is done ({done_rel(step_id(path, 1))} to {n}); delete a done marker to run that step again",
                      P.EXIT["ws_done"])
    sp = with_size(plan["steps"][i - 1], w["bytes"])
    p = sp["params"]
    root = p["ws"]
    mine = {t["key"]: t for t in taskq.local_status(()).get("tasks") or [] if (t.get("params") or {}).get("ws") == root}
    pending = sorted(k for k, t in mine.items() if t.get("state") != P.S_DONE)
    if pending:
        return refuse(f"already in the hub queue and not done: {', '.join(pending)}", P.EXIT["refused"])
    if p["key"] in mine:
        return refuse(f"{p['key']} is in the hub queue as done though {p['done'][0]} is missing: taskq rm {p['key']} first", P.EXIT["refused"])
    if root in staged_dirs(relay_keys()):
        return refuse(f"{root} still has a copy on an executor; wait for its removal", P.EXIT["refused"])
    for ln in warnings:
        print(f"taskq submit: warning: {ln}", file=sys.stderr)
    f = pipeline(path)
    if a.dry_run:
        if new:
            print(f"would write {f}:\n" + "".join(f"  {ln}\n" for ln in new[1].splitlines()), end="")
        print(f"would add {describe(a.nice, p)}")
        for later in plan["steps"][i:]:
            print(f"then {describe(a.nice, with_size(later, w['bytes'])['params'])}")
        return 0
    if new:
        try:
            with open(f, "x") as fh:
                fh.write(new[1])
        except OSError as e:
            return refuse(f"cannot write {f}: {e.strerror}", P.EXIT["spec_refused"])
        print(f"wrote {f}")
    rc, out = queue_first(path, plan, sp, a.nice)
    if not rc:
        put_linked(path, w["linked"])
    print(out, file=sys.stdout if rc == 0 else sys.stderr)
    return rc


def relay_keys():
    import relay_store as ST
    return {key for site in (ST.load_state().get("keys") or {}).values() for key in site}


def staged_dirs(keys):
    return {directory(x[0]): key for key in keys if (x := parse_key(key))}


def freeze_existing(tasks, db, dry=False):
    """One-time migration. Never change queued commands or create environment locks during an audit."""
    import cfg
    import db as D
    M = cfg.mtab()
    import envs
    errors, heads, paths = {}, {}, []
    for t in tasks:
        x = of_task(t)
        if not x:
            continue
        path, i = step_source(x["ws"], t["params"]["step"])
        heads[path] = max((i, x["n"]), heads.get(path, (0, 0)))
    for path, (i, n) in heads.items():
        if i >= n and (not os.path.isfile(pipeline(path)) or os.path.isfile(os.path.join(directory(path), done_rel(step_id(path, i))))):
            continue
        if saved(path, db):
            continue
        paths.append(path)
        try:
            w = load(path, lock=False)
            if len(w["steps"]) != n:
                raise WsError(f"expected {n} steps, found {len(w['steps'])}")
            for e in {env for st in w["steps"] for env in st["env"] if P.is_ws_env(env)}:
                if not os.path.isfile(M.spec_path(e)):
                    raise WsError(f"missing environment spec for {e}")
                for v in envs.ws_variants(e):
                    if envs.load_lock(e, v) is None:
                        raise WsError(f"missing environment lock for {e} ({v})")
            plan = freeze(path, w, store_data(), db=db)
            if not dry:
                D.set_meta(db, plan_key(path), plan)
        except (ValueError, OSError, envs.EnvError) as e:
            errors[path] = str(e)
    return paths, errors


def next_spec(t):
    """Get the successor of a completed workspace task without consulting the submitted files."""
    path, i = parse_key(t["key"])
    root = t["params"]["ws"]
    marker = done_rel(t["params"]["step"])
    if not os.path.isfile(os.path.join(root, marker)):
        raise WsError(f"{marker} is not in the workspace")
    plan = saved(path)
    if not plan or i >= len(plan["steps"]):
        raise WsError(f"missing submitted plan for {path} step {i + 1}: run taskq self migrate --tasks")
    sp = plan["steps"][i]
    version = (t.get("spec") or {}).get("plan_id")
    if sp["key"] != key_of(path, i + 1) or version and version != sp["plan_id"]:
        raise WsError(f"submitted plan changed for {path}, refusing to mix versions")
    return with_size(sp, size_of(root))


def to_patch(path, sent, names=()):
    """The workspace dir's files against what its step's copy was sent with (sent: proto.WS_SENT) -> (send {rel: [size, mtime ns]}: the
    files whose version is not the one sent, only those under names (paths, or relative to the workspace dir) when given; gone: sent
    files no longer here). A name that is no file or dir of the workspace, or a workspace that cannot be sent -> WsError."""
    import ws_merge as W
    try:
        now = W.scan(path)
    except (W.Unsent, OSError) as e:
        raise WsError(str(e)) from None
    have = {f[0]: f[1:] for f in sent.get("files") or []}
    pick = set(now)
    if names:
        pick = set()
        for n in names:
            rels = [os.path.relpath(os.path.realpath(c), path) for c in ([n] if os.path.isabs(n) else [os.path.join(path, n), n])
                    if os.path.exists(c)]
            rel = next((r for r in rels if r != ".." and not r.startswith("../")), None)
            hit = {r for r in now if rel in (".", r) or r.startswith(f"{rel}/")} if rel else set()
            if not hit:
                raise WsError(f"{n} is no file or dir of {path} (taskq's own {P.WS_DIR} is never sent)")
            pick |= hit
    return {r: now[r] for r in sorted(pick) if not W.same(now[r], have.get(r))}, sorted(set(have) - set(now))


def patch(argv):
    """taskq patch <dir> [file...] [-n]: send the files of a workspace changed since its step went out (or the named ones) into that step's
    copy on its executor and record them as sent, so the copy comes back without side files for them."""
    import argparse
    import sys
    import relay_remote as RM
    import relay_store as ST
    import taskq
    import ws_merge as W
    ap = argparse.ArgumentParser(prog="taskq patch", description="send the files of a workspace changed since its current step went "
                                 "to an executor into that step's copy there (the copy then comes back without side files for them)")
    ap.add_argument("dir", metavar="DIR|FILE.toml", help="the workspace directory or its active pipeline TOML")
    ap.add_argument("files", nargs="*", help="only these files or dirs (paths, or relative to the workspace dir); default: every file "
                    "changed since the step went out")
    ap.add_argument("-n", "--dry-run", action="store_true", help="only show what would be sent")
    a = ap.parse_args(argv)
    if taskq.off_hub("patch"):
        return P.EXIT["no_queue"]
    target = os.path.realpath(a.dir)
    path = directory(target)

    def refuse(msg, rc=P.EXIT["refused"]):
        print(f"taskq patch: {msg}", file=sys.stderr)
        return rc
    sent = W.read_sent(path)
    if sent and "writable" in sent:
        return refuse("mounted pipelines cannot be patched during execution")
    if sent is None:
        return refuse(f"no step of {path} is at an executor (no {P.WS_SENT}): nothing to patch")
    try:
        identity, step = step_source(path, sent["step"])
    except (KeyError, ValueError):
        return refuse(f"{path}: invalid step in {P.WS_SENT}")
    if path != target and source(target) != identity:
        return refuse(f"{target} has no copy on an executor; the current step belongs to {pipeline(identity)}")
    key, to = key_of(identity, step), sent["to"]
    rec = ST.keys_of(ST.load_state(), to).get(key)
    if not rec or not rec.get("outs"):
        return refuse(f"{key}: the hub has no record of its copy on {to} (back already, or not staged yet): nothing to patch")
    try:
        send, gone = to_patch(path, sent, a.files)
        L = RM.conf(to)["label"]
    except WsError as e:
        return refuse(e, P.EXIT["spec_refused"])
    except KeyError:
        return refuse(f"{key} was sent to {to}, which is not in the machine table any more")
    if gone and not a.files:
        print(f"deleted here, left in the copy on {L}: {', '.join(gone)}")
    if not send:
        print(f"{key}: nothing to send, " + ("the named files are" if a.files else "every file is") + f" as sent to {L}")
        return 0
    why = RM.unreachable(to)
    if why:
        return refuse(f"{L} cannot be reached now ({why}); nothing sent", 1)
    have = {f[0]: f[1:] for f in sent.get("files") or []}
    out = rec["outs"][0]
    args = dict(key=key, out=out, files=[[r, *e, have.get(r)] for r, e in send.items()])

    def op(extra):
        try:
            return RM.op(to, "ws_patch", dict(args, **extra)), None
        except RuntimeError as e:
            old = isinstance(e, RM.OldBundle) or "usage: site_ops.py" in str(e)
            return None, refuse(f"the code in use on {L} cannot patch a copy yet: try again after {L} switches to the current bundle "
                                "(an executor switches when its workers are idle)" if old else e, 1)
    chk, rc = op({})
    if chk is None:
        return rc
    if chk["state"] is None:
        return refuse(f"{key} is not in the {L} queue (staging it may not have ended): nothing sent")
    if chk["state"] == P.S_DONE:
        return refuse(f"{key} has finished on {L} and its copy comes back with a coming pass: nothing sent")
    if chk.get("added") is None:
        return refuse(f"{key}: cannot identify this step on {L}: try again after {L} switches to the current bundle", 1)
    for r in chk["changed"]:
        print(f"{r}: changed in the copy on {L} since it was sent, not replaced")
    todo = [f for f in args["files"] if f[0] not in chk["changed"] and f[0] not in chk["there"]]
    where = f"{L}:{RM.root(to)}/{P.ROOT['data']}/{out}"
    if a.dry_run:
        print(f"{key}: would replace {len(todo)} files in its copy on {where}" + (" (running there)" if chk["state"] == P.S_CLAIMED else "")
              + "".join(f"\n  {f[0]}" for f in todo) + "".join(f"\n  {r} (already there, only recorded as sent)" for r in chk["there"]))
        return 0
    if not todo and not chk["there"]:
        return refuse(f"{key}: nothing sent")
    res = dict(state=chk["state"], moved=[], changed=[], missing=[])
    if todo:
        try:
            bad = RM.store_op("push", dict(to=to, files=[[f"{out}/{P.WS_IN}/{f[0]}", os.path.join(path, f[0])] for f in todo],
                                           into="data", copy=True), timeout=P.MOVE_TIMEOUT)
        except RuntimeError as e:
            return refuse(f"sending to {L} failed, nothing replaced: {e}", 1)
        if bad:
            return refuse(f"{len(bad)} files did not reach {L} ({', '.join(bad[:3])}), nothing replaced: run taskq patch again", 1)
        res, rc = op(dict(files=todo, apply=True, added=chk["added"]))
        if res is None:
            return rc
        if res.get("refused"):
            return refuse(f"{key}: the step finished, was removed or was replaced on {L} during the upload; nothing patched")
    for r in res["changed"]:
        print(f"{r}: changed in the copy on {L} since it was sent, not replaced")
    for r in res["missing"]:
        print(f"{r}: changed here while it was being sent, not replaced: run taskq patch again")
    done = res["moved"] + chk["there"]
    if done:
        if W.read_sent(path) != sent:
            return refuse(f"{key}: its copy came back or was sent again meanwhile; {P.WS_SENT} left as it is", 1)
        have.update({r: send[r] for r in done})
        try:
            RM.store_op("sent", dict(sent, ws=path, expected=sent, files=[[r, *e] for r, e in sorted(have.items())]))
        except RuntimeError as e:
            return refuse(f"the copy on {L} has the files, but {P.WS_SENT} was not updated ({e}): run taskq patch again", 1)
    if chk["there"]:
        print(f"{key}: already in its copy on {L}, now recorded as sent: {', '.join(chk['there'])}")
    if res["moved"]:
        print(f"{key}: replaced {len(res['moved'])} files in its copy on {where}" + "".join(f"\n  {r}" for r in res["moved"]))
        import events
        events.add("ws", f"taskq patch: replaced {len(res['moved'])} files in the copy on {L}: {', '.join(res['moved'][:10])}", key=key, site=to)
    if res["moved"] and res["state"] == P.S_CLAIMED:
        print(f"warning: {key} is running on {L}: what it has read already stays the old version; to start it again with these files: "
              f"taskq stop {key}, and once it shows stopped, taskq resume {key}", file=sys.stderr)
    elif done and res["state"] == P.S_FAILED:
        print(f"{key} failed on {L}: taskq retry {key} runs it again now with these files")
    return 1 if res["missing"] else P.EXIT["refused"] if res["changed"] or chk["changed"] else 0


def main(argv):
    if argv[:1] == ["submit"]:
        return submit(argv[1:])
    if argv[:1] == ["patch"]:
        return patch(argv[1:])
    print(__doc__.strip())
    return 2

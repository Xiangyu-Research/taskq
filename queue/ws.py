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
    normalized command and resource fields), for a store whose data dir is `data`."""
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
    return len(pipelines.steps(doc))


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
    """Refuse only a dependency cycle through the workspace being submitted."""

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


def mounted_copy(key):
    return f"{P.WS_COPIES}/{hashlib.sha256(key.encode()).hexdigest()}"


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
            p["out"] = mounted_copy(p["key"])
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

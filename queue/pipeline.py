"""Parse files and command-line submissions into the same pipeline on the Hub."""
import graphlib
import hashlib
import json
import os
import sys
import uuid

import mounted as mounts_io
import proto as P
import schema
import spec as S
import ws
import ws_files


def forward(args):
    """Re-encode parsed options for the receiving process, including literal option-like values."""
    argv = []
    for name, value in vars(args).items():
        if name == "dir" or value is None or value is False:
            continue
        flag = "--" + name.replace("_", "-")
        if value is True:
            argv.append(flag)
        else:
            argv.extend(f"{flag}={x}" for x in (value if isinstance(value, list) else [value]))
    if args.dir is not None:
        argv.extend(("--", args.dir))
    return argv


def validate(entry, fields, where):
    import check
    r = check.Report()
    check.fields(r, "ws", where, entry, fields)
    if r.problems:
        raise ws.WsError("; ".join(m for _, m in r.problems))
    if any(isinstance(v, str) and not v.strip() for v in entry.values()):
        raise ws.WsError(f"{where}: empty string")


def steps(doc):
    validate(doc, schema.PIPELINE_FIELDS, P.WS_FILE)
    if not doc["step"]:
        raise ws.WsError("no steps")
    out = []
    for i, s in enumerate(doc["step"], 1):
        validate(s, schema.PIPELINE_STEP_FIELDS, f"step {i}")
        r = s.get("resources", {})
        validate(r, schema.PIPELINE_RESOURCE_FIELDS, f"step {i} resources")
        if why := S.unprovable("gpu" if r.get("gpu") else "cpu", {"gpu_mem": r.get("vram_gb")}):
            raise ws.WsError(f"step {i}: {why}")
        env = s.get("env")
        if env and ("," in env or env != env.strip() or not env.isprintable()):
            raise ws.WsError(f"step {i}: env must name one environment")
        if "\0" in s["command"]:
            raise ws.WsError(f"step {i}: command contains NUL")
        out.append(dict(name=s.get("name"), command=s["command"], env=env, resources=dict(gpu=False) | r))
    return out


def definition(path):
    """Read a source definition only at submission."""
    import tomllib
    f = ws.pipeline(path)
    try:
        with open(f, "rb") as fh:
            return tomllib.load(fh)
    except (OSError, ValueError) as e:
        raise ws.WsError(f"cannot read {f}: {e}") from None


def load(path, data, doc=None, *, virtual=False, locks=None):
    """Validate without writing. Remember validated environment bytes for the commit phase."""
    import envs
    root = ws.directory(path)
    ws.validate_identity(path, data)
    if doc is None:
        doc = definition(path)
    base = os.getcwd() if virtual else root
    st = steps(doc)
    mounts = []
    for m in doc.get("mounts", []):
        validate(m, schema.PIPELINE_MOUNT_FIELDS, "mount")
        src = os.path.realpath(os.path.join(base, os.path.expanduser(m["source"])))
        mounts.append(dict(m, source=src))
    mounted = dict(mounts=mounts, virtual=virtual)
    mounts_io.workspace(root, data, mounted)
    for s in st:
        if envs.ws_file(s["env"]):
            name = s["env"]
            if virtual:
                base_dir, name = os.path.split(os.path.realpath(name))
            else:
                base_dir = base
            try:
                s["env"], contents = envs.workspace_spec(base_dir, name)
                if locks is not None:
                    locks[s["env"]] = (name, contents)
            except envs.EnvError as e:
                raise ws.WsError(str(e)) from None
    after = {}
    for item in schema.strings(doc.get("after")):
        dep, index = ws.parse_key(item) or (ws.source(os.path.realpath(os.path.join(base, item))), 0)
        after[dep] = max(after.get(dep, 0), index)
    return dict(label=doc.get("name"), steps=st, after=after, mounted=mounted)


def command(a):
    import cfg
    if not a.cmd or len(a.cmd) != 1 or len(a.env or []) > 1:
        raise ws.WsError("directory-free submit requires one --cmd and at most one --env")
    res = dict(gpu=a.gpu)
    for k in ("memory_gb", "vram_gb"):
        if getattr(a, k) is not None:
            res[k] = getattr(a, k)
    step = dict(command=a.cmd[0], resources=res)
    if a.env:
        step["env"] = a.env[0]
    doc = dict(step=[step], mounts=[], after=a.after or [])
    if a.name is not None:
        doc["name"] = a.name
    for value in a.mount or []:
        doc["mounts"].append(dict(zip(("source", "target", "mode"), value.rsplit(":", 2))))
    path = os.path.realpath(cfg.state(P.WS_COMMANDS, uuid.uuid4().hex))
    return path, doc


def discover(path):
    """Stop at a pipeline boundary, never descend into its data or directory links."""
    def fail(e):
        raise e
    for root, dirs, files in os.walk(path, onerror=fail):
        if P.WS_FILE in files:
            dirs.clear()
            yield root
        else:
            dirs[:] = sorted(d for d in dirs if not d.startswith(".") and not os.path.islink(os.path.join(root, d)))


def execution_spec(path, plan, index):
    """Project one step onto the worker protocol. params holds workspace metadata only."""
    step = plan["steps"][index - 1]
    key, token, root = ws.key_of(path, index), ws.step_id(path, index), ws.directory(path)
    params = dict(ws=root, step=token, n=len(plan["steps"]), mounted=plan["mounted"])
    if plan.get("label"):
        params["label"] = plan["label"]
    if step["name"]:
        params["name"] = step["name"]
    resources = step["resources"]
    res = {}
    if "memory_gb" in resources:
        res["mem"] = f"{resources['memory_gb']}G"
    if "vram_gb" in resources:
        res["gpu_mem"] = resources["vram_gb"]
    # inputs and vars are mandatory on the worker wire, including when empty.
    return dict(key=key, ws=root, recipe=P.WS_RECIPE, exp=None, params=params,
                cmd=step["command"], env=step["env"],
                device="gpu" if resources["gpu"] else "cpu", res=res,
                out=ws.mounted_copy(key), done=[ws.done_rel(token)], inputs=[], vars={}, out_gb=P.OUT_GB)


def freeze(path, w, needs):
    """Resolve once, binding each prerequisite to its submitted plan version."""
    steps = []
    for i in range(1, len(w["steps"]) + 1):
        try:
            steps.append(S.from_sent(execution_spec(path, w, i)))
        except S.SpecError as e:
            raise ws.WsError(f"step {i}: {e}") from None
    plan = dict(steps=steps, needs=needs)
    version = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()[:24]
    for sp in steps:
        sp["plan_id"] = version
    return plan


def freeze_batch(batch, read):
    """Use the entire pending batch ahead of stored definitions, including in nested dependencies."""
    graph, todo = {}, list(batch)
    while todo:
        path = todo.pop()
        if path in graph:
            continue
        if path in batch:
            graph[path] = batch[path]["after"]
        else:
            prior = read(path)
            if not prior:
                raise ws.WsError(f"after: no submitted pipeline at {path}; submit it first or in this batch")
            graph[path] = prior["needs"]
        todo.extend(graph[path])
    plans = {}
    try:
        for path in graphlib.TopologicalSorter(graph).static_order():
            needs = {}
            for dep, required in sorted(graph[path].items()):
                upstream = plans[dep]
                needs[dep] = ws.version(upstream)
                if path in batch:
                    if required > len(upstream["steps"]):
                        raise ws.WsError(f"after: unknown workspace task key {ws.step_key(dep, required)}")
                elif required != needs[dep]:
                    raise ws.WsError(f"changed prerequisite {dep} for {path}")
            plans[path] = freeze(path, batch[path], needs) if path in batch else read(path)
    except graphlib.CycleError as e:
        raise ws.WsError("after dependencies make a cycle: " + " -> ".join(e.args[1])) from None
    check_sources({p: plans[p] for p in batch}, {}, plans.get)
    return {p: plans[p] for p in batch}


def check_sources(new, existing, read):
    """Require an explicit dependency in either direction, including through intermediate plans."""
    from functools import cache
    @cache
    def ancestors(path):
        seen, todo = set(), [path]
        while todo:
            p = todo.pop()
            for dep in (new.get(p) or read(p) or {}).get("needs", {}):
                if dep not in seen:
                    seen.add(dep)
                    todo.append(dep)
        return seen

    index = ws.MountIndex()
    for path, sp in existing.items():
        index.add(path, sp)
    for path, plan in new.items():
        sp = plan["steps"][0]
        for other, source in index.conflicts(path, sp):
            if other not in ancestors(path) and path not in ancestors(other):
                raise ws.WsError(f"overlapping writable source {source} in {path} and {other}; declare an after dependency")
        index.add(path, sp)


def check_pending(new, db=None):
    import taskq
    from functools import cache
    @cache
    def read(path):
        return ws.saved(path, db)
    active = {x[0] for k in ws.relay_keys() if (x := ws.parse_key(k))}
    existing = {}
    for t in taskq.read_tasks() if taskq.have_queue() else ():
        sp = t.get("spec") or {}
        if not sp.get("plan_id") or not (x := ws.parse_key(t["key"])):
            continue
        path = x[0]
        if path not in new and path not in existing and (path in active or not ws_files.complete(
                sp["ws"], ws.done_rel(ws.step_id(path, sp["params"]["n"])))):
            existing[path] = sp
    for path in active - existing.keys() - new.keys():
        if plan := read(path):
            existing[path] = plan["steps"][0]
    check_sources(new, existing, read)


def submit(a, path):
    import db as D
    import taskq
    data = ws.store_data()
    import envs
    batch, resume, locks, observed = {}, {}, {}, {}

    def read(p):
        if p not in observed:
            observed[p] = ws.saved(p)
        return observed[p]

    doc, virtual = None, path is None
    if virtual:
        path, doc = command(a)
    single = virtual or os.path.isfile(ws.pipeline(path)) or read(path)
    paths = [path] if single else list(discover(path))
    if not paths:
        raise ws.WsError(f"no {P.WS_FILE} in {path}")
    staged = ws.staged_dirs(ws.relay_keys())
    for p in paths:
        root = ws.directory(p)
        if root in staged:
            raise ws.WsError(f"{root} still has a copy on an executor")
        prior = read(p)
        if prior and ws.done_steps(p, len(prior["steps"])):
            resume[p] = prior
        else:
            batch[p] = load(p, data, doc, virtual=virtual, locks=locks)
    plans = freeze_batch(batch, read)
    tasks, preview = [], []
    submitted = {}
    for p in paths:
        plan = resume.get(p) or plans[p]
        n = len(plan["steps"])
        done = ws.done_steps(p, n)
        if len(done) == n:
            continue
        if done != list(range(1, len(done) + 1)):
            raise ws.WsError(f"{p}: nonconsecutive completion markers")
        step = plan["steps"][len(done)]
        if p in resume:
            list(ws.waits_of(p, lambda dep: plans.get(dep) or read(dep)))
            mounts_io.workspace(ws.directory(p), data, step["params"]["mounted"])
        submitted[p] = plan
        tasks.append(dict(nice=a.nice, spec=step))
        preview.extend(plan["steps"][len(done):])
    if not tasks:
        print("every pipeline is already done", file=sys.stderr)
        return P.EXIT["ws_done"]
    check_pending(submitted)
    rc, _, errors = taskq.add_tasks(tasks, dry_run=True)
    if rc:
        print("\n".join(errors.values()), file=sys.stderr)
        return rc
    if a.dry_run:
        for step in preview:
            print("would add " + ws.describe(a.nice, step))
        return 0
    for env, (rel, contents) in locks.items():
        try:
            envs.pin_workspace(env, rel, contents)
        except envs.EnvError as e:
            raise ws.WsError(str(e)) from None
    store = taskq.ST()
    with D.tx(store.conn() if store.db else D.connect(create=True)) as db:
        for p, previous in observed.items():
            if ws.saved(p, db) != previous:
                raise ws.WsError(f"submitted plan changed during validation: {p}")
        check_pending(submitted, db)
        rc, msgs, errors = taskq.add_tasks(tasks)
        if not rc:
            for p, plan in plans.items():
                D.set_meta(db, ws.plan_key(p), plan)
    print("\n".join([*msgs, *errors.values()]), file=sys.stderr if rc else sys.stdout)
    return rc


def parse(argv, pin=os.path.realpath):
    """Only path fields are resolved at the caller. Named environments, task keys and commands are literal."""
    import argparse

    def source(value):
        if not value.strip():
            raise argparse.ArgumentTypeError("empty path")
        return pin(os.path.expanduser(value))

    def mount(value):
        src, sep, suffix = value.partition(":")
        if not sep or suffix.count(":") != 1:
            raise argparse.ArgumentTypeError("expected SOURCE:TARGET:ro or SOURCE:TARGET:rw")
        return source(src) + ":" + suffix

    ap = argparse.ArgumentParser(prog="taskq submit", allow_abbrev=False, description="queue a workspace: its first step without a done marker "
                                 f"({P.WS_DONE}/<step>); each later step is queued once the one before is back",
                                 epilog="Use --cmd to submit a command without a pipeline file.")
    ap.add_argument("dir", type=source, nargs="?", metavar="DIR|FILE.toml", help=f"workspace dir ({P.WS_FILE} at its top) or a pipeline TOML in that dir")
    ap.add_argument("--nice", type=int, default=0, help="nice of its steps (default 0)")
    ap.add_argument("-n", "--dry-run", action="store_true", help="print what would be added, change nothing")
    ap.add_argument("--cmd", action="append", help="one shell command, without DIR")
    ap.add_argument("--gpu", action="store_true", help="with --cmd: require one GPU")
    ap.add_argument("--env", type=lambda x: source(x) if x.endswith(P.WS_ENV_SUFFIXES) else x, action="append", help="with --cmd: one environment")
    ap.add_argument("--mount", type=mount, action="append", help="with directory-free --cmd: SOURCE:TARGET:ro|rw")
    ap.add_argument("--after", type=lambda x: x if ws.parse_key(x) else source(x), action="append", help="pipeline directory or submitted workspace key")
    ap.add_argument("--memory-gb", type=int)
    ap.add_argument("--vram-gb", type=int)
    ap.add_argument("--name")
    return ap.parse_args(argv)


def execute(a):
    import taskq
    if taskq.off_hub("submit"):
        return P.EXIT["no_queue"]
    path = ws.source(a.dir) if a.dir else None

    try:
        if path and (a.gpu or any(x is not None for x in (a.cmd, a.env, a.mount, a.after, a.memory_gb, a.vram_gb, a.name))):
            raise ws.WsError("use command flags with --cmd and no directory, or put the settings in the pipeline")
        return submit(a, path)
    except (OSError, ValueError) as e:
        print(f"taskq submit: {e}", file=sys.stderr)
        return P.EXIT["spec_refused"]

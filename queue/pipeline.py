"""Compile mounted pipelines to the existing frozen workspace plan on the Hub."""
import os
import sys
import uuid

import common as C
import proto as P
import schema
import ws


def pin_options(argv, takes):
    """Resolve relative command-line sources before the CLI forwards to the Hub."""
    def pin(flag, x):
        if flag == "--mount" and x.count(":") >= 2:
            src, suffix = x.split(":", 1)
            if src:
                return os.path.abspath(os.path.expanduser(src)) + ":" + suffix
        if flag == "--after" and not ws.parse_key(x):
            return os.path.abspath(x)
        return x

    result, value = [], None
    for i, x in enumerate(argv):
        if value:
            x, value = pin(value, x), None
        elif x == "--":
            return result + argv[i:]
        elif x in takes:
            value = x
        elif x.startswith(("--mount=", "--after=")):
            flag, arg = x.split("=", 1)
            x = flag + "=" + pin(flag, arg)
        result.append(x)
    return result


def modern(doc):
    return "mounts" in doc or any(isinstance(s, dict) and "command" in s for s in
                                  (doc.get("step") if isinstance(doc.get("step"), list) else []))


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
        gpu = r.get("gpu", False)
        res = {}
        if "memory_gb" in r:
            res["mem"] = f"{r['memory_gb']}G"
        if "vram_gb" in r:
            if not gpu:
                raise ws.WsError("vram_gb requires gpu = true")
            res["gpu_mem"] = r["vram_gb"]
        out.append(dict(name=s.get("name"), cmd=[s["command"]], env=[s["env"]] if s.get("env") else [],
                        device="gpu" if gpu else "cpu", res=res, out_gb=P.OUT_GB))
    return out


def dependency(base, item):
    parsed = ws.parse_key(item)
    if parsed:
        path, number = parsed
        plan = ws.saved(path)
        if not plan or number > len(plan["steps"]):
            raise ws.WsError(f"after: unknown workspace task key {item}")
        return path
    path = ws.source(os.path.realpath(os.path.join(base, item)))
    if not os.path.isfile(ws.pipeline(path)) and not ws.saved(path):
        raise ws.WsError(f"after: no pipeline at {path}")
    return path


def load(path, data, doc, lock=True, virtual=False):
    import mounted
    root = ws.directory(path)
    base = os.getcwd() if virtual else root
    st = steps(doc)
    mounts = []
    for m in doc.get("mounts", []):
        validate(m, schema.PIPELINE_MOUNT_FIELDS, "mount")
        src = os.path.realpath(os.path.join(base, os.path.expanduser(m["source"])))
        mounts.append(dict(m, source=src))
    try:
        mounted.validate(mounts, root, data)
    except ValueError as e:
        raise ws.WsError(str(e)) from None
    for s in st:
        s["env"] = ws.env_files(base, s["env"], lock)
    after = [dependency(base, a) for a in schema.strings(doc.get("after"))]
    return dict(label=doc.get("name"), steps=st, bytes=0 if virtual else ws.size_of(root),
                after=after, linked=[], mounted=dict(mounts=mounts, virtual=virtual))


def command(a):
    import cfg
    if not a.cmd or len(a.cmd) != 1 or len(a.env or []) > 1 or a.hours is not None or a.place or a.var:
        raise ws.WsError("directory-free submit requires one --cmd, at most one --env and no --hours/--place/--var")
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
        parts = value.split(":")
        if len(parts) != 3:
            raise ws.WsError("--mount expects SOURCE:TARGET:ro or SOURCE:TARGET:rw")
        doc["mounts"].append(dict(zip(("source", "target", "mode"), parts)))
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


def submit(a, path, doc=None):
    import db as D
    import taskq
    data, plans, tasks = ws.store_data(), {}, []
    virtual = path is None
    if virtual:
        path, doc = command(a)
    paths = [path] if doc is not None else list(discover(path))
    if not paths:
        raise ws.WsError(f"no {P.WS_FILE} in {path}")
    staged = ws.staged_dirs(ws.relay_keys())
    for p in paths:
        ws.validate_identity(p, data)
        source = doc if doc is not None else ws.definition(p)
        if not modern(source):
            raise ws.WsError(f"{p}: submit legacy cmd pipelines individually")
        w = load(p, data, source, lock=not a.dry_run, virtual=virtual)
        root = ws.directory(p)
        if root in staged:
            raise ws.WsError(f"{root} still has a copy on an executor")
        n = len(w["steps"])
        done = ws.done_steps(p, n)
        if len(done) == n:
            if len(paths) == 1:
                raise ws.WsError(f"{p}: every step is already done")
            continue
        if done != list(range(1, len(done) + 1)):
            raise ws.WsError(f"{p}: nonconsecutive completion markers")
        plan = ws.freeze(p, w, data)
        sp = ws.with_size(plan["steps"][len(done)], w["bytes"])
        plans[p] = plan
        tasks.append(dict(nice=a.nice, recipe=P.WS_RECIPE, params=sp["params"], exp=None, resolved=sp))
    if a.dry_run:
        for plan in plans.values():
            for step in plan["steps"]:
                print("would add " + ws.describe(a.nice, step["params"]))
        return 0
    if not tasks:
        raise ws.WsError("every pipeline is already done")
    store = taskq.ST()
    with D.tx(store.conn() if store.db else D.connect(create=True)) as db:
        for task in tasks:
            key = task["params"]["key"]
            if db.execute("SELECT 1 FROM task WHERE key=?", (key,)).fetchone():
                raise ws.WsError(f"{key} already queued")
        rc, msgs, errors = taskq.add_tasks(tasks)
        if not rc:
            for p, plan in plans.items():
                D.set_meta(db, ws.plan_key(p), plan)
    print("\n".join([*msgs, *errors.values()]), file=sys.stderr if rc else sys.stdout)
    return rc

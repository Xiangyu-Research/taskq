"""Read every experiment table (the experiments setting in .taskq.toml, a wildcard path) and expand
it into tasks. taskq.py (add --exp, resolving queued tasks), flow/compile.py (step instances and order) and the ledger all read
from here; analysis scripts look up the owning experiment's declarations by model dir (name-of, names_of).

Fields are in queue/schema.py: EXP_FIELDS for experiments and STEP_FIELDS for steps (in after, group_after, FINAL); checked on
load, unknown fields and missing required ones are errors. Each table loads on its own: an entry with an error is left out and
listed in errors(), the rest load (flow/compile.py, advance and check report them). On load an entry's meta entries become
top-level keys, and its params split into recipe params (queued with each task) and fields: params named after a recipe field
(other than key), resolved at submission. Names usable in a step template: a per-task step gets the
task's params + exp, id (task_names); an experiment-wide step gets the params all tasks share + exp, id + each param <param>_list
(values space-separated) + the experiment's names (group_names); FINAL gets data only. {data} is left for the executor to expand
to its data dir. A table module may also hold FINAL (steps belonging to no experiment)."""
import glob
import importlib.util
import itertools
import json
import os
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # the scheduler code root
sys.path.insert(0, HERE)
import cfg  # noqa: E402
REPO = cfg.REPO  # the user's repo root
import spec  # noqa: E402
import schema  # noqa: E402
from frozen import PLAN  # noqa: E402
import recipes as R  # noqa: E402  the core recipes table; load it before an experiment table adds plugin dirs to sys.path, so a same-named plugin cannot replace it

_cache = {}


def _check_fields(where, d, table):
    if not isinstance(d, dict):
        raise spec.SpecError(f"{where}: must be a dict")
    bad = sorted(set(d) - set(table))
    if bad:
        raise spec.SpecError(f"{where}: unknown fields {', '.join(bad)} (allowed: {', '.join(table)}; see taskq machines fields)")
    miss = [k for k, v in table.items() if v[1] is schema.REQUIRED and k not in d]
    if miss:
        raise spec.SpecError(f"{where}: missing required fields {', '.join(miss)}")


def field_errors(d, table):
    """Value checks shared by table loading and taskq check, before defaults are filled."""
    errors = [f"{k} must be {how}, got {d[k]!r}" for k, how in schema.wrong_types(d, table).items()]
    if table is schema.STEP_FIELDS:
        for k in ("name", "cmd", "env", "out", "done"):
            v = d.get(k)
            if isinstance(v, (str, tuple, list)) and (not v or any(not str(x).strip() for x in schema.strings(v))):
                errors.append("out and done each need at least one entry" if k in ("out", "done") else f"{k} needs non-empty values")
    elif isinstance(d.get("each"), dict):
        for k, v in d["each"].items():
            if not isinstance(v, (list, tuple)) or not v:
                errors.append(f"each[{k!r}] must be a non-empty list")
    return errors


def check_experiment(path, e):
    """One experiment of an experiment table module: every experiment and step field is known and required ones are present;
    otherwise SpecError naming the file, the experiment and the field."""
    where = f"experiment {e.get('id') if isinstance(e, dict) else repr(e)[:40]} in {path}"
    _check_fields(where, e, schema.EXP_FIELDS)
    errors = field_errors(e, schema.EXP_FIELDS)
    if isinstance(e.get("id"), str) and not e["id"].strip():
        errors.append("id must not be empty")
    if errors:
        raise spec.SpecError(f"{where}: {'; '.join(errors)}")
    each = e.get("each") or {}
    for name in e.get("names") or {}:
        if not isinstance(name, str):
            raise spec.SpecError(f"{where}: names keys must be strings")
        if name in (*spec.BUILTIN, "id", "exp") or (e.get("group_after") and name.endswith("_list") and name[:-5] in each):
            raise spec.SpecError(f"{where}: names.{name} would replace a reserved template name")
    for st in e.get("after") or []:
        only = st.get("only") if isinstance(st, dict) else None
        if only is None:
            continue
        bad = [k for k in (only if isinstance(only, dict) else ["?"]) if k not in each]
        if bad or not all(isinstance(v, (list, tuple)) for v in only.values()):
            raise spec.SpecError(f"step {st.get('name')} in {where}: only must be {{each param: [values...]}} (each has: {', '.join(each) or 'none'})")
    for st in e.get("group_after") or []:
        if not isinstance(st, dict):
            raise spec.SpecError(f"group_after in {where}: each entry is a step (dict); order follows inputs, no separate lists")
        if "only" in st:
            raise spec.SpecError(f"step {st.get('name')} in {where}: only applies to per-task steps (after)")
    for st in list(e.get("after") or []) + list(e.get("group_after") or []):
        check_step(f"step {st.get('name') if isinstance(st, dict) else repr(st)[:40]} in {where}", st)


def check_step(where, st):
    _check_fields(where, st, schema.STEP_FIELDS)
    errors = field_errors(st, schema.STEP_FIELDS)
    if errors:
        raise spec.SpecError(f"{where}: {'; '.join(errors)}")
    if st.get("verify") and st["verify"] not in R.VERIFY:
        raise spec.SpecError(f"{where}: verify {st['verify']} is not in recipes.py VERIFY (have: {', '.join(R.VERIFY) or 'none'})")


LOADED = ("fields", "rq")  # keys load adds to an entry
FIXED = ("key",)  # recipe fields an entry's params set that stay in each task's queued params (the queued key must not change)


def entry(rq, e):
    """A checked experiment -> the loaded entry: defaults filled, meta entries as top-level keys, params split into recipe params
    and fields (the recipe fields they set, except FIXED), steps filled, rq added."""
    e = schema.defaults(schema.EXP_FIELDS, e)
    meta = e.pop("meta")
    clash = sorted(set(meta) & (set(schema.EXP_FIELDS) | set(LOADED)))
    if clash:
        raise spec.SpecError(f"experiment {e['id']}: meta {', '.join(clash)} would replace a field of the entry")
    own = (R.RECIPES.get(e["recipe"]) or {}).get("params") or {}
    fields = {k: v for k, v in e["params"].items() if k in schema.RECIPE_FIELDS and k not in own and k not in FIXED}
    return dict(e, **meta, params={k: v for k, v in e["params"].items() if k not in fields}, fields=fields, rq=rq,
                after=[schema.defaults(schema.STEP_FIELDS, dict(x, nice=e["nice"])) for x in e["after"]],
                group_after=[schema.defaults(schema.STEP_FIELDS, dict(x, nice=e["nice"])) for x in e["group_after"]])


BAD_ENTRY = (spec.SpecError, KeyError, TypeError, ValueError, AttributeError)  # a malformed entry: left out and reported, the rest load


def tables(errs):
    """Yield raw tables so export and queue resolution share exactly one reader."""
    path = cfg.workflow_file()
    if path:
        for i, table in enumerate(cfg.workflow()["tables"]):
            rel = f"{path} table {i + 1}"
            if (not isinstance(table, dict) or not isinstance(table.get("rq"), str)
                    or not isinstance(table.get("experiments"), list) or not isinstance(table.get("final", []), list)):
                errs.append(f"{rel}: expected rq, experiments and optional final")
                continue
            yield rel, dict(table, final=table.get("final", []))
        return
    pat = cfg.setting("experiments")
    for path in sorted(glob.glob(os.path.join(REPO, pat))) if pat else []:
        rq, rel = os.path.basename(os.path.dirname(path)), os.path.relpath(path, REPO)
        try:
            sp = importlib.util.spec_from_file_location(f"experiments_{rq}", path)
            mod = importlib.util.module_from_spec(sp)
            sp.loader.exec_module(mod)
            got, fin = list(mod.EXPERIMENTS), list(getattr(mod, "FINAL", []))
        except Exception as err:  # noqa: BLE001  any error in the table's own code leaves out this table only
            errs.append(f"{rel} cannot be loaded, its experiments and FINAL steps are left out: {type(err).__name__}: {err}")
            continue
        yield rel, dict(rq=rq, experiments=got, final=fin)


def load():
    """-> (experiment list, FINAL step list), with defaults filled; each experiment gains rq (the dir name of its table). Each table
    loads on its own: a table that cannot be imported, an experiment or FINAL step with bad fields, an experiment whose tasks do not
    resolve, a duplicate experiment id or a task name two experiments share leaves out just the entries involved (every experiment
    with that id or task name), listed in errors(); the rest load as usual."""
    if "exps" in _cache:
        return _cache["exps"], _cache["final"]
    exps, final, errs = [], [], []
    rejected = {}

    def reject(st, reason):
        # Keep known output patterns so their readers cannot mistake them for raw data.
        out = st.get("out") if isinstance(st, dict) else None
        if isinstance(out, (str, list, tuple)):
            rejected.update({o: reason for o in schema.strings(out) if isinstance(o, str) and o})

    for rel, table in tables(errs):
        rq, got, fin = table["rq"], table["experiments"], table["final"]
        for e in got:
            try:
                check_experiment(rel, e)
                exps.append(entry(rq, e))
            except BAD_ENTRY as err:
                errs.append(f"{_msg(err)} (experiment left out)")
                if isinstance(e, dict):
                    for key in ("after", "group_after"):
                        if isinstance(e.get(key), (tuple, list)):
                            for st in e[key]:
                                reject(st, errs[-1])
        for st in fin:
            try:
                check_step(f"step {st.get('name')} in {rel} FINAL", st)
                final.append(schema.defaults(schema.STEP_FIELDS, st))
            except BAD_ENTRY as err:
                errs.append(f"{_msg(err)} (step left out)")
                reject(st, errs[-1])
    ids = [e["id"] for e in exps]
    dup = sorted(i for i, count in Counter(ids).items() if count > 1)
    if dup:
        errs.append(f"duplicate experiment ids in the tables: {', '.join(dup)} (every experiment with one of these ids is left out)")
    by_exp, owner = {}, {}
    _cache["pending"] = {e["id"]: e for e in exps if e["id"] not in dup}
    try:
        for e in exps:
            if e["id"] in dup:
                continue
            try:
                by_exp[e["id"]] = expand(e)
            except BAD_ENTRY as err:
                errs.append(f"experiment {e['id']} in {e['rq']}: its tasks do not resolve, left out: {_msg(err)}")
                continue
            for t in by_exp[e["id"]]:
                owner.setdefault(t["key"], []).append(e["id"])
    finally:
        del _cache["pending"]
    clash = {k: v for k, v in owner.items() if len(v) > 1}
    errs += [f"duplicate task name in the experiment tables: {k} ({' and '.join(v)}; these experiments are left out)" for k, v in clash.items()]
    gone = {i for v in clash.values() for i in v}
    exps = [e for e in exps if e["id"] in by_exp and e["id"] not in gone]
    _cache["by_exp"] = by_exp
    _cache["tasks"] = {t["key"]: t for e in exps for t in by_exp[e["id"]]}
    _cache["errors"] = errs
    _cache["rejected"] = rejected
    _cache["by_id"] = {e["id"]: e for e in exps}
    _cache["exps"], _cache["final"] = exps, final
    return exps, final


def named_steps():
    """Every step in the tables by name (the first of each name; check reports same-named steps that differ in place, label or
    quiet) -> {name: step}."""
    if "named" not in _cache:
        exps, final = load()
        named = {}
        for st in [x for e in exps for x in e["after"] + e["group_after"]] + final:
            named.setdefault(st["name"], st)
        _cache["named"] = named
    return _cache["named"]


def place_of(name):
    """The place of the step called name (None = any executor). Not in the tables while they have errors -> SpecError (it may be
    in an entry left out); not in them at all -> None."""
    st = named_steps().get(name)
    if st is None and errors():
        raise _missing(f"step {name} is not in the experiment tables, so its place is unknown")
    return st.get("place") if st else None


def _msg(err):
    return str(err) if isinstance(err, spec.SpecError) else f"{type(err).__name__}: {err}"


def errors():
    """Problems that left entries out of the experiment tables (see load) -> [str]; [] when every table loaded whole."""
    load()
    return list(_cache["errors"])


def rejected_outputs():
    load()
    return _cache["rejected"]


def _missing(what):
    """Not found: NotFound when the tables loaded whole; while they have errors it may be an entry left out, so a plain SpecError."""
    errs = errors()
    if not errs:
        return NotFound(what)
    return spec.SpecError(f"{what}; the experiment tables have errors and it may be in an entry left out: {errs[0]}"
                          + (f" (and {len(errs) - 1} more)" if len(errs) > 1 else ""))


def experiment(eid):
    pending = _cache.get("pending")
    if pending is not None:  # load is expanding the experiments: those read so far
        return pending.get(eid)
    load()
    return _cache["by_id"].get(eid)


def resolve_task(recipe, params, exp=None):
    """Resolve a recipe and its owning experiment. Legacy rows omit experiment fields such as inputs and metrics.
    Even an error-free table can predate the submission, so a named experiment must always be present."""
    e = experiment(exp) if exp else None
    if exp and e is None:
        raise _missing(f"experiment {exp} of this task is not in the experiment tables; restore its definition before retrying")
    s = spec.resolve(recipe, {**((e or {}).get("fields") or {}), **params}, exp=exp)
    if s.get("step") and not s.get("ws") and "pending" not in _cache:
        s["step_place"] = place_of(s["step"])
    return s


def queue_params(i):
    """Step instance -> parameters for the queue (recipe command). cmd and inputs_cmd were filled by flow/compile.py; {data} is
    left for the executor to expand."""
    st = i.step
    p = dict(key=i.id, step=st["name"], cmd=st["cmd"], env=st["env"] if len(st["env"]) > 1 else st["env"][0],
             out=i.outputs[0], done=list(st["done"]), inputs=list(i.inputs), device=st["device"],
             fetch=dict(exclude=[], extra=[], also=i.outputs[1:]))
    if st.get("res"):
        p["res"] = dict(st["res"])
    if st.get("out_gb") is not None:
        p["out_gb"] = st["out_gb"]
    if st.get("inputs_cmd"):
        p["inputs_cmd"] = st["inputs_cmd"]
    if st.get("verify"):
        p["verify"] = st["verify"]
    p.update(schema.time_params(st))
    return p


def compile_plan(selected=None, queue_tasks=()):
    """Resolve only selected work and its consumers. Other inputs are observations, never implicit submissions.
    With selected=None import all previously scheduled table steps, including cross-experiment summaries.
    """
    from flow import compile as FC
    from flow.graph import Graph
    flow = FC.build(queue_tasks=queue_tasks)
    if selected is None:
        active = needed = set(flow.instances)
    else:
        active, needed = Graph(flow).selection(selected)
    if flow.partial or (selected is None and flow.errors) or needed.intersection(flow.blocked):
        raise spec.SpecError("cannot freeze invalid dependencies: " + next(
            (v for k, v in flow.blocked.items() if k in needed), next(iter(flow.errors), "incomplete table")))
    nodes = {}
    for k, i in flow.instances.items():
        if k not in needed:
            continue
        if i.step:
            i.spec = resolve_task("command", queue_params(i))
            i.step = {name: i.step.get(name) for name in ("nice", "rerun", "temp")}
        nodes[k] = {name: getattr(i, name) for name in
                    ("id", "rule", "scope", "exp", "task", "deps", "inputs", "outputs", "spec", "step")}
    return dict(nodes=jsonable(nodes), external=sorted(needed - active))


def _same_work(a, b):
    from flow.model import GLOBAL

    def work(node):
        node = node.copy()
        if isinstance(node.get("step"), dict):
            node["step"] = node["step"].copy()
            node["step"].pop("nice", None)
        if node.get("scope") == GLOBAL:
            # queue_params and resolve_task mirror the aggregate's inputs. Keep
            # the command, inputs_cmd and all other execution fields frozen.
            node.pop("deps", None)
            node.pop("inputs", None)
            if isinstance(node.get("spec"), dict):
                s = node["spec"] = node["spec"].copy()
                s.pop("inputs", None)
                if isinstance(s.get("params"), dict):
                    s["params"] = s["params"].copy()
                    s["params"].pop("inputs", None)
        return node

    return work(a) == work(b)


def register_plan(db, plan, dry=False, *, legacy_sources=()):
    """Merge under the queue transaction. A repeated submission cannot change what an existing step does; its priority
    (the table's nice) and the inputs and dependencies of cross-experiment summaries can change.
    Only conflicts involving a step this submission adds or changes are refused."""
    import db as D
    old = D.get_meta(db, PLAN)
    touched = set(plan["nodes"])
    if old is not None:
        # Recheck input ownership against the stored graph before publishing new consumers. A previously
        # submitted producer might no longer appear in the experiment table we just compiled.
        from flow.compile import Outs, norm
        prior_outputs = Outs()
        for producer, node in old["nodes"].items():
            for output in node.get("outputs", ()):
                prior_outputs.add(norm(output), producer)
        newly_active = set(old["external"]) - set(plan["external"])
        for consumer, node in plan["nodes"].items():
            prior = old["nodes"].get(consumer)
            if (prior is not None and consumer not in newly_active and prior.get("inputs") == node.get("inputs")
                    and prior.get("deps") == node.get("deps")):
                continue
            deps = set(node.get("deps", ())) | {consumer}
            for path in node.get("inputs", ()):
                missing = prior_outputs.match(norm(path)) - deps
                if missing:
                    raise spec.SpecError(f"{consumer}: input {path!r} belongs to already registered {min(missing)}, "
                                         "but this submission lacks its dependency; restore the producer definition before retrying")
        active = (old["nodes"].keys() - set(old["external"])) | (plan["nodes"].keys() - set(plan["external"]))
        touched = set()
        for k, node in plan["nodes"].items():
            was = old["nodes"].get(k)
            # Old plans carry this retired field even for tasks that used the default.
            # Ignore it before deciding which outputs need a fresh conflict check.
            if was and isinstance(was.get("spec"), dict):
                was["spec"].pop("archive", None)
            if was == node:
                continue
            if was is not None and not _same_work(was, node):
                raise spec.SpecError(f"{k}: already registered with another definition, use a new task name")
            old["nodes"][k] = node
            touched.add(k)
        external = sorted(old["nodes"].keys() - active)
        if not touched and old["external"] == external:
            return
        old["external"] = external
        plan = old
    # The compiled table may not contain previously frozen steps. Check the merged
    # ownership map inside the same transaction that publishes the plan and queue.
    from flow.compile import overlaps
    from flow.model import Instance
    # On first import retain the compiler's exception for two existing, independent queue entries.
    # A new submission or an existing plan always gets the full ownership check.
    instances = {k: Instance(**node) for k, node in plan["nodes"].items()}
    conflicts = [c for c in overlaps(instances, legacy_sources if old is None else ()) if touched & set(c[1])]
    if conflicts:
        raise spec.SpecError(conflicts[0][0])
    if not dry:
        D.set_meta(db, PLAN, plan)


def deactivate(db, keys):
    """Keep frozen definitions and their evidence, but do not auto-queue removed steps.
    Only explicit resubmission may promote these observer nodes back to active ones."""
    import db as D
    plan = D.get_meta(db, PLAN)
    if plan:
        inactive = plan["nodes"].keys() & set(keys) - set(plan["external"])
        if inactive:
            plan["external"] = sorted(inactive | set(plan["external"]))
            D.set_meta(db, PLAN, plan)


def saved_plan():
    import db as D
    import taskq
    store = taskq.ST()
    return D.get_meta(store.conn(), PLAN, readonly=True) if store.db and store.exists() else None


def registered_flow(queue_tasks):
    """Read submitted definitions without importing or re-expanding a table."""
    import taskq
    from flow import compile as FC
    from flow.model import Flow, Instance
    plan = saved_plan() or dict(nodes={}, external=[])
    nodes = {k: Instance(**v) for k, v in plan["nodes"].items()}
    for t in queue_tasks:
        k = t["key"]
        if k not in nodes and t.get("recipe"):
            sp = t.get("spec") or taskq.spec_of(t)
            if sp and not sp.get("step") and not sp.get("ws"):
                nodes[k] = FC.source(k, None, t["recipe"], sp, k)
    return Flow(nodes, external=set(plan["external"]))


def matches(params, only):
    """Compare CLI and table filters as text, preserving the parameter types in the task."""
    return all(k in params and str(params[k]) in map(str, vs) for k, vs in (only or {}).items())


def expand(e, only=None):
    """Expand once. Both --only and group templates reuse the checked table entries."""
    each = e.get("each") or {}
    bad = sorted(set(only or {}) - set(each))
    if bad:
        raise spec.SpecError(f"{e['id']} does not expand over {', '.join(bad)} (each has: {', '.join(each) or 'none'})")
    if _cache.get("by_id", {}).get(e["id"]) is e:
        return [t for t in _cache["by_exp"][e["id"]] if matches(t["each"], only)]
    out = []
    for pick in spec.combinations(each):
        if not matches(pick, only):
            continue
        params = dict(e["params"], **pick)
        s = resolve_task(e["recipe"], params, e["id"])
        out.append(dict(key=s["key"], exp=e["id"], recipe=e["recipe"], params=params, spec=s, each=pick))
    return out


def applies(st, t):
    """Whether step st applies to task t: without only it applies to all; with only, every each param of t must be among the values
    listed for it."""
    return matches(t.get("each") or {}, st.get("only"))


def steps_of(t, e=None):
    """Steps to do after task t is done (the experiment's after entries that apply to it, in order); a task outside an experiment -> []."""
    e = e if e is not None else experiment(t.get("exp")) if t.get("exp") else None
    return [st for st in (e or {}).get("after") or [] if applies(st, t)]


def short(t):
    """A task's short name in its experiment: each param becomes <first letter of param><value>, space-separated (e.g. "f1", "s2 f0"); no each -> ""."""
    return " ".join(f"{k[0]}{v}" for k, v in (t.get("each") or {}).items())


def label(e, t):
    """The task name in a hub job label (<step>:<this>): experiment id + every item of the short name prefixed with "_" (e.g. small_s1)."""
    return e["id"] + "".join("_" + x for x in short(t).split())


def parse_label(who):
    """A task name from a label -> (experiment, task); an experiment-wide one (id only) -> (experiment, None); unrecognised -> (None, None)."""
    if "by_label" not in _cache:
        _cache["by_label"] = {label(experiment(t["exp"]), t): t for t in tasks().values()}
    t = _cache["by_label"].get(who)
    if t:
        return experiment(t["exp"]), t
    return experiment(who), None


def tasks():
    """Every task of every experiment: {key: task}, in experiment table order (load expands them; entries it leaves out have none)."""
    load()
    return _cache["tasks"]


def group_names(e):
    """Template names for experiment-wide steps (group_after): the params all tasks share + exp, id + each param <param>_list
    (values space-separated; {<param>_list:q} quotes them) + the experiment's names."""
    ts = expand(e)
    common = {k: v for k, v in ts[0]["spec"]["names"].items() if all(t["spec"]["names"].get(k) == v for t in ts)}
    lists = spec.list_names(e.get("each") or {})
    return dict(common, exp=e.get("exp", ""), id=e["id"], **lists, **(e.get("names") or {}))


def task_names(t):
    """Template names for a task's steps (after): the task's params + exp, id."""
    e = experiment(t["exp"]) or {}
    return dict(t["spec"]["names"], exp=e.get("exp", ""), id=t["exp"])


class NotFound(spec.SpecError):
    """Not in the experiment table (command-line exit code proto.EXIT["gone"])."""


def _model_part(t):
    """A task's out parent without the leading dirs its recipe's out template fixes (results/{model}/run_{seed} -> the {model} part)."""
    tpl = os.path.normpath(R.RECIPES.get(t["recipe"], {}).get("out") or ".").split(os.sep)
    fixed = list(itertools.takewhile(lambda c: "{" not in c, tpl))
    par = os.path.dirname(os.path.normpath(t["spec"]["out"])).split(os.sep)
    par = par[len(fixed):] if par[:len(fixed)] == fixed else par
    return [c for c in par if c not in ("", ".")]


def _task_of(model_dir):
    """Model dir (wherever it sits) -> the task in the experiment tables that trained it: model_dir ends with the task's _model_part
    (the longest such part, then the first in table order); not in the tables -> None."""
    want = os.path.normpath(model_dir).split(os.sep)
    best = (0, None)
    for t in tasks().values():
        part = _model_part(t)
        if len(part) > best[0] and want[-len(part):] == part:
            best = (len(part), t)
    return best[1]


def env_of(model_dir):
    """Model dir -> the env used to train it in the experiment tables; not in the tables -> SpecError (the caller sets MODEL_ENV for
    models outside the tables)."""
    t = _task_of(model_dir)
    if t is None:
        raise _missing(f"no experiment in the tables trains this model: {model_dir} (set MODEL_ENV for models outside the tables)")
    return spec.envs_of(t["spec"])[0]


def experiment_of(model_dir):
    """Model dir -> the experiment that trained it; not in the tables -> None."""
    t = _task_of(model_dir)
    return experiment(t["exp"]) if t else None


def names_of(model_dir, *names):
    """Model dir -> these entries of its experiment's names (empty strings when absent); analysis scripts read the experiment's
    declarations this way (e.g. skip_ext, splits). A model not in the tables -> SpecError: never guess by name."""
    e = experiment_of(model_dir)
    if e is None:
        raise _missing(f"no experiment in the tables trains this model: {model_dir}")
    return [str((e.get("names") or {}).get(n, "")) for n in names]


# ---------------- command line ----------------
def jsonable(v):
    """A value from an experiment table -> JSON-ready: functions and classes become names, other objects (e.g. a step's done)
    become {"type": class name, attributes...} (functions among the attributes become names too)."""
    if isinstance(v, (str, int, float, bool)) or v is None:
        return v
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set, frozenset)):
        return [jsonable(x) for x in (sorted(v, key=str) if isinstance(v, (set, frozenset)) else v)]
    if callable(v) and hasattr(v, "__name__"):
        return getattr(v, "__qualname__", v.__name__)
    attrs = {k: jsonable(x) for k, x in vars(v).items() if not k.startswith("_")} if hasattr(v, "__dict__") else {}
    return dict(type=type(v).__name__, **attrs)


def task_json(t):
    """One expanded task -> proto.EXP_TASK_FIELDS."""
    e = experiment(t["exp"]) or {}
    return dict(key=t["key"], exp=t["exp"], recipe=t["recipe"], params=jsonable(t["params"]), each=jsonable(t.get("each") or {}),
                short=short(t), label=label(e, t) if e else t["key"], names=jsonable(t["spec"].get("names") or {}),
                spec=jsonable(t["spec"]))


def _line(obj):
    print(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))


def main(argv):
    """env-of, name-of (used by scripts on executors, output unchanged); list, tasks (--json prints one JSON line, fields in
    proto.EXP_*). Exit codes: 0, 1 error, 2 usage error, proto.EXIT["gone"] when not in the experiment table."""
    import argparse
    import proto
    prog = os.path.basename(sys.argv[0])  # experiments.py, or taskq exp

    def fail(err):
        print(err, file=sys.stderr)
        return proto.EXIT["gone"] if isinstance(err, NotFound) else 1
    if argv[:1] == ["env-of"] or argv[:1] == ["name-of"]:
        try:
            if argv[0] == "env-of" and len(argv) == 2:
                print(env_of(argv[1]))
                return 0
            if argv[0] == "name-of" and len(argv) >= 3:
                print("\n".join(names_of(argv[1], *argv[2:])))
                return 0
        except spec.SpecError as err:
            return fail(err)
        print(USAGE.replace("experiments.py", prog), file=sys.stderr)
        return 2
    ap = argparse.ArgumentParser(prog=prog, description="experiment table (.taskq.toml's experiments)",
                                 epilog=USAGE.replace("experiments.py", prog), formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("list", help="entries of the experiment tables")
    p.add_argument("--json", action="store_true", help="one JSON line (proto.EXP_LIST_TOP)")
    p = sub.add_parser("tasks", help="expanded tasks")
    p.add_argument("--exp", nargs="+", metavar="ID", help="only these experiments")
    p.add_argument("--json", action="store_true", help="one JSON line (proto.EXP_TASKS_TOP, each task proto.EXP_TASK_FIELDS)")
    a = ap.parse_args(argv)
    try:
        exps, final = load()
        if a.cmd == "list":
            if a.json:
                _line(dict(version=proto.VERSION, experiments=jsonable(exps), final=jsonable(final)))
            else:
                n = {}
                for t in tasks().values():
                    n[t["exp"]] = n.get(t["exp"], 0) + 1
                for e in exps:
                    print(f"{e['id']}\t{e.get('exp', '')}\t{e.get('recipe', '')}\t{n.get(e['id'], 0)} tasks\t{e.get('label', '')}")
            return table_errors()
        want = a.exp or []
        bad = [x for x in want if experiment(x) is None]
        if bad:
            raise _missing(f"not in the experiment tables: {', '.join(bad)}")
        ts = [t for t in tasks().values() if not want or t["exp"] in want]
        if a.json:
            _line(dict(version=proto.VERSION, tasks=[task_json(t) for t in ts]))
        else:
            for t in ts:
                print(f"{t['key']}\t{t['exp']}\t{label(experiment(t['exp']), t)}")
        return table_errors()
    except spec.SpecError as err:
        return fail(err)


def table_errors():
    """After listing what loaded: the entries left out and why on stderr -> exit code (1 when any)."""
    errs = errors()
    if errs:
        print("the experiment tables have errors; these entries are left out:\n" + "\n".join(f"  {x}" for x in errs), file=sys.stderr)
    return 1 if errs else 0


USAGE = """usage: experiments.py env-of <model dir>
       experiments.py name-of <model dir> <name>... (one per line)
       experiments.py list [--json]
       experiments.py tasks [--exp ID...] [--json]"""


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

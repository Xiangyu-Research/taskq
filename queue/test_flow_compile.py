#!/usr/bin/env python3
"""Tests for flow/compile.py and flow/graph.py: compile instances and order from testdata's experiment table.
   1. instance ids: source = queue key; per-task steps <step>/<experiment>_<short> (filtered by only); experiment-level
      <step>/<experiment>; FINAL ones <step>;
   2. order: within a task in order; an input in another instance's output is ordered after it (across experiments, wildcards and
      experiment-level each expansion all count); inputs in no output are raw data, training's shared fetch.extra is not;
   3. topological order, upstream/downstream, who (longest prefix), dag; tasks in the hub queue outside the experiment table are sources too;
   4. checks: unknown template names, wildcard outputs, overlapping outputs, an input inside its own outputs, temp patterns that
      leave the output or hit a done marker, cycles;
   5. an error blocks only the instances it concerns and those after them (cmd and inputs_cmd are filled when compiling); tables
      with errors next to the test table (fixture.BAD_TABLES) leave the test table's instances as they are.
    python3 queue/test_flow_compile.py
"""
import copy
import os
import random
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
sys.path.insert(0, HERE)
import experiments as E  # noqa: E402
import spec as S  # noqa: E402
from flow import compile as FC  # noqa: E402
from flow.graph import Graph, dependency_order  # noqa: E402
from flow.model import EACH, GATHER, GLOBAL, SOURCE, Flow, Instance  # noqa: E402

def ok(cond, what):
    fixture.ok(what, cond)


index = FC.Outs()
for n in range(1500):
    index.add(f"many/{n}/x", str(n))
index.add("many/*/x/*.json", "extra")
ok(index.match("many/28/x/y.json") == {"28", "extra"} and index.match("many/28/x/y.txt") == {"28"}
   and index.match("many/28?/x/y.txt") == {str(n) for n in range(280, 290)},
   "literal lookups also consider wildcard outputs, glob lookups still include all matching siblings")

F = FC.build()
inst = F.instances
G = Graph(F)
EXPS, FINAL = E.load()
TASKS = E.tasks()
axis = "fragment"
entry = dict(id="names-check", recipe="toy", each={axis: [1, 2]},
             group_after=[dict(name="check", cmd="true", env="stats", out="fixture/names-check", done="DONE")])
for name in ("id", "exp", "data", "repo", f"{axis}_list", 1):
    try:
        E.check_experiment("fixture", dict(entry, names={name: "custom"}))
    except S.SpecError as e:
        ok("names" in str(e) and entry["id"] in str(e), f"invalid name {name!r} is attributed to the experiment")
    else:
        ok(False, f"reserved template name {name!r} was accepted")
E.check_experiment("fixture", dict(entry, names={"custom": "still allowed"}))
for expid in ("", "  "):
    try:
        E.check_experiment("fixture", dict(entry, id=expid))
    except S.SpecError as e:
        ok("id must not be empty" in str(e), "empty experiment identifiers cannot silently lose parameter overrides")
    else:
        ok(False, "accepted empty experiment identifier")

# ---- 1. instance ids ----
ok(not F.errors, f"testdata's experiment table has compile errors: {F.errors}")
want = {}
for key, t in TASKS.items():
    e = E.experiment(t["exp"])
    want[key] = SOURCE
    for st in E.steps_of(t, e):
        want[f"{st['name']}/{E.label(e, t)}"] = EACH
for e in EXPS:
    for st in e["group_after"]:
        want[f"{st['name']}/{e['id']}"] = GATHER
for st in FINAL:
    want[st["name"]] = GLOBAL
ok({k: i.scope for k, i in inst.items()} == want, f"extra instances {sorted(set(inst) - set(want))[:5]}, missing {sorted(set(want) - set(inst))[:5]}")
ok(all(i.key == i.id for i in inst.values()), "the instance id is the hub queue key")
eds = sorted(i.id for i in inst.values() if i.rule == "edit")
ok(eds == ["edit/arch_s_f0"], f"a step with only={{frag: [0]}} must have only frag 0 instances: {eds}")
t0 = next(t for t in TASKS.values() if t["exp"] == "t0" and t["each"]["frag"] == "0")
src = inst[t0["key"]]
inf, ev, lp = inst["infer/t0_f0"], inst["eval/t0_f0"], inst["lprob/t0_f0"]
ok(src.outputs == [os.path.normpath(o) for o in S.outputs(t0["spec"])["outs"]] and src.spec is t0["spec"], "source outputs come from spec.outputs")
ok(inf.outputs == ["preds/" + t0["spec"]["names"]["model"] + "/frag_0"], f"step outputs have templates filled: {inf.outputs}")
ok(inf.task == t0["key"] and inf.lab == "t0_f0", "per-task steps record their task")

# ---- 2. order ----
ok(inf.deps == [t0["key"]], f"inference follows training: {inf.deps}")
ok(ev.deps == [t0["key"], "infer/t0_f0"], f"eval follows training and inference (in order within the task): {ev.deps}")
ok(set(lp.deps) == {t0["key"], "infer/t0_f0", "eval/t0_f0"}, f"lprob: order + inputs (eval's report): {lp.deps}")
ens = inst["ens/t0"]
ok(ens.deps == [f"infer/t0_f{k}" for k in range(5)], f"experiment-level inputs expand over each value and follow each part's inference: {ens.deps}")
ok(len([p for p in ens.inputs if p.startswith("preds/")]) == 5, "ens inputs expand to 5 parts")
axes = {"region": ["north west", "east", "east"], "seed": [1, 2]}
detail = S.list_names(axes)
ok(FC.expand_inputs(["preds/{region}/{seed}", "preds/{region}/{seed}"], detail, axes)
   == ["preds/north west/1", "preds/north west/2", "preds/east/1", "preds/east/2"],
   "aggregate input paths preserve spaces, axis order and unique paths")
ok(FC.expand_inputs(["preds/{region}/{seed}"], {"region": "same area", "seed": 1}, axes)
   == ["preds/same area/1"] and S.fill("{region_list:q}", detail) == "'north west east east'",
   "shared parameters and command list quoting retain existing behavior")
ok(set(inst["paired/t3b"].deps) == {"ens/t0", "oof/t3b"}, f"across experiments: paired/t3b follows ens/t0: {inst['paired/t3b'].deps}")
ok(set(inst["t18cmp/t18b"].deps) == {"ens/t18", "ens/t18b"}, f"across experiments: t18cmp: {inst['t18cmp/t18b'].deps}")
ca = inst["compare_all"]
want_ca = {i.id for i in inst.values() if i.rule in ("paired", "ens")}
ok(set(ca.deps) == want_ca, f"FINAL's wildcard input follows every matching output: extra {set(ca.deps) - want_ca}, missing {want_ca - set(ca.deps)}")
ok(set(inst["p2cmp/t3b"].deps) == {"p2/t3b"}, f"p2cmp follows p2 in the same experiment: {inst['p2cmp/t3b'].deps}")
ok(set(inst["oof/t3b"].deps) >= {f"eval/t3b_f{k}" for k in range(5)}, "oof follows each part's eval")
raw = sorted({p for i in inst.values() for p in i.raw})
ok("raw/holdout/A/inputs" in inf.raw and "raw/labels/*/*-lab.dat" in ev.raw, f"raw data: {inf.raw} {ev.raw}")
ok(not any(p.startswith(("results/", "preds/", "demo/analysis/")) for p in raw), f"outputs and training-shared json are not raw data: {raw}")
ok(src.shared and all(p.endswith("*.json") for p in src.shared), f"training's fetch.extra is shared: {src.shared}")

# topological order: every instance comes after its deps; upstream and downstream are inverses
pos = {n: k for k, n in enumerate(G.order())}
ok(len(pos) == len(inst) and all(pos[d] < pos[n] for n, i in inst.items() for d in i.deps), "topological order")
rng = random.Random(5)
for n in rng.sample(list(inst), 40):
    ok(all(n in G.descendants(a) for a in G.ancestors(n)), f"{n} is missing from its ancestors' descendants")
ok(G.ancestors("compare_all") >= {t0["key"], "infer/t0_f0", "ens/t0", "paired/t3b", "oof/t3b"}, "compare_all's upstream")
ok("eval/t0_f0" in G.descendants("infer/t0_f0") and "compare_all" in G.descendants(t0["key"]), "downstream")
ok(G.direct("eval/t0_f0") == ["infer/t0_f0"], f"direct drops implied edges: {G.direct('eval/t0_f0')}")

# ---- 3. ownership, dag, tasks in the hub queue ----
ok(G.who(inf.outputs[0] + "/G-A/x.prob")[0] == inf.id, "files under the inference dir belong to inference")
ok(G.who(lp.outputs[0] + "/a.csv")[0] == lp.id, "lprob's dir belongs to lprob")
ok(G.who(ev.outputs[0] + "/report/x")[0] == ev.id, "files under the eval dir belong to eval")
ok(G.who("nowhere/x") == (None, None), "nobody's")
ok(G.who(src.outputs[0] + "/final.ckpt")[0] == src.id, "training outputs belong to the source")
sh = G.who(os.path.join(os.path.dirname(src.outputs[0]), "*.json"))
ok(isinstance(sh[0], list) and t0["key"] in sh[0], f"json in the source task's parent is shared: {sh}")
ok(G.dag("t0") and "infer/t0_f0 -> eval/t0_f0" in G.dag("t0") and G.dag("nothing") is None, "dag")
ok(G.dag("paired/t3b", dot=True).startswith("digraph") and '"ens/t0" -> "paired/t3b"' in G.dag("paired/t3b", dot=True), "dag --dot")
q = [dict(key="adhoc/x", recipe="toy", params=dict(ds="D101_alpha", variant="V_q", frag="0")),
     dict(key="infer/t0_f0", recipe="command", spec=dict(step="infer")),  # a step queued in the hub queue: not a source
     dict(key="eval/t0_f0", recipe="command", params=dict(key="eval/t0_f0", step="eval", cmd="c", env="base", out="o", done="d")),  # without a spec: resolved from the recipe
     dict(key=t0["key"], recipe="toy")]                                     # present in the experiment table: follow the table
F2 = FC.build(queue_tasks=q)
ok(F2.instances["adhoc/x"].scope == SOURCE and F2.instances["infer/t0_f0"].scope == EACH and F2.instances["eval/t0_f0"].scope == EACH
   and not F2.errors,
   f"training tasks in the hub queue outside the experiment table are sources too: {F2.errors}")

q2 = [dict(key="adhoc/a", recipe="command", params=dict(key="adhoc/a", cmd="c", env="base", out="shared/J", done="a")),
      dict(key="adhoc/b", recipe="command", params=dict(key="adhoc/b", cmd="c", env="base", out="shared/J", done="b")),
      dict(key="adhoc/c", recipe="command", params=dict(key="adhoc/c", cmd="c", env="base", out="shared/J/sub", done="c")),
      dict(key="adhoc/d", recipe="command", params=dict(key="adhoc/d", cmd="c", env="base", out=ev.outputs[0], done="d"))]
F3 = FC.build(queue_tasks=q2)
ok(not [p for p in F3.errors if "shared/J" in p] and [p for p in F3.errors if "adhoc/d" in p],
   f"tasks added to the hub queue by hand may share an output with each other, not with the experiment table: {F3.errors}")


def step_of(exps, eid, name):
    e = next(x for x in exps if x["id"] == eid)
    return next(st for st in e["after"] + e["group_after"] if st["name"] == name)


ex3 = copy.deepcopy(EXPS)
step_of(ex3, "t0", "infer").update(env=["e_{frag}"], done=["d_{frag}.json"])
i3 = FC.build(ex3, copy.deepcopy(FINAL)).instances["infer/t0_f0"]
ok(i3.step["env"] == ["e_0"] and i3.step["done"] == ["d_0.json"] and step_of(ex3, "t0", "infer")["env"] == ["e_{frag}"],
   f"step env and done expand per instance like cmd and out; the experiment table is untouched: {i3.step['env']} {i3.step['done']}")

# ---- 4. checks ----
def compiled(edit):
    exps, final = copy.deepcopy(EXPS), copy.deepcopy(FINAL)
    edit(exps, final)
    return FC.build(exps, final).errors


def tpl(exps, final):
    step_of(exps, "t0", "eval")["out"] = ["demo/{nosuch}/x"]


ok(any("nosuch" in p for p in compiled(tpl)), "unknown template names")


def magic(exps, final):
    step_of(exps, "t0", "eval")["out"] = ["demo/analysis/*/x"]


ok(any("has a wildcard" in p for p in compiled(magic)), "wildcard outputs")


def same(exps, final):
    step_of(exps, "t0", "lprob")["out"] = [step_of(exps, "t0", "eval")["out"][0]]


ok(any("is an output of both" in p for p in compiled(same)), "two instances with the same output")


def nested(exps, final):
    step_of(exps, "t0", "lprob")["out"] = [step_of(exps, "t0", "eval")["out"][0] + "/sub"]


ok(any("inside output" in p and "eval/t0_f0" in p for p in compiled(nested)), "an output inside another output")


def own(exps, final):
    st = step_of(exps, "t0", "eval")
    st["inputs"] = st["inputs"] + [st["out"][0] + "/report"]


ok(any("falls in its own output" in p for p in compiled(own)), "an input inside its own output")


def own_glob(exps, final):
    final[0].update(out=["xx/out"], inputs=["xx/*/file"])


ok(any("falls in its own output" in p for p in compiled(own_glob)), "a wildcard input may not match the step's own output")


def temp_errs(*pats, done=None):
    def edit(exps, final):
        st = step_of(exps, "t0", "infer")
        st["temp"] = list(pats)
        st["done"] = done or st["done"]
    return [p for p in compiled(edit) if p.startswith("temp ")]


ok(not temp_errs("*/*.prob", "scratch/**", "cache_{frag}/*.tmp"), "temp: files under the output (wildcards, dir/**, templates) are fine")
for bad in (".", "", "..", "../x", "a/../../x", "/abs/x", "sub/.."):
    ok(any("must be a path under the output" in p for p in temp_errs(bad)), f"temp {bad!r}: not a path under the output")
for bad in ("*", "**", "**/*", "MANIFEST.json", "*.json", "./MANIFEST.json"):
    ok(any("matches the done marker MANIFEST.json" in p for p in temp_errs(bad)), f"temp {bad!r}: would delete the done marker")
ok(any("matches the done marker d_0.json" in p and "infer/t0_f0" in p for p in temp_errs("d_{frag}.*", done=["d_{frag}.json|x/y.json"]))
   and any("matches the done marker x/y.json" in p for p in temp_errs("x/*", done=["d_{frag}.json|x/y.json"]))
   and not temp_errs("x/*.tmp", "y/*", done=["d_{frag}.json|x/y.json"]),
   "temp: templates are filled first, every done alternative is checked, a marker in a subdir too")
ok(FC.glob_hits("a/**/c", "a/c") and FC.glob_hits("a/**/c", "a/b/b/c") and FC.glob_hits("**", "a/b") and not FC.glob_hits("a/*", "a/b/c")
   and not FC.glob_hits("a", "a/b") and FC.glob_hits("a/b*", "a/b"), "glob_hits: ** is any number of dirs, * stays within one")


def loop(exps, final):
    step_of(exps, "t3b", "oof")["inputs"] += [step_of(exps, "t3b", "paired")["out"][0]]


ok(any("cycle in the order" in p for p in compiled(loop)), "a cycle")
ring = {"a": Instance("a", EACH, "r", deps=["b"]), "b": Instance("b", EACH, "r", deps=["a"])}
ok(dependency_order(ring) == (["b", "a"], [["a", "b"]]), "cycles: each cycle once in table traversal order")
chain = {str(i): Instance(str(i), EACH, "r", deps=[str(i-1)] if i else []) for i in reversed(range(2500))}
deep = Graph(Flow(chain))
ok(deep.order() == list(reversed(chain)), "a deep reversed chain does not need Python recursion")
active, needed = deep.selection(iter(["100", "200"]))
ok(len(active) == 2400 and needed == set(chain) and "99" not in active, "shared upstream tasks are observation only")


# ---- 5. an error holds back only the instances it concerns and those after them ----
def built(edit):
    exps, final = copy.deepcopy(EXPS), copy.deepcopy(FINAL)
    edit(exps, final)
    return FC.build(exps, final)


ok(not F.blocked and not F.partial, f"whole tables: nothing blocked {list(F.blocked)[:3]}")
ok(not [k for i in inst.values() if i.step for k in re.findall(r"(?<!\$)\{(\w+)\}", i.step["cmd"] + (i.step.get("inputs_cmd") or ""))
        if k not in S.BUILTIN], "cmd and inputs_cmd are filled when compiling ({data} left for the executor)")


def names_bad(exps, final):
    step_of(exps, "t0", "eval")["cmd"] = "run {nosuch_cmd}"
    step_of(exps, "t0", "infer")["inputs_cmd"] = "list {nosuch_in}"


FB = built(names_bad)
ok(any(p.startswith("eval/t0_f0: cmd: unknown {nosuch_cmd}") for p in FB.errors)
   and any(p.startswith("infer/t0_f3: inputs_cmd: unknown {nosuch_in}") for p in FB.errors),
   "a bad name in cmd or inputs_cmd is reported when compiling, though nothing has run yet")
own_b = {f"{s}/t0_f{f}" for s in ("infer", "eval") for f in "01234"}
want_b = own_b.union(*(G.descendants(k) for k in own_b))
ok(set(FB.blocked) == want_b and {"lprob/t0_f0", "ens/t0", "paired/t3b", "compare_all"} <= want_b and "infer/t3b_f0" not in want_b,
   f"blocked: those instances and everything after them (lprob, ens/t0, each paired that reads it, compare_all), nothing else: "
   f"extra {sorted(set(FB.blocked) - want_b)[:4]}, missing {sorted(want_b - set(FB.blocked))[:4]}")
ok(FB.blocked["lprob/t0_f2"] in ("after infer/t0_f2, which has an error", "after eval/t0_f2, which has an error")
   and "nosuch_cmd" in FB.blocked["eval/t0_f2"] and FB.instances["eval/t0_f2"].errors, "blocked: says why")
ok(set(FB.instances) == set(inst), "instances with errors stay in the graph (their outputs keep readers waiting)")
FO = built(same)
ok({"eval/t0_f0", "lprob/t0_f0"} <= set(FO.blocked) and "eval/t3b_f0" not in FO.blocked, "overlapping outputs block both instances")
FL = built(loop)
ok({"oof/t3b", "paired/t3b"} <= set(FL.blocked) and "oof/t3g" not in FL.blocked, "a cycle blocks its instances")

fixture.read_tables(fixture.exp_tables(fixture.BAD_TABLES))
FE = FC.build()
fixture.read_tables(None)
ok(all(k in FE.instances and FE.instances[k].deps == i.deps and k not in FE.blocked for k, i in inst.items()),
   "tables with errors next to the test table: its instances are all there with the same order, none blocked")
ok(sum(1 for p in FE.errors if "broken/experiments.py cannot be loaded" in p and "SyntaxError" in p) == 1
   and any("unknown fields nicee" in p for p in FE.errors) and any("xfin" in p and "cmd" in p for p in FE.errors)
   and any("duplicate experiment ids" in p and "xg" in p for p in FE.errors) and any("X8/V_save/0" in p for p in FE.errors),
   f"table errors are flow errors: a table that cannot be imported, an unknown field, a duplicate id or task name: {FE.errors}")
ok(set(FE.blocked) == {"xa1/xa_f0", "xa2/xa_f0", "xc1/xc_f0", "xd1/xd_f0"} and "{frg}" in FE.blocked["xa1/xa_f0"]
   and FE.blocked["xa2/xa_f0"] == "after xa1/xa_f0, which has an error" and FE.blocked["xd1/xd_f0"] == "after xc1/xc_f0, which has an error",
   f"bad name in cmd: blocked with the next step of its task; out cannot be filled: blocked with what reads it: {FE.blocked}")
ok("xb1/xb_f0" in FE.instances and "xc1/xc_f0" not in FE.instances and FE.partial,
   "the fine experiment of that table compiles; a step whose out cannot be filled has no instance; the flow is partial")
_o = FC.Outs()
_o.add("x/**/c", "g")
ok(_o.match("x/a/b/c") == {"g"} and _o.match("x/a/c/d") == {"g"} and _o.match("x") == {"g"} and not _o.match("x/a/b")
   and not _o.match("x/c"), "an unknown name in an output stands for one or more components")

print(f"flow compile: {len(inst)} instances")
fixture.finish()

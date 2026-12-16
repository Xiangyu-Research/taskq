"""Lossless storage for submitted definitions on the hub.

A compact spec is [fields copied from params, remaining values]. The task row supplies
identity and submitted params, a plan node supplies only its own key. Explicit field
names keep reads independent of future recipe schemas, defaults and plugin code.
Partial specs can always be stored as ordinary objects.
"""
import json

import proto
import schema

PLAN = "experiment_plan"
WS_PREFIX = proto.WS_RECIPE + ":"


def is_plan(key):
    return key == PLAN or key.startswith(WS_PREFIX)


def _same(a, b):
    # Python treats True, 1 and 1.0 as equal, even inside nested lists and dictionaries.
    if a is b:
        return True
    if type(a) is not type(b) or a != b:
        return False
    return not isinstance(a, (dict, list)) or json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def _pack(s, identity, submitted):
    if not isinstance(s, dict):
        return s
    if isinstance(s.get("res"), dict):
        s = dict(s, res=schema.resources(s["res"]))
    params = s.get("params")
    if (not isinstance(params, dict) or not isinstance(submitted, dict) or not submitted.keys() <= params.keys()
            or not all(k in s and _same(s[k], v) for k, v in identity.items())):
        return s
    values = {k: v for k, v in s.items() if k not in identity and k != "params"}
    copied = sorted(k for k in values if k in schema.RECIPE_FIELDS and k in params and _same(values[k], params[k]))
    for k in copied:
        del values[k]
    extra = {k: v for k, v in params.items() if k not in submitted or not _same(submitted[k], v)}
    if extra:
        values["params"] = extra
    return [copied, values]


def _copy(v):
    """Copy only mutable JSON containers so a task edit cannot change submitted parameters."""
    if isinstance(v, dict):
        return {k: _copy(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_copy(x) for x in v]
    return v


def _unpack(raw, identity, submitted):
    if not isinstance(raw, list):
        return raw
    copied, values = raw
    params = {**_copy(submitted), **values.get("params", {})}
    return {**identity, **values, "params": params, **{k: _copy(params[k]) for k in copied}}


def _identity(task):
    return dict(key=task["key"], recipe=task.get("recipe"), exp=task.get("exp"))


def pack_task(task):
    return _pack(task["spec"], _identity(task), task.get("params"))


def task_json(task):
    return json.dumps(pack_task(task), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def unpack_task(task, raw):
    return _unpack(raw, _identity(task), task.get("params"))


def _derived(key, node, s):
    from flow.model import SOURCE
    source = node["scope"] == SOURCE
    fields = dict(id=key, rule=s["recipe" if source else "step"], outputs=schema.output_dirs(s))
    if not source:
        fields["inputs"] = list(s["inputs"])
    return fields


def _pack_node(key, node):
    s = node.get("spec")
    if not isinstance(s, dict):
        return node
    raw = _pack(s, dict(key=key), {})
    if not isinstance(raw, list):
        return dict(node, spec=raw)
    if not {"scope", "id", "rule", "inputs", "outputs"} <= node.keys() or not {"recipe", "step", "inputs", "out"} <= s.keys():
        return node
    derived = _derived(key, node, s)
    values = {k: v for k, v in node.items() if k not in derived or not _same(derived[k], v)}
    return dict(values, spec=raw)


def _unpack_node(key, node):
    if not isinstance(node.get("spec"), list):
        return node
    s = _unpack(node["spec"], dict(key=key), {})
    return {**_derived(key, node, s), **node, "spec": s}


def pack_plan(plan):
    if "steps" in plan:
        return dict(plan, steps=[_pack(s, {}, {}) for s in plan["steps"]])
    return dict(plan, nodes={k: _pack_node(k, n) for k, n in plan["nodes"].items()})


def unpack_plan(plan):
    if "steps" in plan:
        return dict(plan, steps=[_unpack(s, {}, {}) for s in plan["steps"]])
    return dict(plan, nodes={k: _unpack_node(k, n) for k, n in plan["nodes"].items()})

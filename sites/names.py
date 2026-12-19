"""Sending a task to an executor: the files it needs are placed at the same relative paths there (plain files), params are
sent as is and results come back at the same paths. Inputs are the spec's inputs plus what its inputs_cmd prints on the store; a
dir becomes a view. An absolute input outside the store data dir goes under abs/<path> over
there, and the param becomes {data}/abs/<path>."""
import hashlib
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of this scheduler code
sys.path.insert(0, os.path.join(CORE, "queue"))
import common as C  # noqa: E402
import proto as P  # noqa: E402
import spec as S  # noqa: E402
from taskq_api import RelayError, expand, listed_inputs, walk  # noqa: E402

ABS = P.ABS  # where inputs outside the store data dir go over there


def _sub(v, table):
    """Replace absolute paths in a string by table ([(real, replacement)], longest first); a path must not touch a letter, digit, . - _."""
    if isinstance(v, str):
        for a, b in table:
            v = re.sub(r"(?<![\w.-])" + re.escape(a) + r"(?![\w.-])", lambda m, b=b: b, v)
        return v
    if isinstance(v, list):
        return [_sub(x, table) for x in v]
    if isinstance(v, dict):
        return {k: _sub(x, table) for k, x in v.items()}
    return v


def _inputs(spec, root):
    files, views, table, rels = [], [], [], {}
    roots = (os.path.normpath(root), os.path.realpath(root))
    for i in dict.fromkeys(list(spec.get("inputs") or []) + listed_inputs(spec, root)):
        if os.path.isabs(i):
            a = os.path.normpath(i)
            inner = next((os.path.relpath(x, r) for x, r in zip((a, os.path.realpath(a)), roots) if x != r and C.under(x, r)), None)
            base, sub, pre = (root, inner, "") if inner else ("/", a.lstrip("/"), ABS + "/")
            rels[i] = pre + sub
            table.append((a, "{data}/" + rels[i]))
        else:
            base, sub, pre = root, os.path.normpath(i.strip("/")), ""
        if any(ch in sub for ch in "*?["):
            try:
                hits = [p for p, _ in C.input_inventory(base, sub)]
            except OSError as e:
                raise RelayError(f"cannot expand {i}: {e}") from None
            files += [(pre + os.path.relpath(p, base), os.path.realpath(p)) for p in hits]
            continue
        fs, v = expand(base, sub)
        files += [(pre + f, p) for f, p in fs]
        views += [pre + v] if v else []
    table.sort(key=lambda x: -len(x[0]))
    remote = _sub(S.sendable(spec), table) if table else spec
    if table:
        for src, dst in ((spec, remote), (spec["params"], remote["params"])):
            if isinstance(src.get("inputs"), list):
                dst["inputs"] = [rels.get(x, x) for x in src["inputs"]]
    return remote, files, views


def _put(dst, written, rel, srcp):
    C.atomic_copy(srcp, os.path.join(dst, rel), link=True)
    written.append(rel)


def _rel(spec, what, r, depth=1):
    n = C.rel_under(r, depth)
    if n is None:
        raise RelayError(f"{spec['key']}: bad {what} {r} (must be inside the data dir{', at least two levels' if depth > 1 else ''})")
    return n


def export(spec, root):
    if spec.get("ws"):
        import mounted
        try:
            return mounted.export(spec, root)
        except (ValueError, OSError) as e:
            raise RelayError(f"{spec['key']}: {e}") from None
    remote, got, vs = _inputs(spec, root)
    files, seen = [], {}
    for a, p in got:
        a = _rel(spec, "file", a)
        if seen.setdefault(a, p) != p:
            raise RelayError(f"{spec['key']}: {a} maps to two different files on the store ({seen[a]}, {p})")
        if len(files) < len(seen):
            files.append((a, p))
    views = list(dict.fromkeys(_rel(spec, "view", v, 2) for v in vs))
    try:
        os_ = S.export_dirs(spec)
    except S.SpecError as e:
        raise RelayError(str(e)) from e
    bad = [(v, o) for v in views for o in os_ if C.under(v, o) or C.under(o, v)]
    if bad:
        raise RelayError(f"{spec['key']}: view {bad[0][0]} overlaps output {bad[0][1]} (syncing the view would delete results)")
    texts = {}
    if spec.get("inputs_cmd"):
        body = json.dumps(sorted(seen), ensure_ascii=False, separators=(",", ":")).encode()
        manifest = f"{P.INPUT_MANIFEST_DIR}/{hashlib.sha256(body).hexdigest()}.json"
        # Send what the Store expanded, not a command that would be rerun near the worker.
        remote = dict(S.sendable(remote), input_manifest=manifest)
        texts[manifest] = body
    return dict(params=remote["params"], files=files, texts=texts, views=views, outs=os_, cleanup=os_,
                **({"spec": remote} if remote is not spec else {}))


def import_(spec, src, dst, root, links=()):
    o = S.outputs(spec)
    out = o["outs"][0]
    got, odd = [], []
    for rel in walk(src):
        (got if S.owns(o, rel) else odd).append(rel)
    if odd:
        raise RelayError(f"{spec['key']}: fetched files that do not belong here: {odd[:5]}")
    have = set(got) | set(links)
    miss = S.done_missing(o, lambda a: f"{out}/{a}" in have)
    if miss:
        raise RelayError(f"{spec['key']}: fetched results incomplete: missing {miss}")
    written = []
    for rel in got:
        _put(dst, written, rel, os.path.join(src, rel))
    return written

"""Sending a task to an executor: the files it needs are placed at the same relative paths there (plain files), params are
sent as is and results come back at the same paths. Inputs are the spec's inputs plus what its inputs_cmd prints on the store; a
dir becomes a view. A recipe's pick (recipes.py PICK) sends only the listed files of the input dirs they fall under; its verify
(recipes.py VERIFY) checks fetched results on the store. An absolute input outside the store data dir goes under abs/<path> over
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
import recipes as R  # noqa: E402
import spec as S  # noqa: E402
from taskq_api import RelayError, expand, listed_inputs, walk  # noqa: E402

ABS = P.ABS  # where inputs outside the store data dir go over there


def outs(spec):
    """Output dirs to fetch back (relative to the data dir): spec.outputs' outs (out plus fetch.also)."""
    return S.outputs(spec)["outs"]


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


def _call(spec, what, table, *a):
    """Call the recipes.py function the spec names in what (verify or pick): its RelayError is re-raised; any other error
    (unreadable file, etc.) becomes a one-line RelayError, so the hub gets no traceback."""
    name = spec.get(what)
    f = table.get(name)
    if f is None:
        raise RelayError(f"{spec.get('key')}: {what} {name} is not in recipes.py {what.upper()}")
    try:
        return f(*a)
    except RelayError:
        raise
    except Exception as e:  # noqa: BLE001
        raise RelayError(f"{spec.get('key')}: {what} {name} failed: {type(e).__name__}: {e}") from None


def _picked(spec, root):
    if not spec.get("pick"):
        return None
    out = [os.path.normpath(r) for r in _call(spec, "pick", R.PICK, spec, root)]
    for r in out:
        if not os.path.isfile(os.path.join(root, r)):
            raise RelayError(f"{spec['key']}: no {r} on the store")
    return out


def _inputs(spec, root):
    files, views, table, rels = [], [], [], {}
    roots = (os.path.normpath(root), os.path.realpath(root))
    picked, used = _picked(spec, root), set()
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
        mine = [r for r in picked or () if not pre and C.under(r, sub) and r != sub]
        if mine:
            files += [(r, os.path.realpath(os.path.join(root, r))) for r in mine]
            views.append(sub)
            used.update(mine)
            continue
        fs, v = expand(base, sub)
        files += [(pre + f, p) for f, p in fs]
        views += [pre + v] if v else []
    left = [r for r in picked or () if r not in used]
    if left:
        raise RelayError(f"{spec['key']}: pick {spec['pick']} listed {left[0]}, which is under no input dir")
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


def export_ws(spec, root):
    """A workspace step (queue/ws.py): every file of its workspace dir but the top-level proto.WS_DIR, at out over there; the whole
    copy is its output. Internal links point into the copy, external targets go to their own paths (ws.exec_rel) shared like
    other inputs. links lists [the link in the copy, its target, the real path on the store]."""
    import ws as WS
    import ws_merge as W
    out = _rel(spec, "output dir", spec["out"], 2)
    links = {}
    try:
        mounted = spec["params"].get("mounted") or {}
        files = {} if mounted.get("virtual") else W.scan(spec["ws"], links, sendable=True)
        got, views, ls = [(f"{out}/{r}", os.path.join(spec["ws"], r)) for r in sorted(files)], [], []
        for r, t in sorted(links.items()):
            if C.under(t, spec["ws"]):
                ls.append([f"{out}/{r}", f"{out}/{os.path.relpath(t, spec['ws'])}", t])
                continue
            to = _rel(spec, f"place of the link {r}", WS.exec_rel(t, root), 2)
            if C.under(to, out) or C.under(out, to):
                raise RelayError(f"{spec['key']}: the link {r} points to {t}, whose place over there ({to}) overlaps the copy ({out})")
            if os.path.isdir(t):
                fs = W.tree(t)
                if not fs:
                    raise RelayError(f"{spec['key']}: the link {r} points to the empty dir {t}")
                got += [(f"{to}/{f}", p) for f, p in fs]
                views.append(to)
            else:
                got.append((to, t))
            ls.append([f"{out}/{r}", to, t])
    except (W.Unsent, OSError) as e:
        raise RelayError(f"{spec['key']}: {e}") from None
    seen = {}
    for a, p in got:
        if seen.setdefault(a, p) != p:
            raise RelayError(f"{spec['key']}: {a} maps to two different files on the store ({seen[a]}, {p})")
    return dict(params=spec["params"], files=list(seen.items()), texts={}, views=list(dict.fromkeys(views)), outs=[out], cleanup=[out],
                links=ls)


def export(spec, root):
    if spec.get("ws"):
        base = export_ws(spec, root)
        if spec["params"].get("mounted"):
            import mounted
            from ws_merge import Unsent as WError
            try:
                return mounted.export(spec, root, base)
            except (ValueError, OSError, WError) as e:
                raise RelayError(f"{spec['key']}: {e}") from None
        return base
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
    if spec.get("verify"):
        _call(spec, "verify", R.VERIFY, spec, src, root)
    written = []
    for rel in got:
        _put(dst, written, rel, os.path.join(src, rel))
    return written

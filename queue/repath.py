"""taskq self repath OLD NEW [--apply]: after a dir tree on the hub's host moved from OLD to NEW (every OLD/x is now NEW/x), rewrite
the hub's own records that name paths under OLD; lists by default, --apply changes. What it rewrites, refuses and leaves:
queue/README.md "Moving a dir tree".
"""
import argparse
from collections import Counter
import contextlib
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import common as C  # noqa: E402
import frozen as F  # noqa: E402
import proto as P  # noqa: E402
import qstore  # noqa: E402
import ws  # noqa: E402

EXAMPLES = 3


class Mover:
    """OLD -> NEW for the forms the hub keeps: an absolute path, an executor-side path (proto.ABS/<path>) and a workspace step's key."""

    def __init__(self, old, new):
        self.old, self.new = old, new

    def path(self, p):
        if isinstance(p, str) and (p == self.old or p.startswith(self.old + "/")):
            return self.new + p[len(self.old):]
        return None

    def key(self, k):
        x = ws.parse_key(k) if isinstance(k, str) else None
        p = x and self.path(x[0])
        return ws.key_of(p, x[1]) if p else None

    def name(self, n):
        """A record name (proto.safe of a key)."""
        o = P.safe(self.old.lstrip("/"))
        if isinstance(n, str) and n.startswith((o + P.SAFE, o + P.WS_SEP)) and ws.parse_key(n):
            return P.safe(self.new.lstrip("/")) + n[len(o):]
        return None

    def any(self, s):
        if isinstance(s, str) and s.startswith(P.ABS + "/"):
            p = self.path(s[len(P.ABS):])
            if p:
                return f"{P.ABS}/{p.lstrip('/')}"
        return self.path(s) or self.key(s)


def walk(v, fn):
    """v with every string (dict keys too) fn maps replaced -> (new v, how many were replaced)."""
    if isinstance(v, str):
        w = fn(v)
        return (v, 0) if w is None else (w, 1)
    if isinstance(v, list):
        out = [walk(x, fn) for x in v]
        return [x for x, _ in out], sum(n for _, n in out)
    if isinstance(v, dict):
        out, n = {}, 0
        for k, x in v.items():
            k2, a = walk(k, fn)
            x2, b = walk(x, fn)
            out[k2], n = x2, n + a + b
        return out, n
    return v, 0


def jload(s):
    return json.loads(s) if s else None


class OutputPaths:
    """Recompute derived paths, never try to infer them by string replacement."""

    def __init__(self, mv, blockers):
        self.mv, self.blockers = mv, blockers
        self.owners, self.changed = {}, {}
        self.data = None

    def add(self, owner, path):
        if path and not os.path.isabs(path):
            self.owners.setdefault(os.path.normpath(path), set()).add(owner)

    def record(self, key, old, spec, params=None):
        """A queued or frozen spec. All steps of the same workspace intentionally share one copy."""
        import schema
        root = old.get("ws") or (old.get("params") or {}).get("ws")
        target = self.mv.path(root)
        if target:
            if self.data is None:
                self.data = ws.store_data()
            out = ws.exec_rel(target, self.data)
            if C.rel_under(out, 2) is None:
                self.blockers.append(f"{target}: the output {out} must be at least two levels below the data dir")
            self.changed[root] = out
            for item in (params, spec, (spec or {}).get("params")):
                if item is not None:
                    item["out"] = out
        current = spec or params or {}
        if current.get("out"):
            for path in schema.output_dirs(current):
                self.add(root or key, path)

    def check(self):
        # For each registered output, visit only its ancestors. Existing unrelated
        # overlaps do not block a move; a collision involving a new location does.
        for path, owners in self.owners.items():
            p = path
            while p:
                for owner in owners:
                    for other in self.owners.get(p, set()) - {owner}:
                        if owner in self.changed or other in self.changed:
                            self.blockers.append(f"output conflict: {owner} ({path}) overlaps {other} ({p})")
                            return
                p = os.path.dirname(p)


def plan(db, mv, jobs_dir):
    """What --apply changes in the hub database -> dict(rows={table: [(old row id, new values)]}, blockers=[lines], wss=[(workspace
    dir of a hub queue's task, its name after the change)])."""
    rows, blockers, wss, hit = {}, [], set(), set()
    outputs = OutputPaths(mv, blockers)
    keys = {}
    for key, params, spec, recipe, exp in db.execute("SELECT key, params, spec, recipe, exp FROM task"):
        k2 = mv.key(key)
        old = jload(params) or {}
        task = dict(key=key, recipe=recipe, exp=exp, params=old)
        submitted = F.unpack_task(task, jload(spec))
        p2, a = walk(old, mv.any)
        s2, b = walk(submitted, mv.any)
        outputs.record(key, old if old.get("ws") else submitted or old, s2, p2)
        w = old.get("ws")
        if isinstance(w, str):
            wss.add((w, mv.path(w) or w))
        if k2 or a or b:
            hit.add(key)
            keys[key] = k2 or key
            rows.setdefault("task", []).append((key, dict(key=k2 or key, params=json.dumps(p2, ensure_ascii=False, sort_keys=True),
                                                         spec=None if spec is None else F.task_json(dict(task, key=k2 or key, params=p2, spec=s2)))))
    all_keys = [r[0] for r in db.execute("SELECT key FROM task")]
    final_keys = [keys.get(k, k) for k in all_keys]
    counts = Counter(final_keys)
    raw_collisions = sorted(k for k, count in counts.items() if count > 1)
    if raw_collisions:
        blockers.append(f"the hub queue has these keys already: {', '.join(raw_collisions[:EXAMPLES])}")
    for message in sorted(set(qstore.collisions(final_keys, ()).values())):
        blockers.append(f"task name collision: {message}")
    names = {P.safe(k): P.safe(v) for k, v in keys.items()}
    import_names = {v for k, v in names.items() if k != v}
    orig = {P.safe(k): k for k in keys}
    for name, info in db.execute("SELECT name, info FROM claim"):
        if name in names or name in import_names or mv.name(name):
            a = (jload(info) or {}) if info else {}
            blockers.append(f"{orig.get(name) or name.replace(P.SAFE, '/')}: claimed by {a.get('assigned') or a.get('worker') or '?'}")
    final_marks = set()
    for rid, kind, name in db.execute("SELECT rowid, kind, name FROM mark"):
        n2 = names.get(name) or mv.name(name)
        if not n2 and name in import_names:
            blockers.append(f"destination task mark {kind} for {name!r} is already occupied")
        final = (kind, n2 or name)
        if final in final_marks:
            blockers.append(f"marker collision: {kind} for {final[1]!r}")
        final_marks.add(final)
        if n2 and n2 != name:
            rows.setdefault("mark", []).append((rid, dict(name=n2)))
    for site, key, body in db.execute("SELECT site, key, body FROM placed"):
        if key in hit or mv.key(key) or walk(jload(body), mv.any)[1]:
            blockers.append(f"{key}: its copy or inputs are on {site} (relay record)")
    for site, body in db.execute("SELECT name, body FROM site"):
        for key, t in ((jload(body) or {}).get("tasks") or {}).items():
            if key in hit or mv.key(key):
                blockers.append(f"{key}: in the queue of {site} ({(t or {}).get('state')})")
    if jobs_dir and os.path.isdir(jobs_dir):
        import jobs
        for j in jobs.jobs(jobs_dir):
            if j.get("state") == "running" and (j.get("key") in hit or mv.key(j.get("key"))):
                blockers.append(f"{j['key']}: hub job {j['id']} ({j.get('name')}) is running")
    for t in ("progress", "stored"):
        for rid, key in db.execute(f"SELECT rowid, key FROM {t}"):
            k2 = keys.get(key) or mv.key(key)
            if k2:
                rows.setdefault(t, []).append((rid, dict(key=k2)))
    for rid, key, args in db.execute("SELECT id, key, args FROM intent"):
        k2 = keys.get(key) or mv.key(key)
        a2, n = walk(jload(args), mv.any)
        if k2 or n:
            rows.setdefault("intent", []).append((rid, dict(key=k2 or key, args=json.dumps(a2, ensure_ascii=False))))
    prefix = ws.plan_key("")
    for rid, k, v in db.execute("SELECT rowid, k, v FROM meta WHERE k GLOB ?", (prefix + "/*",)):
        path = mv.path(k[len(prefix):])
        original = F.unpack_plan(jload(v))
        plan, n = walk(original, mv.any)
        for old, step in zip(original.get("steps", []), plan.get("steps", [])):
            outputs.record(old["key"], old, step)
        if path and db.execute("SELECT 1 FROM meta WHERE k=?", (ws.plan_key(path),)).fetchone():
            blockers.append(f"a submitted plan for {path} already exists")
        if path or n:
            rows.setdefault("meta", []).append((rid, dict(k=ws.plan_key(path) if path else k, v=json.dumps(F.pack_plan(plan), ensure_ascii=False))))
    import db as D
    experiments = D.get_meta(db, F.PLAN) or {}
    for key, node in experiments.get("nodes", {}).items():
        for path in node.get("outputs") or ():
            outputs.add(key, path)
        if spec := node.get("spec"):
            # Use the task key as owner, so a queued copy and its frozen declaration are one owner.
            outputs.record(key, spec, spec)
        if mv.key(key) or walk(node, mv.any)[1]:
            blockers.append(f"{key}: its frozen experiment definition would change; update that plan explicitly before moving")
    outputs.check()
    for name, body in db.execute("SELECT name, body FROM relay"):
        b2, n = walk(jload(body), mv.key)
        if n:
            rows.setdefault("relay", []).append((name, dict(body=json.dumps(b2, ensure_ascii=False, separators=(",", ":")))))
    return dict(rows=rows, blockers=blockers, wss=sorted(wss))


ID = dict(task="key", relay="name", intent="id")


def write(db, rows):
    for t, rs in rows.items():
        col = ID.get(t, "rowid")
        for rid, vals in rs:
            db.execute(f"UPDATE {t} SET {', '.join(f'{c}=?' for c in vals)} WHERE {col}=?", (*vals.values(), rid))


def links(top, mv, apply):
    """Absolute symlinks under the dir top pointing under OLD -> [(link, new target)], re-pointed when apply; relative ones untouched."""
    out = []

    def go(d):
        try:
            it = os.scandir(d)
        except OSError:
            return
        with it:
            for e in it:
                if e.is_symlink():
                    t = os.readlink(e.path)
                    t2 = mv.path(t) if t.startswith("/") else None
                    if t2:
                        out.append((e.path, t2))
                        if apply:
                            C.atomic_link(t2, e.path)
                elif e.is_dir(follow_symlinks=False):
                    go(e.path)
    go(top)
    return out


def files(wss, mv, apply):
    """The workspaces' own records and links -> dict(linked=[files], links=[(link, target)], named=[(pipeline file, line)], missing)."""
    res = dict(linked=[], links=[], named=[], missing=[])
    seen = set()
    for o, d in wss:
        d = d if os.path.isdir(d) else o
        if not os.path.isdir(d):
            res["missing"].append(d)
            continue
        f = os.path.join(d, P.WS_LINKED)
        try:
            got = json.load(open(f))
        except (OSError, ValueError):
            got = None
        if isinstance(got, list):
            new, n = walk(got, mv.path)
            if n:
                res["linked"].append(f)
                if apply:
                    C.atomic_write(f, json.dumps(sorted(new)))
        try:
            text = open(os.path.join(d, P.WS_FILE), encoding="utf-8").read().splitlines()
        except OSError:
            text = []
        res["named"] += [(os.path.join(d, P.WS_FILE), i) for i, ln in enumerate(text, 1) if mv.old + "/" in ln or ln.rstrip().endswith(mv.old)]
        res["links"] += [x for x in links(d, mv, apply) if x[0] not in seen]
        seen.update(x[0] for x in res["links"])
    return res


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq self repath", description=__doc__.split("\n")[0])
    ap.add_argument("old", help="the dir the tree was at (absolute)")
    ap.add_argument("new", help="the dir it is at now (absolute)")
    ap.add_argument("--apply", action="store_true", help="change them (default: only list what would change)")
    a = ap.parse_args(argv)
    old, new = (os.path.normpath(x) for x in (a.old, a.new))
    if not (os.path.isabs(old) and os.path.isabs(new)) or "/" in (old, new) or old == new or new.startswith(old + "/"):
        ap.error("OLD and NEW: two different absolute dirs, not /, NEW not inside OLD")
    if a.apply and not os.path.isdir(new):
        ap.error(f"{new} is not a dir: move the tree first")
    import cfg
    import db as D
    cfg.use_config()
    mv = Mover(old, new)
    lock = None
    if a.apply:
        lock = C.flock(C.pass_lock_path(), wait=False)
        if lock is None:
            print("taskq self repath: a scheduling pass is running (stop taskq hub run, or wait for it to end); nothing changed",
                  file=sys.stderr)
            return P.EXIT["pass_busy"]
    db = D.connect(ro=not a.apply)
    if db is None:
        print(f"taskq self repath: no hub database at {D.path()} (run it on the hub)", file=sys.stderr)
        return P.EXIT["no_queue"]
    try:
        with D.tx(db) if a.apply else contextlib.nullcontext():
            p = plan(db, mv, cfg.state(P.JOBS))
            if p["blockers"]:
                print(f"taskq self repath: refused, nothing changed: resolve blockers under {old} before retrying:\n  "
                      + "\n  ".join(p["blockers"]), file=sys.stderr)
                return P.EXIT["refused"]
            if a.apply:
                write(db, p["rows"])
    finally:
        db.close()
    f = files(p["wss"], mv, a.apply)
    say = print
    say(f"taskq self repath {old} {new}: " + ("changed" if a.apply else "would change (nothing changed; add --apply)"))
    for t, rs in sorted(p["rows"].items()):
        say(f"  hub database {t}: {len(rs)} rows" + "".join(f"\n    {rid} -> {next(iter(v.values()))[:160]}" for rid, v in rs[:EXAMPLES]))
    say(f"  workspace link records ({P.WS_LINKED}): {len(f['linked'])}" + "".join(f"\n    {x}" for x in f["linked"][:EXAMPLES]))
    say(f"  links in workspaces re-pointed: {len(f['links'])}" + "".join(f"\n    {x} -> {t}" for x, t in f["links"][:EXAMPLES]))
    if not p["rows"] and not f["linked"] and not f["links"]:
        say("  nothing to change")
    if f["missing"]:
        say(f"  workspaces of the hub queue's tasks not found (not moved yet, or deleted): {len(f['missing'])}"
            + "".join(f"\n    {x}" for x in f["missing"][:EXAMPLES]))
    if f["named"]:
        say(f"  left as they are (edit them by hand): {len(f['named'])} lines of pipeline files name {old}"
            + "".join(f"\n    {x}:{i}" for x, i in f["named"][:EXAMPLES * 3]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

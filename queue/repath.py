"""taskq self repath OLD NEW [--apply]: after a dir tree on the hub's host moved from OLD to NEW (every OLD/x is now NEW/x), rewrite
the hub's own records that name paths under OLD; lists by default, --apply changes. What it rewrites, refuses and leaves:
queue/README.md "Moving a dir tree".
"""
import argparse
from collections import Counter
import contextlib
import json
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import common as C  # noqa: E402
import frozen as F  # noqa: E402
import proto as P  # noqa: E402
import qstore  # noqa: E402
import ws  # noqa: E402

EXAMPLES = 3
PENDING = P.REPATH_PENDING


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
            if k2 in out:
                raise ValueError(f"two entries would merge at {k2!r}")
            out[k2], n = x2, n + a + b
        return out, n
    return v, 0


def rewrite_definition(value, paths, identities):
    """Rewrite declared path/identity fields, never arbitrary labels, commands, recipe names or environment values."""
    if not isinstance(value, dict):
        return value, 0
    out, changed = dict(value), 0
    for name in ("ws", "out", "inputs", "extra", "also", "archive", "repo", "state"):
        if name in value:
            out[name], count = walk(value[name], paths)
            changed += count
    if isinstance(value.get("key"), str) and (key := identities(value["key"])):
        out["key"], changed = key, changed + 1
    for name in ("params", "fetch"):
        if name in value:
            out[name], count = rewrite_definition(value[name], paths, identities)
            changed += count
    return out, changed


def rewrite_ws_plan(plan, paths, identities):
    out = dict(plan)
    out["steps"], changed = [], 0
    for step in plan["steps"]:
        new, n = rewrite_definition(step, paths, identities)
        out["steps"].append(new)
        changed += n
    if "needs" in plan:
        try:
            out["needs"], n = walk(plan["needs"], paths)
        except ValueError as e:
            raise ValueError(f"workspace dependencies: {e}") from None
        changed += n
    return out, changed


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
            try:
                if os.path.realpath(target) != target:
                    raise ws.WsError(f"{target} resolves to {os.path.realpath(target)}; use the real workspace path")
                out = ws.validate_identity(target, self.data)
            except ws.WsError as e:
                self.blockers.append(str(e))
                return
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
    keys, identities = {}, {}
    task_rows = list(db.execute("SELECT key, params, spec, recipe, exp FROM task"))
    prefix = ws.plan_key("")
    plans = [(rid, k, F.unpack_plan(jload(raw))) for rid, k, raw in
             db.execute("SELECT rowid, k, v FROM meta WHERE k GLOB ?", (prefix + "/*",))]
    recipes = {key: recipe for key, _, _, recipe, _ in task_rows}
    for key in [k for k, recipe in recipes.items() if recipe == P.WS_RECIPE] + [
            step["key"] for _, _, plan in plans for step in plan.get("steps", ())]:
        if moved := mv.key(key):
            if key in recipes and recipes[key] != P.WS_RECIPE:
                blockers.append(f"{key}: queued owner does not match its frozen workspace identity")
            else:
                identities[key] = moved

    def paths(value):
        if value.startswith(P.ABS + "/"):
            if dest := mv.path(value[len(P.ABS):]):
                return f"{P.ABS}/{dest.lstrip('/')}"
        return mv.path(value)

    for key, params, spec, recipe, exp in task_rows:
        k2 = identities.get(key) if recipe == P.WS_RECIPE else None
        old = jload(params) or {}
        task = dict(key=key, recipe=recipe, exp=exp, params=old)
        submitted = F.unpack_task(task, jload(spec))
        identify = identities.get if recipe == P.WS_RECIPE else lambda value: None
        p2, a = rewrite_definition(old, paths, identify)
        s2, b = rewrite_definition(submitted, paths, identify)
        outputs.record(key, old if old.get("ws") else submitted or old, s2, p2)
        w = old.get("ws")
        if recipe == P.WS_RECIPE and isinstance(w, str):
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
    names = {P.safe(k): P.safe(v) for k, v in {**identities, **keys}.items()}
    import_names = {v for k, v in names.items() if k != v}
    orig = {P.safe(k): k for k in keys}
    for name, info in db.execute("SELECT name, info FROM claim"):
        if name in names or name in import_names:
            a = (jload(info) or {}) if info else {}
            blockers.append(f"{orig.get(name) or name.replace(P.SAFE, '/')}: claimed by {a.get('assigned') or a.get('worker') or '?'}")
    final_marks = set()
    for rid, kind, name in db.execute("SELECT rowid, kind, name FROM mark"):
        n2 = names.get(name)
        if not n2 and name in import_names:
            blockers.append(f"destination task mark {kind} for {name!r} is already occupied")
        final = (kind, n2 or name)
        if final in final_marks:
            blockers.append(f"marker collision: {kind} for {final[1]!r}")
        final_marks.add(final)
        if n2 and n2 != name:
            rows.setdefault("mark", []).append((rid, dict(name=n2)))
    for site, key, body in db.execute("SELECT site, key, body FROM placed"):
        if key in hit or key in identities or walk(jload(body), paths)[1]:
            blockers.append(f"{key}: its copy or inputs are on {site} (relay record)")
    for site, body in db.execute("SELECT name, body FROM site"):
        for key, t in ((jload(body) or {}).get("tasks") or {}).items():
            if key in hit or key in identities:
                blockers.append(f"{key}: in the queue of {site} ({(t or {}).get('state')})")
    if jobs_dir and os.path.isdir(jobs_dir):
        import jobs
        for j in jobs.jobs(jobs_dir):
            if j.get("state") == "running" and (j.get("key") in hit or j.get("key") in identities):
                blockers.append(f"{j['key']}: hub job {j['id']} ({j.get('name')}) is running")
    for t in ("progress", "stored"):
        for rid, key in db.execute(f"SELECT rowid, key FROM {t}"):
            k2 = keys.get(key) or identities.get(key)
            if k2 and k2 != key:
                rows.setdefault(t, []).append((rid, dict(key=k2)))
    for rid, key, args in db.execute("SELECT id, key, args FROM intent"):
        k2 = keys.get(key) or identities.get(key)
        a2, n = jload(args) or {}, 0
        for field in ("from", "to", "path", "ws"):
            if field in a2:
                a2[field], count = walk(a2[field], paths)
                n += count
        if k2 or n:
            rows.setdefault("intent", []).append((rid, dict(key=k2 or key, args=json.dumps(a2, ensure_ascii=False))))
    for rid, k, original in plans:
        path = mv.path(k[len(prefix):])
        plan, n = rewrite_ws_plan(original, paths, identities.get)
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
        if rewrite_definition(node.get("spec"), paths, identities.get)[1] or any(walk(node.get(field), paths)[1] for field in ("inputs", "outputs")):
            blockers.append(f"{key}: its frozen experiment definition would change; update that plan explicitly before moving")
    outputs.check()
    for name, body in db.execute("SELECT name, body FROM relay"):
        b2, n = walk(jload(body), identities.get)
        if n:
            rows.setdefault("relay", []).append((name, dict(body=json.dumps(b2, ensure_ascii=False, separators=(",", ":")))))
    return dict(rows=rows, blockers=blockers, wss=sorted(wss))


ID = dict(task="key", relay="name", intent="id")


def write(db, rows):
    for t, rs in rows.items():
        col = ID.get(t, "rowid")
        for rid, vals in rs:
            db.execute(f"UPDATE {t} SET {', '.join(f'{c}=?' for c in vals)} WHERE {col}=?", (*vals.values(), rid))


def links(top, mv):
    """Read planned absolute-link replacements; a failed directory read is not an empty directory."""
    out = []
    todo = [top]
    while todo:
        with os.scandir(todo.pop()) as entries:
            for entry in entries:
                if entry.is_symlink():
                    old = os.readlink(entry.path)
                    if target := mv.path(old):
                        out.append((entry.path, old, target))
                elif entry.is_dir(follow_symlinks=False):
                    todo.append(entry.path)
    return out


def read_linked(path):
    with open(path, encoding="utf-8") as f:
        value = json.load(f)
    if not isinstance(value, list) or any(not isinstance(x, str) for x in value):
        raise ValueError(f"{path}: expected a list of workspace paths")
    return value


def files(wss, mv, apply):
    """Plan every file change before committing; fall back to OLD only in previews."""
    res = dict(linked=[], links=[], named=[], missing=[])
    seen, scanned = set(), set()
    for old, new in wss:
        d = new if apply or os.path.isdir(new) else old
        if not os.path.isdir(d):
            if apply and old != new:
                raise FileNotFoundError(f"{new}: a queued workspace has not moved to its destination")
            if os.path.lexists(d):
                raise OSError(f"{d}: expected a readable workspace directory")
            res["missing"].append(d)
            continue
        if d in scanned:
            continue
        scanned.add(d)
        f = os.path.join(d, P.WS_LINKED)
        try:
            got = read_linked(f)
        except FileNotFoundError:
            if os.path.lexists(f):
                raise
        else:
            new_items, count = walk(got, mv.path)
            if count:
                res["linked"].append((f, got, sorted(new_items)))
        pipeline = os.path.join(d, P.WS_FILE)
        try:
            with open(pipeline, encoding="utf-8") as file:
                text = file.read().splitlines()
        except FileNotFoundError:
            if os.path.lexists(pipeline):
                raise
            text = []
        res["named"] += [(pipeline, i) for i, line in enumerate(text, 1) if mv.old + "/" in line or line.rstrip().endswith(mv.old)]
        res["links"] += [x for x in links(d, mv) if x[0] not in seen]
        seen.update(x[0] for x in res["links"])
    return res


def apply_files(plan):
    touched = set()
    for path, old, new in plan["linked"]:
        current = read_linked(path)
        if current != new:
            if current != old:
                raise OSError(f"{path}: changed since migration was planned")
            C.atomic_write(path, json.dumps(new))
        touched.add(os.path.dirname(path))
    for path, old, new in plan["links"]:
        current = os.readlink(path)
        if current != new:
            if current != old:
                raise OSError(f"{path}: changed since migration was planned")
            C.atomic_link(new, path)
        touched.add(os.path.dirname(path))
    C.fsync_paths(touched)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq self repath", description=__doc__.split("\n")[0], allow_abbrev=False)
    ap.add_argument("old", help="the dir the tree was at (absolute)")
    ap.add_argument("new", help="the dir it is at now (absolute)")
    ap.add_argument("--apply", action="store_true", help="change them (default: only list what would change)")
    a = ap.parse_args(argv)
    old, new = (os.path.normpath(x) for x in (a.old, a.new))
    if not (os.path.isabs(old) and os.path.isabs(new)) or "/" in (old, new) or old == new or new.startswith(old + "/"):
        ap.error("OLD and NEW: two different absolute dirs, not /, NEW not inside OLD")
    if os.path.realpath(new) != new:
        ap.error(f"NEW resolves to {os.path.realpath(new)}: use the real destination path")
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
        if lock is not None:
            lock.close()
        print(f"taskq self repath: no hub database at {D.path()} (run it on the hub)", file=sys.stderr)
        return P.EXIT["no_queue"]
    pending = planned_files = False
    try:
        with D.tx(db) if a.apply else contextlib.nullcontext():
            previous = D.get_meta(db, PENDING)
            if previous:
                if [old, new] != previous.get("move"):
                    raise OSError("finish the earlier recorded repath before starting a different move")
                p, f, pending = dict(rows={}), previous["files"], True
            else:
                p = plan(db, mv, cfg.state(P.JOBS))
                if p["blockers"]:
                    raise ValueError("resolve blockers before retrying:\n  " + "\n  ".join(p["blockers"]))
                f = files(p["wss"], mv, a.apply)
                if a.apply:
                    if f["linked"] or f["links"]:
                        D.set_meta(db, PENDING, dict(move=[old, new], files=f))
                        planned_files = True
                    write(db, p["rows"])
        pending = pending or planned_files
        if a.apply and pending:
            apply_files(f)
            with D.tx(db):
                db.execute("DELETE FROM meta WHERE k=?", (PENDING,))
        elif pending:
            print("a database migration has pending filesystem work; repeat this repath with --apply")
    except (OSError, ValueError, sqlite3.Error) as e:
        hint = "filesystem work is pending; repeat this repath with --apply" if pending else "nothing changed"
        print(f"taskq self repath: refused, {hint}: {e}", file=sys.stderr)
        return P.EXIT["refused"]
    finally:
        db.close()
        if lock is not None:
            lock.close()
    say = print
    say(f"taskq self repath {old} {new}: " + ("changed" if a.apply else "would change (nothing changed; add --apply)"))
    for t, rs in sorted(p["rows"].items()):
        say(f"  hub database {t}: {len(rs)} rows" + "".join(f"\n    {rid} -> {next(iter(v.values()))[:160]}" for rid, v in rs[:EXAMPLES]))
    say(f"  workspace link records ({P.WS_LINKED}): {len(f['linked'])}" + "".join(f"\n    {path}" for path, _, _ in f["linked"][:EXAMPLES]))
    say(f"  links in workspaces re-pointed: {len(f['links'])}" + "".join(f"\n    {path} -> {dst}" for path, _, dst in f["links"][:EXAMPLES]))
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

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
    """OLD -> NEW for the forms the hub keeps: an absolute path and a workspace step's key."""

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
    for name in ("ws", "out", "repo", "state"):
        if name in value:
            out[name], count = walk(value[name], paths)
            changed += count
    if isinstance(value.get("key"), str) and (key := identities(value["key"])):
        out["key"], changed = key, changed + 1
    if isinstance(value.get("mounted"), dict):
        mounts = []
        for m in value["mounted"]["mounts"]:
            src = paths(m["source"])
            changed += int(src is not None)
            mounts.append(dict(m, source=src or m["source"]))
        out["mounted"] = dict(value["mounted"], mounts=mounts)
    if "params" in value:
        out["params"], count = rewrite_definition(value["params"], paths, identities)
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
        """A queued or frozen spec. Each step has a private copy derived from its key."""
        root = old.get("ws") or (old.get("params") or {}).get("ws")
        target = self.mv.path(root)
        if target:
            if self.data is None:
                self.data = ws.store_data()
            try:
                if os.path.realpath(target) != target:
                    raise ws.WsError(f"{target} resolves to {os.path.realpath(target)}; use the real workspace path")
                ws.validate_identity(target, self.data)
            except ws.WsError as e:
                self.blockers.append(str(e))
                return
            out = ws.mounted_copy((spec or params)["key"])
            self.changed[root] = out
            for item in (params, spec, (spec or {}).get("params")):
                if item is not None and "out" in item:
                    item["out"] = out
        current = spec or params or {}
        if current.get("out"):
            self.add(root or key, current["out"])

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
    rows, blockers, wss = {}, [], set()
    outputs = OutputPaths(mv, blockers)
    task_rows = list(db.execute("SELECT key, params, spec FROM task"))
    prefix = ws.plan_key("")
    plans = [(rid, k, F.unpack_plan(jload(raw))) for rid, k, raw in
             db.execute("SELECT rowid, k, v FROM meta WHERE k GLOB ?", (prefix + "/*",))]
    queued = {key for key, _, _ in task_rows}
    known = queued | {step["key"] for _, _, plan in plans for step in plan["steps"]}
    identities = {key: moved for key in known if (moved := mv.key(key))}
    affected = set(identities)
    paths = mv.path

    for key, params, spec in task_rows:
        k2 = identities.get(key)
        old = jload(params) or {}
        task = dict(key=key, recipe=P.WS_RECIPE, exp=None, params=old)
        submitted = F.unpack_task(task, jload(spec))
        p2, a = rewrite_definition(old, paths, identities.get)
        s2, b = rewrite_definition(submitted, paths, identities.get)
        outputs.record(key, old if old.get("ws") else submitted or old, s2, p2)
        w = old.get("ws")
        if isinstance(w, str):
            wss.add((w, mv.path(w) or w))
        if k2 or a or b:
            affected.add(key)
            rows.setdefault("task", []).append((key, dict(key=k2 or key, params=json.dumps(p2, ensure_ascii=False, sort_keys=True),
                                                         spec=None if spec is None else F.task_json(dict(task, key=k2 or key, params=p2, spec=s2)))))
    final_keys = [identities.get(k, k) for k in queued]
    counts = Counter(final_keys)
    raw_collisions = sorted(k for k, count in counts.items() if count > 1)
    if raw_collisions:
        blockers.append(f"the hub queue has these keys already: {', '.join(raw_collisions[:EXAMPLES])}")
    for message in sorted(set(qstore.collisions(final_keys, ()).values())):
        blockers.append(f"task name collision: {message}")
    destinations = set(identities.values())
    for key, info in db.execute("SELECT key, info FROM claim"):
        if key in affected or key in destinations:
            a = (jload(info) or {}) if info else {}
            blockers.append(f"{key}: claimed by {a.get('assigned') or a.get('worker') or '?'}")
    final_marks = set()
    for rid, kind, key in db.execute("SELECT rowid, kind, key FROM mark"):
        k2 = identities.get(key)
        if not k2 and key in destinations:
            blockers.append(f"destination task mark {kind} for {key!r} is already occupied")
        final = (kind, k2 or key)
        if final in final_marks:
            blockers.append(f"marker collision: {kind} for {final[1]!r}")
        final_marks.add(final)
        if k2:
            rows.setdefault("mark", []).append((rid, dict(key=k2)))
    for site, key, body in db.execute("SELECT site, key, body FROM placed"):
        if key in affected or walk(jload(body), paths)[1]:
            blockers.append(f"{key}: its copy or inputs are on {site} (relay record)")
    for site, body in db.execute("SELECT name, body FROM site"):
        for key, t in ((jload(body) or {}).get("tasks") or {}).items():
            if key in affected:
                blockers.append(f"{key}: in the queue of {site} ({(t or {}).get('state')})")
    if jobs_dir and os.path.isdir(jobs_dir):
        import jobs
        for j in jobs.jobs(jobs_dir):
            if j.get("state") == "running" and j.get("key") in affected:
                blockers.append(f"{j['key']}: hub job {j['id']} ({j.get('name')}) is running")
    for rid, key in db.execute("SELECT rowid, key FROM progress"):
        if k2 := identities.get(key):
            rows.setdefault("progress", []).append((rid, dict(key=k2)))
    for rid, key, args in db.execute("SELECT id, key, args FROM intent"):
        k2 = identities.get(key)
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


def files(wss, mv, apply):
    """Plan every file change before committing; fall back to OLD only in previews."""
    res = dict(links=[], named=[], missing=[])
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
    for path, old, new in plan["links"]:
        current = os.readlink(path)
        if current != new:
            if current != old:
                raise OSError(f"{path}: changed since migration was planned")
            C.atomic_link(new, path, expected=old)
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
                    if f["links"]:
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
    say(f"  links in workspaces re-pointed: {len(f['links'])}" + "".join(f"\n    {path} -> {dst}" for path, _, dst in f["links"][:EXAMPLES]))
    if not p["rows"] and not f["links"]:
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

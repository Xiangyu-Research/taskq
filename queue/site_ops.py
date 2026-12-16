#!/usr/bin/env python3
"""Operations run on an executor or the store: the hub calls them through relay_remote.op, running the bundle in that
machine's root (local machines too). Root R is TASKQ_ROOT; store operations also get the data dir (data). Operations import
only what they need, and progress goes to stderr.

    python3 site_ops.py <op>    args are one JSON object on stdin; the result is one line starting with proto.JSON_MARK;
                                on failure: non-zero exit, error on stderr. Operations: status, states, have, place, ws_links,
                                list, drop, gc, env_mark, env_states, done, probe, rm, export, pull, sent, ws_patch, collect, facts, archive,
                                backup, push
"""
import base64
import fnmatch
import glob
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import common as C  # noqa: E402

class Bad(Exception):
    """Bad arguments or state: report to the hub instead of treating it as unreachable."""


def root():
    r = os.environ.get("TASKQ_ROOT")
    if not r:
        raise Bad("TASKQ_ROOT is not set")
    return os.path.realpath(os.path.expanduser(r))


def sub(R, k):
    return os.path.join(R, proto.ROOT[k])


def rel_ok(r, depth=1):
    """A path relative to the data dir and inside it (common.rel_under), at least depth levels -> normalised."""
    n = C.rel_under(r, depth)
    if n is None:
        raise Bad(f"bad path: {r}")
    return n


def done_missing(D, out, done):
    """proto.done_missing for files under data dir D / out (done: proto.done_items form)."""
    return proto.done_missing(done, lambda a: C.exists(os.path.join(D, out, a)))


def lock(R):
    return C.flock(os.path.join(R, proto.ROOT["data_lock"]))


# ---------------- inputs ----------------
def absent(D, files):
    """files [[relative path, bytes, mtime ns]] → the relative paths not present under data dir D as a regular file (not a
    link) with that size and mtime (stat only)."""
    out = []
    for rel, size, mtime in files:
        try:
            x = os.lstat(os.path.join(D, rel_ok(rel)))
        except OSError:
            out.append(rel)
            continue
        if not stat.S_ISREG(x.st_mode) or x.st_size != size or x.st_mtime_ns // proto.MTIME_RES != mtime // proto.MTIME_RES:
            out.append(rel)
    return out


def op_have(A):
    """files [[relative path, bytes, mtime ns]] → the ones not there yet (absent)."""
    return absent(sub(root(), "data"), A["files"])


def op_place(A):
    """texts {relative path: base64}, files [[relative path, bytes, mtime ns]]: under the lock write the texts (temp file and
    rename), then check every file is there (absent) → dict(missing=[relative paths])."""
    R = root()
    D = sub(R, "data")
    L = lock(R)
    try:
        for rel, b in A["texts"].items():
            C.atomic_write(os.path.join(D, rel_ok(rel)), base64.b64decode(b))
        return dict(missing=absent(D, A["files"]))
    finally:
        L.close()


def op_ws_links(A):
    """out: a workspace step's copy; links [[link in the copy, target]] (relative to the data dir; target inside the copy or external):
    under the lock make each link (relative, temp link then rename) whose target is there → dict(missing=[targets not there])."""
    R = root()
    D = sub(R, "data")
    out = rel_ok(A["out"], 2)
    L = lock(R)
    try:
        miss = []
        for rel, to in A["links"]:
            r, t = rel_ok(rel), rel_ok(to, 2)
            if not C.under(r, out) or r == out or C.under(r, t) or C.under(t, os.path.join(out, proto.WS_DIR)):
                raise Bad(f"link {r} -> {t}: invalid link or target for the copy {out}")
            p = os.path.join(D, r)
            if not os.path.exists(os.path.join(D, t)):
                miss.append(t)
            elif os.path.isdir(p) and not os.path.islink(p):
                raise Bad(f"{r} is a dir over there, it cannot become a link")
            else:
                C.atomic_link(os.path.relpath(os.path.join(D, t), os.path.dirname(p)), p)
        return dict(missing=miss)
    finally:
        L.close()


# ---------------- fetch ----------------
def op_list(A):
    """out: the main dir; outs: dirs to fetch (out and the rest); done; exclude: file names not to fetch; extra: files in out's
    parent to fetch too; key: part logs; inputs: this task's input files (relative paths, recorded at stage time).
    → dict(done, missing, items=[[relative path, size, mtime ns]], links=[[relative path, target relative to the data dir]], bad=[relative path]).
    Every symlink in the outputs becomes the logical path it points at (relative to the data dir): a target inside the data dir
    (by path or real path) by path; a target elsewhere ending in one of this task's inputs (a link made through another view of
    the inputs, such as a node-local copy) as that input; anything else → bad."""
    R = root()
    D = sub(R, "data")
    Dr = os.path.realpath(D)
    os.stat(D)
    outs = [rel_ok(o) for o in A["outs"]]
    ins = sorted({rel_ok(r) for r in A.get("inputs") or []}, key=len, reverse=True)
    items, links, bad = [], [], []

    def add(p, x=None):
        x = x or os.lstat(p)
        items.append([os.path.relpath(p, D), x.st_size, x.st_mtime_ns])

    def link(p):
        t = os.readlink(p)
        a = os.path.normpath(t if t.startswith("/") else os.path.join(os.path.dirname(p), t))
        rel = os.path.relpath(p, D)
        for base in (D, Dr):
            if a.startswith(base + "/"):
                links.append([rel, os.path.relpath(a, base)])
                return
        to = next((r for r in ins if a.endswith("/" + r)), None)
        (links.append([rel, to]) if to else bad.append(rel))

    for o in outs:
        top = os.path.join(D, o)
        if not C.exists(top):
            continue
        for p, st in C.walk_files(top):
            f = os.path.basename(p)
            # A workspace omission means "delete on the store". Its .tmp files are ordinary user files.
            if not A.get("workspace") and (f.endswith(proto.TMP) or any(fnmatch.fnmatch(f, x) for x in A["exclude"])):
                continue
            if stat.S_ISLNK(st.st_mode):
                link(p)
            elif stat.S_ISREG(st.st_mode):
                add(p, st)
            elif A.get("workspace"):
                raise Bad(f"{p} is not a regular file or link")
    for x in A["extra"]:
        for p in glob.glob(os.path.join(os.path.dirname(os.path.join(D, outs[0])), x)):
            if os.path.isfile(p) and not os.path.islink(p):
                add(p)
    sk = proto.safe(A["key"])
    for p in glob.glob(os.path.join(D, proto.TASK_LOGS, glob.escape(sk + proto.SAFE) + "*")):
        if proto.is_part_log(os.path.basename(p), sk):
            add(p)
    miss = done_missing(D, outs[0], A["done"])
    res = dict(done=not miss, missing=miss, items=items, links=links, bad=bad)
    if A.get("workspace"):
        res["workspace"] = True
    return res


def remove(D, rel):
    """Remove D/rel (a file, link or dir; at least two levels; never through a link out of D) and then its empty parents →
    bytes freed (regular files with no other link), or None when it was not there."""
    p = os.path.join(D, rel_ok(rel, 2))
    if not os.path.lexists(p):
        return None
    if not C.inside(os.path.dirname(p), D):
        raise Bad(f"{rel} is reached through a link out of the data dir")
    freed = 0
    if os.path.isdir(p) and not os.path.islink(p):
        for dp, dns, fns in os.walk(p, topdown=False):
            for f in fns + [n for n in dns if os.path.islink(os.path.join(dp, n))]:
                q = os.path.join(dp, f)
                x = os.lstat(q)
                os.remove(q)
                freed += x.st_blocks * 512 if stat.S_ISREG(x.st_mode) and x.st_nlink == 1 else 0
            for n in dns:
                q = os.path.join(dp, n)
                if os.path.isdir(q) and not os.path.islink(q):
                    os.rmdir(q)
        os.rmdir(p)
    else:
        x = os.lstat(p)
        os.remove(p)
        freed = x.st_blocks * 512 if stat.S_ISREG(x.st_mode) and x.st_nlink == 1 else 0
    d = os.path.dirname(p)
    while len(os.path.relpath(d, D).split("/")) >= 2:
        try:
            os.rmdir(d)
        except OSError:
            break
        d = os.path.dirname(d)
    return freed


def op_drop(A):
    """paths: paths to remove (relative to the data dir, at least two levels); remove empty parents too. logs: prefix of part
    log names (safe key)."""
    D = sub(root(), "data")
    n = 0
    for rel in A["paths"]:
        try:
            if remove(D, rel) is not None:
                n += 1
        except Bad:
            continue
    for p in glob.glob(os.path.join(D, proto.TASK_LOGS, glob.escape(A["logs"] + proto.SAFE) + "*")):
        if proto.is_part_log(os.path.basename(p), A["logs"]):
            os.remove(p)
    return n


# ---------------- status ----------------
def versioned(args, inp=None):
    """A versioned command in the same bundle (taskq.py status --json, spec.py collect --json) → its result without version."""
    p = subprocess.run([sys.executable, os.path.join(HERE, args[0])] + args[1:], input=inp, capture_output=True, text=True)
    r = C.json_in(p.stdout) if p.returncode == 0 else None
    if not isinstance(r, dict) or not isinstance(r.get("version"), int):
        raise Bad("%s: %s %s" % (" ".join(args), p.returncode, (p.stderr or p.stdout).strip()[-300:]))
    r.pop("version")
    return r


def local_status():
    return versioned(["taskq.py", "status", "--json"])


def op_states(A):
    return {t["key"]: t["state"] for t in local_status()["tasks"]}


def env_states(R, A):
    """{env: dict(active, ok, failed, building)}: the marker files of the envs A names (A: env_root, envs)."""
    ed = sub(R, "envs_ok")
    st = {}
    er = os.path.expanduser(A.get("env_root") or sub(R, "envs"))
    for n in A.get("envs") or []:
        d = st[n] = dict(active=os.path.exists(os.path.join(er, n, proto.ENV_ACTIVATE)))
        for x in ("ok", "failed", "building"):
            try:
                d[x] = open(os.path.join(ed, n + proto.ENV_MARK[x])).readline().strip()
            except OSError:
                d[x] = ""
    return st


def op_env_states(A):
    """A: env_root, envs → dict(envs_st: env_states, now)."""
    return dict(envs_st=env_states(root(), A), now=int(time.time()))


def executor_type(t):
    """Executor type t's module (sites/executors.py; it reads config and plugins, so only status loads it)."""
    if core_path("sites") not in sys.path:
        sys.path.insert(0, core_path("sites"))
    import executors
    return executors.get(t)


def outputs_used(data, specs):
    """Bytes written per task, counting a hard link only once across tasks. Walk only queued output dirs."""
    seen, used = set(), {}
    for s in specs:
        if not s.get("out"):
            continue
        try:
            p = os.path.join(data, rel_ok(s["out"]))
        except Bad:
            continue
        if not os.path.islink(p):
            used[s["key"]] = C.du([p], seen=seen)[0]
    return used


def op_status(A):
    """A: sched (the executor type), its status_args, env_root, envs."""
    R = root()
    st = local_status()
    sp = [{k: t["spec"].get(k) for k in proto.COLLECT_FIELDS} for t in st["tasks"] if t.get("spec")]
    col = versioned(["spec.py", "collect", "--json"], json.dumps(dict(specs=sp, root=sub(R, "data"), wait=None)))
    try:
        raw = executor_type(A.get("sched")).read_status(A)
    except Exception:
        raw = None
    envs_st = env_states(R, A)
    free = shutil.disk_usage(R).free
    out_used = outputs_used(sub(R, "data"), sp)
    return dict(taskq=st, tasks=col.get("tasks"), seglogs=col.get("seglogs") or [], sched_raw=raw, free=free, dev=os.stat(R).st_dev,
                envs_st=envs_st, now=int(time.time()), out_used=sum(out_used.values()), out_by_task=out_used,
                envs_ok={n: d["ok"] for n, d in envs_st.items() if d["ok"] and d["active"] and not d["building"]},
                bundle=os.path.basename(os.path.realpath(sub(R, "current"))))


# ---------------- cleanup ----------------
def op_gc(A):
    """soft_gb; free (bytes, measured when absent); cold: input paths no staged task uses, oldest first. Under the lock remove
    them in that order while free space is below soft_gb → dict(freed, removed (also ones already gone), free)."""
    R = root()
    D = sub(R, "data")
    soft = int(A["soft_gb"] * 1e9)
    free0 = A["free"] if A.get("free") is not None else shutil.disk_usage(R).free
    out = dict(freed=0, removed=[], free=free0)
    L = lock(R)
    try:
        for rel in A["cold"]:
            if free0 + out["freed"] >= soft:
                break
            try:
                n = remove(D, rel)
            except Bad as e:
                print(f"gc: not removing {rel}: {e}", file=sys.stderr)
                continue
            out["freed"] += n or 0
            out["removed"].append(rel)
    finally:
        L.close()
    out["free"] = free0 + out["freed"]
    return out


# ---------------- env ----------------
def op_env_mark(A):
    """Before building an env: mode=reserve checks free space on env_root's disk against need (bytes); enough → write <env>.building, not enough → .failed. mode=clear removes the .building written this
    time. sd: marker dir."""
    E, SD, n = os.path.expanduser(A["env_root"]), os.path.expanduser(A["sd"]), A["env"]
    os.makedirs(SD, exist_ok=True)
    if A["mode"] == "clear":
        p = os.path.join(SD, n + proto.ENV_MARK["building"])
        try:
            if open(p).read().split()[0] == A["hash"]:
                os.remove(p)
        except (OSError, IndexError):
            pass
        return dict(ok=True)
    p = E
    while not os.path.isdir(p):
        p = os.path.dirname(p)
    free = shutil.disk_usage(p).free
    now = int(time.time())
    ok = free >= A["need"]
    with open(os.path.join(SD, n + proto.ENV_MARK["building" if ok else "failed"]), "w") as f:
        f.write((proto.ENV_BUILDING_FMT % (A["hash"], now) if ok else proto.ENV_NOSPACE_FMT % (A["hash"], now, A["need"], free)) + "\n")
    return dict(ok=ok, free=free, need=A["need"])


# ---------------- store data dir ----------------
def store_dir(A):
    return os.path.realpath(os.path.expanduser(A["data"]))


def op_done(A):
    """items {name: dict(out, done[, ws])} → {name: missing done items} ([] = done). A workspace step (ws) is judged in its workspace
    dir, not at out (where its copy sits on executors)."""
    D = store_dir(A)
    return {k: done_missing(D, v["ws"] if v.get("ws") else rel_ok(v["out"]), v["done"]) for k, v in A["items"].items()}


def matches(D, pat):
    """A glob relative to the data dir → matching paths (a dir counts as everything under it)."""
    return glob.glob(os.path.join(D, rel_ok(pat)), recursive=True)


def newest(paths):
    t = None
    for top in paths:
        for dp, _, fs in (os.walk(top) if os.path.isdir(top) else [(os.path.dirname(top), [], [os.path.basename(top)])]):
            for f in fs:
                try:
                    m = os.stat(os.path.join(dp, f)).st_mtime
                except OSError:
                    continue
                t = m if t is None or m > t else t
    return t


def op_probe(A):
    """pats: globs (relative to the data dir); size: whether to measure size (how much to transfer: symlinks count their
    target, hard links once) → {glob: dict(n=matches, newest=latest mtime or None, size=bytes or None)}."""
    D = store_dir(A)
    res = {}
    for pat in A["pats"]:
        got = matches(D, pat)
        res[pat] = dict(n=len(got), newest=newest(got), size=C.du(got, follow=True)[0] if A.get("size") else None)
    return res


def op_rm(A):
    """pats: globs of files to delete (relative to the data dir; write dir/** for everything under a dir) → dict(n=files removed,
    bytes=freed, dirs=matched directories left because they still hold something). Removes files and links only, never a directory
    with something in it and nothing outside the data dir; a matched directory that is empty afterwards goes too."""
    D = store_dir(A)
    n, freed, dirs = 0, 0, set()
    for pat in A["pats"]:
        for p in matches(D, pat):
            if not C.inside(p, D) or os.path.realpath(p) == D:
                continue
            if os.path.isdir(p) and not os.path.islink(p):
                dirs.add(os.path.normpath(p))
                continue
            x = os.lstat(p)
            freed += x.st_blocks * 512 if stat.S_ISREG(x.st_mode) and x.st_nlink == 1 else 0
            os.remove(p)
            n += 1
    left = 0
    for d in sorted(dirs, key=len, reverse=True):  # deepest first, so a dir whose subdirs all went goes too
        try:
            os.rmdir(d)
        except OSError:
            left += 1
    return dict(n=n, bytes=freed, dirs=left)


# ---------------- machines with files to send (store data, hub wheelhouse): push to executors, fetch, archive ----------------
def core_path(*parts):
    return os.path.join(os.path.dirname(HERE), *parts)


def mods():
    """Scheduler modules needed only for transfers and spec resolution (names, spec, mtab, tunnel; they read config and
    plugins): import lazily so executor operations do not need them."""
    for d in ("sites", "sync"):
        if core_path(d) not in sys.path:
            sys.path.insert(0, core_path(d))
    import mtab
    import names
    import spec
    import tunnel
    return mtab, names, spec, tunnel


def task_call(f, *a, **kw):
    """Errors from specs and plugins (RelayError, SpecError) → Bad: the hub gets the reason."""
    _, N, S, _ = mods()
    try:
        return f(*a, **kw)
    except (N.RelayError, S.SpecError) as e:
        raise Bad(str(e)) from None


def reach(name):
    """From this machine to executor name: → its root. Machines with ssh=None all live on the hub machine and see each other
    as local (tunnel.local)."""
    M = mods()[0]
    m, me = M.machine(name), M.whoami()
    if name != me and m["ssh"] is None and (me is None or M.machine(me)["ssh"] is not None):
        raise Bad(f"{name} is on the hub machine (ssh is None); {me} cannot reach it")
    return m["root"].rstrip("/")


def op_export(A):
    """spec: a resolved spec → what sending this task needs (sites/names.py export, on the store data dir):
    dict(params, views, outs, cleanup, texts={relative path: base64}, files=[[relative path, bytes, mtime ns, real path on the store]],
    links=[[link in a workspace copy, its target, real path on the store]])."""
    N = mods()[1]
    D = store_dir(A)
    ex = task_call(N.export, A["spec"], D)
    files = []
    for rel, p in ex["files"]:
        x = os.stat(p)
        files.append([rel, x.st_size, x.st_mtime_ns, p])
    texts = {k: base64.b64encode(v if isinstance(v, bytes) else v.encode()).decode() for k, v in ex["texts"].items()}
    return dict(params=ex["params"], views=ex["views"], outs=ex["outs"], cleanup=ex["cleanup"], texts=texts, files=files,
                links=ex.get("links") or [])


def op_push(A):
    """to: executor; files [[relative path, path here]]; into: "data" or "pkgs" → put each file at that relative path under the
    executor's R/<into> (tunnel.push: a file already there with the same size and mtime is skipped; same host: hard link when
    possible, unless copy: a workspace copy, whose step may change its files in place) → relative paths not transferred."""
    T = mods()[3]
    R = root()
    troot = reach(A["to"])
    if A["into"] not in ("data", "pkgs"):
        raise Bad(f"cannot push into {A['into']}")
    os.makedirs(sub(R, "tmp"), exist_ok=True)
    tmp = tempfile.mkdtemp(prefix="push_", dir=sub(R, "tmp"))
    try:
        rels = []
        for rel, p in A["files"]:
            r = rel_ok(rel)
            q = os.path.join(tmp, r)
            os.makedirs(os.path.dirname(q), exist_ok=True)
            os.symlink(os.path.realpath(p), q)
            rels.append(r)
        return T.push(A["to"], tmp, f"{troot}/{proto.ROOT[A['into']]}", sorted(rels), link=not A.get("copy"))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def place(src, D, written, sp, links=()):
    """Move verified results (under src, same relative paths as the data dir) into data dir D, markers last: regular files →
    files matching fetch.extra in out's parent (keep existing ones) → output symlinks (links [(relative path, target relative
    to the data dir)], written as relative links) → flush them and their dirs to disk → MANIFEST.json → done markers (in
    reverse done order, first item last) → flush the markers' dirs. After a power cut a marker never points at missing data."""
    S = mods()[2]
    o = S.outputs(sp)
    rout = o["outs"][0]
    par = os.path.dirname(rout)
    rank = {f"{rout}/{alt}": n for n, item in enumerate(o["done"]) for alt in item}
    done = sorted((w for w in written if w in rank), key=lambda w: -rank[w])
    parent = [w for w in written if w not in rank and os.path.dirname(w) == par
              and any(fnmatch.fnmatch(os.path.basename(w), x) for x in o["extra"])]
    man = [w for w in written if w == f"{rout}/{proto.MANIFEST}" and w not in rank]
    first = [w for w in written if w not in rank and w not in parent and w not in man]

    def mv(w):
        p = os.path.join(D, w)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        os.replace(os.path.join(src, w), p)

    def dirs(rels):  # every dir from D down to each path's dir: new dirs' entries live in their parents
        out = {D}
        for r in rels:
            d = os.path.dirname(r)
            while d:
                out.add(os.path.join(D, d))
                d = os.path.dirname(d)
        return sorted(out)
    moved = list(first)
    for w in first:
        mv(w)
    for w in parent:
        if not os.path.exists(os.path.join(D, w)):
            mv(w)
            moved.append(w)
    for rel, to in links:
        p = os.path.join(D, rel)
        C.atomic_link(os.path.relpath(os.path.join(D, to), os.path.dirname(p)), p)
    C.fsync_paths([os.path.join(D, w) for w in moved] + dirs(moved + [r for r, _ in links] + man + done))
    for w in man + done:
        mv(w)
    C.fsync_paths(dirs(man + done))


def op_pull(A):
    """frm: executor; spec; items [[relative path, bytes, mtime ns]], links [[relative path, target relative to the data dir]]:
    outputs listed by list over there → fetch into .relay_in/<safe key> under the store data dir (skip files from a previous
    partial fetch with matching size and mtime), verify against the spec (names.import_), then place them in the data dir
    (place, markers last) → dict(files, links). The listing comes from the executor: a path that is not one of this task's
    results (spec.owns; links only inside the output dirs) stops the fetch before anything is written."""
    _, N, S, T = mods()
    D = store_dir(A)
    sp = A["spec"]
    if sp.get("ws"):
        return pull_ws(A, D, sp, S, T)
    o = S.outputs(sp)
    links = [(rel_ok(r), rel_ok(t)) for r, t in A["links"]]
    off = [r for r, _ in links if not any(C.under(r, x) for x in o["outs"])]
    if off:
        raise Bad(f"links for {sp['key']} are not inside the output dirs: {off[:3]}")
    off = [i[0] for i in A["items"] if not S.owns(o, rel_ok(i[0]))]
    if off:
        raise Bad(f"files listed for {sp['key']} are not its results: {off[:3]}")
    troot = reach(A["frm"])
    inbox = os.path.join(D, proto.RELAY_INBOX, proto.safe(sp["key"]))
    out = inbox + ".real"
    shutil.rmtree(out, ignore_errors=True)
    want = reuse(inbox, {i[0]: list(i[1:]) for i in A["items"]})
    todo = [(r, *v) for r, v in want.items()]
    bad = T.pull(A["frm"], f"{troot}/{proto.ROOT['data']}", inbox, todo) if todo else []
    if bad:
        raise Bad(f"{len(bad)} files were not fetched ({bad[:3]})")
    os.makedirs(inbox, exist_ok=True)
    written = task_call(N.import_, sp, inbox, out, D, links=[r for r, _ in links])
    place(out, D, written, sp, links)
    for d in (inbox, out):
        shutil.rmtree(d, ignore_errors=True)
    return dict(files=len(written), links=len(links))


def reuse(inbox, want):
    """Files in inbox (a previous partial fetch) that are in want {rel: [size, mtime ns]} with that size and mtime stay, the rest go;
    → want without the ones that stay."""
    want = dict(want)
    for dp, _, fs in os.walk(inbox):
        for f in fs:
            p = os.path.join(dp, f)
            x = os.lstat(p)
            rel = os.path.relpath(p, inbox)
            if (rel in want and stat.S_ISREG(x.st_mode) and x.st_size == want[rel][0]
                    and x.st_mtime_ns // proto.MTIME_RES == want[rel][1] // proto.MTIME_RES):
                want.pop(rel)
            else:
                os.remove(p)
    return want


def pull_ws(A, D, sp, S, T):
    """pull for a workspace step (queue/ws.py): the copy's listing over there (items and links under out) is merged into the workspace
    dir against what was sent (ws_merge.plan): the files needed land in its proto.WS_IN first, then move into place; part logs go to
    the store's part log dir and the workspace's proto.WS_LOGS; the done markers come last → dict(files, links, deleted, conflicts).
    Links sent with the copy (sent's links) stay as they are; a file or dir in their place over there, or anything that would be
    written or deleted through a link in the workspace dir, stops the merge before anything is written."""
    import ws_merge as W
    ws, out, frm = sp["ws"], rel_ok(sp["out"], 2), A["frm"]
    sent = W.read_sent(ws)
    if sent is None:
        raise Bad(f"{sp['key']}: no {proto.WS_SENT} in {ws} (what its copy was sent with), cannot merge it back")
    if sent["to"] != frm or sent["step"] != sp["params"]["step"]:
        raise Bad(f"{sp['key']}: {proto.WS_SENT} in {ws} belongs to another step or executor")
    o = S.outputs(sp)
    sl = {r for r, _ in sent.get("links") or []}
    dev, logs, off = {}, {}, []
    for rel, size, mtime in A["items"]:
        r = rel_ok(rel)
        if C.under(r, out) and r != out:
            if not W.own(os.path.relpath(r, out)):
                dev[os.path.relpath(r, out)] = [size, mtime]
        elif o["logs"] and r.startswith(o["logs"]) and proto.SAFE not in r[len(o["logs"]):]:
            logs[os.path.basename(r)] = [size, mtime]
        else:
            off.append(rel)
    if off:
        raise Bad(f"files listed for {sp['key']} are not in its workspace copy: {off[:3]}")
    for rel, t in A["links"]:
        r, t = rel_ok(rel), rel_ok(t)
        if C.under(r, out) and r != out and os.path.relpath(r, out) in sl:
            continue
        if not C.under(r, out) or r == out or not C.under(t, out):
            raise Bad(f"{sp['key']}: link {rel} in the workspace copy points outside it ({t}); only links within the copy come back")
        if C.under(r, t) or C.under(t, os.path.join(out, proto.WS_DIR)):
            raise Bad(f"{sp['key']}: invalid internal link {r} -> {t}")
        if not W.own(os.path.relpath(r, out)):
            dev[os.path.relpath(r, out)] = os.path.relpath(t, out)
    listed = {os.path.relpath(rel_ok(i[0]), out) for i in A["items"]}
    miss = proto.done_missing(o["done"], lambda a: os.path.normpath(a) in listed)
    if miss:
        raise Bad(f"{sp['key']}: the workspace copy over there has no done marker {miss}")
    odd = sorted(r for r in dev if any(C.under(r, x) for x in sl))
    if odd:
        raise Bad(f"{sp['key']}: {odd[0]} came back where a link was sent; a step must not replace a linked file or dir")
    have = {x[0]: list(x[1:]) for x in sent.get("files") or []}
    rels = set(dev) | set(have)
    local = {r: W.entry(os.path.join(ws, r), ws) for r in rels}
    p = W.plan(have, dev, local)
    via = next(((r, v) for r in p["take"] + p["both"] + p["gone"] for v in [W.via_link(ws, r)] if v), None)
    if via:
        raise Bad(f"{sp['key']}: {via[0]} would be written or deleted through the link {via[1]} in {ws}; replace that link by a dir, then retry")
    need = {r: dev[r] for r in p["take"] if not isinstance(dev[r], str)}
    for r in p["both"]:
        side = W.beside(r, frm)
        local[side] = W.entry(os.path.join(ws, side), ws)
        if local[side] is None and not isinstance(dev[r], str):
            need[r] = dev[r]
    inbox = os.path.join(ws, proto.WS_IN)
    logd = os.path.join(ws, proto.WS_LOGS)
    troot = reach(frm)
    todo = [(r, *v) for r, v in reuse(inbox, need).items()]
    bad = T.pull(frm, f"{troot}/{proto.ROOT['data']}/{out}", inbox, todo) if todo else []
    bad += T.pull(frm, f"{troot}/{proto.ROOT['data']}/{proto.TASK_LOGS}", logd, [(n, *v) for n, v in logs.items()]) if logs else []
    if bad:
        raise Bad(f"{len(bad)} files were not fetched ({bad[:3]})")
    with lock(root()):
        if W.read_sent(ws) != sent:
            raise Bad(f"{sp['key']}: {proto.WS_SENT} changed while fetching; retry the merge")
        try:
            W.apply(ws, inbox, p, dev, frm, local, logs=[os.path.join(logd, n) for n in sorted(logs)],
                    log_dirs=[os.path.join(D, proto.TASK_LOGS), logd], done=[item[0] for item in o["done"]])
        except W.Unsent as e:
            raise Bad(str(e)) from None
    return dict(files=sum(1 for r in p["take"] if not isinstance(dev[r], str)), links=sum(1 for r in p["take"] if isinstance(dev[r], str)),
                deleted=p["gone"], conflicts=[[r, W.beside(r, frm)] for r in p["both"]])


def op_sent(A):
    """ws, step, to, files [[rel to ws, size, mtime ns]], links [[rel to ws, target rel to the data dir over there]]: record in the workspace dir what its copy was sent with (proto.WS_SENT)."""
    import ws_merge as W
    if not os.path.isdir(A["ws"]):
        raise Bad(f"no workspace dir {A['ws']}")
    with lock(root()):
        if "expected" in A and W.read_sent(A["ws"]) != A["expected"]:
            raise Bad(f"{proto.WS_SENT} changed during patch; retry the patch")
        W.write_sent(A["ws"], A["step"], A["to"], A["files"], A.get("links") or [])
    return True


def op_ws_patch(A):
    """key, out (a workspace copy here, relative to the data dir), files [[rel to the copy, size, mtime ns, its entry as sent or
    None]] (taskq patch): without apply -> dict(state: key's state in this queue, there: the rels the copy already has in that version,
    changed: the others whose version in the copy is no longer the one sent). apply: under the data lock each file the store pushed
    under <copy>/proto.WS_IN with that size and mtime replaces the copy's, except where the copy changed since it was sent; the inbox
    goes -> dict(state, moved, changed, missing). Refuse if the checked task instance (added) left or finished meanwhile."""
    import ws_merge as W
    R = root()
    out = rel_ok(A["out"], 2)
    copy = os.path.join(sub(R, "data"), out)
    if not os.path.isdir(copy):
        raise Bad(f"no workspace copy {out} here")
    files = [(rel_ok(f[0]), f[1], f[2], f[3]) for f in A["files"]]
    if any(r == proto.WS_DIR or r.startswith(proto.WS_DIR + "/") for r, *_ in files):
        raise Bad(f"taskq's own files ({proto.WS_DIR}) are not patched")

    def current():
        task = next((t for t in local_status()["tasks"] if t["key"] == A["key"]), {})
        return task.get("state"), task.get("added")

    def changed(rel, was):
        if W.via_link(copy, rel):
            return True
        now = W.entry(os.path.join(copy, rel), copy)
        return not W.same(now, was) if was else now is not None
    if not A.get("apply"):
        state, added = current()
        there = {r for r, size, mtime, _ in files if not W.via_link(copy, r) and W.same(W.entry(os.path.join(copy, r), copy), [size, mtime])}
        return dict(state=state, added=added, there=sorted(there), changed=[r for r, _, _, was in files if r not in there and changed(r, was)])
    inbox = os.path.join(copy, proto.WS_IN)
    moved, chg, miss = [], [], []
    L = lock(R)
    try:
        state, added = current()
        if state in (None, proto.S_DONE) or added is None or added != A.get("added"):
            return dict(state=state, refused=True, moved=[], changed=[], missing=[])
        for rel, size, mtime, was in files:
            src = os.path.join(inbox, rel)
            if not W.same(W.entry(src, inbox), [size, mtime]):
                miss.append(rel)
            elif changed(rel, was):
                chg.append(rel)
            else:
                os.makedirs(os.path.dirname(os.path.join(copy, rel)), exist_ok=True)
                os.replace(src, os.path.join(copy, rel))
                moved.append(rel)
        C.fsync_paths([os.path.join(copy, r) for r in moved] + W.dirs_up(copy, moved))
    finally:
        shutil.rmtree(inbox, ignore_errors=True)
        L.close()
    return dict(state=state, moved=moved, changed=chg, missing=miss)


def op_collect(A):
    """specs → how these tasks look in the store data dir (spec.py collect, the same as in executor status); wait: max seconds
    to wait."""
    S = mods()[2]
    return versioned(["spec.py", "collect", "--json"], json.dumps(dict(specs=[S.at_store(s) for s in A["specs"]], root=store_dir(A),
                                                                       wait=A.get("wait"))))


def op_facts(A):
    """items [dict(spec, since, tags)] → results and logs for each task in the store data dir (spec.facts: the same as the
    executor queue computes locally); the hub queue uses it to decide state."""
    S = mods()[2]
    return S.facts([dict(it, spec=S.at_store(it["spec"])) for it in A["items"]], store_dir(A))


def op_archive(A):
    """spec, dry: back up this task's store results to the backup machine and verify (archive_task.sh) → True; failure → Bad.
    Output goes to stderr."""
    p = subprocess.run(["bash", os.path.join(HERE, "archive_task.sh"), "--spec", "-"] + (["--dry-run"] if A.get("dry") else []),
                       input=json.dumps(A["spec"]), text=True,  # on stdin: a spec (tokens in vars) never goes on a command line
                       env=dict(os.environ, TASKQ_DATA=store_dir(A)), stdout=sys.stderr)
    if p.returncode:
        raise Bad(f"archive failed (archive_task.sh exit code {p.returncode})")
    return True


def op_backup(A):
    """to: the backup machine; into: its backup dir; paths: dirs here → each copied to <into>/<its name> there (tunnel.mirror:
    files and symlinks new or changed since, nothing deleted there) → [dict(path, files, bytes, links, same)]. Validate the whole list before copying."""
    import schema
    data = os.path.normpath(os.path.expanduser(A["data"])) if A.get("data") else None
    errors = list(schema.backup_errors(A["paths"], data, local=True))
    if errors:
        raise Bad("; ".join(errors))
    T = mods()[3]
    paths = map(os.path.normpath, schema.strings(A["paths"]))
    moved = {p: os.path.join(A["into"], os.path.basename(p)) for p in paths}
    out, errs = [], []
    for here, there in moved.items():
        print(f"backup of {here} to {A['to']}:{there}", file=sys.stderr, flush=True)
        try:
            r = T.mirror(A["to"], here, there, moved)
        except RuntimeError as e:
            errs.append(f"{here}: {e}")
            continue
        bad = r.pop("bad")
        out.append(dict(r, path=here))
        print(f"{here}: {r['files']} files ({r['bytes'] / 1e9:.2f} GB) and {r['links']} links copied, {r['same']} files already there"
              + (f", {len(bad)} not copied" if bad else ""), file=sys.stderr, flush=True)
        if bad:
            errs.append(f"{here}: {len(bad)} not copied ({', '.join(bad[:5])}{' ...' if len(bad) > 5 else ''})")
    if errs:
        raise Bad("; ".join(errs))
    return out


OPS = {k[3:]: v for k, v in globals().items() if k.startswith("op_")}


def main(argv):
    if len(argv) != 1 or argv[0] not in OPS:
        sys.exit("usage: site_ops.py <" + "|".join(sorted(OPS)) + "> (args are JSON on stdin)")
    out, sys.stdout = sys.stdout, sys.stderr  # progress (tunnel, archive) goes to stderr; stdout carries only the result line
    try:
        res = OPS[argv[0]](json.load(sys.stdin))
    except Bad as e:
        sys.exit(f"{argv[0]}: {e}")
    finally:
        sys.stdout = out
    print(proto.JSON_MARK + json.dumps(res), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])

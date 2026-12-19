#!/usr/bin/env python3
"""Build an env from <name>.yml in the configured envs directory and its lock (envlock.py) on a machine's CPU only (a Slurm CPU-partition
srun, or a nice process that cannot see the GPUs), then run <name>.check.py in it. The build is offline from the hub's
wheelhouse (pushed first into an executor's package dir, <root>/pkgs), each file checked against its sha256 in the lock:
a Python env unpacks its standalone Python and installs its wheels with that Python's pip, a venv builds on its base env,
a conda env is created by the micromamba in its lock. The env goes into <root>/<name>-<hash>/, with <name> a symlink, and
<name>.ok / .failed / .building / .log in the state dir; a new hash leaves the old env alone.
"""
import hashlib
import json
import os
import re
import secrets
import shlex
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of this scheduler code
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg  # noqa: E402
REPO = cfg.REPO  # the user's repo root
cfg.use_config()
import proto  # noqa: E402
from proto import ENV_STATE as ES  # noqa: E402
from proto import ENV_MARK as MK  # noqa: E402
from proto import ROOT  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "monitor"))
import mtab as M  # noqa: E402

from common import q as sh_path  # noqa: E402
from mtab import DEACT  # noqa: E402

BUILD_MIN = proto.ENV_BUILD_MIN  # time limit for one build over there (minutes): on Slurm the job's limit (short jobs schedule sooner; a build takes a few minutes), elsewhere a timeout
BUILD_TIMEOUT = proto.ENV_BUILD_TIMEOUT  # how long the hub waits for one build at most
SPACE_X = 2.5       # a built env is about this many times the lock's package bytes
NAME_RE = re.compile(r"[A-Za-z0-9._+!-]+")
SHA_RE = re.compile(r"[0-9a-f]{64}")


class EnvError(Exception):
    pass


def read_spec(env):
    p = M.spec_path(env)
    if not os.path.isfile(p):
        raise EnvError(f"no env spec {p if proto.is_ws_env(env) else os.path.relpath(p, REPO)}")
    with open(p, "rb") as f:
        yml = f.read()
    return parse_spec(env, yml), yml


def placeholders(pkgs):
    used = {x for p in pkgs for x in re.findall(r"\{(\w+)\}", p)}
    unknown = used - {"torch_mm", "abi", "cp"}
    if unknown:
        raise EnvError("unknown package placeholder(s): " + ", ".join(sorted(unknown)))
    return used


def parse_spec(env, yml):
    try:
        import yaml  # the only package outside the standard library, needed only for env specs
    except ImportError:
        raise EnvError(f"cannot read {env}.yml: install PyYAML on the hub to build envs from {os.path.relpath(M.SPECS, REPO)}/*.yml") from None
    try:
        sp = yaml.safe_load(yml) or {}
    except yaml.YAMLError as e:
        raise EnvError(f"{env}.yml: {e}") from None
    if not isinstance(sp, dict):
        raise EnvError(f"{env}.yml is not a table")
    bad = set(sp) - {"python", "channels", "conda", "base", "torch", "pip", "pip_no_deps"}
    if bad:
        raise EnvError(f"unknown fields in {env}.yml: {', '.join(sorted(map(str, bad)))}")
    kinds = [k for k in ("base", "python", "conda") if k in sp]
    if len(kinds) != 1:
        raise EnvError(f"{env}.yml: write one of base (a venv on another spec env), python (a Python env) or conda (an env "
                       f"of conda packages), got {', '.join(kinds) or 'none'}")
    if "python" in sp and not (isinstance(sp["python"], str) and re.fullmatch(r"3\.\d+(\.\d+)?", sp["python"])):
        raise EnvError(f"{env}.yml: python is a version in quotes, \"3.X\" or \"3.X.Y\" (got {sp['python']!r})")
    if "conda" in sp and (set(sp) & {"torch", "pip", "pip_no_deps"} or not sp.get("channels")):
        raise EnvError(f"{env}.yml: a conda env needs channels and has no torch / pip / pip_no_deps (put those in a Python env)")
    if "conda" not in sp and "channels" in sp:
        raise EnvError(f"{env}.yml: channels is only for a conda env")
    if "base" in sp and not M.base_label(sp["base"]):
        raise EnvError(f"{env}.yml: base must be a spec environment name")
    if "base" in sp and "torch" in sp:
        raise EnvError(f"{env}.yml: with base (a venv) there can be no torch (it comes from the base)")

    def packages(field, values):
        if not isinstance(values, list) or not all(isinstance(x, str) and x.strip() for x in values):
            raise EnvError(f"{env}.yml: {field} must be a list of non-empty strings")
        if field not in ("channels", "conda"):
            placeholders(values)

    for field in ("channels", "conda", "pip", "pip_no_deps"):
        if field in sp:
            packages(field, sp[field])
    torch = sp.get("torch", {})
    if not isinstance(torch, dict):
        raise EnvError(f"{env}.yml: torch must be a mapping of variants")
    for variant, row in torch.items():
        if (not M.base_label(variant) or not isinstance(row, dict) or set(row) != {"index_url", "packages"}
                or not isinstance(row["index_url"], str) or not row["index_url"].strip() or not row["packages"]):
            raise EnvError(f"{env}.yml: torch variant {variant!r} needs index_url and packages")
        packages(f"torch.{variant}.packages", row["packages"])
    return sp


def load(env):
    return read_spec(env)[0]


def check_file(env):
    """The check run in the built env: <env>.check.py next to its spec. Workspace env files have no check."""
    if proto.is_ws_env(env):
        return None
    p = os.path.join(M.SPECS, f"{env}.check.py")
    if not os.path.isfile(p):
        raise EnvError(f"no check {os.path.relpath(p, REPO)}")
    return p


def state_dir(m):
    return m["root"].rstrip("/") + "/" + ROOT["envs_ok"]


def heredoc(tag, text):
    assert tag not in text
    return f"<<'{tag}'\n{text.rstrip(chr(10))}\n{tag}"


# ---------------- lock files and wheelhouse ----------------
def read_lock(path):
    """One lock snapshot. Absent or malformed locks cannot establish readiness."""
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        return None
    if isinstance(d, dict) and (d.get("base") is None or isinstance(d["base"], dict) and d["base"].get("name")):
        return d


def lock_bytes(path):
    """Canonical bytes of a path or already parsed lock, excluding LOCK_UNHASHED keys."""
    d = path if isinstance(path, dict) else read_lock(path)
    if d is None:
        return None
    d = {k: v for k, v in d.items() if k not in proto.LOCK_UNHASHED}
    return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def lock_variants(env):
    """The variants of env that have a lock (sorted)."""
    import glob
    out = []
    for p in glob.glob(glob.escape(os.path.join(M.spec_dir(env), env)) + ".*" + proto.LOCK_SUFFIX):
        lock = read_lock(p) or {}
        v = lock.get("variant")
        if lock.get("name") == env and M.base_label(v) and p == M.lock_path(env, v):
            out.append(v)
    return sorted(out)


MAX_BASE_CHAIN = 64


def locked_hash(yml, lock):
    """A validated lock pins the spec and all its bases."""
    # The child activation recipe changed: never overwrite the (older, unpinned) live prefix.
    recipe = b"\0pinned-base-v1" if lock.get("base") else b""
    return hashlib.sha256(yml + lock_bytes(lock) + recipe).hexdigest()


def spec_hash(env, variant="default"):
    """Digest of a buildable lock on the Hub. No valid lock means no version."""
    try:
        return resolve(None, env, variant)[1]
    except EnvError:
        return None


def spec_variant(name, env, _seen=(), *, bases=None):
    """Which variant of env this machine uses: ("spec", variant) in the entry is it; a venv (has base) follows the
    base env's variant here, even if the matching child lock still needs to be made."""
    envs = M.machine(name)["envs"] or {}
    e = envs.get(env)
    if env in _seen or len(_seen) >= MAX_BASE_CHAIN or not (M.is_spec(e) or proto.is_ws_env(env)):
        return "default"
    if isinstance(e, (tuple, list)) and len(e) > 1:
        return e[1]
    b = base_of(env) if bases is None else bases.get(env)
    if b and M.is_spec(envs.get(b)):
        return spec_variant(name, b, (*_seen, env), bases=bases)
    return "default"


def lock_chain(env, v, lock):
    """Verify each layer once, returning the exact inputs from child to root."""
    chain = {}
    while True:
        if not M.base_label(env) or not M.base_label(v):
            raise EnvError("invalid environment name or variant")
        fn = os.path.basename(M.lock_path(env, v))
        again = f"lock it again: taskq env lock {env} --variant {v}"
        validate_lock(env, v, lock, fn)
        try:
            sp, raw = read_spec(env)
        except OSError as exc:
            raise EnvError(f"cannot read {env}.yml: {exc}") from exc
        if lock.get("spec_sha256") != hashlib.sha256(raw).hexdigest():
            raise EnvError(f"{fn} is from an older {env}.yml ({env}.yml changed after locking); {again}")
        if ("python" in sp) != bool(lock.get("python")):
            raise EnvError(f"{env}: the lock and spec use different environment types")
        chain[env, v] = raw, lock
        base = lock.get("base") or {}
        b, bv = base.get("name"), base.get("variant") or v
        if base:
            if not M.base_label(b) or not M.base_label(bv):
                raise EnvError(f"{fn} has an invalid base name or variant; {again}")
            if (b, bv) in chain:
                raise EnvError(f"{fn} has a cycle in its base lock chain; {again}")
            if len(chain) >= MAX_BASE_CHAIN:
                raise EnvError(f"{fn} exceeds the {MAX_BASE_CHAIN}-environment base lock limit; {again}")
        if b != sp.get("base"):
            raise EnvError(f"{env}: its lock and spec name different base environments")
        if not b:
            return chain
        lock = read_lock(M.lock_path(b, bv))
        if lock is None or hashlib.sha256(lock_bytes(lock)).hexdigest() != base.get("lock_sha256"):
            raise EnvError(f"{fn} was locked on another lock of its base {b}, {again}")
        env, v = b, bv


def load_lock(env, v, *, snapshots=None):
    """An absent lock returns None. An unreadable, invalid or stale lock raises EnvError."""
    if not M.base_label(env) or not M.base_label(v):
        raise EnvError("invalid environment name or variant")
    p = M.lock_path(env, v)
    if not os.path.isfile(p):
        return None
    lk = read_lock(p)
    if lk is None:
        raise EnvError(f"cannot read {os.path.basename(p)}")
    chain = lock_chain(env, v, lk)
    if snapshots is not None:
        snapshots.update(chain)
    return lk


def resolve(name, env, v=None):
    """Resolve one version from a validated lock chain, including the machine's base variants."""
    if not M.base_label(env):
        raise EnvError("invalid environment name")
    if v is None:
        v = spec_variant(name, env) if name is not None else "default"
    snapshots = {}
    lk = load_lock(env, v, snapshots=snapshots)
    if lk is None:
        raise EnvError(f"{env} has no lock {os.path.basename(M.lock_path(env, v))}: taskq env lock {env} --variant {v}")
    if name is not None:
        bases = {k: (lock.get("base") or {}).get("name") for (k, _), (_, lock) in snapshots.items()}
        for bn, bv in list(snapshots)[1:]:
            expected = spec_variant(name, bn, bases=bases)
            if bv != expected:
                raise EnvError(f"{env} ({v}) requires base {bn} ({bv}), but {name} uses {expected}; "
                               f"make a matching lock: taskq env lock {env} --variant {expected}")
    return v, locked_hash(*snapshots[env, v]), snapshots


def validate_lock(env, v, lk, fn):
    """Validate serialized fields before either consuming or publishing the lock."""
    if not isinstance(lk, dict) or (lk.get("base") is not None and
                                   (not isinstance(lk["base"], dict) or not lk["base"].get("name"))):
        raise EnvError(f"{fn}: invalid lock structure")
    if lk.get("format") != proto.LOCK_FORMAT or lk.get("name") != env or lk.get("variant") != v:
        raise EnvError(f"{fn}: format is not {proto.LOCK_FORMAT}, or name / variant do not match")
    if any(lk.get(k) is not None and not isinstance(lk[k], list) for k in ("pip", "conda")):
        raise EnvError(f"{fn}: expected package lists")
    for x in lock_items(lk):
        if not (isinstance(x, dict) and isinstance(x.get("sha256"), str) and SHA_RE.fullmatch(x["sha256"])
                and isinstance(x.get("fn"), str) and NAME_RE.fullmatch(x["fn"]) and x["fn"] not in (".", "..")
                and type(x.get("size")) is int and x["size"] >= 0):
            raise EnvError(f"{fn}: bad sha256, fn or size")
    for x in (lk.get("conda") or []) + ([lk["micromamba"]] if lk.get("micromamba") else []):
        if not re.fullmatch(r"[0-9a-f]{32}", str(x.get("md5"))):
            raise EnvError(f"{fn}: bad md5 for {x.get('name') or x.get('fn')}")
    for x in lk.get("pip") or []:
        if not all(isinstance(x.get(k), str) and NAME_RE.fullmatch(x[k]) for k in ("name", "version")):
            raise EnvError(f"{fn}: bad name or version for pip package {x.get('name')}")
    if not (bool(lk.get("base")) + bool(lk.get("python")) + bool(lk.get("micromamba")) == 1
            and (lk.get("micromamba") or not lk.get("conda")) and not (lk.get("micromamba") and lk.get("pip"))):
        raise EnvError(f"{fn}: needs exactly one of base, python and micromamba; conda packages only with micromamba, pip "
                       f"packages only without it")
    if lk.get("micromamba") and not lk["micromamba"]["fn"].endswith(".tar.bz2"):
        raise EnvError(f"{fn}: micromamba must be a .tar.bz2 package")


def lock_items(lk):
    """Every file the lock names: its standalone Python or micromamba, conda packages, wheels."""
    return [lk[k] for k in ("python", "micromamba") if lk.get(k)] + list(lk.get("conda") or []) + list(lk.get("pip") or [])


def wheelhouse():
    return cfg.state(proto.WHEELHOUSE)


def lock_files(lk, wh=None):
    """The lock's packages → {sha256: path in the wheelhouse (proto.wheel)}; missing → EnvError. wh: another wheelhouse (tests)."""
    items, wh = lock_items(lk), wh or wheelhouse()
    out = {x["sha256"]: os.path.join(wh, pkg_rel(x["sha256"])) for x in items}
    miss = [x["fn"] for x in items if not os.path.isfile(out[x["sha256"]])]
    if miss:
        raise EnvError(f"wheelhouse ({wh}) is missing {len(miss)} packages: {', '.join(miss[:5])}")
    return out


def pkg_rel(h):
    """Path of a package under the wheelhouse and an executor's package dir: <first two of sha256>/<sha256>."""
    return os.path.relpath(proto.wheel(h), proto.WHEELHOUSE)


def lock_need(lk):
    """Bytes needed to build this lock: the built env (packages x SPACE_X) plus one temporary copy."""
    total = sum({x["sha256"]: x["size"] for x in lock_items(lk)}.values())
    return int(total * SPACE_X + total)


# ---------------- the build script ----------------
def wheel_name(x):
    """File name a lock wheel gets in the temporary dir: the version part becomes the metadata version (x["version"]).
    Some wheel file names carry a local version (mamba_ssm-2.3.0+cu12torch2.5cxx11abiFALSE-...) while the metadata says
    2.3.0, and pip refuses to install them when looking by file name; content and sha256 stay the same."""
    fn = x["fn"]
    if not fn.endswith(".whl"):
        return fn
    parts = fn[:-4].split("-")
    if len(parts) >= 5 and parts[1] != x["version"]:
        parts[1] = str(x["version"]).replace("-", "_")
    return "-".join(parts) + ".whl"


def build_script(name, env, v=None, store=None, drop=False):
    """→ the bash that builds env on that machine (it carries the check and the marker files). v: variant (default from
    the table entry); store: where the lock's files are over there (pkg_rel layout: the executor's package dir, the hub's
    wheelhouse); the build checks each file's sha256 before using it; drop: once built, remove the files it used from store
    (an executor's package dir)."""
    return _prepare(name, env, v, store, drop)[0]


def _prepare(name, env, v, store, drop, owner=None):
    """Keep package selection, the script and the reservation on one validated spec and lock."""
    m = M.machine(name)
    v, h, snapshots = resolve(name, env, v)
    _, lk = snapshots[env, v]
    base = lk.get("base")
    if base:
        bn, bv = base["name"], base.get("variant") or v
        bh = locked_hash(*snapshots[bn, bv])
        bp = sh_path(proto.env_prefix(M.env_root(name), bn, bh))
    if store is None:
        raise EnvError(f"{env}: the package dir is needed")
    cf = check_file(env)
    chk = open(cf, encoding="utf-8").read() if cf else ""
    root, sd = sh_path(M.env_root(name)), sh_path(state_dir(m))
    mb, mf = (shlex.quote(f + "\\n") for f in (proto.ENV_BUILDING_FMT, proto.ENV_FAILED_FMT))  # printf formats of .building / .failed
    rows = ([f"python {lk['python']['sha256']} {lk['python']['fn']} -"] if lk.get("python") else []) + \
           ([f"tools {lk['micromamba']['sha256']} {lk['micromamba']['fn']} -"] if lk.get("micromamba") else []) + \
           [f"pkgs {x['sha256']} {x['fn']} {x['md5']}" for x in lk.get("conda") or []] + \
           [f"wheels {x['sha256']} {wheel_name(x)} -" for x in lk.get("pip") or []]
    req = [f"{x['name']}=={x['version']} --hash=sha256:{x['sha256']}" for x in lk.get("pip") or []]
    L = ["#!/bin/bash", "set -euo pipefail", "export CUDA_VISIBLE_DEVICES=", f"ROOT={root}", f"SD={sd}",
         f"N={shlex.quote(env)}", f"H={h}", f"P={sh_path(proto.env_prefix(M.env_root(name), env, h))}",
         "T=", "fresh=0", 'mkdir -p "$ROOT" "$SD"',
         f'O="$SD/{proto.ENV_BUILD_OWNER}"', f'OWNER={shlex.quote(owner or "")}',
         f'exec 8>> "$SD/{proto.ENV_BUILD_GATE}"',
         f'flock -n 8 || {{ echo "another environment build holds this machine" >&2; exit {proto.EXIT["job_busy"]}; }}',
         'owns() { if [[ -n "$OWNER" ]]; then [[ "$(cat "$O" 2>/dev/null || true)" == "$OWNER" ]]; '
         'else [[ ! -e "$O" ]]; fi; }',
         f'owns || {{ echo "the environment build reservation changed" >&2; exit {proto.EXIT["job_busy"]}; }}',
         f'exec > >(tee -a "$SD/$N{MK["log"]}" 8>&-) 2>&1', f'echo "== $(date "+%F %T") building $N ({v}, $H) on $(hostname -s)"',
         f"MB={mb} MF={mf}",
         f'printf "$MB" "$H" "$(date +%s)" > "$SD/$N{MK["building"]}"',
         f'rm -f "$SD/$N{MK["ok"]}" "$SD/$N{MK["failed"]}"',
         f"trap 'rc=$?; if owns; then if [[ $rc != 0 ]]; then printf \"$MF\" \"$H\" \"$(date +%s)\" \"$rc\" > \"$SD/$N{MK['failed']}\"; fi; "
         f"rm -f \"$SD/$N{MK['building']}\"; fi; "
         "if [[ $fresh == 1 && ! -e $P/.built ]]; then rm -rf \"$P\"; fi; if [[ -n $T ]]; then rm -rf \"$T\"; fi; exit $rc' EXIT",
         'clean_python() { for v in ${!PIP_@} ${!PYTHON@}; do unset "$v"; done',
         'unset __PYVENV_LAUNCHER__',
         'export PYTHONNOUSERSITE=1 PIP_NO_INDEX=1 PIP_CONFIG_FILE=/dev/null PIP_NO_CACHE_DIR=1 PYTHONDONTWRITEBYTECODE=1; }',
         'clean_python',
         # Existing versions may still be in use, even after their alias has moved.
         'if [[ -e $P || -L $P ]]; then',
         f'  [[ ! -L $P && -f $P/{proto.ENV_ACTIVATE} && $(cat "$P/.built") == "$H" ]] || '
         '{ echo "incomplete or conflicting environment at $P; refusing to overwrite" >&2; exit 1; }',
         'else',
         f"BL={sh_path(store)}", 'T=$(mktemp -d "$ROOT/.tmp-$N-XXXXXXXX")',
         'mkdir -p "$T/python" "$T/tools" "$T/pkgs" "$T/wheels"', 'echo "@EXPLICIT" > "$T/explicit.txt"',
         ': > "$T/used"',
         "while read -r k h fn md5; do\n"
         "  [[ -n $k ]] || continue\n"
         '  s="$BL/${h:0:2}/$h"\n'
         '  if [[ ! -f $s ]]; then echo "missing package $fn ($s)"; exit 1; fi\n'
         '  c=$(sha256sum < "$s")\n'
         '  if [[ ${c%% *} != "$h" ]]; then\n'
         '    echo "package $fn does not match its sha256 ($s)"\n'
         + ('    rm -f -- "$s" || echo "could not discard the invalid executor package $fn" >&2\n' if drop else "")
         + '    exit 1\n  fi\n'
         '  ln -f "$s" "$T/$k/$fn" 2>/dev/null || ln -sf "$s" "$T/$k/$fn"\n'
         '  echo "$s" >> "$T/used"\n'
         '  if [[ $k == pkgs ]]; then echo "file://$T/pkgs/$fn#$md5" >> "$T/explicit.txt"; fi\n'
         "done " + heredoc("FILES_EOF", "\n".join(rows)),
         'cat > "$T/req.txt" ' + heredoc("REQ_EOF", "\n".join(req)),
         'mkdir "$P"', 'fresh=1']
    own = f'printf \'%s\\n\' {shlex.quote(DEACT)} "export PATH=\\"$P/bin:\\$PATH\\"" > "$P/{proto.ENV_ACTIVATE}"'
    if base:
        act = (f"[[ $(cat {bp}/.built 2>/dev/null) == {bh} ]] || {{ "
               f"echo 'required base {bn} ({bv}) is not built at its locked version' >&2; return 1 2>/dev/null || exit 1; }}\n"
               f"{DEACT}\nsource {bp}/{proto.ENV_ACTIVATE}")
        L += [act, 'python3 -m venv --system-site-packages "$P"',
              f'printf \'%s\\n\' {shlex.quote(act)} "source \'$P/bin/activate\'" > "$P/{proto.ENV_ACTIVATE}"']
    elif lk.get("python"):
        L += [DEACT, f'tar -xzf "$T/python/{lk["python"]["fn"]}" -C "$P" --strip-components=1',
              'if [[ ! -e $P/bin/python ]]; then ln -s python3 "$P/bin/python"; fi', own]
    else:
        L += [DEACT, f'tar -xjf "$T/tools/{lk["micromamba"]["fn"]}" -C "$T/tools" bin/micromamba',
              'export MAMBA_ROOT_PREFIX="$T/mamba" CONDA_PKGS_DIRS="$T/pkgs"',
              '"$T/tools/bin/micromamba" create --offline -y -q -p "$P" -f "$T/explicit.txt" < /dev/null',
              own]
    L += ['fi', f'source "$P/{proto.ENV_ACTIVATE}"', 'clean_python']
    if lk.get("pip"):
        L += ['if (( fresh )); then python3 -m pip install --disable-pip-version-check --no-index --no-deps --require-hashes --no-build-isolation '
              '--find-links "$T/wheels" -r "$T/req.txt"; fi']
    code = M.code(name)
    L += [f"python3 - {sh_path(code) if code else ''} {heredoc('CHECK_EOF', chk)}",
          'if (( fresh )); then echo "$H" > "$T/.built"; mv "$T/.built" "$P/.built"; fi',
          'ln -sfn "$(basename "$P")" "$ROOT/.$N.new"', 'mv -T "$ROOT/.$N.new" "$ROOT/$N"',
          f'echo "$H" > "$SD/$N{MK["ok"]}.tmp.$$"', f'mv -f "$SD/$N{MK["ok"]}.tmp.$$" "$SD/$N{MK["ok"]}"',
          'echo "== $(date "+%F %T") $N built and checked"']
    if drop:
        L += ['if (( fresh )); then xargs -r -d "\\n" rm -f -- < "$T/used" || echo "warning: could not remove some cached packages" >&2; fi']
    return "\n".join(L) + "\n", lk, h


def runner(name):
    """Return the build command. It saves stdin to a temp file in
    the state dir before running it (micromamba and pip in the build must not read the rest of the script), and runs on the
    CPU only: the executor type's env_launch (Slurm: the entry's env_job in a CPU-partition srun that queues and waits; the hub
    waits at most BUILD_TIMEOUT); anything else uses nice, sees no GPUs and stops after BUILD_MIN minutes."""
    import executors as EX
    m = M.machine(name)
    t = EX.of(name)
    try:
        launch = t.env_launch(name, m, BUILD_MIN) if t else None
    except ValueError as e:
        raise EnvError(str(e)) from None
    if launch is None:
        launch = f"timeout -k 60 {BUILD_MIN}m nice -n 10 env CUDA_VISIBLE_DEVICES="
    sd = sh_path(state_dir(m))
    return (f'mkdir -p {sd} && f=$(mktemp {sd}/.build.XXXXXX) && cat > "$f" && {{ {launch} bash "$f" < /dev/null; rc=$?; '
            f'rm -f "$f"; exit $rc; }}')


def mark(name, env, h, mode, need=0, run_op=None, *, owner=None):
    """Use the machine's shared build reservation to check space and publish build state.
    A reserve must echo the owner before package transfer; clear affects only that owner.
    run_op replaces relay_remote.op in tests."""
    import relay_remote as RM
    m = M.machine(name)
    data = dict(env_root=M.env_root(name), sd=state_dir(m), env=env, hash=h, mode=mode, need=int(need), owner=owner)
    try:
        return (run_op or RM.op)(name, "env_mark", data)
    except RuntimeError as e:
        raise EnvError(f"could not check the free space on {name}: {e}") from None


def build(name, env, dry=False, run=None, timeout=BUILD_TIMEOUT, v=None, say=print, run_op=None):
    """Build env on that machine → (exit code, the last lines of output). dry: return the command and script only. v:
    variant (default from the table entry). Check the space first (not enough → no build, write .failed,
    exit 1); for an executor the hub first pushes the lock's files from its wheelhouse into the executor's package dir
    (site_ops push into pkgs); any not put there → EnvError, no build. A machine not reachable now
    (relay_remote.unreachable) → EnvError (no fresh connection). run(machine, command, timeout, input=) → (rc, out, err)
    runs the build there (default common.run_on); run_op replaces relay_remote.op (tests)."""
    import relay_remote as RM
    m = M.machine(name)
    relay = M.is_exec(name)
    if m.get("ssh") and not relay:
        raise EnvError(f"envs build only on the hub and on executors; {name} is neither")
    store = RM.root(name) + "/" + ROOT["pkgs"] if relay else wheelhouse()
    owner = None if dry else secrets.token_hex(16)
    script, lk, h = _prepare(name, env, v, store, drop=relay, owner=owner)
    cmd = runner(name)
    if dry:
        pre = f"first put {len(lock_files(lk))} packages into {store} from {M.hub()}'s wheelhouse\n" if relay else ""
        return 0, pre + f"run on {name}: {cmd}\n" + script
    why = RM.unreachable(name)
    if why:
        raise EnvError(f"{name} is not reachable now ({why}), not building this time")
    hm = M.MACHINES[M.hub()]
    if relay and (not hm.get("root") or (m.get("ssh") and not hm.get("transfer"))):
        raise EnvError(f"the hub ({M.hub()}) needs root{' and transfer' if m.get('ssh') else ''} to put {env}'s packages on {name}")
    import common as C
    r = mark(name, env, h, "reserve", lock_need(lk), run_op, owner=owner)
    if r.get("busy"):
        return proto.EXIT["job_busy"], f"another environment build holds {name}"
    if r.get("owner_required") or r.get("ok") and r.get("owner") != owner:
        raise EnvError(f"{name} did not acknowledge this build reservation; update its TaskQ bundle")
    if not r.get("ok"):
        return 1, f"{name} has no space, did not build {env}: needs {r['need'] / 1e9:.1f} GB, {r['free'] / 1e9:.1f} GB free"
    if relay and not r.get("reuse"):
        try:
            files = lock_files(lk)
        except EnvError:
            mark(name, env, h, "clear", run_op=run_op, owner=owner)
            raise
        try:
            bad = (run_op or RM.op)(M.hub(), "push", dict(to=name, files=[[pkg_rel(k), p] for k, p in sorted(files.items())], into="pkgs"),
                                    timeout=proto.MOVE_TIMEOUT, say=say)
        except (RuntimeError, OSError) as e:
            raise EnvError(f"packages were not confirmed on {name}; the build reservation stays in place: {e}") from None
        if bad:
            fns = {pkg_rel(x["sha256"]): x["fn"] for x in lock_items(lk)}
            mark(name, env, h, "clear", run_op=run_op, owner=owner)
            msg = ", ".join(sorted(fns.get(r, r) for r in bad)[:5])
            raise EnvError(f"packages were not put on {name}: {len(bad)} of {len(files)} not transferred: {msg}")
    rc, out, err = (run or C.run_on)(name, cmd, timeout, input=script)
    out = "\n".join((out + err).strip().splitlines()[-15:])
    if 0 <= rc < 128 and rc != proto.EXIT["timeout"]:
        released = mark(name, env, h, "clear", run_op=run_op, owner=owner)
        if released.get("busy"):
            out += "\nThe environment worker has not released its build gate; the reservation stays in place."
    else:
        out += "\nThe build termination is unconfirmed; the reservation stays in place."
    return rc, out


# ---------------- states ----------------
def classify(rows, want, now, *, machine=None, verified=None, variants=None):
    """Resolve each requested version once. Only matching ready versions enter verified."""
    out = {}
    if variants is not None:
        variants.update(want)
    if not isinstance(rows, dict) or type(now) not in (int, float) or not 0 < now < 100_000_000_000:
        return dict.fromkeys(want, ES["unobserved"])
    for k, v in want.items():
        try:
            _, digest, _ = resolve(machine, k, v)
        except EnvError:
            out[k] = ES["invalid"]
            continue
        out[k] = M.marker_state(rows.get(k), digest, now)
        if verified is not None and out[k] == ES["ok"]:
            verified[k] = digest
    return out


def read_rows(name, envs_, run_op=None):
    """→ (the marker files there, as site_ops env_states reads them; the time over there); unreachable
    (relay_remote.unreachable) or failed → None. run_op replaces relay_remote.op (tests)."""
    if not envs_:
        return {}, time.time()
    import relay_remote as RM
    if run_op is None and RM.unreachable(name):
        return None
    try:
        r = (run_op or RM.op)(name, "env_states", dict(env_root=M.env_root(name), envs=list(envs_)), timeout=120)
    except RuntimeError:
        return None
    return (r.get("envs_st"), r.get("now")) if isinstance(r, dict) else None


def states(name, run_op=None):
    """Read the same managed environments as relay, plus manual venvs for display."""
    want = wanted(name)
    got = read_rows(name, want, run_op)
    if got is None:
        return None
    out = {k: ES["not_spec"] for k, e in (M.machine(name).get("envs") or {}).items() if not M.is_spec(e)}
    out.update(classify(got[0], want, got[1], machine=name))
    return out


def base_of(env):
    """The env that env builds on (its spec's base); none → None."""
    try:
        return load(env).get("base")
    except (EnvError, OSError):
        return None


def wanted(name):
    """Declared managed environments, including broken declarations, with available bases first."""
    bases = {}

    def add(k, seen=()):
        if k in bases or k in seen or len(seen) >= MAX_BASE_CHAIN:
            return
        b = base_of(k)
        if b and os.path.isfile(M.spec_path(b)):
            add(b, (*seen, k))
        bases[k] = b
    for k, entry in (M.machine(name).get("envs") or {}).items():
        if M.is_spec(entry):
            add(k)
    return {k: spec_variant(name, k, bases=bases) for k in bases}


def site_states(name, rs, *, verified=None, variants=None):
    """Classify this status snapshot once for alerts, placement and display."""
    return classify(rs.get("envs_st") or {}, wanted(name), rs.get("now") or time.time(),
                    machine=name, verified=verified, variants=variants)


def todo(name, st, envs=None):
    """Build requested names in dependency order, or all declared managed environments still needing work."""
    want = wanted(name)
    if not envs:
        return [(k, v) for k, v in want.items() if st.get(k) != ES["ok"]]
    requested = dict.fromkeys(envs)
    return ([(k, v) for k, v in want.items() if k in requested]
            + [(k, spec_variant(name, k)) for k in requested if k not in want])


# ---------------- envs from a workspace's env file ----------------
def ws_file(e):
    """Whether a workspace step's env names a file in the workspace (ending in proto.WS_ENV_SUFFIXES) rather than an env."""
    return isinstance(e, str) and e.endswith(proto.WS_ENV_SUFFIXES)


def ws_variants(env):
    """Lock every variant the executors would select, reporting missing bases at submission."""
    variants = {spec_variant(n, env) for n in M.executors()}
    return ["default", *sorted(variants - {"default"})]


def workspace_spec(ws, rel):
    """Validate a workspace environment without writing. Its exact bytes are pinned after batch admission."""
    p = os.path.realpath(os.path.join(ws, rel))
    if os.path.isabs(rel) or not p.startswith(ws.rstrip("/") + "/") or not os.path.isfile(p):
        raise EnvError(f"env {rel}: no such file inside the workspace")
    with open(p, "rb") as f:
        b = f.read()
    env = proto.WS_ENV_PREFIX + hashlib.sha256(b).hexdigest()[:proto.WS_ENV_HASH]
    try:
        parse_spec(env, b)
    except EnvError as e:
        raise EnvError(f"env {rel}: {e}") from None
    return env, b


def pin_workspace(env, rel, b, say=None):
    import common as C
    sp = M.spec_path(env)
    if not os.path.isfile(sp):
        with C.flock(sp + ".init"):
            if not os.path.isfile(sp):
                C.atomic_write(sp, b)
    with open(sp, "rb") as f:
        if f.read() != b:
            raise EnvError(f"env {rel}: saved spec for {env} does not match this workspace file")
    import envlock
    lk = None
    for v in ws_variants(env):
        try:
            with envlock.solve_lock(env, v):
                try:
                    if load_lock(env, v) is not None:
                        continue
                except EnvError:
                    pass  # Rebuild an invalid lock instead of considering it ready.
                lk = lk or envlock.Locker(log=say or (lambda m: None))
                lk.lock(env, v)
                if load_lock(env, v) is None:
                    raise EnvError("the lock was not published")
        except Exception as e:  # noqa: BLE001  any failure to lock refuses the step with its reason
            raise EnvError(f"env {rel}: locking it ({v}) failed: {e}") from None
    return env


def ws_of(tasks):
    """The envs made from workspace env files that the hub queue's tasks not done name → sorted names."""
    import spec as S
    return sorted({e for t in tasks or [] if t.get("state") != proto.S_DONE for e in S.envs_of(t.get("spec")) if proto.is_ws_env(e)})


def ws_view(name, rs, envs, jobs_=(), *, verified=None, variants=None):
    """A running batch can delay another build. Only the version's own marker proves failure."""
    running = {k for j in jobs_ or () if j.get("name") == f"{proto.ENV_BUILD}:{name}" and j["state"] == "running"
               for k in j.get("envs") or ()}
    rs = rs or {}
    want = {k: spec_variant(name, k) for k in envs if proto.is_ws_env(k)}
    states = classify(rs.get("envs_st") or {}, want, rs.get("now") or time.time(),
                      machine=name, verified=verified, variants=variants)
    for k in running & states.keys():
        if states[k] not in (ES["ok"], ES["invalid"], ES["unobserved"]):
            states[k] = ES["building"]
    return states

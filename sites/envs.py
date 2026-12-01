#!/usr/bin/env python3
"""Build an env from <config dir>/specs/<name>.yml on a machine's CPU only (a Slurm CPU-partition srun, or a nice process
that cannot see the GPUs), then run <name>.check.py in it. Locks from envlock.py make the build offline from the hub's
wheelhouse (pushed first into an executor's package dir, <root>/pkgs), each package checked against its sha256 in the
lock; otherwise it installs from the network. The env goes into <root>/<name>-<hash>/, with <name> a symlink, and
<name>.ok / .failed / .building / .log in the state dir; a new hash leaves the old env alone.
"""
import json
import os
import re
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

DEACT = 'if [[ -n ${VIRTUAL_ENV:-} ]]; then PATH=${PATH//"$VIRTUAL_ENV/bin:"/}; unset VIRTUAL_ENV; fi'
BUILD_MIN = proto.ENV_BUILD_MIN  # time limit for one build over there (minutes): on Slurm the job's limit (short jobs schedule sooner; a build takes a few minutes), elsewhere a timeout
BUILD_TIMEOUT = proto.ENV_BUILD_TIMEOUT  # how long the hub waits for one build at most
STALE_S = proto.ENV_STALE  # .building untouched this long counts as stopped
SPACE_X = 2.5       # a built env is about this many times the lock's package bytes
NAME_RE = re.compile(r"[A-Za-z0-9._+!-]+")
SHA_RE = re.compile(r"[0-9a-f]{64}")


class EnvError(Exception):
    pass


def load(env):
    p = os.path.join(M.SPECS, f"{env}.yml")
    if not os.path.isfile(p):
        raise EnvError(f"no env spec {os.path.relpath(p, REPO)}")
    try:
        import yaml  # the only package outside the standard library, needed only for env specs
    except ImportError:
        raise EnvError(f"cannot read {env}.yml: install PyYAML on the hub to build envs from {os.path.relpath(M.SPECS, REPO)}/*.yml") from None
    with open(p, encoding="utf-8") as f:
        sp = yaml.safe_load(f) or {}
    if not isinstance(sp, dict):
        raise EnvError(f"{env}.yml is not a table")
    bad = set(sp) - {"python", "channels", "override_channels", "conda", "base", "torch", "pip", "pip_no_deps"}
    if bad:
        raise EnvError(f"unknown fields in {env}.yml: {', '.join(sorted(bad))}")
    if sp.get("base") and (sp.get("python") or sp.get("conda") or sp.get("torch")):
        raise EnvError(f"{env}.yml: with base (a venv) there can be no python, conda or torch")
    if not sp.get("base") and not (sp.get("python") or sp.get("conda")):
        raise EnvError(f"{env}.yml: write base (a venv), or python / conda (a conda env)")
    return sp


def check_file(env):
    p = os.path.join(M.SPECS, f"{env}.check.py")
    if not os.path.isfile(p):
        raise EnvError(f"no check {os.path.relpath(p, REPO)}")
    return p


def variant(e):
    return e[1] if isinstance(e, (tuple, list)) and len(e) > 1 else "default"


def variant_of(name, env):
    """Which variant of env this machine uses: mtab.spec_variant for a "spec" entry; default for entries not yet "spec"
    and for unknown envs."""
    e = (M.machine(name).get("envs") or {}).get(env)
    return M.spec_variant(name, env) if M.is_spec(e) else "default"


def vhash(env, v):
    """What the env is built from (mtab.spec_hash: the spec plus this variant's lock, or without one the variant and a venv's
    base): what .ok records and states compare against."""
    return M.spec_hash(env, v)


def entry(name, env):
    e = (M.machine(name).get("envs") or {}).get(env)
    if e is None:
        raise EnvError(f"{name}'s envs has no {env}")
    return e


def sh_path(p):
    """A path starting with ~ → shell form "$HOME"/... (~ does not expand inside quotes)."""
    p = p.rstrip("/")
    if p == "~" or p.startswith("~/"):
        return '"$HOME"' + shlex.quote(p[1:]) if len(p) > 1 else '"$HOME"'
    return shlex.quote(p)


def state_dir(m):
    return m["root"].rstrip("/") + "/" + ROOT["envs_ok"]


def base_activation(name, base):
    """Activation of a venv's base env (used over there when building, written into .activate). A "spec" base uses its .activate."""
    a = M.activate(name, base)
    if a is None:
        raise EnvError(f"{name}'s envs has no base env {base}")
    return a


def own_base(name, env, v):
    """Should the venv env's base be the one built from its spec here (under env_root)? Yes unless the entry is "spec",
    the lock records no base, and the base entry is conda / venv (then use that entry)."""
    envs = M.machine(name).get("envs") or {}
    b = load(env).get("base")
    lk = load_lock(env, v)
    return not (M.is_spec(envs.get(env)) and not (lk and lk.get("base")) and b in envs and not M.is_spec(envs[b]))


def spec_activation(name, env):
    """Activation of an env built from its spec under env_root (ignores the machine entry: used for a base env built here
    and when the lock records a base)."""
    return "\n".join([DEACT, f"source {sh_path(M.env_root(name))}/{shlex.quote(env)}/.activate"])


def heredoc(tag, text):
    assert tag not in text
    return f"<<'{tag}'\n{text.rstrip(chr(10))}\n{tag}"


def pip_lines(pkgs):
    """Replace placeholders like {torch_mm} by shell variables (computed at build time from the env's torch and Python)."""
    return [p.replace("{torch_mm}", "${SPEC_TORCH_MM}").replace("{abi}", "${SPEC_ABI}").replace("{cp}", "${SPEC_CP}")
            for p in pkgs]


# ---------------- lock files and wheelhouse ----------------
def load_lock(env, v):
    """<name>.<variant>.lock.json → dict; none → None; wrong format, or stale (mtab.lock_stale: the spec changed after
    locking, or a venv's base was locked again) → EnvError: building from it would build the old env under the new hash."""
    p = M.lock_path(env, v)
    if not os.path.isfile(p):
        return None
    fn = os.path.basename(p)
    try:
        lk = json.load(open(p, encoding="utf-8"))
    except ValueError as e:
        raise EnvError(f"cannot read {fn}: {e}") from None
    if not isinstance(lk, dict) or lk.get("format") != proto.LOCK_FORMAT or lk.get("name") != env or lk.get("variant") != v:
        raise EnvError(f"{fn}: format is not {proto.LOCK_FORMAT}, or name / variant do not match")
    for x in lock_items(lk):
        if not (SHA_RE.fullmatch(str(x.get("sha256"))) and NAME_RE.fullmatch(str(x.get("fn"))) and isinstance(x.get("size"), int)):
            raise EnvError(f"{fn}: bad sha256, fn or size for {x.get('name')}")
    for x in lk.get("conda") or []:
        if not re.fullmatch(r"[0-9a-f]{32}", str(x.get("md5"))):
            raise EnvError(f"{fn}: bad md5 for {x.get('name')}")
    for x in lk.get("pip") or []:
        if not (NAME_RE.fullmatch(str(x.get("name"))) and NAME_RE.fullmatch(str(x.get("version")))):
            raise EnvError(f"{fn}: bad name or version for pip package {x.get('name')}")
    if lk.get("conda") and lk.get("base"):
        raise EnvError(f"{fn}: an env with a base (venv) cannot have conda packages")
    why = M.lock_stale(env, v)
    if why:
        raise EnvError(why)
    return lk


def lock_items(lk):
    return list(lk.get("conda") or []) + list(lk.get("pip") or [])


def wheelhouse():
    return cfg.state(proto.WHEELHOUSE)


def lock_files(lk, wh=None):
    """The lock's packages → {sha256: path in the wheelhouse (proto.wheel)}; missing → EnvError. wh: another wheelhouse (tests)."""
    out = {x["sha256"]: os.path.join(wh, pkg_rel(x["sha256"])) if wh else cfg.state(proto.wheel(x["sha256"])) for x in lock_items(lk)}
    miss = [x["fn"] for x in lock_items(lk) if not os.path.isfile(out[x["sha256"]])]
    if miss:
        raise EnvError(f"wheelhouse ({wh or wheelhouse()}) is missing {len(miss)} packages: {', '.join(miss[:5])}")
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
    the table entry); store: where the packages are over there when there is a lock (pkg_rel layout: the executor's
    package dir, the hub's wheelhouse); the build checks each package's sha256 before using it; drop: once built, remove the
    packages it used from store (an executor's package dir). Also builds entries not
    yet "spec" in the table (by hand, before switching the entry; sending is unaffected)."""
    m = M.machine(name)
    v = v or variant_of(name, env)
    sp, h = load(env), vhash(env, v)
    lk = load_lock(env, v)
    if lk and store is None:
        raise EnvError(f"{env} has a lock file, so the package dir is needed")
    chk = open(check_file(env), encoding="utf-8").read()
    root, sd = sh_path(M.env_root(name)), sh_path(state_dir(m))
    conda = sh_path(m["conda"][0]) if m.get("conda") else None
    mb, mf = (shlex.quote(f + "\\n") for f in (proto.ENV_BUILDING_FMT, proto.ENV_FAILED_FMT))  # printf formats of .building / .failed
    L = ["#!/bin/bash", "set -euo pipefail", "export CUDA_VISIBLE_DEVICES=", f"ROOT={root}", f"SD={sd}",
         f"N={shlex.quote(env)}", f"H={h}", 'P="$ROOT/$N-${H:0:12}"', "T=", 'mkdir -p "$ROOT" "$SD"',
         'export CONDA_PKGS_DIRS="$ROOT/.pkgs" PIP_CACHE_DIR="$ROOT/.pip-cache"',
         f'exec > >(tee -a "$SD/$N{MK["log"]}") 2>&1', f'echo "== $(date "+%F %T") building $N ({v}, $H) on $(hostname -s)"',
         f"MB={mb} MF={mf}",
         f'printf "$MB" "$H" "$(date +%s)" > "$SD/$N{MK["building"]}"', f'rm -f "$SD/$N{MK["failed"]}"',
         f"trap 'rc=$?; if [[ $rc != 0 ]]; then printf \"$MF\" \"$H\" \"$(date +%s)\" \"$rc\" > \"$SD/$N{MK['failed']}\"; fi; "
         f"rm -f \"$SD/$N{MK['building']}\"; if [[ -n $T ]]; then rm -rf \"$T\"; fi; exit $rc' EXIT"]
    if lk:
        rows = [f"pkgs {x['sha256']} {x['fn']} {x['md5']}" for x in lk.get("conda") or []] + \
               [f"wheels {x['sha256']} {wheel_name(x)} -" for x in lk.get("pip") or []]
        req = [f"{x['name']}=={x['version']} --hash=sha256:{x['sha256']}" for x in lk.get("pip") or []]
        L += [f"BL={sh_path(store)}", 'T="$ROOT/.tmp-$N-${H:0:12}-$$"',
              f'find "$ROOT" -maxdepth 1 -name ".tmp-$N-*" -mmin +{BUILD_MIN + 60} -exec rm -rf {{}} + 2>/dev/null || true',
              'mkdir -p "$T/pkgs" "$T/wheels"', 'echo "@EXPLICIT" > "$T/explicit.txt"',
              'export CONDA_PKGS_DIRS="$T/pkgs" CONDA_OFFLINE=1 PIP_NO_INDEX=1 PIP_CONFIG_FILE=/dev/null',
              "while read -r k h fn md5; do\n"
              '  s="$BL/${h:0:2}/$h"\n'
              '  if [[ ! -f $s ]]; then echo "missing package $fn ($s)"; exit 1; fi\n'
              '  c=$(sha256sum < "$s")\n'
              '  if [[ ${c%% *} != "$h" ]]; then echo "package $fn does not match its sha256 ($s)"; exit 1; fi\n'
              '  ln -f "$s" "$T/$k/$fn" 2>/dev/null || ln -sf "$s" "$T/$k/$fn"\n'
              '  echo "$s" >> "$T/used"\n'
              '  if [[ $k == pkgs ]]; then echo "file://$T/pkgs/$fn#$md5" >> "$T/explicit.txt"; fi\n'
              "done " + heredoc("FILES_EOF", "\n".join(rows) or "#"),
              'cat > "$T/req.txt" ' + heredoc("REQ_EOF", "\n".join(req)),
              'if [[ ! -e $P/.built && $(readlink "$ROOT/$N" || true) != "$(basename "$P")" ]]; then rm -rf "$P"; fi']
    if sp.get("base"):
        act = spec_activation(name, sp["base"]) if own_base(name, env, v) else base_activation(name, sp["base"])
        L += [act, 'if [[ ! -x $P/bin/python ]]; then python -m venv --system-site-packages "$P"; fi',
              f'printf \'%s\\n\' {shlex.quote(act)} "source \'$P/bin/activate\'" > "$P/.activate"']
    else:
        if conda is None:
            raise EnvError(f"{name}'s entry has no conda, cannot build a conda env")
        if lk:
            create = 'conda create --offline -y -p "$P" --file "$T/explicit.txt" < /dev/null'
        else:
            chans = " ".join(f"-c {shlex.quote(c)}" for c in sp.get("channels") or [])
            if sp.get("override_channels"):
                chans += " --override-channels"
            pk = ([f"python={sp['python']}"] if sp.get("python") else []) + list(sp.get("conda") or [])
            create = f'conda create -y -p "$P" {chans} {" ".join(shlex.quote(x) for x in pk)} < /dev/null'
        L += [DEACT, f"CONDA_SH={conda}/etc/profile.d/conda.sh", 'source "$CONDA_SH"',
              f"if [[ ! -d $P/conda-meta ]]; then {create}; fi",
              f'printf \'%s\\n\' {shlex.quote(DEACT)} "source \'$CONDA_SH\'" "conda activate \'$P\'" > "$P/.activate"']
    L += ['source "$P/.activate"']
    if lk and lk.get("pip"):
        L += ['python -m pip install --disable-pip-version-check --no-index --no-deps --require-hashes --no-build-isolation '
              '--find-links "$T/wheels" -r "$T/req.txt"']
    elif not lk:
        L += online_lines(env, sp, v)
    code = M.code(name)
    L += [f"python3 - {sh_path(code) if code else ''} {heredoc('CHECK_EOF', chk)}",
          'echo "$H" > "$P/.built"',
          'ln -sfn "$(basename "$P")" "$ROOT/.$N.new" && mv -T "$ROOT/.$N.new" "$ROOT/$N"',
          f'echo "$H" > "$SD/$N{MK["ok"]}"', 'echo "== $(date "+%F %T") $N built and checked"']
    if lk and drop:
        L += ['xargs -r -d "\\n" rm -f < "$T/used"']
    return "\n".join(L) + "\n"


def online_lines(env, sp, v):
    """The lines that install torch and pip packages from the network when there is no lock."""
    L = []
    tv = sp.get("torch") or {}
    if tv:
        t = tv.get(v)
        if not t:
            raise EnvError(f"{env}.yml's torch has no variant {v} (have: {', '.join(tv)})")
        L += [f"python -m pip install --index-url {shlex.quote(t['index_url'])} {' '.join(shlex.quote(x) for x in t['packages'])}"]
    if sp.get("pip") or sp.get("pip_no_deps"):
        L += ["eval \"$(python - <<'PY_EOF'\n"
              "import sys\n"
              "try:\n    import torch\n    v = torch.__version__.split('+')[0].split('.')\n"
              "    print(f'SPEC_TORCH_MM={v[0]}.{v[1]}'); print('SPEC_ABI=' + ('TRUE' if torch._C._GLIBCXX_USE_CXX11_ABI else 'FALSE'))\n"
              "except ImportError:\n    print('SPEC_TORCH_MM=; SPEC_ABI=')\n"
              "print(f'SPEC_CP=cp{sys.version_info[0]}{sys.version_info[1]}')\n"
              "PY_EOF\n)\""]
    if sp.get("pip"):
        L += [f'python -m pip install {" ".join(chr(34) + x + chr(34) for x in pip_lines(sp["pip"]))}']
    if sp.get("pip_no_deps"):
        L += [f'python -m pip install --no-deps {" ".join(chr(34) + x + chr(34) for x in pip_lines(sp["pip_no_deps"]))}']
    return L


def runner(name):
    """→ (the command to run on that machine, the machine: common.run_on runs it there as mtab.via says). The command saves stdin to a temp file in
    the state dir before running it (conda and pip in the build must not read the rest of the script), and runs on the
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
    cmd = (f'mkdir -p {sd} && f=$(mktemp {sd}/.build.XXXXXX) && cat > "$f" && {{ {launch} bash "$f" < /dev/null; rc=$?; '
           f'rm -f "$f"; exit $rc; }}')
    return cmd, name


def mark(name, env, h, mode, need=0, run_op=None):
    """Before a build (with a lock) run site_ops' env_mark on that machine → dict(ok, free, need): check the free space
    against what is needed; enough writes
    .building, not enough writes .failed; clear removes the .building written this time. run_op replaces
    relay_remote.op (tests)."""
    import relay_remote as RM
    m = M.machine(name)
    data = dict(env_root=M.env_root(name), sd=state_dir(m), env=env, hash=h, mode=mode, need=int(need))
    try:
        return (run_op or RM.op)(name, "env_mark", data)
    except RuntimeError as e:
        raise EnvError(f"could not check the free space on {name}: {e}") from None


def build(name, env, dry=False, run=None, timeout=BUILD_TIMEOUT, v=None, say=print, run_op=None):
    """Build env on that machine → (exit code, the last lines of output). dry: return the command and script only. v:
    variant (default from the table entry). With a lock: check the space first (not enough → no build, write .failed,
    exit 1); for an executor the hub first pushes the packages from its wheelhouse into the executor's package dir
    (site_ops push into pkgs); any not put there → EnvError, no build. A machine not reachable now
    (relay_remote.unreachable) → EnvError (no fresh connection). run(machine, command, timeout, input=) → (rc, out, err)
    runs the build there (default common.run_on); run_op replaces relay_remote.op (tests)."""
    import relay_remote as RM
    m = M.machine(name)
    v = v or variant_of(name, env)
    lk = load_lock(env, v)
    relay = M.is_exec(name)
    if lk and m.get("ssh") and not relay:
        raise EnvError(f"{env} has a lock file, so it only builds on the hub and on executors; {name} is neither")
    store = (RM.root(name) + "/" + ROOT["pkgs"] if relay else wheelhouse()) if lk else None
    files = lock_files(lk) if lk else {}
    script = build_script(name, env, v, store, drop=relay)
    cmd, where = runner(name)
    if dry:
        pre = f"first put {len(files)} packages into {store} from {M.hub()}'s wheelhouse\n" if lk and relay else ""
        return 0, pre + f"run on {where}: {cmd}\n" + script
    why = RM.unreachable(name)
    if why:
        raise EnvError(f"{name} is not reachable now ({why}), not building this time")
    import common as C
    run = run or C.run_on
    h = vhash(env, v)

    def go():
        rc, out, err = run(where, cmd, timeout, input=script)
        return rc, "\n".join((out + err).strip().splitlines()[-15:])
    if not lk:
        return go()
    r = mark(name, env, h, "reserve", lock_need(lk), run_op)
    if not r.get("ok"):
        return 1, f"{name} has no space, did not build {env}: needs {r['need'] / 1e9:.1f} GB, {r['free'] / 1e9:.1f} GB free"
    if not relay:
        return go()
    import relay_transfer as RT
    try:
        bad = (run_op or RM.op)(M.hub(), "push", dict(to=name, files=[[pkg_rel(k), p] for k, p in sorted(files.items())], into="pkgs"),
                                timeout=RT.MOVE_TIMEOUT, say=say)
        if bad:
            fns = {pkg_rel(x["sha256"]): x["fn"] for x in lock_items(lk)}
            raise RuntimeError(f"{len(bad)} of {len(files)} not transferred: {', '.join(sorted(fns.get(r, r) for r in bad)[:5])}")
    except (RuntimeError, OSError) as e:
        mark(name, env, h, "clear", run_op=run_op)
        raise EnvError(f"packages were not put on {name}: {e}") from None
    return go()


# ---------------- states ----------------
STATUS_SH = rf'''for n in "$@"; do
  ok=$(head -n1 "$SD/$n{MK['ok']}" 2>/dev/null | tr -d '|' || true); fl=$(head -n1 "$SD/$n{MK['failed']}" 2>/dev/null | tr -d '|' || true)
  bd=$(head -n1 "$SD/$n{MK['building']}" 2>/dev/null | tr -d '|' || true); ln=0; [[ -e $ROOT/$n/.activate ]] && ln=1
  echo "ENV|$n|$ok|$fl|$bd|$ln"
done
echo "NOW|$(date +%s)"
'''


def rows_of(txt):
    """STATUS_SH's output → ({env: dict(ok, failed, building, active)}, the time over there)."""
    now, rows = time.time(), {}
    for ln in txt.splitlines():
        p = ln.split("|")
        if p[0] == "NOW" and len(p) > 1 and p[1].isdigit():
            now = int(p[1])
        elif p[0] == "ENV" and len(p) == 6:
            rows[p[1]] = dict(ok=p[2], failed=p[3], building=p[4], active=p[5] == "1")
    return rows, now


def classify(rows, want, now):
    """{env: the remote marker files} + {env: variant} → {env: state} (values in proto.ENV_STATE)."""
    out = {}
    for k, v in want.items():
        r = rows.get(k) or {}
        h, bd, fl = vhash(k, v), (r.get("building") or "").split(), (r.get("failed") or "").split()
        if bd:
            age = now - int(bd[1]) if len(bd) > 1 and bd[1].isdigit() else 0
            out[k] = ES["building"] if age < STALE_S else ES["stopped"]
        elif (r.get("ok") or "").strip() == h and r.get("active"):
            out[k] = ES["ok"]
        elif fl and fl[0] == h:
            out[k] = ES["nospace"] if len(fl) > 2 and fl[2] == proto.ENV_NOSPACE else ES["failed"]
        elif r.get("ok"):
            out[k] = ES["changed"]
        else:
            out[k] = ES["missing"]
    return out


def read_rows(name, envs_, run=None):
    """→ (the remote marker files, the time over there); unreachable (relay_remote.unreachable) → None. run: as build takes it."""
    m = M.machine(name)
    if not envs_:
        return {}, time.time()
    import relay_remote as RM
    if run is None and RM.unreachable(name):
        return None
    import common as C
    run = run or C.run_on
    sh = f"ROOT={sh_path(M.env_root(name))}; SD={sh_path(state_dir(m))}\n" + STATUS_SH
    cmd = f"bash -s -- {' '.join(shlex.quote(s) for s in envs_)}"
    rc, txt, _ = run(name, cmd, 120, input=sh)
    return None if rc else rows_of(txt)


def states(name, run=None):
    """→ {env: state}, read only: the spec envs this machine needs (wanted, base envs first, then spec entries without a spec);
    conda / venv entries: not spec-built. Unreachable → None."""
    m = M.machine(name)
    envs = m.get("envs") or {}
    out = {k: ES["not_spec"] for k, e in envs.items() if not M.is_spec(e)}
    want = wanted(name)
    want.update({k: M.spec_variant(name, k) for k, e in envs.items() if M.is_spec(e) and k not in want})
    if not want:
        return out
    got = read_rows(name, list(want), run)
    if got is None:
        return None
    out.update(classify(got[0], want, got[1]))
    return out


def base_of(name, env, v):
    """The env that env builds on here when that base is built from its spec on this machine (own_base); else None."""
    try:
        b = load(env).get("base")
        return b if b and own_base(name, env, v) else None
    except Exception:  # noqa: BLE001  a bad spec or lock: the build reports it
        return None


def wanted(name):
    """{env: variant} this machine needs built (base envs first): the entries' "spec" envs; a base also counts when it has a
    spec. Envs without a spec do not."""
    out = {}
    todo = [(k, M.spec_variant(name, k)) for k, e in (M.machine(name).get("envs") or {}).items() if M.is_spec(e)]

    def add(k, v, depth=0):
        if k in out or depth > 5 or M.spec_hash(k) is None:
            return
        b = base_of(name, k, v)
        if b:
            add(b, variant_of(name, b), depth + 1)
        out[k] = v
    for k, v in todo:
        add(k, v)
    return out


def not_ready(name, rows, now):
    """{env: state} of the envs this machine needs (wanted) that are not ok; rows, now: the marker files read there (the
    status read's envs_st, or read_rows)."""
    return {k: s for k, s in classify(rows, wanted(name), now).items() if s != ES["ok"]}


def todo(name, st, envs=None):
    """→ [(env, variant)] one taskq site env builds, in order: the named envs (in wanted's order, base envs first), or with
    none named every env this machine needs whose state (st: states) is not ok."""
    want = wanted(name)
    if not envs:
        return [(k, v) for k, v in want.items() if st.get(k) != ES["ok"]]
    order = list(want)
    return [(k, want.get(k) or variant_of(name, k)) for k in sorted(dict.fromkeys(envs), key=lambda k: order.index(k) if k in order else len(order))]

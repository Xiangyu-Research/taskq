#!/usr/bin/env python3
"""Tests sites/envlock.py with fake downloads, micromamba and pip (Locker's run and get replaced), offline. --real: really
lock a tiny Python env with only six and a tiny conda env (real standalone Python, micromamba and pip, fetched into a temp dir).

    python3 sites/test_envlock.py [--real]
"""
import glob
import hashlib
import io
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import sys
import urllib.error
import zipfile
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import common as C  # noqa: E402
import envlock as L  # noqa: E402
M = L.M
EV = L.EV

ok = fixture.ok


def sha(b):
    return hashlib.sha256(b).hexdigest()


def md5(b):
    return hashlib.md5(b).hexdigest()


def torch_zip(abi):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        zi = zipfile.ZipInfo("torch/share/cmake/Torch/TorchConfig.cmake", date_time=(1980, 1, 1, 0, 0, 0))
        z.writestr(zi, f'set(TORCH_CXX_FLAGS "-D_GLIBCXX_USE_CXX11_ABI={abi}")\n')
    return buf.getvalue()


def pbs_python(ver, evil=False):
    mm_ = ".".join(ver.split(".")[:2])
    m = [("python/bin/python" + mm_, f"#!/bin/sh\necho {ver}\n".encode()), ("python/bin/python3", ("link", "python" + mm_)),
         (f"python/lib/python{mm_}/os.py", b"")]
    return fixture.tar_bytes(m + ([("python/../evil", b"x")] if evil else []), "w:gz")


def pbs_fn(ver, tag, stripped=True, arch="x86_64"):
    return f"cpython-{ver}+{tag}-{arch}-unknown-linux-gnu-install_only{'_stripped' if stripped else ''}.tar.gz"


def pbs_url(tag, fn):
    return f"{L.PBS}/releases/download/{tag}/{fn.replace('+', '%2B')}"


FILES, MISSING = {}, set()
NEW, GONE, OLD, OLDEST = "20261124", "20260601", "20230726", "20230101"
FILES[L.PBS_TAGS] = json.dumps([{"name": t} for t in (OLD, NEW, OLDEST, GONE)]).encode()
SUMS = {NEW: [], OLD: [], OLDEST: []}


def release(tag, ver, stripped=True, body=None, listed=None, arch="x86_64"):
    fn = pbs_fn(ver, tag, stripped, arch)
    b = body if body is not None else pbs_python(ver)
    FILES[pbs_url(tag, fn)] = b
    SUMS[tag].append(f"{listed or sha(b)}  {fn}")


release(NEW, "3.11.18", stripped=False, body=b"unstripped")
release(NEW, "3.11.18")
release(NEW, "3.11.18", arch="aarch64", body=b"arm")
release(NEW, "3.11.9", body=b"lower patch")
release(NEW, "3.12.16")
release(NEW, "3.13.10", stripped=False, body=pbs_python("3.13.10", evil=True))
release(NEW, "3.14.1", stripped=False, listed="0" * 64)
SUMS[NEW].append(f"{'1' * 64}  cpython-3.10.20+{NEW}-x86_64-unknown-linux-gnu-pgo+lto-full.tar.zst")
release(OLD, "3.10.12", stripped=False)
release(OLD, "3.11.4", stripped=False, body=b"old unstripped")
release(OLD, "3.11.4")
release(OLDEST, "3.9.0", arch="aarch64", body=b"arm only")
for tag, lines in SUMS.items():
    FILES[f"{L.PBS}/releases/download/{tag}/SHA256SUMS"] = ("\n".join(lines) + "\n").encode()
MISSING.add(f"{L.PBS}/releases/download/{GONE}/SHA256SUMS")
MM_BIN = b"#!/bin/sh\necho micromamba 2.10.0\n"
MM_URL = "https://conda.anaconda.org/conda-forge/linux-64/micromamba-2.10.0-0.tar.bz2"
MM = fixture.tar_bytes([("info/index.json", b"{}"), ("bin/micromamba", MM_BIN)], "w:bz2")


def content(url):
    if url.startswith("file://"):
        return Path(url[7:]).read_bytes()
    if url in FILES:
        return FILES[url]
    if "/torch-" in url:
        return torch_zip(1 if "cu128" in url else 0)
    return url.encode()


# fake package index: name -> (version, deps, kind); kind wheel / pure (source only, pure Python) / compiled (source only, needs compiling)
INDEX = {
    "six": ("1.16.0", [], "wheel"), "numpy": ("2.0.0", [], "wheel"), "newpkg": ("1.0", ["six"], "wheel"),
    "purepkg": ("1.0", ["six"], "pure"), "cext": ("2.0", [], "compiled"),
}
TORCH = {"cu121": "2.5.1+cu121", "cu128": "2.7.1+cu128"}
CONDA_PKGS = [("r-base", "4.4.3", "h1_0", "linux-64"), ("font-ttf-dejavu", "2.37", "hab_0", "noarch")]
CALLS, GETS = [], []


def site_packages(rvpy):
    rv = os.path.dirname(os.path.dirname(rvpy))
    return glob.glob(os.path.join(rv, "lib", "python*", "site-packages"))[0]


def installed(spd):
    out = {}
    for d in glob.glob(os.path.join(spd, "*.dist-info")):
        n, v = os.path.basename(d)[:-len(".dist-info")].rsplit("-", 1)
        out[L.canon(n)] = v
    return out


VALUED = {"--report", "--only-binary", "--python-version", "--implementation", "--abi", "--platform", "--index-url",
          "--find-links", "--no-binary", "--python", "--wheel-dir"}


def parse(args):
    opts, pos, i = {}, [], 0
    while i < len(args):
        a = args[i]
        if a in VALUED:
            opts.setdefault(a, []).append(args[i + 1])
            i += 2
        elif a.startswith("-"):
            opts[a] = True
            i += 1
        else:
            pos.append(a)
            i += 1
    return opts, pos


def item(name, ver, url, hashed=True):
    ai = {"hashes": {"sha256": sha(content(url))}} if hashed else {}
    return dict(metadata=dict(name=name, version=ver), download_info=dict(url=url, archive_info=ai), requested=True)


PIPV = ["99.1"]


def fake_pip(cmd, env):
    i = cmd.index("pip") + 1
    g, rest = parse(cmd[i:i + 6])
    sub = next(a for a in cmd[i:] if a in ("install", "wheel", "--version"))
    if sub == "--version":
        return 0, f"pip {PIPV[0]} from x\n", ""
    if "--upgrade" in cmd:
        CALLS.append(("upgrade", cmd))
        PIPV[0] = "26.0"
        return 0, "", ""
    o, reqs = parse(cmd[cmd.index(sub) + 1:])
    if sub == "wheel":
        src = reqs[0]
        n, v = re.match(r"(.+)-([^-]+)\.tar\.gz$", os.path.basename(src)).groups()
        CALLS.append(("wheel", env.get("SOURCE_DATE_EPOCH")))
        tag = "py3-none-any" if INDEX[n][2] == "pure" else "cp311-cp311-linux_x86_64"
        os.makedirs(o["--wheel-dir"][0], exist_ok=True)
        open(os.path.join(o["--wheel-dir"][0], f"{n}-{v}-{tag}.whl"), "wb").write(b"built " + n.encode())
        return 0, "", ""
    spd = site_packages(g["--python"][0])
    have = installed(spd)
    rpt = o["--report"][0]
    if "--no-binary" in o:
        n = re.split(r"[=<>!~]", reqs[0])[0]
        CALLS.append(("sdist", n))
        if n not in INDEX:
            return 1, "", f"ERROR: No matching distribution found for {reqs[0]}\n"
        v = INDEX[n][0]
        json.dump(dict(install=[item(n, v, f"https://files/{n}-{v}.tar.gz")]), open(rpt, "w"))
        return 0, "", ""
    CALLS.append(("install", cmd))
    fl = o.get("--find-links", [None])[0]
    local = {re.match(r"([^-]+)-", f).group(1): f for f in os.listdir(fl)} if fl and os.path.isdir(fl) else {}
    out, todo, seen = [], list(reqs), set()
    while todo:
        r = todo.pop(0)
        if r.startswith("https://"):
            fn = r.rsplit("/", 1)[1]
            n, v = fn.split("-")[:2]
            out.append(item(n, v, r, hashed=False))
            continue
        n = re.split(r"[=<>!~]", r)[0]
        if L.canon(n) in seen:
            continue
        seen.add(L.canon(n))
        pin = r.split("==")[1] if "==" in r else None
        if n == "torch":
            vv = TORCH[o["--index-url"][0].rsplit("/", 1)[1]]
            if have.get("torch") == vv:
                continue
            out.append(item("torch", vv, f"{o['--index-url'][0]}/torch-{vv}-cp311-cp311-linux_x86_64.whl"))
            todo += [] if "--no-deps" in o else ["numpy"]
            continue
        if n not in INDEX:
            return 1, "", f"ERROR: No matching distribution found for {r}\n"
        v, deps, kind = INDEX[n]
        if have.get(L.canon(n)) and (pin is None or have[L.canon(n)] == pin):
            continue
        if kind == "wheel":
            out.append(item(n, v, f"https://files/{n}-{v}-py3-none-any.whl"))
        elif n in local:
            out.append(item(n, v, "file://" + os.path.join(fl, local[n])))
        else:
            return 1, "", f"ERROR: Could not find a version that satisfies the requirement {r} (from versions: none)\n" \
                          f"ERROR: No matching distribution found for {r}\n"
        todo += [] if "--no-deps" in o else deps
    json.dump(dict(version="1", install=out), open(rpt, "w"))
    return 0, "", ""


def fake_micromamba(cmd, env):
    CALLS.append(("micromamba", cmd, env))
    link = []
    for n, v, b, sd in CONDA_PKGS:
        url = f"https://conda.anaconda.org/conda-forge/{sd}/{n}-{v}-{b}.conda"
        link.append(dict(name=n, version=v, build_string=b, channel="conda-forge", subdir=sd, url=url, fn=url.rsplit("/", 1)[1],
                         size=len(content(url)), md5=md5(content(url)), sha256=sha(content(url))))
    return 0, json.dumps(dict(success=True, dry_run=True, actions=dict(LINK=link, FETCH=link, PREFIX=cmd[cmd.index("-p") + 1]))), ""


def fake_run(cmd, env=None):
    env = env or {}
    if os.path.basename(cmd[0]) == "micromamba" and "--dry-run" in cmd:
        return fake_micromamba(cmd, env)
    if cmd[1:3] == ["-m", "venv"]:
        os.makedirs(os.path.join(cmd[-1], "lib", "python3.11", "site-packages"))
        return 0, "", ""
    if cmd[1:3] == ["-m", "pip"]:
        return fake_pip(cmd, env)
    raise AssertionError(f"unexpected command {cmd}")


def fake_get(url, dest):
    GETS.append(url)
    if url in MISSING:
        raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
    if url == L.MICROMAMBA:
        open(dest, "wb").write(MM)
        return MM_URL
    open(dest, "wb").write(content(url))
    return url


d = fixture.tmpdir(prefix="envlock.")
SPECS = os.path.join(d, "specs")
HOME = os.path.join(d, "home")
os.environ["TASKQ_STATE"] = HOME
os.makedirs(SPECS)
M.SPECS = SPECS


def spec(name, text):
    open(os.path.join(SPECS, f"{name}.yml"), "w").write(text)
    open(os.path.join(SPECS, f"{name}.check.py"), "w").write("print('ok')\n")


def unspec(name):
    for p in glob.glob(os.path.join(SPECS, f"{name}.*")):
        os.remove(p)


def raises(f, *a):
    try:
        f(*a)
        return None
    except (L.LockError, EV.EnvError) as e:
        return str(e)


spec("base", "python: \"3.11\"\ntorch:\n  default:\n    index_url: https://dl/cu121\n"
             "    packages: [torch==2.5.1]\n  cu128:\n    index_url: https://dl/cu128\n    packages: [torch==2.7.1]\n"
             "pip:\n  - six==1.16.0\n  - purepkg==1.0\n")
spec("layer", "base: base\npip:\n  - six==1.16.0\n  - newpkg==1.0\n")
spec("ext", "base: base\npip_no_deps:\n  - https://gh/rel/mamba-1.0+cu12torch{torch_mm}cxx11abi{abi}-{cp}-{cp}-linux_x86_64.whl\n")
spec("bad", "python: \"3.11\"\npip:\n  - cext==2.0\n")
spec("exact", "python: \"3.11.4\"\npip:\n  - six==1.16.0\n")
spec("stats", "channels: [conda-forge]\nconda:\n  - r-base=4.4.3\n")
LOG = []
lk = L.Locker(run=fake_run, get=fake_get, home=HOME, log=LOG.append, build_sdist=True)
lk0 = L.Locker(run=fake_run, get=fake_get, home=HOME, log=lambda m: None)  # no --build-sdist

# Cache checks use only synthetic bytes and an injected offline downloader.
cache_src = Path(d) / "cache-fixture"
cache_src.write_bytes(b"wheel bytes!")
cache_digest, cache_size = lk.store(cache_src)
cache_file = Path(lk.path(cache_digest))
tree_gets = []


def restore_fixture(url, path):
    tree_gets.append(url)
    Path(path).write_bytes(cache_src.read_bytes())


repair_locker = L.Locker(get=restore_fixture, home=HOME)
url = "fixture://wheel"
ok("a verified cache hit needs no download", repair_locker.fetch(url, cache_digest) == (cache_digest, cache_size)
   and not tree_gets)
cache_file.write_bytes(b"x" * cache_size)
ok("same-size cache corruption is repaired from verified downloaded bytes", repair_locker.fetch(url, cache_digest) == (cache_digest, cache_size)
   and tree_gets == [url] and cache_file.read_bytes() == cache_src.read_bytes())
cache_file.write_bytes(b"x")
local_record = dict(fn="fixture.whl", sha256=cache_digest, size=cache_size)
ok("corrupt locally built wheel fails before a lock can reference it", "missing or corrupt" in
   (raises(repair_locker.fetch_all, [local_record]) or "") and cache_file.read_bytes() == b"x")
ok("a verified original local copy repairs a truncated cache entry", repair_locker.store(cache_src) == (cache_digest, cache_size)
   and cache_file.read_bytes() == cache_src.read_bytes())

# ---------- platforms ----------
pl = L.pip_platforms("2.34")
ok("manylinux ladder: from 2_34 down to 2_17 one by one, then manylinux2014, the old names and linux_x86_64",
   pl[0] == "manylinux_2_34_x86_64" and "manylinux_2_28_x86_64" in pl and "manylinux_2_17_x86_64" in pl
   and "manylinux2014_x86_64" in pl and pl[-1] == "linux_x86_64" and len([p for p in pl if p.startswith("manylinux_2_")]) == 18 + 2)
ok("nothing in the ladder is newer than the cap", not any(re.fullmatch(r"manylinux_2_(\d+)_x86_64", p) and int(p.split("_")[2]) > 34 for p in pl))

# ---------- finding a standalone Python ----------
fp = L.Locker(run=fake_run, get=fake_get, home=HOME, log=lambda m: None)
e311 = fp.find_python("3.11")
ok("X.Y: the highest patch (by number, 3.11.18 over 3.11.9) in the newest release, the stripped x86_64 install_only file",
   (e311["version"], e311["release"], e311["fn"]) == ("3.11.18", NEW, pbs_fn("3.11.18", NEW)), e311)
ok("the entry: URL under the release (+ quoted), sha256 from SHA256SUMS, size filled in when fetched",
   e311["url"] == pbs_url(NEW, pbs_fn("3.11.18", NEW)) and e311["sha256"] == sha(FILES[e311["url"]])
   and e311["size"] is None and set(L.P.LOCK_PYTHON) <= set(e311))
e4 = fp.find_python("3.11.4")
ok("X.Y.Z: exact, from an older release; stripped preferred there too", (e4["version"], e4["release"], e4["fn"]) == ("3.11.4", OLD, pbs_fn("3.11.4", OLD)))
e10 = fp.find_python("3.10")
ok("a release without SHA256SUMS (404) is skipped; only an unstripped file → that one; a non-install_only file is ignored",
   (e10["version"], e10["release"], e10["fn"]) == ("3.10.12", OLD, pbs_fn("3.10.12", OLD, stripped=False))
   and f"{L.PBS}/releases/download/{GONE}/SHA256SUMS" in GETS)
ok("3.1 matches neither 3.10 nor 3.11", "Python 3.1 " in (raises(fp.find_python, "3.1") or ""))
ok("no release has it for x86_64 Linux (only aarch64) → LockError naming the version", "Python 3.9 for x86_64 Linux" in (raises(fp.find_python, "3.9") or ""))
ok("the release list and each SHA256SUMS are read once per run", GETS.count(L.PBS_TAGS) == 1
   and GETS.count(f"{L.PBS}/releases/download/{NEW}/SHA256SUMS") == 1)
e500 = L.Locker(run=fake_run, get=lambda url, dest: (_ for _ in ()).throw(urllib.error.HTTPError(url, 500, "boom", None, None)), home=HOME, log=lambda m: None)
ok("other HTTP errors are an error, not 'not there'", "could not download" in (raises(e500.find_python, "3.11") or ""))
py = fp.python(dict(e311))
ok("python: the tarball is unpacked once under envlock/, top dir stripped, bin/python3 (a link) is there",
   py == os.path.join(HOME, "envlock", f"python-3.11.18-{e311['sha256'][:12]}", "bin", "python3") and os.path.isfile(py)
   and os.path.islink(py) and open(py).read() == "#!/bin/sh\necho 3.11.18\n")
e14 = fp.find_python("3.14")
ok("a tarball not matching its SHA256SUMS line → sha256 mismatch, nothing stored", "sha256 mismatch" in (raises(fp.python, e14) or "")
   and not os.path.exists(fp.path("0" * 64)))
e13 = fp.find_python("3.13")
ok("a tarball with a path outside its dir → cannot unpack, nothing written outside, no Python dir",
   "cannot unpack" in (raises(fp.python, e13) or "") and not os.path.exists(os.path.join(HOME, "envlock", "evil"))
   and not os.path.isdir(os.path.join(HOME, "envlock", f"python-3.13.10-{e13['sha256'][:12]}")))

# ---------- micromamba ----------
me, mb = fp.micromamba()
ok("micromamba: the redirect's final URL gives fn and version; size, md5 and sha256 are the package's",
   me == dict(version="2.10.0", url=MM_URL, fn="micromamba-2.10.0-0.tar.bz2", size=len(MM), md5=md5(MM), sha256=sha(MM))
   and set(L.P.LOCK_MICROMAMBA) <= set(me) and C.sha256(fp.path(me["sha256"])) == me["sha256"])
ok("micromamba: only bin/micromamba is unpacked, under envlock/", mb == os.path.join(HOME, "envlock", f"micromamba-{sha(MM)[:12]}", "bin", "micromamba")
   and open(mb, "rb").read() == MM_BIN and os.listdir(os.path.dirname(os.path.dirname(mb))) == ["bin"])
ok("micromamba: fetched once per run", fp.micromamba()[0] is me and GETS.count(L.MICROMAMBA) == 1)
wrong = L.Locker(run=fake_run, get=lambda url, dest: (open(dest, "wb").write(b"x"), "https://example.org/other.zip")[1], home=HOME, log=lambda m: None)
ok("a redirect to something that is no micromamba package → error, nothing left in the wheelhouse's tmp",
   "not a micromamba .tar.bz2 package" in (raises(wrong.micromamba) or "") and os.listdir(os.path.join(HOME, L.P.WHEELHOUSE, "tmp")) == [])
nosolve = L.Locker(run=lambda cmd, env=None: (1, json.dumps(dict(success=False, message="nothing provides r-nope")), ""), get=fake_get, home=HOME, log=lambda m: None)
ok("micromamba cannot solve → error with its message", "nothing provides r-nope" in (raises(nosolve.conda_solve, {"channels": ["c"], "conda": ["r-nope"]}, "2.34") or ""))

# ---------- spec kinds ----------
spec("flt", "python: 3.10\n")
ok("python unquoted (YAML reads 3.10 as 3.1) → refused, asks for quotes", "in quotes" in (raises(lk.lock, "flt") or ""))
unspec("flt")

# ---------- source packages are built only with --build-sdist ----------
h0 = EV.spec_hash("base")
e = raises(lk0.lock, "base")
ok("without --build-sdist: a req with only a source package is an error naming it and the flag",
   e and "purepkg==1.0" in e and "--build-sdist" in e, e)
ok("without --build-sdist: nothing of the source package is fetched or run (no metadata dry run, no wheel build)",
   not any(c[0] in ("sdist", "wheel") for c in CALLS) and not os.path.isdir(os.path.join(HOME, L.P.WHEELHOUSE, "built")))
ok("without --build-sdist: the failure writes no lock", not os.path.exists(M.lock_path("base")))
CALLS.clear()

# ---------- a Python env ----------
p, base = lk.lock("base")
cmds = [c[1] for c in CALLS if c[0] == "install"]
ok("pip runs on the standalone Python unpacked under envlock/", cmds and all(c[0] == py for c in cmds))
ok("pip: every call has --only-binary :all:, --python-version 3.11, --abi cp311 and the whole platform ladder",
   cmds and all(" --only-binary :all: " in " ".join(c) + " " and "--python-version 3.11" in " ".join(c)
                and "--abi cp311" in " ".join(c) and all(f"--platform {x}" in " ".join(c) for x in pl) for c in cmds))
ok("the torch step uses only the variant's index", any("https://dl/cu121" in c and "torch==2.5.1" in c for c in cmds))
ok("no micromamba for a Python env", not any(c[0] == "micromamba" for c in CALLS))
ok("lock file name <name>.<variant>.lock.json", os.path.basename(p) == "base.default.lock.json")
ok("the lock keys, format 2", set(L.P.LOCK_TOP) <= set(base) and base["format"] == L.P.LOCK_FORMAT == 2 and base["base"] is None
   and base["micromamba"] is None and base["conda"] == [])
ok("the python entry: 3.11.18 from the newest release, with sha256 and size of the tarball",
   base["python"] == dict(e311, size=len(FILES[e311["url"]])) and C.sha256(lk.path(base["python"]["sha256"])) == base["python"]["sha256"])
names = [x["name"] for x in base["pip"]]
ok("pip: torch, its deps and the pip packages are there", names == ["torch", "numpy", "six", "purepkg"], names)
ok("pip entries have all fields, sha256 is the file's", all(set(L.P.LOCK_PIP) <= set(x) for x in base["pip"])
   and all(os.path.isfile(lk.path(x["sha256"])) and C.sha256(lk.path(x["sha256"])) == x["sha256"] for x in base["pip"]))
pp = next(x for x in base["pip"] if x["name"] == "purepkg")
ok("pure Python with only a source package: wheel built locally, url null, built_from is the source package", pp["url"] is None
   and pp["built_from"] == "https://files/purepkg-1.0.tar.gz" and pp["fn"] == "purepkg-1.0-py3-none-any.whl"
   and open(lk.path(pp["sha256"]), "rb").read() == b"built purepkg")
wheel = Path(d) / pp["fn"]
local = {}
lk.link_wheel(d, local, pp)
foreign = item("purepkg", "1.0", (Path(HOME) / pp["fn"]).as_uri(), hashed=False)
ok("a same-named file outside this solve cannot borrow the built wheel's identity",
   "not built here" in (raises(lk.entries, [foreign], local) or ""))
wheel.write_bytes(b"changed")
ok("the pip report must identify the exact wheel made available for this solve",
   "different local wheel" in (raises(lk.entries, [item("purepkg", "1.0", wheel.as_uri())], local) or ""))
ok("two different packages with one filename cannot silently replace each other",
   "conflicting" in (raises(lk.link_wheel, d, local, dict(pp, sha256=sha(b"changed"))) or ""))
ok("SOURCE_DATE_EPOCH is set when building the wheel", ("wheel", L.SOURCE_EPOCH) in CALLS)
ok("platform info goes into the lock", base["platform"] == dict(glibc_floor="2.34", pip_platforms=pl, python="3.11", python_full="3.11.18",
                                                                implementation="cp", abi="cp311", conda_subdir=None), base["platform"])
ok("tools: the pip that resolved, no micromamba", base["tools"] == dict(micromamba=None, pip="99.1"))
ok("spec_sha256 = the spec's sha256", base["spec_sha256"] == sha(open(os.path.join(SPECS, "base.yml"), "rb").read()))
ok("the lock is one the build accepts", raises(EV.load_lock, "base", "default") is None)
PIPV[0] = "23.2.1"
CALLS.clear()
old = L.Locker(run=fake_run, get=fake_get, home=HOME, log=lambda m: None, build_sdist=True)
_, ob = old.lock("base")
_, ob2 = old.lock("base")
up = [c[1] for c in CALLS if c[0] == "upgrade"]
ok(f"a bundled pip older than {L.PIP_MIN} (23.2.1): upgraded once in the unpacked Python before resolving, tools records the new one",
   len(up) == 1 and up[0][0] == py and up[0][-1] == f"pip>={L.PIP_MIN}" and "install" in up[0]
   and CALLS.index(("upgrade", up[0])) < min(i for i, c in enumerate(CALLS) if c[0] == "install")
   and ob["tools"]["pip"] == ob2["tools"]["pip"] == "26.0" and ob["pip"] == base["pip"], (up, ob["tools"]))
PIPV[0] = "99.1"
p, base = lk.lock("base")  # back to the pip 99.1 lock the checks below compare with
_, ex = lk.lock("exact")
ok("python X.Y.Z: that exact Python from an older release; pip resolves for it",
   (ex["python"]["version"], ex["python"]["release"]) == ("3.11.4", OLD) and ex["platform"]["python_full"] == "3.11.4"
   and [x["name"] for x in ex["pip"]] == ["six"] and raises(EV.load_lock, "exact", "default") is None)

# ---------- a conda env ----------
CALLS.clear()
_, st = lk.lock("stats")
mc = [c for c in CALLS if c[0] == "micromamba"]
ok("conda: micromamba dry run for linux-64 with the spec's channels only, CONDA_OVERRIDE_GLIBC = the cap, its own root prefix",
   len(mc) == 1 and mc[0][1][0] == mb and mc[0][1][1:4] == ["create", "--dry-run", "--json"]
   and "--platform linux-64" in " ".join(mc[0][1]) and "-c conda-forge --override-channels r-base=4.4.3" in " ".join(mc[0][1])
   and mc[0][2] == dict(CONDA_OVERRIDE_GLIBC="2.34", MAMBA_ROOT_PREFIX=os.path.join(HOME, "envlock", "mamba")), mc)
ok("conda: no pip, no python entry", st["pip"] == [] and st["python"] is None and st["base"] is None
   and not any(c[0] == "install" for c in CALLS))
ok("conda: micromamba entry, packages in LINK order with all fields, files in the wheelhouse",
   st["micromamba"] == me and [c["name"] for c in st["conda"]] == ["r-base", "font-ttf-dejavu"]
   and all(set(L.P.LOCK_CONDA) <= set(c) and C.sha256(lk.path(c["sha256"])) == c["sha256"] for c in st["conda"]))
ok("conda: platform and tools", st["platform"] == dict(glibc_floor="2.34", pip_platforms=None, python=None, python_full=None,
                                                         implementation=None, abi=None, conda_subdir="linux-64")
   and st["tools"] == dict(micromamba="2.10.0", pip=None), st["platform"])
ok("conda: the lock is one the build accepts", raises(EV.load_lock, "stats", "default") is None)
path = Path(M.lock_path("stats"))
before = path.read_bytes()
original_solve = lk.conda_solve
try:
    for key_to_omit in ("md5", "sha256"):
        lk.conda_solve = lambda sp, floor: [{k: v for k, v in e.items() if k != key_to_omit}
                                             for e in original_solve(sp, floor)]
        _, rebuilt = lk.lock("stats")
        ok("conda: a solver record with only one digest gets both: " + key_to_omit,
           len(rebuilt["conda"]) > 0 and all(e["md5"] and e["sha256"] for e in rebuilt["conda"])
           and EV.load_lock("stats", "default") == rebuilt)
    snapshot = path.read_bytes()
    lk.conda_solve = lambda sp, floor: [dict(e, md5="0" * 32) for e in original_solve(sp, floor)]
    msg = raises(lk.lock, "stats") or ""
    ok("conda: inconsistent digests do not replace the previous valid lock", "md5 mismatch" in msg
       and path.read_bytes() == snapshot, msg)
    lk.conda_solve = lambda sp, floor: [dict(e, fn="bad/name") for e in original_solve(sp, floor)]
    ok("conda: output rejected by the build-time validator cannot replace the prior lock",
       "bad sha256, fn or size" in (raises(lk.lock, "stats") or "") and path.read_bytes() == snapshot)
finally:
    lk.conda_solve = original_solve
    path.write_bytes(before)


# ---------- hashes ----------
yml = open(os.path.join(SPECS, "base.yml"), "rb").read()
canon = json.dumps({k: v for k, v in base.items() if k != "created"}, sort_keys=True, separators=(",", ":"),
                   ensure_ascii=False).encode()
ok("with a lock the hash = sha256(spec + lock without created)", EV.spec_hash("base") == sha(yml + canon) != h0)
ok("an unlocked variant has no buildable version", h0 is None and EV.spec_hash("base", "cu128") is None)
ok("no such spec → None", EV.spec_hash("no-such-spec") is None)
first = open(p).read()
os.utime(p)
CALLS.clear()
lk.lock("base")
again = open(p).read()
strip = lambda t: re.sub(r'"created": "[^"]*"', "", t)  # noqa: E731
ok("locking the same input again: the file is the same except created, the hash does not change", strip(first) == strip(again) and EV.spec_hash("base") == sha(yml + canon))
ok("the second run builds no wheel (it uses the record in wheelhouse/built)", not any(c[0] == "wheel" for c in CALLS))
ok("the helper Python is unpacked once", sum(m.startswith("unpacking Python") for m in LOG) <= 1)
CALLS.clear()
lk0.lock("base")
ok("without --build-sdist a wheel built earlier is still used: same lock, nothing of the source package fetched or run",
   strip(open(p).read()) == strip(first) and not any(c[0] in ("sdist", "wheel") for c in CALLS))
ok(".lock.json is not taken as a spec", L.spec_names() == ["bad", "base", "exact", "ext", "layer", "stats"] and glob.glob(os.path.join(SPECS, "*.lock.json")))
lk.lock("base", "cu128")
ok("variant cu128: torch switched to the cu128 one", next(x for x in json.load(open(M.lock_path("base", "cu128")))["pip"]
                                         if x["name"] == "torch")["version"] == "2.7.1+cu128")

# ---------- venv (base) ----------
CALLS.clear()
p2, lay = lk.lock("layer")
ok("venv: records only what the base lacks (same six version is not recorded)", [x["name"] for x in lay["pip"]] == ["newpkg"], lay["pip"])
ok("venv: base records name, variant and the base lock's hash", lay["base"] == dict(name="base", variant="default",
                                                                  lock_sha256=L.lock_digest(M.lock_path("base"))))
ok("venv: no python, micromamba or conda of its own; pip resolves on the base's Python",
   lay["python"] is None and lay["micromamba"] is None and lay["conda"] == [] and lay["platform"]["python_full"] == "3.11.18"
   and all(c[1][0] == py for c in CALLS if c[0] == "install"))
ok("venv: the lock is one the build accepts", raises(EV.load_lock, "layer", "default") is None)
ok("no lock for that variant of base → error", "lock base first" in (raises(lk.lock, "layer", "nope") or ""))
bp, cp = Path(M.lock_path("base")), Path(M.lock_path("layer"))
good_base, good_child = bp.read_bytes(), cp.read_bytes()
source = Path(M.spec_path("layer"))
original = source.read_bytes()
fetch_all = lk.fetch_all
try:
    with patch.object(lk, "fetch_all", side_effect=lambda rows: (fetch_all(rows), source.write_bytes(original + b"# edited\n"))):
        problem = raises(lk.lock, "layer") or ""
    ok("a spec edited while solving cannot overwrite its previous lock", "older layer.yml" in problem and cp.read_bytes() == good_child, problem)
finally:
    source.write_bytes(original)
try:
    bp.write_text(json.dumps(dict(json.loads(good_base), format=1)))
    problem = raises(lk.lock, "layer") or ""
    ok("a version-mismatching base with the same spec hash cannot replace a good child lock",
       "lock base again first" in problem and cp.read_bytes() == good_child, problem)
finally:
    bp.write_bytes(good_base)
spec("deep", "base: layer\npip:\n  - numpy==2.0.0\n  - newpkg\n"
             "  - https://gh/rel/ext-1.0+torch{torch_mm}abi{abi}-{cp}-{cp}-linux_x86_64.whl\n")
_, dp = lk.lock("deep")
ok("venv on a venv: the Python comes from the end of the base chain", dp["base"]["name"] == "layer" and dp["platform"]["python_full"] == "3.11.18")
ok("a nested child inherits every ancestor's packages and torch placeholders",
   [e["fn"] for e in dp["pip"]] == ["ext-1.0+torch2.5abiFALSE-cp311-cp311-linux_x86_64.whl"])
unspec("deep")
spec("rvenv", "base: stats\npip:\n  - six==1.16.0\n")
ok("venv on a conda env: no Python at the end of the base chain → error", "ends in no Python env" in (raises(lk.lock, "rvenv") or ""))
unspec("rvenv")
_, ext = lk.lock("ext")
_, ext8 = lk.lock("ext", "cu128")
ok("placeholders filled from the base's torch ({torch_mm}, {abi} read from the wheel, {cp})",
   ext["pip"][0]["url"] == "https://gh/rel/mamba-1.0+cu12torch2.5cxx11abiFALSE-cp311-cp311-linux_x86_64.whl"
   and ext8["pip"][0]["url"] == "https://gh/rel/mamba-1.0+cu12torch2.7cxx11abiTRUE-cp311-cp311-linux_x86_64.whl")
ok("a wheel given by URL: sha256 computed after download when the report has none", ext["pip"][0]["sha256"] == sha(content(ext["pip"][0]["url"]))
   and ext["pip"][0]["no_deps"] is True)

# ---------- source packages that need compiling ----------
e = raises(lk.lock, "bad")
ok("source package only and needs compiling → error naming the package", e and "cext 2.0" in e and "needs compiling" in e, e)
ok("a failure writes no lock", not os.path.exists(M.lock_path("bad")))

# ---------- taskq env lock (main) ----------
_Locker = L.Locker
L.Locker = lambda build_sdist=False: _Locker(run=fake_run, get=fake_get, home=HOME, log=lambda m: None, build_sdist=build_sdist)
rc, out, err = fixture.capture(lambda: tuple(L.main(["lock", env]) for env in ("base", "stats", "layer", "bad")))
L.Locker = _Locker
rows = [ln.split("\t") for ln in out.splitlines() if "\t" in ln]
ok("taskq env lock: one line per lock: file, what it is (Python version / conda package count / its base), pip count, MB",
   [r[1:4] for r in rows] == [["python 3.11.18", "pip 4", "0 MB"], ["conda 2", "pip 0", "0 MB"], ["on base", "pip 1", "0 MB"]]
   and rows[0][0].endswith("base.default.lock.json"), out)
ok("taskq env lock: exit 0, and 1 with FAILED on stderr when a lock fails", rc == (0, 0, 0, 1) and "FAILED\tbad.default\t" in err)

# A workspace arriving during a manual solve waits, then reuses its publication.
ws_bytes = b'python: "3.11"\n'
ws_env = L.P.WS_ENV_PREFIX + sha(ws_bytes)[:L.P.WS_ENV_HASH]
C.atomic_write(M.spec_path(ws_env), ws_bytes)
started, waiting = Event(), Event()
solve, flock = lk.lock, C.flock


def slow_solve(env, variant):
    started.set()
    assert waiting.wait(5), "workspace did not wait on the CLI solve lock"
    return solve(env, variant)


with (patch.object(C, "flock", side_effect=lambda p: flock(p, waiting=waiting.set)),
      patch.object(L, "Locker", return_value=lk), patch.object(lk, "lock", side_effect=slow_solve) as lock_call,
      ThreadPoolExecutor(1) as pool):
    manual = pool.submit(fixture.capture, lambda: L.main(["lock", ws_env]))
    assert started.wait(5)
    pinned = EV.pin_workspace(ws_env, "env.yml", ws_bytes)
    result = manual.result()
ok("manual and workspace solves of one variant publish once", pinned == ws_env and result[0] == 0 and lock_call.call_count == 1)

# A bad input in one spec must not prevent an unrelated target from finishing.
for n in ("batch-timeout", "batch-report", "zz-batch-good"):
    spec(n, 'python: "3.11"\n')
spec("batch-unknown", 'base: base\npip: ["https://fixture.invalid/{unknown}.whl"]\n')
spec("batch-invalid", "something: bad\n")
broken_pip = Path(d) / "broken-pip.json"
broken_pip.write_text('{"install": [{}]}')
snapshots = {}
for n in ("batch-timeout", "batch-report", "batch-unknown"):
    prev = Path(M.lock_path(n))
    prev.write_text("previous fixture lock")
    snapshots[n] = prev.read_bytes()


class BatchFixtureLocker:
    def __init__(self, **kw):
        pass

    def lock(self, n, v):
        if n == "batch-timeout":
            raise subprocess.TimeoutExpired(["fixture", "opaque-argument"], 1)
        if n == "batch-report":
            L.read_pip_report(broken_pip)
        return lk.lock(n, v)


L.Locker = BatchFixtureLocker
try:
    rc, out, err = fixture.capture(lambda: L.main(["lock", "--all"]))
    ok("batch lock reports timeout, malformed report, unknown placeholder and invalid spec, and finishes later targets",
       rc == 1 and "zz-batch-good.default.lock.json" in out
       and "FAILED\tbatch-invalid\t" in err
       and "FAILED\tbatch-timeout.default\tenvironment resolver timed out" in err and "opaque-argument" not in err
       and "FAILED\tbatch-report.default\tpip returned an incomplete package" in err
       and "FAILED\tbatch-unknown\tunknown package placeholder(s): unknown" in err, err)
    ok("failed batch items keep their existing lock", all(Path(M.lock_path(n)).read_bytes() == b for n, b in snapshots.items()))
    original_floor = L.glibc_floor
    try:
        L.glibc_floor = lambda: "not-a-glibc-version"
        rc, out, err = fixture.capture(lambda: L.main(["lock", "--all"]))
        ok("invalid global glibc cap aborts before starting targets", rc == 2 and not out and "invalid glibc cap" in err, err)
    finally:
        L.glibc_floor = original_floor
finally:
    L.Locker = _Locker
    for n in ("batch-timeout", "batch-report", "batch-unknown", "batch-invalid", "zz-batch-good"):
        unspec(n)

# ---------- which variant a machine uses, --all ----------
SAVE = {k: dict(v) for k, v in M.MACHINES.items()}
M.MACHINES["tl"] = dict(label="t", hostname=r"tl-host", ssh="fake-tl", scheduler="resident", root="/r",
                        envs={"base": ("spec", "cu128"), "layer": "spec", "ext": "spec", "stats": "spec"}, workers=[dict(gpu="0")])
ok("a venv follows the base variant even if the child still needs a lock",
   EV.spec_variant("tl", "ext") == "cu128" and EV.spec_variant("tl", "layer") == "cu128" and EV.spec_variant("tl", "base") == "cu128")
def ready(h):
    return M.ready_envs("tl", L.EV.site_states("tl", dict(envs_st={"base": dict(ok=h, active=True, built=h)})))


ok("readiness hashes by the variant used here", "base" in ready(EV.spec_hash("base", "cu128")) and "base" not in ready(EV.spec_hash("base")))
t = L.targets()
ok("--all: base envs first; base uses default and the variants written on machines; a venv locks variants selected on its machines",
   t.index(("base", "default")) + 1 == t.index(("base", "cu128")) < min(t.index(("ext", "cu128")), t.index(("layer", "default")))
   and ("bad", "default") in t and ("stats", "default") in t and ("exact", "default") in t
   and ("layer", "cu128") in t, t)
SAVE_TABLE = M.MACHINES["tl"]["envs"].pop("layer")
t = L.targets()
Path(M.lock_path("layer", "cu128")).write_text(json.dumps(dict(lay, variant="cu128")))
t2 = L.targets()
os.remove(M.lock_path("layer", "cu128"))
M.MACHINES["tl"]["envs"]["layer"] = SAVE_TABLE
ok("--all: a variant that already has a lock is locked again (a venv follows its base's variant wherever that lock exists)",
   ("layer", "cu128") in t2 and set(t2) - set(t) == {("layer", "cu128")}, t2)
spec("layer.other", "base: base\n")
Path(M.lock_path("layer.other")).write_text(json.dumps(dict(lay, name="layer.other")))
ok("a dotted environment cannot add a spurious variant to another one", ("layer", "other.default") not in L.targets())
unspec("layer.other")
with patch.dict(M.MACHINES["tl"]["envs"], base=("spec", "undeclared")):
    ok("an invalid machine variant reaches the solver and fails explicitly",
       ("base", "undeclared") in L.targets() and "has no variant" in (raises(lk.lock, "base", "undeclared") or ""))
    ws_bytes = b"base: base\n"
    ws_env = L.P.WS_ENV_PREFIX + sha(ws_bytes)[:L.P.WS_ENV_HASH]
    with patch.object(L, "Locker", return_value=lk):
        problem = raises(EV.pin_workspace, ws_env, "env.yml", ws_bytes) or ""
    ok("a workspace cannot skip a selected variant with no base lock", "lock base first" in problem and "undeclared" in problem, problem)
spec("cycle1", "base: cycle2\n")
spec("cycle2", "base: cycle1\n")
M.MACHINES["tl"]["envs"].update(cycle1="spec", cycle2="spec")
ok("a circular base without pip placeholders is reported by --all, and does not break variant lookup",
   "loops back" in (raises(L.targets) or "") and EV.spec_variant("tl", "cycle1") == "default")
unspec("cycle1")
unspec("cycle2")
spec("orphan", "base: absent\n")
ok("--all reports a missing base even without pip placeholders", "absent is missing" in (raises(L.targets) or ""))
unspec("orphan")
ok("taskq env lock names the next step: the machines using what was locked, with taskq site env per machine",
   L.next_step([("base", "cu128"), ("layer", "cu128")]) == "next: build it where it is used: taskq site env tl --build base layer"
   and L.next_step([("base", "zz")]) == "next: no machine uses base (zz), nothing to build", L.next_step([("base", "cu128"), ("layer", "cu128")]))
del M.MACHINES["tl"]

# ---------- taskq check: old locks ----------
import check as CK  # noqa: E402


class R:
    def __init__(self):
        self.problems, self.notes = [], []

    def bad(self, g, m):
        self.problems.append(m)

    def note(self, g, m):
        self.notes.append(m)

    def checked(self, g, n=1):
        pass


r = R()
CK.check_locks(r, M, L.spec_names())
ok("check: no problems when the locks match", r.problems == [], r.problems)
json.dump(dict(format=1, name="bad", variant="default"), open(M.lock_path("bad"), "w"))
r = R()
CK.check_locks(r, M, L.spec_names())
ok("check: a lock of the old format → lock it again", len(r.problems) == 1 and "format is not 2" in r.problems[0], r.problems)
with open(M.lock_path("bad"), "w") as f:
    json.dump([], f)
r = R()
CK.check_locks(r, M, L.spec_names())
ok("check: non-object JSON is reported without crashing the whole check", len(r.problems) == 1
   and "expected a JSON object" in r.problems[0], r.problems)
os.remove(M.lock_path("bad"))
open(os.path.join(SPECS, "layer.yml"), "a").write("# changed\n")
r = R()
CK.check_locks(r, M, L.spec_names())
ok("check: the spec changed and the lock is old → reported", len(r.problems) == 1 and "layer.default.lock.json" in r.problems[0], r.problems)
M.MACHINES.clear()
M.MACHINES.update(SAVE)

# ---------- an env's hash follows what it is built on; a stale lock is not built ----------
lyml, eyml = (open(os.path.join(SPECS, f"{n}.yml"), "rb").read() for n in ("layer", "ext"))
load_err = lambda env, v="default": raises(EV.load_lock, env, v)  # noqa: E731
ok("the spec changed after locking: the lock is stale and building from it is refused (it would build the old env under the new hash)",
   "older layer.yml" in (load_err("layer") or "") and "taskq env lock layer" in (load_err("layer") or ""))
ok("a venv with a current lock: its hash is the spec plus its lock, as before (envs built from current locks keep their hash)",
   load_err("ext") is None and EV.spec_hash("ext") == EV.locked_hash(eyml, EV.read_lock(M.lock_path("ext"))))
_bad = os.path.join(os.path.dirname(M.lock_path("ext")), "broken.json")
with open(_bad, "w") as f:
    f.write("{not json")
ok("a corrupt lock file reads as no lock (None), not a JSON error that stops every placement", EV.lock_bytes(_bad) is None)
os.remove(_bad)
spec("plain", "base: base\npip:\n  - six==1.16.0\n")  # a venv without a lock
ok("a venv without a lock has no buildable version", EV.spec_hash("plain") is None)
he, he8 = EV.spec_hash("ext"), EV.spec_hash("ext", "cu128")
open(os.path.join(SPECS, "base.yml"), "a").write("# base changed\n")
lk.lock("base")  # the base is locked again (and rebuilt): what was built on it is old
ok("the base locked again: a venv locked on its old lock is stale, its hash changes (not ok) and building it says to lock it again",
   "another lock of its base base" in (load_err("ext") or "") and EV.spec_hash("ext") != he and "taskq env lock ext" in (load_err("ext") or ""))
ok("the base's spec changed but that variant was not locked again: the base lock is stale, and so is the venv locked on it",
   "older base.yml" in (load_err("base", "cu128") or "") and "older base.yml" in (load_err("ext", "cu128") or "")
   and EV.spec_hash("ext", "cu128") != he8 and load_err("base", "cu128"))
lk.lock("base", "cu128")
ok("relocking the base alone cannot make an unlocked child buildable", EV.spec_hash("plain") is None)
lk.lock("ext")
ok("the venv locked again on the new base lock: current again, and its hash is the spec plus the new lock",
   load_err("ext") is None and EV.spec_hash("ext") == EV.locked_hash(eyml, EV.read_lock(M.lock_path("ext"))) != he)
r = R()
CK.check_locks(r, M, L.spec_names())
ok("check: stale locks of venvs whose base was locked again are reported too",
   len(r.problems) == 2 and "ext.cu128.lock.json was locked on another lock" in r.problems[0] and "layer.default.lock.json" in r.problems[1],
   r.problems)

# Structured bases and depth are exercised with local locks only.
chain = [f"fixture-depth-{i}" for i in range(8)]
for i, n in enumerate(chain):
    if i:
        parent = chain[i - 1]
        spec(n, '{ "base": "' + parent + '" }\n')
        b = dict(name=parent, variant="default", lock_sha256=L.lock_digest(M.lock_path(parent)))
        lock = dict(base=b, pip=[])
    else:
        spec(n, 'python: "3.11"\n')
        lock = dict(python=dict(fn="fixture-python.tar.gz", sha256="0" * 64, size=0))
    lock.update(format=L.P.LOCK_FORMAT, name=n, variant="default",
                spec_sha256=sha(Path(M.spec_path(n)).read_bytes()))
    Path(M.lock_path(n)).write_text(json.dumps(lock))

leaf = chain[-1]
old_hash = EV.spec_hash(leaf)
ok("inline YAML base and a chain longer than five are usable without changing a valid lock hash",
   EV.base_of(leaf) == chain[-2] and EV.load_lock(leaf, "default") == lock
   and old_hash == EV.locked_hash(Path(M.spec_path(leaf)).read_bytes(), lock))
with open(M.spec_path(chain[0]), "a") as f:
    f.write("# root changed\n")
ok("a deep ancestor becoming stale changes the leaf's readiness hash",
   "older " + chain[0] + ".yml" in (load_err(leaf) or "") and EV.spec_hash(leaf) != old_hash)
unlinkable = dict(lock, base=dict(name=leaf, variant="default", lock_sha256="0" * 64))
ok("a cyclic base lock is refused explicitly", "cycle" in (raises(EV.lock_chain, leaf, "default", unlinkable) or ""))
with patch.object(EV, "MAX_BASE_CHAIN", 2):
    ok("a deliberately overlong lock traversal is not considered ready",
       "base lock limit" in (load_err(leaf) or ""))
for n in chain:
    unspec(n)

# ---------- real lock (--real): Python 3.12 + six, and a conda env with zlib ----------
if "--real" in sys.argv:
    rd = fixture.tmpdir(prefix="envlock-real.")
    M.SPECS = os.path.join(rd, "specs")
    os.makedirs(M.SPECS)
    for n, y in (("tiny", "python: \"3.12\"\npip:\n  - six==1.16.0\n"), ("ctiny", "channels: [conda-forge]\nconda:\n  - zlib\n")):
        open(os.path.join(M.SPECS, f"{n}.yml"), "w").write(y)
        open(os.path.join(M.SPECS, f"{n}.check.py"), "w").write("print('ok')\n")
    rl = L.Locker(home=os.path.join(rd, "home"))
    p, lock = rl.lock("tiny")
    six = [x for x in lock["pip"] if x["name"] == "six"]
    pv = subprocess.run([rl.python(lock["python"]), "-c", "import sys; print(sys.version.split()[0])"], capture_output=True, text=True)
    ok("real lock: a standalone Python 3.12 that runs, pip has six 1.16.0, the files are in the wheelhouse with matching sha256, the build accepts it",
       lock["python"]["version"].startswith("3.12.") and lock["python"]["url"].startswith(L.PBS + "/releases/download/")
       and pv.stdout.strip() == lock["python"]["version"]
       and six and six[0]["version"] == "1.16.0" and six[0]["url"].startswith("https://")
       and all(C.sha256(rl.path(x["sha256"])) == x["sha256"] for x in EV.lock_items(lock)) and raises(EV.load_lock, "tiny", "default") is None,
       (lock["python"], lock["pip"], pv.stdout, pv.stderr))
    p, lock = rl.lock("ctiny")
    ok("real lock: a conda env solved by micromamba has zlib, micromamba is a .tar.bz2, every file matches its sha256, the build accepts it",
       lock["micromamba"]["fn"].endswith(".tar.bz2") and any(c["name"] == "zlib" for c in lock["conda"]) and lock["pip"] == []
       and all(C.sha256(rl.path(x["sha256"])) == x["sha256"] for x in EV.lock_items(lock)) and raises(EV.load_lock, "ctiny", "default") is None,
       lock["conda"])
    shutil.rmtree(rd, ignore_errors=True)

shutil.rmtree(d, ignore_errors=True)
fixture.finish()

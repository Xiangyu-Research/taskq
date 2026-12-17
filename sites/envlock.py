#!/usr/bin/env python3
"""Env locks: resolve <specs>/<name>.yml into <name>.<variant>.lock.json, recording the exact version, URL and sha256 of
every file the env is built from and fetching them into the state dir's wheelhouse/<first 2 sha256 chars>/<sha256>: a
Python env's standalone Python (python-build-standalone) and wheels (pip's resolver, run by that same Python), a conda
env's micromamba and conda packages (micromamba's solver). Needs only Python and network access; nothing is installed
into a real env.

    taskq env lock <name> [--variant V]   lock one variant of one spec (default: default)
    taskq env lock --all                  every spec x the variants the machine table uses (plus default)
    taskq env lock ... --build-sdist      also build pure-Python wheels from source packages (runs their setup code here)
"""
import argparse
import datetime
import glob
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import proto as P  # noqa: E402
import common as C  # noqa: E402
import envs as EV  # noqa: E402
M = EV.M

GLIBC_FLOOR = "2.34"  # cap for micromamba solves (CONDA_OVERRIDE_GLIBC) and pip platforms (manylinux_2_X, X <= this); .taskq.toml's glibc_floor overrides it
CONDA_SUBDIR = "linux-64"
PBS = "https://github.com/astral-sh/python-build-standalone"  # standalone Python builds: releases/download/<tag>/SHA256SUMS lists each release's files
PBS_TAGS = "https://api.github.com/repos/astral-sh/python-build-standalone/tags?per_page=100"  # newest first
PBS_FILE = r"cpython-(\d+\.\d+\.\d+)\+{tag}-x86_64-unknown-linux-gnu-install_only(_stripped)?\.tar\.gz"
MICROMAMBA = "https://micro.mamba.pm/api/micromamba/linux-64/latest"  # redirects to the newest conda-forge micromamba package
PYPI = "https://pypi.org/simple"
PIP_MIN = "23.3"  # the first pip that resolves for another platform in a dry run without --target
SOURCE_EPOCH = "315532800"  # SOURCE_DATE_EPOCH when building wheels locally (1980-01-01), so files carry no build time
MAX_BUILDS = 40
JOBS = 8


class LockError(Exception):
    pass


def glibc_floor():
    return str(cfg.setting("glibc_floor") or GLIBC_FLOOR)


def pip_platforms(floor):
    """glibc cap → pip's --platform ladder (high to low: every manylinux_2_X, then the old names and linux_x86_64)."""
    m = re.fullmatch(r"2\.([0-9]{2})", floor)
    if not m or (minor := int(m[1])) < 17:
        raise LockError(f"invalid glibc cap {floor!r} (expected version from 2.17 to 2.99)")
    return ([f"manylinux_2_{i}_x86_64" for i in range(minor, 16, -1)]
            + ["manylinux2014_x86_64", "manylinux_2_12_x86_64", "manylinux2010_x86_64", "manylinux_2_5_x86_64",
               "manylinux1_x86_64", "linux_x86_64"])


def canon(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def mm(ver):
    return ".".join(ver.split(".")[:2]) if ver else None


def cp(ver):
    return "cp" + "".join(ver.split(".")[:2])


def wheel_tags(fn):
    """Wheel file name → (python, abi, platform)."""
    parts = fn[:-4].split("-")
    if not fn.endswith(".whl") or len(parts) not in (5, 6):
        raise LockError(f"not a wheel file name: {fn}")
    return tuple(parts[-3:])


def lock_text(d):
    return json.dumps(d, ensure_ascii=False, indent=1, sort_keys=True) + "\n"


def lock_digest(path):
    b = M.lock_bytes(path)
    return hashlib.sha256(b).hexdigest() if b is not None else None


def placeholders(pkgs):
    return {x for p in pkgs for x in re.findall(r"\{(\w+)\}", str(p))}


def run_cmd(cmd, env=None, timeout=3600):
    e = dict(os.environ, **(env or {}))
    r = subprocess.run(cmd, capture_output=True, text=True, env=e, timeout=timeout, stdin=subprocess.DEVNULL)
    return r.returncode, r.stdout, r.stderr


def read_pip_report(path):
    """Read pip's generated result without exposing a malformed report to the lock writer."""
    try:
        with open(path, encoding="utf-8") as f:
            report = json.load(f)
    except (OSError, ValueError):
        raise LockError("pip returned an unreadable JSON resolution report") from None
    if not isinstance(report, dict) or not isinstance(report.get("install"), list):
        raise LockError("pip returned a resolution report without an install list")
    for rec in report["install"]:
        md, di = (rec.get("metadata"), rec.get("download_info")) if isinstance(rec, dict) else (None, None)
        if not (isinstance(md, dict) and isinstance(di, dict)
                and all(isinstance(md.get(k), str) and md[k] for k in ("name", "version"))
                and isinstance(di.get("url"), str) and di["url"]):
            raise LockError("pip returned an incomplete package in its resolution report")
        ai = di.get("archive_info")
        if "archive_info" in di and (not isinstance(ai, dict)
                                     or ai.get("hashes") is not None and not isinstance(ai["hashes"], dict)):
            raise LockError("pip returned invalid package digests in its resolution report")
    return report["install"]


def tail(txt, n=12):
    return "\n".join((txt or "").strip().splitlines()[-n:])


def http_get(url, dest):
    """Download url into dest → the URL it ended at (after redirects)."""
    req = urllib.request.Request(url, headers={"User-Agent": "taskq-envlock"})
    with urllib.request.urlopen(req, timeout=120) as r, open(dest, "wb") as f:
        shutil.copyfileobj(r, f, 1 << 20)
        return r.geturl()


def file_md5(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "md5").hexdigest()


def vtuple(v):
    return tuple(int(x) for x in v.split("."))


def unpack(src, dest, strip=0, members=None):
    """Unpack a tar archive (any compression) into dest, dropping the first strip path parts; members: only these
    (paths after stripping)."""
    os.makedirs(dest, exist_ok=True)
    with tarfile.open(src) as t:
        todo = []
        for m in t.getmembers():
            parts = m.name.split("/")[strip:]
            if not parts or (members is not None and "/".join(parts) not in members):
                continue
            m.name = "/".join(parts)
            todo.append(m)
        t.extractall(dest, members=todo, filter="data")


class Locker:
    """run(cmd, env=None) → (exit code, stdout, stderr); get(url, dest file) downloads and returns the URL it ended at.
    Tests replace both. build_sdist: a req with only a source package may be built here (that runs the package's setup
    code); off, it is an error unless a wheel built earlier (wheelhouse/built) satisfies it."""

    def __init__(self, run=None, get=None, home=None, log=None, build_sdist=False):
        self.build_sdist = build_sdist
        self.run = run or run_cmd
        self.get = get or http_get
        self.home = home or cfg.state()
        self.wh = os.path.join(self.home, P.WHEELHOUSE)
        self.log = log or (lambda msg: print(msg, file=sys.stderr, flush=True))
        self._ver, self._text, self._mm, self._checked = {}, {}, None, {}

    # ---------- wheelhouse ----------
    def path(self, sha):
        return os.path.join(self.home, P.wheel(sha))

    @contextmanager
    def download_file(self, adjacent=False):
        """Private download staging, optionally on the wheelhouse filesystem for atomic publication."""
        d = os.path.join(self.wh, "tmp") if adjacent else None
        if d:
            os.makedirs(d, exist_ok=True)
        fd, path = tempfile.mkstemp(dir=d)
        os.close(fd)
        try:
            yield path
        finally:
            if os.path.exists(path):
                os.remove(path)

    def cached_size(self, sha):
        """The size of a verified cache entry, or None. A changed identity requires a fresh read."""
        def fingerprint(st):
            return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns

        p = self.path(sha)
        try:
            st = os.stat(p, follow_symlinks=False)
            if not stat.S_ISREG(st.st_mode):
                return None
            ident = fingerprint(st)
            if self._checked.get(sha) != ident:
                if C.sha256(p) != sha or fingerprint(os.stat(p, follow_symlinks=False)) != ident:
                    return None
                self._checked[sha] = ident
            return st.st_size
        except OSError:
            return None

    def local_wheel(self, e):
        if self.cached_size(e["sha256"]) is None:
            raise LockError(f"{e['fn']} ({e['sha256']}) is missing or corrupt in the local wheelhouse")
        return self.path(e["sha256"])

    def fetch(self, url, sha256=None, md5=None):
        """Fetch into the wheelhouse (skip when present), check sha256 (md5 when there is no sha256) → (sha256, bytes)."""
        size = self.cached_size(sha256) if sha256 else None
        if size is not None:
            return sha256, size
        with self.download_file(adjacent=True) as tmp:
            for i in range(3):
                try:
                    self.get(url, tmp)
                    break
                except OSError as e:
                    if i == 2:
                        raise LockError(f"could not download {url}: {e}") from None
            got = C.sha256(tmp)
            if sha256 and got != sha256:
                raise LockError(f"{url}: sha256 mismatch: expected {sha256}, got {got}")
            if md5 and not sha256 and file_md5(tmp) != md5:
                raise LockError(f"{url}: md5 mismatch")
            return got, self.publish_package(tmp, got)

    def publish_package(self, src, sha):
        """Publish a private, already-verified temporary file on the same filesystem."""
        dest = self.path(sha)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        size = os.path.getsize(src)
        os.replace(src, dest)
        return size

    def store(self, src):
        """Put a local file into the wheelhouse → (sha256, bytes)."""
        h = C.sha256(src)
        size = self.cached_size(h)
        if size is not None:
            return h, size
        with self.download_file(adjacent=True) as tmp:
            shutil.copyfile(src, tmp)
            if C.sha256(tmp) != h:
                raise LockError(f"{os.path.basename(src)} changed while copying it into the wheelhouse")
            return h, self.publish_package(tmp, h)

    def fetch_all(self, items):
        """Fetch every item in the lock that has a url into the wheelhouse and fill in sha256 and size."""
        todo = [e for e in items if e.get("url")]

        def one(e):
            h, n = self.fetch(e["url"], e.get("sha256"), e.get("md5"))
            e["sha256"], e["size"] = h, n
        with ThreadPoolExecutor(JOBS) as ex:
            list(ex.map(one, todo))
        for e in items:
            if not e.get("url"):
                self.local_wheel(e)

    def text(self, url):
        """The text at url (kept for this run); not there (HTTP 404) → None."""
        if url not in self._text:
            with self.download_file() as tmp:
                try:
                    self.get(url, tmp)
                    self._text[url] = open(tmp, encoding="utf-8").read()
                except urllib.error.HTTPError as e:
                    if e.code != 404:
                        raise LockError(f"could not download {url}: {e}") from None
                    self._text[url] = None
                except OSError as e:
                    raise LockError(f"could not download {url}: {e}") from None
        return self._text[url]

    # ---------- tools ----------
    def version(self, cmd):
        k = tuple(cmd)
        if k not in self._ver:
            rc, out, err = self.run(cmd)
            m = re.search(r"(\d+(?:\.\d+)+)", out + err) if rc == 0 else None
            self._ver[k] = m.group(1) if m else None
        return self._ver[k]

    def find_python(self, want):
        """Python version X.Y or X.Y.Z → the lock's python entry: the newest python-build-standalone release that has it (X.Y:
        its highest X.Y.Z there), the stripped install_only file when there is one."""
        try:
            tags = sorted((t["name"] for t in json.loads(self.text(PBS_TAGS) or "[]")), reverse=True)
        except (ValueError, KeyError, TypeError) as e:
            raise LockError(f"cannot read the release list {PBS_TAGS}: {e}") from None
        for tag in tags:
            sums = self.text(f"{PBS}/releases/download/{tag}/SHA256SUMS")
            got = []
            for ln in (sums or "").splitlines():
                m = re.fullmatch(r"([0-9a-f]{64})\s+(" + PBS_FILE.format(tag=re.escape(tag)) + ")", ln.strip())
                if m and (m.group(3) == want or m.group(3).startswith(want + ".")):
                    got.append((vtuple(m.group(3)), bool(m.group(4)), m.group(2), m.group(1)))
            if got:
                v, _, fn, sha = max(got)
                return dict(version=".".join(map(str, v)), release=tag, url=f"{PBS}/releases/download/{tag}/{urllib.parse.quote(fn)}",
                            fn=fn, size=None, sha256=sha)
        raise LockError(f"no python-build-standalone release among the newest {len(tags)} has Python {want} for x86_64 Linux")

    def python(self, e):
        """The lock's python entry → that Python, unpacked once under the state dir's envlock/ (it runs pip's resolver; a
        bundled pip older than PIP_MIN is upgraded there, which leaves the env built from the tarball as it is)."""
        e["sha256"], e["size"] = self.fetch(e["url"], e["sha256"])
        d = os.path.join(self.home, P.ENVLOCK_TOOLS, f"python-{e['version']}-{e['sha256'][:12]}")
        py = os.path.join(d, "bin", "python3")
        if not os.path.isfile(py):
            self.log(f"unpacking Python {e['version']} ({d})")
            tmp = d + ".tmp"
            shutil.rmtree(tmp, ignore_errors=True)
            try:
                unpack(self.path(e["sha256"]), tmp, strip=1)
            except (tarfile.TarError, OSError) as x:
                raise LockError(f"cannot unpack {e['fn']}: {x}") from None
            os.replace(tmp, d)
        vc = [py, "-m", "pip", "--version"]
        v = self.version(vc)
        if not v or vtuple(v) < vtuple(PIP_MIN):
            self.log(f"upgrading pip {v} of Python {e['version']} to {PIP_MIN} or newer, for resolving only ({d})")
            rc, out, err = self.run([py, "-m", "pip", "install", "--isolated", "--disable-pip-version-check", "--quiet", "--upgrade",
                                     f"pip>={PIP_MIN}"])
            self._ver.pop(tuple(vc), None)
            if rc:
                raise LockError(f"could not upgrade pip {v} of Python {e['version']}: {tail(out + err)}")
        return py

    def micromamba(self):
        """→ (the lock's micromamba entry: the newest conda-forge micromamba package, path of its binary unpacked under envlock/)."""
        if self._mm is None:
            with self.download_file(adjacent=True) as tmp:
                try:
                    url = self.get(MICROMAMBA, tmp) or MICROMAMBA
                    fn = urllib.parse.unquote(os.path.basename(urllib.parse.urlparse(url).path))
                    m = re.fullmatch(r"micromamba-(\d+(?:\.\d+)+)-\w+\.tar\.bz2", fn)
                    if not m:
                        raise LockError(f"{MICROMAMBA} led to {url}, not a micromamba .tar.bz2 package")
                    h, n = self.store(tmp)
                except OSError as e:
                    raise LockError(f"could not download {MICROMAMBA}: {e}") from None
            md5 = file_md5(self.path(h))
            d = os.path.join(self.home, P.ENVLOCK_TOOLS, f"micromamba-{h[:12]}")
            if not os.path.isfile(os.path.join(d, "bin", "micromamba")):
                try:
                    unpack(self.path(h), d, members={"bin/micromamba"})
                except (tarfile.TarError, OSError) as x:
                    raise LockError(f"cannot unpack {fn}: {x}") from None
            self._mm = (dict(version=m.group(1), url=url, fn=fn, size=n, md5=md5, sha256=h), os.path.join(d, "bin", "micromamba"))
        return self._mm

    # ---------- conda packages ----------
    def conda_solve(self, sp, floor):
        mm = self.micromamba()[1]
        cmd = [mm, "create", "--dry-run", "--json", "-p", os.path.join(self.home, P.ENVLOCK_TOOLS, "none"), "--platform", CONDA_SUBDIR]
        for c in sp.get("channels") or []:
            cmd += ["-c", c]
        cmd += ["--override-channels"] + [str(x) for x in sp.get("conda") or []]
        env = dict(CONDA_OVERRIDE_GLIBC=floor, MAMBA_ROOT_PREFIX=os.path.join(self.home, P.ENVLOCK_TOOLS, "mamba"))  # repodata only; a dry run downloads nothing
        rc, out, err = self.run(cmd, env)
        try:
            d = json.loads(out)
        except ValueError:
            raise LockError(f"micromamba could not solve: {tail(out + err)}") from None
        if not isinstance(d, dict):
            raise LockError("micromamba returned an invalid resolution report")
        if rc or not d.get("success"):
            raise LockError(f"micromamba could not solve: {d.get('message') or d.get('error') or tail(err)}")
        action = d.get("actions") or {}
        packages = action.get("LINK") if isinstance(action, dict) else False
        if packages is None:
            packages = []
        if not isinstance(packages, list) or any(not isinstance(x, dict) or
                not all(isinstance(x.get(k), str) and x[k] for k in ("name", "version", "url", "fn")) for x in packages):
            raise LockError("micromamba returned incomplete package records")
        return [dict(name=x["name"], version=x["version"], build=x.get("build_string") or x.get("build"), channel=x.get("channel"),
                     subdir=x.get("subdir"), url=x["url"], fn=x["fn"], size=x.get("size"), md5=x.get("md5"), sha256=x.get("sha256"))
                for x in packages]

    # ---------- pip ----------
    def pip_base(self, py, rv):
        return [py, "-m", "pip", "--isolated", "--disable-pip-version-check", "--python", os.path.join(rv, "bin", "python")]

    def built_index(self):
        """Pure-Python wheels built locally: {file name: record} (wheelhouse/built/<source package sha256>.json)."""
        out = {}
        for p in sorted(glob.glob(os.path.join(self.wh, "built", "*.json"))):
            b = json.load(open(p, encoding="utf-8"))
            out[b["fn"]] = b
        return out

    def links(self, fl):
        os.makedirs(fl, exist_ok=True)
        for fn, b in self.built_index().items():
            dst = os.path.join(fl, fn)
            if not os.path.exists(dst) and self.cached_size(b["sha256"]) is not None:
                shutil.copyfile(self.path(b["sha256"]), dst)

    def build_pure(self, py, rv, req, index, fl, floor, tmp):
        """A req with only a source package: build a wheel and put pure Python (none-any) ones into the wheelhouse and
        find-links; anything that needs compiling is an error. Even reading a source package's metadata runs its setup code,
        so without build_sdist nothing of it is fetched or run."""
        if not self.build_sdist:
            raise LockError(f"{req}: no wheel usable with glibc <= {floor} (and none built earlier); building one from its source package "
                            f"runs that package's setup code on this machine, so it is off by default: rerun with --build-sdist to "
                            f"allow it, or put a prebuilt wheel's URL in the spec")
        self.log(f"  {req}: no usable wheel, building from the source package")
        rpt = os.path.join(tmp, "sdist.json")
        rc, out, err = self.run(self.pip_base(py, rv) + ["install", "--dry-run", "--quiet", "--ignore-installed", "--no-deps",
                                                         "--no-binary", ":all:", "--report", rpt, "--index-url", index, req])
        if rc or not os.path.isfile(rpt):
            raise LockError(f"{req}: no wheel usable with glibc <= {floor}, and no usable source package: {tail(err)}")
        candidates = read_pip_report(rpt)
        if len(candidates) != 1:
            raise LockError("pip did not resolve exactly one source package")
        it = candidates[0]
        di = it["download_info"]
        url = di["url"]
        sh, _ = self.fetch(url, ((di.get("archive_info") or {}).get("hashes") or {}).get("sha256"))
        rec = os.path.join(self.wh, "built", f"{sh}.json")
        if os.path.isfile(rec):
            b = json.load(open(rec, encoding="utf-8"))
        else:
            src = os.path.join(tmp, "sdist", urllib.parse.unquote(os.path.basename(urllib.parse.urlparse(url).path)))
            outd = os.path.join(tmp, "built")
            os.makedirs(os.path.dirname(src), exist_ok=True)
            shutil.rmtree(outd, ignore_errors=True)
            shutil.copyfile(self.path(sh), src)
            rc, out, err = self.run([py, "-m", "pip", "--isolated", "--disable-pip-version-check", "wheel", "--no-deps",
                                     "--wheel-dir", outd, src], dict(SOURCE_DATE_EPOCH=SOURCE_EPOCH))
            whl = sorted(glob.glob(os.path.join(outd, "*.whl")))
            if rc or len(whl) != 1:
                raise LockError(f"{req}: source package only, and building the wheel failed: {tail(out + err)}")
            fn = os.path.basename(whl[0])
            _, abi, plat = wheel_tags(fn)
            if (abi, plat) != ("none", "any"):
                raise LockError(f"{it['metadata']['name']} {it['metadata']['version']}: source package only, and it needs compiling "
                                f"(built {fn}), so it cannot be locked; find a prebuilt wheel for glibc <= {floor} and put its URL in the spec")
            h, n = self.store(whl[0])
            b = dict(fn=fn, sha256=h, size=n, built_from=url, built_from_sha256=sh)
            os.makedirs(os.path.dirname(rec), exist_ok=True)
            C.atomic_write(rec, lock_text(b))
        shutil.copyfile(self.local_wheel(b), os.path.join(fl, b["fn"]))
        return b

    def resolve(self, py, rv, reqs, index, no_deps, fl, floor, full, tmp):
        """One pip install --dry-run --report step → [entries] (only what this step installs; already installed ones do not count)."""
        built = set()
        for _ in range(MAX_BUILDS):
            rpt = os.path.join(tmp, "report.json")
            if os.path.exists(rpt):
                os.remove(rpt)
            cmd = self.pip_base(py, rv) + ["install", "--dry-run", "--quiet", "--report", rpt, "--only-binary", ":all:",
                                           "--python-version", mm(full), "--implementation", "cp", "--abi", cp(full)]
            for p in pip_platforms(floor):
                cmd += ["--platform", p]
            cmd += ["--index-url", index, "--find-links", fl] + (["--no-deps"] if no_deps else []) + list(reqs)
            rc, out, err = self.run(cmd)
            if rc == 0 and os.path.isfile(rpt):
                return self.entries({"install": read_pip_report(rpt)})
            miss = re.findall(r"No matching distribution found for (\S[^\n]*)", err)
            if not miss:
                raise LockError(f"pip could not resolve: {tail(out + err)}")
            req = miss[-1].strip()
            if req in built:
                raise LockError(f"{req}: still unresolvable after building its wheel: {tail(err)}")
            built.add(req)
            self.build_pure(py, rv, req, index, fl, floor, tmp)
        raise LockError(f"too many source packages to build (> {MAX_BUILDS})")

    def entries(self, report):
        built = {b["fn"]: b for b in self.built_index().values()}
        out = []
        for it in report.get("install") or []:
            md, di = it["metadata"], it["download_info"]
            if "archive_info" not in di:
                raise LockError(f"{md['name']}: only wheel files are accepted ({di.get('url')} is a dir or repository)")
            url = di["url"]
            ai = di["archive_info"]
            h = (ai.get("hashes") or {}).get("sha256")
            if not h and str(ai.get("hash", "")).startswith("sha256="):
                h = ai["hash"].split("=", 1)[1]
            fn = urllib.parse.unquote(os.path.basename(urllib.parse.urlparse(url).path))
            e = dict(name=md["name"], version=md["version"], url=url, fn=fn, sha256=h, size=None, built_from=None)
            if url.startswith("file:"):
                b = built.get(fn)
                if b is None:
                    raise LockError(f"{fn} is a local file but was not built here")
                e.update(url=None, sha256=b["sha256"], size=b["size"], built_from=b["built_from"],
                         built_from_sha256=b["built_from_sha256"])
            out.append(e)
        return out

    def fill(self, pkgs, have, full):
        """{torch_mm}, {abi}, {cp} → filled from the resolved torch and Python versions (same algorithm as envs.py builds)."""
        need = placeholders(pkgs)
        unknown = need - {"torch_mm", "abi", "cp"}
        if unknown:
            raise LockError("unknown package placeholder(s): " + ", ".join(sorted(unknown)))
        if not need:
            return list(pkgs)
        val = {"cp": cp(full)}
        if need & {"torch_mm", "abi"}:
            t = next((e for e in reversed(have) if canon(e["name"]) == "torch"), None)
            if t is None:
                raise LockError("the spec uses {torch_mm} / {abi} but the env has no torch")
            val["torch_mm"] = mm(t["version"].split("+")[0])
            if "abi" in need:
                val["abi"] = self.torch_abi(t)
        return [re.sub(r"\{(\w+)\}", lambda m: val[m.group(1)], str(p)) for p in pkgs]

    def torch_abi(self, e):
        if e.get("url"):
            e["sha256"], e["size"] = self.fetch(e["url"], e.get("sha256"))
        with zipfile.ZipFile(self.local_wheel(e)) as z:
            for n in z.namelist():
                if n.endswith("TorchConfig.cmake"):
                    m = re.search(r"_GLIBCXX_USE_CXX11_ABI=([01])", z.read(n).decode("utf-8", "replace"))
                    if m:
                        return "TRUE" if m.group(1) == "1" else "FALSE"
        raise LockError(f"_GLIBCXX_USE_CXX11_ABI not found in {e['fn']}")

    def pip_solve(self, steps, pye, installed, have, floor):
        """steps: [(step name, packages, index, no_deps)] in build order; pye: the env's python entry; installed: {canonical
        name: (name, version)} already present (the base's lock). Each step resolves on a venv with only fake dist-info
        dirs, so pip reports only what that step installs."""
        py, full = self.python(pye), pye["version"]
        tmp = tempfile.mkdtemp(prefix="envlock.")
        try:
            rv = os.path.join(tmp, "rv")
            rc, out, err = self.run([py, "-m", "venv", "--without-pip", rv])
            if rc:
                raise LockError(f"could not create the resolver venv: {tail(err)}")
            spd = glob.glob(os.path.join(rv, "lib", "python*", "site-packages"))
            if len(spd) != 1:
                raise LockError(f"no site-packages in the resolver venv: {rv}")
            fl = os.path.join(tmp, "links")
            self.links(fl)
            for name, ver in installed.values():
                fake_dist(spd[0], name, ver)
            got = []
            for step, pkgs, index, no_deps in steps:
                reqs = self.fill(pkgs, have + got, full)
                self.log(f"  pip {step}: {len(reqs)} requirements")
                for e in self.resolve(py, rv, reqs, index, no_deps, fl, floor, full, tmp):
                    c = canon(e["name"])
                    got = [x for x in got if canon(x["name"]) != c]
                    if c in installed:
                        unfake_dist(spd[0], installed[c][0])
                    fake_dist(spd[0], e["name"], e["version"])
                    installed[c] = (e["name"], e["version"])
                    e.update(step=step, no_deps=no_deps)
                    got.append(e)
            return got
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    # ---------- one lock ----------
    def base_python(self, b, variant, bl):
        """The python entry at the root of b's base chain (a venv runs on its base's Python)."""
        seen = []
        while b not in seen:
            seen.append(b)
            if not bl:
                raise LockError(f"cannot read the lock of {b} ({variant})")
            if bl.get("python"):
                return dict(bl["python"])
            b = (bl.get("base") or {}).get("name")
            if not b:
                break
            bl = M.read_lock(M.lock_path(b, variant))
        raise LockError(f"the base chain {' → '.join(seen)} ends in no Python env")

    def lock(self, env, variant="default"):
        sp, yml = EV.read_spec(env)
        floor = glibc_floor()
        pip_platforms(floor)
        tv = sp.get("torch") or {}
        if not sp.get("base") and variant not in (tv or {"default": 1}):
            raise LockError(f"{env}.yml has no variant {variant} (have: {', '.join(tv) or 'default'})")
        out = dict(format=P.LOCK_FORMAT, name=env, variant=variant, spec_sha256=hashlib.sha256(yml).hexdigest(), base=None,
                   python=None, micromamba=None, conda=[], pip=[])
        installed, have, pye = {}, [], None
        self.log(f"locking {env} ({variant})")
        if sp.get("base"):
            b = sp["base"]
            bp = M.lock_path(b, variant)
            if not os.path.isfile(bp):
                raise LockError(f"{env} builds on {b}, lock {b} first: taskq env lock {b} --variant {variant}")
            try:
                bl = EV.load_lock(b, variant)
            except EV.EnvError as e:
                raise LockError(f"{e}; lock {b} again first") from None
            if bl is None:
                raise LockError(f"{env} builds on {b}, lock {b} first: taskq env lock {b} --variant {variant}")
            out["base"] = dict(name=b, variant=variant, lock_sha256=lock_digest(bl))
            pye = self.base_python(b, variant, bl)
            have = list(bl.get("pip") or [])
        elif sp.get("python"):
            pye = out["python"] = self.find_python(sp["python"])
        else:
            out["micromamba"] = self.micromamba()[0]
            out["conda"] = self.conda_solve(sp, floor)
        for e in have:
            installed[canon(e["name"])] = (e["name"], e["version"])
        steps = []
        if tv:
            t = tv[variant]
            steps.append(("torch", [str(x) for x in t["packages"]], t["index_url"], False))
        if sp.get("pip"):
            steps.append(("pip", [str(x) for x in sp["pip"]], PYPI, False))
        if sp.get("pip_no_deps"):
            steps.append(("pip_no_deps", [str(x) for x in sp["pip_no_deps"]], PYPI, True))
        if steps:
            out["pip"] = self.pip_solve(steps, pye, installed, have, floor)
        full = pye["version"] if pye else None
        out["platform"] = dict(glibc_floor=floor, pip_platforms=pip_platforms(floor) if full else None, python=mm(full) if full else None,
                               python_full=full, implementation="cp" if full else None, abi=cp(full) if full else None,
                               conda_subdir=CONDA_SUBDIR if out["micromamba"] else None)
        items = EV.lock_items(out)
        self.log(f"  fetching {len(items)} files to {self.wh}")
        for package in out["conda"]:
            if not package.get("sha256") and not package.get("md5"):
                raise LockError(f"{package['fn']}: solver returned no package digest")
        self.fetch_all(items)
        for package in out["conda"]:
            digest = file_md5(self.local_wheel(package))
            if package.get("md5") and package["md5"] != digest:
                raise LockError(f"{package['fn']}: md5 mismatch")
            package["md5"] = digest
        out["tools"] = dict(micromamba=out["micromamba"]["version"] if out["micromamba"] else None,
                            pip=self.version([self.python(pye), "-m", "pip", "--version"]) if steps else None)
        out["created"] = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat()
        p = M.lock_path(env, variant)
        EV.validate_lock(env, variant, out, os.path.basename(p))
        why = M.lock_stale(env, variant, lock=out, yml=yml)
        if why:
            raise LockError(why)
        C.atomic_write(p, lock_text(out))
        return p, out


def fake_dist(spd, name, ver):
    d = os.path.join(spd, f"{re.sub(r'[-_.]+', '_', name)}-{ver}.dist-info")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "METADATA"), "w", encoding="utf-8") as f:
        f.write(f"Metadata-Version: 2.1\nName: {name}\nVersion: {ver}\n")
    for n, t in (("INSTALLER", "envlock\n"), ("RECORD", "")):
        with open(os.path.join(d, n), "w", encoding="utf-8") as f:
            f.write(t)


def unfake_dist(spd, name):
    for d in glob.glob(os.path.join(spd, "*.dist-info")):
        if canon(os.path.basename(d)[:-len(".dist-info")].rsplit("-", 1)[0]) == canon(name):
            shutil.rmtree(d)


def spec_names():
    return sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(M.SPECS, "*.yml")))


def targets(errors=None):
    """--all: [(name, variant)], base envs first. Not a venv: default plus the variants the table entries use; venv:
    default plus the entry's variants, and every variant of the base env when pip uses {torch_mm} / {abi}. Both also lock
    again every variant that already has a lock (a venv follows its base's variant wherever that lock exists)."""
    used = {}
    for n in M.MACHINES:
        for env, e in (M.machine(n)["envs"] or {}).items():
            if M.is_spec(e):
                used.setdefault(env, set()).add(M.spec_variant(n, env))
    names = spec_names()
    vs, depth = {}, {}

    def of(n, seen=()):
        if n in vs:
            return vs[n]
        if n in seen or n not in names:
            raise LockError(f"spec {n} is missing, or base loops back to itself")
        sp = EV.load(n)
        pre, post = M.lock_path(n, "\0").split("\0")
        v = {"default"} | used.get(n, set()) | {f[len(pre):-len(post)] for f in glob.glob(glob.escape(pre) + "*" + glob.escape(post))}
        if b := sp.get("base"):
            variants = of(b, seen + (n,))
            depth[n] = depth[b] + 1
            if placeholders((sp.get("pip") or []) + (sp.get("pip_no_deps") or [])) & {"torch_mm", "abi"}:
                v |= variants
        else:
            depth[n] = 0
            v &= set(sp.get("torch") or {"default": 1})
        vs[n] = v
        return v
    for n in names:
        try:
            of(n)
        except (LockError, EV.EnvError) as e:
            if errors is None:
                raise
            errors[n] = str(e)
    return [(n, v) for n in sorted(vs, key=lambda x: (depth[x], x)) for v in sorted(vs[n], key=lambda x: (x != "default", x))]


def next_step(done):
    """One line naming the next step after locking done ([(env, variant)]): build them on the machines that use them."""
    use = {}
    for m in M.MACHINES:
        want = EV.wanted(m)
        ns = [n for n, v in done if want.get(n) == v]
        if ns:
            use[m] = ns
    if not use:
        return f"next: no machine uses {', '.join(f'{n} ({v})' for n, v in done)}, nothing to build"
    return "next: build it where it is used: " + "; ".join(f"taskq site env {m} {' '.join(ns)}" for m, ns in use.items())


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq env", description="env locks: spec → <name>.<variant>.lock.json, files fetched to the wheelhouse")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("lock", help="resolve a spec into a lock (installs nothing)")
    p.add_argument("name", nargs="?", metavar="name")
    p.add_argument("--variant", default="default", help="variant (default: default); a venv's variant is its base env's")
    p.add_argument("--all", action="store_true", help="every spec x the variants the machine table uses (plus default)")
    p.add_argument("--build-sdist", action="store_true",
                   help="a package with only a source package: build its pure-Python wheel here (runs the package's setup code)")
    a = ap.parse_args(argv)
    if bool(a.name) == a.all:
        ap.error("give a name, or --all")
    try:
        pip_platforms(glibc_floor())
    except LockError as e:
        print(f"taskq env lock: {e}", file=sys.stderr)
        return 2
    lk = Locker(build_sdist=a.build_sdist)
    errors = {}
    todo = targets(errors) if a.all else [(a.name, a.variant)]
    for n, e in errors.items():
        print(f"FAILED\t{n}\t{e}", file=sys.stderr)
    bad, done = len(errors), []
    for n, v in todo:
        try:
            p, d = lk.lock(n, v)
        except subprocess.TimeoutExpired as e:
            print(f"FAILED\t{n}.{v}\tenvironment resolver timed out after {e.timeout:g}s", file=sys.stderr)
            bad += 1
            continue
        except (LockError, EV.EnvError) as e:
            print(f"FAILED\t{n}.{v}\t{e}", file=sys.stderr)
            bad += 1
            continue
        done.append((n, v))
        mb = sum(e.get("size") or 0 for e in EV.lock_items(d)) / 1e6
        kind = f"python {d['python']['version']}" if d["python"] else f"conda {len(d['conda'])}" if d["micromamba"] else f"on {d['base']['name']}"
        print(f"{os.path.relpath(p, cfg.REPO)}\t{kind}\tpip {len(d['pip'])}\t{mb:.0f} MB")
    if done:
        print(next_step(done))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

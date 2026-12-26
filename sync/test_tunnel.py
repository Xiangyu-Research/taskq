#!/usr/bin/env python3
"""Tests for sync/tunnel.py: simulate the other side here (a fake ssh runs commands under a local HOME), with the server on 127.0.0.1. Run on the hub."""
import atexit
import errno
import hashlib
import io
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from unittest.mock import Mock, patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
T = fixture.tmpdir(prefix="test_tunnel_")
SRV = os.path.join(T, "tunnel_srv")  # shared file server dir (next to TUNNEL_LOCK)


def server_pid():
    try:
        return int(open(os.path.join(SRV, "serve.pid")).read())
    except (OSError, ValueError):
        return None


def cleanup():  # stop the server this test started even if the test fails midway
    pid = server_pid()
    if pid:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass


atexit.register(cleanup)
HOME = os.path.join(T, "home")
RWD = os.path.join(HOME, ".taskq/tmp/tunnel")  # work dir on the other side (plainhost)
os.makedirs(HOME)
FAKE = os.path.join(T, "fake_ssh")
with open(FAKE, "w") as f:
    f.write('#!/bin/bash\nwhile [[ $1 == -o ]]; do shift 2; done\nshift\n[ -n "$TUNNEL_TEST_SSH_SLEEP" ] && sleep "$TUNNEL_TEST_SSH_SLEEP"\n'
            'cd "$HOME" && exec bash -c "$*"\n')
os.chmod(FAKE, 0o755)
HOST, HOST2 = "plainhost", "plainhost2"  # machines with no root (like a backup machine; sitecustomize adds them to the machine table in child processes)
with open(os.path.join(T, "sitecustomize.py"), "w") as f:
    f.write(f"import sys\nsys.path.insert(0, {fixture.CONFIG!r})\nimport machines\n"
            f"for h in ({HOST!r}, {HOST2!r}):\n"
            "    machines.MACHINES[h] = dict(label='plain', hostname=h, ssh=h)\n")
PORT = fixture.free_port(26000, 29000)  # not from bind(0): see fixture.free_port
ENV = dict(os.environ, HOME=HOME, TASKQ_SSH=FAKE, TUNNEL_URL=f"http://127.0.0.1:{PORT}",
           TUNNEL_BIND=f"127.0.0.1:{PORT}", TUNNEL_POLL="0.1", TUNNEL_CHUNK=str(1 << 20),
           TUNNEL_LOCK=os.path.join(T, "lock"), TUNNEL_TEST_REQUIRE_UA="1", TUNNEL_IDLE="1.5", TUNNEL_RETRY="0.2", PYTHONPATH=T)


ok = fixture.ok


def command(*args):
    if args[0] not in ("push", "pull"):
        return [os.path.join(HERE, "tunnel.py"), *args]
    return ["-c", f"""import sys
sys.path.insert(0, {HERE!r})
import tunnel
mode, host, src, dst, path = sys.argv[1:]
rows = open(path).read().splitlines()
bad = tunnel.push(host, src, dst, rows) if mode == 'push' else tunnel.pull(host, src, dst, [r.split(chr(9)) for r in rows])
sys.exit(bool(bad))""", *args]


def run(*args, env=None):
    return fixture.run(*command(*args), env=env or ENV)


MT = 1_700_000_000_123_456_789


def make(root, files):
    for rel, n in files.items():
        p = os.path.join(root, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(os.urandom(n))
        os.utime(p, ns=(MT, MT))


def same(a, b, rels):
    for r in rels:
        pa, pb = os.path.join(a, r), os.path.join(b, r)
        if not os.path.isfile(pb):
            return False
        if open(pa, "rb").read() != open(pb, "rb").read() or os.stat(pa).st_mtime_ns != os.stat(pb).st_mtime_ns:
            return False
    return True


def tree(root):
    return sorted(os.path.relpath(os.path.join(d, f), root) for d, _, fs in os.walk(root) for f in fs)


FILES = {"a/x.bin": 2_500_000, "a/b/y.bin": 10, "z.bin": 0, "top.pth": 300_000}


def check_rounds(direction, copy, source, dest, missed):
    """The same retry contract applies to push and pull acknowledgements."""
    shutil.rmtree(dest)
    r = copy(dict(ENV, TUNNEL_TEST_BADMD5="a/x.bin"))
    rest = sorted(set(FILES) - {"a/x.bin"})
    ok(f"{direction}: checksum mismatch never publishes a partial; three rounds then fail",
       r.returncode == 1 and tree(dest) == rest and same(source, dest, rest) and "retry 1 missing (round 3)" in r.stdout
       and "round 4" not in r.stdout and (direction != "push" or "is not that of the bytes sent" in r.stdout))
    shutil.rmtree(dest)
    r = copy(dict(ENV, TUNNEL_TEST_DROP=f"a/x.bin,{missed}"))
    ok(f"{direction}: retry only the two missed on the first round, no partials once finished",
       r.returncode == 0 and tree(dest) == sorted(FILES) and same(source, dest, FILES) and "missing (round 1)" in r.stdout
       and "round 2" not in r.stdout and (direction != "push" or "4 files match" in r.stdout))

# push: hub → "the other side"
src = os.path.join(T, "src")
make(src, FILES)
os.chmod(os.path.join(src, "a/b/y.bin"), 0o600)
lst = os.path.join(T, "list")
open(lst, "w").write("\n".join(FILES) + "\n")
r = run("push", HOST, src, "st/pushed", lst, env=dict(ENV, TASKQ_STATE=os.path.join(T, "hub-only")))
dst = os.path.join(HOME, "st/pushed")
ok("push exit code 0", r.returncode == 0, r.stdout + r.stderr)
ok("push content and mtime match", same(src, dst, FILES))
ok("push keeps the mode", os.stat(os.path.join(dst, "a/b/y.bin")).st_mode & 0o777 == 0o600)
ok("push: no .tunnelpart left, work dir there deleted", not any(p.endswith(".tunnelpart") for p in tree(dst)) and not os.listdir(RWD))

r = run("push", HOST, src, "st/pushed", lst)
ok("push again: existing files skipped, still all match", r.returncode == 0 and same(src, dst, FILES) and "4 files match" in r.stdout and "tunnel transfer" not in r.stdout)

os.symlink("top.pth", os.path.join(src, "alias"))
os.link(os.path.join(src, "top.pth"), os.path.join(src, "second"))
rc = subprocess.run([sys.executable, "-c", "import tunnel,sys; assert not tunnel.push(sys.argv[1],sys.argv[2],sys.argv[3],"
                     "['top.pth','alias','second'], link=False)", HOST, src, "st/aliases"], cwd=HERE, env=ENV, capture_output=True, text=True)
al = Path(HOME, "st/aliases")
ok("writable task input aliases arrive as three independent files",
   rc.returncode == 0 and "transfer of 3 files" in rc.stdout and same(src, al, ["top.pth","alias","second"])
   and len({p.stat().st_ino for p in al.iterdir()}) == 3, rc.stdout + rc.stderr)
rc = subprocess.run([sys.executable, "-c",
                     "import tunnel,sys; assert not tunnel.push(sys.argv[1],{'dir/input':sys.argv[2]},'st/mapped',['dir/input'],link=False)",
                     HOST, os.path.join(src, "top.pth")], cwd=HERE, env=ENV, capture_output=True, text=True)
ok("push from a private source path uses only its workspace name at the destination",
   rc.returncode == 0 and Path(HOME, "st/mapped/dir/input").read_bytes() == Path(src, "top.pth").read_bytes(), rc.stdout + rc.stderr)
os.unlink(os.path.join(src, "alias"))
os.unlink(os.path.join(src, "second"))

tp = os.path.join(dst, "top.pth")
other = os.urandom(FILES["top.pth"])
open(tp, "wb").write(other)
os.utime(tp, ns=(MT, MT))
os.chmod(os.path.join(dst, "z.bin"), 0o600)
os.utime(os.path.join(dst, "z.bin"), ns=(MT + 10 ** 9, MT + 10 ** 9))
os.unlink(os.path.join(dst, "a/b/y.bin"))
os.symlink(os.path.join(src, "a/b/y.bin"), os.path.join(dst, "a/b/y.bin"))
r = run("push", HOST, src, "st/pushed", lst)
ok("push: a file there with the source's size and mtime is skipped without reading (its bytes are not compared)",
   r.returncode == 0 and open(tp, "rb").read() == other)
ok("push: a file there with another mtime, or a symlink, is replaced by the source's bytes, mtime and mode",
   same(src, dst, ["z.bin", "a/b/y.bin"]) and not os.path.islink(os.path.join(dst, "a/b/y.bin"))
   and os.stat(os.path.join(dst, "z.bin")).st_mode & 0o777 == os.stat(os.path.join(src, "z.bin")).st_mode & 0o777)

check_rounds("push", lambda e: run("push", HOST, src, "st/pushed", lst, env=e), src, dst, "z.bin")

# copied halfway: a transfer stopped while a/x.bin is coming (here its download stalls halfway, then the transfer process and the
# other side's process are killed) leaves that file only as .tunnelpart, every file at its own name complete; the next run
# completes it and leaves the files already there as they are
STOP_PIDS = os.path.join(T, "stop_pids")
with open(os.path.join(T, "sitecustomize.py"), "a") as f:
    f.write("""
import os
if os.path.isfile(os.path.expanduser('~/no_receipt')):
    import http.client, json
    send = http.client.HTTPConnection.request
    def drop_ack(self, method, path, body=None, headers=None, **kw):
        if path.endswith('?ack'):
            body = json.dumps([[i,r,'-'] for i,r,_ in json.loads(body)]).encode() + bytes([10])
            headers['Content-Length'] = str(len(body))
        return send(self, method, path, body, headers or {}, **kw)
    http.client.HTTPConnection.request = drop_ack
if os.environ.get('STALL_DOWNLOAD'):
    import http.client, time
    original = http.client.HTTPResponse.read
    def pause(self, amt=None):
        if amt == 1 << 20 and not getattr(self, 'halt', False):
            data = original(self, 1000000)
            self.halt = True
            return data
        if getattr(self, 'halt', False):
            with open(os.environ['STALL_DOWNLOAD'], 'w') as record:
                print(os.getpid(), file=record)
            time.sleep(60)
        return original(self, amt)
    http.client.HTTPResponse.read = pause
""")
shutil.rmtree(dst)
rest = [f for f in FILES if f != "a/x.bin"]
p = subprocess.Popen([sys.executable, *command("push", HOST, src, "st/pushed", lst)],
                     env=dict(ENV, STALL_DOWNLOAD=STOP_PIDS), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
for _ in range(600):
    if os.path.exists(STOP_PIDS) and all(os.path.exists(os.path.join(dst, f)) for f in rest):
        break
    time.sleep(0.05)
p.kill()
p.wait()
for pid in map(int, open(STOP_PIDS).read().split()):
    os.kill(pid, signal.SIGKILL)
time.sleep(0.5)
for d_ in os.listdir(RWD):
    shutil.rmtree(os.path.join(RWD, d_))
ino = {f: os.stat(os.path.join(dst, f)).st_ino for f in rest}
parts = list((Path(dst) / "a").glob(".tq-*.tunnelpart"))
ok("copied halfway: the file being sent is only a .tunnelpart, the files at their own names are complete",
   not os.path.exists(os.path.join(dst, "a/x.bin")) and len(parts) == 1 and parts[0].stat().st_size == 1_000_000 and same(src, dst, rest))
r = run("push", HOST, src, "st/pushed", lst)
ok("copied halfway, run again: completed, the earlier transfer’s private partial is untouched, the files already there not sent again (same inode)",
   r.returncode == 0 and same(src, dst, FILES) and list(Path(dst).rglob("*.tunnelpart")) == parts
   and parts[0].stat().st_size == 1_000_000
   and all(os.stat(os.path.join(dst, f)).st_ino == ino[f] for f in rest))

# pull: "the other side" → hub, in chunks (1 MB each, so the 2.5 MB file takes 3)
rsrc = os.path.join(HOME, "st/remote")
make(rsrc, FILES)
items = os.path.join(T, "items")
open(items, "w").write("".join(f"{r_}\t{n}\t{MT}\n" for r_, n in FILES.items()))
pdst = os.path.join(T, "pulled")
r = run("pull", HOST, "st/remote", pdst, items)
ok("pull exit code 0", r.returncode == 0)
ok("pull content and mtime match (including chunked and empty files)", same(rsrc, pdst, FILES))
ok("pull leaves no .tunnelpart", not any(p.endswith(".tunnelpart") for p in tree(pdst)))
pp = os.path.join(pdst, "top.pth")
other = os.urandom(FILES["top.pth"])
open(pp, "wb").write(other)
os.utime(pp, ns=(MT, MT))
r = run("pull", HOST, "st/remote", pdst, items)
ok("pull again: files here with the listed size and mtime are skipped (not read, nothing goes through the tunnel)",
   r.returncode == 0 and open(pp, "rb").read() == other and "tunnel transfer" not in r.stdout)
os.unlink(pp)
open(items + "2", "w").write(f"top.pth\t{FILES['top.pth']}\t{MT + 5}\nz.bin\t0\t{MT}\n")
r = run("pull", HOST, "st/remote", pdst, items + "2")
ok("pull: a file there no longer as listed (another mtime) fails every round, nothing put in place",
   r.returncode == 1 and not os.path.exists(pp) and "changed since it was listed" in r.stdout and "retry 1 missing (round 3)" in r.stdout)

check_rounds("pull", lambda e: run("pull", HOST, "st/remote", pdst, items, env=e), rsrc, pdst, "top.pth")

# the shared server only accepts the session token and paths in the list
sys.path.insert(0, HERE)
os.environ.update({k: ENV[k] for k in ("TUNNEL_URL", "TUNNEL_BIND", "TUNNEL_LOCK", "TUNNEL_TEST_REQUIRE_UA", "TUNNEL_IDLE")})
import tunnel  # noqa: E402
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto  # noqa: E402
for background, attempts in [(False, 5), (True, 1)]:
    request_spy = Mock(side_effect=ConnectionResetError)
    with patch.object(time, "sleep") as sleep:
        try:
            tunnel.retry(dict(background=background), request_spy)
        except ConnectionResetError:
            pass
        else:
            raise AssertionError("persistent transfer failure went unreported")
        assert request_spy.call_count == attempts and sleep.call_count == attempts - 1
_p = os.path.join(T, "res_probe")
open(_p, "w").write("abc")
os.utime(_p, ns=(1700000000000000000, 1700000000000000000))
with tunnel.owned_parent(T, "res_probe") as (fd, leaf):
    ok("skip only the same size and whole-second mtime, with the same resolution as proto",
       tunnel.MTIME_RES == proto.MTIME_RES and tunnel.COPY.keeps((3, 1700000000123456789), tunnel.target_at(fd, leaf))
       and not tunnel.COPY.keeps((3, 1700000001000000000), tunnel.target_at(fd, leaf)))
import mounted  # noqa: E402
received = {}
sv = tunnel.Session({"a/x.bin": (5, 1_700_000_000_000_000_000)}, dst=os.path.join(T, "srv"), verified=received)
url, tok = sv.open(), sv.token


def request(method, path, data=None, token=None, ua=True):
    h = tunnel.UA.copy() if ua else {}
    if token:
        h[tunnel.TOKEN_HEADER] = token
    try:
        return urllib.request.urlopen(urllib.request.Request(url + path, data=data, method=method, headers=h))
    except urllib.error.HTTPError as e:
        return e


def code(*args, **kwargs):
    with request(*args, **kwargs) as reply:
        return reply.code


ok("path not in the list 404 (including ..)", code("PUT", "/../../etc/x?off=0", b"x", tok) == 404 and code("PUT", "/b.bin?off=0", b"x", tok) == 404
   and code("GET", "/a/x.bin", token=tok) == 404 and code("GET", "/serve.key", token=tok) == 404)
ok("requests without User-Agent rejected (like Cloudflare)", code("GET", "/", ua=False) == 403)
ok("bad or missing token 404", code("PUT", "/a/x.bin?off=0", b"x", "bad") == 404 and code("GET", "/", token="A" * 32) == 404
   and code("PUT", "/a/x.bin?off=0", b"x") == 404 and code("PUT", "/a/x.bin?off=0", b"x", tok[:-1]) == 404)
ok("the token in the URL path (the older form) is not accepted: tokens travel only in the header",
   code("GET", f"/{tok}/") == 404 and code("PUT", f"/{tok}/a/x.bin?off=0", b"xxxxx") == 404 and code("PUT", f"/{tok}/a/x.bin?off=0", b"xxxxx", tok) == 404)
ok("good token: session recognized; chunk past the file size 400", code("GET", "/", token=tok) == 200 and code("PUT", "/a/x.bin?off=3", b"xxxx", tok) == 400)
ok("good token and chunk: accepted", code("PUT", "/a/x.bin?off=0", b"xxxxx", tok) == 200)
q = urllib.parse.urlencode(dict(md5=hashlib.md5(b"xxxxx").hexdigest(), mtime=1_700_000_000_000_000_000, mode=0o6755))
ok("a received file never gets setuid / setgid from the mode the other side sends (0o6755 -> 0o755)",
   code("POST", f"/a/x.bin?{q}", b"", tok) == 200 and os.stat(os.path.join(T, "srv", "a/x.bin")).st_mode & 0o7777 == 0o755)
sv.poll()
ok("lost commit response: identical replay is accepted, conflicting replay and further chunks rejected",
   code("POST", f"/a/x.bin?{q}", b"", tok) == 200 and code("POST", f"/a/x.bin?{q.replace('md5=', 'md5=0')}", b"", tok) == 409
   and code("PUT", "/a/x.bin?off=0", b"yyyyy", tok) == 409)
pos = sv.off
sv.poll()
ok("only one successful receipt", sv.off == pos and sv.done == {"a/x.bin": [hashlib.md5(b"xxxxx").hexdigest(), 0o755]})
ok("chunked upload records local file identity and SHA-256 even after a lost reply",
   received == {"a/x.bin": mounted.version(os.stat(os.path.join(T, "srv", "a/x.bin"))) + [hashlib.sha256(b"xxxxx").hexdigest()]})
nonce = "n" * 24
c_ = urllib.request.urlopen(urllib.request.Request(url + "/", headers=dict(tunnel.UA, **{tunnel.CHALLENGE_HEADER: nonce})))
key = open(os.path.join(SRV, tunnel.KEY_FILE)).read().strip()
ok("GET / with a challenge: ok, this version and the proof made with the key only this account can read (0600 in the 0700 server dir)",
   c_.read().decode().split() == ["ok", str(tunnel.LEVEL), tunnel.proof(key, nonce)] and os.stat(os.path.join(SRV, tunnel.KEY_FILE)).st_mode & 0o777 == 0o600
   and os.stat(SRV).st_mode & 0o777 == 0o700 and tunnel.proof("other key", nonce) != tunnel.proof(key, nonce))
sv.close()
ok("after the session closes its token is 404", code("GET", "/", token=tok) == 404 and code("PUT", "/a/x.bin?off=0", b"xxxxx", tok) == 404)
ok("session files deleted", not [f for f in os.listdir(SRV) if f.endswith((".json", ".out"))])

# the downloading side never gives a file setuid / setgid either, whatever mode the plan carries
mwd, mroot = os.path.join(T, "mask_wd"), os.path.join(T, "masked")
os.makedirs(mwd)
xs = os.stat(os.path.join(src, "a/x.bin"))
sv = tunnel.Session({"a/x.bin": (xs.st_size, xs.st_mtime_ns, 0o6755)}, src=src)
with tunnel.closing(tunnel.work_db(sv.base + ".db")) as db, db:
    db.execute("INSERT INTO work(rel,meta) VALUES(NULL,'null')")
with open(os.path.join(mwd, "plan.json"), "w") as f:
    json.dump(dict(base=sv.open(), token=sv.token, root=mroot, npar=1, files=[["a/x.bin", xs.st_size, xs.st_mtime_ns, 0o6755]]), f)
r = subprocess.run([sys.executable, os.path.join(HERE, "tunnel.py"), "_fetch", "plan.json"], env=ENV, cwd=mwd, capture_output=True, text=True)
sv.close()
ok("_fetch: the plan's mode 0o6755 is placed as 0o755, content right (the token goes in a header, the plan's base has none)",
   r.returncode == 0 and same(src, mroot, ["a/x.bin"]) and os.stat(os.path.join(mroot, "a/x.bin")).st_mode & 0o7777 == 0o755)

sv = tunnel.Session({"a/x.bin": (xs.st_size, xs.st_mtime_ns, 0o644)}, src=src)
url, tok = sv.open(), sv.token
with request("POST", "/?read", b'["a/x.bin"]\n', tok) as gr:
    payload, gcc = gr.read(), gr.headers["Cache-Control"]
    gb = payload[:-16]
    ok("the file digest follows its body without another request", payload[-16:] == hashlib.md5(gb).digest())
ok("download rejects unlisted, repeated and noncanonical paths before streaming",
   all(code("POST", "/?read", json.dumps(files).encode() + b"\n", tok) == 404
       for files in [["nope.png"], ["a/x.bin"]*2, ["../a/x.bin"]]))
sv.close()
ok("download frames say no-store", gb == open(os.path.join(src, "a/x.bin"), "rb").read() and "no-store" in gcc)

# taskq copy: one side is <machine or ssh name>:<path>; a file or a tree by relative path through push / pull
CP = {"sub1/a.nii.gz": 1000, "sub1/b.txt": 20, "sub2/c.nii.gz": 3000, "sub2/cache": 5, "cache/d.nii.gz": 40, "logs/x.log": 7, "top.json": 2}
csrc = os.path.join(T, "csrc", "proj")
make(csrc, CP)


def cp(*a, env=ENV):
    return run("copy", *a, env=env)


r = cp(csrc, f"{HOST}:st/cp")
cpdst = os.path.join(HOME, "st/cp/proj")
ok("copy push, a dir without a trailing /: lands as DST/<its name>, content and mtime match", r.returncode == 0 and tree(cpdst) == sorted(CP)
   and same(csrc, cpdst, CP) and f"copied {len(CP)} files" in r.stdout)
r = cp(csrc, f"{HOST}:st/cp")
ok("copy push again: every file skipped (same size and mtime), nothing goes through the tunnel", r.returncode == 0
   and "copied 0 files" in r.stdout and f"skipped {len(CP)}" in r.stdout and "tunnel transfer" not in r.stdout)
os.utime(os.path.join(csrc, "top.json"), ns=(MT + 10, MT + 10))
r = cp("-n", csrc, f"{HOST}:st/cp")
ok("copy -n push: prints only the changed file (as it lands under DST), copies nothing", r.returncode == 0
   and r.stdout.splitlines() == ["proj/top.json", "would copy 1 files (0.00 GB), skip 6"] and os.stat(os.path.join(cpdst, "top.json")).st_mtime_ns == MT)
top = os.path.join(csrc, "top.json")
dest = os.path.join(cpdst, "top.json")
old = open(dest, "rb").read()
open(top, "wb").write(bytes(x ^ 1 for x in old))
os.utime(top, ns=(MT + 10, MT + 10))
r = cp(top, f"{HOST}:st/cp/proj", env=dict(ENV, TUNNEL_TEST_BADMD5="top.json"))
ok("copy: repeated failed checks leave the previous destination intact", r.returncode == 1 and open(dest, "rb").read() == old
   and not os.path.exists(dest + ".tunnelpart"))
r = cp(top, f"{HOST}:st/cp/proj", env=dict(ENV, TUNNEL_TEST_DROP="top.json"))
ok("copy: retry replaces the old version even at the same size within one second",
   r.returncode == 0 and "round 1" in r.stdout and same(csrc, cpdst, ["top.json"]))
os.utime(top, ns=(MT, MT))
r = cp(f"{HOST}:st/cp/proj/top.json", csrc)
ok("copy pull uses the same exact mtime as the preview", r.returncode == 0 and same(csrc, cpdst, ["top.json"]))
os.utime(top, ns=(MT, MT))
receipt = os.path.join(HOME, "no_receipt")
open(receipt, "w").close()
try:
    r = cp(top, f"{HOST}:st/cp/proj")
finally:
    os.unlink(receipt)
ok("copy: even if every receipt is lost, the installed file survives", r.returncode == 1 and same(csrc, cpdst, ["top.json"]))
r = cp("--exclude", "cache/", "--exclude", "*.log", csrc + "/", f"{HOST}:st/cp2")
keep = [f for f in CP if not f.startswith(("cache/", "logs/"))]
ok("copy push, a trailing / (the contents into DST), --exclude on any path component, with a trailing / directories only (the file sub2/cache stays)",
   r.returncode == 0 and tree(os.path.join(HOME, "st/cp2")) == sorted(keep) and same(csrc, os.path.join(HOME, "st/cp2"), keep))

cpull = os.path.join(T, "cpull")
three = ["sub1/a.nii.gz", "sub1/b.txt", "top.json"]
r = cp("--only", "sub1", "--only", "*.json", f"{HOST}:st/cp/proj/", cpull)
ok("copy pull, --only on any path component: a top-level dir with everything under it, and a name pattern", r.returncode == 0
   and tree(cpull) == three and same(cpdst, cpull, three))
r = cp("--only", "*.nii.gz", "--exclude", "sub2", f"{HOST}:st/cp/proj/", os.path.join(T, "cpull2"))
ok("copy pull: --exclude wins over --only", r.returncode == 0 and tree(os.path.join(T, "cpull2")) == ["cache/d.nii.gz", "sub1/a.nii.gz"])
r = cp("-n", f"{HOST}:st/cp/proj/", cpull)
ok("copy -n pull: lists the files not here yet, copies nothing", r.returncode == 0
   and r.stdout.splitlines()[:-1] == sorted(set(CP) - set(three)) and tree(cpull) == three)
bt = os.path.join(cpull, "sub1/b.txt")
open(bt, "w").write("newer here")
os.utime(bt, ns=(MT + 10 ** 9, MT + 10 ** 9))
r = cp("-u", "--only", "sub1", f"{HOST}:st/cp/proj/", cpull)
ok("copy -u: a file newer at DST is skipped", r.returncode == 0 and open(bt).read() == "newer here" and "skipped 2" in r.stdout)
r = cp("--only", "sub1", f"{HOST}:st/cp/proj/", cpull)
ok("copy without -u: a file that differs at DST is replaced, newer there or not", r.returncode == 0 and same(cpdst, cpull, ["sub1/b.txt"]))

r = cp(os.path.join(csrc, "top.json"), f"{HOST2}:st/cpf")
ok("copy a file SRC into the dir DST; the other side named by its configured ssh name", r.returncode == 0
   and same(csrc, os.path.join(HOME, "st/cpf"), ["top.json"]) and f"to {HOST2}:st/cpf" in r.stdout)
r = cp(csrc + "/", f"{HOST}:st/cp3", env=dict(ENV, TUNNEL_TEST_BADMD5="top.json"))
ok("copy: a file still mismatched after the retries → exit 1, counted in the summary", r.returncode == 1
   and "1 missing or mismatched" in r.stdout and not os.path.exists(os.path.join(HOME, "st/cp3/top.json")))
chub, chub2 = os.path.join(T, "chub"), os.path.join(T, "chub2")
r = cp(csrc + "/", f"hub:{chub}")
ok("copy to the same machine (no ssh): hard links, content and mtime match", r.returncode == 0 and same(csrc, chub, CP)
   and os.stat(os.path.join(chub, "sub2/c.nii.gz")).st_ino == os.stat(os.path.join(csrc, "sub2/c.nii.gz")).st_ino)
r = cp(f"hub:{chub}/", chub2)
ok("copy from the same machine: copied (not linked), content and mtime match", r.returncode == 0 and same(csrc, chub2, CP)
   and os.stat(os.path.join(chub2, "sub2/c.nii.gz")).st_ino != os.stat(os.path.join(csrc, "sub2/c.nii.gz")).st_ino)
r = cp(csrc, os.path.join(T, "x"))
ok("copy with no remote side: usage error (exit 2)", r.returncode == 2 and "exactly one of SRC and DST" in r.stderr)
r = cp(csrc, "nowhere:x")
ok("copy to a name that is neither a machine nor an ssh name: exit 2, says so", r.returncode == 2 and "nowhere is neither" in r.stderr)
r = cp(f"{HOST}:st/none", os.path.join(T, "x"))
ok("copy from a path that does not exist: exit 1, says so", r.returncode == 1 and "no such file or directory" in r.stderr)

# mirror (the store operation backup): a tree and its symlinks to another machine, nothing deleted there
bsrc, bws = os.path.join(T, "msrc", "BT"), os.path.join(T, "msrc", "WS")
make(bsrc, {"a/x.bin": 300_000, "b/y.txt": 10, "top.json": 5, "z.bin": 0})
make(bws, {"w.txt": 7})
outside = os.path.join(T, "outside.txt")
open(outside, "w").write("o")
for rel, target in {"l_in": os.path.join(bsrc, "a/x.bin"), "c/l_ws": os.path.join(bws, "w.txt"), "l_out": outside, "l_rel": "a/x.bin",
                    "l_dangling": os.path.join(bsrc, "nosuch"), "ldir": os.path.join(bsrc, "a")}.items():
    os.makedirs(os.path.dirname(os.path.join(bsrc, rel)), exist_ok=True)
    os.symlink(target, os.path.join(bsrc, rel))
bk = os.path.join(HOME, "st", "bk")
bdst = os.path.join(bk, "BT")
moved = {bsrc: bdst, bws: os.path.join(bk, "WS")}
MIRROR = ("import json, sys; sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[2]); import tunnel; "
          "print('@@MIRROR ' + json.dumps(tunnel.mirror(*sys.argv[3:6], **json.loads(sys.argv[6]))))")


def mirror(src=bsrc, dst=bdst, env=ENV, host=HOST, **options):
    r = subprocess.run([sys.executable, "-c", MIRROR, HERE, os.path.join(os.path.dirname(HERE), "queue"), host, src, dst,
                        json.dumps(dict(moved=moved, **options))], capture_output=True, text=True, env=env, timeout=60)
    return r, (json.loads(r.stdout.rsplit("@@MIRROR ", 1)[1]) if "@@MIRROR " in r.stdout else None)


def links(root):
    return {os.path.relpath(os.path.join(d, n), root): os.readlink(os.path.join(d, n))
            for d, ds, fs in os.walk(root) for n in ds + fs if os.path.islink(os.path.join(d, n))}


BFILES = ["a/x.bin", "b/y.txt", "top.json", "z.bin"]
r, res = mirror()
ok("mirror: every file copied with its mtime, one stream for the entire tree", res is not None and same(bsrc, bdst, BFILES)
   and dict(res, bad=None) == dict(files=4, bytes=300_015, links=6, same=0, bad=None) and res["bad"] == []
   and r.stdout.count("continuous tunnel transfer") == 1, r.stdout + r.stderr)
ok("mirror: symlinks stay symlinks; an absolute one into a copied dir points into its copy, relative to the link; any other stays as it is",
   links(bdst) == {"l_in": "a/x.bin", "c/l_ws": "../../WS/w.txt", "l_out": outside, "l_rel": "a/x.bin", "l_dangling": "nosuch", "ldir": "a"},
   links(bdst))
ok("mirror: a symlinked dir is not entered", not os.path.isdir(os.path.join(bdst, "ldir")) or os.path.islink(os.path.join(bdst, "ldir")))
r, res = mirror()
ok("mirror again: nothing sent, every file already there", res is not None and (res["files"], res["links"], res["same"]) == (0, 0, 4)
   and "tunnel transfer" not in r.stdout, r.stdout + r.stderr)

os.unlink(os.path.join(bsrc, "b/y.txt"))
open(os.path.join(bdst, "only_there.txt"), "w").write("keep")
with open(os.path.join(bsrc, "top.json"), "w") as f:
    f.write("changed")
os.unlink(os.path.join(bsrc, "l_out"))
os.symlink(os.path.join(bws, "w.txt"), os.path.join(bsrc, "l_out"))
os.symlink("a", os.path.join(bsrc, "l_new"))
os.makedirs(os.path.join(bdst, "l_new"))
r, res = mirror()
ok("mirror after changes here: the changed file and symlink go over; a file deleted here and one only there both stay there",
   res is not None and same(bsrc, bdst, ["top.json"]) and os.path.isfile(os.path.join(bdst, "b/y.txt"))
   and open(os.path.join(bdst, "only_there.txt")).read() == "keep" and os.readlink(os.path.join(bdst, "l_out")) == "../WS/w.txt"
   and (res["files"], res["links"]) == (1, 1), (r.stdout + r.stderr, res))
ok("mirror: a dir there where a symlink is here stays, and is reported", res is not None and res["bad"] == ["l_new"]
   and os.path.isdir(os.path.join(bdst, "l_new")) and not os.path.islink(os.path.join(bdst, "l_new")), res)
shutil.rmtree(os.path.join(bdst, "l_new"))

old = open(os.path.join(bdst, "a/x.bin"), "rb").read()
make(bsrc, {"a/x.bin": 1000})
os.utime(os.path.join(bsrc, "a/x.bin"), ns=(MT + 5 * 10 ** 9, MT + 5 * 10 ** 9))
r, res = mirror(env=dict(ENV, TUNNEL_TEST_BADMD5="a/x.bin"))
ok("mirror: a file whose new version does not arrive keeps the old one there (nothing deleted), no .tunnelpart left, reported",
   res is not None and res["bad"] == ["a/x.bin"] and open(os.path.join(bdst, "a/x.bin"), "rb").read() == old
   and not os.path.exists(os.path.join(bdst, "a/x.bin.tunnelpart")), (r.stdout + r.stderr, res))
r, res = mirror()
ok("mirror run again: that file goes over now", res is not None and res["bad"] == [] and same(bsrc, bdst, ["a/x.bin"]), res)

SITE_OPS = os.path.join(os.path.dirname(HERE), "queue", "site_ops.py")
migrated = Path(bk, "hub", bsrc.lstrip("/"))
migrated.parent.mkdir(parents=True)
inode = os.stat(bdst).st_ino
os.rename(bdst, migrated)


def site_backup(*paths):
    req = dict(to=HOST, into=bk, paths=["hub:" + p for p in paths], data=T)
    return subprocess.run([sys.executable, SITE_OPS, "backup"], input=json.dumps(req), capture_output=True, text=True, env=ENV)


r = site_backup(bsrc + "/", bws)
got = json.loads(r.stdout.split("@@JSON ", 1)[1]) if "@@JSON " in r.stdout else None
ok("site_ops.py backup: reuse the moved tree, copy the sibling and keep destination-only files",
   r.returncode == 0 and got is not None and migrated.stat().st_ino == inode and not os.path.exists(bdst)
   and [(g["path"], g["same"], g["files"]) for g in got] == [("hub:" + bsrc, 3, 0), ("hub:" + bws, 0, 1)]
   and same(bws, str(migrated.parent / "WS"), ["w.txt"]) and (migrated / "b/y.txt").is_file()
   and (migrated / "only_there.txt").read_text() == "keep" and (migrated / "c/l_ws").is_file(), r.stdout + r.stderr)
r = site_backup(os.path.join(T, "nosuch"), bws)
ok("site_ops.py backup: a missing directory fails the backup before copying",
   r.returncode != 0 and "nosuch is not a dir here" in r.stderr and "@@JSON" not in r.stdout, r.stdout + r.stderr)


# Force the scanner and checker to get ahead of a blocked copy. Nothing
# waits for a group to fill, and no outstanding request limit caps discovery.
discovered, checked_all = threading.Event(), threading.Event()
received = []
count = 21_013


def discover(emit, stop):
    for i in range(count):
        emit((i,))
    discovered.set()


def compare(rows, stop, emit):
    for i, in rows:
        if i == 0:
            assert discovered.wait(15)
        emit((i,))
    checked_all.set()


def consume(i):
    if i == 0:
        assert checked_all.wait(15)
    received.append(i)


tunnel.pipeline(discover, compare, consume)
ok("scanner and checker can independently finish with over 20k pending files", received == list(range(count)))


def endless(emit, stop):
    while True:
        emit(("file",))


def relay(rows, stop, emit):
    for row in rows:
        emit(row)


def fail(rel):
    raise OSError("stopped")


try:
    tunnel.pipeline(endless, relay, fail)
    raise AssertionError("transfer error was lost")
except OSError as e:
    ok("a transfer failure stops both producers and preserves the original exception", str(e) == "stopped")


wide = Path(T, "wide")
user_files = {"first": 1, "second": 2, "third": 3, "last.tunnelpart": 4, "d/a.tunnelpart": 5, "e/last": 6}
user_files.update({tunnel.part_path("first", "owner"): 7, "d/alias.123.tmp": 1})
make(wide, user_files)
ok("listing retains regular and internal-looking user filenames", tunnel.scan(wide)[1].keys() == user_files.keys())
with open(Path(wide) / tunnel.part_path("first", "owner")) as active:
    tunnel.fcntl.flock(active, tunnel.fcntl.LOCK_SH)
    assert tunnel.part_path("first", "owner") not in tunnel.scan(wide)[1]
namespace = {}
exec(tunnel.remote_source(tunnel.walk_files), namespace)
found = list(namespace["walk_files"](wide))
ok("remote scan visits every entry exactly once", len(found) == len(user_files) and dict(found).keys() == user_files.keys())
live, archive = Path(T, "live"), Path(HOME, "archive")
sent = "job/.taskq/sent.json"
published = {sent: 5, "job/.taskq/logs/out": 4, "job/.fetch-user/data": 3, "job/.taskq/tmp/results": 2}
published["job/.taskq/.fetch-private/mounted/part"] = 1
make(live, published)
inbox = live / "job/.taskq/private"
inbox.mkdir(mode=0o700)
st = inbox.stat()
inbox = inbox.rename(inbox.with_name(f".fetch-{st.st_dev}-{st.st_ino}-" + "f"*64))
(inbox / "half").write_bytes(b"incomplete")
assert set(tunnel.scan(live)[1]) == published.keys()
ok("remote scan skips only the private fetch inbox", dict(namespace["walk_files"](live)).keys() == published.keys())
put = tunnel.Stream.put
versions = []


def replace_sent(stream, rel, row, *args):
    if rel == sent:
        versions.append(row[0])
        if len(versions) == 1:
            Path(T, "replacement").write_bytes(b"published")
            Path(T, "replacement").replace(live / sent)
    return put(stream, rel, row, *args)


with patch.dict(os.environ, HOME=HOME, TASKQ_SSH=FAKE), patch.dict(tunnel.machines().MACHINES, {HOST: dict(ssh=HOST, hostname=HOST)}), \
        patch.object(tunnel.Stream, "put", replace_sent):
    idx = Path(T, "live.sqlite")
    copied = tunnel.mirror(HOST, live, archive, index=idx)
    again = tunnel.mirror(HOST, live, archive, index=idx)
    ok("concurrent publication refreshes a stale stream entry and caches only the confirmed version",
       not copied["bad"] and versions == [5, 9] and copied["files"] == again["cached"] == len(published)
       and tree(archive) == sorted(published) and same(live, archive, published), (versions, copied, again))
names = list(user_files) + [f"d/missing{i}" for i in range(600)]
packed = tunnel.pack(names)
ok("compressed inventory round-trips paths", tunnel.unpack(packed) == names and len(packed) < len(json.dumps(names)))
try:
    tunnel.unpack(packed[:24])
    raise AssertionError("accepted truncated inventory")
except RuntimeError as e:
    assert "invalid inventory" in str(e)
exec(tunnel.remote_source(tunnel.examine), namespace)
observed = {r: namespace["examine"](wide, r, None) for r in names}
ok("per-file checks include missing paths", len(observed) == len(names) and
   {r: v for r, v in observed.items() if v is not None} == tunnel.scan(wide, list(user_files), True)[1])
(wide / "alias").symlink_to("d")
try:
    namespace["examine"](wide, "alias/a.tunnelpart", None)
    raise AssertionError("followed a parent symlink")
except RuntimeError as e:
    assert "parent is a symlink" in str(e)

# A blocked link must not discard the rest of its batch or enter the resume index.
link_src, link_dst, link_idx = (Path(T, name) for name in ("links-in", "links-out", "links.sqlite"))
link_src.mkdir()
(link_dst / "blocked").mkdir(parents=True)
for leaf in ["blocked", *(f"link-{i}" for i in range(tunnel.MEMBERS))]:
    (link_src / leaf).symlink_to("target")
make(link_src, {"target": 10})
link_batches = []
real_remote = tunnel.remote


def record_links(name, fn, root, *args, **kwargs):
    if fn is tunnel.put_links:
        link_batches.append(len(args[0]))
    return real_remote(name, fn, root, *args, **kwargs)


with patch.dict(os.environ, HOME=HOME, TASKQ_SSH=FAKE), patch.dict(tunnel.machines().MACHINES, {HOST: dict(ssh=HOST, hostname=HOST)}), \
        patch.object(tunnel, "remote", record_links):
    result = tunnel.mirror(HOST, link_src, link_dst, index=link_idx)
    ok("remote link commands are bounded and flush the last partial batch; the link that failed is bad, not counted",
       result["bad"] == ["blocked"] and result["links"] == tunnel.MEMBERS and link_batches == [tunnel.MEMBERS, 1] and not link_idx.exists())
    (link_dst / "blocked").rmdir()
    result = tunnel.mirror(HOST, link_src, link_dst, index=link_idx)
    ok("a resumed mixed tree sends only the unconfirmed link",
       result["cached"] == tunnel.MEMBERS + 1 and result["links"] == 1 and not result["bad"]
       and link_batches == [tunnel.MEMBERS, 1, 1] and os.readlink(link_dst / "blocked") == "target"
       and all((link_dst / f"link-{i}").is_symlink() for i in range(tunnel.MEMBERS)))

# Mirroring an unchanged tree scans the local source, not the remote namespace.
snap = Path(T) / "inventory.sqlite"
source_tree, dest = Path(T) / "incremental", Path(T) / "dest"
make(source_tree, {"a": 5, "dir/b": 7})
(source_tree / "symlink").symlink_to(bws + "/w.txt")


def backup(**kw):
    return tunnel.mirror("hub", source_tree, dest, {bws: str(dest.parent / "ws")}, index=snap, **kw)


counts = {}
first = backup(counts=counts)
batch = counts.pop("batch")
assert counts == dict(scanned=3, checked=3, reused=0, found=12)
counts["batch"] = batch
with patch.object(tunnel, "examine", side_effect=AssertionError("unchanged tree probed destination")):
    cached = backup(counts=counts)
ok("scans accumulate across trees in one batch and distinguish fresh checks from reused records",
   counts.pop("batch") == batch and counts == dict(scanned=6, checked=3, reused=3, found=12))
ok("incremental scan also caches cross-tree links", first["full"] and cached["cached"] == 3 and cached["same"] == 2
   and os.readlink(dest / "symlink") == "../ws/w.txt")
(dest / "a").unlink()
ok("forced audit repairs destination losses", backup(full=True)["files"] == 1 and (dest / "a").exists())
(dest / "dir/b").unlink()
with tunnel.closing(sqlite3.connect(snap)) as db, db:
    db.execute("UPDATE inventory SET checked=1, started=1")
with patch.object(tunnel, "examine", side_effect=AssertionError("expired index")):
    cached = backup()
ok("an old inventory stays incremental even after a destination-only deletion",
   not cached["full"] and cached["cached"] == 3 and not (dest / "dir/b").exists())
ok("manual verification still repairs destination-only deletions", backup(full=True)["files"] == 1 and (dest / "dir/b").exists())
# Same size and mtime, even to the nanosecond. The ctime changed.
(source_tree / "a").write_bytes(b"newer")
os.utime(source_tree / "a", ns=(MT, MT))
with patch.object(tunnel, "examine", wraps=tunnel.examine) as listing:
    changed = backup()
ok("one modified file alone is checked and replaced, even if mtime was restored",
   [call.args[1] for call in listing.call_args_list] == ["a"] and changed["files"] == 1 and (dest / "a").read_bytes() == b"newer")
previous = snap.read_bytes()
(source_tree / "a").write_bytes(b"again")
with patch.object(tunnel, "local_copy", return_value={"a": tunnel.FAILED}):
    ok("unacknowledged data never enters the inventory", backup()["bad"] == ["a"] and snap.read_bytes() == previous)
resumed = backup()
ok("an interrupted incremental backup checks the failed file and reuses unchanged entries",
   not resumed["full"] and resumed["cached"] == 2 and (dest / "a").read_bytes() == b"again")
previous = snap.read_bytes()
for target, fault in (("walk_files", OSError("unreadable")), ("examine", RuntimeError("unreachable")), ("examine", KeyboardInterrupt())):
    with patch.object(tunnel, target, side_effect=fault):
        try:
            backup(full=True)
            raise AssertionError("failure ignored")
        except (RuntimeError, KeyboardInterrupt):
            ok(f"inventory unchanged after {type(fault).__name__}", snap.read_bytes() == previous)
snap.write_text("truncated")
ok("corrupt index falls back to full verification", backup()["full"])
scan_inventory = tunnel.walk_files


def locked(*args, **kw):
    assert tunnel.core().flock(str(snap) + ".lock", wait=False) is None
    return scan_inventory(*args, **kw)


with patch.object(tunnel, "walk_files", locked):
    ok("incremental and forced scans hold the same inventory lock", backup()["cached"] == 3 and backup(full=True)["cached"] == 0)
(source_tree / "dir/b").unlink()
ok("removing source keeps old copy", not backup()["bad"] and (dest / "dir/b").exists())
saved = (dest / "dir/b").read_bytes()
(dest / "only-there").mkdir()
(dest / "only-there/archive").write_bytes(b"keep")
(dest / "only-link").symlink_to("only-there/archive")
audit = {}
ok("forced audit checks all source entries from zero and keeps destination-only files, trees and links",
   not backup(full=True, counts=audit)["bad"] and isinstance(audit.pop("batch"), float) and audit == dict(scanned=2, checked=2, reused=0, found=0)
   and (dest / "dir/b").read_bytes() == saved and (dest / "only-there/archive").read_bytes() == b"keep"
   and os.readlink(dest / "only-link") == "only-there/archive")
make(source_tree, {"dir/b": 7})
ok("a reintroduced file replaces its old backup even at equal size and mtime",
   backup()["files"] == 1 and same(source_tree, dest, ["dir/b"]))
previous = snap.read_bytes()
safe = (dest / "a").read_bytes()
(source_tree / "a").write_bytes(b"start")
copy_file = tunnel.local_copy


def mutate(*args, **kwargs):
    before = (source_tree / "a").stat()
    (source_tree / "a").write_bytes(b"final")
    os.utime(source_tree / "a", ns=(before.st_mtime_ns, before.st_mtime_ns))
    return copy_file(*args, **kwargs)


with patch.object(tunnel, "local_copy", side_effect=mutate) as changing:
    try:
        backup()
        raise AssertionError("changing source accepted")
    except RuntimeError as e:
        ok("continuous source changes exhaust bounded retries and preserve the previous index",
           "backup source changed" in str(e) and changing.call_count == 1 + tunnel.ROUNDS
           and snap.read_bytes() == previous and (dest / "a").read_bytes() == safe, str(e))
# A disappearing temporary file must not turn into endless retries or remove its older backup.
def vanished(*args, **kwargs):
    (source_tree / "a").unlink()
    return {"a": tunnel.FAILED}


with patch.object(tunnel, "local_copy", vanished):
    report = backup()
    with tunnel.closing(sqlite3.connect(snap)) as db:
        removed = not tunnel.Inventory.lookup(db, "a")
    ok("source deleted during transfer keeps the previous backup and leaves the inventory",
       not report["bad"] and (dest / "a").read_bytes() == safe and removed)

# A confirmed file in a full audit survives interruption. A forced audit ignores it.
one, two = Path(T) / "resume-src", Path(T) / "resume-dst"
make(one, {"p": 7, "q": 8})
resume = dict(name="hub", src=one, dst=two, index=T + "/resume.sqlite")
with patch.object(tunnel, "examine", side_effect=[None, KeyboardInterrupt()]):
    try:
        tunnel.mirror(**resume)
        raise AssertionError("second file did not interrupt")
    except KeyboardInterrupt:
        pass
with tunnel.closing(sqlite3.connect(resume["index"] + ".pending")) as db, db:
    db.execute("UPDATE inventory SET checked=1, started=1")
with patch.object(tunnel, "examine", wraps=tunnel.examine) as listing:
    result = tunnel.mirror(**resume)
    ok("resume checks only the unacknowledged file", listing.call_count == 1 and result["cached"] == 1
       and same(one, two, ["p", "q"]))
    ok("forced audit rechecks both files", not tunnel.mirror(**resume, full=True)["cached"] and listing.call_count == 3)

with patch.object(tunnel, "examine", side_effect=KeyboardInterrupt()):
    try:
        tunnel.mirror(**resume, full=True)
        raise AssertionError("audit did not interrupt")
    except KeyboardInterrupt:
        pass
(two / "p").unlink()
ok("resuming an interrupted manual audit ignores the previous complete inventory",
   tunnel.mirror(**resume)["cached"] == 0 and same(one, two, ["p", "q"]))

unsafe = Path(T) / "outside"
unsafe.mkdir()
(dest / "dir").rename(dest / "before")
(dest / "dir").symlink_to(unsafe)
make(source_tree, {"dir/b": 3})
try:
    backup()
    raise AssertionError("backup followed destination symlink")
except RuntimeError:
    ok("a destination directory link cannot divert a backup", not (unsafe / "b").exists())

# Simulate two remote hosts with one store. Pull then push through the real HTTP protocol.
remote_dst = Path(T) / "remote-dst"
relay = dict(host=HOST2, source=HOST, dst=remote_dst, index=T + "/relay.sqlite")
os.chmod(bsrc + "/top.json", 0o751)
# Hold both foreground directions and the reverse backup route.
with (tunnel.take_lock(HOST), tunnel.take_lock(HOST, sending=False),
      tunnel.take_lock(HOST2), tunnel.take_lock(HOST2, sending=False),
      tunnel.take_lock(HOST, background=True), tunnel.take_lock(HOST2, background=True, sending=False)):
    r, res = mirror(**relay)
stage = Path(HOME) / ".taskq/tmp/backup"
ok("relayed backup proceeds with task locks held on both peers, preserving files, links and metadata and cleaning staging",
   r.returncode == 0 and same(bsrc, remote_dst, ["top.json", "z.bin", "a/x.bin"]) and os.readlink(remote_dst / "l_rel") == "a/x.bin"
   and (remote_dst / "top.json").stat().st_mode & 0o777 == 0o751 and not list(stage.iterdir()), r.stdout + r.stderr)
r, res = mirror(**relay)
ok("unchanged remote tree needs no staging or push", res and res["cached"] == 10 and "tunnel transfer" not in r.stdout, r.stdout + r.stderr)
old = (remote_dst / "top.json").read_bytes()
make(bsrc, {"top.json": 64})
r, res = mirror(**relay, env=dict(ENV, TUNNEL_TEST_BADMD5="top.json"))
ok("failed pull never reaches the next machine and leaves no staging files", r.returncode != 0
   and (remote_dst / "top.json").read_bytes() == old and not list(stage.iterdir()), r.stdout + r.stderr)


wd = os.path.join(T, "wd")
os.makedirs(wd)
cmd = subprocess.run([sys.executable, "-c", f"import tunnel; print(tunnel.status_cmd({wd!r}))"], cwd=HERE, env=ENV,
                     capture_output=True, text=True).stdout.strip()
st = lambda: subprocess.run(["bash", "-c", cmd], env=ENV,  # noqa: E731
                            capture_output=True, text=True).stdout.split("\n")[0]
ok("status: unconfirmed launch is starting, not dead", st() == "@@TQ_TUNNEL_STATUS starting")
Path(wd, "done.json").write_text(json.dumps({"ok": True}))
ok("status: durable completion takes precedence over missing launch telemetry", st() == "@@TQ_TUNNEL_STATUS done")

sys.path.insert(0, HERE)
import tunnel  # noqa: E402
ok("the Hub cannot access a remote executor directly", tunnel.local("hub") and not tunnel.local("site-res"))
with patch.dict(os.environ, TASKQ_MACHINE="site-res"):
    assert tunnel.local("site-res") and not tunnel.local("hub")
with patch.dict(os.environ, TASKQ_MACHINE="unknown"):
    assert not tunnel.local("hub")
with patch.dict(tunnel.machines().MACHINES["site-res"], ssh=None, agent=True):
    ok("only peers on the Hub filesystem share files, even when commands require an agent",
       tunnel.local("site-res") and tunnel.machines().via("site-res") == ("agent", "site-res"))
try:
    tunnel.local("fake-res-host")
except KeyError:
    ok("an unknown machine never selects a local destination", True)
else:
    raise AssertionError("unknown machine accepted")


# transfer log protocol: the remote side prints "at <host>: download|upload", "complete" and "failed <path>: ..."; the hub reads them back
wdp = os.path.join(T, "proto_wd")
os.makedirs(wdp)
with open(os.path.join(wdp, "log"), "w") as f:
    f.write("at node1: download\ncomplete\nfailed a/x: test\n")
st = subprocess.run(["bash", "-c", tunnel.status_cmd(wdp)], env=ENV, capture_output=True, text=True).stdout.splitlines()
ok("transfer status reads back the remote 'at' line", st[-1] == "@@TQ_TUNNEL_PROGRESS at node1: download")
ok("wire frames group small files and stream large files independently",
   [len(group) for group in tunnel.frames([("a", 2), ("big", 1 << 27), ("b", 3)], 1024)] == [1, 2])
ok("small inputs can keep multiple writers busy within the same manifest",
   [len(group) for group in tunnel.frames([(str(i), 8192) for i in range(256)], tunnel.FRAME, 16)] == [16]*16)
ok("wire frames bound metadata for zero-length members",
   [len(group) for group in tunnel.frames([(str(i), 0) for i in range(129)], 1024*1024)] == [128, 1])

# The fake ssh takes 0.2 s per command to expose overlapping transfers.
SLOW = dict(ENV, TUNNEL_TEST_SSH_SLEEP="0.2")


def start(*args, env=SLOW):
    p = subprocess.Popen([sys.executable, *command(*args)], env=dict(env, PYTHONUNBUFFERED="1"),
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    p.lines = []
    p.reader = threading.Thread(target=lambda: p.lines.extend((time.monotonic(), ln) for ln in p.stdout), daemon=True)
    p.reader.start()
    return p


def span(p):
    """Arrival times of "tunnel transfer of" and the last "done:" line (seconds, monotonic)."""
    ts = [t for t, ln in p.lines if "tunnel transfer of" in ln or "done:" in ln]
    return ts[0], ts[-1]


def finish(p):
    p.wait(timeout=300)
    p.reader.join(timeout=30)
    return p.returncode, "".join(ln for _, ln in p.lines)


cdst = {h: os.path.join(HOME, f"st/conc_{h}") for h in (HOST, HOST2)}
ps = [start("push", h, src, f"st/conc_{h}", lst) for h in (HOST, HOST2)]
(r1, o1), (r2, o2) = finish(ps[0]), finish(ps[1])
(s1, e1), (s2, e2) = map(span, ps)
ok("two different machines transfer at once: both finish, all match", r1 == 0 and r2 == 0 and all(same(src, d, FILES) for d in cdst.values()))
b0 = min(s1, s2)
ok(f"two different machines transfer at once: times overlap ({s1 - b0:.1f}-{e1 - b0:.1f} s, {s2 - b0:.1f}-{e2 - b0:.1f} s), no queueing",
   s1 < e2 and s2 < e1 and "waiting for it" not in o1 + o2)

for d in cdst.values():
    shutil.rmtree(d)
ps = [start("push", HOST, src, f"st/conc_{h}", lst) for h in (HOST, HOST2)]
(r1, o1), (r2, o2) = finish(ps[0]), finish(ps[1])
(s1, e1), (s2, e2) = map(span, ps)
ok("two transfers to the same machine: both finish, all match", r1 == 0 and r2 == 0 and all(same(src, d, FILES) for d in cdst.values()))
ok("two transfers to the same machine: queue, one starts after the other ends", (s2 >= e1 or s1 >= e2) and "another tunnel transfer to plainhost is running, waiting for it" in o1 + o2)

outbound = os.path.join(HOME, "st/duplex")
inbound = os.path.join(T, "duplex")
push = start("push", HOST, src, outbound, lst)
pull = start("pull", HOST, "st/remote", inbound, items)
(r1, o1), (r2, o2) = finish(push), finish(pull)
(s1, e1), (s2, e2) = span(push), span(pull)
ok("a push and pull for one peer overlap and verify both payloads",
   r1 == r2 == 0 and same(src, outbound, FILES) and same(rsrc, inbound, FILES)
   and s1 < e2 and s2 < e1 and "waiting for it" not in o1 + o2, o1 + o2)

pulls = [start("pull", HOST, "st/remote", inbound + str(i), items) for i in range(2)]
(r1, o1), (r2, o2) = map(finish, pulls)
ok("two pulls from one peer still queue",
   r1 == r2 == 0 and all(same(rsrc, inbound + str(i), FILES) for i in range(2))
   and "another tunnel transfer from plainhost is running, waiting for it" in o1 + o2, o1 + o2)

shutil.rmtree(dst)
stale = os.path.join(SRV, "Z" * 32 + ".json")
with open(stale, "w") as f:
    tunnel.json.dump(dict(files={}), f)
p = start("push", HOST, src, "st/pushed", lst)
for _ in range(600):  # wait for the work dir there (server is up, session recognized)
    if server_pid() and os.listdir(RWD):
        break
    time.sleep(0.05)
killed = server_pid()
os.kill(killed, signal.SIGKILL)
r, o = finish(p)
ok("shared server killed mid-transfer: a new one starts, the transfer still finishes, all match", r == 0 and same(src, dst, FILES) and server_pid() not in (None, killed))
ok("sessions whose transfer process is gone are cleaned up by the server", not os.path.exists(stale))

os.kill(server_pid(), signal.SIGKILL)
shutil.rmtree(pdst)
r = run("pull", HOST, "st/remote", pdst, items)
ok("next transfer after the server is killed works (pull)", r.returncode == 0 and same(rsrc, pdst, FILES))

pid = server_pid()
for _ in range(100):
    if not tunnel.alive(pid):
        break
    time.sleep(0.1)
ok("server exits after a few idle seconds (TUNNEL_IDLE) with no sessions", not tunnel.alive(pid) and not [f for f in os.listdir(SRV) if f.endswith((".json", ".out"))])

bind = f"127.0.0.1:{PORT}"
key = tunnel.server_key(SRV)
reserve = tunnel.socket.create_server
attempts = []


def delayed_bind(*args, **kwargs):
    attempts.append(1)
    if len(attempts) < 3:
        raise OSError(errno.EADDRINUSE, "old listener closing")
    return reserve(*args, **kwargs)


with patch.object(tunnel.socket, "create_server", side_effect=delayed_bind):
    ready = tunnel.ensure_server(bind, SRV, key, start=True)
ok("one Hub step retries a busy port and returns only after authenticated readiness",
   ready and len(attempts) == 3 and tunnel.probe(bind, SRV, key) == "ours")
pid = server_pid()
os.kill(pid, signal.SIGTERM)
for _ in range(100):
    if not tunnel.alive(pid):
        break
    time.sleep(.01)

# once our server has exited, anything may listen on bind. A stand-in server: answers every request "ok" (as the previous
# version did for GET /), or with FAKE_VERSION a proof made with our key and that version; logs what it was sent; writes the
# server dir's pid file only when run as "<script> _serve <bind> <server dir>" (how a server of ours runs)
FAKE_SRV = os.path.join(T, "fake_server.py")
with open(FAKE_SRV, "w") as f:
    f.write(f"""import hashlib, hmac, http.server, os, sys
bind, d = sys.argv[-2], sys.argv[-1]
host, port = bind.rsplit(":", 1)
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def do_GET(self):
        with open(os.environ["FAKE_LOG"], "a") as f:
            f.write(f"{{self.command}} {{self.path}} {{'token' if self.headers.get({tunnel.TOKEN_HEADER!r}) else '-'}}\\n")
        b, n = b"ok", self.headers.get({tunnel.CHALLENGE_HEADER!r})
        if n and os.environ.get("FAKE_VERSION"):
            k = open(os.path.join(d, {tunnel.KEY_FILE!r})).read().strip().encode()
            b = ("ok " + os.environ["FAKE_VERSION"] + " " + hmac.new(k, b"xfer server " + n.encode(), hashlib.sha256).hexdigest()).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)
    do_PUT = do_POST = do_GET
srv = http.server.HTTPServer((host, int(port)), H)
if sys.argv[1] == "_serve":
    open(os.path.join(d, {tunnel.PID_FILE!r}), "w").write(str(os.getpid()) + "\\n")
srv.serve_forever()
""")


def fake(*args, **env):
    log_ = os.path.join(T, f"fake_{len(os.listdir(T))}.log")
    p = subprocess.Popen([sys.executable, FAKE_SRV, *args], env=dict(ENV, FAKE_LOG=log_, **env), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    threading.Thread(target=p.wait, daemon=True).start()
    for _ in range(100):
        try:
            urllib.request.urlopen(urllib.request.Request(f"http://{args[-2]}/", headers=tunnel.UA), timeout=1).read()
            break
        except OSError:
            time.sleep(0.05)
    return p, log_


def stop(p):
    if p.poll() is None:
        p.kill()
    p.wait()


for ver, what in ((None, "a server of the previous version (answers GET / without a proof)"), ("1", "our server of an older version (proof, version 1)")):
    p, flog = fake("_serve", f"127.0.0.1:{PORT}", SRV, **({"FAKE_VERSION": ver} if ver else {}))
    shutil.rmtree(dst, ignore_errors=True)
    r = run("push", HOST, src, "st/pushed", lst)
    gone = p.poll() is not None
    stop(p)
    ok(f"{what} on bind, named by our pid file: stopped and replaced by this version's, the transfer works",
       r.returncode == 0 and same(src, dst, FILES) and gone and f"stopping the file server pid {p.pid}" in r.stdout
       and server_pid() not in (None, p.pid) and tunnel.alive(server_pid()))
    ok(f"{what}: it was sent only the challenge (no token, no file)", open(flog).read().split("\n")[:-1] in (["GET / -"], ["GET / -"] * 2))
    try:
        os.kill(server_pid(), signal.SIGKILL)
    except (ProcessLookupError, TypeError):
        pass

# A fully matching push now completes without opening a data session.
# Require one missing file for each file-server refusal test.
os.unlink(os.path.join(dst, "top.pth"))
p, flog = fake("other", f"127.0.0.1:{PORT}", os.path.join(T, "elsewhere"))
r = run("push", HOST, src, "st/pushed", lst)
alive_ = p.poll() is None
stop(p)
ok("another process on bind (not ours, cannot answer with our key): the transfer refuses, says why, sends it no token and no file",
   r.returncode != 0 and "is taken by a process that is not this account's file server" in r.stdout + r.stderr and alive_
   and all(ln == "GET / -" for ln in open(flog).read().split("\n")[:-1]) and not [f for f in os.listdir(SRV) if f.endswith(".json")])

# our server in the moment it exits when idle: shutdown() has stopped answering, server_close() has not run yet (bind still
# listens, connections wait unanswered and are reset when it closes) and the pid file may already be gone
EXITING = os.path.join(T, "exiting.py")
with open(EXITING, "w") as f:
    f.write("import socket, sys, time\nh, p = sys.argv[1].rsplit(':', 1)\ns = socket.socket()\n"
            "s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\ns.bind((h, int(p)))\ns.listen(16)\n"
            "time.sleep(float(sys.argv[2]))\ns.close()\n")
p = subprocess.Popen([sys.executable, EXITING, f"127.0.0.1:{PORT}", "1"])
time.sleep(0.3)
shutil.rmtree(dst, ignore_errors=True)
r = run("push", HOST, src, "st/pushed", lst)
stop(p)
ok("bind held a moment without an answer (our server exiting when idle): not taken for another process, the transfer starts a server and works",
   r.returncode == 0 and same(src, dst, FILES) and "is taken by a process" not in r.stdout + r.stderr)
try:
    os.kill(server_pid(), signal.SIGKILL)
except (ProcessLookupError, TypeError):
    pass

ok("public address check: https anywhere, plain http only to this machine",
   tunnel.url_ok("https://t.example.org") and tunnel.url_ok("http://127.0.0.1:1") and tunnel.url_ok("http://localhost:8")
   and not tunnel.url_ok("http://t.example.org") and not tunnel.url_ok("ftp://t.example.org") and not tunnel.url_ok("https://"))
os.unlink(os.path.join(dst, "top.pth"))
r = run("push", HOST, src, "st/pushed", lst, env=dict(ENV, TUNNEL_URL="http://t.example.org"))
ok("a non-https address for the file server: the transfer refuses before making a session", r.returncode != 0
   and "is not https" in r.stdout + r.stderr and not [f for f in os.listdir(SRV) if f.endswith(".json")])

# local executor (ssh is None): no tunnel, no lock, copy directly here
lsrc, ldst = os.path.join(T, "lsrc"), os.path.join(T, "lhome_dst")
make(lsrc, FILES)
os.chmod(os.path.join(lsrc, "a/b/y.bin"), 0o600)
os.symlink(os.path.join(lsrc, "top.pth"), os.path.join(lsrc, "link.pth"))
ok("local file lists follow file links, mirror reads their targets",
   tunnel.scan(Path(lsrc))[1]["link.pth"] == [FILES["top.pth"], MT]
   and tunnel.scan(lsrc, ["link.pth"], links=True)[1] == {"link.pth": os.path.join(lsrc, "top.pth")})
real_scan = os.scandir


def partial_scan(path):
    if os.path.basename(path) == "b":
        raise OSError("directory read failed")
    return real_scan(path)


with patch.object(os, "scandir", partial_scan):
    try:
        tunnel.scan(lsrc)
    except OSError as e:
        ok("copy source inventory does not accept a partial tree", "directory read failed" in str(e))
    else:
        raise AssertionError("unreadable directory was silently omitted")
bad = tunnel.push("hub", lsrc, ldst, [*FILES, "link.pth"])
ok("local push: all match, hard-linked on the same disk (a source symlink followed: its target linked), no .tunnelpart", not bad
   and same(lsrc, ldst, [*FILES, "link.pth"]) and os.stat(os.path.join(ldst, "a/b/y.bin")).st_mode & 0o777 == 0o600
   and os.stat(os.path.join(ldst, "a/x.bin")).st_ino == os.stat(os.path.join(lsrc, "a/x.bin")).st_ino
   and os.stat(os.path.join(ldst, "link.pth")).st_ino == os.stat(os.path.join(lsrc, "top.pth")).st_ino
   and not os.path.islink(os.path.join(ldst, "link.pth")) and not any(p.endswith(".tunnelpart") for p in tree(ldst)))
lcp = os.path.join(T, "lcopied")
with patch.object(tunnel.os, "link", side_effect=OSError("test: another disk")), \
        patch.object(tunnel, "digest_at", wraps=tunnel.digest_at) as digest:
    bad = tunnel.push("hub", lsrc, lcp, list(FILES))
ok("local push where a hard link fails (another disk): copied, MD5 of the copy compared with the source's, mode and mtime set",
   not bad and same(lsrc, lcp, FILES) and os.stat(os.path.join(lcp, "a/x.bin")).st_ino != os.stat(os.path.join(lsrc, "a/x.bin")).st_ino
   and os.stat(os.path.join(lcp, "a/b/y.bin")).st_mode & 0o777 == 0o600
   and len(digest.call_args_list) == len(FILES) and all(c.args[1].endswith(".tunnelpart") for c in digest.call_args_list))
lnl = os.path.join(T, "lnolink")
assert not tunnel.push("hub", lsrc, lnl, list(FILES))
assert os.path.samefile(os.path.join(lsrc, "a/x.bin"), os.path.join(lnl, "a/x.bin"))
with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as events:
    bad = tunnel.push("hub", lsrc, lnl, list(FILES), link=False)
inventory = [json.loads(line[len(proto.XFER_MARK):]) for line in events.getvalue().splitlines()]
inventory = [e for e in inventory if e["phase"] in ("scanning", "checking")]
ok("a push reports its inventory: files listed and checked, bytes selected for sending",
   inventory and {k: inventory[-1][k] for k in ("scanned", "checked", "check_total", "found")}
   == dict(scanned=4, checked=4, check_total=4, found=sum(FILES.values())), inventory[-1:])
ok("local push with link=False (a workspace copy, which its step may change in place): copied even where a hard link would work",
   not bad and same(lsrc, lnl, FILES) and os.stat(os.path.join(lnl, "a/x.bin")).st_ino != os.stat(os.path.join(lsrc, "a/x.bin")).st_ino)
LITEMS = [(r_, n, MT) for r_, n in FILES.items()]
lpull = os.path.join(T, "lpull")
bad = tunnel.pull("hub", lsrc, lpull, LITEMS)
ok("local pull: all match, mtime set (copied, not hard-linked)", not bad and same(lsrc, lpull, FILES)
   and os.stat(os.path.join(lpull, "a/x.bin")).st_ino != os.stat(os.path.join(lsrc, "a/x.bin")).st_ino)
os.unlink(os.path.join(lpull, "top.pth"))
bad = tunnel.pull("hub", lsrc, lpull, [("top.pth", FILES["top.pth"], MT + 1)])
ok("local pull: a source file no longer as listed (another mtime) is not copied", bad == ["top.pth"])


def half_copy(src, dst, progress):  # interrupted halfway: half written, then an error
    dst.write(src.read(os.fstat(src.fileno()).st_size // 2))
    raise OSError("test: copied halfway")


shutil.rmtree(lpull)
os.makedirs(os.path.join(lpull, "a"))
open(os.path.join(lpull, "a/x.bin.tunnelpart"), "wb").write(b"old")  # partial left by a previous kill
two = [("a/x.bin", FILES["a/x.bin"], MT), ("top.pth", FILES["top.pth"], MT)]
with patch.object(tunnel, "copy_body", half_copy):
    bad = tunnel.pull("hub", lsrc, lpull, two)
ok("interrupted local copy removes only its own incomplete staging files", sorted(bad) == ["a/x.bin", "top.pth"]
   and not os.path.exists(os.path.join(lpull, "a/x.bin")) and not os.path.exists(os.path.join(lpull, "top.pth"))
   and [p for p in tree(lpull) if p.endswith(".tunnelpart")] == ["a/x.bin.tunnelpart"]
   and open(os.path.join(lpull, "a/x.bin.tunnelpart"), "rb").read() == b"old")
bad = tunnel.pull("hub", lsrc, lpull, two)
ok("local copy after a half-copy: completed", not bad and same(lsrc, lpull, ["a/x.bin", "top.pth"]))

events, real_fsync, real_replace = [], tunnel.os.fsync, tunnel.os.replace
tunnel.os.fsync = lambda fd: (events.append(("sync", os.readlink(f"/proc/self/fd/{fd}"))), real_fsync(fd))[1]


def track_replace(a, b, **kwargs):
    parent = os.readlink(f"/proc/self/fd/{kwargs['src_dir_fd']}") if "src_dir_fd" in kwargs else ""
    events.append(("move", os.path.realpath(os.path.join(parent, a))))
    return real_replace(a, b, **kwargs)


tunnel.os.replace = track_replace
try:
    shutil.rmtree(lpull)
    bad = tunnel.pull("hub", lsrc, lpull, LITEMS)
finally:
    tunnel.os.fsync, tunnel.os.replace = real_fsync, real_replace
moves = [a for k, a in events if k == "move" and a.endswith(".tunnelpart")]
ok("received files are flushed to disk before they get their final name (after a power cut a name never points at unwritten data)",
   not bad and same(lsrc, lpull, FILES) and len(moves) == len(FILES)
   and all(("sync", a) in events and events.index(("sync", a)) < events.index(("move", a)) for a in moves))


with patch.dict(os.environ, HOME=HOME, TASKQ_SSH=FAKE), patch.dict(tunnel.machines().MACHINES, {HOST: dict(ssh=HOST, hostname=HOST)}):
    ok("listing over ssh: every regular file under the path with its size and mtime",
       tunnel.listing(HOST, "st/cp/proj") == ("dir", {r_: (n, MT) for r_, n in CP.items()}))
    ok("listing: only the rels asked for (a missing one left out); a file path; a missing path",
       tunnel.listing(HOST, "st/cp/proj", ["top.json", "nope"]) == ("dir", {"top.json": (2, MT)})
       and tunnel.listing(HOST, "st/cp/proj/top.json") == ("file", {"": (2, MT)}) and tunnel.listing(HOST, "st/none") == ("none", {}))
for verb in ("push", "pull", "check"):
    r = fixture.run(os.path.join(HERE, "tunnel.py"), verb, HOST, csrc, "st/cp/proj", lst, env=ENV)
    ok(f"private list command {verb} removed", r.returncode == 2)

# only taskq hub run starts or replaces the file server: a dry run never does, and where a hub run is up no other process does
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import cfg  # noqa: E402
import proto as tunnel_proto  # noqa: E402
HS_DIR = os.path.join(T, "hubrun_state")
os.makedirs(HS_DIR)
HR = Path(HS_DIR, tunnel_proto.HUB_RUN + ".json")
with patch.dict(os.environ, HOME=HOME):
    account_lock = Path(cfg.account_lock_path())
account_lock.parent.mkdir(parents=True, exist_ok=True)
cmd = [sys.executable, "-c", """
import sys, os, fcntl
print("ready", flush=True)
sys.stdin.readline()
locks = [open(p, "w+") for p in sys.argv[1:]]
for f in locks:
    fcntl.flock(f, fcntl.LOCK_EX)
    print(os.getpid(), file=f, flush=True)
print("locked", flush=True)
sys.stdin.read()
""", account_lock, Path(HS_DIR, tunnel_proto.HUB_RUN + ".lock")]
with patch.dict(os.environ, TASKQ_STATE=HS_DIR, HOME=HOME), subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as hub:
    assert hub.stdout.readline() == b"ready\n"
    ok("no hub run up: this process may start the file server", tunnel.may_start())
    os.environ["TASKQ_DRY"] = "1"
    ok("a dry run (TASKQ_DRY) never starts the file server", not tunnel.may_start())
    del os.environ["TASKQ_DRY"]
    HR.write_text(json.dumps({"pid": os.getpid()}))
    ok("the hub run file names a live process that is not a hub run (left behind): no hub run up", tunnel.core().hub_run() is None and tunnel.may_start())
    hub.stdin.write(b"lock\n")
    hub.stdin.flush()
    assert hub.stdout.readline() == b"locked\n"
    HR.write_text(json.dumps({"pid": hub.pid, "identity": tunnel.core().process_identity(hub.pid)}))
    ok("a hub run up in another process: this one may not start the file server", tunnel.core().hub_run() == hub.pid and not tunnel.may_start())
    gone = os.path.join(T, "srv_gone")
    os.makedirs(gone)
    free = fixture.free_port(26000, 29000)
    ok("a hub run up elsewhere and nothing on bind: ensure_server reports and starts nothing",
       tunnel.ensure_server(f"127.0.0.1:{free}", gone, tunnel.server_key(gone)) is False
       and not os.path.exists(os.path.join(gone, "serve.pid")))
    with patch.dict(os.environ, TUNNEL_BIND=f"127.0.0.1:{free}", TUNNEL_URL=f"http://127.0.0.1:{free}"), patch.object(time, "sleep"):
        try:
            tunnel.Session({"a/x.bin": (5, 1_700_000_000_000_000_000)}, dst=gone).open()
            err = ""
        except RuntimeError as e:
            err = str(e)
    import socket  # noqa: E402
    with socket.socket() as so:
        free_still = so.connect_ex(("127.0.0.1", free)) != 0
    ok("a transfer while a hub run is up elsewhere and no server answers: refused, says only taskq hub run starts it, starts nothing",
       "only taskq hub run starts" in err and free_still)

# a hub API change restarts the hub's file server only through SERVER_VERSION: its latest note names the current API
note = next(ln for ln in open(tunnel.__file__) if ln.startswith("SERVER_VERSION = "))
last = re.search(r"(\d+): [^;]*hub API (\d+)$", note.rstrip())
ok(f"SERVER_VERSION's latest note names hub API {tunnel_proto.API_VERSION}",
   last and last.groups() == (str(tunnel.SERVER_VERSION), str(tunnel_proto.API_VERSION)))

fixture.finish()

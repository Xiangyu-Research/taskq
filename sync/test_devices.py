#!/usr/bin/env python3
"""Tests for sync/devices.py: device keys and their text, signing, the hub's key files and their check, and taskq device
add / list / rm (temp HOME and state dir, the fixture's hub). Connects to no machine.  python3 sync/test_devices.py"""
import json
import re
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
import proto as P  # noqa: E402
import devices  # noqa: E402

T = tempfile.mkdtemp(prefix="test_devices_")
FAILS = []


def ok(name, cond, why=None):
    print(("PASS:" if cond else "FAIL:") + name)
    if not cond:
        FAILS.append(name)
        if why is not None:
            print("     ", repr(why)[:1500])


def refused(text):
    try:
        devices.parse_key(text)
    except ValueError:
        return True
    return False


# ---------------- key text ----------------
S = "A" * 20 + "b-_9" * 6
ok("a key reads back as its device and secret, with the spaces of a paste around it",
   devices.parse_key(devices.key_text("mac", S)) == ("mac", S) and devices.parse_key(f"  {P.DEVICE_KEY}.mac-2.{S}\n") == ("mac-2", S)
   and devices.key_text("mac", S) == f"{P.DEVICE_KEY}.mac.{S}")
ok("text that is not a key is refused: another prefix, a name that is not one, a short secret or one with other characters, more or "
   "fewer parts, nothing",
   all(refused(x) for x in (f"tq2.mac.{S}", f"{P.DEVICE_KEY}.Mac.{S}", f"{P.DEVICE_KEY}.mac.{S[:31]}", f"{P.DEVICE_KEY}.mac.{S[:-1]}=",
                            f"{P.DEVICE_KEY}.mac.{S}.x", f"{P.DEVICE_KEY}.{S}", "", None, f"{P.DEVICE_KEY}.{'a' * 33}.{S}")))

# ---------------- signing ----------------
auth, nonce = devices.credential("mac", S, "GET", "/device/api/x?a=1", now=1000)
m = devices.CRED_RE.fullmatch(auth)
ok("a credential: the scheme, the device, the time, a fresh nonce and the request's signature",
   m is not None and m.groups()[:3] == ("mac", "1000", nonce) and m.group(4) == devices.sign(S, devices.REQUEST, "mac", 1000, nonce, "GET", "/device/api/x?a=1", devices.digest(b""))
   and devices.credential("mac", S, "GET", "/", now=1000)[1] != devices.credential("mac", S, "GET", "/", now=1000)[1])
ok("a reply's signature covers the device, the request's nonce, the status and the body",
   len({devices.reply_sig(S, "mac", nonce, 200, b"x"), devices.reply_sig(S, "mac", nonce, 404, b"x"), devices.reply_sig(S, "mac", nonce, 200, b"y"),
        devices.reply_sig(S, "pc", nonce, 200, b"x"), devices.reply_sig(S, "mac", "0" * 32, 200, b"x"), devices.reply_sig(S[::-1], "mac", nonce, 200, b"x")}) == 6
   and devices.reply_sig(S, "mac", nonce, 200, b"x") == devices.reply_sig(S, "mac", nonce, "200", b"x"))

# ---------------- the hub's keys ----------------
D = os.path.join(T, "srv")
os.mkdir(D, 0o700)
reg = devices.Registry(D)
ok("no keys yet: none, and no dir made by looking", reg.names() == [] and reg.get("mac") is None and not os.path.exists(reg.dir))
r = reg.add("mac", "read", "me@here", "my laptop", now=1234)
ok("a key made: its record in proto.DEVICE_FIELDS, in a dir and a file of this account only",
   tuple(r) == P.DEVICE_FIELDS and (r["name"], r["scope"], r["made"], r["by"], r["note"]) == ("mac", "read", 1234, "me@here", "my laptop")
   and devices.SECRET_RE.fullmatch(r["secret"]) and reg.get("mac") == r and os.stat(reg.dir).st_mode & 0o777 == 0o700
   and os.stat(reg.path("mac")).st_mode & 0o777 == 0o600 and os.listdir(reg.dir) == ["mac.json"])


def raises(f):
    try:
        f()
    except ValueError as e:
        return str(e)
    return None


ok("refused, with the reason: a device that has a key (without replace), a name that is not one, a scope that is not one",
   "has a key already" in raises(lambda: reg.add("mac", "read", "x")) and "not a device name" in raises(lambda: reg.add("Mac", "read", "x"))
   and "not a device name" in raises(lambda: reg.add("../x", "read", "x")) and "no scope" in raises(lambda: reg.add("pc", "root", "x"))
   and reg.get("mac") == r and reg.names() == ["mac"])
reg.seen("mac", 5000)
ok("a request that held is remembered as the device's last", reg.last("mac") == 5000 and reg.last("pc") is None)
reg.seen("mac", 5000 + P.DEVICE_SEEN - 1)
ok("at most every DEVICE_SEEN seconds", reg.last("mac") == 5000)
reg.seen("mac", 5000 + P.DEVICE_SEEN)
ok("and after that, again", reg.last("mac") == 5000 + P.DEVICE_SEEN)
r2 = reg.add("mac", "read", "me@here", replace=True)
ok("replaced: a new secret, the last request forgotten", r2["secret"] != r["secret"] and reg.get("mac") == r2 and reg.last("mac") is None and r2["note"] is None)
with open(reg.path("bad"), "w") as f:
    f.write("{not json")
with open(reg.path("other"), "w") as f:
    json.dump(dict(r2, name="mac"), f)
with open(reg.path("weak"), "w") as f:
    json.dump(dict(r2, name="weak", secret="short"), f)
with open(reg.path("wide"), "w") as f:
    json.dump(dict(r2, name="wide", scope="everything"), f)
with open(os.path.join(reg.dir, "Upper.json"), "w") as f:
    json.dump(dict(r2, name="Upper"), f)
with open(reg.path("x", ".json.123.tmp"), "w") as f:
    f.write("{}")
ok("a file that is not a good key is no key: unreadable, another device's record, a secret or scope that is not one; files whose "
   "names are not device names are not listed",
   [reg.get(n) for n in ("bad", "other", "weak", "wide", "Upper")] == [None] * 5 and reg.names() == ["bad", "mac", "other", "weak", "wide"])
ok("revoked: gone, and its last request with it; revoking again or a name that is not one says there was none",
   reg.remove("mac") is True and reg.get("mac") is None and reg.remove("mac") is False and reg.remove("../srv") is False)

# ---------------- the check ----------------
reg = devices.Registry(os.path.join(T, "srv2"))
os.mkdir(os.path.join(T, "srv2"), 0o700)
k = reg.add("mac", "read", "me@here")
log = []
check = devices.Verifier(reg, log.append)
NOW = 10 ** 9
a, n = devices.credential("mac", k["secret"], "GET", "/device/api/summary", now=NOW)
got = check("GET", "/device/api/summary", a, now=NOW + 5)
ok("credentials that hold: the device's record and the request's nonce; the request remembered as its last",
   got == (k, n) and reg.last("mac") == NOW + 5 and log == [])
ok("the same request again: refused", check("GET", "/device/api/summary", a, now=NOW + 6) is None and "nonce was taken" in log[-1])
b, _ = devices.credential("mac", k["secret"], "POST", "/device/api/x", body=b"{}", now=NOW)
ok("the body is signed too", check("POST", "/device/api/x", b, b"{}", now=NOW) is not None
   and check("POST", "/device/api/x", devices.credential("mac", k["secret"], "POST", "/device/api/x", body=b"{}", now=NOW)[0], b"{ }", now=NOW) is None)
ok("a time more than DEVICE_SKEW off: refused on either side; at DEVICE_SKEW, taken",
   check("GET", "/", devices.credential("mac", k["secret"], "GET", "/", now=NOW - P.DEVICE_SKEW - 1)[0], now=NOW) is None and "clock is -301 s" in log[-1]
   and check("GET", "/", devices.credential("mac", k["secret"], "GET", "/", now=NOW + P.DEVICE_SKEW + 1)[0], now=NOW) is None and "clock is +301 s" in log[-1]
   and check("GET", "/", devices.credential("mac", k["secret"], "GET", "/", now=NOW - P.DEVICE_SKEW)[0], now=NOW) is not None)
ok("another method or target than the one signed, another key: refused",
   check("HEAD", "/a", devices.credential("mac", k["secret"], "GET", "/a", now=NOW)[0], now=NOW) is None
   and check("GET", "/a?x=2", devices.credential("mac", k["secret"], "GET", "/a?x=1", now=NOW)[0], now=NOW) is None
   and check("GET", "/a", devices.credential("mac", "z" * 43, "GET", "/a", now=NOW)[0], now=NOW) is None and any("signature does not hold" in x for x in log))
before = len(log)
ok("credentials of another kind, or none: refused without a word in the log",
   [check("GET", "/", x, now=NOW) for x in (None, "", "Bearer abc", a + " ", a.replace(P.DEVICE_AUTH, "taskq-v2"))] == [None] * 5 and len(log) == before)
ok("a device without a key: refused, said in the log", check("GET", "/", devices.credential("pc", k["secret"], "GET", "/", now=NOW)[0], now=NOW) is None
   and "device pc: no such key" in log[-1])
before = len(log)
for i in range(3):
    check("GET", "/", devices.credential("pc", k["secret"], "GET", "/", now=NOW + i)[0], now=NOW + i)
ok("the same refusal is said at most once a minute", len(log) == before)
check("GET", "/", devices.credential("pc", k["secret"], "GET", "/", now=NOW + devices.P.SAY_AGAIN)[0], now=NOW + devices.P.SAY_AGAIN)
ok("and again after that", len(log) == before + 1)
c, cn = devices.credential("mac", k["secret"], "GET", "/z", now=NOW + 1000)
check("GET", "/z", c, now=NOW + 1000)
ok("nonces are kept only while their time can still pass", all(abs(NOW + 1000 - t) <= P.DEVICE_SKEW for t in check.nonces.values())
   and ("mac", cn) in check.nonces)

# ---------------- taskq device ----------------
HOME, PROJ, TQ, DATA, ST = (os.path.join(T, x) for x in ("home", "proj", "tq", "data", "state"))
for d in (HOME, PROJ, TQ, DATA, ST):
    os.makedirs(d)
os.chmod(ST, 0o700)
with open(os.path.join(PROJ, ".taskq.toml"), "w") as f:
    f.write(f'config = "{fixture.CONFIG}"\nplugins = ["{fixture.PLUGINS}"]\n')
ENV = dict({k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}, HOME=HOME, TASKQ_DIR=TQ, TASKQ_DATA=DATA, TASKQ_STATE=ST,
           TASKQ_MACHINE="hub", PYTHONDONTWRITEBYTECODE="1", TASKQ_FORMAT_ANY="1")
KEYS = os.path.join(ST, "tunnel_srv", P.DEVICES)
subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import db; db.connect(create=True).close()", os.path.join(CORE, "queue")],
               env=ENV, check=True)


def tq(*args, **env):
    return subprocess.run([sys.executable, os.path.join(CORE, "bin", "taskq"), *args], cwd=PROJ, env=dict(ENV, **env), capture_output=True, text=True,
                          timeout=120)


r = tq("device", "list")
ok("no keys: said so", r.returncode == 0 and r.stdout.strip() == "no device keys (taskq device add <name>)", (r.stdout, r.stderr))
r = tq("device", "add", "mac", "--note", "my laptop")
lines = r.stdout.splitlines()
key = devices.parse_key(lines[-1]) if r.returncode == 0 else None
ok("add: the key printed once with what to run on that machine (the hub's address from the machine table); kept in the file "
   "service's dir",
   r.returncode == 0 and "  taskq login https://transfer.example.org" in lines and key[0] == "mac"
   and devices.Registry(os.path.dirname(KEYS)).get("mac")["secret"] == key[1] and os.listdir(KEYS) == ["mac.json"], (r.stdout, r.stderr))
r = tq("device", "add", "mac")
ok("add again without --replace: refused, the key unchanged", r.returncode == 2 and "has a key already" in r.stderr
   and devices.Registry(os.path.dirname(KEYS)).get("mac")["secret"] == key[1], r.stderr)
r = tq("device", "add", "mac", "--replace")
new = devices.parse_key(r.stdout.splitlines()[-1]) if r.returncode == 0 else None
ok("--replace: a new key; the old one no longer works", r.returncode == 0 and "replaced (the old one no longer works)" in r.stdout and new[1] != key[1]
   and devices.Registry(os.path.dirname(KEYS)).get("mac")["secret"] == new[1], (r.stdout, r.stderr))
ok("a name that is not one, a scope that is not one: refused", tq("device", "add", "My-Mac").returncode == 2 and tq("device", "add", "pc", "--scope", "x").returncode == 2)
tq("device", "add", "box2", "--note", "spare", "--scope", "operate")
r, j = tq("device", "list"), tq("device", "list", "--json")
o = json.loads(j.stdout) if j.returncode == 0 else {}
ok("list: each device with its scope, when it was made, its last request (never yet) and note, and who made it; never a secret",
   r.returncode == 0 and r.stdout.splitlines()[0].split() == ["device", "scope", "made", "last", "request", "note"]
   and [x.split()[0] for x in r.stdout.splitlines()[1:]] == ["box2", "mac"] and "never" in r.stdout and " spare (by " in r.stdout
   and r.stdout.splitlines()[2].endswith("never             (by " + r.stdout.split("(by ")[-1].strip()), r.stdout)
ok("list: the columns line up, the widest scope too", len({x.index(w) for x, w in zip(r.stdout.splitlines(), ("scope", "operate", "read"))}) == 1
   and len({re.search(r"\d{4}-\d\d-\d\d", x).start() for x in r.stdout.splitlines()[1:]} | {r.stdout.index("made")}) == 1
   and new[1] not in r.stdout + j.stdout, r.stdout)
ok("list --json: proto.DEVICE_LIST of DEVICE_ROW", tuple(o) == P.DEVICE_LIST and o["version"] == P.VERSION and all(tuple(x) == P.DEVICE_ROW for x in o["devices"])
   and [(x["name"], x["note"], x["seen"]) for x in o["devices"]] == [("box2", "spare", None), ("mac", None, None)], j.stdout)
r = tq("device", "rm", "box2", "nosuch")
ok("rm: revoked, and a device without a key named (exit gone)", r.returncode == P.EXIT["gone"] and "device box2: key revoked" in r.stdout
   and "device nosuch: no such key" in r.stderr and os.listdir(KEYS) == ["mac.json"], (r.stdout, r.stderr))
ev = tq("events", "--kind", P.EV_DEVICE, "--json", "--since", "all")
rows = [json.loads(x) for x in ev.stdout.splitlines() if x.startswith("{")]
ok("each key made, replaced and revoked is in the event log, with the device as its key and who did it",
   [(x["key"], x["msg"]) for x in rows] == [("mac", "device key made: mac (read)"), ("mac", "device key replaced: mac (read)"),
                                              ("box2", "device key made: box2 (operate)"), ("box2", "device key revoked: box2")]
   and all(x["data"].get("by") for x in rows), ev.stdout + ev.stderr)
r = tq("device", "list", TASKQ_MACHINE="site-pueue")
ok("on another machine than the hub: refused, naming the hub", r.returncode == P.EXIT["no_queue"] and "runs on the hub (hub)" in r.stderr, r.stderr)

shutil.rmtree(T, ignore_errors=True)
print(f"\n{len(FAILS)} failures" if FAILS else "\nall passed")
sys.exit(1 if FAILS else 0)

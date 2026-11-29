#!/usr/bin/env python3
"""Device keys: machines that use the hub API over the network, under proto.DEVICE_PREFIX on the store's file service.

    taskq device add <name> [--scope read|operate|admin] [--note TEXT] [--replace]   make a key for one device and print it, once
    taskq device list [--json]                                         the devices, who made each key, when each last asked something
    taskq device rm <name>...                                          revoke keys

The protocol (how a request is signed, how an answer is) is in proto.py next to DEVICE_PREFIX; this file holds both sides of
it: signing, used by the device (sync/hubclient.py), and the hub's keys and their check, used by the file service (sync/web.py).

The keys live in the file service's dir (proto.DEVICES), which the file service reads at every request: a new key works and a
revoked one stops at once, without a restart, whichever checkout started the service. The hub keeps each secret as the
device does, since a signature can only be checked with it; it never sends one anywhere after taskq device add printed it.
"""
import argparse
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto as P  # noqa: E402

NAME_RE = re.compile(P.DEVICE_NAME)
SECRET_RE = re.compile(r"[A-Za-z0-9_-]{32,128}")
CRED_RE = re.compile(rf"{re.escape(P.DEVICE_AUTH)} ({P.DEVICE_NAME}):([0-9]{{1,12}}):({P.DEVICE_NONCE}):([0-9a-f]{{64}})")
REQUEST, REPLY = P.DEVICE_AUTH + " request", P.DEVICE_AUTH + " reply"
SAY_AGAIN = 60  # seconds before the same refusal is logged again


# ---------------- signing (both sides) ----------------
def sign(secret, *parts):
    return hmac.new(secret.encode(), "\n".join(str(p) for p in parts).encode(), hashlib.sha256).hexdigest()


def digest(body):
    return hashlib.sha256(body or b"").hexdigest()


def credential(name, secret, method, target, body=b"", now=None):
    """-> (the Authorization value of one request, its nonce). target: the path and query exactly as they are sent."""
    ts, nonce = str(int(time.time() if now is None else now)), secrets.token_hex(16)
    return f"{P.DEVICE_AUTH} {name}:{ts}:{nonce}:{sign(secret, REQUEST, name, ts, nonce, method, target, digest(body))}", nonce


def reply_sig(secret, name, nonce, status, raw):
    """The DEVICE_SIG of an answer. raw: its body before any Content-Encoding."""
    return sign(secret, REPLY, name, nonce, status, digest(raw))


def key_text(name, secret):
    return f"{P.DEVICE_KEY}.{name}.{secret}"


def parse_key(text):
    """A device key as taskq device add printed it -> (name, secret); raises ValueError."""
    parts = (text or "").strip().split(".")
    if len(parts) != 3 or parts[0] != P.DEVICE_KEY or not NAME_RE.fullmatch(parts[1]) or not SECRET_RE.fullmatch(parts[2]):
        raise ValueError(f"not a device key: one reads {P.DEVICE_KEY}.<name>.<secret>, as taskq device add printed it")
    return parts[1], parts[2]


# ---------------- the hub's keys ----------------
class Registry:
    """The device keys in the file service's dir d."""

    def __init__(self, d):
        self.dir = os.path.join(d, P.DEVICES)
        self.touched = {}  # name -> when this process last updated its .seen

    def path(self, name, ext=".json"):
        return os.path.join(self.dir, name + ext)

    def names(self):
        try:
            return sorted(f[:-5] for f in os.listdir(self.dir) if f.endswith(".json") and NAME_RE.fullmatch(f[:-5]))
        except OSError:
            return []

    def get(self, name):
        """-> the record (proto.DEVICE_FIELDS) of a key that can be used, or None."""
        if not NAME_RE.fullmatch(name or ""):
            return None
        try:
            with open(self.path(name)) as f:
                r = json.load(f)
        except (OSError, ValueError):
            return None
        if not isinstance(r, dict) or r.get("name") != name or r.get("scope") not in P.API_SCOPES or not SECRET_RE.fullmatch(str(r.get("secret"))):
            return None
        return {k: r.get(k) for k in P.DEVICE_FIELDS}

    def add(self, name, scope, by, note=None, replace=False, now=None):
        """A new key -> its record; raises ValueError (a name that is not one, a scope that is not one, a device that has a key
        without replace)."""
        if not NAME_RE.fullmatch(name or ""):
            raise ValueError(f"{name!r} is not a device name ({P.DEVICE_NAME})")
        if scope not in P.API_SCOPES:
            raise ValueError(f"no scope {scope!r} (scopes: {', '.join(P.API_SCOPES)})")
        p = self.path(name)
        if os.path.lexists(p) and not replace:
            raise ValueError(f"device {name} has a key already (--replace makes a new one; the old one stops working)")
        os.makedirs(self.dir, mode=0o700, exist_ok=True)
        r = dict(zip(P.DEVICE_FIELDS, (name, secrets.token_urlsafe(32), scope, int(time.time() if now is None else now), by, note or None)))
        tmp = f"{p}.{os.getpid()}.tmp"
        with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), "w") as f:
            json.dump(r, f)
        os.replace(tmp, p)
        self.forget(name)
        return r

    def remove(self, name):
        """-> whether it had a key."""
        if not NAME_RE.fullmatch(name or ""):
            return False
        try:
            os.unlink(self.path(name))
        except FileNotFoundError:
            return False
        self.forget(name)
        return True

    def forget(self, name):
        self.touched.pop(name, None)
        try:
            os.unlink(self.path(name, ".seen"))
        except FileNotFoundError:
            pass

    def seen(self, name, now):
        """A request of this device held at now (its .seen is updated at most every DEVICE_SEEN seconds)."""
        if now - self.touched.get(name, 0) < P.DEVICE_SEEN:
            return
        self.touched[name] = now
        p = self.path(name, ".seen")
        try:
            os.close(os.open(p, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600))
            os.utime(p, (now, now))
        except OSError:
            pass

    def last(self, name):
        """-> when the device last asked something and it held (epoch seconds), or None."""
        try:
            return int(os.stat(self.path(name, ".seen")).st_mtime)
        except OSError:
            return None


class Verifier:
    """Checks a request's device credentials against a Registry. A nonce is taken once: those seen are kept in memory for as
    long as their time can still pass."""

    def __init__(self, reg, log=None):
        self.reg, self.log = reg, log or (lambda msg: None)
        self.lock = threading.Lock()
        self.nonces = {}  # (device, nonce) -> its ts
        self.said = {}  # refusal logged -> when

    def __call__(self, method, target, auth, body=b"", now=None):
        """-> (the device's record, the request's nonce) when its credentials hold, else None (why goes to the log, except for
        requests without credentials of this kind)."""
        now = time.time() if now is None else now
        m = CRED_RE.fullmatch(auth or "")
        if not m:
            return None
        name, ts, nonce, sig = m.groups()
        r = self.reg.get(name)
        if r is None:
            return self.refuse(f"device {name}: no such key", now)
        if abs(now - int(ts)) > P.DEVICE_SKEW:
            return self.refuse(f"device {name}: its clock is {int(ts) - now:+.0f} s off this machine's", now)
        if not hmac.compare_digest(sig, sign(r["secret"], REQUEST, name, ts, nonce, method, target, digest(body))):
            return self.refuse(f"device {name}: the signature does not hold (another key, or the request was changed on the way)", now)
        with self.lock:
            for k in [k for k, t in self.nonces.items() if now - t > P.DEVICE_SKEW]:
                del self.nonces[k]
            again = (name, nonce) in self.nonces
            self.nonces[(name, nonce)] = int(ts)
        if again:
            return self.refuse(f"device {name}: a request sent again (its nonce was taken already)", now)
        self.reg.seen(name, now)
        return r, nonce

    def refuse(self, why, now):
        if now - self.said.get(why, 0) >= SAY_AGAIN:
            self.said[why] = now
            self.log(f"hub API: refused {why}")
        return None


# ---------------- taskq device ----------------
def when(ts):
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts)) if ts else "never"


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq device", description="Device keys: machines that read the hub API over the network (taskq login there)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("add", help="make a key for one device and print it, once")
    p.add_argument("name", help=f"the device's name ({P.DEVICE_NAME})")
    p.add_argument("--scope", choices=list(P.API_SCOPES), default="read",
                   help="what the device may do: " + "; ".join(f"{k}: {v}" for k, v in P.API_SCOPES.items()) + " (default read)")
    p.add_argument("--note", help="what the device is, shown by taskq device list")
    p.add_argument("--replace", action="store_true", help="the device has a key already: make a new one; the old one stops working")
    p = sub.add_parser("list", help="the devices, who made each key and when each last asked something")
    p.add_argument("--json", action="store_true", help="one line of JSON (proto.DEVICE_LIST, DEVICE_ROW; never the secrets)")
    p = sub.add_parser("rm", help="revoke keys: their requests are refused from now on")
    p.add_argument("names", nargs="+", metavar="name")
    a = ap.parse_args(argv)
    import taskq
    if taskq.here() != taskq.queue_host():
        print(f"taskq device: runs on the hub ({taskq.queue_host()}); this is {taskq.here()}", file=sys.stderr)
        return P.EXIT["no_queue"]
    import tunnel
    try:
        me = tunnel.here()
        reg = Registry(tunnel.srv_dir())
    except RuntimeError as e:
        print(f"taskq device: {e}", file=sys.stderr)
        return 1
    if a.cmd == "list":
        rows = [dict(zip(P.DEVICE_ROW, (r["name"], r["scope"], r["made"], r["by"], r["note"], reg.last(r["name"]))))
                for r in filter(None, map(reg.get, reg.names()))]
        if a.json:
            print(json.dumps(dict(zip(P.DEVICE_LIST, (P.VERSION, rows))), ensure_ascii=False))
        elif not rows:
            print("no device keys (taskq device add <name>)")
        else:
            w = max(len("device"), *(len(r["name"]) for r in rows)) + 2
            s = max(map(len, P.API_SCOPES)) + 2
            print(f"{'device':<{w}}{'scope':<{s}}{'made':<18}{'last request':<18}note")
            for r in rows:
                print(f"{r['name']:<{w}}{r['scope']:<{s}}{when(r['made']):<18}{when(r['seen']):<18}" + " ".join(filter(None, (r["note"], f"(by {r['by']})"))))
        return 0
    import events
    import switches
    if a.cmd == "add":
        had = reg.get(a.name) is not None
        try:
            r = reg.add(a.name, a.scope, switches.by(), a.note, a.replace)
        except ValueError as e:
            print(f"taskq device: {e}", file=sys.stderr)
            return 2
        events.add("device", f"device key {'replaced' if had else 'made'}: {a.name} ({a.scope})", kind=P.EV_DEVICE, key=a.name,
                   data=dict(scope=a.scope, by=r["by"], note=r["note"]))
        print(f"device {a.name}: key {'replaced (the old one no longer works)' if had else 'made'}, scope {a.scope}. It is shown only now.\n\n"
              f"On that machine run\n\n  taskq login {me['transfer'][0]}\n\nand paste this key when asked:\n\n  {key_text(a.name, r['secret'])}")
        return 0
    rc = 0
    for n in a.names:
        if reg.remove(n):
            events.add("device", f"device key revoked: {n}", kind=P.EV_DEVICE, key=n, data=dict(by=switches.by()))
            print(f"device {n}: key revoked; its requests are refused from now on")
        else:
            print(f"device {n}: no such key", file=sys.stderr)
            rc = P.EXIT["gone"]
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

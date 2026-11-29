#!/usr/bin/env python3
"""Tests for hubact.py (taskq hub do) with the fixture config on a temp hub database; no machine contacted.
  1. argv_of: parameters -> the arguments of taskq <action>; every refusal, with its kind;
  2. the command: the parameters on stdin, one line of JSON out (API_DONE or a refusal) and its exit code; the action runs here
     for the caller (by), without TASKQ_DRY, within API_DO_TIMEOUT; off the hub it refuses.
    python3 monitor/test_hubact.py
"""
import contextlib
import io
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
Q = os.path.join(os.path.dirname(HERE), "queue")
sys.path.insert(0, os.path.join(Q, "testdata"))
import fixture  # noqa: E402

fixture.use()
os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=fixture.tmpdir())
sys.path.insert(0, Q)
sys.path.insert(0, HERE)
import db as D  # noqa: E402

D.connect(create=True)
import hubact as HD  # noqa: E402
import hubapi as HA  # noqa: E402
import proto as P  # noqa: E402
import switches  # noqa: E402
import taskq  # noqa: E402

fails = 0


def ok(what, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


def refused(name, params, scope=None):
    try:
        HD.argv_of(name, params, scope)
    except HD.Refused as e:
        return e.kind
    return None


# ---- 1 ----
ok("argv_of: options in the order of API_ACTIONS, the keys after --, so a key that looks like an option stays a key",
   HD.argv_of("nice", dict(keys=["a/b/0", "--all"], nice=5, dry_run=True)) == ["--nice", "5", "-n", "--", "a/b/0", "--all"]
   and HD.argv_of("nice", dict(nice=0, keys=["a/b/0"], dry_run=False)) == ["--nice", "0", "--", "a/b/0"])
ok("argv_of: an action that needs nothing; every option it takes",
   HD.argv_of("retry", {}) == [] and HD.argv_of("retry", dict(site="lab/gpu0", all_failed=True, exp="E1"))
   == ["--exp", "E1", "--all-failed", "--site", "lab/gpu0"] and HD.argv_of("stop", dict(keys=["k"], why="a test")) == ["--why", "a test", "--", "k"])
ok("argv_of: a scope that covers the action, or none given (the widest)",
   HD.argv_of("resume", dict(keys=["k"]), "operate") == HD.argv_of("resume", dict(keys=["k"])) == ["--", "k"])
long = "x" * (P.API_PARAMS[1] + 1)
cases = [("an action that is not one", ("Nice", {}), "not_found"), ("a document", ("summary", {}), "not_allowed"),
         ("a scope that does not cover it", ("nice", dict(keys=["k"], nice=1), "read"), "forbidden"),
         ("a scope that is none", ("nice", dict(keys=["k"], nice=1), "admin"), "forbidden"),
         ("parameters that are not an object", ("resume", ["k"]), "bad_request"), ("a parameter it does not take", ("resume", dict(keys=["k"], nice=1)), "bad_request"),
         ("a parameter it needs left out", ("nice", dict(keys=["k"])), "bad_request")]
cases += [(f"{k} as {v!r:.20}", ("nice" if k in ("nice", "dry_run") else "stop" if k == "why" else "retry", dict({"keys": ["k"], "nice": 1} if k in ("nice", "dry_run") else {}, **{k: v})), "bad_request")
          for k, v in (("nice", "5"), ("nice", True), ("nice", 5.0), ("nice", None), ("dry_run", 1), ("dry_run", "yes"), ("why", ""), ("why", long), ("why", "two\nlines"),
                       ("keys", "k"), ("keys", []), ("keys", [""]), ("keys", [1]), ("keys", ["a\tb"]), ("site", 3), ("all_failed", "true"))]
got = [(what, refused(*args), kind) for what, args, kind in cases]
ok("argv_of refuses, with its kind: " + "; ".join(w for w, _, _ in cases), all(g == k for _, g, k in got), [x for x in got if x[1] != x[2]])
ok("every action needs a scope API_SCOPES names, and takes only parameters API_ARGS describes",
   all(need in P.API_SCOPES and set(needs + takes) <= set(P.API_ARGS) for needs, takes, need, _ in P.API_ACTIONS.values()))


# ---- 2 ----
def do(*a, data=b""):
    raw, err = io.BytesIO(), io.StringIO()
    out = io.TextIOWrapper(raw, encoding="ascii", errors="strict")
    was = sys.stdin
    sys.stdin = io.TextIOWrapper(io.BytesIO(data))
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = HD.main(list(a))
    finally:
        sys.stdin = was
    out.flush()
    return rc, raw.getvalue().decode(), err.getvalue()


def nice_of(k):
    return next(t["nice"] for t in taskq.read_tasks() if t["key"] == k)


def ops():
    raw = io.BytesIO()
    out = io.TextIOWrapper(raw, encoding="utf-8")
    with contextlib.redirect_stdout(out):
        HA.main(["ops"])
    out.flush()
    return json.loads(raw.getvalue())["ops"]


taskq.run(["add", "--nice", "50", "--exp", "arch_m"])
K = [x["key"] for x in taskq.read_tasks()]
rc, out, err = do("nice", "--by", "device mac", data=json.dumps(dict(keys=[K[0]], nice=7, dry_run=True)).encode())
o = json.loads(out)
ok("a dry run: exit 0, one line of API_DONE with taskq nice's exit code and what it printed; nothing changed or recorded",
   rc == 0 and out.count("\n") == 1 and tuple(o) == P.API_DONE and (o["action"], o["rc"]) == ("nice", 0) and any(K[0] in ln for ln in o["out"])
   and nice_of(K[0]) == 50 and ops() == [], (rc, out, err))
os.environ["TASKQ_DRY"] = "1"
rc, out, err = do("nice", "--by", "device mac", "--scope", "operate", data=json.dumps(dict(keys=[K[0]], nice=7)).encode())
del os.environ["TASKQ_DRY"]
o = json.loads(out)
ok("an action: run here for the caller (by), whatever TASKQ_DRY says in this environment; recorded with who",
   rc == 0 and o["rc"] == 0 and nice_of(K[0]) == 7 and [(x["action"], x["by"], x["keys"]) for x in ops()] == [("nice", "device mac", [K[0]])], (rc, out, err))
rc, out, err = do("stop", data=json.dumps(dict(keys=["nope/x/0"])).encode())
o = json.loads(out)
ok("an action that fails: still exit 0 (it ran), its own exit code as rc and its message in err; by defaults to this account here",
   rc == 0 and o["rc"] == P.EXIT["gone"] and o["err"] and ops()[0]["by"] == switches.by(), (rc, out, err))
r = [do(*a, data=d) for a, d in ((["nice", "--scope", "read"], json.dumps(dict(keys=[K[0]], nice=8)).encode()), (["summary"], b"{}"), (["nope"], b"{}"),
                                 (["resume"], b""), (["resume"], b"[1"), (["resume"], b"\xff\xfe"), (["resume"], b"{" * (P.API_BODY + 1)))]
ok("refusals: one line of {version, error} and the exit codes of hub get (forbidden 3); the body empty, not JSON, not UTF-8 or too long",
   [(x[0], json.loads(x[1])["error"]["kind"]) for x in r] == [(P.EXIT["api_forbidden"], "forbidden"), (P.EXIT["api_bad"], "not_allowed"), (P.EXIT["api_none"], "not_found")]
   + [(P.EXIT["api_bad"], "bad_request")] * 4 and all(tuple(json.loads(x[1])) == P.API_ERROR for x in r) and nice_of(K[0]) == 7 and len(ops()) == 2,
   [x[:2] for x in r])
P.API_DO_TIMEOUT = 0.01
rc, out, err = do("resume", data=json.dumps(dict(keys=[K[0]])).encode())
P.API_DO_TIMEOUT = 60
o = json.loads(out)
ok("an action not done within API_DO_TIMEOUT: stopped, rc 124 and why", rc == 0 and o["rc"] == 124 and "did not finish within" in o["err"][-1], out)
os.environ["TASKQ_MACHINE"] = "site-pueue"
rc, out, err = do("resume", data=json.dumps(dict(keys=[K[0]])).encode())
os.environ["TASKQ_MACHINE"] = "hub"
ok("off the hub: refused before reading the parameters, nothing printed on stdout", rc == P.EXIT["no_queue"] and out == "" and "runs on the hub" in err, (rc, out, err))

print(f"\n{fails} failures" if fails else "\nAll passed")
sys.exit(1 if fails else 0)

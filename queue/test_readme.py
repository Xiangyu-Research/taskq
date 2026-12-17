"""The READMEs match the code: README.md's command table matches bin/taskq's TREE; field tables are not pasted (taskq machines
fields prints every schema.py table); the files in CLAUDE.md's "which files to test after a change" table exist and every test
file is listed there or is a source file's own test_<name>; core paths mentioned in the READMEs exist; the timings table matches proto.timings_markdown() and the exit-code table states proto.EXIT's codes. Reads only the core's own
files; runs sites/mtab.py fields with the fixed config in queue/testdata/.
"""
import glob
import importlib.machinery
import importlib.util
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402
import schema  # noqa: E402

ok = fixture.ok


def read(rel):
    with open(os.path.join(CORE, rel), encoding="utf-8") as f:
        return f.read()


def between(text, start, end):
    """The text between start ... end (one per pair)."""
    return re.findall(re.escape(start) + r"\n(.*?)\n" + re.escape(end), text, re.S)


def cli():
    """Load bin/taskq as a module (the file has no .py)."""
    loader = importlib.machinery.SourceFileLoader("taskq_cli", os.path.join(CORE, "bin", "taskq"))
    spec = importlib.util.spec_from_loader("taskq_cli", loader)
    m = importlib.util.module_from_spec(spec)
    loader.exec_module(m)
    return m


READMES = ("README.md", "queue/README.md")
TEXT = {r: read(r) for r in READMES}

# ---------------- command table ----------------
m = cli()
want = set()
for name, node in m.TREE.items():
    if isinstance(node, m.Group):
        want |= {f"{name} {sub}" for sub in node.cmds}
    else:
        want.add(name)
blocks = between(TEXT["README.md"], "<!-- commands -->", "<!-- /commands -->")
ok("README.md has one command table (<!-- commands --> ... <!-- /commands -->)", len(blocks) == 1)
rows = re.findall(r"^\| `taskq ([^`]+)` \|", blocks[0] if blocks else "", re.M)
have = set(rows)
ok(f"the command table has every command and subcommand in TREE (hidden groups too), missing: {sorted(want - have)}", not want - have)
ok(f"the command table has no command TREE does not, extra: {sorted(have - want)}", not have - want)
ok("every command has one row", len(rows) == len(have))
hidden = [n for n, c in m.TREE.items() if isinstance(c, m.Group) and c.hidden]
ok(f"hidden groups ({', '.join(hidden)}) are listed in the command table too", hidden and all(any(r.startswith(h + " ") for r in rows) for h in hidden))

# ---------------- field tables ----------------
ok("schema.TABLES names field tables of schema.py", schema.TABLES and all(isinstance(getattr(schema, t, None), dict) for t in schema.TABLES))
ok("no field table is pasted in the READMEs (taskq machines fields prints them)", not any("<!-- fields:" in TEXT[r] for r in READMES))
ok("queue/README.md names every table taskq machines fields prints", all(t in TEXT["queue/README.md"] for t in schema.TABLES))

env = dict(os.environ, TASKQ_CONFIG=fixture.CONFIG, TASKQ_PLUGINS=fixture.PLUGINS)
mtab = os.path.join(CORE, "sites", "mtab.py")


def fields(*a):
    return subprocess.run([sys.executable, mtab, "fields", *a], capture_output=True, text=True, env=env, timeout=60)


def listed(out, t):
    return out.startswith(f"{t}: ") or f"\n{t}: " in out


r = fields()
ok("mtab.py fields: every table with its title, every field with its type, default and meaning", r.returncode == 0
   and all(listed(r.stdout, t) and schema.TABLES[t] in r.stdout for t in schema.TABLES)
   and all(re.search(rf"^  {re.escape(k)} +{re.escape(v[0])} ", r.stdout, re.M) for t in schema.TABLES for k, v in getattr(schema, t).items()))
r = fields("STEP_FIELDS", "PROJECT_FIELDS")
ok("mtab.py fields <table...>: only those", r.returncode == 0 and listed(r.stdout, "STEP_FIELDS") and listed(r.stdout, "PROJECT_FIELDS")
   and not listed(r.stdout, "MACHINE_FIELDS"))
r, r2 = fields("NO_SUCH"), fields("--markdown")
ok("mtab.py fields with an unknown table (or the removed --markdown) -> exit 2, usage lists the tables",
   r.returncode == 2 and r2.returncode == 2 and all(t in r.stderr for t in schema.TABLES))

# ---------------- timings table ----------------
import proto  # noqa: E402
tables = [b for r in READMES for b in between(TEXT[r], "<!-- timings -->", "<!-- /timings -->")]
ok("the READMEs have one timings table (<!-- timings --> ... <!-- /timings -->)", len(tables) == 1)
ok("the timings table matches what proto.py generates" + ("" if tables and tables[0] == proto.timings_markdown() else
   " (differs: regenerate with python3 queue/proto.py timings and paste it between the markers)"), tables and tables[0] == proto.timings_markdown())
ok("timings_markdown: a duration, a pair and a count in people's units",
   "| `PASS_MAX` | 30 min |" in proto.timings_markdown() and "| `CRASH_BACKOFF` | 1 min, 30 min |" in proto.timings_markdown()
   and "| `DRAIN_FAILS` | 3 |" in proto.timings_markdown() and proto.span(7 * 86400) == "7 d" and proto.span(90) == "90 s")
named = {k for r in READMES for k in re.findall(r"`([A-Z][A-Z0-9_]+)`", TEXT[r]) if k in proto.TIMINGS}
ok(f"every TIMINGS constant is named in the READMEs, not named: {sorted(set(proto.TIMINGS) - named)}", set(proto.TIMINGS) <= named)


# ---------------- exit-code table ----------------

EXIT_ROWS = {"`taskq` itself": ["no_queue"], "`taskq add`": ["spec_refused"], "`taskq submit`": ["spec_refused", "refused", "ws_done"], "`taskq patch`": ["spec_refused", "refused"],
             "`taskq rm`": ["refused", "gone"], "`taskq worker next`": ["next_ok", "nothing", "wait", "paused"],
             "`taskq worker beat --strict`": ["lost"], "`queue/run_task.sh`": [k for k in proto.EXIT if k.startswith("run_")],
             "`queue/spec.py done`": [k for k in proto.EXIT if k.startswith("done_")], "`taskq internal pass`": ["pass_busy"],
             "`taskq hub get`": ["api_bad", "api_none", "api_read"], "external commands the scheduler runs": ["timeout"]}
EXIT_INSIDE = {"old_bundle", "job_failed", "job_busy", "job_none"}
EXIT_EXACT = ("`taskq worker next`", "`queue/run_task.sh`", "`queue/spec.py done`")
rows = {}
for ln in TEXT["README.md"].split("Exit codes (`proto.EXIT`):", 1)[-1].strip().splitlines():
    if not ln.startswith("|"):
        break
    m = re.fullmatch(r"\| (.+?) \| (.+) \|", ln)
    if m:
        rows[m.group(1)] = {int(c) for c in re.findall(r"(?:^|; )(\d+) ", m.group(2))}
left = sorted(set(proto.EXIT) - EXIT_INSIDE - {k for ks in EXIT_ROWS.values() for k in ks})
ok("every proto.EXIT code a command returns has its row in README.md's exit-code table", not left, left)
miss = [(r, k, proto.EXIT[k]) for r, ks in EXIT_ROWS.items() for k in ks if proto.EXIT[k] not in rows.get(r, ())]
ok("README.md's exit-code table states each proto.EXIT code in its command's row", not miss, miss)
extra = [(r, sorted(rows.get(r, ()))) for r in EXIT_EXACT if rows.get(r) != {proto.EXIT[k] for k in EXIT_ROWS[r]}]
ok("README.md's exit-code table: worker next, run_task.sh and spec.py done list exactly proto.EXIT's codes", not extra, extra)

# ---------------- "which files to test after a change" (CLAUDE.md) ----------------
DEV = read("CLAUDE.md")
blocks = between(DEV, "<!-- tests -->", "<!-- /tests -->")
ok("CLAUDE.md has one test table (<!-- tests --> ... <!-- /tests -->)", len(blocks) == 1)
table = blocks[0] if blocks else ""
DIRS = ("queue", "sites", "sync", "monitor")
tests = {os.path.basename(p) for d in DIRS for p in glob.glob(os.path.join(CORE, d, "test_*")) if p.endswith((".py", ".sh"))}
srcnames = {os.path.splitext(os.path.basename(p))[0] for d in DIRS for p in glob.glob(os.path.join(CORE, d, "*"))
            if p.endswith((".py", ".sh")) and not os.path.basename(p).startswith("test_")}
own = {t for t in tests if os.path.splitext(t)[0][len("test_"):] in srcnames}
named = set(re.findall(r"`(test_\w+\.(?:py|sh))`", table))
ok("CLAUDE.md states the rule for a file's own test (test_<its name>.py or .sh)", "`test_<its name>.py` or `.sh`" in DEV)
ok(f"every test file in the test table exists, not found: {sorted(named - tests)}", not named - tests)
ok(f"every test file is in the test table or is a source file's own test_<name>, unlisted: {sorted(tests - named - own)}",
   not tests - named - own)
srcs = [p for p in re.findall(r"`([\w./-]+)`", table) if "/" in p]
ok(f"every source file and dir in the test table exists, not found: {[p for p in srcs if not os.path.exists(os.path.join(CORE, p))]}",
   srcs and all(os.path.exists(os.path.join(CORE, p)) for p in srcs))

# ---------------- paths mentioned in the READMEs ----------------
PATH_RE = re.compile(r"`((?:bin|queue|sites|sync|monitor|example)/[\w./-]*)`")
for r in READMES:
    paths = sorted(set(PATH_RE.findall(TEXT[r])))
    gone = [p for p in paths if not os.path.exists(os.path.join(CORE, p))]
    ok(f"all {len(paths)} core paths mentioned in {r} exist, not found: {gone}", paths and not gone)

# ---------------- no history or dates ----------------
for r in READMES:
    dates = re.findall(r"\b\d{1,2}/\d{1,2}\b|\b20\d\d-\d\d-\d\d\b", TEXT[r])
    ok(f"{r} has no dates, found: {dates[:5]}", not dates)
    old = [w for w in ("used to be", "old way", "still works") if w in TEXT[r]]
    ok(f"{r} has no history (used to be, old way, still works), found: {old}", not old)

fixture.finish()

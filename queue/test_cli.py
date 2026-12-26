#!/usr/bin/env python3
"""Tests for bin/taskq: every command's --help exits 0 and touches no files; commands routed to modules match the old scripts; --version,
path, project lookup, self update, install.sh and skill links (temp HOME, local origin repo). Connects to no machine.  python3 queue/test_cli.py"""
import importlib.machinery
import importlib.util
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
BIN = os.path.join(CORE, "bin", "taskq")
sys.path.insert(0, HERE)
from testdata import fixture  # noqa: E402
from proto import EXIT  # noqa: E402

T = fixture.tmpdir()
HOME, PROJ, TQ, DATA, TMP = (os.path.join(T, x) for x in ("home", "proj", "tq", "data", "tmp"))
for d in (HOME, PROJ, TQ, DATA, TMP):
    os.makedirs(d)
with open(os.path.join(PROJ, ".taskq.toml"), "w") as f:
    f.write(f'config = "{fixture.CONFIG}"\nplugins = ["{fixture.PLUGINS}"]\n')
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
ENV = dict(CLEAN, HOME=HOME, TMPDIR=TMP, TASKQ_DIR=TQ, TASKQ_DATA=DATA, TASKQ_MACHINE="hub", PYTHONDONTWRITEBYTECODE="1")
OLD_ENV = dict(ENV, TASKQ_CONFIG=fixture.CONFIG, TASKQ_PLUGINS=fixture.PLUGINS, TASKQ_REPO=PROJ)  # old scripts: given the vars that project lookup exports
GIT = dict(GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
TASKS = [(1, 5, "D1/V/0"), (2, 7, "D1/V/1"), (3, 9, "D2/V/0")]
GONE = EXIT["gone"]


def seed():
    with open(os.path.join(TQ, "tasks.jsonl"), "w") as f:
        for order, nice, key in TASKS:
            ds, var, frag = key.split("/")
            from testdata.sample import row
            f.write(json.dumps(row(dict(key=key, env="base", out="results/"+key, cmd="true", done="DONE"), order, nice)) + "\n")


def taskq(*args, cwd=PROJ, env=None, exe=BIN):
    return fixture.run(exe, *args, cwd=cwd, env=env or ENV, timeout=120)


def old(script, *args, **kw):
    return fixture.run(os.path.join(CORE, script), *args, cwd=CORE, env=OLD_ENV, timeout=120, **kw)


def tree(root):
    """Every file and dir under root -> mtime, size."""
    out = {}
    for d, ds, fs in os.walk(root):
        for x in ds + fs:
            p = os.path.join(d, x)
            st = os.lstat(p)
            out[os.path.relpath(p, root)] = (st.st_mtime_ns, st.st_size)
    return out


def cli():
    """Load bin/taskq as a module (the file name has no .py)."""
    loader = importlib.machinery.SourceFileLoader("taskq_cli", BIN)
    spec = importlib.util.spec_from_loader("taskq_cli", loader)
    m = importlib.util.module_from_spec(spec)
    loader.exec_module(m)
    return m


class Help(unittest.TestCase):
    def test_every_help(self):
        seed()
        before = tree(T)
        m = cli()
        commands = {(): None}
        for name, node in m.TREE.items():
            commands[name,] = node
            if isinstance(node, m.Group):
                commands.update({(name, sub): cmd for sub, cmd in node.cmds.items()})

        def help_text(flag):
            if isinstance(node, m.Cmd) and node.usage is None:
                r = taskq(*path, flag)
                return r.returncode, r.stdout, r.stderr
            return fixture.capture(m.main, [*path, flag])

        for path, node in commands.items():
            rc, out, err = help_text("--help")
            self.assertEqual(rc, 0, (path, err[-500:]))
            self.assertTrue(out.strip(), path)
            if path:
                self.assertIn(" ".join(["taskq", *path]), out.splitlines()[0], path)
            self.assertEqual(help_text("-h")[:2], (0, out), path)
        self.assertEqual(tree(T), before, "--help changes no files")

    def test_help_before_setup_has_no_side_effects(self):
        setup = Path(T, "before-setup")
        home, cwd = setup / "home", setup / "empty-project"
        home.mkdir(parents=True)
        cwd.mkdir()
        env = dict(CLEAN, HOME=str(home), TMPDIR=TMP, PYTHONDONTWRITEBYTECODE="1")
        before = tree(str(setup))
        for path in (("submit",), ("intents",), ("self", "repath"), ("site", "env"), ("status",)):
            for flag in ("--help", "-h"):
                r = taskq(*path, flag, cwd=str(cwd), env=env)
                self.assertEqual(r.returncode, 0, (path, r.stderr))
                self.assertIn(" ".join(("taskq", *path)), r.stdout.splitlines()[0])
        r = taskq("submit", "missing", cwd=str(cwd), env=env)
        self.assertEqual(r.returncode, 2, (r.stdout, r.stderr))
        self.assertIn("machines.py missing", r.stderr)
        self.assertEqual(tree(str(setup)), before)

    def test_top_page_hides_plumbing(self):
        out = taskq("--help").stdout
        self.assertLess(len(out.splitlines()), 24)
        for name in ("submit", "status", "show", "jobs"):
            self.assertIn(f"  {name} ", out)
        full = taskq("--help", "--all").stdout
        for name in ("plan", "site", "self"):
            self.assertNotIn(f"  {name} ", out)
            self.assertIn(f"  {name} ", full)
        for name in ("worker", "spec", "internal"):
            self.assertNotIn(f"  {name} ", out)

    def test_nested_help(self):
        for args in (("machines", "run", "hub"), ("machines", "get"), ("machines", "names"),
                     ("site", "env", "site-res", "--build"), ("jobs", "stop", "1")):
            result = taskq(*args, "--help")
            self.assertEqual(result.returncode, 0, (args, result.stderr))
            self.assertIn("usage:", result.stdout)
        self.assertNotIn("--housekeep", taskq("plan", "--help").stdout)
        self.assertIn("--push", taskq("problems", "post", "--help").stdout)

    def test_old_scripts_help_does_not_act(self):
        before = tree(T)
        for script in ("queue/advance.py", "monitor/health.py", "sites/envs_cli.py", "queue/relay.py",
                       "queue/taskq.py"):
            r = old(script, "--help")
            self.assertEqual(r.returncode, 0, (script, r.stderr[-500:]))
        for args in (("push", "--help"), ("copy", "--help"), ("--help",)):
            self.assertEqual(old("sync/tunnel.py", *args).returncode, 0, args)
        self.assertEqual(tree(T), before)


class Routing(unittest.TestCase):
    def setUp(self):
        seed()

    def test_status_json_same_as_script(self):
        a, b = taskq("status", "--json"), old("queue/taskq.py", "status", "--json")
        self.assertEqual((a.returncode, a.stdout), (b.returncode, b.stdout))
        self.assertTrue(a.stdout.startswith("@@JSON "))
        self.assertEqual(len(json.loads(a.stdout[len("@@JSON "):])["tasks"]), len(TASKS))

    def test_status_all_json_is_hub_tasks(self):
        first = taskq("status", "--json", "--all")
        second = taskq("hub", "get", "tasks")
        for result in (first, second):
            self.assertEqual(result.returncode, 0, result.stderr)
        a, b = map(json.loads, (first.stdout, second.stdout))
        self.assertTrue(a.pop("now") and b.pop("now"))
        self.assertEqual(a, b)
        self.assertTrue(a["queue_ok"] and len(a["tasks"]) == len(TASKS))
        self.assertEqual(taskq("status", "--all", "--json", "--no-remote").returncode, 2)

    def test_status_text_same_as_script(self):
        """Not on the hub: this machine's queue, as taskq.py status prints it."""
        r = taskq("status", env=dict(ENV, TASKQ_MACHINE="site-res"))
        self.assertEqual((r.returncode, r.stdout), (0, old("queue/taskq.py", "status").stdout))

    def test_nice_and_rm(self):
        r = taskq("nice", "3", "D1/V/1")
        self.assertEqual(r.returncode, 0, r.stderr)
        rows = [json.loads(x) for x in open(os.path.join(TQ, "tasks.jsonl"))]
        self.assertEqual({t["key"]: t["nice"] for t in rows}["D1/V/1"], 3)
        self.assertEqual(taskq("rm", "D2/V/0").returncode, 0)

    def test_poke_after_a_change(self):
        """On the hub, a command that may change the queue leaves one wake file for taskq hub run; a read, a dry run, a command run
        by a pass and any command on another machine leave none."""
        import proto
        wake = os.path.join(HOME, ".taskq", "hub", "state", proto.WAKE)

        def files(*args, **env):
            shutil.rmtree(wake, ignore_errors=True)
            r = taskq(*args, env=dict(ENV, **env))
            self.assertIn(r.returncode, (0, 4), r.stderr)
            return sorted(os.listdir(wake)) if os.path.isdir(wake) else []

        got = files("nice", "3", "D1/V/1")
        self.assertEqual(len(got), 1, got)
        self.assertTrue(got[0].startswith("cmd.nice."), got)
        self.assertEqual(files("status"), [])
        self.assertEqual(files("nice", "-n", "4", "D1/V/1"), [])
        self.assertEqual(files("nice", "4", "D1/V/1", TASKQ_PASS="1"), [])
        self.assertEqual(files("nice", "5", "D1/V/1", TASKQ_MACHINE="site-res"), [])

    def test_retry_worker_by_label(self):
        env = dict(ENV, TASKQ_DB=os.path.join(T, "retry-worker.db"))
        for machine in ("RES", "key:site-res"):
            result = taskq("retry", "worker", machine + "/gpu1", env=env)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_wait(self):
        """taskq wait: exit codes from proto.WAIT_EXIT; reads only."""
        from proto import WAIT_EXIT as W
        before = tree(TQ)
        # Allow the first real snapshot to complete even when another fixture is CPU-bound.
        # Exact deadline semantics are covered with the fake clock in monitor/test_wait.py.
        r = taskq("wait", "D1/V/0", "--until", "done", "--timeout", "5", "--every", "0.2")
        self.assertEqual(r.returncode, W["timeout"], r.stderr)
        self.assertIn("D1/V/0: pending", r.stdout)
        self.assertEqual(taskq("wait", "NOPE/X/0").returncode, W["gone"])
        self.assertEqual(taskq("wait", "unknown", "unknown", "--timeout", "0").returncode, W["gone"])
        self.assertEqual(taskq("wait", "unknown", "--every", "0").returncode, W["usage"])
        self.assertEqual(taskq("wait", "D1/V/0", "--until", "nope").returncode, W["usage"])
        self.assertEqual(tree(TQ), before)
        self.assertEqual(taskq("stop", "D1/V/1").returncode, 0)
        self.assertEqual(taskq("wait", "D1/V/1").returncode, W["reached"])
        self.assertEqual(taskq("wait", "D1/V/1", "D1/V/1", "--timeout", "0").returncode, W["reached"])
        self.assertEqual(taskq("wait", "D1/V/1", "--until", "done").returncode, W["other"])
        self.assertEqual(taskq("rm", "D2/V/0").returncode, 0)
        r = taskq("wait", "D2/V/0", "--until", "done")
        self.assertEqual(r.returncode, W["gone"], r.stdout + r.stderr)

    def test_wait_requires_readable_job_and_queue(self):
        import proto
        key = "D1/V/0"
        claim = os.path.join(TQ, proto.QUEUE["claims"], proto.safe(key))
        os.makedirs(claim)
        r = taskq("wait", key, "--until", "running", "--timeout", "0")
        self.assertEqual(r.returncode, proto.WAIT_EXIT["timeout"], r.stdout + r.stderr)
        self.assertEqual(old("queue/taskq.py", "take", "--worker", "site-res", "--token", "-", key, input="fixture\n").returncode, 10)
        with open(os.path.join(claim, proto.CLAIM_INFO), "w") as f:
            json.dump(dict(worker="test", host="hub", beat=time.time(), since=time.time()), f)
        r = taskq("wait", key, "--until", "running", "--timeout", "0")
        self.assertEqual(r.returncode, proto.WAIT_EXIT["reached"], r.stdout + r.stderr)
        with open(os.path.join(TQ, "tasks.jsonl"), "a") as f:
            f.write("queue line not readable\n")
        r = taskq("wait", "NOPE/X/0", "--until", "running", "--timeout", "0")
        self.assertEqual(r.returncode, proto.WAIT_EXIT["unreadable"], r.stdout + r.stderr)

    def test_bad_spec_visible(self):
        key = "missing/recipe"
        with open(os.path.join(TQ, "tasks.jsonl"), "a") as f:
            print(json.dumps(dict(order=4, nice=0, key=key, recipe="missing", params={})), file=f)
        rows = json.loads(taskq("hub", "get", "tasks").stdout)["tasks"]
        self.assertEqual(next(row for row in rows if row["key"] == key)["word"], "bad")
        self.assertEqual(json.loads(taskq("show", key, "--json").stdout)["why"]["word"], "bad")
        self.assertEqual(taskq("wait", key, "--until", "failed", "--timeout", "0").returncode, 0)

    def test_unknown_site_name(self):
        """A name that is not an executor (such as a display label): exit code 4 (internal stage is frozen, still 2), lists what exists, connects to nothing."""
        for args in (("site", "status", "NOPE2"), ("site", "bundle", "NOPE2"), ("site", "resend", "NOPE2"),
                     ("internal", "fetch", "NOPE2", "k"), ("internal", "stage", "NOPE2", "k", "--nice", "1")):
            r = taskq(*args)
            self.assertEqual(r.returncode, 2 if args[1] == "stage" else GONE, args)
            for x in ("NOPE2", "site-res"):
                self.assertIn(x, r.stderr)

    def test_worker_next_exit_code(self):
        r = taskq("worker", "next", "--worker", "w1", "--envs", "nothing-here")
        self.assertEqual(r.returncode, 10)

    def test_unknown(self):
        r = taskq("statsu")
        self.assertEqual(r.returncode, 2)
        self.assertIn("status", r.stderr)
        self.assertEqual(taskq("site", "nope").returncode, 2)
        self.assertEqual(taskq().returncode, 2)
        self.assertEqual(taskq("--bogus").returncode, 2)

    def test_plan_is_health_dry_run(self):
        """plan is a pass's dry run (health.py -n): its problems, downstream steps and sending, nothing changed."""
        fixture.use()
        os.environ.update(TASKQ_DIR=TQ, TASKQ_DATA=DATA)
        m = cli()
        with mock.patch.object(m, "health", return_value=0) as health:
            for args in ([], ["-n"], ["--dry-run"]):
                self.assertEqual(m.main(["plan", *args]), 0)
                health.assert_called_with(["-n"], "taskq plan")


class Errors(unittest.TestCase):
    """Bad usage 2, not found (machine, executor, task key, experiment, model dir) 4, error 1; a one-line message on stderr, no traceback, taskq command name in usage."""

    def setUp(self):
        seed()

    def check(self, args, rc, *say, env=None):
        r = taskq(*args, env=env)
        self.assertEqual(r.returncode, rc, (args, r.stdout[-300:], r.stderr[-300:]))
        self.assertEqual(r.stdout, "", (args, "messages do not go to stdout"))
        self.assertNotIn("Traceback", r.stderr, args)
        for x in say:
            self.assertIn(x, r.stderr, args)
        return r

    def test_retired_commands(self):
        for words in (("add",), ("exp",), ("dag",), ("set",), ("self", "export")):
            self.check(words, 2, "unknown command")

    def test_machines(self):
        for args in (("activate",), ("get", "hub"), ("whoami", "x")):
            self.check(("machines", *args), 2, f"taskq machines {args[0]}")
        for args in (("get", "NOPE", "data"), ("activate", "base", "NOPE")):
            self.check(("machines", *args), GONE, f"taskq machines {args[0]}", "NOPE")
        self.check(("machines", "activate", "nosuchenv"), GONE, "nosuchenv")
        self.check(("machines", "get", "hub", "nofield"), 1, "nofield")
        self.check(("machines", "bogus"), 2, "taskq machines bogus")
        self.assertEqual(taskq("machines", "get", "site-slurm", "root").stdout.strip(), "~/q")

    def test_queue(self):
        self.check(("show", "nokey"), GONE, "nokey")
        for args in (("show", "--spec", "nokey"), ("show", "--spec", "--json", "nokey")):
            self.check(args, GONE, "nokey")
        for args in (("nice", "1", "nokey"), ("stop", "nokey"), ("rm", "nokey")):
            self.check(args, GONE, "not in queue: nokey")
        r = self.check(("status", "--bogus"), 2, "usage: taskq status")
        self.assertNotIn("next", r.stderr, "usage lists only this subcommand's arguments")

    def test_sites(self):
        self.check(("site", "env", "NOPE", "--build", "base"), GONE, "taskq site env", "NOPE")
        self.check(("site", "env", "site-res", "--build", "nosuch"), GONE, "site-res", "nosuch")
        self.check(("site", "env", "NOPE"), GONE, "taskq site env", "NOPE")
        self.check(("site", "env", "site-res", "--build", "base", "alt", "--variant", "x"), 2, "--variant needs exactly one env")
        r = self.check(("site", "setup", "NOPE"), GONE, "taskq site setup", "NOPE")
        self.assertEqual(len(r.stderr.strip().splitlines()), 1)
        self.check(("site", "setup", "--bogus"), 2, "taskq site setup")
        env = dict(ENV, TASKQ_DIR=TQ, TASKQ_DATA=DATA)
        self.check(("internal", "fetch", "site-res", "no/such/key"), 1, "cannot verify original Hub transfer job", env=env)

    def test_jobs(self):
        """taskq jobs / taskq jobs log on the hub read its jobs dir; taskq jobs stop stops a running one with what it started; a
        machine without jobs, a missing id, nothing left to stop and bad usage are refused."""
        import time
        import jobs
        from proto import JOBS
        sd = os.path.join(T, "jobs_state")
        d = os.path.join(sd, JOBS)
        jid = jobs.start(d, "relay_fetch:D1/V/0", "echo fetched; exit 3", step="relay_fetch", key="D1/V/0", to="site-res", label="fetch")
        t0 = time.time()
        while jobs.get(d, jid)["state"] == "running" and time.time() - t0 < 10:
            time.sleep(0.05)
        env = dict(ENV, TASKQ_STATE=sd)
        r = taskq("jobs", env=env)
        self.assertEqual(r.returncode, 0, r.stderr[-300:])
        self.assertIn("no active or unresolved jobs", r.stdout)  # no active assignment in this Hub
        r = taskq("jobs", "--all", env=env)
        self.assertEqual(r.returncode, 0, r.stderr[-300:])
        self.assertRegex(r.stdout, rf"^\s*{jid}  failed 3 .* min  relay_fetch:D1/V/0  \(fetch\)$")
        r = taskq("jobs", "log", str(jid), env=env)
        self.assertEqual((r.returncode, r.stdout), (0, "fetched\n"), r.stderr[-300:])
        self.check(("jobs", "log", "999"), EXIT["job_none"], "no job 999", env=env)
        self.check(("jobs", "site-slurm"), GONE, "site-slurm has no jobs", env=env)
        self.check(("jobs", "log"), 2, "taskq jobs", env=env)
        run = jobs.start(d, "backup:site-res", "sleep 30 & sleep 30 & wait", step="backup", key="site-res")
        time.sleep(0.3)
        main = jobs.read_json(jobs.path(d, run, "pid"))["main"][0]
        r = taskq("jobs", "stop", str(run), env=env)
        self.assertEqual((r.returncode, r.stdout.strip()), (0, f"stopped job {run} (backup:site-res): 3 processes"), r.stderr[-300:])
        t0 = time.time()
        while (jobs.group(main) or jobs.get(d, run)["state"] == "running") and time.time() - t0 < 10:
            time.sleep(0.05)
        self.assertEqual((jobs.group(main), jobs.get(d, run)["state"]), ([], "stopped"))
        self.check(("jobs", "stop", str(run)), EXIT["job_none"], f"nothing of job {run} runs", env=env)
        self.check(("jobs", "stop", str(jid)), EXIT["job_none"], f"nothing of job {jid} runs", env=env)
        self.check(("jobs", "stop"), 2, "taskq jobs", env=env)

    def test_tunnel(self):
        self.check(("copy",), 2, "usage: taskq copy [-n] [-u] [--exclude PAT]... [--only PAT]... SRC DST")
        self.check(("copy", "a", "b"), 2, "exactly one of SRC and DST")
        self.check(("copy", "nosuch:a", "b"), 2, "nosuch is neither a machine")
        lst = os.path.join(T, "list.txt")
        open(lst, "w").close()
        tun = [sys.executable, os.path.join(CORE, "sync", "tunnel.py")]
        for way in ("push", "pull"):
            r = subprocess.run([*tun, way, "NOPE", T, "x", lst], env=OLD_ENV, capture_output=True, text=True)
            self.assertEqual(r.returncode, GONE, r.stderr[-300:])
            self.assertIn(f"tunnel.py {way}: no NOPE", r.stderr)
        r = subprocess.run([*tun, "push", "site-res", T, "x", os.path.join(T, "no-list")], env=OLD_ENV, capture_output=True, text=True)
        self.assertEqual(r.returncode, 2, r.stderr[-300:])
        self.assertIn("no-list", r.stderr)
        src = os.path.join(T, "tsrc")
        os.makedirs(src, exist_ok=True)
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("a")
        one = os.path.join(T, "one.txt")
        with open(one, "w") as f:
            f.write("a.txt\n")
        r = subprocess.run([*tun, "push", "hub", src, "tdst", one], env=dict(OLD_ENV, PATH=ENV["PATH"]), capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr[-300:])
        with open(os.path.join(HOME, "tdst", "a.txt")) as f:
            self.assertEqual(f.read(), "a", "ssh is None and the machine has a root: copy locally (dst relative to home)")
        self.check(("tunnel", "push"), 2, "unknown command tunnel")

class HubCommands(unittest.TestCase):
    """proto.hub_command, and in_hub: on another machine of the hub's host, the installed taskq runs the hub's commands in its container."""

    def test_kinds(self):
        import proto
        hc = proto.hub_command
        self.assertEqual([hc("jobs", a) for a in ([], ["log", "1", "stop"], ["stop", "1"], ["stop", "--help"])],
                         ["read", "read", "change", None])
        self.assertEqual([hc("status", []), hc("submit", ["x"]), hc("intents", []), hc("intents", ["--drop", "i1"]), hc("exp", []),
                          hc("submit", ["--help"]), hc("note", ["--", "-h"]), hc("site setup", []), hc("site setup", ["res"])],
                         ["read", "change", "read", "change", None, None, "write", None, "change"])
        self.assertEqual([hc("site env", ["m", *args]) for args in ([], ["--build"], ["--build", "-n"])],
                         ["read", "change", "read"])
        m = cli()
        for words in proto.HUB_COMMANDS:
            node = m.TREE
            for w in words.split():
                node = (node.cmds if isinstance(node, m.Group) else node).get(w)
                self.assertIsNotNone(node, f"HUB_COMMANDS names {words}, which bin/taskq does not have")

    def test_post_parse_routing_reserves_usage_and_never_wakes(self):
        import proto
        wake = Path(HOME, ".taskq", "hub", "state", proto.WAKE)
        for args in (("nice", "D1/V/1"), ("nice", "2", "--unknown", "D1/V/1"),
                     ("submit", "--exp", ""), ("submit", "--exp="), ("submit", "--cm", "queue"),
                     ("submit", "--mou=test:data:ro"), ("submit", "--dry"), ("nice", "--nice", "3", "D1/V/1")):
            before = set(wake.glob("cmd.*"))
            r = taskq(*args)
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertEqual(before, set(wake.glob("cmd.*")))

    def test_mutation_switches_are_exact_and_respect_delimiter(self):
        import proto
        for name, flag in (("intents", "--drop"), ("self repath", "--apply")):
            self.assertEqual(proto.hub_command(name, [flag]), "write" if name == "self repath" else "change")
            self.assertEqual(proto.hub_command(name, ["--", flag]), "read")
        self.assertEqual(proto.hub_command("intents", ["--drop=fixture"]), "change")
        # Misspelled options are ordinary parser errors, not implicit aliases.
        for args in (("intents", "--dro"), ("self", "repath", "/fixture-before", "/fixture-after", "--appl")):
            result = taskq(*args)
            self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
            self.assertIn("unrecognized arguments", result.stderr)

    def test_reach_reloads_project(self):
        # Run the actual command after reach swaps a stale project file for the new one.
        repo = os.path.join(T, "delayed")
        os.mkdir(repo)
        with open(os.path.join(repo, ".taskq.toml"), "w") as f:
            f.write('config = "old"\nstate = "old-state"\n')
        code = """
import sys, os, runpy
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(sys.argv[1])), "monitor"))
import hubloop
def reach(at, root):
    assert at == "fresh" and root == os.getcwd()
    os.rename("updated", ".taskq.toml")
hubloop.reach = reach
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""
        with open(os.path.join(repo, "updated"), "w") as f:
            f.write(f'config = "{fixture.CONFIG}"\nplugins = "{fixture.PLUGINS}"\nstate = "{repo}/fresh-state"\n')
        env = dict(ENV, TASKQ_AT="fresh", TASKQ_QSTORE="db")
        env.pop("TASKQ_DIR")
        (Path(repo) / "pipeline.toml").write_text('[[step]]\ncommand = "true"\nenv = "base"\n')
        r = subprocess.run([sys.executable, "-c", code, BIN, "--project", repo, "submit", repo], cwd=repo, env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertFalse(os.path.exists(os.path.join(repo, "old-state", "taskq.db")))
        with sqlite3.connect(os.path.join(repo, "fresh-state", "taskq.db")) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM task").fetchone()[0], 1)

    def test_in_hub(self):
        origin, repo = os.path.join(T, "fwd-origin.git"), os.path.join(T, "fwd")
        g = dict(os.environ, **GIT)
        subprocess.run(["git", "init", "-q", "--bare", origin], check=True)
        subprocess.run(["git", "clone", "-q", origin, repo], check=True, capture_output=True)
        shutil.copy(os.path.join(PROJ, ".taskq.toml"), repo)
        for c in (["add", "."], ["commit", "-qm", "a"], ["push", "-q", "origin", "HEAD:main"]):
            subprocess.run(["git", "-C", repo, *c], check=True, env=g, capture_output=True)
        m = cli()
        clean = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_") and k != "COLUMNS"}
        with mock.patch.dict(os.environ, dict(clean, TASKQ_HOME=CORE, TASKQ_BY="me@near"), clear=True):
            m.use_project(repo)
            import mtab
            import project
            tq = m.load("taskq")
            table = dict(hub=dict(ssh=None, container="c1", repo="~/auto/demo"), near=dict(ssh=None))
            with mock.patch.dict(mtab.MACHINES, near={}), mock.patch.object(mtab, "machine", lambda n: table[n]), \
                    mock.patch.object(tq, "here", lambda: "near"), mock.patch.object(tq, "queue_host", lambda: "hub"):
                head = subprocess.run(["git", "-C", repo, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
                self.assertEqual(m.in_hub("submit", ["a.toml"], "change", False, None),
                                 ["docker", "exec", "-i", "-e", "TASKQ_BY=me@near", "c1", "taskq", "--no-project", "submit", "a.toml"])
                self.assertEqual(m.in_hub("status", ["--all"], "read", False, repo),
                                 ["docker", "exec", "-i", "-e", "TASKQ_BY=me@near", "c1", "taskq", "--project", "~/auto/demo", "status", "--all"])
                self.assertEqual(m.in_hub("drain", ["res", "--why", "x y"], "change", False, repo),
                                 ["docker", "exec", "-i", "-e", "TASKQ_BY=me@near", "-e", "TASKQ_AT=" + json.dumps(dict(origin=project.origin(repo), commit=head, project="."), separators=(",", ":")), "c1",
                                  "taskq", "--project", "~/auto/demo", "drain", "res", "--why", "x y"], "a change carries the pushed commit")
                for why, args in (("--here", ("status", [], "read", True, repo)), ("runs where typed", ("exp", [], None, False, repo))):
                    self.assertIsNone(m.in_hub(*args), why)
                with mock.patch.dict(os.environ, TASKQ_ROOT="/q"):
                    self.assertIsNone(m.in_hub("status", [], "read", False, repo), "in a task on its executor's queue")
                with mock.patch.dict(os.environ, TASKQ_TASK="job-in-task"):
                    self.assertIsNone(m.in_hub("jobs", ["stop", "1"], "change", False, repo))
                with mock.patch.object(tq, "here", lambda: "hub"):
                    self.assertIsNone(m.in_hub("status", [], "read", False, repo), "on the hub")
                for t in (dict(table, hub=dict(ssh=None)), dict(table, near=dict(ssh="near-host"))):
                    with mock.patch.object(mtab, "machine", lambda n, t=t: t[n]):
                        self.assertIsNone(m.in_hub("status", [], "read", False, repo), t)
                with mock.patch.dict(os.environ, TASKQ_HOME=T):
                    with self.assertRaisesRegex(ValueError, "this is the checkout"):
                        m.in_hub("status", [], "read", False, repo)
                subprocess.run(["git", "-C", repo, "commit", "-q", "--allow-empty", "-m", "b"], check=True, env=g)
                with self.assertRaisesRegex(ValueError, "push it first"):
                    m.in_hub("add", ["x"], "change", False, repo)
                self.assertIsNotNone(m.in_hub("status", [], "read", False, repo), "a read needs no pushed commit")
                seen = {T: m.ident(T)}
                self.assertIn(f"TASKQ_SEEN={json.dumps(seen)}", m.in_hub("submit", [T], "change", False, None, seen=seen),
                              "the paths it names travel with it")

    def test_seen(self):
        """A dir an argument names becomes its real path (not a value of an option the command takes); the hub's container refuses
        one that is not the same dir there (TASKQ_SEEN)."""
        m = cli()
        d = os.path.join(T, "seen")
        os.makedirs(os.path.join(d, "real"))
        os.symlink("real", os.path.join(d, "link"))
        real = os.path.join(os.path.realpath(d), "real")
        cwd = os.getcwd()
        os.chdir(d)
        try:
            args, seen = m.parse_submit(["--", "link"])
            self.assertEqual(args.dir, real)
            Path("a b.yml").touch()
            script = "queue --dry-run"
            sub, pinned = m.parse_submit(["--env=a b.yml", "--cmd", script, "--mount", "link:input:ro",
                                          "--after=link", "-n", "--name=--help"])
            self.assertEqual(sub.cmd, [script])
            self.assertEqual(sub.mount, [real + ":input:ro"])
            self.assertEqual(sub.after, [real])
            self.assertEqual(set(pinned), {real, os.path.realpath("a b.yml")})
            self.assertEqual(m.parse_submit(m.load("pipeline").forward(sub)), (sub, pinned))
            self.assertEqual(m.parse_submit(["--", "-n"])[0].dir, os.path.realpath("-n"))
            self.assertFalse(m.parse_submit(["--cmd=-n"])[0].dry_run)
            _, output = m.parse_submit(["--mount", "out/parts:data:rw"])
            self.assertIn(os.path.realpath("."), output)
            self.assertIsNone(m.unseen(json.dumps(output)))
            Path("out").mkdir()
            self.assertTrue(m.unseen(json.dumps(output)))
            self.assertTrue(m.unseen("[]"))
            self.assertTrue(m.unseen("incomplete"))
        finally:
            os.chdir(cwd)
        self.assertEqual(seen, {real: m.ident(real)})
        self.assertIsNone(m.unseen(json.dumps(seen)))
        self.assertIn(f"the hub does not see {real}: in its container that path is another dir", m.unseen(json.dumps({real: "0:0"})))
        self.assertIn(f"the hub does not see {real}x: in its container that path does not exist", m.unseen(json.dumps({real + "x": "0:0"})))
        r = taskq("submit", real, "-n", env=dict(ENV, TASKQ_SEEN=json.dumps({real: "0:0"})))
        self.assertEqual(r.returncode, 2, r.stderr)
        self.assertIn(f"taskq submit: the hub does not see {real}: in its container that path is another dir", r.stderr)

    def test_no_hot_patch_command(self):
        self.assertNotIn("patch", cli().TREE)


class Project(unittest.TestCase):
    def test_flag_and_env(self):
        seed()
        elsewhere = os.path.join(T, "elsewhere")
        os.makedirs(elsewhere, exist_ok=True)
        want = taskq("status", "--json").stdout
        self.assertEqual(taskq("--project", PROJ, "status", "--json", cwd=elsewhere).stdout, want)
        r = taskq("--project", elsewhere, "status")
        self.assertEqual(r.returncode, 2)

    def test_empty_selection(self):
        for options in (("--project", ""), ("--project=",), ("--project", "  ")):
            r = taskq(*options, "path", "db", cwd=PROJ, env=dict(ENV, TASKQ_PROJECT=PROJ))
            self.assertEqual((r.returncode, r.stdout), (2, ""))
            self.assertIn("nonempty", r.stderr)

    @unittest.skipIf(CORE.endswith(os.path.join("scripts", "taskq")), "when embedded in a repo, the old layout can find the config")
    def test_no_project(self):
        empty = os.path.join(T, "empty")
        os.makedirs(empty, exist_ok=True)
        r = taskq("status", cwd=empty)
        self.assertEqual(r.returncode, 2)
        self.assertIn("no project found", r.stderr)
        self.assertIn("pass --project DIR", r.stderr)
        self.assertEqual(taskq("path", "api", cwd=empty).returncode, 0, "path api needs no project")
        self.assertEqual(taskq("path", "db", cwd=empty).returncode, 2, "path db does")


    @unittest.skipIf(CORE.endswith(os.path.join("scripts", "taskq")), "when embedded in a repo, the old layout can find the config")
    def test_stale_project_markers(self):
        """A previous hub checkout cannot silently select the configuration of a new submission."""
        seed()
        empty, home = os.path.join(T, "ws-dir"), os.path.join(T, "hub-home")
        rec = os.path.join(home, ".config", "taskq")
        os.makedirs(empty, exist_ok=True)
        os.makedirs(rec, exist_ok=True)
        want = taskq("status", "--json").stdout
        env = dict(ENV, HOME=home, TASKQ_HOME=CORE)
        for name in ("hub-project.json", "live.json"):
            with open(os.path.join(rec, name), "w") as f:
                json.dump({"repo": PROJ}, f)
            r = taskq("status", "--json", cwd=empty, env=env)
            self.assertIn("no project found", r.stderr, name)
            explicit = taskq("--project", PROJ, "status", "--json", cwd=empty, env=env)
            self.assertEqual((explicit.returncode, explicit.stdout, explicit.stderr), (0, want, ""), name)

    def test_older_database_left_alone(self):
        """A hub database older than this code is never changed: read-only commands, taskq plan and a command that changes
        something all leave its schema (taskq self migrate --apply refuses it)."""
        import db as D
        p = os.path.join(T, "olddb", "taskq.db")
        os.makedirs(os.path.dirname(p))
        c = sqlite3.connect(p, isolation_level=None)
        c.executescript(D.SCHEMA)
        c.execute("PRAGMA user_version=16")
        c.close()
        env = dict(ENV, TASKQ_DB=p)
        v = lambda: sqlite3.connect(p).execute("PRAGMA user_version").fetchone()[0]  # noqa: E731
        old = v()
        self.assertLess(old, D.VERSION)
        for args in (("events", "--json"), ("problems", "--json"), ("plan",), ("problems", "post", "older", "a problem")):
            r = taskq(*args, env=env)
            self.assertEqual(v(), old, (args, r.stderr[-800:]))
            self.assertNotEqual(r.returncode, 0, args)

    def test_status_help_fields(self):
        """taskq status --json --help lists the --json fields (proto.STATUS_DOC)."""
        from proto import STATUS_DOC
        self.assertLess(len(taskq("status", "--help").stdout.splitlines()), 15)
        out = taskq("status", "--json", "--help").stdout
        self.assertTrue(all(f in out for title, fields in STATUS_DOC for f in [title, *fields]), out)


class Self(unittest.TestCase):
    def test_path(self):
        self.assertEqual(taskq("path", "api").stdout.strip(), os.path.join(CORE, "queue"))
        self.assertEqual(taskq("path", "db", env=dict(ENV, TASKQ_DB=os.path.join(T, "here.db"))).stdout.strip(), os.path.join(T, "here.db"))
        self.assertEqual(taskq("path", "lib").returncode, 2)
        self.assertEqual(taskq("path", "core").stdout.strip(), CORE)
        self.assertEqual(taskq("path", "x").returncode, 2)
        link = os.path.join(T, "linkbin")
        os.makedirs(link, exist_ok=True)
        if not os.path.exists(os.path.join(link, "taskq")):
            os.symlink(BIN, os.path.join(link, "taskq"))
        self.assertEqual(taskq("path", "api", exe=os.path.join(link, "taskq")).stdout.strip(), os.path.join(CORE, "queue"),
                         "finds the real core when called through a symlink")

    def test_version(self):
        vf = os.path.join(CORE, "VERSION")
        want = open(vf).read().strip() if os.path.exists(vf) else subprocess.run(  # noqa: SIM115
            ["git", "-C", CORE, "describe", "--always", "--dirty"], capture_output=True, text=True).stdout.strip()
        self.assertEqual(taskq("--version").stdout.strip(), f"taskq {want}")
        self.assertEqual(taskq("self", "version").stdout.strip(), want)
        fake = os.path.join(T, "bundle_core")
        os.makedirs(os.path.join(fake, "bin"), exist_ok=True)
        shutil.copy(BIN, os.path.join(fake, "bin", "taskq"))
        with open(os.path.join(fake, "VERSION"), "w") as f:
            f.write("abc1234\n")
        self.assertEqual(taskq("--version", exe=os.path.join(fake, "bin", "taskq")).stdout.strip(), "taskq abc1234")
        r = taskq("self", "update", exe=os.path.join(fake, "bin", "taskq"))
        self.assertEqual(r.returncode, 1, "not a git checkout: does not update")

    def test_candidate_checks_live_schema_read_only(self):
        import db
        import project
        path = Path(T, "preview.db")
        live = os.path.join(HOME, "auto", "demo")
        with mock.patch.dict(os.environ, dict(ENV, TASKQ_DB=str(path)), clear=True):
            project.preflight(CORE, PROJ, hub=True, live_repo=live)
            self.assertFalse(path.exists())
            conn = sqlite3.connect(path)
            try:
                conn.executescript(db.SCHEMA)
                conn.execute(f"PRAGMA user_version={db.VERSION}")
                before = path.read_bytes()
                project.preflight(CORE, PROJ, hub=True, live_repo=live)
                self.assertEqual(path.read_bytes(), before)
                conn.execute(f"PRAGMA user_version={db.VERSION + 1}")
                with self.assertRaisesRegex(RuntimeError, "newer than this code"):
                    project.preflight(CORE, PROJ, hub=True, live_repo=live)
                conn.execute(f"PRAGMA user_version={db.VERSION}")
                conn.execute("DROP TABLE claim")
                with self.assertRaisesRegex(RuntimeError, "no such table: claim"):
                    project.preflight(CORE, PROJ, hub=True, live_repo=live)
            finally:
                conn.close()

    def test_candidate_must_keep_live_project_and_storage(self):
        import project
        preview = Path(T, "preview-project")
        preview.mkdir()
        live = Path(HOME, "auto", "demo")
        live.mkdir(parents=True, exist_ok=True)
        link = Path(T, "live-link")
        link.symlink_to(live)
        state = live / "state-a"
        storage = [str(state), str(state / "taskq.db")]
        def check(root=live):
            project.preflight(CORE, str(preview), hub=True, live_repo=str(root), storage=storage)
        with mock.patch.dict(os.environ, ENV, clear=True):
            conf = preview / ".taskq.toml"
            conf.write_text(f'config = "{fixture.CONFIG}"\nstate = "state-a"\n')
            check(link)
            with self.assertRaisesRegex(RuntimeError, "repo in the machine table"):
                check(preview)
            conf.write_text(conf.read_text().replace("state-a", "state-b"))
            for override in ({}, {"TASKQ_DB": storage[1]}):
                with mock.patch.dict(os.environ, override), self.assertRaisesRegex(RuntimeError, "Migrate offline"):
                    check()
            self.assertFalse((live / "state-b").exists())
            other = live / "state-b" / "taskq.db"
            other.parent.mkdir()
            import db
            db.connect(create=True, p=str(other)).close()
            with self.assertRaisesRegex(RuntimeError, "Migrate offline"):
                check()
            with mock.patch.dict(os.environ, TASKQ_STATE=str(state)):
                check()
                with mock.patch.dict(os.environ, TASKQ_DB=str(other)), self.assertRaisesRegex(RuntimeError, "Migrate offline"):
                    check()

    def test_cancel_after_preflight(self):
        import project
        candidate = mock.Mock(changed=True)
        with mock.patch.object(project, "prepare") as staging, mock.patch.object(project, "preflight") as check:
            staging.return_value.__enter__.return_value = candidate
            with self.assertRaisesRegex(RuntimeError, "stopped before publishing"):
                project.fast_forward(CORE, hub=True, cancelling=lambda: check.called)
            candidate.publish.assert_not_called()

    def test_install_and_update(self):
        origin = os.path.join(T, "origin")
        os.makedirs(origin)
        files = subprocess.run(["git", "-C", CORE, "ls-files", "-co", "--exclude-standard"], capture_output=True, text=True).stdout.split()
        for f in files:
            if os.path.isfile(os.path.join(CORE, f)):
                os.makedirs(os.path.dirname(os.path.join(origin, f)), exist_ok=True)
                shutil.copy2(os.path.join(CORE, f), os.path.join(origin, f))
        env = dict(ENV, **GIT)
        g = lambda *a: subprocess.run(["git", "-C", origin, *a], env=env, capture_output=True, text=True, check=True)  # noqa: E731
        g("init", "-q", "-b", "main")
        g("add", "-A")
        g("commit", "-qm", "v1")
        dest = os.path.join(HOME, ".taskq", "core")
        ienv = dict(env, TASKQ_ORIGIN=origin)
        r = subprocess.run(["bash", os.path.join(CORE, "install.sh")], env=ienv, capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stderr)
        link = os.path.join(HOME, ".local", "bin", "taskq")
        self.assertEqual(os.path.realpath(link), os.path.join(dest, "bin", "taskq"))
        v1 = g("rev-parse", "--short", "HEAD").stdout.strip()
        self.assertEqual(taskq("self", "version", exe=link).stdout.strip(), v1)
        self.assertEqual(taskq("path", "core", exe=link).stdout.strip(), dest)
        with open(os.path.join(origin, "NEWS"), "w") as f:
            f.write("x\n")
        g("add", "-A")
        g("commit", "-qm", "v2")
        v2 = g("rev-parse", "--short", "HEAD").stdout.strip()
        # Another fetch may leave multiple merge candidates. Updating must neither use nor overwrite them.
        fetched = Path(dest, ".git", "FETCH_HEAD")
        other = g("rev-parse", "HEAD~1").stdout.strip()
        previous = f"{other}\t\tother\n{other}\t\tsecond\n"
        fetched.write_text(previous)
        g("tag", "main", other)  # The release branch wins even when a same-named tag exists.
        r = taskq("self", "update", exe=link, env=env)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn(v2, r.stderr)
        self.assertEqual(fetched.read_text(), previous)
        self.assertEqual(taskq("self", "version", exe=link).stdout.strip(), v2)
        r = subprocess.run(["bash", os.path.join(CORE, "install.sh")], env=ienv, capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, "installing again is fine")
        self.assertEqual(os.path.realpath(link), os.path.join(dest, "bin", "taskq"))
        os.makedirs(os.path.join(HOME, ".claude"))
        r = subprocess.run(["bash", os.path.join(CORE, "install.sh")], env=ienv, capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(os.path.realpath(os.path.join(HOME, ".claude", "skills", "taskq-check")), os.path.join(dest, "skills", "taskq-check"),
                         "install links the installed copy's skills")
        shutil.rmtree(os.path.join(HOME, ".claude"))
        # A bad release must never become the source of a subsequent scheduling pass.
        Path(origin, "bin/taskq").write_text("raise SystemExit(1)\n")
        g("commit", "-qam", "unloadable release")
        bad = taskq("self", "update", exe=link, env=env)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("preflight", bad.stderr)
        self.assertEqual(taskq("self", "version", exe=link).stdout.strip(), v2)
        for ref in ("HEAD", "refs/remotes/origin/main"):
            self.assertEqual(g("-C", dest, "rev-parse", "--short", ref).stdout.strip(), v2)
        self.assertFalse(g("-C", dest, "for-each-ref", "refs/taskq-check").stdout.strip())

    def test_skills_are_well_formed(self):
        root = os.path.join(CORE, "skills")
        names = sorted(d for d in os.listdir(root) if os.path.isdir(os.path.join(root, d)))
        self.assertEqual(names, ["taskq-add", "taskq-check", "taskq-ship", "taskq-slurm"])
        for d in names:
            with open(os.path.join(root, d, "SKILL.md"), encoding="utf-8") as f:
                head = f.read().split("---")[1]
            self.assertIn(f"name: {d}\n", head)
            self.assertRegex(head, r"description: \S")

    def test_skill_links(self):
        home = os.path.join(T, "skill_home")
        dest = os.path.join(home, ".claude", "skills")
        src = os.path.realpath(os.path.join(CORE, "skills"))
        os.makedirs(home)
        env = dict(ENV, HOME=home)
        link = lambda: subprocess.run(["bash", os.path.join(src, "link.sh")], env=env, capture_output=True, text=True, timeout=30)  # noqa: E731
        self.assertEqual(link().returncode, 0)
        self.assertFalse(os.path.exists(os.path.join(home, ".claude")), "no ~/.claude: nothing is created")
        os.makedirs(os.path.join(home, ".claude"))
        r = link()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(os.readlink(os.path.join(dest, "taskq-check")), os.path.join(src, "taskq-check"))
        self.assertEqual(link().stdout, "", "repeating changes nothing")
        os.symlink(os.path.join(src, "taskq-gone"), os.path.join(dest, "taskq-gone"))
        os.symlink("/nonexistent/taskq-other", os.path.join(dest, "taskq-other"))
        self.assertEqual(link().returncode, 0)
        self.assertFalse(os.path.lexists(os.path.join(dest, "taskq-gone")), "a link to a removed skill goes")
        self.assertTrue(os.path.islink(os.path.join(dest, "taskq-other")), "a link to somewhere else stays")
        os.remove(os.path.join(dest, "taskq-check"))
        os.makedirs(os.path.join(dest, "taskq-check"))
        os.remove(os.path.join(dest, "taskq-ship"))
        os.symlink("/elsewhere/taskq-ship", os.path.join(dest, "taskq-ship"))
        r = link()
        self.assertEqual(r.returncode, 1, "a name already taken is reported")
        self.assertTrue(os.path.isdir(os.path.join(dest, "taskq-check")) and not os.path.islink(os.path.join(dest, "taskq-check")))
        self.assertEqual(os.readlink(os.path.join(dest, "taskq-ship")), "/elsewhere/taskq-ship")


if __name__ == "__main__":
    try:
        unittest.main()
    finally:
        shutil.rmtree(T, ignore_errors=True)

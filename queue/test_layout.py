"""Offline layout migration, active files, path lookup and bounded cleanup."""
import fcntl
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

import proto as P
import run_tests

CORE = Path(__file__).resolve().parents[1]


class Layout(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.base = self.home / ".taskq"
        self.old = self.home / ".local/state/taskq"
        self.config = self.home / ".config/taskq"
        self.config.mkdir(parents=True)
        self.old.mkdir(parents=True)
        self.env = dict(HOME=tmp.name, PATH=os.environ["PATH"], PYTHONDONTWRITEBYTECODE="1", TASKQ_MACHINE="demo")
        (self.config / "machines.py").write_text(
            'MACHINES = {"demo": dict(roles=("hub","store"), root="~/my store", repo="~/auto/demo"), '
            '"other": dict(scheduler="resident", root="~/other queue")}\n')

    def cli(self, *args, rc=0):
        r = subprocess.run([sys.executable, CORE / "bin/taskq", *args], env=self.env, cwd=self.home,
                           capture_output=True, text=True, timeout=15)
        self.assertEqual(r.returncode, rc, (args, r.stdout, r.stderr))
        return r.stdout.strip()

    def test_colocated_worker_log_source(self):
        (self.config / "machines.py").write_text(
            'MACHINES = {"demo": dict(roles=("hub","store"), scheduler="resident", root="~/exec", data="~/store")}\n')
        store = self.home / "store"
        executor = self.home / "exec" / P.ROOT["data"]
        for log_dir in (store / P.TASK_LOGS, store / P.WORKER_LOGS, executor / P.WORKER_LOGS):
            log_dir.mkdir(parents=True)
        self.cli("self", "layout", "--apply")
        link = self.base / P.WORKER_LOGS
        self.assertTrue(link.samefile(executor / P.WORKER_LOGS))
        self.assertTrue((self.base / P.TASK_LOGS).samefile(store / P.TASK_LOGS))
        inode = link.lstat().st_ino
        self.assertEqual(self.cli("self", "layout", "--apply"), "no links needed")
        self.assertEqual(link.lstat().st_ino, inode)

    def test_open_files(self):
        for d in ("my store", "auto/demo", ".local/share/taskq-agent", ".local/share/taskq"):
            (self.home / d).mkdir(parents=True)
        (self.home / "auto/demo/.taskq.toml").touch()
        log = self.old / "agent-demo.log"
        log.touch()
        db = sqlite3.connect(self.old / P.DB)
        self.addCleanup(db.close)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE event (n INTEGER)")
        db.execute("INSERT INTO event VALUES (1)")
        with (self.old / "agent-demo.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            preview = self.cli("self", "layout")
            self.assertIn("would link", preview)
            self.assertFalse(self.base.exists())
            self.assertEqual(self.cli("self", "layout", "--apply"), preview.replace("would link", "link"))
            self.assertEqual(self.cli("self", "layout", "--apply"), "no links needed")
            with (self.base / "state" / "agent-demo.lock").open() as other:
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db.commit()
        active = self.base / "hub/state" / P.DB
        self.assertTrue(active.samefile(self.old / P.DB))
        reader = sqlite3.connect(active)
        self.addCleanup(reader.close)
        self.assertEqual(reader.execute("SELECT * FROM event").fetchall(), [(1,)])
        self.assertTrue((self.base / "logs" / log.name).samefile(log))
        self.assertTrue((self.base / "projects/demo").samefile(self.home / "auto/demo"))
        self.assertEqual(self.cli("path", "store"), str(self.base / "store"))
        self.assertEqual(self.cli("path", "db"), str(active))
        self.assertEqual(self.cli("path", "site"), str(self.base / "config"))
        self.assertIn(" -> ", self.cli("path"))

    def test_conflict_preflight(self):
        self.base.mkdir()
        (self.base / "state").symlink_to("missing")
        self.cli("self", "layout", "--apply", rc=1)
        self.assertFalse((self.base / "config").exists())
        self.assertEqual(os.readlink(self.base / "state"), "missing")

    def test_account_resources(self):
        specs = self.config / "specs"
        specs.mkdir()
        (specs / "demo.yml").touch()
        self.assertEqual(self.cli("path", "envs"), str(specs))
        for key in ("plugins", "runtime"):
            self.assertEqual(self.cli("path", key), str(self.base / key))
        self.assertFalse(self.base.exists())
        self.cli("self", "layout", "--apply")
        active = self.base / "config/specs"
        self.assertTrue(active.samefile(specs))
        self.assertEqual(self.cli("path", "envs"), str(active))
        (self.base / "envs").symlink_to(active)
        self.assertEqual(self.cli("self", "layout", "--apply"), "no links needed")
        self.assertTrue((self.base / "envs").samefile(specs))
        self.assertEqual(self.cli("path", "envs"), str(active))

    def test_explicit_config_does_not_change_site(self):
        project = self.home / "project"
        project.mkdir()
        self.env["TASKQ_CONFIG"] = str(project)
        self.assertEqual(self.cli("path", "site"), str(self.config))
        self.assertEqual(self.cli("path", "envs"), str(project / "specs"))

    def test_remote_is_display_only(self):
        self.assertEqual(self.cli("path", "data", "--machine", "other"), "~/other queue/data")
        self.assertEqual(self.cli("path", "site", "--machine", "other"), "~/.taskq/config")
        self.assertEqual(self.cli("path", "envs", "--machine", "other"), "~/.taskq/config/specs")
        self.assertNotIn("store ", self.cli("path", "--machine", "other"))
        self.cli("path", "--machine", "absent", rc=2)
        self.assertFalse(self.base.exists())
        self.env["TASKQ_ROOT"] = "~/runtime"
        self.assertEqual(self.cli("path", "data"), str(self.home / "runtime/data"))
        self.assertEqual(self.cli("path", "executor"), str(self.home / "runtime"))

    def test_host_view_never_overrides_explicit_state(self):
        runtime = self.base / "hub/runtime"
        runtime.parent.mkdir(parents=True)
        target = self.home / "container"
        target.mkdir()
        (target / P.DB).touch()
        runtime.symlink_to(target)
        self.assertEqual(self.cli("path", "db"), str(runtime / P.DB))
        self.env["TASKQ_STATE"] = "~/override"
        self.assertEqual(self.cli("path", "db"), str(self.home / "override" / P.DB))
        self.assertFalse((self.home / "override").exists())

    def test_clean(self):
        out = self.base / "tmp/tests"
        out.mkdir(parents=True)
        self.assertEqual(str(out.relative_to(self.home)), run_tests.OUT.removeprefix("~/"))
        report = out / "report.tsv"
        report.touch()
        keep = out / "my.log"
        keep.touch()
        link = out / run_tests.log_name("queue/test_layout.py")
        link.symlink_to(keep)
        self.assertIn("would remove", self.cli("self", "clean", "-n"))
        with run_tests.report_lock(out):
            self.cli("self", "clean", rc=1)
        self.assertTrue(report.exists())
        self.cli("self", "clean")
        self.assertFalse(report.exists())
        self.assertTrue(link.is_symlink() and keep.exists())


if __name__ == "__main__":
    unittest.main()

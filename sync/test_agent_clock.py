#!/usr/bin/env python3
"""Resident clock state, without starting an agent or running any scheduled commands."""
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import agent


class Clock(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, {"TASKQ_AGENT_HOME": tmp.name})
        env.start()
        self.addCleanup(env.stop)
        self.plan = Path(agent.path("clock", "test"))
        self.progress = Path(agent.path("tick", "test"))
        self.entries = [["@reboot", "boot-marker"], ["* * * * *", "minute-marker"]]
        agent.set_clock("test", self.entries)

    def tick(self, minute, boot):
        return agent.clock_tick("test", minute * 60, start=lambda *_: None, boot=boot)

    def test_missing_boot_id_does_not_erase_previous_boot(self):
        self.assertEqual(self.tick(1000, ""), [("* * * * *", "minute-marker")])
        self.assertEqual(self.tick(1000, "boot-a"), [])
        self.assertEqual(self.tick(1000, ""), [])
        self.assertEqual(json.loads(self.progress.read_text())["boot"], "boot-a")
        self.assertEqual(self.tick(1000, "boot-a"), [])
        self.assertEqual(self.tick(1000, "boot-b"), [("@reboot", "boot-marker")])
        self.assertEqual(self.tick(1000, "boot-b"), [])

    def test_read_error_reserves_previous_minute_for_retry(self):
        self.tick(1000, "boot-a")
        before = self.progress.read_bytes()
        self.plan.write_text('{"wrong shape": 1}')
        with self.assertRaises(ValueError):
            self.tick(1001, "boot-a")
        self.assertEqual(self.progress.read_bytes(), before)
        agent.set_clock("test", self.entries)
        self.assertEqual(self.tick(1001, "boot-a"), [("* * * * *", "minute-marker")])
        self.assertEqual(self.tick(1001, "boot-a"), [])

    def test_corrupt_cursor_is_not_reinitialized(self):
        self.tick(1000, "boot-a")
        self.progress.write_text("null")
        with self.assertRaises(ValueError):
            self.tick(1001, "boot-a")
        self.assertEqual(self.progress.read_text(), "null")

    def test_publish_failure_keeps_old_file(self):
        before = self.plan.read_bytes()
        with patch.object(agent.os, "replace", side_effect=OSError("fixture I/O failure")):
            with self.assertRaises(OSError):
                agent.set_clock("test", [])
        self.assertEqual(self.plan.read_bytes(), before)
        self.assertEqual(self.plan.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(self.plan.parent.glob(".clock.*")), [])


    def test_config_identity_mismatch_refuses_before_transport(self):
        bases = agent.file_paths("config", "test")
        for rel in bases:
            config = Path(agent.home()) / rel
            config.parent.mkdir(parents=True, exist_ok=True)
            config.write_text(json.dumps({"machine": "other", "url": "fixture-url", "key": "fixture-key"}))
            with patch.object(agent, "Http") as transport:
                with self.assertRaisesRegex(ValueError, "machine mismatch") as e:
                    agent.Agent("test")
                transport.assert_not_called()
                self.assertNotIn("fixture-key", str(e.exception))
            config.unlink()


if __name__ == "__main__":
    unittest.main()

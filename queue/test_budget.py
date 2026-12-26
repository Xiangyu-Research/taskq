#!/usr/bin/env python3
"""Exercise planning, executor disk readings and the last check before transferring inputs."""
from contextlib import nullcontext
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
import budget  # noqa: E402
from budget import GB  # noqa: E402
import proto  # noqa: E402
import relay_transfer as RT  # noqa: E402
import site_ops as SO  # noqa: E402
import ws  # noqa: E402


class BudgetTests(unittest.TestCase):
    def test_physical_disk(self):
        first = SimpleNamespace(root=("a", 60), keep=20, busy=True, reserved=10, writers=[])
        second = SimpleNamespace(root=("a", 50), keep=5, busy=False, reserved=5, writers=[])
        disk = budget.disks([first, second])["a"]
        self.assertIsNone(disk.quote(0, {}, set(), 15).reason)
        self.assertEqual(disk.quote(1, {}, set(), 15).reason[0], "disk")
        self.assertEqual(disk.available, 35 * GB)  # a rejected proposal never changes the next one

    def test_uncertain_writers(self):
        writer = dict(code="unconfirmed", key="a/1", site="x", evidence="entry_time")
        disk = budget.Disk([SimpleNamespace(root=("a", 60), keep=5, busy=True, reserved=0, writers=[writer])])
        self.assertEqual(disk.blocked("b/2"), writer)
        self.assertIsNone(disk.blocked("a/1"))  # its own copy does not block itself
        self.assertIsNone(budget.Disk([SimpleNamespace(root=("a", 60), keep=5, busy=False, reserved=0, writers=[])]).blocked())

    def test_shared_filesystem(self):
        import relay
        table = dict(one=dict(ssh="h", volume=None), two=dict(ssh="h", volume=None), three=dict(ssh="g", volume=None),
                     four=dict(ssh="h", volume="cluster"), five=dict(ssh="g", volume="cluster"))
        with patch.object(relay.M, "machine", side_effect=table.__getitem__):
            key = {n: relay.disk_of(n, dict(dev=7)) for n in table}
            self.assertEqual(key["one"], key["two"])  # same account, same device
            self.assertNotEqual(key["one"], key["three"])  # same device number reached by another ssh name: not assumed shared
            self.assertEqual(key["four"], key["five"])  # two accounts on one cluster filesystem, declared by volume
            self.assertNotEqual(relay.disk_of("one", dict(dev=8)), key["one"])
            self.assertNotEqual(relay.disk_of("one", {}), relay.disk_of("two", {}))  # no device reported on one ssh: not merged
            self.assertEqual(relay.disk_of("four", {}), relay.disk_of("five", dict(dev=3)))  # the volume decides, device or not

    def test_no_credit_until_return(self):
        disk = budget.Disk([SimpleNamespace(root=("a", 40), keep=10, busy=True, reserved=25, writers=[])])
        ready, shared = set(), {"version": 3 * GB}
        self.assertIsNotNone(disk.quote(10 * GB, shared, ready, 5).reason)
        proposal = disk.quote(0, shared, ready, 2)
        self.assertFalse(ready)
        disk.reserve(proposal, ready)
        self.assertIsNone(disk.quote(0, shared, ready, 0).reason)
        self.assertIsNotNone(disk.quote(1, shared, ready, 0).reason)
        self.assertIsNotNone(disk.quote(0, shared, set(), 0).reason)

    def test_data_volume(self):
        root = fixture.tmpdir()
        data = SO.sub(root, "data")
        os.makedirs(data)
        out = ws.mounted_copy("test")
        request = dict(key="test", out=out, shared=[], links=[], dirs=[out], files=[])
        with patch.object(SO, "root", return_value=root), patch.object(SO, "local_status", return_value={"tasks": []}), \
                patch.object(SO.shutil, "disk_usage", return_value=SimpleNamespace(free=GB)) as usage, \
                patch("spec.collect", return_value={}):
            stat = os.stat
            with patch.object(SO.os, "stat", side_effect=lambda p, **kw: SimpleNamespace(st_dev=88) if p == data else stat(p, **kw)):
                status = SO.op_status({})
            self.assertEqual((status["free"], status["dev"], status["out_by_task"]), (GB, 88, {}))
            self.assertNotIn("out_used", status)
            self.assertEqual(SO.op_prepare_copy(request)["free"], GB)
            self.assertEqual(SO.op_gc(dict(cold=[], soft_gb=10))["free"], GB)
            self.assertEqual([c.args[0] for c in usage.call_args_list], [data] * 3)

    def test_missing_bytes(self):
        files = [["cached", 100 * GB], ["changed", 2 * GB]]
        have = dict(free=15 * GB, missing=["changed"])
        self.assertIsNone(budget.transfer_issue(have, files, dict(out_gb=3), 10))
        have["free"] -= 1
        self.assertIn("no room", budget.transfer_issue(have, files, dict(out_gb=3), 10))
        self.assertTrue(budget.transfer_issue({}, files, {}, 0))

    def test_input_grew_before_push(self):
        out = ws.mounted_copy("test")
        spec = dict(out=out, out_gb=1, done=[proto.WS_DONE + "/1"])
        export = dict(out=out, shared=[], dirs=[out], links=[], writable={},
                      files=[[out + "/new", 8 * GB, 0, "src", None, None]])
        have = dict(free=8 * GB, missing=[out + "/new"])
        with patch.multiple(RT, lookup=lambda _: spec, pipeline_mounts=lambda _: dict(mounts=[]),
                            waiting=lambda *_: False, check_claim=lambda *_, transfer: None, unwanted=lambda *_: False,
                            remote_spec=lambda *_: {}, target_lock=lambda *a, **kw: nullcontext(True)), \
                patch.object(RT, "meta_op", side_effect=[export, have, export, dict(free=0, missing=[])]), \
                patch.object(RT.ST, "update_state"), patch.object(RT.ST, "load_state", return_value={}), \
                patch.object(RT.RM, "store_op") as push, patch.dict(RT.M.MACHINES["site-res"], budget=(0, 0)):
            for cache in ("missing", "complete"):
                with self.subTest(cache=cache), self.assertRaisesRegex(RT.RelayError, "no room"):
                    RT.stage("site-res", "test", token="active", nice=1, say=lambda _: None)
            push.assert_not_called()


if __name__ == "__main__":
    unittest.main()

"""Crash and data ownership tests for workspace deliveries."""
import os
from pathlib import Path
import shutil
from types import SimpleNamespace
from unittest import TestCase, main
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
import mounted as M  # noqa: E402
import proto as P  # noqa: E402
import site_ops as O  # noqa: E402
import ws  # noqa: E402


class Delivery(TestCase):
    def setUp(self):
        base = Path(fixture.tmpdir())
        self.root = base / "executor"
        self.data = self.root / "data"
        self.store = base / "store"
        self.home = base / "work"
        self.rw = base / "results"
        self.ro = base / "input"
        for d in (self.home, self.rw, self.ro, self.data, self.store):
            d.mkdir(parents=True)
        os.environ["TASKQ_ROOT"] = str(self.root)
        for d in (self.rw, self.ro):
            (d / "empty").mkdir()
            (d / "first").write_text("abcdef")
        (self.rw / "alias").symlink_to("first")
        self.names = [f"{name}.{os.getpid()}.tmp" for name in ("ro", "alias")]
        for d, n in zip((self.home, self.rw), self.names):
            (d / n).write_text("user")
        mounts = [dict(target=t, source=str(p), mode=m) for t, p, m in (("out", self.rw, "rw"), ("ro", self.ro, "ro"))]
        self.sp = dict(key="job", ws=str(self.home), out=ws.mounted_copy("job"), done=[P.WS_DONE + "/1"],
                       params=dict(step=1, mounted=dict(virtual=False, mounts=mounts)))
        self.private = self.data / self.sp["out"]
        self.prepare()

    def prepare(self):
        self.ex = M.Inventory(O.op_inventory(dict(spec=self.sp, data=str(self.store))))
        self.req = dict(key=self.sp["key"], **self.ex.wire)

    def deliver(self):
        missing = O.op_prepare_copy(self.req)["missing"]
        for r, (src, _) in self.ex.sources(self.sp).items():
            if r in missing:
                (self.data / r).parent.mkdir(exist_ok=True, parents=True)
                shutil.copy2(src, self.data / r)
        self.assertFalse(O.op_prepare_copy(dict(self.req, check="recheck"))["missing"])
        M.remember(dict(ws=str(self.home), to="site", step=1, token="test", writable=self.ex.writable))

    def publish(self, partial):
        def pull(frm, src, inbox, items, *, verified):
            def receive(row):
                r, _ = row
                (Path(inbox) / r).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(Path(src) / r, Path(inbox) / r)
            items(receive)
            return []
        marker = self.sp["done"][0]
        if not partial:
            fixture.write(self.private / marker, "")
        listing = O.op_list(dict(key="job", out=self.sp["out"], marker=marker, rw_targets=["out"]))
        with patch.object(O, "reach", return_value=str(self.root)):
            return M.publish(dict(listing, frm="site", token="test", partial=partial), str(self.store),
                             self.sp, SimpleNamespace(pull=pull), O)

    def roundtrip(self, partial):
        self.deliver()
        result = self.publish(partial)
        self.assertEqual(result["deleted"], [])
        for root in (self.rw, self.private / "out"):
            self.assertEqual((root / self.names[1]).read_text(), "user")
            self.assertEqual(os.readlink(root / "alias"), "first")
            self.assertTrue((root / "empty").is_dir())

    def test_rw_collision(self):
        self.roundtrip("failed-1")
        (self.private / "out" / self.names[1]).unlink()
        self.assertEqual(self.publish("failed-2")["deleted"], [str(self.rw / self.names[1])])

    def test_success_collision(self):
        self.roundtrip(None)

    def test_link_collision(self):
        self.deliver()
        self.assertEqual((self.private / self.names[0]).read_text(), "user")
        self.assertFalse(O.op_prepare_copy(self.req)["missing"])

    def test_precheck_is_read_only(self):
        self.deliver()
        (self.private / "ro/empty").rmdir()
        diff = O.op_prepare_copy(self.req)
        self.assertFalse((self.private / "ro/empty").exists())
        self.assertTrue(diff["changed"])

    def test_duplicate_inventory(self):
        with self.assertRaises((ValueError, O.Bad)):
            O.op_prepare_copy(dict(self.req, roots=self.req["roots"] * 2))

    def test_manifest(self):
        for name, v in [("bad/child", None), ("../bad", None), ("", None), ("bad", [True, 1, "a"*64, 2]),
                        ("bad", [1, 1, None, 2]), ("bad", "/outside")]:
            invalid = self.ex.wire
            invalid["roots"][0][2].append([name, v])
            with self.assertRaises(ValueError):
                M.Inventory(invalid)
        self.assertFalse(self.private.exists())

    def test_final_verification(self):
        symlink = os.symlink
        def disturb(*args, **kw):
            symlink(*args, **kw)
            path = self.private / "out/first"
            if path.is_file() and not path.is_symlink():
                path.unlink()
                path.symlink_to(self.ro / "first")
        with patch.object(os, "symlink", side_effect=disturb), self.assertRaises((O.Bad, ValueError)):
            self.deliver()
        self.assertFalse((self.home / P.WS_SENT).exists())


if __name__ == "__main__":
    main()

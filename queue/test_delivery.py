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
        self.req = dict(key=self.sp["key"], users={}, proof=P.digest(self.ex.wire), **self.ex.wire)

    def deliver(self):
        check = O.op_prepare_copy(self.req)
        fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
        self.assertFalse(O.op_prepare_copy(dict(self.req, inbox=check["inbox"]))["missing"])
        M.remember(dict(ws=str(self.home), to="site", step=1, token="test", writable=self.ex.writable))

    def publish(self, partial, listing=None):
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
        listing = listing or O.op_list(dict(key="job", out=self.sp["out"], marker=marker, rw_targets=["out"]))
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

    def test_cache_identity(self):
        self.deliver()
        for path in (self.private / self.names[0], self.private / "ro/first"):
            old = path.stat()
            path.write_text("!" * old.st_size)
            os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
        self.sp.update(key="peer", out=ws.mounted_copy("peer"))
        self.prepare()
        self.deliver()
        self.assertEqual((self.data / self.sp["out"] / "ro/first").read_text(), "abcdef")
        self.assertEqual((self.private / self.names[0]).read_text(), "!!!!")

    def test_stale_complete(self):
        self.deliver()
        for directory, name in ((self.home, self.names[0]), (self.rw, self.names[1])):
            (directory / name).rename(directory / "other")
            self.prepare()
            self.deliver()
            self.assertEqual((self.private / ("" if directory == self.home else "out") / "other").read_text(), "user")

    def test_verify_link(self):
        link = os.symlink
        def run(kill):
            def crash(*args, **kw):
                link(*args, **kw)
                kill()
            with patch.object(os, "symlink", side_effect=crash):
                self.deliver()
        fixture.crash_at(run)
        self.assertFalse(self.private.exists())
        self.deliver()
        self.assertEqual((self.private / "ro/first").read_text(), "abcdef")

    def test_verify_parts(self):
        (self.rw / "keep.tunnelpart").write_text("declared")
        self.prepare()
        reply = O.op_prepare_copy(self.req)
        import delivery
        box = Path(delivery.inbox(str(self.root), self.ex.out, reply["inbox"]))
        for part in ("0.tunnelpart", "unrelated", "half.tunnelpart"):
            fixture.write(box / part, "incomplete")
        self.deliver()
        self.assertFalse(box.exists())
        with self.assertRaises(OSError):
            O.op_prepare_copy(dict(self.req, inbox=reply["inbox"]))
        self.assertFalse((self.private / "out/half.tunnelpart").exists())
        self.assertFalse(self.publish("failed-1")["deleted"])
        self.assertEqual((self.rw / "keep.tunnelpart").read_text(), "declared")

    def test_wrong_inbox(self):
        check = O.op_prepare_copy(self.req)
        fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
        with self.assertRaises((ValueError, O.Bad, OSError)):
            O.op_prepare_copy(dict(self.req, inbox=check["inbox"], proof="f"*64))
        self.assertFalse(self.private.exists())

    def test_real_exdev(self):
        import tempfile
        if not os.access("/dev/shm", os.W_OK) or os.stat("/dev/shm").st_dev == self.home.stat().st_dev:
            self.skipTest("no independent writable tmpfs")
        with tempfile.TemporaryDirectory(dir="/dev/shm") as path:
            target = Path(path) / "out"
            shutil.copytree(self.rw, target, symlinks=True)
            self.sp["params"]["mounted"]["mounts"][0]["source"] = str(target)
            self.prepare()
            self.deliver()
            (self.private / "out/new").write_text("across")
            (self.private / "out" / self.names[1]).unlink()
            with self.assertRaisesRegex(ValueError, "private staging"):
                self.publish("tmpfs")
            self.assertTrue((target / self.names[1]).is_file())
            # The Store's managed tmp volume is now on the destination mount.
            listing = O.op_list(dict(key="job", out=self.sp["out"], marker=self.sp["done"][0], rw_targets=["out"]))
            store = Path(path) / "store"
            with patch.dict(os.environ, TASKQ_ROOT=str(store)), patch.object(O, "root", return_value=str(store)):
                (store / "data").mkdir(parents=True)
                self.publish("tmpfs", listing)
            self.assertEqual((target / "new").read_text(), "across")
            self.assertFalse((target / self.names[1]).exists())

    def test_publish_cut(self):
        import errno
        self.deliver()
        (self.private / "out/new").write_text("published")
        def run(kill):
            rename, copy = os.replace, shutil.copy2
            def exdev(src, dst, **kw):
                if Path(dst) == self.rw / "new" and self.home in Path(src).parents:
                    raise OSError(errno.EXDEV, "other disk")
                return rename(src, dst, **kw)
            def interrupted(src, dst, **kw):
                if self.home in Path(src).parents and Path(src).name == "new":
                    kill()
                return copy(src, dst, **kw)
            with patch.object(os, "replace", side_effect=exdev), patch.object(shutil, "copy2", side_effect=interrupted):
                self.publish("cut")
        fixture.crash_at(run)
        self.assertFalse(list(self.rw.glob(".taskq-*.tmp")))
        for _ in range(2):
            self.publish("cut")
        self.assertEqual((self.rw / "new").read_text(), "published")

    def test_cache_dirs(self):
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
            path = next(self.root.rglob("tree/**/out/first"), self.private / "out/first")
            if not path.exists():
                path = next(self.root.rglob("tree/**/" + self.names[0]), path)
            if path.is_file() and not path.is_symlink():
                path.unlink()
                path.symlink_to(self.ro / "first")
        with patch.object(os, "symlink", side_effect=disturb), self.assertRaises((O.Bad, ValueError, OSError)):
            self.deliver()
        self.assertFalse((self.home / P.WS_SENT).exists())


if __name__ == "__main__":
    main()

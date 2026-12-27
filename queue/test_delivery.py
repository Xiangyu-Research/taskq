"""Crash and data ownership tests for workspace deliveries."""
import os
import sys
from pathlib import Path
import shutil
from types import SimpleNamespace
from unittest import TestCase, main
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
sys.path.insert(0, os.path.join(fixture.CORE, "sync"))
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
        if "inbox" in check:
            fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
            check = O.op_prepare_copy(dict(self.req, inbox=check["inbox"]))
        self.assertFalse(check["missing"])
        self.proof = check["proof"]
        M.remember(dict(ws=str(self.home), to="site", step=1, token="test", writable=self.ex.writable))

    def publish(self, partial, listing=None):
        def pull(frm, src, inbox, items, *, verified):
            def receive(row):
                r, _ = row
                (Path(inbox) / r).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(Path(src) / r, Path(inbox) / r)
            items(receive)
            return []
        if not listing:
            fixture.delivered(self.root, self.ex.out, 1)
            if not partial:
                fixture.succeeded(self.root, self.ex.out)
            listing = O.op_list(dict(key="job", out=self.ex.out, added=1, rw_targets=["out"]))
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

    def test_shared_source_hit(self):
        other = self.home.parent / "another"
        other.mkdir()
        self.sp.update(ws=str(other), key="other", out=ws.mounted_copy("other"))
        with patch.object(M.C, "sha256", wraps=M.C.sha256) as hashed:
            self.prepare()
        if (self.ro / "first").stat().st_ctime_ns % P.MTIME_RES:
            self.assertNotIn(self.ro / "first", [Path(c.args[0]) for c in hashed.call_args_list])

    def test_cache_identity(self):
        self.deliver()
        for path in (self.private / self.names[0], self.private / "ro/first"):
            old = path.stat()
            path.write_text("!" * old.st_size)
            os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
        original = self.proof
        self.sp.update(key="peer", out=ws.mounted_copy("peer"))
        self.prepare()
        check = O.op_prepare_copy(self.req)
        fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
        self.assertIn("busy", O.op_prepare_copy(dict(self.req, inbox=check["inbox"])))
        self.assertEqual((self.private / self.names[0]).read_text(), "!!!!")
        O.op_drop(dict(key="job", proof=original))
        self.deliver()
        self.assertEqual((self.data / self.sp["out"] / "ro/first").read_text(), "abcdef")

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

    def test_marker_cut(self):
        import spec
        import ws_files as W
        self.deliver()
        out = self.sp["out"]
        fixture.delivered(self.root, out, 1)
        fake = self.private / self.sp["done"][0]
        fixture.write(fake, "not success")
        self.assertFalse(spec.is_done(self.sp, str(self.data)))
        request = dict(key="job", added=1, out=out, rw_targets=["out"])
        def run(kill):
            nonce = W.begin(self.root, out, 1)
            replace = os.replace
            def stop(src, dst, **kw):
                if str(dst) == W.owner_path(self.root, out):
                    kill()
                replace(src, dst, **kw)
            with patch.object(os, "replace", side_effect=stop):
                W.finish(self.root, out, 1, nonce, True)
        fixture.crash_at(run)
        self.assertFalse(spec.is_done(self.sp, str(self.data)))
        self.assertNotIn("success", O.op_list(request))
        (self.private / self.names[0]).unlink()
        task = dict(state="input", key="job", input_since=4, added=1)
        self.req["repair"] = dict(added=1, input_since=4, users={}, previous=self.ex.shared)
        with patch.object(O, "local_status", return_value=dict(tasks=[task])):
            self.deliver()
        self.assertTrue((self.private / self.names[0]).exists())
        first = W.begin(self.root, out, 1)
        second = W.begin(self.root, out, 1)
        for success in (True, False):
            with self.assertRaises(OSError):
                W.finish(self.root, out, 1, first, success)
        W.finish(self.root, out, 1, second, True)
        result = O.op_list(request)
        self.assertTrue(result["success"])
        self.assertNotIn(str(fake.relative_to(self.data)), [r[0] for r in result["items"]])
        self.assertTrue(spec.is_done(self.sp, str(self.data)))
        with self.assertRaises((O.Bad, OSError)):
            O.op_list(dict(request, added=2))
        self.private.rename(self.private.with_name("retired"))
        with self.assertRaises(OSError):
            spec.is_done(self.sp, str(self.data))

    def test_late_baseline(self):
        import ws_files as W
        self.deliver()
        old = dict(ws=str(self.home), step=1, token="test", to="site", writable=self.ex.writable)
        self.assertTrue(M.remember(dict(old, new_token="other")))
        self.assertFalse(M.remember(old))
        self.assertEqual(W.read_sent(str(self.home))["token"], "other")

    def test_untrusted_success(self):
        with self.assertRaises(ValueError):
            P.result_receipt("test", "site", self.sp, [], [], [], success=True)
        self.assertNotEqual(*(P.result_receipt("test", "site", self.sp, [], [], [], success=s*64) for s in "ab"))

    def test_return_unchanged_baseline(self):
        import relay_transfer as RT
        self.deliver()
        fixture.delivered(self.root, self.ex.out, 1)
        row = dict(claim_token="test", remote_added=1)
        def remote(name, op, args, _):
            if op == "inventory":
                return O.op_inventory(dict(args, data=str(self.store)))
            self.assertEqual(op, "list")
            return O.op_list(args)
        with (patch.object(RT.ST, "load_state", return_value=dict(keys=dict(site=dict(job=row)))),
              patch.object(RT.ST, "fetchable", return_value=SimpleNamespace(spec=lambda: self.sp)),
              patch.object(RT.S, "check_pipeline"), patch.object(RT, "meta_op", side_effect=remote),
              patch.object(RT.RM, "store_op", side_effect=lambda op, args: O.op_baseline(args))):
            self.assertFalse(RT.unchanged("site", "job", "other", 1))
            self.assertTrue(RT.unchanged("site", "job", "test", 1))
            (self.private / "out/new").write_text("unsynced")
            self.assertFalse(RT.unchanged("site", "job", "test", 1))

    def test_prepared_receiver(self):
        req = dict(self.req, prepare=P.preparation("job", "old"))
        check = O.op_prepare_copy(req)
        fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
        self.assertTrue(O.op_prepare_copy(dict(req, inbox=check["inbox"]))["prepared"])
        self.assertFalse(self.private.exists())
        import delivery
        report = delivery.preparations(str(self.root))["job"]
        self.assertEqual(report["id"], req["prepare"])
        self.assertGreater(report["private"], 0)
        self.assertEqual(report["shared"], self.ex.shared)
        O.op_gc(dict(soft_gb=0, cold=[]))
        self.req["proof"] = P.digest("new assignment")
        admission = O.op_prepare_copy(self.req)
        self.assertEqual(admission["missing"], [])
        self.assertFalse(self.private.exists())
        self.assertIn("proof", O.op_prepare_copy(dict(self.req, inbox=admission["inbox"])))
        self.assertEqual((self.private / "out/first").read_text(), "abcdef")

    def test_receiver_in_use(self):
        import delivery
        import fcntl
        check = O.op_prepare_copy(self.req)
        path = delivery.inbox(str(self.root), self.ex.out, check["inbox"])
        fd = os.open(path, os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            with self.assertRaises(BlockingIOError):
                O.op_prepare_copy(dict(self.req, inbox=check["inbox"]))
            self.deliver()
            os.close(os.open("late", os.O_CREAT | os.O_EXCL, dir_fd=fd))
            self.assertFalse((self.private / "late").exists())
        finally:
            os.close(fd)
        self.deliver()
        self.assertFalse(list(self.data.rglob("late")))

    def test_initial_replay(self):
        import ws_files as W
        self.deliver()
        (self.private / "out/first").write_text("progress")
        self.publish("failure")
        after = W.read_sent(str(self.home))
        self.assertFalse(M.remember(dict(ws=str(self.home), step=1, token="test", to="site", writable=self.ex.writable)))
        self.assertEqual(after, W.read_sent(str(self.home)))

    def test_wrong_inbox(self):
        check = O.op_prepare_copy(self.req)
        fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
        with self.assertRaises((ValueError, O.Bad, OSError)):
            O.op_prepare_copy(dict(self.req, inbox=check["inbox"], proof="f"*64))
        self.assertFalse(self.private.exists())

    def test_offline_inventory(self):
        import migrate
        import json
        shared, = self.ex.shared
        target = self.data / shared
        shutil.copytree(self.ro, target)
        stamp = self.root / P.ROOT["format"]
        fixture.write(stamp, "7\n")
        fixture.write(self.root / P.ROOT["queue"] / P.QUEUE["tasks"], "")
        (self.root / P.ROOT["tmp"]).mkdir(exist_ok=True)
        manifest = self.home / "trusted.json"
        manifest.write_text(json.dumps(self.ex.wire))
        with self.assertRaises(migrate.Stop):
            migrate.offline(self.root, True)
        migrate.offline(self.root, True, inventories=[manifest])
        self.assertEqual(stamp.read_text().strip(), str(P.FORMAT))
        stamp.write_text("8\n")
        (target / "old.tunnelpart").write_text("old")
        with self.assertRaises(migrate.Stop):
            migrate.offline(self.root, True, inventories=[manifest])
        self.assertEqual(stamp.read_text(), "8\n")
        migrate.offline(self.root, True, quarantine=[target.name])
        self.deliver()
        self.deliver()
        self.assertTrue(target.exists())
        self.assertFalse((target / "old.tunnelpart").exists())

    def test_late_install(self):
        import delivery
        import ws_files as W
        check = O.op_prepare_copy(self.req)
        fixture.receive(self.root, dict(check, files=check["missing"]), self.ex.wire, self.sp)
        self.assertTrue(O.op_drop(dict(key="job", request=self.req["proof"])))
        self.assertFalse(Path(delivery.inbox(str(self.root), self.ex.out, check["inbox"])).exists())
        with self.assertRaises(OSError):
            O.op_prepare_copy(dict(self.req, inbox=check["inbox"]))
        self.deliver()
        original = self.proof
        self.assertEqual(O.op_prepare_copy(self.req)["proof"], original)
        self.assertTrue(O.op_drop(dict(key="job", proof=original)))
        self.deliver()
        self.assertNotEqual(self.proof, original)
        with self.assertRaises(OSError):
            W.bound(self.root, self.ex.out, proof=original)

    def test_late_changes(self):
        import ws_files as W
        for action in ("create", "overwrite", "delete"):
            with self.subTest(action=action):
                self.setUp()
                self.deliver()
                name = "new" if action == "create" else "first"
                path, result = self.rw / name, self.private / "out" / name
                if action == "delete":
                    (result.parent / "alias").unlink()
                    result.unlink()
                else:
                    result.write_text("worker")
                write = W.write_sent
                def intervene(root, sent):
                    write(root, sent)
                    if "publishing" in sent:
                        path.write_text("external")
                with patch.object(W, "write_sent", intervene), self.assertRaisesRegex(ValueError, "conflict"):
                    self.publish(None)
                self.assertEqual(path.read_text(), "external")
                self.assertEqual(result.read_text() if result.exists() else None, None if action == "delete" else "worker")
                self.assertFalse((self.home / self.sp["done"][0]).exists())
                self.assertNotIn("published", W.read_sent(self.home))

    def test_displaced_restart(self):
        self.deliver()
        (self.private / "out/first").write_text("replacement")
        def run(kill):
            displace = M.protect_old
            def interrupted(*args):
                displace(*args)
                kill()
            with patch.object(M, "protect_old", interrupted):
                self.publish("restart")
        fixture.crash_at(run)
        saved, = (self.home / P.WS_DIR).glob(".displaced-*")
        self.assertEqual(saved.read_text(), "abcdef")
        self.publish("restart")
        self.assertFalse(saved.exists())
        self.assertEqual((self.rw / "first").read_text(), "replacement")

    def test_open_writer(self):
        import signal
        self.deliver()
        (self.private / "out/first").write_text("replacement")
        old = signal.signal(signal.SIGIO, signal.SIG_IGN)
        try:
            with (self.rw / "first").open("a") as f:
                with self.assertRaisesRegex(ValueError, "conflict"):
                    self.publish("open")
                f.write("late")
            self.assertEqual((self.rw / "first").read_text(), "abcdeflate")
        finally:
            signal.signal(signal.SIGIO, old)

    def test_shared_surplus(self):
        self.deliver()
        O.op_drop(dict(key="job", proof=self.proof))
        shared, = self.ex.shared
        (self.data / shared / "unexpected.tunnelpart").write_text("preserve")
        self.sp.update(key="peer", out=ws.mounted_copy("peer"))
        self.prepare()
        self.deliver()
        self.assertFalse((self.data / shared / "unexpected.tunnelpart").exists())
        saved, = (self.root / P.ROOT["quarantine"]).rglob("unexpected.tunnelpart")
        self.assertEqual(saved.read_text(), "preserve")

    def test_result_paths_through_tunnel(self):
        import tunnel
        for rel in ("data/normal/result.txt", "data/.receive/result.txt", ".receive/result.txt",
                    "dataset/.receive/result.txt", "data/.receive", f"data/.receive/{'a'*64}/result.txt"):
            with self.subTest(rel=rel):
                self.setUp()
                self.deliver()
                fixture.delivered(self.root, self.ex.out, 1)
                fixture.write(self.private / "out" / rel, b"result")
                fixture.succeeded(self.root, self.ex.out)
                listing = O.op_list(dict(key="job", out=self.ex.out, added=1, rw_targets=["out"]))
                with patch.object(O, "reach", return_value=str(self.root)), patch.object(tunnel, "local", return_value=True):
                    M.publish(dict(listing, frm="site", token="test", partial=None), str(self.store), self.sp, tunnel, O)
                self.assertEqual((self.rw / rel).read_bytes(), b"result")
                self.assertTrue((self.home / self.sp["done"][0]).is_file())

    def link_data_volume(self):
        physical = self.root.parent / "scratch" / "data"
        physical.parent.mkdir()
        self.data.rename(physical)
        self.data.symlink_to(physical)

    def test_receipts_across_cluster_nodes(self):
        import delivery
        import ws_files as W
        self.link_data_volume()
        data = W.data_dir(self.root)
        shared, = self.ex.shared
        src = os.path.join(data, shared)
        with patch.object(os, "statvfs", return_value=SimpleNamespace(f_fsid=0, f_bavail=1000, f_frsize=4096,
                                                                       f_blocks=1024, f_bfree=1000)):
            self.deliver()
            row = W.bound(self.root, self.ex.out)
            receipt = delivery.shared_owner(self.root, shared, src)
            actual_stat, actual_lstat = os.stat, os.lstat
            def renumber(fn, path, *a, **kw):
                st = fn(path, *a, **kw)
                if not str(path).startswith(data):
                    return st
                return os.stat_result((*st[:2], st.st_dev + 3, *st[3:]))
            with patch.object(os, "lstat", side_effect=lambda *a, **kw: renumber(actual_lstat, *a, **kw)):
                with self.assertRaises(OSError):
                    W.bound(self.root, self.ex.out)
                with patch.object(os, "stat", side_effect=lambda *a, **kw: renumber(actual_stat, *a, **kw)):
                    self.assertEqual(W.bound(self.root, self.ex.out), row)
                    self.assertEqual(delivery.shared_owner(self.root, shared, src), receipt)
            # Even the same child inodes on a replacement data root must not match.
            os.rename(data, data + ".old")
            os.mkdir(data)
            os.rename(os.path.join(data + ".old", P.WS_COPIES), os.path.join(data, P.WS_COPIES))
            with self.assertRaises(OSError):
                W.bound(self.root, self.ex.out)
            with self.assertRaises(ValueError):
                delivery.shared_owner(self.root, shared, src)

    def test_exclusive_executor_rename(self):
        import delivery
        import errno
        unsupported = OSError(errno.EINVAL, "unsupported flags")
        plain = os.rename
        def exclusive_dirs(src, dst):
            if os.path.isdir(src) and not os.path.islink(src) and os.path.lexists(dst):
                raise FileExistsError(dst)
            plain(src, dst)
        with patch.object(delivery, "atomic_rename", side_effect=unsupported), patch.object(os, "rename", exclusive_dirs):
            self.test_linked_data_volume()
            for kind in ("file", "dir", "link"):
                src, dst = (self.home / (kind + s) for s in ("1", "2"))
                if kind == "file":
                    src.write_bytes(b"new")
                    dst.write_bytes(b"preserve")
                elif kind == "dir":
                    src.mkdir()
                    dst.mkdir()
                else:
                    src.symlink_to("new")
                    dst.symlink_to("old")
                old = dst.lstat()
                with self.assertRaises(FileExistsError):
                    delivery.rename(src, dst)
                self.assertTrue(os.path.samestat(old, dst.lstat()))
                if kind == "link":
                    delivery.rename(src, dst, replace_link_at=self.root)
                    self.assertEqual(os.readlink(dst), "new")
                elif kind == "file":
                    with self.assertRaises(FileExistsError):
                        delivery.rename(src, dst, replace_link_at=self.root)
                    self.assertEqual(dst.read_bytes(), b"preserve")

    def test_unsupported_overwriting_volume(self):
        import delivery
        import errno
        src, dst = self.home / "src", self.home / "dst"
        src.mkdir()
        with patch.object(delivery, "atomic_rename", side_effect=OSError(errno.EINVAL, "unsupported flags")):
            with self.assertRaises(OSError):
                delivery.rename(src, dst)
        self.assertTrue(src.exists())
        self.assertFalse(dst.exists())

    def test_linked_data_volume(self):
        import delivery
        import tunnel
        import ws_files as W
        self.link_data_volume()
        check = O.op_prepare_copy(self.req)
        dst = delivery.inbox(str(self.root), self.ex.out, check["inbox"])
        with tunnel.owned_parent(dst, "1", create=True):
            pass
        self.deliver()
        with self.assertRaises(OSError), tunnel.owned_parent(dst, "1", create=True):
            pass
        row = W.bound(str(self.root), self.ex.out)
        W.save_owner(str(self.root), self.ex.out, dict(row, added=1))
        fixture.succeeded(self.root, self.ex.out)
        listing = O.op_list(dict(key="job", out=self.ex.out, added=1, rw_targets=["out"]))
        self.assertIn("success", listing)
        self.assertTrue(O.op_drop(dict(key="job", added=1)))
        for rel in self.ex.shared:
            delivery.collect(str(self.root), rel, O)
            self.assertFalse((self.data / rel).exists())
        # The configured volume is the last permitted link.
        receivers = self.data / ".receive"
        receivers.rename(self.data / "detour")
        receivers.symlink_to("detour")
        with self.assertRaises(ValueError):
            O.op_prepare_copy(self.req)
        with self.assertRaises(OSError):
            tunnel.reservation(dst, "1")

    def test_receiver_revoke(self):
        import delivery
        import hashlib
        import io
        import tunnel
        first = O.op_prepare_copy(self.req)
        dst = Path(delivery.inbox(str(self.root), self.ex.out, first["inbox"]))
        alias = self.root.parent / "site-link"
        alias.symlink_to(self.root)
        dst = alias / dst.relative_to(self.root)
        name = self.ex.slots()[first["missing"][0]]
        payload = b"late"
        def receive():
            frame = io.BytesIO(payload + hashlib.md5(payload).digest())
            tunnel.receive_file(str(dst), name, len(payload), 1700000000000000000, 0o600, frame, "late")
        receive()
        self.assertTrue(O.op_drop(dict(key="job", request=self.req["proof"])))
        with self.assertRaises(OSError):
            receive()
        src = self.ro / "first"
        self.assertEqual(tunnel.local_copy({name: str(src)}, str(dst), {name: [6, src.stat().st_mtime_ns]})[name], tunnel.FAILED)
        self.assertTrue(tunnel.put_links(str(dst), {"nested/file": "x"}))
        # Splitting a revoked address anywhere above the inbox cannot turn it into an ordinary copy.
        peer = {}
        exec(tunnel.remote_source(tunnel.put_links), peer)
        for parent in (alias, *dst.parents[:4]):
            rel = str((dst / name).relative_to(parent))
            with self.assertRaises(OSError), tunnel.owned_parent(str(parent), rel, create=True):
                pass
            self.assertEqual(peer["put_links"](str(parent), {rel: "x"}), [rel])
        ordinary = "out/data/.receive/result.txt"
        self.assertFalse(peer["put_links"](str(alias), {ordinary: "x"}))
        self.assertEqual(os.readlink(alias / ordinary), "x")
        with self.assertRaises(OSError), tunnel.owned_parent(str(dst / "nested"), "1", create=True):
            pass
        with self.assertRaises(OSError):
            O.op_prepare_copy(dict(self.req, inbox=first["inbox"]))
        self.assertFalse(dst.parent.exists())
        # Left by an interrupted reservation or an old writer.
        left = dst.parent.parent / "unbound"
        left.mkdir()
        (left / "unknown").write_text("keep")
        with patch.object(delivery, "rename", side_effect=OSError("interrupted")), self.assertRaises(OSError):
            O.op_prepare_copy(self.req)
        self.deliver()
        self.assertTrue(O.op_drop(dict(key="job", proof=self.proof)))
        self.gc_shared()
        self.assertFalse((self.data / self.ex.shared[0]).exists())
        self.assertEqual((left / "unknown").read_text(), "keep")
        self.deliver()

    def test_inbox_handle(self):
        import delivery
        import tunnel
        prep = O.op_prepare_copy(self.req)
        dst = Path(delivery.inbox(str(self.root), self.ex.out, prep["inbox"]))
        with tunnel.owned_parent(str(dst), "1", create=True) as (fd, leaf):
            self.assertTrue(O.op_drop(dict(key="job", request=self.req["proof"])))
            os.close(os.open(leaf, os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd))
            self.assertFalse(dst.exists())
            dst.mkdir(parents=True, mode=0o700)
            with self.assertRaises(OSError), tunnel.owned_parent(str(dst), "1", create=True):
                pass
            self.deliver()
            self.assertIn(leaf, os.listdir(fd))
        self.assertFalse((self.private / "1").exists())

    def gc_shared(self):
        return O.op_gc(dict(soft_gb=10**6, cold=self.ex.shared))

    def test_cold_and_rebuild(self):
        for change in ("extra", "bytes", "empty", "link", "index", "clean"):
            with self.subTest(change=change):
                self.setUp()
                self.deliver()
                shared, = self.ex.shared
                path = self.data / shared
                self.assertFalse(self.gc_shared()["removed"])
                O.op_drop(dict(key="job", proof=self.proof))
                if change in ("clean", "index"):
                    M.Verified(str(self.root), shared).discard()
                if change == "bytes":
                    stamp = (path / "first").stat().st_mtime_ns
                    (path / "first").write_text("change")
                    os.utime(path / "first", ns=(stamp, stamp))
                elif change == "empty":
                    (path / "extra").mkdir()
                elif change == "link":
                    (path / "pointer").symlink_to(self.ro / "first")
                elif change != "clean":
                    (path / "surplus.tunnelpart").write_text("keep")
                if change == "index":
                    self.deliver()
                else:
                    with patch.object(shutil, "disk_usage", return_value=SimpleNamespace(free=10)):
                        self.assertEqual(self.gc_shared(), dict(removed=[shared], freed=0, free=10))
                    self.assertFalse(path.exists())
                isolated = list((self.root / P.ROOT["quarantine"]).glob("input-*"))
                if change == "clean":
                    self.assertFalse(isolated)
                    continue
                saved, = isolated
                if change == "bytes":
                    self.assertEqual((saved / "first").read_text(), "change")
                elif change == "empty":
                    self.assertTrue((saved / "extra").is_dir())
                elif change == "link":
                    self.assertTrue((saved / "pointer").is_symlink())
                else:
                    self.assertEqual((saved / "surplus.tunnelpart").read_text(), "keep")

    def test_shared_receipt(self):
        import delivery
        shared, = self.ex.shared
        path = self.data / shared
        receipt = Path(delivery.shared_path(str(self.root), shared))
        with patch.object(delivery, "remember_shared", side_effect=OSError("full")), self.assertRaises(OSError):
            self.deliver()
        self.assertFalse(path.exists())
        self.deliver()
        O.op_drop(dict(key="job", proof=self.proof))
        receipt.write_text("null")
        (path / "extra").write_text("preserve")
        self.assertFalse(self.gc_shared()["removed"])
        with self.assertRaises(ValueError):
            self.deliver()
        self.assertEqual((path / "extra").read_text(), "preserve")

    def test_file_gc(self):
        self.sp["params"]["mounted"]["mounts"][1]["source"] = str(self.ro / "first")
        self.prepare()
        self.deliver()
        shared, = self.ex.shared
        target = self.data / shared
        self.assertTrue(target.is_file())
        O.op_drop(dict(key="job", proof=self.proof))
        self.assertEqual(self.gc_shared()["removed"], [shared])
        self.assertFalse(target.exists())
        self.assertFalse(list((self.root / P.ROOT["quarantine"]).iterdir()))

    def test_migrated_gc(self):
        import migrate
        import json
        self.link_data_volume()
        shared, = self.ex.shared
        target = self.data / shared
        shutil.copytree(self.ro, target)
        fixture.write(self.root / P.ROOT["format"], "7\n")
        fixture.write(self.root / P.ROOT["queue"] / P.QUEUE["tasks"], "")
        (self.root / P.ROOT["tmp"]).mkdir(exist_ok=True)
        manifest = self.home / "trusted.json"
        manifest.write_text(json.dumps(self.ex.wire))
        migrate.offline(self.root, True, inventories=[manifest])
        self.assertEqual(self.gc_shared()["removed"], [shared])
        self.assertFalse(target.exists())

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
            listing = O.op_list(dict(key="job", out=self.sp["out"], added=1, rw_targets=["out"]))
            store = Path(path) / "store"
            with patch.dict(os.environ, TASKQ_ROOT=str(store)), patch.object(O, "root", return_value=str(store)):
                (store / "data").mkdir(parents=True)
                self.publish("tmpfs", listing)
            self.assertEqual((target / "new").read_text(), "across")
            self.assertFalse((target / self.names[1]).exists())

    def volume(self, path):
        return int(self.home not in Path(path).parents)

    def test_before_member_identity(self):
        self.deliver()
        (self.private / "out/new").write_text("published")
        def run(kill):
            rename = os.rename
            def interrupted(src, dst, **kw):
                if Path(src).name == "member":
                    kill()
                return rename(src, dst, **kw)
            with patch.object(M, "volume", self.volume), patch.object(os, "rename", side_effect=interrupted):
                self.publish("early")
        fixture.crash_at(run)
        unknown, = (self.root / "tmp").glob(".fetch-*/member")
        unknown.write_text("external")
        self.publish("early")
        self.assertEqual(unknown.read_text(), "external")
        self.assertEqual((self.rw / "new").read_text(), "published")

    def test_dangling_wire(self):
        for text in ("absent", "first/../first", "first/"):
            invalid = self.ex.wire
            rows, = (rows for _, mode, rows in invalid["roots"] if mode == "rw")
            rows.append(["dangling", text])
            with self.assertRaises(ValueError):
                M.Inventory(invalid)
            with self.assertRaises(ValueError):
                M.destinations(dict(items=[], mounted_dirs=[self.ex.out + "/out"],
                                    links=[[self.ex.out + "/out/alias", text]]), self.sp, {"out": str(self.rw)})

    def test_publish_cut(self):
        self.deliver()
        (self.private / "out/new").write_text("published")
        def run(kill):
            copy = shutil.copy2
            def interrupted(src, dst, **kw):
                if self.home in Path(src).parents and Path(src).name == "new":
                    kill()
                return copy(src, dst, **kw)
            with patch.object(M, "volume", self.volume), patch.object(shutil, "copy2", side_effect=interrupted):
                self.publish("cut")
        fixture.crash_at(run)
        self.assertFalse(list(self.rw.glob(".taskq-*.tmp")))
        for _ in range(2):
            self.publish("cut")
        self.assertEqual((self.rw / "new").read_text(), "published")
        self.assertFalse(list((self.root / "tmp").glob(".fetch-*")))
        self.assertFalse(list((self.home / P.WS_DIR).glob(".fetch-*")))

    def test_scan_changed(self):
        import ws_files as W
        self.deliver()
        fixture.delivered(self.root, self.ex.out, 1)
        inventory = M.inventory
        def restarted(*args, **kw):
            result = inventory(*args, **kw)
            W.begin(self.root, self.ex.out, 1)
            return result
        with patch.object(M, "inventory", side_effect=restarted), self.assertRaises(O.Bad):
            O.op_list(dict(key="job", out=self.ex.out, added=1, rw_targets=["out"]))

    def test_cache_dirs(self):
        self.deliver()
        (self.private / "ro/empty").rmdir()
        diff = O.op_prepare_copy(self.req)
        self.assertFalse((self.private / "ro/empty").exists())
        self.assertTrue(diff["changed"])
        shared, = self.ex.shared
        self.assertEqual(O.op_prepare_copy(dict(self.req, users={shared: ["peer"]})), dict(busy=["peer"]))
        fixture.delivered(self.root, self.ex.out, 1)
        self.req["repair"] = dict(added=1, input_since=7, previous=[shared], users={shared: {"peer": 2}})
        idle = dict(key="job", state="input", added=1, input_since=7)
        peer = dict(key="peer", state="input", added=2, input_since=5)
        for peers in ([], [dict(peer, state="running")], [dict(peer, control_error=True)]):
            with patch.object(O, "local_status", return_value=dict(tasks=[idle, *peers])):
                self.assertEqual(O.op_prepare_copy(self.req), dict(busy=["peer"]))
                self.assertFalse((self.private / "ro/empty").exists())
        with patch.object(O, "local_status", return_value=dict(tasks=[idle, peer])):
            self.deliver()
        self.assertTrue((self.private / "ro/empty").is_dir())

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

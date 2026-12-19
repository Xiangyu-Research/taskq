#!/usr/bin/env python3
import os
import sys
import tempfile
import contextlib
import io
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

fixture.use()
os.environ.pop("TASKQ_ROOT", None)
sys.path.insert(0, HERE)
import gpu_pad as G  # noqa: E402

ok = fixture.ok


class FakeChunk:

    def __init__(self, backend, dev, mib):
        self.b, self.dev, self.mib = backend, dev, mib
        backend.live[dev] += mib

    def __del__(self):
        self.b.live[self.dev] -= self.mib
        self.b.cache[self.dev] += self.mib


class FakeBackend:
    def __init__(self, total=81920, devices=1, training=9000, fallback=False):
        self.total = {d: total for d in range(devices)}
        self.training = {d: training for d in range(devices)}
        self.live = {d: 0 for d in range(devices)}
        self.cache = {d: 0 for d in range(devices)}
        self.fallback = fallback
        self.fail_alloc = set()
        self.empty_calls = 0
        self.mem_calls = 0

    def device_count(self):
        return len(self.total)

    def device_ids(self):
        return list(self.total)

    def mem(self, dev):
        self.mem_calls += 1
        return self.training[dev] + self.live[dev] + self.cache[dev], self.total[dev], self.fallback

    def pad_mib(self, dev):
        return self.live[dev] + self.cache[dev]

    def alloc(self, dev, mib):
        if dev in self.fail_alloc:
            raise RuntimeError("fake OOM")
        return FakeChunk(self, dev, mib)

    def empty_cache(self, dev):
        self.empty_calls += 1
        self.cache[dev] = 0

    def used(self, dev=0):
        return self.mem(dev)[0]


def cfg(**kw):
    base = dict(floor_mib=42000, target_mib=55000, high_mib=62000, chunk_mib=1024, interval=0,
                settle=0, start_hold=900, min_free_mib=8000, min_total_mib=60000, release_hysteresis_mib=2048,
                min_train_mib=2000, base="", parent_pid=None,
                supervisor_pid=None, dry_run=False, iterations=0, device=None)
    base.update(kw)
    return G.Config(**base)


def pad_of(b=None, *, step=False, **kw):
    b = b or FakeBackend()
    logs = []
    p = G.Pad(b, cfg(**kw), logger=logs.append)
    if step:
        p.step()
    return b, p, logs


def filled(used, target=55000):
    return target <= used < target + 1024


def at_floor(used, floor=42000):
    return floor <= used < floor + 1024


b, p, logs = pad_of(step=True)
ok("pads to 55000 MiB or more in whole chunks, less than one chunk over", filled(b.used()) and b.live[0] == 45 * 1024)
ok("log has the start and added memory", any("start:" in x for x in logs) and any("added " in x for x in logs))

b, p, _ = pad_of(FakeBackend(training=3000), step=True, floor_mib=5500, target_mib=5500, high_mib=9000, chunk_mib=1024)
ok("pads whole chunks only (2500 short, adds 3 chunks)", b.live[0] == 3 * 1024)

b, p, _ = pad_of(step=True)
b.training[0] = 39000
p.step()
ok("used > high releases down to high - hysteresis", b.used() <= 62000 - 2048 and b.live[0] > 0)

b, p, _ = pad_of(FakeBackend(training=70000), step=True)
ok("training alone above high leaves the pad untouched", b.live[0] == 0)

with patch.object(G.time, "monotonic", return_value=0.0) as clock:
    b, p, logs = pad_of(FakeBackend(training=0), step=True)
    clock.return_value = G.HEARTBEAT - 1
    p.step()
    ok("the first reading is logged immediately even on a new host", sum("heartbeat dev 0" in x for x in logs) == 1)
    clock.return_value = G.HEARTBEAT
    p.step()
    ok("the next heartbeat waits for the full interval", sum("heartbeat dev 0" in x for x in logs) == 2)
ok("job starts, no training yet: pad to floor first", at_floor(b.used()) and any("no training" in x for x in logs))
b.training[0] = 9000
p.step()
ok("training starts: pad to 55GB", filled(b.used()))
b.training[0] = 500
p.step()
ok("training gone: do not release; memory stays at or above floor", b.live[0] == 45 * 1024 and b.used() >= 42000)
b.training[0] = 0
p._release(0, "test")
p.step()
ok("trained before, nothing now: pad back to floor at once (not target)", at_floor(b.used()))

def tick(seconds, *, training=None, start=False):
    """Advance simulated time, optionally notifying the pad that a training job is starting."""
    global now
    if start:
        os.utime(base + ".start", (now + 5,) * 2)
    now += seconds
    if training is not None:
        b.training[0] = training
    p.step()


now = 1000.0
with patch.object(G.time, "monotonic", lambda: now):
    b, p, logs = pad_of(FakeBackend(training=0), settle=100)
    p.changed[0] = now
    b.training[0] = 5000
    p.step()
    ok("training just started: pad to floor at once, not target", at_floor(b.used()))
    lv = b.live[0]
    tick(60, training=20000)
    ok("memory still growing after 60 seconds: add no more", b.live[0] == lv and "waiting for it to settle" in p._decide(0, b.used(), 81920, False, now)[0])
    tick(60, training=20500)
    ok("another 60 seconds, change < 1GiB but only 60 seconds since the last big change: add no more", b.live[0] == lv)
    tick(50)
    ok("stable for 110 seconds: training memory is already above 55GB; add no more", b.used() >= 55000 and b.live[0] == lv)
    tick(10, training=22500)
    ok("training grows another 2GB (below high): neither release nor add", b.live[0] == lv)
    tick(200, training=3000)
    ok("a training ended and memory dropped: pad back to floor at once, do not wait to settle", b.used() >= 42000)
    tick(10)
    ok("after waiting to settle, not yet at 55GB", not filled(b.used()))
    tick(110)
    ok("stable for 120 seconds: pad to 55GB", filled(b.used()))

    with tempfile.TemporaryDirectory() as d:
        base = os.path.join(d, "pad")
        b, p, logs = pad_of(base=base, settle=100)
        now = 1000.0
        p.changed[0], p.train_ref[0] = 0, 9000
        p.step()
        ok("stable training: pad to 55GB", filled(b.used()))
        ok("<base>.mib holds the pad size", open(base + ".mib").read().strip() == str(45 * 1024))
        ok("no new-training signal yet: no <base>.ready", not os.path.exists(base + ".ready"))
        open(base + ".start", "w").close()
        with patch.object(b, "mem", side_effect=RuntimeError("no reading")):
            tick(10, start=True)
        ok("a failed memory query does not publish ready or consume the request",
           filled(b.used()) and not os.path.exists(base + ".ready"))
        with patch.object(b, "empty_cache", side_effect=RuntimeError("cache busy")):
            p.step()
        ok("a failed release does not publish ready either", not os.path.exists(base + ".ready"))
        old_token = p.seen_start
        ready_write = G.C.atomic_write

        def unavailable(path, *a, **kw):
            if path.endswith(".ready"):
                raise OSError("fixture: receipt temporarily unwritable")
            return ready_write(path, *a, **kw)

        before_retry = b.live[0]
        with patch.object(G.C, "atomic_write", side_effect=unavailable):
            p.step()
        ok("a failed ready publication retains the request for the next poll without refilling",
           p.seen_start == old_token and not os.path.exists(base + ".ready") and b.live[0] <= before_retry)
        p.step()
        ok("new-training signal: drop to floor (42GB) only, not below", at_floor(b.used()) and any("new training starting" in x for x in logs))
        ok("writes <base>.ready after making room", open(base + ".ready").read().strip() == str(now - 5))
        ok("leaves about 39GB for the new training", 81920 - b.used() >= 38000)
        lv = b.live[0]
        tick(50, training=18000)
        ok("new training started but not stable: add nothing", b.live[0] == lv)
        tick(110)
        ok("new training stable: pad to 55GB", filled(b.used()))
        tick(10, start=True)
        ok("7b second signal: drop to floor", at_floor(b.used()))
        tick(300)
        ok("7b training memory did not grow (new training not up): past settle, still not padded to target", at_floor(b.used()) and "waiting for the new training" in p._decide(0, b.used(), 81920, False, now)[0])
        tick(300, training=30000)
        ok("7b new training started: wait for it to settle", not filled(b.used()) and b.used() >= 42000)
        tick(110)
        ok("7b padded after it settles", filled(b.used()))
        tick(10, start=True)
        tick(950)
        ok("7b waited start_hold (900 seconds) and the new training did not start: pad as usual", filled(b.used()))
        tick(10, start=True)
        tick(10, training=1000)
        ok("7c old training ended, new one not up: memory stays at or above floor", b.used() >= 42000)
        tick(60, training=20000)
        ok("7c new training grows: release what is above high or keep it, never below floor", 42000 <= b.used() <= 62000)
        tick(110)
        ok("7c new training after the old one ended: after settling, above 55GB and below high", 55000 <= b.used() <= 62000)
        b.training[0] = 50000
        p._release(0, "test")
        os.remove(base + ".ready")
        tick(200)
        tick(10, start=True)
        ok("7d signal when training alone is above floor: nothing to release, still writes ready", os.path.exists(base + ".ready") and b.live[0] == 0)
        # links planted at the handshake names are never followed: the pad's temp names, and a .start link (not a signal)
        victim = os.path.join(d, "victim")
        open(victim, "w").write("keep")
        os.utime(victim, (now + 100, now + 100))
        for x in (".mib", ".ready"):
            os.symlink(victim, f"{base}{x}.{os.getpid()}.tmp")
        os.remove(base + ".start")
        os.symlink(victim, base + ".start")
        lv, seen = b.live[0], p.seen_start
        tick(10)
        p._write_ready(p.seen_start)
        ok("links planted at the pad's temp names and at .start: not followed (the file they point at unchanged, the pad's files written "
           "afresh, a .start link is no signal)", open(victim).read() == "keep" and p.seen_start == seen and b.live[0] == lv
           and not os.path.lexists(f"{base}.mib.{os.getpid()}.tmp") and os.path.isfile(base + ".mib") and not os.path.islink(base + ".mib"))

# Older training can grow before the request, without counting as a new job.
with tempfile.TemporaryDirectory() as d, patch.object(G.time, "monotonic", lambda: now):
    base = os.path.join(d, "pad")
    now = 10_000.0
    b, p, _ = pad_of(base=base, settle=100)
    p.changed[0], p.train_ref[0] = 0, 9000
    p.step()
    open(base + ".start", "w").close()
    tick(10, training=12000, start=True)
    low = b.live[0]
    tick(200)
    ok("pre-request growth in the old training does not end the new job's wait window",
       p.wait_new[0][0] == 12000 and b.live[0] == low)
    tick(100, training=16000)
    tick(110)
    ok("growth after confirmation and settling allows the pad to refill", filled(b.used()))

for fallback in (False, True):
    b, p, _ = pad_of(FakeBackend(fallback=fallback), step=True, target_mib=55000, high_mib=55000)
    stable_live, old_calls = b.live[0], b.empty_calls
    for _ in range(4):
        p.step()
    ok("target equal to high remains stable despite whole chunks and fallback margin",
       b.live[0] == stable_live and b.empty_calls == old_calls and 55000 - 1024 < b.used() <= 55000)

b, p, _ = pad_of(FakeBackend(fallback=True), step=True)
ok("mem_get_info fallback adds 1500MiB to the target", filled(b.used(), 56500))

b, p, logs = pad_of(FakeBackend(total=32000), step=True)
ok("total memory <60GB: no padding", b.live[0] == 0 and any("not padding" in x for x in logs))
ok("the log states the measured total and the threshold, names no GPU model",
   any("total=32000MiB is below min_total=60000MiB" in x for x in logs) and not any("A100" in x or "80GB" in x for x in logs))

b, p, logs = pad_of()
b.fail_alloc = {0}
p.step()
ok("allocation failure raises nothing and holds no memory", b.live[0] == 0 and any("failed to allocate" in x for x in logs))
b.fail_alloc = set()
p.next_try[0] = 0
p.step()
ok("pads once allocation works again", filled(b.used()))

b, p, _ = pad_of(FakeBackend(training=70000), step=True, target_mib=76000, high_mib=79000, min_free_mib=8000)
ok("leaves min_free for training", b.used() <= 81920 - 8000 and b.live[0] > 0)

with tempfile.TemporaryDirectory() as d:
    base = os.path.join(d, "pad")
    b, p, logs = pad_of(base=base, dry_run=True, iterations=1)
    for name in G.proto.GPU_PAD_FILES:
        fixture.write(base + name, "live")
        os.utime(base + name, (123, 123))
    p.run()
    ok("dry-run samples GPU memory without allocating", b.mem_calls == 1 and b.live[0] == 0 and any("dry-run" in x for x in logs))
    ok("dry-run leaves a running pad's handshake files untouched even with a new request",
       all(os.stat(base + name).st_mtime == 123 and open(base + name).read() == "live" for name in G.proto.GPU_PAD_FILES))

b, p, logs = pad_of(parent_pid=fixture.dead_pid())
p.run()
ok("parent gone: exits holding no memory", any("parent or supervisor" in x for x in logs) and b.live[0] == 0)

b = FakeBackend(devices=2)
b.training[0] = 0
b, p, _ = pad_of(b)
p.step()
ok("handles each GPU separately", at_floor(b.used(0)) and filled(b.used(1)))

b, p, _ = pad_of(iterations=2)
p.run()
ok("iterations=2 runs two steps then releases", p._steps == 2 and b.live[0] == 0)

with tempfile.TemporaryDirectory() as t:
    b, p, logs = pad_of(FakeBackend(devices=2), base=os.path.join(t, "stop"), interval=60)
    original_alloc = b.alloc

    def stop_after_first(dev, mib):
        out = original_alloc(dev, mib)
        p.stop_now()
        return out

    with patch.object(b, "alloc", side_effect=stop_after_first) as alloc, patch.object(G.time, "sleep") as pause:
        p.run()
        ok("a stop after the first allocation does not allocate on another GPU or wait the normal interval",
           alloc.call_count == 1 and not pause.called and b.live == {0: 0, 1: 0}, (alloc.call_count, b.live))

with tempfile.TemporaryDirectory() as t:
    base = os.path.join(t, "pad")
    b, p, logs = pad_of(FakeBackend(devices=2), step=True, base=base)
    p.stop_now()
    original_clear = b.empty_cache

    def clear_other(dev):
        if dev == 0:
            raise RuntimeError("fixture release failed")
        original_clear(dev)

    with patch.object(b, "mem", side_effect=RuntimeError("should not probe on exit")) as probe, patch.object(b, "empty_cache", side_effect=clear_other):
        p.run()
    with open(base + ".mib") as f:
        ok("full shutdown skips GPU reads, cleans other devices and never reports a false zero", not probe.called
           and int(f.read()) == b.cache[0] > 0 and b.pad_mib(1) == 0 and any("cleanup could not confirm" in x for x in logs))

ok("no CUDA_VISIBLE_DEVICES with several GPUs is refused", not G.visible_devices_ok(None, 2) and not G.visible_devices_ok("", 2))
ok("CUDA_VISIBLE_DEVICES set, or one GPU, is allowed", G.visible_devices_ok("0", 2) and G.visible_devices_ok(None, 1))


def rejected(**env):
    with patch.dict(os.environ, env), contextlib.redirect_stderr(io.StringIO()):
        try:
            G.parse_args([])
        except SystemExit:
            return True
        return False


ok("no three thresholds (machine table gpu_pad or env vars): argument error", rejected())
os.environ.update(TASKQ_GPU_PAD_FLOOR_MIB="42000", TASKQ_GPU_PAD_TARGET_MIB="55000", TASKQ_GPU_PAD_HIGH_MIB="62000")
a = G.parse_args([])
ok("thresholds from env vars; settle 120 s, start_hold 900 s, 10 s rounds, below 2000MiB counts as no training",
   (a.floor_mib, a.target_mib, a.high_mib) == (42000, 55000, 62000)
   and a.settle == 120 and a.start_hold == 900 and a.interval == 10 and a.min_train_mib == 2000)
os.environ["SLURM_JOB_ID"] = "4242"
os.environ.pop("TASKQ_GPU_PAD_BASE", None)
ok("default base is <job id> in this account's private dir (proto.gpu_pad_base)",
   G.parse_args([]).base == G.proto.gpu_pad_base("4242", os.getuid()) == f"{G.proto.GPU_PAD_DIR}{os.getuid()}/4242")

# the private dir: made 0700 by the pad; a link or another account's dir there means no pad (it would hold memory with no handshake)
_dir = G.proto.GPU_PAD_DIR
G.proto.GPU_PAD_DIR = os.path.join(fixture.tmpdir(), "padd_")
pd = G.proto.GPU_PAD_DIR + str(os.getuid())
os.symlink(fixture.tmpdir(), pd)
buf = io.StringIO()
with contextlib.redirect_stdout(buf), patch.object(G, "TorchBackend", return_value=FakeBackend()), patch.object(G.signal, "signal"):
    rc = G.main(["--dry-run", "--iterations", "1", "--interval", "0"])
os.unlink(pd)
ok("private dir replaced by a link: the pad does not start (exit 1, says why)", rc == 1 and "not a private dir of this account" in buf.getvalue())
with contextlib.redirect_stdout(io.StringIO()), patch.object(G, "TorchBackend", return_value=FakeBackend()), patch.object(G.signal, "signal"):
    rc = G.main(["--dry-run", "--iterations", "1", "--interval", "0"])
ok("dry-run with a fresh private directory creates no handshake files", rc == 0 and not os.listdir(pd))
ok("private dir: made 0700 by the pad", os.path.isdir(pd) and not os.path.islink(pd) and os.stat(pd).st_mode & 0o777 == 0o700)
G.proto.GPU_PAD_DIR = _dir

with tempfile.TemporaryDirectory() as d:
    b = FakeBackend(devices=2)
    attempts = []

    def broken_report(path, *args, **kw):
        attempts.append((path, b.pad_mib(0), b.pad_mib(1)))
        raise OSError("fixture: cannot publish pad memory")

    with contextlib.redirect_stdout(io.StringIO()), patch.object(G, "TorchBackend", return_value=b), patch.object(G.signal, "signal"), \
            patch.object(G.C, "atomic_write", side_effect=broken_report), patch.dict(os.environ, CUDA_VISIBLE_DEVICES="0,1"):
        base = os.path.join(d, "pad")
        rc = G.main(["--base", base, "--iterations", "2", "--interval", "0"])
    ok("a failed memory report releases both GPUs and exits for supervisor retry",
       rc == 1 and len(attempts) == 2 and min(attempts[0][1:]) > 0 and attempts[-1] == (base + ".mib", 0, 0), attempts)
os.environ["TASKQ_GPU_PAD_FLOOR_MIB"] = "43000"
f_new = G.parse_args([]).floor_mib
os.environ["TASKQ_GPU_PAD_FLOOR_MIB"] = "42000"
ok("TASKQ_GPU_PAD_FLOOR_MIB changes the threshold", f_new == 43000)

ok("target > high is rejected", rejected(TASKQ_GPU_PAD_TARGET_MIB="70000", TASKQ_GPU_PAD_HIGH_MIB="60000"))
ok("floor > target is rejected", rejected(TASKQ_GPU_PAD_FLOOR_MIB="56000"))
ok("a threshold that is not a number is rejected", rejected(TASKQ_GPU_PAD_HIGH_MIB="x"))

b, p, _ = pad_of(step=True)
p._release(0, "test")
ok("after releasing to 0 only training remains (cache cleared too)", b.used() == 9000 and b.cache[0] == 0 and not p.chunks[0])
b, p, _ = pad_of(step=True)
b.training[0] = 34000
calls, empties = b.mem_calls, b.empty_calls
p.step()
calls, empties = b.mem_calls - calls, b.empty_calls - empties
ok("above high: release just enough chunks (down to 59952, at most one chunk over)", 59952 - 1024 < b.used() <= 59952)
ok("above high: one memory read and one empty_cache", calls == 1 and empties == 1)

b = FakeBackend(devices=2)
b.fail_alloc = {0}
b, p, logs = pad_of(b)
p.step()
ok("allocation failure on dev 0 does not affect dev 1", b.live[0] == 0 and filled(b.used(1)))
ok("heartbeats written for both GPUs", any("heartbeat dev 0" in x for x in logs) and any("heartbeat dev 1" in x for x in logs))

fixture.finish()

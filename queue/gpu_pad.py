#!/usr/bin/env python3
"""GPU pad: reserve GPU memory for this Slurm GPU job so other jobs see the GPU as occupied; it does not train.

    python3 gpu_pad.py          thresholds from TASKQ_GPU_PAD_FLOOR_MIB / TARGET_MIB / HIGH_MIB (gpu_pad_start.sh sets them)
"""
import argparse
import os
import signal
import stat
import subprocess
import sys
import time
from contextlib import suppress
from dataclasses import dataclass

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common as C  # noqa: E402
import proto  # noqa: E402

MIB_F, READY_F, START_F = proto.GPU_PAD_FILES  # handshake files with the worker: <base>.mib, .ready, .start (written and read without following a link)

MIB = 1024 * 1024
STABLE_TOL_MIB = 1024
FALLBACK_TARGET_MARGIN_MIB = 1500


def env_int(name):
    try:
        return int(os.environ.get(name, ""))
    except ValueError:
        return None


def private_base():
    """The handshake prefix in this account's private dir (proto.gpu_pad_base)."""
    return proto.gpu_pad_base(os.environ.get("SLURM_JOB_ID", "nojob"), os.getuid())


def default_base():
    return os.environ.get("TASKQ_GPU_PAD_BASE") or private_base()


@dataclass
class Config:
    floor_mib: int
    target_mib: int
    high_mib: int
    chunk_mib: int = 1024
    interval: float = 10.0
    settle: float = 120.0
    start_hold: float = 900.0
    min_free_mib: int = 8000
    min_total_mib: int = 60000
    release_hysteresis_mib: int = 2048
    min_train_mib: int = 2000
    base: str = ""
    parent_pid: int | None = None
    supervisor_pid: int | None = None
    dry_run: bool = False
    iterations: int = 0
    device: int | None = None


class TorchBackend:

    def __init__(self, device=None):
        import torch
        if not torch.cuda.is_available():
            raise RuntimeError("CUDA is not available")
        self.torch = torch
        self.device = device

    def device_count(self):
        return self.torch.cuda.device_count()

    def device_ids(self):
        if self.device is not None:
            return [self.device]
        return list(range(self.device_count()))

    def uuid(self, dev):
        u = str(self.torch.cuda.get_device_properties(dev).uuid)
        return u if u.startswith("GPU-") else "GPU-" + u

    def nvidia(self, dev, *args):
        cmd = ["nvidia-smi", "-i", self.uuid(dev), *args]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if r.returncode != 0:
            raise RuntimeError((r.stderr or r.stdout).strip() or f"nvidia-smi exit code {r.returncode}")
        return r.stdout.strip()

    def mem(self, dev):
        try:
            out = self.nvidia(dev, "--query-gpu=memory.used,memory.total", "--format=csv,noheader,nounits")
            used, total = [int(x.strip()) for x in out.splitlines()[0].split(",")]
            return used, total, False
        except Exception:
            free, total = self.torch.cuda.mem_get_info(dev)
            return int((total - free) // MIB), int(total // MIB), True

    def pad_mib(self, dev):
        return int(self.torch.cuda.memory_reserved(dev) // MIB)

    def alloc(self, dev, mib):
        return self.torch.zeros(int(mib) * MIB, dtype=self.torch.uint8, device=dev)

    def empty_cache(self, dev):
        with self.torch.cuda.device(dev):
            self.torch.cuda.empty_cache()


def visible_devices_ok(cuda_visible, count):
    return bool(cuda_visible) or count <= 1


class Pad:
    def __init__(self, backend, cfg):
        self.b = backend
        self.c = cfg
        self.base = None if cfg.dry_run else cfg.base
        self.chunks = {d: [] for d in backend.device_ids()}
        self.devices = list(self.chunks)
        self.next_try = {d: 0.0 for d in self.devices}
        self.train_ref = {d: 0 for d in self.devices}
        self.changed = dict.fromkeys(self.devices, time.monotonic())
        self.seen_start = self._start_mtime()
        self.wait_new = {}
        self.stopped = False
        self._steps = 0
        self.initial_ppid = os.getppid()

    def _start_mtime(self):
        """mtime of <base>.start when it is a regular file of this account (a link or another account's file counts as absent)."""
        try:
            st = os.lstat(self.base + START_F) if self.base else None
        except OSError:
            return 0.0
        return st.st_mtime if st and stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() else 0.0

    def _write_mib(self):
        # A stale report tells workers this pad is gone. Propagate errors to
        # run() so it releases the memory before the supervisor retries.
        if self.base:
            C.atomic_write(self.base + MIB_F, f"{sum(self.b.pad_mib(d) for d in self.devices)}\n", mode=0o600)

    def _write_ready(self, request):
        try:
            C.atomic_write(self.base + READY_F, f"{request}\n", mode=0o600)
            return True
        except OSError:
            return False

    def stop_now(self, *_):
        self.stopped = True

    def parent_gone(self):
        for pid in (self.c.parent_pid, self.c.supervisor_pid):
            if pid is None:
                continue
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            except PermissionError:
                pass
        if self.initial_ppid != 1 and os.getppid() != self.initial_ppid:
            return True
        return False

    def _step_dev(self, dev, now):
        try:
            used, total, fallback = self.b.mem(dev)
        except Exception:
            return
        if total < self.c.min_total_mib:
            return
        train = max(0, used - self.b.pad_mib(dev))
        if abs(train - self.train_ref[dev]) > STABLE_TOL_MIB:
            self.train_ref[dev], self.changed[dev] = train, now
        if dev in self.wait_new:
            self.wait_new[dev] = (min(self.wait_new[dev][0], train), self.wait_new[dev][1])
        margin = FALLBACK_TARGET_MARGIN_MIB if fallback else 0
        floor, target = self.c.floor_mib + margin, self.c.target_mib + margin
        if train < self.c.min_train_mib:
            if used < floor:
                self._allocate(dev, floor, used, total)
            return
        waiting = False
        if dev in self.wait_new:
            before, t0 = self.wait_new[dev]
            if train >= before + self.c.min_train_mib or now - t0 >= self.c.start_hold:
                del self.wait_new[dev]
            else:
                waiting = True
        if used > self.c.high_mib:
            excess = used - self.c.high_mib + self.c.release_hysteresis_mib
            self._release(dev, excess)
            return
        if used < floor:
            used = self._allocate(dev, floor, used, total)
        if not waiting and now - self.changed[dev] >= self.c.settle and used < target:
            self._allocate(dev, target, used, total)

    def _allocate(self, dev, target, used, total):
        if self.c.dry_run:
            print(f"dry-run dev {dev}: used={used} target={target}, would add {target - used}MiB")
            return used
        while used < target and not self.stopped:
            if time.monotonic() < self.next_try[dev]:
                return used
            mib = self.c.chunk_mib
            if used + mib > self.c.high_mib:
                return used  # Prefer one chunk below target/floor over an immediate release cycle.
            if total - used - mib < self.c.min_free_mib:
                return used
            try:
                self.chunks[dev].append(self.b.alloc(dev, mib))
            except Exception:
                self.next_try[dev] = time.monotonic() + 60
                return used
            used += mib
        return used

    def _release(self, dev, excess=None, *, keep_floor=False):
        """Omit excess to drop all reservations on exit."""
        chunks, size = self.chunks[dev], self.c.chunk_mib
        n = len(chunks)
        if excess is not None:
            # Round down for the floor, up to get below the high watermark.
            count = excess // size if keep_floor else (excess + size - 1) // size
            n = min(n, max(0, count))
        if n:
            del chunks[-n:]
        if n or (excess is None and self.b.pad_mib(dev)):
            self.b.empty_cache(dev)

    def step(self):
        if self.parent_gone():
            return False
        now = time.monotonic()
        st = self._start_mtime()
        if st > self.seen_start:
            ready = True
            baseline = {}
            for dev in self.devices:
                if self.stopped:
                    return False
                try:
                    used = self.b.mem(dev)[0]
                    floor = self.c.floor_mib
                    self._release(dev, used - floor, keep_floor=True)
                    # A backend may have kept freed chunks in its allocator.
                    # Confirm the actual usage, including leftovers from a
                    # previous failed release, before acknowledging the start.
                    if self.b.pad_mib(dev) > len(self.chunks[dev]) * self.c.chunk_mib:
                        self.b.empty_cache(dev)
                    after = self.b.mem(dev)[0]
                    pad = self.b.pad_mib(dev)
                    if pad and (not self.chunks[dev] or after - floor >= self.c.chunk_mib):
                        ready = False
                    baseline[dev] = max(0, after - pad)
                except Exception:
                    ready = False
            if not ready or not self._write_ready(st):
                self._write_mib()
                return True  # The worker has no receipt yet; retry this request without refilling.
            now = time.monotonic()
            for dev, train in baseline.items():
                self.wait_new[dev] = (train, now)
                self.changed[dev] = now
            self.seen_start = st
        for dev in self.devices:
            if self.stopped:
                return False
            self._step_dev(dev, now)
        self._write_mib()
        return True

    def run(self):
        try:
            while not self.stopped:
                if not self.step():
                    break
                self._steps += 1
                if self.c.iterations and self._steps >= self.c.iterations:
                    break
                end = time.monotonic() + self.c.interval
                while not self.stopped and (left := end - time.monotonic()) > 0:
                    time.sleep(min(left, 0.25))
        except KeyboardInterrupt:
            pass
        finally:
            for dev in self.devices:
                with suppress(Exception):
                    self._release(dev)
            with suppress(Exception):
                self._write_mib()


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="GPU fill's memory pad for a Slurm GPU job (holds GPU memory only, does not train); the three thresholds come from "
                                            "TASKQ_GPU_PAD_FLOOR_MIB / TARGET_MIB / HIGH_MIB (the machine table's gpu_fill)")
    p.add_argument("--chunk-mib", type=int, default=Config.chunk_mib)
    p.add_argument("--interval", type=float, default=Config.interval)
    p.add_argument("--settle", type=float, default=Config.settle)
    p.add_argument("--start-hold", type=float, default=Config.start_hold)
    p.add_argument("--min-free-mib", type=int, default=Config.min_free_mib)
    p.add_argument("--min-total-mib", type=int, default=Config.min_total_mib)
    p.add_argument("--release-hysteresis-mib", type=int, default=Config.release_hysteresis_mib)
    p.add_argument("--min-train-mib", type=int, default=Config.min_train_mib)
    p.add_argument("--base", default=default_base())
    p.add_argument("--parent-pid", type=int, default=None)
    p.add_argument("--supervisor-pid", type=int, default=None)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--iterations", type=int, default=0)
    p.add_argument("--device", type=int, default=None)
    a = p.parse_args(argv)
    if not a.base:
        p.error("empty GPU pad handshake path")
    a.floor_mib, a.target_mib, a.high_mib = (env_int(k) for k in ("TASKQ_GPU_PAD_FLOOR_MIB", "TASKQ_GPU_PAD_TARGET_MIB", "TASKQ_GPU_PAD_HIGH_MIB"))
    if None in (a.floor_mib, a.target_mib, a.high_mib):
        p.error("set TASKQ_GPU_PAD_FLOOR_MIB, TARGET_MIB and HIGH_MIB (the machine table's gpu_fill)")
    if not 0 < a.floor_mib <= a.target_mib <= a.high_mib:
        p.error("require 0 < floor <= target <= high")
    if a.chunk_mib <= 0 or a.interval < 0:
        p.error("chunk-mib must be > 0 and interval >= 0")
    return a


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    a = parse_args(argv)
    if a.dry_run:
        print("dry-run: read GPU memory only, do not allocate")
    d = os.path.dirname(a.base)
    if a.base == private_base() and not C.private_dir(d):
        print(f"{d} (the handshake with the worker) is not a private dir of this account (another account made it, or it is a link); not padding")
        return 1
    try:
        backend = TorchBackend(device=a.device)
    except Exception as e:
        print(f"failed to initialize GPU: {e}")
        return 1
    if backend.device_count() <= 0:
        print("no visible GPU")
        return 1
    if not visible_devices_ok(os.environ.get("CUDA_VISIBLE_DEVICES"), backend.device_count()):
        print("no CUDA_VISIBLE_DEVICES but several GPUs visible; refusing to run (might touch someone else's GPU)")
        return 1
    if a.device is not None and a.device >= backend.device_count():
        print(f"--device {a.device} is beyond the {backend.device_count()} visible GPUs")
        return 1
    pad = Pad(backend, Config(**vars(a)))
    signal.signal(signal.SIGTERM, pad.stop_now)
    signal.signal(signal.SIGINT, pad.stop_now)
    try:
        pad.run()
    except OSError as e:
        print(f"GPU pad stopped after I/O error ({e})")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

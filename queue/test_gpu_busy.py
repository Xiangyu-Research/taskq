#!/usr/bin/env python3
"""Idle GPU matrix multiplication (gpu_busy.py and consumers/gpu_busy.py) with a fake torch module."""
import os
import signal
import subprocess
import sys
import time
import weakref
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from testdata import fixture

fixture.use()
from gpu_busy import make_matrices  # noqa: E402
from consumers import gpu_busy  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "gpu_busy.py")
ok = fixture.ok
root = Path(fixture.tmpdir())
fake = root / "fake"
fake.mkdir()
(fake / "torch.py").write_text("""import os
import time


def _note(text):
    path = os.environ.get("FAKE_TORCH_LOG")
    if path:
        with open(path, "a") as f:
            f.write(text + "\\n")


class _Cuda:
    @staticmethod
    def is_available():
        return os.environ.get("FAKE_NO_CUDA") != "1"

    @staticmethod
    def device_count():
        return int(os.environ.get("FAKE_CUDA_COUNT", "1"))

    @staticmethod
    def synchronize(device):
        pass


cuda = _Cuda()
float32 = "float32"


def randn(shape, device=None, dtype=None):
    _note(f"randn {device} {shape[0]}")
    return (device, tuple(shape))


def empty(shape, device=None, dtype=None):
    return ("out", device, tuple(shape))


def mm(a, b, out=None):
    _note(f"mm {a[0]} {a[1][0]}")
    time.sleep(0.005)
    return out
""")
bad = root / "nofake"
bad.mkdir()
(bad / "torch.py").write_text('raise ImportError("fixture: no torch")\n')


def env_for(extra=None, path=fake, **kw):
    env = {k: v for k, v in os.environ.items() if k not in ("CUDA_VISIBLE_DEVICES", "SLURM_JOB_ID", "SLURM_STEP_ID")}
    env.update(PYTHONPATH=str(path), CUDA_VISIBLE_DEVICES="0")
    env.update(extra or {})
    env.update(kw)
    return env


def manager_env(extra=None, path=fake):
    base = {"PYTHONPATH": str(path), "CUDA_VISIBLE_DEVICES": "0", "SLURM_JOB_ID": "900900",
            "SLURM_STEP_ID": "", "FAKE_TORCH_LOG": str(root / "torch.log")}
    base.update(extra or {})
    return patch.dict(os.environ, base)


def until(fn, timeout=8):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if fn():
            return True
        time.sleep(0.02)
    return fn()


log = root / "torch.log"


class LimitedMemory:
    float32 = "float32"

    def randn(self, shape, **kwargs):
        if shape[0] == 512:
            if hasattr(self, "large"):
                raise RuntimeError("out of memory")
            tensor = Mock()
            self.large = weakref.ref(tensor)
            return tensor
        assert self.large() is None
        return shape

    empty = randn


ok("an OOM releases partially allocated matrices before retrying at half size",
   make_matrices(LimitedMemory(), 0, 512) == ((256, 256),) * 3)

p = subprocess.run([sys.executable, SCRIPT, "--parent-pid", str(os.getpid())], env=env_for(path=bad), capture_output=True, text=True, timeout=10)
ok("without torch the helper exits 2 and says why", p.returncode == 2 and "unavailable" in p.stderr and "torch" in p.stderr, p.stderr)

p = subprocess.run([sys.executable, SCRIPT, "--parent-pid", str(os.getpid())], env=env_for(FAKE_CUDA_COUNT="2", CUDA_VISIBLE_DEVICES=""),
                   capture_output=True, text=True, timeout=10)
ok("several visible GPUs without CUDA_VISIBLE_DEVICES are refused", p.returncode == 2 and "CUDA_VISIBLE_DEVICES" in p.stderr, p.stderr)

p = subprocess.run([sys.executable, SCRIPT, "--parent-pid", str(os.getpid())], env=env_for(FAKE_NO_CUDA="1", CUDA_VISIBLE_DEVICES="0"),
                   capture_output=True, text=True, timeout=10)
ok("CUDA unavailable exits 2", p.returncode == 2 and "CUDA is not available" in p.stderr, p.stderr)

log.unlink(missing_ok=True)
proc = subprocess.Popen([sys.executable, SCRIPT, "--parent-pid", str(os.getpid()), "--size", "512"],
                        env=env_for({"CUDA_VISIBLE_DEVICES": "0,1", "FAKE_CUDA_COUNT": "2", "FAKE_TORCH_LOG": str(log)}),
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
ok("the helper multiplies matrices on every visible GPU",
   until(lambda: log.exists() and all(f"mm {d} 512" in log.read_text() for d in (0, 1))))
proc.send_signal(signal.SIGTERM)
rc = proc.wait(timeout=15)
ok("SIGTERM stops the matrix multiplication loop promptly", rc == 0)

log.unlink(missing_ok=True)
proc = subprocess.Popen([sys.executable, SCRIPT, "--parent-pid", str(fixture.dead_pid()), "--size", "512"],
                        env=env_for({"FAKE_TORCH_LOG": str(log)}), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
ok("the helper exits without allocating GPU memory if its parent is already gone",
   proc.wait(timeout=15) == 0 and not log.exists())

log.unlink(missing_ok=True)
holder = root / "holder.py"
holder.write_text("""import os, subprocess, sys, time
p = subprocess.Popen([sys.executable, sys.argv[1], "--parent-pid", str(os.getpid()), "--size", "512"])
open(sys.argv[2], "w").write(str(p.pid))
time.sleep(60)
""")
pidfile = root / "child.pid"
h = subprocess.Popen([sys.executable, str(holder), SCRIPT, str(pidfile)],
                     env=env_for({"FAKE_TORCH_LOG": str(log)}), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
assert until(lambda: log.exists() and "mm 0 512" in log.read_text()) and until(pidfile.exists)
child = int(pidfile.read_text())
h.kill()
h.wait()
ok("the helper exits when its parent dies", until(lambda: not Path(f"/proc/{child}").exists(), timeout=10))

w = SimpleNamespace(device="gpu", gpu_fill=True, nvsel=["-i", "0"], say=Mock())
with manager_env():
    ok("a Slurm GPU job with gpu_fill and CUDA_VISIBLE_DEVICES is eligible", gpu_busy.eligible(w))
    with patch.dict(os.environ, SLURM_STEP_ID="1"):
        ok("an srun step is not eligible", not gpu_busy.eligible(w))
    with patch.dict(os.environ, CUDA_VISIBLE_DEVICES=""):
        ok("no CUDA_VISIBLE_DEVICES is not eligible", not gpu_busy.eligible(w))
    with patch.dict(os.environ, SLURM_JOB_ID=""):
        ok("outside a Slurm job is not eligible", not gpu_busy.eligible(w))
    w.device = "cpu"
    ok("a CPU worker is not eligible", not gpu_busy.eligible(w))
    w.device = "gpu"
    w.gpu_fill = False
    ok("without gpu_fill it is not eligible", not gpu_busy.eligible(w))
    w.gpu_fill = True
    w.nvsel = []
    ok("without GPU selection it is not eligible", not gpu_busy.eligible(w))

log.unlink(missing_ok=True)
w = SimpleNamespace(device="gpu", gpu_fill=True, nvsel=["-i", "0"], say=Mock())
with manager_env():
    m = gpu_busy.Manager(w, SCRIPT)
    m.update(True)
    started = until(lambda: log.exists() and "mm 0 " in log.read_text())
    ok("the manager starts the matrix multiplication helper", m.running() and started)
    first = log.read_text().count("randn 0")
    m.update(True)
    time.sleep(0.1)
    ok("a second update does not start another helper", log.read_text().count("randn 0") == first and m.running())
    m.update(False)
    ok("stopping removes the helper", m.proc is None and not m.running() and w.say.call_args_list[-1].args == ("GPU idle work stopped",))
    m.update(False)
    ok("stopping again is silent", len(w.say.call_args_list) == 2)

w = SimpleNamespace(device="gpu", gpu_fill=True, nvsel=["-i", "0"], say=Mock())
with manager_env(path=bad):
    m = gpu_busy.Manager(w, SCRIPT)
    m.update(True)
    ok("a helper without torch is disabled after exit 2", until(lambda: (m.check(), m.unavailable)[1]))
    count = len(w.say.call_args_list)
    m.update(True)
    m.update(False)
    ok("an unavailable helper is reported and not retried", len(w.say.call_args_list) == count and m.proc is None
       and any("unavailable" in call.args[0] for call in w.say.call_args_list))

w = SimpleNamespace(device="gpu", gpu_fill=True, nvsel=["-i", "0"], say=Mock())
with manager_env():
    m = gpu_busy.Manager(w, SCRIPT)
    m.next_try = 100
    with patch.object(gpu_busy.time, "monotonic", return_value=99):
        m.update(True)
    ok("a failed helper waits for its retry interval", m.proc is None)
fixture.finish()

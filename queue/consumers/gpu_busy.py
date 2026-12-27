"""Idle GPU busy work under the gpu_fill switch: matrix multiplication while no task is claimable, stopped before a task starts and on shutdown."""
import os
import subprocess
import sys
import time

import proto


def eligible(w):
    return (w.device == "gpu" and bool(getattr(w, "gpu_fill", False)) and bool(w.nvsel)
            and bool(os.environ.get("SLURM_JOB_ID")) and not os.environ.get("SLURM_STEP_ID")
            and bool(os.environ.get("CUDA_VISIBLE_DEVICES")))


def _text(out, err):
    text = (err or "").strip() or (out or "").strip()
    return text.splitlines()[-1][:300] if text else ""


class Manager:
    def __init__(self, worker, script):
        self.w = worker
        self.script = script
        self.proc = None
        self.unavailable = False
        self.next_try = 0.0

    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def start(self):
        if self.unavailable or self.proc is not None or time.monotonic() < self.next_try:
            return
        cmd = [sys.executable or "python3", self.script, "--parent-pid", str(os.getpid())]
        try:
            self.proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                         text=True, errors="replace")
        except OSError as e:
            self.unavailable = True
            self.w.say(f"GPU idle work unavailable: cannot start it ({type(e).__name__}: {e})")
            return
        self.w.say(f"GPU idle work: multiplying matrices on GPU {os.environ.get('CUDA_VISIBLE_DEVICES', '')} while no task is claimable")

    def check(self):
        p = self.proc
        if p is None or p.poll() is None:
            return
        self.proc = None
        try:
            out, err = p.communicate()
        except (OSError, ValueError):
            out, err = "", ""
        msg = _text(out, err)
        if p.returncode == 2:
            self.unavailable = True
            self.w.say(f"GPU idle work unavailable{': ' + msg if msg else ''}")
        else:
            self.next_try = time.monotonic() + proto.GPU_BUSY_RETRY
            self.w.say(f"GPU idle work ended (exit code {p.returncode}{': ' + msg if msg else ''}); retrying later")

    def stop(self):
        """Only let the worker launch or switch bundles once the helper has exited."""
        p = self.proc
        if p is None:
            return True
        was_running = p.poll() is None
        if was_running:
            try:
                p.terminate()
            except OSError:
                pass
        try:
            out, err = p.communicate(timeout=proto.GPU_BUSY_STOP)
        except subprocess.TimeoutExpired:
            try:
                p.kill()
            except OSError:
                pass
            try:
                out, err = p.communicate(timeout=proto.GPU_BUSY_STOP)
            except subprocess.TimeoutExpired:
                if p.poll() is None:
                    self.w.say("GPU idle work is still running after SIGKILL; waiting for it to exit")
                    return False
                out, err = "", ""
        self.proc = None
        if was_running:
            self.w.say("GPU idle work stopped")
        elif p.returncode == 2:
            msg = _text(out, err)
            self.unavailable = True
            self.w.say(f"GPU idle work unavailable{': ' + msg if msg else ''}")
        return True

    def update(self, active):
        self.check()
        if active:
            if not self.running():
                self.start()
        else:
            self.stop()

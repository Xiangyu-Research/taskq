#!/usr/bin/env python3
"""Matrix multiplication on a Slurm GPU job's visible GPUs while its worker has no claimable task (gpu_fill); exits when signalled or its worker is gone."""
import argparse
import os
import signal
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import proto  # noqa: E402


def visible_devices_ok(cuda_visible, count):
    return bool(cuda_visible) or count <= 1


def parent_gone(pid, started_ppid):
    if started_ppid != pid:
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        pass
    return False


def make_matrices(torch, device, size):
    while True:
        try:
            a = torch.randn((size, size), device=device, dtype=torch.float32)
            b = torch.randn((size, size), device=device, dtype=torch.float32)
            c = torch.empty((size, size), device=device, dtype=torch.float32)
            return a, b, c
        except Exception as e:
            if size < 512 or "out of memory" not in str(e).lower():
                raise
            size //= 2


def multiply(torch, device, a, b, c, stop):
    try:
        while not stop.is_set():
            torch.mm(a, b, out=c)
            torch.cuda.synchronize(device)
    except Exception as e:
        stop.set()
        return f"{type(e).__name__}: {e}"
    return None


def main(argv=None):
    p = argparse.ArgumentParser(description="loop matrix multiplication on visible GPUs until signalled or the parent exits")
    p.add_argument("--parent-pid", type=int, default=None)
    p.add_argument("--size", type=int, default=proto.GPU_BUSY_SIZE)
    a = p.parse_args(argv)
    if a.size < 256:
        p.error("--size must be at least 256")
    try:
        import torch
        if not torch.cuda.is_available():
            print("GPU busy work unavailable: CUDA is not available", file=sys.stderr)
            return 2
        count = torch.cuda.device_count()
    except Exception as e:
        print(f"GPU busy work unavailable: cannot use torch on CUDA ({type(e).__name__}: {e})", file=sys.stderr)
        return 2
    if count <= 0:
        print("GPU busy work unavailable: no visible GPU", file=sys.stderr)
        return 2
    if not visible_devices_ok(os.environ.get("CUDA_VISIBLE_DEVICES"), count):
        print("GPU busy work unavailable: no CUDA_VISIBLE_DEVICES but several GPUs visible; refusing to run", file=sys.stderr)
        return 2
    stop = threading.Event()

    def stopped(*_):
        stop.set()
    signal.signal(signal.SIGTERM, stopped)
    signal.signal(signal.SIGINT, stopped)
    started_ppid = os.getppid()
    problems, threads = [], []
    try:
        for dev in range(count):
            try:
                a_, b_, c_ = make_matrices(torch, dev, a.size)
            except Exception as e:
                print(f"GPU busy work unavailable on GPU {dev} ({type(e).__name__}: {e})", file=sys.stderr)
                stop.set()
                return 2
            def loop(dev=dev, a_=a_, b_=b_, c_=c_):
                problem = multiply(torch, dev, a_, b_, c_, stop)
                if problem:
                    problems.append(problem)
            t = threading.Thread(target=loop, daemon=True)
            t.start()
            threads.append(t)
        while not stop.is_set() and not problems:
            if a.parent_pid is not None and parent_gone(a.parent_pid, started_ppid):
                break
            stop.wait(0.2)
    except KeyboardInterrupt:
        pass
    stop.set()
    for t in threads:
        t.join(timeout=proto.GPU_BUSY_STOP)
    if problems:
        print(f"GPU busy work ended: {problems[0]}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

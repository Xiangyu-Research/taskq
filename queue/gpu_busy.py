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


def make_matrices(torch, device, size):
    while True:
        try:
            # Keep partial allocations off the locals so an OOM frees them before retrying.
            return (torch.randn((size, size), device=device, dtype=torch.float32),
                    torch.randn((size, size), device=device, dtype=torch.float32),
                    torch.empty((size, size), device=device, dtype=torch.float32))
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

    def parent_gone():
        return a.parent_pid is not None and os.getppid() != a.parent_pid

    if parent_gone():
        return 0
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
    interrupted = False

    def stopped(*_):
        # The signal may interrupt Event.wait() while it holds the event lock.
        nonlocal interrupted
        interrupted = True

    signal.signal(signal.SIGTERM, stopped)
    signal.signal(signal.SIGINT, stopped)
    problems, threads = [], []
    try:
        for dev in range(count):
            if interrupted or stop.is_set() or parent_gone():
                break
            try:
                a_, b_, c_ = make_matrices(torch, dev, a.size)
            except Exception as e:
                print(f"GPU busy work unavailable on GPU {dev} ({type(e).__name__}: {e})", file=sys.stderr)
                return 2
            if interrupted or stop.is_set() or parent_gone():
                break

            def loop(dev=dev, a_=a_, b_=b_, c_=c_):
                problem = multiply(torch, dev, a_, b_, c_, stop)
                if problem:
                    problems.append(problem)

            t = threading.Thread(target=loop, daemon=True)
            t.start()
            threads.append(t)
        while not interrupted and not stop.is_set() and not parent_gone():
            stop.wait(0.2)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=proto.GPU_BUSY_STOP)
    if problems:
        print(f"GPU busy work ended: {problems[0]}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

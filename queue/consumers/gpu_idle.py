"""Wait for free GPUs (resident worker, CUDA_VISIBLE_DEVICES: one or more GPUs, by index or UUID): claim only when every one of them
has no one else's processes and others' memory on it is <= 500 MiB; otherwise do not claim and log a line while waiting (when the
state changes, or every 30 minutes). When nvidia-smi cannot tell (missing, failing, timing out, unreadable output) the GPU does not
count as free either."""
import os
import subprocess
import time


def active(w):
    return w.device == "gpu" and not os.environ.get("SLURM_JOB_ID") and bool(os.environ.get("CUDA_VISIBLE_DEVICES"))


def setup(w):
    w.gpu_wait = None  # (state, waiting since, last logged)


def admit(w):
    cvd = os.environ["CUDA_VISIBLE_DEVICES"]
    state, why = probe(cvd)
    if state == "free":
        w.gpu_wait = None
        return None
    now = time.time()
    st, since, said = w.gpu_wait or (None, now, 0)
    if st != state or now - said >= 1800:
        waited = int((now - since) // 60)
        if state == "unknown":
            w.say(f"GPU {cvd} cannot be checked ({why}); not claiming until it can (waited {waited} minutes)")
        else:
            w.say(f"GPU {cvd} busy, waiting for it (waited {waited} minutes)")
        said = now
    w.gpu_wait = (state, since, said)
    return "GPU busy" if state == "busy" else f"GPU cannot be checked ({why})"


def _smi(gpu, *q):
    """nvidia-smi -i gpu's output; None when it cannot tell (missing, timed out, failed)."""
    try:
        r = subprocess.run(["nvidia-smi", "-i", gpu, *q], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 else None


def probe(cvd):
    """Every GPU in cvd (CUDA_VISIBLE_DEVICES: indices or UUIDs, comma separated) → (state, why). state: "free" when on each GPU
    there are no one else's processes and others' memory is <= 500 MiB (our own account's processes do not count); "busy";
    "unknown" when nvidia-smi cannot tell (missing, failed, timed out, unreadable output), why says which."""
    n = 0
    for g in [x.strip() for x in cvd.split(",") if x.strip()]:
        out = _smi(g, "--query-gpu=index,memory.used", "--format=csv,noheader,nounits")
        if out is None:
            return "unknown", f"nvidia-smi failed for GPU {g}"
        a = [x.strip() for x in (out.split("\n") + [""])[0].split(",")]
        if len(a) != 2 or not (a[0].isdigit() and a[1].isdigit()):
            return "unknown", f"nvidia-smi gave {out.strip()[:60]!r} for GPU {g}"
        used = int(a[1])
        apps = _smi(g, "--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits")
        if apps is None:
            return "unknown", f"nvidia-smi failed listing the processes on GPU {g}"
        mine = 0
        for ln in apps.split("\n"):
            b = [x.strip() for x in ln.split(",")]
            if not b[0]:
                continue
            if not b[0].isdigit():
                return "unknown", f"nvidia-smi listed {ln.strip()[:60]!r} on GPU {g}"
            try:
                if os.stat(f"/proc/{b[0]}").st_uid != os.getuid():
                    return "busy", ""
            except OSError:
                return "busy", ""
            mine += int(b[1]) if len(b) > 1 and b[1].isdigit() else 0
        if used - mine > 500:
            return "busy", ""
        n += 1
    return ("free", "") if n else ("unknown", "no GPU in CUDA_VISIBLE_DEVICES")

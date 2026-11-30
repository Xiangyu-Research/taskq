"""Executor types: how a machine with `scheduler` set in the table runs workers. TYPES maps each scheduler value to the module
that implements it: resident (sites/resident.py, workers that stay up) and slurm (sites/slurm.py, worker jobs). The core reaches
a type only through of(name) and get(type). Standard library only: site_ops.py loads it on the executor.

Every type provides the names in INTERFACE (run: fn(command) -> (exit code, output), run on that machine; m: its table entry):
  RESIDENT                     True when its workers are resident, one per workers entry of the table (slots);
                               only such types may write workers
  check(name, m)               -> [problem]: what this type needs in the entry as written (taskq check)
  workers(name, m)             -> [dict(name, id, kind, gpu, cpus, slots, idle, wait)] (mtab.workers; m with defaults)
  status_args(name)            -> {arg: value} the hub adds to site_ops status's args
  read_status(A)               -> raw scheduler state (JSON-able) or None; runs on the executor inside site_ops status (A: its args)
  parse_status(name, raw)      -> {field: value} merged into the remote status (relay.parse_sched; raw is never None); a
                               resident type gives jobs: its workers' runs as queue/jobs.py dicts, named by worker id
  plan(name, rs, run)          -> (subs, why none, {problem id: alert}): workers to start this pass, the only place that decides
                               how many (relay.topup); the alerts are for earlier workers that failed
  describe(sub)                -> one sub in words (taskq plan)
  start(name, subs, run)       -> (messages, {problem id: alert}): start subs (relay.submit)
  env_launch(name, m, minutes) -> command prefix that runs an env build on a CPU there, or None for the local form (nice, no
                               GPUs, minutes limit); a bad entry raises ValueError (envs.runner)
  worker_cmd(name, w)          -> the command that starts worker w, or None (taskq machines show)
  digest_cmd(name)             -> (every seconds, one bash command whose stdout is a stable digest of that machine's scheduler
                               state: no times or progress) the agent's watch runs there in a clean environment (the
                               command sources ~/.bashrc itself when it needs it), or None
A resident type also provides stop_worker(name, run, w) -> (ok, output): stop worker w the way a drain does (relay.deploy).
"""
import importlib
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import cfg  # noqa: E402

BUILTIN = {"resident": "resident", "slurm": "slurm"}  # type -> module in sites/, imported when first used
INTERFACE = ("RESIDENT", "check", "workers", "status_args", "read_status", "parse_status", "plan", "describe", "start",
             "env_launch", "worker_cmd", "digest_cmd")
TYPES = dict(BUILTIN)


def types():
    """{type: module (or its module name until it is used)}."""
    return TYPES


def get(t):
    """The module of type t; None or not registered -> None."""
    v = types().get(t) if t is not None else None
    if isinstance(v, str):
        v = TYPES[t] = importlib.import_module(v)
    return v


def of(name):
    """The type module of machine name (by its scheduler); no scheduler -> None, an unregistered one -> LookupError."""
    t = cfg.mtab().MACHINES[name].get("scheduler")
    if t is not None and t not in types():
        raise LookupError(f"{name}: scheduler {t!r} is not an executor type ({', '.join(types())})")
    return get(t)


def resident():
    """Types whose workers are resident (RESIDENT)."""
    return [t for t in types() if getattr(get(t), "RESIDENT", False)]

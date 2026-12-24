"""Executor types: how a machine with `scheduler` set in the table runs workers. TYPES maps each scheduler value to the module
that implements it: resident (sites/resident.py, workers that stay up) and slurm (sites/slurm.py, worker jobs). The core reaches
a type only through of(name) and get(type). Standard library only: site_ops.py loads it on the executor.

Every type provides (run: fn(command) -> (exit code, output), run on that machine; m: its table entry):
  RESIDENT                     True when its workers are resident, one per workers entry of the table (slots);
                               only such types may write workers
  check(name, m)               -> [problem]: what this type needs in the entry as written (taskq check)
  workers(name, m)             -> [dict(name, id, kind, gpu, cpus, slots)] (mtab.workers; m with defaults)
  read_status(A)               -> raw scheduler state (JSON-able) or None; runs on the executor inside site_ops status (A: its args)
  parse_status(name, raw)      -> {field: value} merged into the remote status (relay.parse_sched; raw is never None); a
                               resident type gives jobs: its workers' runs as queue/jobs.py dicts, named by worker id
  plan(name, rs, run, *, demand)
                               -> (subs, why none, {problem id: alert}): workers to start this pass (relay.topup). demand is
                               the one match of the executor's authorized rows against its worker templates (refill.Demand),
                               with the workers a drain or pause closes (demand.closed, from the pass's controls including
                               planned drains for a dry run), which every type reads instead of matching tasks or drains itself.
  worker_jobs(name, rs)        -> {worker name: [(job id, allocation end)] per job of that worker that can take work: one that
                               runs, or that plan would start this pass}, None when its jobs cannot be read; job id is what
                               the tasks it claims name as worker, the end what its taskq next gets as TASKQ_ALLOC_END (None no
                               limit, 0 unknown). refill.idle (free slots now, for relay's directed moves) and
                               summary.credible_capacity combine it with the pass's controls (refill.openings) and the tasks held
  describe(sub)                -> one sub in words (taskq plan)
  start(name, subs, run)       -> (messages, {problem id: alert}): start subs (relay.submit); run returns exit code, stdout and stderr separately
  job_ends(name, rs, known, run, now)
                               -> dict(known, ends, running): the worker jobs that ended since the last pass, how, and which
                               tasks they held (known: what the last call returned, kept by the hub; relay.job_fate); a type
                               that has nothing to tell gives no ends
  env_launch(name, m, minutes) -> command prefix that runs an env build on a CPU there, or None for the local form (nice, no
                               GPUs, minutes limit); a bad entry raises ValueError (envs.runner)
  worker_cmd(name, w)          -> the command that starts worker w, or None (taskq machines show)
A resident type also provides stop_worker(name, run, w) -> (ok, output): stop worker w for a drain (relay.push_switches), and
jobs_cmd(name, sub, *args) -> the shell form of queue/jobs.py <sub> on its jobs dir there (relay, monitor/health.py).
A type may provide capacity(name, rs) -> {worker name: dict(gpu_mem=GB, mem=MB)}: hardware its report proves for each worker, a
hard limit that rules a task out at dispatch and worker start (only fixed hardware, never free memory or one node of many), read
from its workers' current usage reports (refill.reports) and what its cards() -> [dict(index, total MiB)] or None returned inside site_ops status, which every status reading runs whether
or not the hub serves the console; and owns_jobtag(name, tag) -> whether a job tag in the task logs (proto.ENV jobtag)
came from one of machine name's workers (mtab.machine_of_jobtag, for display), and job_usage() -> {job id: dict(left, cpus,
mem_limit, cpu_time, mem_used)} for its running jobs, run on the executor inside site_ops status (seconds, MiB; what cannot be read
is left out), so the console shows what jobs of workers that do not report their own use (older bundles) use.
"""
import importlib
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import cfg  # noqa: E402

TYPES = {t: importlib.import_module(t) for t in ("resident", "slurm")}


def get(t):
    """The module of type t; None or not a type -> None."""
    return TYPES.get(t)


def of(name):
    """The type module of machine name (by its scheduler); no scheduler -> None, an unregistered one -> LookupError."""
    t = cfg.mtab().MACHINES[name].get("scheduler")
    if t is not None and t not in TYPES:
        raise LookupError(f"{name}: scheduler {t!r} is not an executor type ({', '.join(TYPES)})")
    return get(t)

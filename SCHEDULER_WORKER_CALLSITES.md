# Scheduler and worker call sites

Baseline: branch `sched` at `b01f8eb8ba6abfc2dfb518828aa9b80c27cd5cd7`, clean worktree (`/work/taskq-wt/sched`); `main` (`01d8408b`) is an ancestor holding only the first scheduling batch.

Each batch updates its rows: the old entry goes, the kept entry is the only owner of the decision, and the listed callers use it.

| old entry | single kept entry | callers migrated | verification | batch |
|---|---|---|---|---|
| `relay.stranded` pause branch writing `release` for a paused site | none: a paused site's assignments stay put; `stranded` only withdraws unstarted, unschedulable tasks of sites it contacted | `relay.assign` (back-only sites branch removed) | `test_relay.py:test_pause_one_writer` (two sites, real hub queue), `test_stranded` | 1A |
| `relay.hand_back` (hub-only release of a site not contacted) | removed | `relay.run_all` loop over `more.keys() - ctxs.keys()` removed | `test_pause_one_writer`, `test_decision_safety`, `test_paused` | 1A |
| `refill.holders(fresh, stored, paused)` ignoring paused sites | `refill.holders(fresh, stored)` | `relay.prepare_pass` (`held_all`), `intents.py` (withdraw check), `test_refill.py`, `test_relay.py:test_held_by` | `test_held_by`, `test_refill.py`, `test_intents.py` | 1A |
| pause wind-down (stop work, fetch back, then stop contact) | pending | `relay`, `switches`, `consumers/drain.py` | case 2 extended | 1B, 1C |
| `relay.slot_components` deciding whether `ws_waits` runs (`relay.candidates`) | one eligibility pass before capacity | `relay.candidates`, `relay.assign` | `test_relay.py:test_dependency_before_capacity` (pending) | 3 |
| `relay.reserve_pinned`, `relay.movers`, `refill.choose.direct` each calling `Site.fit` / `Site.check` | one read-only trial plus one commit | `relay.assign` | `test_relay.py:test_one_yield_one_source` (pending) | 3 |
| `relay.Ready` (built once in `prepare_pass`) | kept; fed by the single eligibility pass | `relay.prepare_pass` | `test_relay.py` | 3 |
| `taskq.owns` (same-named local worker without token counts as owner) | token-checked identity | `taskq._release`, `cmd_beat`, `cmd_missing`, `cmd_launch_check`, `_edit_leases` | `test_taskq.py` cases D, E (pending) | 2 |
| `taskq._release` / `cmd_beat` / `cmd_missing` | same entries, owner check through the single identity | `consume.Worker`, `bin/taskq worker` | `test_taskq.py`, `test_compat.py` | 2 |
| resource veto with unknown machine facts (`spec`, `common`, `consume`, `gpu_share`) | one resource constraint | `consume.Worker.claim`, `relay` status reading | `test_worker_resources.py` cases 4+B, `test_relay.py:test_status_resources_without_ui` (pending) | 2 |
| `sites/resident.idle_slots` counting a drained live worker as idle | one opening projection (jobs, use, can take now, opens at) | `resident`, `slurm`, `refill.demand` | `sites/test_adapters.py` case 7 (pending) | 4 |
| `summary.forecast` adding a slot for a running task and reading `M.paused` again | `telemetry.worker_opening` result reused | `summary.credible_capacity`, `summary.forecast`, `monitor/telemetry.py` | `monitor/test_summary.py` case 6 (pending) | 4 |
| `consume.Worker.claim` / `start` / `stop_all` / `settle` (`consume.py:816`, `748`, `606`, `1012`) | one Run per claim, one stop path, one settlement | `consume.Worker` loop, `consumers/resident.py`, `consumers/slurm.py`, `jobs.py:555`, `relay.py:1234`, `relay.py:2260` | `test_worker_usage.py` case G (pending) | 5, 6 |
| `consume.Worker.handoff` / `adopt` (`consume.py:865`, `876`, `1232`, `1238`) with unsupported handoff versions | one handoff boundary | `worker_start.sh`, `proto.HANDOFF` | `test_worker_process.py` case F (pending) | 6 |

## Regression cases

A pending check (`fixture.pending`) prints a `SKIP:` line while the old behaviour still reproduces and fails once it no longer does, so the batch that fixes it must turn it into a plain assertion.

| case | test | turned on by |
|---|---|---|
| 1 dependency checked before capacity | `queue/test_relay.py:test_dependency_before_capacity` | 3 |
| 2 pause gives one submission two writers | `queue/test_relay.py:test_pause_one_writer` | 1A (plain assertion) |
| 3 status resources read without the UI proxy | `queue/test_relay.py:test_status_resources_without_ui` | 2 |
| 4, B unknown machine resources still claim a task with explicit needs | `queue/test_worker_resources.py` | 2 |
| 5 one yield offered to two sources | `queue/test_relay.py:test_one_yield_one_source` | 3 |
| 6 forecast reuses a running task's slot | `monitor/test_summary.py` | 4 |
| 7 drained live worker counted idle | `sites/test_adapters.py:idle_slots` | 4 |
| A missing token cannot take | `queue/test_taskq.py` | control, passes |
| C current lease kept by its token | `queue/test_taskq.py` | control, passes |
| D, E missing token edits or drops the current lease | `queue/test_taskq.py` | 2 |
| F unsupported handoff version accepted | `queue/test_worker_process.py` | 6 |
| G admission and busy count disagree | `queue/test_worker_usage.py` | 6 |

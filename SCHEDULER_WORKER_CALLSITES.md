# Scheduler and worker call sites

Baseline: branch `sched` at `b01f8eb8ba6abfc2dfb518828aa9b80c27cd5cd7`, clean worktree (`/work/taskq-wt/sched`); `main` (`01d8408b`) is an ancestor holding only the first scheduling batch.

Each batch updates its rows: the old entry goes, the kept entry is the only owner of the decision, and the listed callers use it. Entries are named by symbol (`module.function`, `Class.method`); a function in parentheses is the caller's enclosing function.

## Pause

Done in 1A: `relay.stranded` no longer writes a `release` for a paused executor; `relay.hand_back`, the actions `relay.assign` added for executors not read, the loop in `relay.run_all` that carried them out, and the `paused` parameter of `refill.holders` are gone (callers `relay.held_all` and `intents._target` migrated). Verified by `queue/test_relay.py:test_pause_one_writer`, `test_stranded`, `test_paused`, `test_held_by` and `queue/test_refill.py`.

Pending for 1B and 1C (stop work, bring results back, then stop contact): every place that reads the pause today, all of which treat it as "do not contact" at once.

| call site | what it does with a pause now | batch |
|---|---|---|
| `switches.Controls.paused`, `switches.paused`, `switches.assignment_block`, `mtab.paused` (`M.paused`) | the single reading of the switch; every row below goes through it | 1B (adds the wind-down state) |
| `relay.run_all` (`s["unread"]`) and `relay.prepare_pass` | a paused executor is never read, assigned or finished this pass | 1B |
| `relay.enforce_drains` (default names) | drains are not pushed to a paused executor | 1B |
| `relay.push_switches` | only reached for executors read or in `s["unread"]`, so never for a paused one | 1B |
| `relay.update_code` | skips switching the bundle on a paused machine | 1C |
| `relay.status_cmd` | shows "site paused" | 1C |
| `relay_remote.unreachable` | returns "paused": no ssh to that machine at all | 1B |
| `relay_remote.store_op` | refuses store operations while the store is paused | 1C |
| `relay_transfer.list_results` | asks the executor for the list instead of reading through the store while the store is paused | 1C |
| `backup.plan` | backups involving a paused machine wait | 1C |
| `health.gather` | a paused machine is marked not ok with the reason | 1C |
| `health.revive_agents` | no agent revival on a paused machine | 1C |
| `health.check`, `health.unseen` | no unreachable, agent, disk, GPU log or boot problems for a paused machine | 1C |
| `summary.forecast` | leaves out workers of paused executors | 1C, then 4 |
| `telemetry.worker_opening` | a pause row closes the worker | 1C, then 4 |
| `summary.build` (`pauses`), `views` (paused line), `cli_json.machine_json`, `show` (switches shown) | display only | 1C |
| `intents._target` (`taskq move`), `intents._step` (stop, rm, move of a task held there) | `_target` reads half-done holders including a paused executor (1A); `_step` edits go through the executor, so they wait while it is not read | 1B |
| `sites/resident.plan`, `resident.idle`, `resident.stop_worker`, `slurm.plan`, `slurm.idle` | never called for a paused executor (it has no context); 1B must reach the stop paths | 1B |
| `consumers/drain.py` | the hard drain used for the wind-down | 1B |

## Other decisions

| old entry | single kept entry | callers migrated | verification | batch |
|---|---|---|---|---|
| `relay.slot_components` deciding whether `ws_waits` runs (`relay.candidates`) | one eligibility pass before capacity | `relay.candidates`, `relay.assign` | case 1 | 3 |
| `relay.reserve_pinned`, `relay.movers`, `refill.choose.direct` each calling `Site.fit` / `Site.check` | one read-only trial plus one commit | `relay.assign` | case 5 | 3 |
| `relay.Ready` (built once in `relay.prepare_pass`) | kept; fed by the single eligibility pass | `relay.prepare_pass` | `test_relay.py` | 3 |
| `taskq.owns` (a same-named local worker without a token counted as owner): deleted | `taskq.owns`, exact holder and token only | `taskq._release`, `taskq.cmd_beat`, `taskq.cmd_missing`, `taskq.cmd_launch_check`, `taskq._edit_leases` (refuses an empty token, exit 3) | cases D, E; `test_taskq.py` lease block (old, missing, empty, wrong and another worker's token) | 2, done |
| `taskq._release` / `taskq.cmd_beat` / `taskq.cmd_missing`: the optional-token path and the unowned skip write in `_release` deleted | same entries, authorization first through `owns` | `consume.Worker` (already always sends its token), `bin/taskq worker`, the tests in `test_taskq.py`, `test_hubq.py`, `test_relay_bundle.py`, `test_compat.py` | `test_taskq.py`, `test_compat.py` (tokenless refused with no side effect) | 2, done |
| `spec.fits` (an unknown figure is not checked): deleted; RAM read once in `consumers/resident.setup` / `consumers/slurm.setup`: deleted; `gpu_share.admit` keeping the old card total after a failed read: deleted; `resident.capacity` reading the console-only `resources` report: replaced | `spec.compare` (shortfall, unproven); RAM read at each `consume.Worker.claim` from the allocation (`mem_alloc`) through `common.memory_limit_mb`; card totals from `sites/resident.cards` run by `site_ops.cards` in every status | `taskq.cmd_next` (new refusal code `unproven`), `refill.worker_fit`, `resident.capacity`, `site_ops.op_status`, `relay` site record (`cards`), `intents._target` through the stored site | cases 3, 4 and B | 2, done |
| `resident.idle` counting a drained live worker as idle | one opening projection (jobs, use, can take now, opens at) | `resident`, `slurm`, `refill.demand` | case 7 | 4 |
| `summary.forecast` adding a slot for a running task and reading `M.paused` again | `telemetry.worker_opening` result reused | `summary.credible_capacity`, `summary.forecast`, `telemetry.worker_opening` | case 6 | 4 |
| `consume.Worker.claim`, `Worker.start`, `Worker.stop_all` (called by `Worker.shutdown`), `Worker.settle` (called by `Worker.close_run`) | one Run per claim, one stop path, one settlement | the `consume.Worker` loop, `consumers/resident.py`, `consumers/slurm.py` | case G | 5, 6 |
| `consume.Worker.handoff` (called by `Worker.switch`, `consume.selftest`) / `Worker.adopt` (called by `Worker.__init__`, `consume.selftest`) accepting unsupported handoff versions | one handoff boundary | `worker_start.sh`, `proto.HANDOFF` | case F | 6 |

`jobs.stop_all` (hub jobs, called by `relay.execute` and `relay._jobs`) is a different function from `Worker.stop_all` and is not part of these rows.

## Regression cases

A pending check (`fixture.pending(batch, what, got, old, fixed)`) compares the observed value with the baseline's wrong value: while it is unchanged it prints a `SKIP:` line naming that value; once the fix holds it fails so that the batch replaces it with a plain assertion; any other value fails too, so a new wrong behaviour is not hidden.

| case | test | evidence | turned on by |
|---|---|---|---|
| 1 dependency checked before capacity | `queue/test_relay.py:test_dependency_before_capacity` | simulated site, real frozen plans, forecast | 3 |
| 2 pause gives one submission two writers | `queue/test_relay.py:test_pause_one_writer` | real file queue on the hub, simulated sites (`prepare` and `finish` stubbed): Hub level only | 1A (plain assertion) |
| 2 cross-layer (section 3: hub, executor queue, worker and transfer together) | not written yet | real file queues on both sites | 7 |
| 3 status resources read without the Web proxy | `queue/test_relay.py:test_capacity_without_display` | simulated site report through the real `site_ops.cards` | 2 (plain assertion) |
| 4, B unknown machine resources still claim a task with explicit needs | `queue/test_worker_resources.py` (one fresh queue per scenario: unknown, one unknown, recovery, two card sizes, swapped cards, Slurm allocation, slots, cgroup) | real file queue, real `Worker.can_add` and `Worker.claim` | 2 (plain assertion) |
| 5 one yield offered to two sources | `queue/test_relay.py:test_one_yield_one_source` | simulated sites | 3 |
| 6 forecast reuses a running task's slot | `monitor/test_summary.py` | forecast only | 4 |
| 7 drained live worker counted idle | `sites/test_adapters.py:idle_slots` | simulated site report | 4 |
| A a task needing 64 GB RAM and 48 GB card memory is not claimed with 32 GB and a 24 GB card | `queue/test_taskq.py` | real file queue | control, passes |
| C a release with the previous token leaves the current lease | `queue/test_taskq.py` | real file queue | control, passes |
| D, E a strict beat or a release without a token changes the current lease | `queue/test_taskq.py` | real file queue | 2 (plain assertion) |
| F unsupported handoff version accepted | `queue/test_worker_process.py` | real `Worker` object, no child process | 6 |
| G admission and busy count disagree for a session left after its wrapper | `queue/test_worker_usage.py` | real `Worker` object and usage file | 6 |

No browser case is written yet; the forecast and Web display cases of batch 4 are checked again in a browser at batch 7.

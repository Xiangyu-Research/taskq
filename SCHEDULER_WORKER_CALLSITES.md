# Scheduler and worker call sites

Baseline: branch `sched` at `b01f8eb8ba6abfc2dfb518828aa9b80c27cd5cd7`, clean worktree (`/work/taskq-wt/sched`); `main` (`01d8408b`) is an ancestor holding only the first scheduling batch.

Each batch updates its rows: the old entry goes, the kept entry is the only owner of the decision, and the listed callers use it. Entries are named by symbol (`module.function`, `Class.method`); a function in parentheses is the caller's enclosing function.

## Pause

Done in 1A: `relay.stranded` no longer writes a `release` for a paused executor; `relay.hand_back`, the actions `relay.assign` added for executors not read, the loop in `relay.run_all` that carried them out, and the `paused` parameter of `refill.holders` are gone (callers `relay.held_all` and `intents._target` migrated). Verified by `queue/test_relay.py:test_pause_one_writer`, `test_stranded`, `test_paused`, `test_held_by` and `queue/test_refill.py`.

Done in 1B and 1C: one request, two states (`proto.PAUSE_STATE`: value `on` = pausing, `stopped` = paused, unreadable controls = `unknown`); "paused means skip all contact" now holds only for a complete request. Deleted: `switches.Controls.paused`, module `switches.paused`, the first-found drain pick in `consumers/drain.entry`, `relay.push_switches` and `switches.drained` (a worker's soft drain hid the machine's hard one), the "a paused executor keeps its tasks" branch of `relay.stranded`, and the duplicated control import in `taskq.cmd_launch_check`.

| call site | what it does with a pause now | batch |
|---|---|---|
| `switches.Controls.pause` / `.contact` / `.drains`, `switches.pause`, `switches.site_doc`, `mtab.paused` (complete only), `mtab.pause_set` (any state) | the single reading: state per request (`t`), a whole-machine `*` hard drain with no local end (`switches.pause_drain`, by `proto.PAUSE_BY`), strictest entry per key (`proto.strictest_drain`) | 1B, done |
| `switches.put` (pause again) / `switches.settle_pause` | a repeated pause keeps the request; completion is a conditional write of that `t` while still pausing, in the hub queue lock, with event `paused` | 1B, done |
| `switches.assignment_block` (take, stage, resume, retry, move) | refuses for any pause state of the machine or of the Store, naming it | 1B, review fixes done |
| `relay.plan` | no Candidate (stage, restage, resume, automatic retry) on a pausing or paused executor or through a pausing Store; a failed copy returns rw mounts first, then is released with its failure kept (`release_assignment(keep_failure=True)`), a hub-stopped copy released stopped; each release logs event `returned` | review fixes done |
| `sites/envs_cli` (`submit`, `start`, `wait`; the pass's `envbuild` and `taskq site env --build`) | refuses a build on a pausing or paused machine (`EXIT["paused"]`); the separate check in `relay.execute` is deleted | review fixes done |
| `taskq._claim` (`worker next`, inside the lock), `taskq.cmd_launch_check` | both read the executor drain through `taskq.drained` → `consumers/drain.entry` | 1B, done |
| `relay.run_all` (`s["unread"]`), `relay_remote.unreachable`, `relay_remote.store_op`, `relay_transfer.list_results`, `relay.update_code`, `relay.enforce_drains`, `health.*` | skip only a complete pause (`M.paused`, `Controls.contact`): a pausing machine is read, drained, gets the new bundle and stays watched | 1B, done |
| `relay.push_switches`, `resident.plan`, `slurm.plan`, `refill.worker_drains` | the pause's hard drain stops resident workers and starts no worker or job; queued Slurm jobs read it at start and exit | 1B, done |
| `relay.stranded` | every assignment on a pausing executor read this pass comes back by the one return path: `withdraw` (unstaged, or with its input transfer), `rhold` for a copy with progress; not a running copy or an input copy a worker holds; stopped, input and resumed-but-stopped copies come back too (`proto.RESTING` is the idle check on both sides); only state pausing counts (unknown no longer pulls back) | 1C, review fixes done |
| `relay.wind_down` (from `relay.finish`, and `relay.run_all` for one not read) | progress line and `site:<machine>:pausing` after `PAUSE_WAIT` (cannot verify when unread); by role (executor: rows and drain digest; any machine: hub jobs, backups by recorded `sources`; Store: other transfers and other pauses); recovered count from `returned` events; completion once nothing is left and claims reread under the lock agree, in one transaction path; never in a dry run; a `kept` pause gets only its notice | 1C, review fixes done |
| `backup.plan`, `summary.forecast` | wait for / leave out any pause state (`M.pause_set`) | 1C, done |
| `summary.build`, `views`, `cli_json.machine_json`, `switches.show` / `--json`, `relay.status_cmd`, `sync/ui/app.js` | show pausing, paused or unknown (`pause` field, `state` field in `SWITCH_JSON`) | 1C, done |
| `refill.openings` (replaces `telemetry.worker_opening`, called directly by `telemetry.enabled_workers`, `summary.credible_capacity`, `relay.stranded` and `refill.idle` for `relay.movers`) | the pause's drain has no end, so a worker under any pause state never opens by the clock; `summary.forecast` no longer reads `M.pause_set` (`summary.build` passes every pause state as `paused`) | 4, done |
| `intents._step` (stop, rm, move of a task on a pausing machine) | goes through the executor, which a pausing machine still is | 1B, done |

Cutover (hub schema 17, `migrate.db_17`): every live pause row with value `on` becomes `kept` (`proto.PAUSE_KEPT`, state `kept`):
no contact and no pull-back, notice `site:<machine>:pausing` until `taskq pause <machine>` starts a new request (new `t`) or
`--clear` lifts it. `proto.FORMAT` stays 7: only the hub database changes, executor roots and running workers are untouched (a FORMAT
bump would make every executor refuse until restamped). Rollback refuses: an older taskq opens a schema 17 database with
"newer than this code's". Order: stop `taskq hub run`, push, `taskq migrate --apply`, start the hub, then re-issue or clear each
listed pause.

Left for batch 5 and 7: scenarios 1 and 2, full two-site runs with real workers, and the parts of scenario 4 that need the
worker's single stop path (a stop racing a claim, a worker killed mid-return).

## Other decisions

| old entry | single kept entry | callers migrated | verification | batch |
|---|---|---|---|---|
| `relay.slot_components` deciding whether `ws_waits` runs (`relay.candidates`), `relay.ws_waits`, the per-task rebuild in `relay.plan`'s `ws_wait`, `relay.reserve_pinned` reserving before eligibility: deleted | `ws.Facts` built once per pass with `pass_blocking` (`relay.ws_facts`): holders, plans and done markers read once, `waits(key)` the frozen reason; exclusive use granted only in `refill.choose`'s priority order (`ws.Exclusive`) to a step that is placed or waits for room (`refill.ROOM`); `reserve_pinned` holds a slot for a task back at the Hub only when it is among this pass's candidates, and for a task still on its way back regardless | `relay.plan`, `relay.candidates`, `relay.assign`, `refill.choose`, `relay_transfer` and the tests (`ws.wait_reasons` deleted: they call `ws.Facts(...).waits(key)`) | case 1, `test_mount_order`, `test_pass_cost` (upper bound on plan reads, done scans, inventories, state reads; no remote call or queue read) | 3A, done |
| `refill.Site.fit` and `Site.check`, the branch of `refill.choose.direct` that decided a move on a full target from a check alone (each source saw the same copy): deleted | `Site.trial` (read-only offer) and `Site.commit` (carries it out once); a full target's copy is promised to one move (`Ready.promise`, out of the pool for every other source and candidate, nothing withdrawn; the move's disk quote charged, as a displacement's is), renewed each pass by `relay.reserve_pinned` from the active directed move until its task is taken there (`Site.hold`, also used by `refill.choose.direct`: the promised copy or a free slot, and the disk quote from `Site.trial` charged once per pass on the pass's shared `budget.disks` and input cache; the task's own placement then charges nothing), until `INTENT_KEEP` after the move was recorded, even while its task is still on its way back; every withdrawal and hold (displacement, lowered limit, `stranded`'s pause and ineligibility, directed move) carries the copy's `token`, a displacement `by` (`taskq.take_plan` of the task it makes room for, plus that task's own claim token when it is an existing copy at the same executor; none for a lowered limit), a directed one the promised `victim`; `relay.execute` rechecks every one (`superseded`, no identity-less path) before the one return path (`yield_slot`); a hold also checks the planned placement in the Hub transaction before the executor edit (signature unchanged) | `refill.choose` (`direct`, `fit`), `relay.assign`, `relay.stranded`, `relay.execute`, `test_worker_demand.py` | case 5, `test_promise_across_passes`, `test_promise_disk_across_passes`, `test_direct_deadline_on_way`, `test_yield_identity`, `test_displace_transfer` (lost stop receipt, cancelled claim), `test_directed_move` (target changed, victim changed), `test_relay_retire.py` (hold placement, cancel during a withdrawal), `test_refill.py` (trial read-only, one promise, two executors on one disk) | 3B, done |
| automatic directed moves kept on a target that can no longer take them | `relay.reserve_pinned` drops them (`intents.revoke`) when the target is pausing or paused, drained for the task, not eligible, or no longer acts on `first`; a user's move keeps its target | `relay.assign` | `test_direct_revoked`, `test_intents.py` | 3B, done |
| `relay.Ready` (built once in `relay.site_for`) | kept; records waiting, inbound, protected, reserved, chosen and promised; fed by the single eligibility pass | `relay.site_for` | `test_relay.py` | 3, done |
| `taskq.owns` (a same-named local worker without a token counted as owner; later a copy of the assignment rule): deleted | `proto.owns_lease`, exact holder (assigned site, else worker) and token only; `proto.owns_assignment` is that rule plus "is an assignment" | `taskq._release`, `taskq.cmd_beat`, `taskq.cmd_missing`, `taskq.cmd_launch_check`, `taskq._edit_leases` (refuses an empty token, exit 3), `taskq.take`, `relay`, `relay_transfer` | cases D, E; the lease block in `test_taskq.py` (file queue) and `test_hubq.py` (file queue and SQLite: old, missing, empty, wrong and another worker's token; one token over several keys for `beat --strict` and `release --skip`) | 2, done |
| `taskq._release` / `taskq.cmd_beat` / `taskq.cmd_missing`: the optional-token path and the unowned skip write in `_release` deleted; the skip written before the failure record: reordered | same entries, authorization first through `proto.owns_lease`; `_release` writes the failure record, then the skip only if this worker has not already recorded the same one, then the release; the worker sends its token as `--token -` on stdin (`consume.Worker.tq`), `--token T` stays accepted for older workers | `consume.Worker` (already always sends its token), `bin/taskq worker`, the tests in `test_taskq.py`, `test_hubq.py`, `test_relay_bundle.py`, `test_compat.py` | `test_taskq.py`, `test_compat.py` (tokenless refused with no side effect) | 2, done |
| `spec.fits` (an unknown figure is not checked): deleted; RAM read once in `consumers/resident.setup` / `consumers/slurm.setup`: deleted; `gpu_share.admit` keeping the old card total after a failed read: deleted; `resident.capacity` reading the console-only `resources` report: replaced | `spec.compare` (shortfall, unproven); RAM read at each `consume.Worker.claim` from the allocation (`mem_alloc`) through `common.memory_limit_mb`; card totals from `sites/resident.cards` run by `site_ops.cards` in every status | `taskq.cmd_next` (new refusal code `unproven`), `consume.Worker.report_usage` (reads the limit itself through `common.memory_limit_mb`), `spec.from_sent` and `pipeline.steps` (refuse at admission a GPU memory requirement on a cpu task, `spec.unprovable`), `refill.worker_fit`, `resident.capacity`, `site_ops.op_status`, `relay` site record (`cards`), `intents._target` through the stored site | cases 3, 4 and B | 2, done |
| `resident.idle`, `slurm.idle` (each deciding free slots itself; a live resident process bypassed a drain), `resident.plan`'s and `slurm.plan`'s own drain reading (`drains` parameter), `resident.startable`'s drain check, `telemetry.worker_opening`, then `refill.worker_jobs` and `telemetry.openings` (thin wrappers), `summary.capacity`'s own free count (enabled workers less running tasks: a worker out of restarts showed free), `switches.drain_rows` (a machine drain hid worker drains, and any row with an end counted as opening), the separate held-task tests in `telemetry.usage` and `hubapi.worker_stats`: deleted | `refill.closures` / `refill.worker_drains` / `refill.openings` (one projection of drains per worker: closed with the strictest reason, open now, opens at a known time, or never by the clock), `refill.idle` and `refill.free_slots` (adapter `worker_jobs` facts: still has a job and its end; `refill.holder` / `refill.held_slots`: actually occupied, finished rows still held included; `refill.openings`: can claim now), `refill.blocked` (every matching worker closed, strictest drain each), `refill.demand` (skips closed workers, records `Demand.closed`; `refill.unproven_stalls` stops starts for tasks needing proof on a worker whose fresh reports keep refusing `unproven`) | `relay.topup` (`plan(name, rs, run, *, demand)`), `relay.movers`, `relay.stranded`, `relay.plan` (staging), `relay.reserve_pinned`, `switches.assignment_block`, `summary.capacity` (machine row `free_slots`: the pass's own `refill.idle`, recorded by `relay.write_status` as `idle` next to the queue's claim refusal `refusing`), `telemetry.usage`, `hubapi.worker_stats`, `resident.plan`, `slurm.plan`, `summary.credible_capacity`, `telemetry.enabled_workers`, `taskq plan` through `relay.topup` | case 7; `test_worker_demand.py` (partial drain, all drained, drained live worker, Slurm zero quota, unproven feedback, old report); `test_adapters.py:idle_slots` (window over a manual drain, timed drain, pause, held finished row); `test_summary.py` (machine row: out of restarts, held finished row, unread jobs, refusing queue); `test_hubapi.py` (held tasks per worker); `test_relay.py:test_stranded` (timed machine drain over worker drains with no end); `test_switches.py` (`refill.blocked`); Slurm report narrowed to the job's template | 4, done |
| `summary.forecast` adding a slot for a running task and reading `M.pause_set` again: deleted | `summary.credible_capacity` (from `refill.openings` and the adapters' `worker_jobs`) is the only source of open slots; a running task is estimated to its own end and its worker's slot is reused only when capacity shows it open (from its opening time and after the running task); a running task on a paused executor has no finish | `summary.forecast`, `summary.finish`, `summary.build` | case 6; `test_summary.py` (open slot reused, paused, partial drain, timed opening), `test_relay.py:test_forecast_from_pass` (case E with an open slot) | 4, done |
| `consume.Worker.claim`, `Worker.start`, `Worker.stop_all` (called by `Worker.shutdown`), `Worker.settle` (called by `Worker.close_run`) | one Run per claim, one stop path, one settlement; one occupancy reading `Worker.occupancy` (held, cleaning, settling) and one current reason for not claiming (`Worker.gate`, replacing `busy`, `following`, `why_not`, `blocked`) | the `consume.Worker` loop (switch condition, gate, idle wait), `Worker.can_add`, `Worker.report_usage` (`cleaning`, `gate`, `scanned`), `Worker.handoff`, `consumers/drain.tick`, `consumers/slurm.py`, `consumers/resident.py` (its own count of detached runs deleted), `hubapi.usage`, `sync/ui/app.js` | case G | 5, 6B, done |
| `consume.Worker.handoff` / `Worker.adopt` accepting unsupported or inconsistent handoffs, `Worker.adopt_exits`, the session-id guess, `consume.selftest` and the probe importing `consume` | `consume.decode_handoff` + `check_identity` (version, count, top fields, each task's key, token, session and start time against the live processes; empty `pending_*`), used by `Worker.adopt` and by `consume.dry_read`, which the target's `worker_start.sh --probe` runs as `consume.py --dry-read <pid>`; `Worker.switch` execs only when the probe accepted the same digest and nothing changed since; `Worker.hold` keeps the worker on its bundle with the reason as gate; `consume.launcher_level` reads the launcher marker | `worker_start.sh`, `proto.HANDOFF_TOP` (`n`), `proto.ENV` (`TASKQ_HANDOFF_FD`), `test_compat.py` (handoff from `main`) | case F | 6A, done |
| `next`'s reply built in `taskq.cmd_next` and split with `shlex` in `consume.Worker.claimed`; `run_task.sh --stdin` and `spec.py --stdin` taking an argument list (`spec.stdin_args`), `taskq.run_args` | `spec.claim_reply` / `spec.read_claim` (the three-line wire, refused as a whole when cut short; key and token kept, so an unusable spec line settles as an invalid frozen task; no reply text in errors); `run_task.sh --stdin` and `spec.py --stdin` take the frozen spec object only (`spec.stdin_spec`) | `taskq.cmd_next`, `consume.Worker.claimed` / `start` (`Run.frozen`), `run_task.sh`, the tests | `queue/test_spec.py` (quotes, `$`, backticks, newlines, non-ASCII, dash key, truncated, no token, token with a space, extra line), `test_consume.sh` (no secret in the log), `test_compat.py` | 6C, done |

`jobs.stop_all` (hub jobs, called by `relay.execute` and `relay._jobs`) is a different function from `Worker.stop_all` and is not part of these rows.

## Worker run lifecycle (batch 5)

Inventory at `ff18ea36` of every caller in `queue/consume.py` that creates a process, sends a signal, releases, fails, records
missing inputs, renews or leads to a marker write (markers are written by `run_task.sh` through `spec.py begin / complete / failed`).

| kind | caller (enclosing function) | what it did at `ff18ea36` |
|---|---|---|
| process | `Worker.start` | `Popen(run_task.sh --stdin)` with the private spec and permit files and the session pipe |
| process | `Worker.claim` | `Popen(taskq.py next)`, bounded by the next renewal; `p.terminate()` on TERM or deadline |
| process | `Worker.tq` (beat, release, missing) | `Popen(taskq.py <cmd>)`, at most one stuck child per command, `p.kill()` on timeout |
| process | `out_of` (`check_activity`: `nvidia-smi pmon`), `Worker.monitor` (`gpu_query`), `slurm.end_time` (`squeue`) | read-only probes with timeouts |
| process | `Worker.selftest`, `Worker.prepare_launcher`, `Worker.switch` (`execvpe`) | bundle switch |
| signal | `Worker.stop_tree` (`killpg`, `pkill -s`, `kill` along `tree`) | the only signal sender, called by `terminate`, `watch_runs`, `reap`, `detach`, `beat` |
| signal | `Worker.terminate` (from `stop_all`, `check_stops`) | TERM, a blocking wait, KILL, a blocking wait |
| signal | `Worker.check_stops` (from `loop`, `nap`) | blocking stop of the requested runs (up to `STOP_WAIT` + 1 s) |
| signal | `Worker.watch_runs` | KILL at `GIVEUP // 3` after a stop request, follow at `GIVEUP` |
| signal | `Worker.reap` | repeated KILL for a followed run after `STOP_WAIT` |
| signal | `Worker.detach` (from `reap`) | TERM for a session left after its wrapper |
| signal | `Worker.beat` | TERM on a lost or unconfirmed lease |
| release | `Worker.start` | pad not confirmed or TERM before launch: `record_exit("release")` by name and token |
| release | `Worker.claim` | a complete reply that raced TERM or the deadline: `record_exit("release")` |
| release | `Worker.settle` (from `close_run`, called by `reap`, `check_stops`, `stop_all`) | release, failure or missing by exit code |
| release | `Worker.retry_exits` (from `loop`, `nap`, `stop_all`) | replays `pending_exits` with the original token |
| fail | `Worker.fail` (from `start`: invalid frozen task, launch error; from `settle`) | `release --failed` plus own-failure counting |
| missing | `Worker.settle` (`run_missing`); `Worker.adopt_exits` (handoff `pending_missing`) | `missing` with the original token |
| renew | `Worker.beat` | `beat --strict` per run, bounded by each lease's stop margin |
| marker | `run_task.sh` (`spec_py begin` after `launch-check`, `marker complete / failed` after the session is clear, `on_term`'s `spec_py failed`) | reservation `<marker>.tmp` written empty: any launch could complete another's reservation |

After batch 5:

| kind | caller | what it does now |
|---|---|---|
| run | `Worker.claimed` (from `claim`) | a complete claim reply becomes a `Run` with key, token and lease time before any PID; an incomplete reply has no token and writes nothing |
| settle | `Worker.close_run` -> `Worker.settle` | the only way a run ends, for every early exit too (veto, TERM before launch, invalid frozen task, launch error, a reply that raced TERM): once per run (`settled`), with its own token |
| stop | `Worker.request_stop` (from `check_stops`, `stop_all`, `beat`, `detach`) | records the first reason and a monotonic time and sets a deadline; never waits, never signals |
| signal | `Worker.supervise` (from `loop`, `nap`, `check_stops`, `beat`, `stop_all`) | TERM to every newly stopping run, then KILL per run past its own deadline, follow at `GIVEUP`; `stop_tree` is still the only sender and checks the session's start time |
| exit | `Worker.state` | one reading: wrapper alive, else session pipe, else `session_state`; a run whose session is not verified clear stays supervised (also in `stop_all`, which no longer gives up) |
| result | `Run.stop_first` | a failure the wrapper reported before any stop is kept as a failure; a stop that came first releases |
| lost | `Run.lost` (from `beat`) | a lost or unconfirmed lease stops the run and writes nothing back, retries included |
| marker | `spec.py begin` writes a random nonce into the reservation and prints it; `run_task.sh` passes it as `TASKQ_LAUNCH_ID`; `complete` / `failed` refuse another launch's reservation; `on_term` fails the reservation only after `stop_session` confirms the session is gone; `site_ops prepare_copy` accepts an empty or one-nonce reservation |
| visibility | `report_usage` (also inside `stop_all`) writes `stopping_since`; `relay.stopping_problem` turns one older than `GIVEUP` into `site:<machine>:stopping:<worker>` |

Deleted: `Worker.terminate`, `run_state`, `alive`, the blocking wait in `check_stops`, the give-up path in `stop_all`, KILL in
`watch_runs`, the direct `record_exit("release")` in `claim` and `start`.

## Regression cases

A pending check (`fixture.pending(batch, what, got, old, fixed)`) compares the observed value with the baseline's wrong value: while it is unchanged it prints a `SKIP:` line naming that value; once the fix holds it fails so that the batch replaces it with a plain assertion; any other value fails too, so a new wrong behaviour is not hidden.

| case | test | evidence | turned on by |
|---|---|---|---|
| 1 dependency checked before capacity | `queue/test_relay.py:test_dependency_before_capacity` (room, full, own reservation, progress, executor order, failed upstream, manual move), `test_mount_order` | simulated sites, real frozen plans, forecast | 3A (plain assertions) |
| 2 pause gives one submission two writers; pausing → paused | `queue/test_relay.py:test_pause_one_writer`, `test_stranded`, `test_paused`; `queue/test_switches.py` (request states, late confirmation, executor drain); `queue/test_taskq.py` (`next` under the pause drain) | real file queue on the hub, simulated sites (`prepare` and `finish` stubbed): Hub level only | 1A, 1B, 1C (plain assertions) |
| 2 cross-layer (section 3: hub, executor queue, worker and transfer together) | not written yet | real file queues on both sites | 7 |
| 3 status resources read without the Web proxy | `queue/test_relay.py:test_capacity_without_display` | simulated site report through the real `site_ops.cards` | 2 (plain assertion) |
| 4, B unknown machine resources still claim a task with explicit needs | `queue/test_worker_resources.py` (one fresh queue per scenario: unknown, one unknown, recovery, two card sizes, swapped cards, Slurm allocation, slots, cgroup) | real file queue, real `Worker.can_add` and `Worker.claim` | 2 (plain assertion) |
| 5 one yield offered to two sources | `queue/test_relay.py:test_one_yield_one_source` (one copy: one source; the target's next candidate does not get it; two copies: two sources), `test_promise_across_passes` (three passes, slow return: held copy, stopped transfer), `test_yield_identity`, `test_direct_revoked` | simulated sites, real intent table | 3B (plain assertions) |
| 6 forecast reuses a running task's slot | `monitor/test_summary.py` | forecast only | 4 (plain assertion) |
| 7 drained live worker counted idle | `sites/test_adapters.py:idle_slots`, `queue/test_worker_demand.py` | simulated site report | 4 (plain assertion) |
| A a task needing 64 GB RAM and 48 GB card memory is not claimed with 32 GB and a 24 GB card | `queue/test_taskq.py` | real file queue | control, passes |
| C a release with the previous token leaves the current lease | `queue/test_taskq.py` | real file queue | control, passes |
| D, E a strict beat or a release without a token changes the current lease | `queue/test_taskq.py` | real file queue | 2 (plain assertion) |
| F unsupported or inconsistent handoff accepted | `queue/test_worker_process.py` (cold start, valid, bad version, count, token, session, start time, sender), `queue/test_worker_code.sh` (probe refusal holds, four bad handoffs refused, handoff from `main`) | real worker processes and launcher | 6A (plain assertions) |
| G admission and busy count disagree for a session left after its wrapper | `queue/test_worker_usage.py` (also several runs with one stuck, settling takes no slot, queue error and recovery), `queue/test_worker_loop.py` (gate), `queue/test_switches.py` (soft drain waits for a result being delivered) | real `Worker` object and usage file | 6B (plain assertions) |
| batch 5 one run per claim: a stop does not block other runs' heartbeats; a failure before a stop stays a failure; a session left after its wrapper is supervised; a reused PID is not signalled; one settlement per run; no write after a generation change or a lost lease; early exits settle once; shutdown waits for an unverified session | `queue/test_worker_run.py`; older launch's reservation in `queue/test_pipeline.py` | real `run_task` child processes (`testdata/wrapper.py`), real file queue | 5 (plain assertions) |

`sync/test_ui.cjs` uses the current limit codes (`gpu_mem`, no `cpus`) and the partial-forecast metric text; it passes in Chromium. The WebKit run needs system libraries the build box lacks and is left to CI.

## Cutover for batches 2, 1B, 1C, 3 and 4

These changes need the hub and every executor bundle on the new code at once; a mixed state behaves as below.

| change | what an old or mixed side sees |
|---|---|
| `worker beat`, `release` and `missing` without a token exit 3 and change nothing | a run adopted from an old handoff that carries no token cannot renew: its worker stops it as `lease-unconfirmed` without releasing, and the claim expires |
| `worker next` without `--mem-mb` / `--gpu-mem` refuses a task with that `res` requirement (`unproven`) | a worker whose limits are unknown (an old worker that omits them, or a failed read) claims no task that needs memory; the task waits for a worker that proves it |
| new site status field `cards` (card totals at every status) | a hub reading an old bundle's status sees an unknown card size, keeps that site as a candidate and may place a large-memory task on a site with small cards, where no worker claims it and it waits |
| pause value `stopped` (paused, after `on` = pausing) | old hub code rejects the unknown value, cannot read any switch and fails closed: it treats the controls as unreadable |
| one drain per worker, the strictest (`proto.strictest_drain`) | an old bundle takes the first drain found (its own, then its machine's, then `*`), so a worker's soft drain hides the pause's whole-machine hard drain and it is not stopped at once |
| JSON fields: `pause` in the machine API, `state` in `switches --json`, `cards` in site status, the `unproven` refusal reason | add-only: old readers ignore them; no field was removed or renamed |
| the worker passes its token as `--token -` on stdin | none within a bundle (the worker runs the `taskq.py` of its own bundle); a new `taskq.py` still accepts an old worker's `--token T` |
| batch 4: the adapter interface (`worker_jobs` replaces `idle`, `plan` takes no `drains`), `Demand.closed`, `refill.openings` and the forecast | hub-only, inside one core version; no executor protocol, JSON field or worker call changes. Visible change: a drained live resident worker no longer counts as a free slot, a worker under a timed drain counts from its end, and a forecast with no open slot covers only running tasks |
| batch 3: withdrawals and holds carry the copy's claim token, `by` its own token, a directed one `victim` | hub-only (planned and carried out by the same hub pass); the executor `hold` edit is unchanged (submission entry time and idle state), so no executor protocol change |
| batch 5: worker shutdown waits until every session is verified clear | a resident or Slurm worker given TERM whose training ignores TERM and KILL (stuck in I/O) stays, heartbeating, instead of exiting after `GIVEUP`; a Slurm job then ends only at its time limit |
| batch 5: `spec.py begin` writes a nonce into the reservation, `complete` / `failed` require it in `TASKQ_LAUNCH_ID` | `run_task.sh`, `spec.py` and `site_ops.py` all run from the executor's bundle, so no mixed writer and reader within one bundle; a run started by an old bundle finishes with its own old `spec.py`; new `site_ops.py` accepts the empty reservation an old bundle left; only rolling an executor back to an older bundle makes its `site_ops.py` refuse a restage over a nonce reservation (`invalid completion reservation`, copy kept for inspection) until that reservation is gone |
| batch 5: usage field `stopping_since`, problem `site:<machine>:stopping:<worker>` | add-only: an old worker writes no `stopping_since`, so the hub raises nothing for it; an old hub ignores the field |
| batch 5: claim, start and settle inside the worker | internal only; worker calls, exit codes and the handoff fields are unchanged (`test_compat.py`) |

## Batch 6: state and cutover

Deleted: `Worker.adopt_exits` and the `pending_*` replay on adoption, the session-id guess for runs without `sid`, `Worker.selftest`
and the switch path for targets without a launcher marker, the `lease_seen` missing branches, `Worker.busy`, `Worker.following`,
`why_not`, `blocked`, the resident consumer's own detached count, `spec.stdin_args` (argument list on stdin), `taskq.run_args`.

Kept, with evidence: the handoff wire stays version 1 (`main` sends `sid`, `session_start`, `lease_seen` and empty `pending_*`); the
aliases `zomb` and `stalled` live only in `Worker.handoff` / `take` until the next version bump; the three-line `next` reply, pinned
by `test_compat.py` for an old worker against the current queue, now lives only in `spec.py`. `test_compat.py` holds no tokenless
write-back allowance: tokenless `beat`, `release` and `missing` are refused with no side effect.

| change | what an old or mixed side sees |
|---|---|
| handoff validated before exec, add-only field `n` | from `main`: accepted (pinned in `test_compat.py`); from bundles older than `main` (no `session_start`): refused, the new worker adopts nothing, claims nothing and exits, and the claims expire after `STALE_BEAT` |
| launcher marker v2 (`--probe` dry-reads the handoff) | switching back to a v1 launcher (a pre-batch-6 bundle) happens only when idle; while tasks run the worker holds on its bundle |
| usage fields `cleaning`, `gate`, `scanned` | add-only; an old worker's report shows them as unknown (`null` in the API) |
| `run_task.sh --stdin` / `spec.py --stdin` take the spec object only | none: both run from the worker's own bundle |

Recommendation: switch the hub and all bundles together in one cutover, with `taskq hub run` stopped, rather than letting bundles follow one by one.

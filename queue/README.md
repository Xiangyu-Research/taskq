# How taskq works

The overview, install, command table, tests, conventions and exit codes are in [`../README.md`](../README.md). This file covers config fields, how
each part runs, where files live, and how to add things.

## Structure

```
                         hub (role hub in machines.py)
  taskq hub run (monitor/hubrun.py, hubloop.py): a pass when woken and every PASS_EVERY
                        taskq internal pass (monitor/health.py)
                        ├─ check every machine, push problems (monitor/plain.py, push.py), record them in the hub database (queue/db.py, events.py)
                        ├─ queue/advance.py   downstream steps: look at the store for finished work, add the next step to the hub queue
                        └─ queue/relay.py   send tasks, transfer data, top up workers, fetch
                               │   refill.choose: pick an executor for each unclaimed task
                               │   relay_remote.op / store_op: run an operation of queue/site_ops.py on that machine
           hub queue (queue/taskq.py, under the hub's state dir)
                               │
        ┌──────────────────────┼─────────────────────────┐
   store (role store)      executor (resident)           executor (Slurm)
   data dir = home of results  root R: code/ queue/      root R: same
   site_ops: inventory, send,    data/ pkgs/ state/        sites/slurm.py submits worker jobs
   publish, collect, backup    worker (consume.py)       a worker (consume.py) runs in the job
        │                      resident, run as a job          │
        └── data moves directly between the store and executors (sync/tunnel.py, or a local copy on the same machine), never through the hub's disk ──┘
   backup machine (role backup): scheduled copies of backup_paths from the store (queue/backup.py)
```

- The hub claims tasks from the hub queue on behalf of each executor (the queue records which executor got it), sends the inputs there
  and puts the task in that executor's own queue (`R/queue`, same key as the hub queue); the worker there claims, trains and releases;
  when the hub sees it finished, it fetches the results to the store. Executors do not talk to each other.
- One machine can hold several roles. A machine with `ssh=None` shares the hub's files: its paths are reached directly and
  transfers copy locally. Where the hub runs a command on a machine (`python3 sites/mtab.py via <machine>` prints it): here when it
  is this machine; through its agent with `agent=True`; over ssh when it has one; for the hub (neither ssh nor agent), here when this machine has
  `ssh=None` too (same host, files shared); nowhere else (`taskq check` reports a machine other than the hub with neither). The hub (`taskq hub run`, in a container or as a bare host's service) names itself as its own
  entry with `ssh=None`, and another machine on the same host that runs work as an executor with `ssh=None` and `agent=True`: files
  shared (through the container's mounts), commands through that machine's agent. An executor that sees the store's files keeps its data dir (`R/data`) apart from the
  store's data dir: neither may be the other or inside it (`taskq check`), or finished results there would count as already on the
  store and the executor's copy, the only one, would be deleted.
- The hub builds the executor runtime with `queue/relay_bundle.py`. Core files go into `scripts/taskq/` inside the
  bundle with the machine table, environment specs and progress readers. Project scripts and inputs travel in workspaces.
  The bundle name is a content hash. The runtime is pushed
  to `R/code/<bundle>` and `R/code/current` points at the one in use.

## Switches and config

Each account has one machine table in `~/.taskq/config/machines.py`, plugins under `~/.taskq/plugins/`, and
environment specifications, checks and locks under `~/.taskq/config/specs/`. The config directory also holds site notes in
`notes/` and runtime settings such as `live.json`, `ntfy_topic` and `agent-*.json`. An explicit `TASKQ_CONFIG`
or project config uses its own `specs/`. Existing installations may link `envs/` to `config/specs/`.
Executor bundles pin the machine table, environment files and readers. They ignore host plugin overrides.

The optional `~/.taskq/runtime/settings.json` selects files to include in executor bundles.

Fields, types, defaults and meanings are in `queue/schema.py`:
`taskq machines fields [table...]` prints them (MACHINE_FIELDS, WORKER_FIELDS, PROJECT_FIELDS,
PIPELINE_FIELDS, PIPELINE_STEP_FIELDS, PIPELINE_RESOURCE_FIELDS and PIPELINE_MOUNT_FIELDS).
`taskq check` validates configuration. Submit validates pipeline files and command-line steps against the same
pipeline tables. SPEC_FIELDS describes derived executor values for inspection.
Fields marked `strs` accept a single string as a one-item list. The loader normalizes both forms before use.
Changes in the machine table or specs outside the project also invalidate the bundle cache. The bundle uses the same files
that determined the cache key.

### Machine table

`MACHINES = {name: dict(...)}`, one entry per physical machine. Roles `roles`: `hub` (hub queue, scheduling), `store` (home of
results), `backup` (scheduled directory backups under its `backup` dir). An entry with `root` and `scheduler` is an executor; `scheduler` names its executor type (built in:
resident, slurm; see "Executor types"):

- `scheduler="resident"`: write `workers=[dict(...), ...]`, one resident worker per entry (fields in WORKER_FIELDS). The resident type names workers
  in order: with a GPU it is `gpu<number>`, without it `cpu` (`cpu<number>` when several); the id is `<machine>-<name>`, also the
  name of the job the worker runs as (see "Jobs"). Each CPU worker runs one task at a time. GPU workers divide
  their configured CPU and memory among their `slots`.
- `scheduler="slurm"`: write `jobs=dict(gpu=...)` (sbatch options, plus `qos` and `slots`; Slurm executors run only GPU worker jobs).
  `qos` says how many jobs and how long: `{QOS: (time limit per job, jobs left for others)}` fills each QOS up to its limit minus
  the reserve. Finite job limits must exceed `MIN_LEFT` so a worker can claim a task. The hub skips shorter limits and
  `taskq check` reports them. Without `qos` it submits no jobs, and its plan says whether workers started elsewhere
  report there (unknown when no worker report was read).
  An entry's `slots` (default 1) is how many trainings one job runs at once (not an sbatch option: the worker reads the entry from the
  machine table when the job starts, so a change applies to jobs already queued); each
  task then gets its share of the job's cores and memory.

A `~` in local paths such as `root`, `data`, `repo` is expanded on this machine; a leading `~` in a remote command is left for the other
side to expand. An executor's `ready` (default 1) limits unclaimed tasks per worker kind. Each pass counts the slots of
one kind in classes that do not overlap: copies waiting there to be claimed, copies whose input transfer is running, assignments
whose copy is not confirmed yet, and the tasks chosen this pass. A stopped or failed copy holds no slot: its resume or retry
competes with new tasks. All of them compete in one order: lower `nice` first, then a task with progress, then arrival.
A full queue has `full: <occupied>/<limit> <kind> ready slots taken` as its reason.
A task that finds every allowed executor full displaces one strictly less urgent copy that is not running on one of
them (equal `nice` never displaces): the least urgent first, then the newest. A copy without progress is withdrawn and goes back
to the Hub queue; one with progress first returns its results (below); an input transfer is stopped, and its claim goes back to the Hub
queue when no copy was recorded (a recorded one is checked in the next pass like any other). Its reason names the task that
takes its slot; the waiting task's says `displacing <key> on <executor>`, and it takes the slot only in a pass after the
withdrawal is confirmed. A running copy keeps its claim and its slot. While it waits, the displacing task keeps its share of the disk, also against
another executor on the same disk. Every withdrawal and hold (displacement, lowered limit, pause, lasting ineligibility,
directed move) carries the claim token of the copy, and a displacement also the selection facts of the task it makes room for
(`by`: key, submission time, nice, plan, move, and its own claim token when it is an existing copy resuming or retried there;
none for a lowered limit); before acting, the pass that carries it out drops it when the copy's claim changed, or that task
left, was resubmitted, reniced, claimed (other than by that same claim on that executor), or is no longer strictly more urgent
than the copy. A hold goes to the executor only for the placement the pass planned it for (claim token and staging time,
checked in the Hub transaction), and the executor checks the submission's entry time and idle state again.
When the limit shrinks, the same order picks the waiting copies that yield. Unstarted excess tasks return to the Hub. For
excess or displaced copies with progress the executor first records a capacity stop. The Hub returns writable outputs and part
logs to the Store. Only after the Store verifies and acknowledges that stop can the executor remove the matching copy and the Hub
release the assignment.
Progress on the Store goes with the task: staging sends the writable outputs as the copy's baseline, so the next run resumes
from them on whichever executor the task is sent to, and the task ranks as one with progress. Progress on an executor keeps the
task there unless a directed move (below) takes it elsewhere. A free task waits only while the Store cannot be read this pass
(`store_unknown`), or when its results there are already complete (`store_done`).

A directed move sends a ready copy to an executor that can start it sooner (`relay.movers`, `refill.choose`). A ready copy is
one that waits unclaimed in its executor's queue, whose input transfer runs, or whose claim was never sent; a running copy never
moves. It is a candidate when its executor has fewer free worker slots that fit it than copies there claimed before it in that
executor's own order (lower `nice`, then progress, then arrival), so it cannot start now. Free worker slots come from
`refill.idle`: each job the executor type's `worker_jobs` gives (a worker that runs, or that its `plan` would start this pass;
a resident worker: not a failed one still waiting for its restart or out of restarts; a queued job has none), less the tasks it
holds, on a worker no drain or pause closes now (`refill.openings`): a drained worker whose process still runs has none. Each slot carries the
allocation end its worker passes to `taskq next` (a Slurm job: its start plus its QOS limit), and counts for a task only when
that worker would take it (`taskq.allocation_fits`, the worker's own rule). A GPU taken by another account is seen only by the
worker when it claims, so the hub counts such a slot as free. Another executor that the task may use, and whose bundle reports in its status that it acts on `first` (`accepts`,
`proto.ADD_FEATURES`; an older bundle gets no directed moves), takes it when it has more such free slots than copies it would have to wait
behind there (a task already bound there this pass, taken, promised a copy or keeping a reserved slot, first takes a free slot
that fits it, one this task cannot use when it can, and waits ahead of it when none is left), or when nothing there would go before it while the copy has something before it where it is; idle executors
first, then machine order; copies of the same `nice` on the target never yield to it. When that executor is full, the move is
decided only if one of its copies would yield by the displacement rule above; that copy is promised to this one move
(`refill.Ready.promise`, with the move's share of the disk): no other moving task and no other candidate of that executor gets
it, and it is withdrawn only once the moving task is back at the Hub and placed there. Each pass renews the promise from the
active directed move until then (`relay.reserve_pinned`: a free slot if the target has one, else the least urgent copy that
would yield, and the move's disk quote on the target, the same `Site.trial` quote, charged once per pass: `refill.Site.hold`),
however many passes the return takes. The withdrawal names the promised copy (`victim`) and is dropped when that
copy's claim changed or it is no longer less urgent. The copy is withdrawn from its executor (or its input transfer stopped), or, with progress, held
and returned to the Store as above, and only after that is confirmed is the claim released; the copy's slot there is filled again
in the normal order (the next pass, as for displacement). The move is recorded as a `direct` intent naming both executors: from
then on only the target takes the task (`intents.only`, also checked by the take), and it goes ahead of the target's queue order
(the executor add's `first`: an order below every queued task, kept when that stage starts in a later pass). While the task is
back at the Hub, a free ready slot on the target is kept for it across passes (`refill.Ready.reserve`) with its disk quote, which its own placement then does not charge again, ahead of new work,
while it can go this pass (a step waiting for its upstream reserves nothing). The
intent is done once the target holds the claim; it ends when another executor holds the claim, by a user command on the task, or
`INTENT_KEEP` after it was recorded, even while the task is still on its way back (the withdrawal or hold already under way
finishes as usual; only the promise and the pin end), or when its target can no longer
take it (pausing or paused, drained for it, not eligible, its bundle no longer acting on `first`: `relay.reserve_pinned` drops
it with that reason); then the task competes for every executor again. A user's move keeps its target and waits with the
reason. A task whose current claim came by a directed move is not moved again until it has run
there, so a copy never moves back and forth. This is decided each pass from what the pass read: a worker on either executor
can still claim local work between passes.

### Project file

`.taskq.toml` at the project root (TOML; fields in PROJECT_FIELDS, dirs relative to the project root): where the config dir, plugins
are, the main loop `entry` and the `cron`
entries that call it, the state dir, the push title prefix `name`, the `quiet_hours` (hub time) in which only urgent problems are
pushed, and the `[auto]` table. Every command reads it
again, so a pushed change applies from the next pass.

- `[auto]`: `advance` (queue the next step after training), `revive` (start a machine's agent again when it stops calling the hub). Each is on unless set to `false`;
  a part that is off only records "what it would do" and changes nothing.
- `cron`: `taskq site setup` clones the hub repo's git origin into the repo of each machine an entry names, when it is missing.

Declare command variables in the step's `vars` table. `taskq machines show` lists hand-managed environments
under `manual_envs`. Use `taskq site env MACHINE` to check the readiness of managed environments.

Push settings belong to the hub's deployment, not the project: the channel name is in `~/.taskq/config/ntfy_topic` and an access token
in `~/.taskq/config/ntfy_token` (files on the hub, not in the repo); `TASKQ_PUSH_URL` is the ntfy server (default https://ntfy.sh;
https only, except on this machine); `TASKQ_PUSH_DETAIL=0` makes a push say only how many items need attention, never task names,
paths or error text; `TASKQ_HEARTBEAT` is a URL `taskq hub run` fetches every `HEARTBEAT_EVERY` while its passes succeed, so an outside dead-man's
switch alerts when they stop. The hub container sets them from `HUB_PUSH_URL`, `HUB_PUSH_DETAIL` and `HUB_HEARTBEAT` (deploy/hub/README.md).

State dir order: `TASKQ_STATE` > `TASKQ_ROOT` (processes on an executor: queue in `R/queue`, the rest in `R/state`) > the `state` setting
(default `~/.taskq/hub/state/`). Data dir order: `TASKQ_DATA` > `TASKQ_ROOT/data` > the machine table's `data` when this machine is the store.

Account directories are defined in `proto.py`. Link an existing installation to `~/.taskq/core` or set `TASKQ_HOME`. Settings under
`~/.config/taskq` and state under `~/.local/state/taskq` are detected before starting fresh. `taskq self layout --apply`
links directories as units so SQLite and its WAL, queues and locks stay together. Log aliases follow the existing files.
Machine roots and data paths remain authoritative. The file service and agent use account state under `~/.taskq/state`.
An explicit state setting still applies to the file service. A host may link `~/.taskq/hub/runtime` to a container's
persisted hub state for `taskq path db`. This display alias never changes the database opened by the scheduler.

### Day-to-day switches

Config holds what stays; a temporary change is a switch in the hub database (table `switch`,
`queue/switches.py`), set with its command and ended by the same command with `--clear` or by its own end time (`--for 4h`,
`--until "YYYY-MM-DD HH:MM"` or `--until HH:MM`), never by editing config. Each set, clear and end is one event (source `switch`)
with who and why; an ended switch stops counting at once and the pass due at its end removes it. `taskq switches` lists those in
force; `proto.SWITCHES` lists the kinds:

| switch | target | what it does |
|---|---|---|
| `queue` (`taskq queue off`) | none | the hub queue's master switch: nothing is assigned or sent and no task is fetched, stopped, removed or brought back (`relay.plan` plans none of these); running tasks keep running and workers are still started for tasks already there; drains (a pause as a whole-machine hard drain) are still pushed (`relay.push_switches` from `relay.finish` and `relay.enforce_drains`), so a hard drain still stops its resident workers (SIGTERM); alerts `tqoff` with the reason |
| `drain` (`taskq drain`) | machine or machine/worker | `on`: stop those workers now (resident: SIGTERM to the worker's job; any worker: `consumers/drain.py`), release their tasks, start none; `soft`: running tasks finish, nothing new is claimed. A drained machine is sent no tasks and a drained Slurm executor submits no jobs |
| `pause` (`taskq pause`) | machine | one request, in two states (`proto.PAUSE_STATE`; `taskq switches` and `--json` `state`). **pausing** (value `on`): nothing new starts there (takes, sends, resumes, retries, moves, new workers or jobs, environment builds, backups), its whole machine is hard-drained, and the hub keeps contacting it only to stop its workers and bring each task back; **paused** (value `stopped`): every task is back and the hub makes no regular contact. While a machine or the Store pauses, no assignment reaches it. Unreadable controls count as `unknown`: nothing new starts and the machine is not contacted |

Executors get their part in each pass (`relay.push_switches`; `taskq drain` wakes the hub, so the pass it starts brings it): `R/state/overrides.json`
(`ROOT["overrides"]`: under `drain` each drained worker id, or `*` for the whole machine, each with its value, end time, reason and who set it); a
write that fails alerts `site:<machine>:switches` and is retried by the next pass. The end time travels with the entry, so a drain ends
on time even while the hub cannot reach the machine. When a queue status read fails, the hub still sends active hard drains
to reachable, unpaused executors and asks the affected resident workers to stop. A blocked stop raises an urgent alert.

A pausing machine's part carries a whole-machine `*` entry `on` by `proto.PAUSE_BY` with no end time (`switches.pause_drain`): only the
hub lifts it, after the pause is cleared or has ended and the hub reaches the machine again. Where several entries apply to one worker,
the strictest counts (`proto.strictest_drain`: `on` before `soft`), at the hub (`site_doc`, `Controls.drains`); which entries of the
executor's copy apply to a worker (its own and `*`, ended ones left out) is chosen only by `proto.applied_drain`, for both the stop list
of `push_switches` and the worker (`consumers/drain.py`), so a worker's own soft drain never hides the machine's hard one.
`taskq worker next` checks it inside the queue lock and `taskq internal launch-check` before each start, so a worker or Slurm job
that started before the pause, or is handing over to new code, claims and starts nothing. Queued Slurm jobs are not cancelled:
each reads the drain when it starts and exits.

Each pass winds a pausing machine down by the one return path (below) and `relay.wind_down` reports it: "<machine> pausing:
recovered <back>/<total>" and what it still waits for (still running, waiting to fetch, being sent, copies being removed, to
check, environment builds, backups, other hub jobs; for the Store also other machines' transfers and other pauses that return
through it; the drain not confirmed yet, workers still running), as `site:<machine>:pausing` after `PAUSE_WAIT`; an executor it
cannot read, or unreadable controls, is "cannot verify". `<back>` counts the releases relay recorded since the request (event
`returned`), so a task taken elsewhere afterwards still counts. Waits follow the machine's roles: an executor until nothing there
can start or write a task and it confirms the pushed controls (`overrides_digest`); any machine until no hub job reads from or
writes to it (a backup by the sources and target it recorded; one with no recorded sources counts); the Store also as above. A
failed copy returns its writable mounts first, then is released with its failure record kept (it shows failed until `taskq
retry`; no automatic retry starts on the sealed machine). The pass commits `taskq.failure_decision` with the placement's pending removal before contacting the executor.
It retains the original conditions across lost replies. Once confirmed, `dropped` protects the copy until path cleanup.
The Hub transaction returns the assignment, records the event and retires the cleaned placement together. A path failure
can leave a confirmed copy for later cleanup. A restart or a change to the pause preserves the decision. Only an exact retry
can clear that retained failure. A copy stopped on the hub is released stopped; from then on `taskq
retry`, `stop`, `rm` and `move` act on the hub alone. When the hub claims, read again under the hub queue lock, hold none there,
the request is marked complete in the same lock (`switches.settle_pause`: only the request with that `t` still pausing, so a late
confirmation never ends a newer request; event `paused`). Pausing a pausing or paused machine again keeps the request. `taskq pause --clear` or the end time
removes the request: no further take-back starts; returns already begun (a held
copy, a fetch, a removal) finish by their own conditions, since their records are the placement and hold, not the pause.
A resident worker with a `window` (`WORKER_FIELDS`) is drained by each pass, before anything is sent, while the hub's clock is outside
it (`switches.window_drains`): `on`, by `proto.WINDOW_BY`, until the window next starts, so its own end time lifts it; a worker or
machine with any drain already is left alone, so a drain set by hand is never changed.

### Plugins

Plugins are found by filename under `~/.taskq/plugins/` and its direct subdirectories (overrides are `TASKQ_PLUGINS`, separated by `:`, or a legacy `plugins` list); only these names are read per kind, and they import only
`taskq_api` (`queue/taskq_api.py`). Only progress readers travel to executors. Labels stay on the hub.

| file | exports | purpose |
|---|---|---|
| `labels.py` | `PLAN_TITLES` | analysis titles for pushes and progress reports (`monitor/plain.py`; steps use their `label`) |
| `readers/*.py` | `PROGRESS`, `INFO`, `workspace_progress` | how to read progress and training settings (`queue/spec.py` reads them, standard library only) |

Merging tables with duplicate keys is an error.

For workspace commands without a progress file or explicit reader or log, a trusted plugin can export
`workspace_progress(directory, part_logs)`. It reads existing outputs in the workspace directory or the iterator of this
task's part log paths. Return `None` for an unrecognized task, or a dictionary with integer `done`, positive integer
`total` and `at` (Unix time of the observation). Optional `phase`, `started` and `initial` work like the progress file.
The first valid observation wins. Keep reads bounded and never execute code from the workspace.

A task without its own progress reader (a plain command) can still report progress: `run_task.sh` gives its command
`TASKQ_PROGRESS` (`<out>/PROGRESS.json`). A command that writes `{"done": n, "total": m}` there (a temp file, then rename) gets a
percentage, and from the points each pass sees (kept under the data dir in `logs/progress.json` for `PROGRESS_KEEP`) an expected
finish time, in `taskq status --all` and `taskq progress`, carried to the hub like training progress. A task with its own reader
ignores the file.

## Problems

Which command or file answers what (what is wrong now, what happened, one task, one executor, the hub loop, agents, logs) is in the
taskq-check skill ([`../skills/taskq-check/SKILL.md`](../skills/taskq-check/SKILL.md)).

The Hub records the latest observation in a short transaction, releases the database while contacting ntfy, then
confirms delivery for the same generation of each problem. A concurrent replacement or clear wins. A failed delivery can
be retried while the problem is active. Boot notifications use the boot ID and elapsed uptime, so changes to the clock or
time zone do not create new reboot events.

Problem ids are `<kind>:<machine or key>...` (kinds in `proto.ALERTS`); each problem is kept and listed on its own and disappears on its
own when fixed: once `PROBLEM_GONE_PASSES` passes in a row did not find it. A problem read from one machine (kinds in
`proto.READ_ALERTS`: its probe or its status) stands as it was while a pass cannot read that machine (a status read past
`SITE_STATUS_TIMEOUT`, an agent that has not called), and one that comes back within `PROBLEM_KEEP` of going is listed again but not
pushed again unless its level rose. Pushes go by cause (`proto.ALERT_RULES`: a cause template per kind, and kinds never pushed): problems with the same
cause are one line in one push per pass ("+N more with the same cause"), pushed again only when their number doubles or their level
rises, and `taskq status` lists them as one item. Each push is one event (`taskq events --source notify`, kind `proto.EV_PUSH`:
the problem names and the first line of the text). `taskq problems --json` gives each problem's `cause`, `push` and `members`. A failed
job is reported by its owner (a transfer, fetch or backup by that step, a resident worker by the pass that would restart it), naming
`taskq jobs log <id> [<machine>]`; a failed env build shows in that machine's env problem. A problem
can also be posted by hand (`taskq problems post <name> [--push] [--at T] [text...]`, `monitor/problems.py`): `posted:<name>`, kept
by every pass until `taskq problems clear <name>`, listed from `--at` on, and not pushed unless posted with `--push` (the problem's data
`push` overrides its kind's rule). A slow pass (`health:slow`, longer than `PASS_SLOW`) names its three slowest parts (the
`pass_steps` meta row holds each part's seconds).

## How it runs

### The hub loop

`taskq hub run` (`monitor/hubrun.py`, see "Agents" for its services) runs the hub loop (`monitor/hubloop.py`): it starts a scheduling
pass (`taskq internal pass`, `monitor/health.py`, a child process in its own process group) for a wake file and every `PASS_EVERY`,
one at a time, and one at its start. Nothing else starts a pass: `taskq plan` prints what one would do now and changes nothing, and
`taskq hub poke` asks for one now. With `--wait`, exit 0 requires a confirmed scheduling decision for that request.
An incomplete or missing result prints the reason and exits 1. A pass holds the pass lock
(`proto.PASS`, in the health state dir), as does `taskq self migrate --apply`; a pass that finds it taken exits 76 and the loop tries
again.

Wake files, in `<state>/wake/` (each a reason, logged and given to the pass as `--why`):

- **commands**: a command that may change the queue (a `change` of `proto.HUB_COMMANDS`, not a dry run, not run by a pass:
  `TASKQ_PASS`), run on the hub, writes one when it ends (`cmd.<command>.<nonce>`, `hubstate.poke`); so does `taskq hub poke`
  (`poke.<nonce>`). Only `--wait` uses `poke.wait.<nonce>`. The Hub writes its terminal receipt atomically in
  `<state>/poke-results/`. Reading consumes it. Unread results expire after the wait timeout.
  A pass claims only its initial batch, recorded in `loop.pending_wakes` before unlinking. Busy batches retry with the
  same names. A failed unlink remains in `loop.wake_cleanup` and cannot create another request.
- **Hub jobs** started through `jobs.add` (transfers, fetches, backups and environment builds)
  write `job.<id>.<nonce>` when they end.
- A wake of kind `git` (`git.<nonce>`: a command waiting for the hub's clone, "Commands on the hub") makes no pass: it makes the git
  step due now.

A scheduling pass requires a writable Hub database. If it cannot record actions, only previously requested hard drains can
still be enforced. If the job inventory cannot be read, the Hub skips dispatch, backups, pipeline advances and pending
queue operations until it can verify existing work. An incomplete observation cannot confirm recovery.

The next scheduled pass checks for a
retry wait ending (a failed task's, a resident worker's restart, a failed transfer's), a switch or an intent's deadline ending, an executor that could not be read (reported once
unreadable for `SITE_FRESH` while it holds claimed tasks), a fetched task the hub queue does not show as done yet (`FETCH_LATE`),
the end of the quiet hours. Each pass also checks how long ago each agent called: silent for `AGENT_REVIVE`, the pass starts it
again (`AUTO["revive"]`); silent for `AGENT_DOWN`, it is reported (`agent:<machine>`). Two agents of one machine taking turns (a
shared home on several login nodes, where the agent's lock does not hold) are seen by the file server, which keeps the last few
processes that called in the agent's `info.json`, and reported under the same problem.

Commands and manual pokes start a scheduling pass at the next poll (normally within one second).
A running pass finishes first. Background wakes gather for `DEBOUNCE` and wait at least `PASS_GAP` after the previous pass. A pass that finds the pass lock held elsewhere (exit `pass_busy`) is tried again after
`PASS_GAP`, its wake files listed by the pass that runs, so `taskq hub poke --wait` waits through it. A pass longer than `PASS_SLOW`
is reported (`health:slow`), and one still running after `PASS_MAX` is killed and reported. A pass that fails or is killed keeps its
reasons and is tried again after `CRASH_BACKOFF`, doubling each time (sooner for `taskq hub poke`).

The supervisor collects wake files and child exits before each decision. `hubloop.choose` selects at most one
writer, including publication or recovery. A progress or upkeep pass overdue by `PASS_EVERY` can take the slot
between two schedules even under continuous commands. A new command may then wait one extra pass.
Background passes are limited to `PASS_EVERY`. A timed-out writer keeps its slot until reaped.
Short deadlines use monotonic time. Calendar operations and saved timestamps use wall time.

Each child has a private result descriptor and round ID. `last_pass` records the first request, selection, startup and
exit times. Its `result` includes the verified observation time, duration, decision, reason and active claim count.
An unknown count preserves the last verified value. Only a successful schedule with a confirmed global decision
advances `loop.last_success`. Confirmed idle and deliberately disabled queues count. A missing inventory, unreadable
queue or failed assignment does not. `loop.blocked` explains the current obstacle. After `PASS_EVERY + PASS_SLOW`
without a decision, including at startup, the supervisor reports `health:stalled` independently. A progress refresh
cannot clear it. `taskq hub run --check` reports both liveness and scheduling, and its exit code tracks liveness alone.

The loop's own timers (last runs in `<state>/hub-run.json`, carried across restarts):

- **progress** reads active assignments in parallel every `PROGRESS_EVERY`. A change to an executor's claims reported by its
  Agent can request an earlier read of that site. The Hub samples hints at most once per `PROGRESS_GAP`. Only verified executor observations supply task state. The progress pass updates
  history and the console without scheduling, collecting GPU logs, launching work or sending notifications.
  History records only assigned tasks during this pass. With the console enabled, history and both Web documents
  share one projection of the whole queue. Otherwise only assigned tasks need a projection.
- **git** fetches pinned revisions every `GIT_EVERY` and checks candidates in temporary worktrees while passes continue.
  Preparation has a total `GIT_WAIT` budget. Standalone mode checks only the core. Preflight imports deferred modules
  and reads the database schema. It checks the same machine and repository rules as startup at the final installation
  path. Changes to the effective state directory or database require an offline migration. A bad candidate leaves the
  running revision in use. While setup, service replacement, ETA or heartbeat finish, the old revision can still run
  passes. Once they finish and the current writer exits, publication takes priority. It takes the pass lock, core update lock and any project
  update lock in order, rechecks identity, clean revisions and database, then journals the targets before moving either
  checkout. Recovery verifies the recorded storage paths and uses those pinned local commits even offline. The journal fences scheduling, clock launches
  and health confirmation until both live checkouts pass verification. The Hub then restarts in place.
  A changed core also runs `skills/link.sh`. A failed link is logged separately.
  Local changes, divergent history or commits ahead of the remote block the update and are reported. Each step's start, end and error go into `hub-run.json` (`git`). Checks that keep failing are reported after `GIT_ALERT`
  (`health:git`).
- **housekeep**, every `HOUSEKEEP_EVERY`: a `--housekeep` pass drops input file lists no record names, compacts the hub database and prunes old bundles on the hub.
- **heartbeat** fetches `TASKQ_HEARTBEAT` every `HEARTBEAT_EVERY` only when configured and scheduling is healthy.
- **eta**, every `ETA_EVERY` while passes succeed and a Slurm executor has a GPU partition: run `taskq site eta` in the
  background (stopped after `ETA_TIMEOUT`); the console shows its latest prediction for each queued job while it is younger than `ETA_KEEP`.

The loop records faults in `hub-run.json` (`loop.alerts`). A failure that prevents a pass from starting can be
reported independently, with repeated reports suppressed until recovery. A failed delivery stays eligible for retry.
Each check records its scope. Unknown observations retain the previous evidence. Only two confirmed misses retire
a problem. Only currently confirmed members count toward a notification group's doubling or escalation. Pushes follow `.taskq.toml`'s `quiet_hours` (hub time): in those hours only urgent problems are pushed, the
rest by the first pass after they end.

### Timings

The hub loop's and the queues' time constants, by name (`queue/proto.py` `TIMINGS`; `python3 queue/proto.py timings` prints this
table). This file and `../README.md` refer to them by name.

<!-- timings -->
| constant | value | what |
|---|---|---|
| `DEBOUNCE` | 3 s | merge background wakes for this long (commands and manual pokes skip this wait) |
| `PASS_GAP` | 20 s | minimum gap after a busy lock or before a background pass |
| `PASS_EVERY` | 5 min | hub run starts a pass this long after the last one started, whether or not anything woke it |
| `PASS_SLOW` | 10 min | a pass longer than this is reported: events waited behind it |
| `PASS_MAX` | 30 min | hub run kills a pass still running after this long |
| `CRASH_BACKOFF` | 1 min, 30 min | a pass that failed is tried again after the first wait, doubled each time up to the second |
| `AGENT_REVIVE` | 5 min | an agent silent this long is restarted by the next pass |
| `AGENT_DOWN` | 30 min | an agent silent this long is reported |
| `PROGRESS_EVERY` | 25 s | seconds between lightweight reads of active executors |
| `PROGRESS_GAP` | 3 s | coalesce Agent changes and leave room for scheduling |
| `SITE_PROGRESS_TIMEOUT` | 10 s | budget for one read of an executor's active assignments |
| `GIT_EVERY` | 5 min | hub run checks the core's and the project's origin for new commits this often |
| `GIT_ALERT` | 2 h | hub run reports failing origin checks once they have failed this long |
| `HOUSEKEEP_EVERY` | 24 h | daily upkeep: drop input file lists no record names, delete finished intents (`intents.prune`), compact the hub database, prune bundles |
| `BACKUP_EVERY` | 24 h | a backup machine's backup_paths are copied there again this long after the last copy started |
| `HEARTBEAT_EVERY` | 10 min | TASKQ_HEARTBEAT is fetched this often while hub run is healthy |
| `ETA_EVERY` | 30 min | hub run predicts when each Slurm executor's queued jobs start (taskq site eta) this often |
| `ETA_TIMEOUT` | 10 min | a prediction run taking longer is stopped |
| `ETA_KEEP` | 1 h | an older prediction is not shown |
| `RETRY_WAITS` | 30 min, 90 min, 270 min | a failure of a class in RETRY_CLASSES is run again on its executor after each wait |
| `WORKER_WAITS` | 0 s, 30 min, 1 h | a resident worker that failed is started again after each wait (resident.plan) |
| `XFER_WAITS` | 0 s, 0 s | retry waits for a failed transfer of one claim since the last bundle change (relay_flow.History.status) |
| `RETRY_KEEP` | 3 d | automatic retries further apart than this count from zero again |
| `DRAIN_FAILS` | 3 | this many different tasks failing on one executor within DRAIN_WINDOW (counted since its drain last changed; steps of one pipeline count once, classes in DRAIN_SKIP not at all) drain it (soft) with the reason and a pushed problem, until taskq drain <machine> --clear |
| `DRAIN_WINDOW` | 1 h | the window of DRAIN_FAILS |
| `STRANDED_WAIT` | 6 h | after this wait without a usable worker, relay.stranded returns an idle task with no progress to the hub queue or reports a problem for a task with progress |
| `BEAT` | 5 min | worker heartbeat interval |
| `MIN_LEFT` | 1 h | claim only with more than this many seconds remaining in the allocation |
| `STALE_BEAT` | 20 min | a claim whose heartbeat has not been renewed for this long is stale |
| `FRESH_LOG` | 15 min | a part log updated within this long counts as still running (not claimed) |
| `SITE_FRESH` | 2 h | executor state recorded by relay counts as current for this long; a machine with claimed tasks unreadable this long is reported |
| `FETCH_LATE` | 1 h | a fetch that succeeded this long ago while the hub still does not see the task done is reported |
| `PROGRESS_KEEP` | 6 h | PROGRESS_CACHE keeps points this recent |
| `AGENT_SKEW` | 5 min | an agent's signed request may differ from the hub's clock by this much (sync/agent_box.py) |
| `API_CACHE` | 10 s | seconds an answer also serves later requests for the same document and parameters |
| `API_LIVE` | 1 s | seconds a live transfer document may be reused |
| `API_TIMEOUT` | 1 min | seconds one document may take (it is not made then) |
| `API_WAIT` | 10 s | seconds a request waits for a new answer when the document kept may stand in (sync/web.py Documents) |
| `API_STALE` | 15 min | the oldest a document kept may be to stand in; Age (header): seconds since an answer began to be made |
| `GIT_WAIT` | 10 min | seconds a command waits for the hub's clone to have the caller's commit (TASKQ_AT) |
| `STOP_POLL` | 5 s | a worker looks for stop requests (taskq stop) of its running tasks this often |
| `STOP_WAIT` | 20 s | then it gives the stopped training this long to exit before SIGKILL, and releases the task |
| `UNREADABLE_WAIT` | 10 min | a task whose data disk could not be read is released and not claimed by that worker again for this long |
| `AGENT_STALE` | 2 min | a machine whose agent has not called for this long is unreachable: xssh exits 255 at once |
| `AGENT_CATCHUP` | 10 min | clock entries missed while the agent was down still run, once each, when due this recently (sync/agent.py keeps a copy) |
| `HUB_STEP` | 1 min | hub run's own step (taskq site setup when needed, its clock, the file server, hub-run.json) runs this often |
| `HUB_LATE` | 3 min | taskq hub run --check (the container's health check) fails when the last step is older than this |
| `JOB_KEEP` | 24 h | an ended job is pruned this long after it ended, unless it is the newest of its name and failed |
| `EVENTS_BACK` | 24 h | taskq events without --since, -n or --key reaches back this far |
| `INTENT_KEEP` | 24 h | rm and move give up after this long (a stop they made is undone); a directed move, this long after it was recorded |
| `SUMMARY_WINDOW` | 24 h | taskq status (monitor/summary.py): "due in the next" / "last" window |
| `SUMMARY_RUNS` | 30 d | finish estimate (taskq status, the overview): a step's typical run time is the median of its runs that ended done within this |
| `SUMMARY_PACE` | 7 d | finish estimate: the pace is the running task-hours per day within this |
| `PAUSE_WAIT` | 1 h | a pause still winding down after this long is a problem (site:<machine>:pausing) naming what it waits for |
| `META_TIMEOUT` | 10 min | a staging's file lists, checks and small writes (prepare_copy, no bulk data) may take this long plus META_PER_FILE per input file, at most META_MAX; then they fail and the staging is retried (only the push of the data itself may take days; its tunnel, sync/tunnel.py, stops after an hour without progress) |
| `META_MAX` | 2 h | the most META_TIMEOUT grows to |
| `STAGE_HOLD` | 1 h | a staging (or cleanup) holding an executor's staging lock this long is reported (site:<machine>:stagelock) until it lets go |
| `STAGE_POLL` | 30 s | a staging waiting for that lock asks this often whether the hub queue still wants its task (stopped or removed: it gives up) |
| `JOB_CANCELS` | 3 | this many worker jobs of an executor in a row cancelled by someone else before they started raise site:<machine>:jobs, until one of its worker jobs starts |
| `JOB_CUTS` | 3 | a task whose run was ended this many times by its worker job's end (cancelled by someone else, preemption) is stopped in the hub queue (site:<machine>:cut:<key>; taskq resume <key>); a time limit counts only with confirmed timing on the longest allocation; one full run (JOB_LIMIT_FULL) can stop the task at once |
| `JOB_END_WAIT` | 24 h | a worker job gone from the scheduler's list whose end state cannot be read yet is asked again each pass for this long |
| `PLAN_FRESH` | 35 min | a pass decision older than this explains nothing and drives no advice or forecast; taskq show and the console give only its time |
<!-- /timings -->

### Task queues

The hub queue and each executor queue are the same kind of queue (`queue/taskq.py`): `tasks.jsonl` has one task per line (nice `nice`,
arrival `order`, key, frozen `spec`, workspace metadata in `params`, and timestamp `added`, plus the protocol fields `recipe` and `exp`), `claims/<key>/` is a claim (heartbeat every `BEAT`, stale after `STALE_BEAT` without one), and
there are records for failures, skips, missing inputs, releases and stops. Each running worker also rewrites `usage/<worker>.json`
every `WORKER_USAGE_EVERY` seconds (`proto.WORKER_USAGE`: its tasks, its job's end, GPU, CPU and memory use, since when it is
idle, the tasks still only cleaning up (`cleaning`, each still holding its slot), why it is not claiming now (`gate`, empty when its
last pass did ask), whether it takes new work now and why not (`claiming`, `claiming_why`: a gate stops it unless the gate only
says its running work fills what it may add), when it last asked (`scanned`), and the most common reason its last `taskq next` left tasks unclaimed with their
count, a code from `proto.MISFIT`; a report without a field shows it as unknown) and removes it when it ends; the status operation hands the fresh ones to the hub, and the console's machine details join them with the Slurm job list.
Task states are in `proto.STATES`. The hub keeps the same
records in its database `taskq.db` instead of files (`queue/qstore.py`, tables `task`, `claim`, `mark`, `switch`, `intent`), each
edit one transaction; executor queues stay files. Only the hub queue has a master switch (the `queue` row of `switch`); an executor's
queue is always on (to stop a machine, `taskq drain`).

Submit freezes each step once. Its `spec` supplies the launch command, environment, device, resource limits,
output path and completion marker. New `params` hold only the workspace path, step token, step count, mount
metadata and optional display names. The hub stores references to shared values. Reading a task restores
its frozen definition without applying current defaults or rereading the pipeline. Plans retain their own
definitions after a task leaves the queue. Skip records are lines in one mark per
task in their original order. The Hub uses task keys directly. Only file queues and logs encode keys as filenames.
A submission is identified by its key and `added` timestamp. Priority can change independently. To change
a queued definition, remove the old task and submit again. `taskq site resend` verifies the staged inventory
and the executor's frozen definition before recording a missing acknowledgement. The relay does the same automatically
when admission lost its reply, even if the worker has started or finished. Verification cannot insert or replace a task.
The executor returns a structured receipt per key. A later edit checks the original executor submission time under
the queue lock. An unknown outcome keeps the assignment until a fresh observation resolves it.

The internal queue command `take` and the three lease edits require `--token -` and one line on stdin.
`worker next` accepts memory and device limits. CPU allocations remain the scheduler's responsibility.
Hub transfers run only as jobs. The job's private metadata holds its original assignment. The child verifies
the file identity recorded at launch, job ID, start time, PID and process birth, route, step and command
before using that identity. Recovery fetches use the original placement proof. Old transfer commands
with inline credentials must finish before switching. Keep records with no confirmed exit for inspection.

A Hub assignment names its executor in `assigned` and keeps its claim token until release.
For assignments, both `release` and `missing` use the same return transaction. An in-flight fetch or removal blocks either command before any input mark is written.
Local workers keep their distinct `worker`, `host` and heartbeat fields. Every `beat`, `release` and `missing` must carry the token of the lease it edits (the `token`
of the JSON line `next` printed, or the assignment's token): a call without one is refused, and an earlier round's or another worker's token
changes nothing. The worker gives it as `--token -` and writes it on the command's stdin, so it never shows in the process list. A worker that still holds
the task can be writing results. Missing, stale or mismatched observations show as `unobserved`.
Only a fresh executor report with no entry for the task can confirm that it is still being sent: a row there of another
submission, or one the Hub has no placement for, is `unobserved` with cause `unmatched`.
A placement is current when it has a claim token and staging time, holds the definition frozen at dispatch (`version` 1
and a `store`, plus `worker` when that differs, each read by the current definition reader and naming the placement's key)
and a boolean `accepted`: accepted with the executor's entry time (`remote_added`), or not yet accepted without one (a drop
may record the row it removes). Its generation is the token, staging time, entry time and frozen definition together; a
fetch checks it before listing results and again before the first Store write and at each receipt, and a placement being
removed is never fetched. An executor row is this placement's copy only when it is accepted and the row has that entry time; a not yet accepted
placement is confirmed only by the resend check above. Any other placement is reported (`site:<name>:invalid:<key>`) and
gets no progress, logs, worker, stop, resume, fetch or drop until it is handled by hand.
A report proves something only when it is readable, lists its tasks, is fresher than `SITE_FRESH` and, for a missing row, is
newer than the placement; anything else is unknown, never empty. A done assignment stays `unobserved`
(cause `publication`) until the Store confirms its results, judged exactly as the relay judges whether to fetch them: while the
executor's copy is claimed, running, held by a worker, of another claim or unreadable, or while a live placement has no
trustworthy report, the Hub waits and neither fetches nor reports it done. A retired assignment (no placement left) is held
only by a fresh report of a live copy. The workspace guard, `advance`, dispatch and `taskq wait` use this one judgement.
Readable is not writable: `taskq wait` reports a published step done at once, but its workspace takes the next step only once
the executor copy is retired too (no placement left). A copy still there, or one whose removal is unconfirmed, keeps protecting
the workspace for as long as it takes; `advance` then reports `ws:held:<next step>` after an hour, naming the copy or the
unpublished results, and never treats the wait itself as cleanup done.
A copy whose removal is recorded (`drop_pending` or `dropped` on its placement) is no live copy: the relay only retries that
removal, under the conditions it was first sent with, until the executor confirms it, and then releases the Hub claim and
retires the placement. The Hub blocks new workers for a claimable row and sends no resume, priority edit, fetch or failure
retry. A resident worker can win the claim before an idle removal reaches the executor. The executor then refuses the
removal, the Hub clears only the removal request and the next pass rechecks the copy. Once removal is accepted the row
cannot be claimed. An accepted copy that the executor no longer lists, with no Hub claim and no recorded removal, is
kept and reported for a check by hand.
Each task row also carries a main state (`main`, from `proto.TASK_MAINS`): waiting, transferring, running, stopped, failed,
done or cancelled, derived from the status word and kept in no column. It is `transferring` only while a Hub send or fetch job
runs for the same key, executor and claim token, started after the submission; `transfer` then names its direction. An active
`rm` or `move` intent, or a stop in progress, sets `control` over the last evidenced main state (none when the claim has no fresh
report). An unobserved task has no main state, only its cause. Every document carries `states`, the dictionary of main states,
blocked words, controls and causes, so the Web learns groups and order from the Hub; summaries count `mains`.
`taskq status --all --json` reads the Hub's `tasks` document (`proto.API_TASKS`, `proto.API_TASK`).
The CLI and Web use the same state codes, machine keys, fractional progress and Unix timestamps.
For result evidence, `taskq status --inventory` reports copies and logs under `proto.INVENTORY_*`.
The worker commands `status --json` and `collect --json` retain their frozen `proto.VERSION` framing.

A failure has one record: `release --failed` writes `failtail/<key>` (`proto.FAIL_TAIL_FIELDS`) with the reason given and the last 50
lines of the run's part log (each cut to 300 characters, about 8 KB at most; for progress bars only the text after the last carriage
return). While it is there the task is failed and nobody claims it; the worker keeps no other count of failures. The hub's check copies
it into the hub queue (with the machine), so it stays after the executor drops the task and its logs. `taskq show <key>` prints it, and
`--spec` with the failure and skip records; `taskq status` on an executor adds its last meaningful line (`; last failure: ...`) to
the task's line, and the hub's event and alert for the failure name it too.

`taskq retry <key>...` clears the skips and the failure record in the hub queue, and logs an `EV_RETRY_CLEAR` event from which
automatic retries count again; the event records the task's submission and the failure it cleared (`proto.RETRY_FAILURE`, no
log text). The next pass clears that same failure of that same submission in the queue of the executor holding the task, without
waiting for `RETRY_WAITS` and whatever its class, however long ago the retry was asked; a later failure, or one of a new submission
of the name, needs its own `taskq retry`. A failure has one identity everywhere (`proto.failure_id`: copying it to the hub once,
ordering old and new copies, an automatic or manual retry clearing it): the executor it was read from, a non-empty job and the exact
executor time (`occurred`). A record missing any of them, or holding one of the wrong type, matches nothing, not even another such
record: it is not copied, not retried automatically and never cleared on anyone's behalf; the alert and the command say so, suggest
no retry, and that record needs handling by hand on the executor. Writable mounts of such a task are still returned first. The
budget reset does not depend on it, and budgets are counted per executor. The
command says separately that the budget was reset, what it removed here, and whether the executor's failure will be cleared: only
when the Hub holds an exact copy of it. `taskq retry worker <machine>/<worker>` does the same for a resident worker whose restarts are
used up: a worker whose job failed is started again by a pass after each wait in `WORKER_WAITS`, then reported. `taskq retry <key>`
marks the observed failed attempts of the current assignment as retried in their terminal records. Each repair is
identified by the accepted row and the exact missing-input event. A scheduler withdrawal is recorded on the stop
request. Neither operation removes logs or counters. Only age-based pruning retires settled evidence after verifying
the original metadata reference, preserving the live retry budget and any unsettled traffic.

Commands that edit the hub queue (`submit`, `nice`, `rm`, `stop`, `resume`, `retry`, `proto.HUB_EDITS`) or write the hub
database (`note`, `notify`, `problems post` / `clear`) refuse to run inside a task's command when what they would write is the
executor's own copy (`TASKQ_TASK` set by `run_task.sh` and `TASKQ_ROOT` pointing at that executor root; `cfg.refuse_in_task`): there
`taskq submit` would silently go to the executor's queue, where the hub never placed it, and `taskq note` to a database nobody reads. Run them
on the hub without `TASKQ_ROOT` and `TASKQ_STATE`. The hub's own calls to executor queues (the relay) run outside task
commands, and a local executor's calls drop `TASKQ_TASK` with the other hub-only variables.

Claim order: lower nice first; within a nice, half-done tasks first (this machine has part logs and no failure record);
then arrival order. A `taskq stop`ped task is not claimed again; a worker
of the same queue running it stops and releases it within `STOP_POLL` + `STOP_WAIT`, while for a task the hub sent to an executor the stop reaches
the executor in the pass the command starts; `taskq resume` undoes it. After the release the entry stays in the
executor's queue as `stopped` (its results kept) and does not disappear. The Hub shows `stopping` while
the assignment or worker still holds the task. Check that a stop has finished by the "released" line in
`taskq events --source relay` or by the hub queue's state. Resumed before the release, the task continues on the same executor;
resumed after it, the next pass deletes the executor's copy and its results and the hub queue dispatches the frozen step again.

Operations that need more than one pass are rows of the hub database's `intent` table (`queue/intents.py`), advanced by every
pass before sending (rm intents again after it) and each change of state logged as an `EV_INTENT` event; `taskq intents` lists
them, `--drop ID` gives one up and undoes the stop it made. An intent not finished by its deadline (`INTENT_KEEP`) expires and undoes its stop;
it is reported once (`intent:<id>`) unless it is a move whose task already waits free in the hub queue, stopped by no one: then only
the pin to its target is lifted, and the task goes wherever it can like any other.
The daily upkeep deletes finished intents older than `INTENT_KEEP` (`intents.prune`; the newest directed move that still names
its task's current claim stays), so `taskq intents --all` shows only about the last day; the event log keeps every intent's
full record (`EV_INTENT` events in `taskq events`).
Only one removal or move can control a submission at a time. Cancelling it preserves an independent manual stop.
File queues support local removal, stop and resume. Moves and intent changes require the Hub database.
- `taskq rm` of a task in use: stopped at once in the hub queue (the next pass stops it on its executor), removed once released;
  resuming it or replacing it with a new task of the same name cancels the removal. The intent checks the original task and its
  own stop record together. Older intents without those identifiers are dropped and leave the stop for manual review.
  Unclaimed tasks are removed at once. Use `-n` for a preview. Every removal from the Hub queue ends the removed submission's
  history in the transaction that deletes it, by its key and exact entry time, or nothing is removed: one last progress sample
  with no state, progress or site and `closed: true`, worded `done` when its results are in the Store and its history has not
  ended done yet, `cancelled` when this user removal takes an unfinished one. Stops, moves, retries, executor cleanup, dry runs
  and refused or revoked removals record nothing. Only the last valid sample can end a submission. An earlier done followed
  by a return to waiting cannot override a cancellation. A history that already ended is not written again, and a later submission of
  the same key does not inherit it. `taskq progress --key <key>`, `taskq show <key>`, the Hub's `task` document and
  `taskq wait` read back only that submission's own end: a key no longer queued shows its latest submission (by its queueing
  record or its samples) as `cancelled`, `done` or `unknown` (removed with no end recorded), never an older submission's end;
  `wait` reports the end of the submission it follows, and a key already gone when it starts as gone, saying how its last
  submission ended. The closing sample is no completion and no observed time: an interval running then ends at its last
  running observation (none when that lies before the window), so a cancellation adds no GPU hours and a completion first
  seen at its removal is not counted at the removal time. The Hub's `history` document counts every cancellation of each window
  and lists the latest `HISTORY_CANCELLED`, each marked whether it is still its key's latest submission; the console links
  only those to the task page.
- `taskq move <key> --to <executor> [--restart]`: stops it where it is, resumes it once released, and `refill.choose` sends it only to
  that executor (`intents.only`) until it is assigned there. A task half-done elsewhere needs `--restart`. The target must pass
  the same configuration checks as a new assignment (`refill.eligible`). Moving clears its skip record for that target.
  Replacing the task under the same key does not transfer a move or its stop to the replacement.
- A directed move (`direct`, written by the pass, see "Machine table"): no stop; only its target may take the task. A `rm` or `move`
  replaces it, so does a newer directed move. It ends without an alert.

### Jobs

A job is a command a machine runs detached, with its own record in a jobs dir (`queue/jobs.py`): the hub runs its transfers,
fetches, backups and env builds as jobs in `<state>/jobs`, named `<step>:<key>`, and a resident executor runs each
worker as a job in `R/state/jobs`, named by its worker id. At most one job of a name runs at a time. The command waits until its
pid record is published; an earlier stop request cancels startup. A job ends done, failed or
stopped; one whose processes are gone without an exit code (a reboot) is lost, and its owner starts it again (a worker once there is
work for it) without counting a failure. Ended jobs are pruned `JOB_KEEP` after they end, except a name's newest failed one, which
stays until that name runs again or `taskq retry <key>` removes it. `taskq jobs [<machine>]` lists active jobs and the latest unresolved failures. Add `--all` to include history. `taskq jobs log <id> [<machine>]` prints one's output. `taskq jobs stop <id>`
verifies Hub ownership, directory and job identity before stopping the job and its children. TERM to the process group its command leads, KILL to what is left
after `jobs.STOP_WAIT` seconds (a job that ended leaving processes behind has those stopped); an executor's workers stop with
`taskq drain`, which lets each worker stop its own trainings.

### Workers (consume.py) and consumers

A bundle packs the worker and its execution policies into one executable Python zipapp, `worker.pyz`.
It requires Python 3 and the other runtime files in the bundle. Inspect with `python3 -m zipfile -l worker.pyz`.
The small `consume.py` launcher runs it; `consume.py --dry-read <pid>` only checks a handoff (below) and starts no worker.

On the hub, `taskq show KEY --log` and the web console show the latest snapshot of the active task's own output.
Each executor probe returns up to `LIVE_TAIL_LINES` lines per task and
`LIVE_TAIL_LIMIT` bytes of text per site. The next successful probe replaces the snapshot. Check the timestamp
if the site is offline. Explicit `--data` and JSON output keep the original history format.
TaskQ filters common token and password patterns in snapshots and new failure records. This filter can miss secrets.
Keep secrets out of program output. Original logs remain on the executor for progress and recovery.
Fetching results still copies full part logs to the store.

A worker is `queue/consume.py` (`queue/worker_start.sh` activates the machine table's `worker_env` the same way as a task's env, and
starts it; without one it runs on `python3` from PATH, and GPU fill needs `worker_env`): it claims tasks from this
machine's queue, starts `queue/run_task.sh`, collects exit codes, sends heartbeats, stops and releases. `run_task.sh` activates the env
from the spec, sets env vars and runs the command in its private workspace copy, writing output to the part log.
The command must resume from its checkpoint after a release. A spec may hold tokens in `vars`, so it
never goes on a command line, which any user of the node can list: the worker starts `run_task.sh --stdin` with the frozen spec
(one JSON object) on stdin (from a file only its account can read, already unlinked), and `run_task.sh` hands it to `spec.py` on stdin.
`taskq worker next` replies with one ASCII line, a JSON object with the fields `proto.CLAIM_REPLY` (key, claim token, frozen spec);
it is private to the worker of the same bundle (a worker always runs its own bundle's `taskq.py`), and only `spec.py` writes and
reads it (`claim_reply`, `read_claim`). A reply that is cut short or malformed is refused as a whole and its text is not logged;
with a readable key and token but an unusable spec the run fails as an invalid frozen task.
The worker log records only the task name. Training never outlives its task: the
command runs in its own session, whatever it leaves there when it exits is stopped, and a watcher stops the training once the worker
that started `run_task.sh` is gone (killed) or `run_task.sh` itself was killed, so a killed worker never leaves training on the GPU
for a new worker to stack another task onto. Stops the worker sends itself (`taskq stop`, its own stop signal,
a claim taken over) release the task without a failure; a task whose training or `run_task.sh` dies of a signal the worker
did not send (an out-of-memory killer, an admin) is released as a failure, which the hub retries as `killed` (see "Failures").

#### Env vars of workers and tasks

A worker inherits these from its launcher, `run_task.sh` from the worker, and the task's command from `run_task.sh` (names in
`proto.RUN_ENV`, the `TASKQ_*` ones in `proto.ENV`):

| env var | set by | meaning |
|---|---|---|
| `WORKER_ID` | the resident worker command (`sites/mtab.py` worker_env) | the worker's name, `<machine>-<worker>`; a Slurm worker takes its job id instead |
| `WORKER_DEVICE` | the resident worker command | which tasks the worker claims: `gpu` (unset) or `cpu` |
| `CUDA_VISIBLE_DEVICES` | the resident worker command | the worker's GPU (the machine table worker's `gpu`) |
| `TASK_KEY` | the worker | the task's name |
| `TASK_JOBTAG` | the worker | the job name in the part log name and first line: the worker's name, plus `-<start time>` for a resident worker; `run_task.sh` does not start without it, and its training stops once the worker is gone |
| `TASK_PART` | the worker | the part number in the part log name (`1`; unset: `1`) |
| `TASK_CPUS` | the worker | cores for this task: the worker's cores divided by its slots |
| `TASKQ_DATA`, `TASKQ_LIB` | `run_task.sh` | the data dir; the core's `queue/` (the core's `bin/` comes first on `PATH`) |
| `TASKQ_PROGRESS` | `run_task.sh` | where the task's command may write its progress: `<out>/PROGRESS.json` |
| `TASKQ_TASK` | `run_task.sh` | the task's key; with `TASKQ_ROOT` set, hub queue and database edits from the command are refused (see "Task queues") |
| the step’s `vars` | `run_task.sh` | exported in the command subshell |

`RUN_TASK_STOP_WAIT`, `RUN_TASK_BOSS_POLL` and `WORKER_TEST_GPU` replace timings and GPU records in tests only. The shell
variables `spec.py shell` prints for `run_task.sh` (`TASK_CMD`, `TASK_OUT`, ...) are in `proto.SHELL_VARS`.
`run_task.sh` runs the command once: the worker checks the GPU before claiming and handles a failure. Use `device` to choose a CPU or GPU worker.

#### Workers and agents

The agent runs commands from the hub on the executor. On a Slurm login node it submits and inspects jobs.
Each allocated job starts one worker on a compute node. A resident machine starts workers directly.
Each worker claims from its local queue and can run several tasks, up to its slot limit.
Each task gets one runner and a separate training session. GPU fill adds a memory pad helper and idle matrix multiplication in a Slurm job.

The worker renews adopted leases before probing resources. It checks for exits and stops, retries outstanding
settlements and only then fills free slots. A launch veto ends that round of claiming. Queue operations have
deadlines so other slots can keep renewing. Failed configuration and unreadable controls block new claims
while the worker continues to supervise active sessions.

The runner checks the staged workspace and read-only inputs, then rechecks the lease, stops, drain,
time remaining and pinned environment before starting the command. A missing private workspace or an
uncertain disk check defers the task. Only a confirmed missing input requests restaging.
A successful command can publish completion only after the training session is confirmed empty.
Each claim becomes one run as soon as the reply holds its token, before any process starts, and every way it ends (a veto,
a stop before launch, a launch error, an exit) settles it once. A stop is only a request: the worker records the first reason
and its time, signals every stopping run at once, and escalates each by its own deadline while the others keep their heartbeats.
The training reports its session number with its leader's start time (`TASKQ_SESSION_FD`). The worker signals a session only
when its leader still has that start time or is gone (then only members of that session can hold the number); a failed or partial
`/proc` read, or a leader whose start time was never recorded, leaves the session unverified, never signalled and never taken as
ended, and a number now held by another process proves the old session empty. It keeps supervising (and heartbeating) a run until
its session is verified clear, also when it shuts down. While it waits, its usage report carries `stopping_since`; once that is older than
`GIVEUP`, the hub lists the problem `site:<machine>:stopping:<worker>`. To give up on such a session, kill the worker with SIGKILL:
nothing is released, and its claims expire after `STALE_BEAT` and run again. A failure the runner reported before a stop stays a
failure. For a mounted step the last lease check, input check and launch registration share the queue lock.
The launcher holds a fresh nonce privately and passes it back over stdin only after reaping the training session.
`finish-run` checks the original lease, executor submission, directory and launch under the same lock.
Success replaces the launch hash with a completion proof. Failure clears that launch. An unconfirmed session
retains its launch evidence. Files created inside the copy cannot mark execution successful.
The worker settles each result against its original claim token. It retries uncertain writes for a limited
time without renewing finished tasks.

When `current` names another bundle, the worker hands its running tasks to the new bundle's worker: it stops claiming (its gate
reads "waiting to switch to new code"), and once a slot is free or every task it holds is only cleaning up, and no result is still
being delivered, it runs the new bundle's `worker_start.sh --probe`, which activates that bundle's worker env and dry-reads the
handoff (`TASKQ_HANDOFF`, `proto.HANDOFF_TOP`, sent on `TASKQ_HANDOFF_FD`, the sender named by `TASKQ_HANDOFF_PID`) with the new
`consume.py`: the version, the count and every task's fields, and that each `run_task.sh` still running is the sender's child. Only
when the new side accepts the very same handoff (its digest) and nothing changed since does the worker exec the new bundle with it;
the new worker checks it again and adopts the tasks without restarting them, then checks each session's start time before it
signals or counts it. Idle and busy switches both require the v2 launcher probe, the original launch environment and the exact integer task count.
A supervised command starts only after publishing its session leader and positive birth time. A missing birth is never reconstructed.
Worker handoff requires compatible disk formats. A format change requires the coordinated cutover below.
Any failed check of the new bundle (its environment, its probe, a refused or unreadable dry read, the exec) holds the worker: it
keeps supervising and renewing what runs, claims nothing new, gives the reason as its gate (said once, again only when it changes)
and reports `held_since`, and tries again after a short wait; the hold ends when `current` names a bundle it can switch to or its
own again. A held worker with nothing running or being delivered ends ("new bundle unusable; ending") instead of waiting to idle
out. Held with tasks running past `ERR_MAX`, it is the problem `site:<machine>:held:<worker>`.
A worker started with a handoff it cannot read adopts nothing, claims nothing and exits once nothing runs.

| Policy | Responsibility |
|---|---|
| `slurm` | in a Slurm job: job id as the worker name, concurrency from the jobs entry's `slots` (read when the job starts, default 1), CPU and memory limited by the allocation, job time limit, exit after an idle period or after tasks fail shortly after start |
| `resident` | resident worker (a job named by its worker id): worker id as the name, cores and concurrency from the machine table's worker, exit after an idle period (exit 0, a pass starts it again when there is work for it) |
| `gpu_fill` | with GPU fill: request room before training and credit the memory pad once on single-GPU allocations; while nothing runs and the queue has no claimable task, run matrix multiplication on the selected GPUs and stop it before starting a task or shutting down |
| `drain` | `taskq drain` (the hub writes `ROOT["overrides"]` over there): while this worker or its whole machine is drained, claim nothing; `on`: stop and release current tasks and exit 0; `soft`: exit once nothing runs, except under an automatic drain, where the worker's idle rule decides (a Slurm job waits up to `TASKQ_IDLE_MAX` for it to clear); an entry past its end time no longer counts |
| `gpu_idle` | claim only when, on every GPU in `CUDA_VISIBLE_DEVICES` (by index or UUID), others (all memory in use except this account's compute processes) hold at most `GPU_OTHERS_MB` (1024) MiB and utilisation is at most `GPU_OTHERS_UTIL` (10) %, both for `GPU_QUIET` (900) seconds in a row. At startup the worker counts continuous idle samples from the machine’s `gpu_log` up to the current live check. Historical samples count all used memory. Only complete rounds for the selected cards since boot count, with gaps of at most `GPU_SAMPLE_GAP` (90) seconds. Without usable history the worker observes the full interval itself. It skips the wait right after its own training ends and checks only memory while one runs. A missing or unreadable live probe blocks claims |
| `gpu_share` | count all sessions still holding a slot. Allow sharing only with fresh samples from each GPU since the last start, low utilisation and at least half of memory free |

How many tasks share a GPU and when to top up follow only this live state, never a model classification.

#### Executor types

A machine's `scheduler` names its executor type, a module registered in `sites/executors.py` (`TYPES`: built-in `resident` ->
`sites/resident.py`, `slurm` -> `sites/slurm.py`). The core reaches a type only through `executors.of(name)` / `executors.get(type)`;
`taskq check` accepts only registered types. Each type provides (full signatures in the `sites/executors.py` docstring):

| name | used by | what |
|---|---|---|
| `RESIDENT` | `taskq check`, `taskq status` | workers are resident, one per `workers` entry (slots); only such types may write `workers` |
| `check(name, m)` | `taskq check` | problems with the fields this type needs |
| `workers(name, m)` | `mtab.workers` | worker list |
| `read_status(A)`, `parse_status(name, raw)` | `site_ops status`, `relay.remote_status` | read scheduler state inside the executor bundle and parse it on the hub (`jobs`, `squeue`) |
| `plan(name, rs, run, *, demand)`, `describe(sub)`, `start(name, subs, run)` | `relay.topup`, `taskq plan`, `relay.submit` | choose workers given the queue and worker demand (with its drained workers), describe the plan and start workers |
| `cards()`, `capacity(name, rs)` (optional) | `site_ops status`, `refill.capacity` | card totals read at every status; fixed hardware per worker (`gpu_mem`, `mem`) they prove; never free memory or one node of many |
| `job_ends(name, rs, known, run, now)` | `relay.job_fate` | report worker jobs that ended and the tasks they held |
| `env_launch(name, m, minutes)` | env builds (`sites/envs.py`) | how a build runs on a CPU there (None: nice, no GPUs, time limit) |
| `worker_cmd(name, w)` | `taskq machines show` | the command that starts a worker, or None |

Worker demand is one match per pass (`refill.demand`, computed in `relay.topup` and passed to `plan`): each staged unclaimed
task there is tried against each worker of the executor by the worker's own rules (device, one slot's CPU and memory against the
task's needs, the environment and its pinned version); a task may match several workers and is bound to none, the worker still
claims it with `taskq next`. On the hub a resource the worker does not declare is not a limit, and a GPU memory limit counts only
where the type's `capacity` proves it from the card totals (`cards`) every status reading carries, with or without `ui_proxy`,
and on a resident executor the memory its workers measured for their claim scans (`mem_limit` of a fresh usage report whose scan
result is known, `refill.reports`) is a limit too; otherwise the worker stays a candidate. At the claim the worker must prove each resource a task requires: it reads its memory
(the allocation, capped by every cgroup, divided by its slots) and its smallest card's total again at each claim, and skips a
task whose requirement it cannot prove (`unproven`) or that is larger, then claims the next one. The proven limits of a pass also enter its eligibility answer
(`refill.static_options`), so dispatch, `taskq move --to` and the return of stranded tasks all treat a proven shortfall as an
executor the task cannot run on. `plan` starts workers only for a worker with matching tasks; when
tasks wait that no worker matches, its reason names the most common mismatch (`proto.MISFIT`) and the count. The same codes come
back from workers: `taskq next` prints the refusals of a pass that claimed nothing (`proto.NEXT_REFUSED`), and the worker writes the
top one into its usage report, shown in the console's machine details. When a worker's fresh report keeps refusing as `unproven` (idle at least a report interval),
`refill.capacity` marks that worker's template unproven: a task needing a figure it has not proven fails `worker_fit` there like a
shortfall, so the same eligibility answer keeps it off that executor once every worker of its device is measured too small or
unproven, `stranded` hands back an idle copy sent there, directed moves count no free slot there for it, and `plan` starts no
more workers for it (its reason names the `unproven` count). A stale report, or one without a known scan result, proves nothing.
The template is the one the reporting job runs as the hub reads it (`worker_jobs`); a report from a job the hub has not read
(its listing failed, or the job is newer than it) applies to every template of its device.

#### Workers in Slurm jobs

Each pass, `slurm.plan` checks GPU tasks the configured worker can claim or has already claimed. It fills each QOS long enough
for at least one such task, so queued jobs accumulate queue time while training runs. The account's current jobs and configured
reserve count against that quota. If a count is unavailable, the hub reports the problem and retries on a later pass.
Slurm executors run only GPU worker jobs. CPU tasks go to resident CPU workers.
Each job is `sbatch R/code/current/.../queue/worker.sbatch R/code/current/.../worker_start.sh`, every option on the command line (a script
file, not `--wrap`: one cluster cancels every job without a script after an hour in the queue); `current` is resolved
when the job starts, so it uses the bundle of that moment; a running worker switches to a new `current` as in "Workers".

How worker jobs end (`relay.job_fate`, the executor type's `job_ends`): each pass follows the account's worker jobs in `squeue` (the
names `slurm.jobname` makes) and the tasks each held while running. For those gone from it since the last pass, one `sacct` call per
executor reads the end state, and each job is one event (`proto.EV_JOB_END`, `taskq events --site <machine> --kind job_end`) in
plain words: cancelled by you, by the system (root) or by another user, before it started (after how long in the queue, with
Slurm's reason) or after running how long; time limit; preemption; node failure; out of memory; ended by itself; failed with its exit
code. A job `sacct` cannot tell about (not installed, accounting off) is asked again each pass for `JOB_END_WAIT`, then recorded
with its end unknown. When the last `JOB_CANCELS` worker jobs of an executor were all cancelled by someone else before they started,
the problem `site:<machine>:jobs` gives the last one's reason, until one of its worker jobs starts. A task whose run is cut by its
job's end (cancelled by someone else, preemption) counts it; at `JOB_CUTS` it is stopped in the hub queue
(with the reason `proto.JOB_CUT_WHY`). A time limit on a shorter allocation, or without confirmed timing, is inconclusive.
On the longest allocation it can stop the task at once (`proto.JOB_LIMIT_WHY`) if the run held
at least `JOB_LIMIT_FULL` of the job's run time. This interval ends at the `sacct` end time, not when the hub noticed it. A run the worker took later in the job only counts towards
`JOB_CUTS`, since a whole job may still fit it. Either way the problem `site:<machine>:cut:<key>` stands until `taskq resume <key>`,
which starts the count again. Your own cancels and node failures are not counted, nor a time limit or preemption after which the task
reports more finished epochs than at its last cut (its next run continues; one that restarts from zero counts). Relay state `jobfate` keeps, per executor, the
jobs followed, the run of cancels and the count and finished epochs per task.

### Sending tasks: relay -> refill.choose

There is one entry point for sending tasks: each pass calls `run_all` in `queue/relay.py`. Each pass:

1. **Read** (`prepare`). Each executor not paused (a pausing one is read) reports its queue, task progress, jobs, free space, environments and
   bundle through `site_ops status`. Refresh that report after pushing a bundle or freeing space by removing cold inputs
   below the first `budget` threshold. If the refresh fails, keep existing claims and skip new assignments there.
2. **Per-machine actions** (`reconcile`, `plan`). Match each report to the same hub placement records used for scheduling.
   - not yet in its queue -> `stage` (start `taskq internal stage` as a hub job: the store sends the input files not there yet, then
     the hub checks they are all there and adds the task to that queue);
   - queued or training there -> keep the Hub assignment until release. Workers renew their own local claims.
     Once the worker releases a finished task, `fetch` returns its results to the Store for verification.
   - verified on the store -> release the claim and drop the executor's copy. A newly fetched result
     carries an acknowledgement of its exact placement and file listing, written by the Store after durable publication.
     Lost replies replay that receipt rather than republishing the same result. A legacy Store that cannot acknowledge the
     generation must update its bundle before the executor's copy is dropped;
   - failed there: keep the claim and follow the retry policy (see "Failures" below): `forget` there once its wait has passed, or report
     it; `forget` at once when a `taskq retry` of this submission named this failure (`EV_RETRY_CLEAR`;
     not counted as an automatic retry); a failure record there that the hub queue does not have yet and that no such `taskq retry`
     covers -> `failtail` (copied into the hub queue, then `EV_FAILED` logged);
   - stopped in the hub queue, stop undone, nice changed -> `rstop`, `rresume`, `rnice`; missing inputs there -> `restage`. These
     follow `taskq stop`, `rm`, `move`, `resume` and `nice`, which change only the hub queue; `rnice` sets only the stored nice of a
     task queued or running there (a running task keeps running); `taskq nice` changes only the hub queue, so a value set while a
     pass runs reaches that queue at the next pass;
   - stopped in the hub queue before it reached that queue: the staging does not send it (it asks the hub queue before the transfer,
     every `STAGE_POLL` while it waits for the executor's staging lock, and again before placing and adding), and the claim is
     released only once its staging has ended;
   - its spec refused by that queue at staging (an explicit `spec_refused` reply to `queue`) -> the staged inputs are
     dropped and the claim is released without counting a failure; that executor does not take it again until it switches bundles
     (relay state `refused`, also listed as `held` per machine in `taskq status`); bad there (its bundle cannot read the queued spec)
     -> released without counting a failure and dropped there, to be sent again with a fresh spec;
   - in that queue but no longer assigned to this machine in the hub queue (released, assigned elsewhere, removed): running -> stopped when the hub queue still has the task, otherwise reported;
     finished -> `fetch` first, and `drop` only once the store has the results; otherwise stopped or dropped there;
   - a failed `stage` / `fetch` / `restage` (mostly not the task's fault: tunnel down, busy disk timing out) is queued again by a pass
     after each wait in `XFER_WAITS` (from the failed run's end), and reported once those are used up, counting failures
     for the same assignment and operation since that executor's last observed bundle change; stopped by hand is not retried; an old failed one queued again later is not reported by a pass. Input work
     for one executor (`prepare_copy`, then `send` and a second `prepare_copy` only for missing files, and cleanup's `gc`) runs one at a time (a lock per executor on the hub), so
     stagings sharing files do not send the same file twice and cleanup never removes a file a staging has just found there. The
     Store inventory and result listing get `META_MAX`. Each copy check gets `META_TIMEOUT` plus `META_PER_FILE` per file, at most
     `META_MAX`; running out fails the stage, which is retried as above. Only the push of the data may take days (its tunnel stops
     after an hour without progress). The holder of that lock writes its task, pid and start into the lock file; held longer than
     `STAGE_HOLD`, it is the problem `site:<machine>:stagelock` naming the task (or the cleanup), until it lets go.
3. **Assign** (`assign`, `refill.choose`). The participants are the free tasks and the copies competing to run again where
   they are (a resume, a retry, a first staging of a claimed task: `relay_flow.Candidate`), sorted once by lower nice, then
   existing progress, then arrival order. Previous copies, store results and workspace facts are checked first, before any
   capacity: one reading per pass (`ws.Facts`) of the workspaces and Store sources that staged or claimed steps hold, the frozen
   plans and the done markers, so a step whose upstream is not done or whose workspace or source is held waits with that
   reason whatever room there is, and takes no slot, reservation or displacement. Exclusive use of a workspace or a written
   source is then granted in the priority order over all executors (`ws.Exclusive`), only to a step that is placed or waits for
   room (a full queue, a displacement, an env build, an executor not read); a step that cannot go anywhere takes nothing from the
   next. Each participant gets one decision for this pass (`take`, `admit` for a competing copy, `envbuild`, `wait` or `error`),
   and only a chosen one is charged a slot and disk space. A bad spec affects only its own task.
   `taskq show KEY --json` returns the same `why` object as the detailed Hub task page.
   Its `placement` belongs to that submission. The optional `placement.why` gives an overall reason,
   and `placement.by_site` pairs machine keys with reasons. Each reason has a `code` and its parameters; `full` carries the
   device, the ready slots taken, the limit and `yields` (the nice of the least urgent waiting copy a more urgent task may take
   the slot from). `placement.targets` lists the executors this task is allowed to go to in that pass (`refill.targets`).
   The CLI and Web format these separately. Retry times and the last placement time are Unix seconds.
   A decision about a claim the task no longer holds is not attached; a chosen executor the task is still unassigned on reads
   `not_taken`, never as planned or done. `why.brief` is the one actionable sentence the default views show (`full_all`: every
   executor at its limit; `wait_site`: the hub continues a copy by itself; `stale_plan`: the decision is older than
   `PLAN_FRESH`, so only its time is shown and it drives no advice or `dependencies` word). `taskq show` suggests `taskq nice` only when a less urgent copy holds a slot it
   could take, or another task of the same device waits ahead of it for the same executors.
   The scheduler, worker and Slurm simulation compare RAM in MB. GPU memory limits use GB.
   - `refill.eligible` checks the frozen spec against each machine's workers of its device, per-slot memory and GPU memory, and
     configured environments.
     A move pins the target. Progress on an executor pins the task to its holders unless the move requests `--restart`;
     progress on the Store does not pin.
     If every remaining executor skipped the task, the hub reports `tqblocked`.
   - Prefer a ready environment, then a free slot, then machine order. Each executor is tried once without side effects
     (`Site.trial`) and the chosen offer carried out once (`Site.commit`). A trial needs an undrained matching worker,
     an executor queue that hands out work (`refill.claim_refusal`: not refusing claims for its on-disk format, no unreadable
     rows; the same evidence gives that executor no worker demand), a queue that accepts the spec and room under `ready` for
     this worker kind. A resume or retry of a copy there competes the same way; when it is refused, its `placement` (with
     `claim`: the executor and claim time) stays with that submission and claim while the copy is stopped or failed, and
     `taskq show` says the hub continues it there by itself (action `wait_site`) instead of suggesting a resume. A missing workspace environment can
     trigger a build. A worker that claims an excess task before the conditional stop or removal keeps it.
   - `queue/budget.py` reserves inputs and remaining output on each filesystem, keeping at least the second `budget`
     value free. Executors share one budget when their machine table entries name the same `volume`, or else when they have
     the same ssh name and report the same device (one that reports no device shares with none); shared inputs count once per executor. A new task is charged its inputs and
     output; a first staging of a claimed task its inputs (its output is already reserved); a restaging only the missing
     shared inputs; a resume or retry nothing. A copy on that filesystem whose writes cannot be ruled out keeps new transfers
     there waiting, and the reason names it and the evidence still missing: a running input transfer, an executor row without
     its hub record, a copy the executor has not accepted, an entry time that does not match the record, a
     removal not confirmed, or (for a claim with no executor row) an unreadable hub job list. A claim with no executor row and no running
     transfer blocks nothing.
     Pending returns still reserve disk. Before sending data, staging checks free space again against the actual missing
     files.
4. **Do** (`finish`). Recheck the task instance and requested change before assigning it or editing the executor queue.
   A resume or retry also rechecks, right before it is sent, the live controls a new take checks (`switches.assignment_block`:
   queue off, pause, drains of the machine or of every matching worker).
   Before starting workers, check that claimable executor tasks still have matching hub assignments. Each executor type
   plans its own starts. Resident workers need a staged task they can claim, no active job of their own and no
   outstanding restart wait. Slurm can also queue successors during training.

#### Failures

One policy, at the hub (`relay.plan`), by the class of the failure record (`proto.fail_class`: the first of `proto.FAIL_CLASSES` whose
pattern its log lines or reason match; none: `error`):

| class | what the hub does |
| --- | --- |
| `killed`, `oom` (`proto.RETRY_CLASSES`) | keeps the claim and, after each wait in `RETRY_WAITS` (measured from the failure or the last retry), requests a conditional executor failure clear there (clears the failure record, so a worker there claims it again and resumes from its progress); once they are used up, a problem that needs you |
| `stall`, `missing`, `error` | keeps the claim and pushes a problem at once (`taskq show`, then `taskq retry` or `taskq move <key> --to <executor>`). The `stall` class identifies historical failure records |

`proto.EV_RETRY` events count the retries since the last `taskq retry` (`EV_RETRY_CLEAR`); retries further apart than `RETRY_KEEP`
count from zero again. `RETRY_KEEP` limits only this budget, never a manual request. When `DRAIN_FAILS` different tasks fail on one executor within `DRAIN_WINDOW` (counting `EV_FAILED` events
since its drain last changed, excluding `stall` and `oom` in `proto.DRAIN_SKIP` and counting steps of one pipeline once),
the hub drains it (`soft`, by `proto.DRAIN_BY`, with the keys as the reason): running tasks finish,
nothing new goes there, idle workers there claim nothing but exit only by their idle rule (a Slurm job that starts meanwhile keeps its
place for up to `TASKQ_IDLE_MAX`, so clearing the drain by then loses no queued job), and a pushed problem stands until
`taskq drain <machine> --clear`. A live task retains its claim even without log or output changes. After `quiet_min`
(default 30 minutes) without observed CPU, I/O or output changes, the worker checks per-process GPU activity
and reports inactivity on its heartbeat. This warning never stops the task. Real exits, explicit stops, loss of ownership
and job deadlines still apply. Historical stall events remain readable. A
Slurm job whose tasks fail shortly after start (two failing within 10 minutes of starting, inside an hour) stops claiming and ends,
so one bad node stops without draining the whole cluster; a resident worker keeps claiming and relies on the hub's drain. When the worker's own cgroup (a Slurm job, else its session) counted OOM kills since a run
started (`memory.events`, or `memory.oom_control` on cgroup v1), the failure reason says so, and the failure
is classed `oom`: a data loader killed for memory often leaves training waiting instead of failing.

If an executor no longer matches the spec or all matching workers are drained indefinitely, `relay.stranded` waits
`STRANDED_WAIT` from the claim or latest applicable switch (`refill.blocked`, the strictest drain on each matching worker, and
`refill.openings`: the drains wait while any matching worker opens at a known time). It returns an idle assignment to the hub queue only if
there is no progress on the executor or store and no transfer or other edit is pending. An existing executor copy
must pass the same idle check as a capacity withdrawal. A task with progress stays there and `site:<executor>:stranded:<key>`
suggests how to clear the drain or use `taskq move <key> --to <executor> --restart`. A timed drain, such as a worker
window, waits for its end. On a pausing executor `relay.stranded` brings back each assignment as soon as nothing
there can write it: an unstarted or unpublished one by `withdraw` (an input transfer under way is stopped first), a half-done or
interrupted copy by `rhold` (held ready, partially fetched to the store, dropped, then released), so it keeps its key, `added`,
`nice`, order and verified store progress and runs elsewhere by the usual choice. A copy a worker still runs waits for the hard
drain to stop it; an input copy a worker holds waits for it to let go. `relay.stranded` only acts on an executor read this pass, so an executor
not read keeps its Hub assignments: its workers may still run them, and only that executor holds the claim. When an executor is read again,
the claim generation decides: a copy whose Hub claim is gone or has moved is stopped if it runs and then removed (`orphan`
in `relay.plan`), and no new worker starts there while it could still claim such a copy (`unsafe_worker_targets`). A copy
that finished meanwhile keeps its results until checked, as for any copy whose claim has moved.

Alert when a machine is unreachable for more than `SITE_FRESH`. Tasks assigned to a
name that is not an executor are reported by `relay.py`.

### Advancing a pipeline

The hub freezes all steps at submission. It queues the next step only after the previous step has completed
and its results have reached the store. Failed, stopped or unpublished steps block their successors.
Use `taskq plan` to preview this decision and `taskq show KEY` to inspect a task.

### Workspaces and explicit mounts

Use `[[step]]` with a single `command`, an optional `name`, one optional `env`, and optional
`[step.resources]` (`gpu` defaults to false, `memory_gb` and `vram_gb` accept positive integers).
Set `gpu = true` to request `vram_gb`; a raw spec with `res.gpu_mem` needs `device = "gpu"` (a cpu worker never proves GPU memory, so the task would never be claimed). A comma-separated list in `env` is invalid.
The project generates combinations and verifies its own results. A nonzero exit fails that step.
Keep scripts idempotent and resume from files under writable targets. Later steps run in order,
possibly on another executor. The worker runs the literal shell command, then writes a regular
completion file atomically after successful exit and process cleanup. The store publishes that
marker last, after verifying and committing the returned data. Invalid markers block advancement.

A pipeline can name itself with `name`. Its top-level `after` names other pipelines by directory,
TOML path or a submitted workspace key printed by submit. A key waits for the entire pipeline.
Submit prerequisites first or in the same batch. Each dependency binds the submitted plan version.
A changed or missing prerequisite blocks dispatch. Both manual continuation after a completed
step and automatic advancement use the frozen steps, even if the source file changed.
The hub waits for confirmed publication and removal of the previous executor copy. It verifies the predecessor's
queue entry and plan version again when adding the next step. A step advances once per submission of its predecessor: once
the next step was queued after that submission (by advance or by `taskq submit`), removing it, finished or not, does not
bring it back; submitting the workspace again or a new submission of the predecessor does. Staging rechecks `after` before sending files.
Relative paths start at the pipeline directory. Submit a directory with no pipeline at the top
to discover mounted pipelines beneath it. Discovery skips hidden and linked directories and stops
at each pipeline. The hub checks the batch before inserting all first steps in one transaction.
Use `taskq submit -n` to preview the remaining steps. Preview validates mount collisions, environment files,
the dependency graph, duplicate keys and busy workspaces without queuing tasks or creating environment locks. Use separate directories for distinct runs.

Declare `[[mounts]]` with `source`, `target` and `mode`. Sources must be visible to the store.
Targets are disjoint relative paths below the workspace, outside its reserved `.taskq` directory.
All local mount sources are excluded from the ordinary workspace before adding any target.
Targets cannot hide ordinary files or links. Declaration order has no effect on the copied data.
A source may be a file or directory, including a hidden path. A missing writable source starts
as a directory. Mount its parent to produce a new file. Input availability is checked during
staging, so a previous pipeline can create it. Submission freezes the plan and does not snapshot
file contents. Leave the sources alone once submitted. Missing plans block dispatch and
advancement. Only submission reads pipeline files to discover prerequisites.

* `ro` shares a cached copy per executor and input version. The command must never modify it.
  TaskQ does not impose OS-level write protection. Workspace links must point inside the copied
  workspace. Declare external inputs as explicit mounts and dependencies with `after`.
* `rw` starts from the store's contents. Only one task may use the writable source at a time.
  Arrange this in the project using separate directories or dependencies. The executor sends
  its inventory, the store verifies incoming files and applies additions, changes and deletions.
  Internal relative links are allowed. Keep links inside their own writable mount.
  An unreachable executor retains its claim. Failed or stopped tasks synchronize available
  results before retry or release, without publishing a success marker. Do not change a
  writable source concurrently. Unexpected local additions can block publication.
* Unmounted files belong to the step. Keep cross-step outputs and checkpoints under `rw`.
  A pipeline with no mounts only returns task metadata and logs.

The Store inventories each declared root once. Each entry is a directory, a link target or a versioned file.
Comparison reports changed roots even when no file bytes need sending. Preflight leaves the business trees untouched.
An absent writable source remains absent in the baseline and starts as an empty directory on the executor.

When a step becomes eligible for dispatch, the hub measures the same inventory used for transfer.
It budgets ordinary files, each private writable copy, uncached read-only inputs and the step's
output allowance. Missing read-only inputs block dispatch. An accepted shared copy is charged once.

Use `taskq submit --cmd 'sh run.sh' --mount ./run.sh:run.sh:ro --mount ./out:out:rw` to send
one command without a local workspace. Relative paths in `--env`, `--mount` and `--after` start at the calling directory.
Repeat `--mount` and `--after` as needed. Optional flags include `--name`, `--env`, `--gpu`,
`--memory-gb`, `--vram-gb`, `--nice` and `-n`. Only declared files reach the executor.
The hub keeps the frozen plan and creates bookkeeping under its state directory at staging.

Submitting a pipeline.toml file is equivalent to submitting its directory.
An explicitly named TOML file in the same directory has its own task keys.
Only one pipeline in a directory may be active at a time.
The hub freezes the plan at submission and starts at the first incomplete step.
Keep files stable until staging finishes.

### Store and site_ops

All operations that read or write data run on the machine holding the data: the hub runs `queue/site_ops.py <op> [workspace-8]` inside that machine's
bundle through `relay_remote.op` (executor) or `store_op` (store) (arguments are JSON on stdin, the result one `@@JSON` line). The list of
operations is at the top of site_ops.py.

### Data, cleanup and fetching

- Each placement owns one private executor copy. Ordinary files are scratch. Only rw mounts and task logs return.
  The Store sends a canonical inventory grouped by private, writable and versioned read-only roots. An empty root has a
  directory member. A missing writable source has no members and starts as an empty directory in the copy.
  Checks include file digest, directory membership, type, link text and boundaries. The executor verifies a shared
  version independently of any private copy. Its local digest index can be reused only with stable device, inode,
  size, mtime and ctime. Coarse change times or a missing index force a fresh read.
- The Hub serializes placement and cleanup per site. The executor creates a private receiver under `data/.receive`.
  The tunnel writes numbered files. Assembly seals the inbox against writers and checks only declared members.
  The executor takes the data lock before the queue lock for final installation. No network transfer runs under either.
  It installs shared roots before private ones and checks the final layout. Keep the receiver and copies on one mount.
  Store publication requires Linux renameat2. Executors also support volumes such as BeeGFS where ordinary
  directory rename refuses an existing empty destination. The executor probes this behavior, uses exclusive
  hard links for files and preserves a displaced mount link outside the receiver during repair.
- Before exposing a private root, the executor records its volume and inode with a digest of site, key, assignment
  and inventory in `state/copies`. On cluster mounts reporting a zero filesystem ID, receipts use the data root
  inode after verifying the local device because device numbers differ between nodes. A retry can discard an unaccepted tree only with its original directory identity
  and no matching queue entry. The Hub saves placement and Store baseline before admission. The executor writes
  the queue row first, then binds its exact `added` time to the copy record under the lock. A crash between those writes
  blocks launch. Verification with the original proof and frozen row can complete the binding. A lost reply after
  launch needs no reset of the writable tree. Stopped reassignment verifies that tree against the returned checkpoint.
- Repair requires the original submission and input event. Missing ordinary inputs may be restored. A damaged
  shared version is replaced only if owned and unused or all affected original users are waiting for input without
  workers, claims or control errors. The writable tree, including intentional deletions, stays with the task.
  Unexpected or unowned roots are protected for inspection. Cold cache cleanup cannot substitute for repair.
- Unordered pipelines cannot share overlapping sources when either writes. Submit with an explicit after dependency.
  Dispatch checks occupied sources again, including ancestor paths.
- A placement stores private and shared roots, a digest for resends and the private copy’s initial allocated bytes.
  Only growth above that baseline reduces the outstanding output reservation.
  Dropping a placement removes its private copy and logs. Shared roots go cold once the last user is gone.
  Under disk pressure, cleanup reclaims cold roots oldest first, under the same lock as staging.
- Fetch checks the assignment against the Store’s sent inventory. If the claim is gone, an exact placement receipt
  also fences publication. The Store verifies the incoming files in a temporary directory, checks for concurrent edits,
  mirrors rw changes and deletions, then writes the completion marker last. A partial sync never publishes success.
  A full result binds the execution proof to the listing and assignment or orphan placement. Progress binds
  the failure or stop identity. The Store records the publishing receipt before changing any writable member.
  On each target mount it needs space and a private staging area. Same-mount files move from the fetch inbox.
  For other mounts the configured Store root's `tmp` must be on the destination mount. Installation is per file.
  The Store confirms the final tree and both log copies before committing `.taskq/done/<step>` and the final receipt
  in `.taskq/sent.json`. Completion queries never need to read the dispatch inventory.
  If the reply is lost, a retry verifies the published contents before acknowledging them. A completion marker alone
  cannot authorize removal of an executor's finished copy.
  When the Hub also runs the Store, a signed transfer allocation can send inventory batches during the scan.
  The Hub checks each batch and downloads changed files into a private fetch directory. Publication still
  uses the complete inventory, verifies incoming digests and checks for concurrent edits. The final check
  reports verified files and logs independently of incoming transfer counters.

- **backups** (`queue/backup.py`). On a backup machine set `backup_paths` to a list like
  `["store1:/data/results", "lab1:/data/results", "lab1:/scratch/results"]`, using names from the machine table.
  Each goes under `<backup>/<machine>/<absolute path without leading slash>`. Bare paths are rejected.
  To include fetched results, list their parent data directory in `backup_paths`. A fetch completes independently
  of the backup schedule. Backups skip private fetch directories (`.taskq/.fetch-*`) but include published
  results and workspace metadata. A local source file that changes during transfer is retried up to three
  times with its new signature. Further changes fail the backup and preserve the previous complete index.
  Until the next successful copy, the store may hold the only copy of new results.
  When a container is the store, set its `backup_host` to the machine sharing that mount.
  The store validates sources and destinations before copying. Missing, nested, conflicting or unsafe roots fail the job.
  A pausing, paused or unreachable machine delays the backup. Remote sources stream through the store.
  The hub runs a job per target every `BACKUP_EVERY`. A manual stop stays in job history and waits for the next interval. Unexpected failures still alert.
  Scheduled backups are incremental. Each run scans the sources and reuses matching file signatures
  from the store's SQLite index without an age limit. Interrupted runs retain confirmed entries in a pending
  index. Only a successful scan and transfer replace the last complete index. A missing or invalid index
  requires checking the affected tree. Changes made only at the destination can otherwise go unnoticed.
  Run `taskq internal backup <machine> --full` after restoring a disk or deleting backup files to bypass both
  indexes and recheck destination sizes and mtimes. This does not compare file hashes.
  The store walks each directory once. One open command per tree streams names to the destination
  and returns individual checks as they complete. Remote sources use a separate streaming command.
  Each staged file is removed only after the destination confirms it. Links to copied paths point
  to the copy. Deleting a source file leaves its backup intact.

#### Transfer

After admission, sends, fetches and backups use one file pipeline. Discovery, checking and copying
can advance independently. Temporary SQLite queues hold any backlog on disk. Each file becomes
eligible immediately, with its own receipt and retry. Active requests and memory are bounded.
HTTP frames can carry several already available small files. No operation waits to fill a frame.
Publication still requires a complete verified inbox and an unchanged assignment.

TaskQ lists every writable mount on each check, including links, empty directories
and deletions. Each endpoint keeps its own SHA-256 index in `state/verified`.
A digest is reusable only at the same path with matching device, inode, size,
mtime and ctime in nanoseconds. Whole-second ctimes force a fresh read. Executor
input checks and Store inbox checks use up to 16 concurrent readers so that
a slow file does not block progress on the rest of the inventory. Incoming
files are checked in the inbox and again after installation. Missing or damaged
indexes and interrupted publications trigger a fresh read. These indexes assume
the filesystem reports metadata changes reliably. The assignment baseline and
publication receipt remain separate from the disposable index.

On Slurm sites with shared storage and outbound HTTPS from compute nodes, set
`transfer_job` to CPU-only sbatch options (partition, qos, cpus, memory, time, account).
This requires an Agent and the Store on the Hub. The login Agent submits a separate
batch job. Its temporary command channel uses the same signed Agent protocol and
expires when the foreground queue empties. No transfer command falls back to the login node.
One foreground allocation per site handles input inspection, push and verification
concurrently with result listing and pull. It stays alive until both directions finish.
If another foreground transfer is already waiting for the same site,
it can take over the allocation after a successful transfer. The Hub checks the
job ID, site configuration, signed channel and remaining time (over ten minutes).
An unsuccessful handoff starts a fresh allocation. There is no idle wait for new work.
Backups queue for one separate allocation per remote site across all directories. Set
`backup_transfer_job` alongside `transfer_job` to give backups different CPU
options, such as a longer time limit. By default both use `transfer_job`.
If a transfer fails and Slurm accounting confirms `TIMEOUT` for that job ID
and name, the Hub retries staging, fetching, backup or `taskq copy` up to twice
with the same resource settings. Each retry runs the usual checks again and
can reuse verified files. Unconfirmed submissions and cancellations do not
trigger these retries. Allow one submission slot per site for both foreground
directions together and one more for a simultaneous backup. Waiting for an allocation does not
hold the data transfer lock. Ordinary scheduler commands keep using the login Agent.

For task inputs the store maps workspace names directly to local source paths. Only workspace names go to the executor.
Bulk files between the store and executors go through `sync/tunnel.py`: the store runs a file service at the machine table's store
`transfer` address, and all connections are initiated by the other side. Sending to a remote machine is a push (the other side
downloads), fetching from it a pull (the other side uploads in chunks); `taskq check` asks for the store's `transfer` when any
executor has ssh. A file already at the target as a regular file with the source's size and mtime is skipped without being read;
any other is written to a session-specific staging file, checked against the size and MD5 of the bytes sent, flushed to disk, renamed into place
and given the source's mtime. The sender holds a lock on the session until close. A repeated upload commit checks the original receipt and the destination and cannot overwrite an accepted file. Failed uploads discard their temporary files and report the error. A missing receipt never deletes a prior copy. Transfers on the same
machine (such as a store that is also an executor, or an executor with `ssh=None`) copy directly: a push hard-links when both sides
share a filesystem (checking inode and size), anything else is copied and its MD5 compared with the source's. `taskq copy` copies a
file or a tree by relative path to or from a machine the same way (one side `<machine or ssh name>:<path>`; `-n` lists, `-u` keeps
copies at the target that are newer, `--exclude` / `--only` match path components); the transfer peer lists the other side.
`-u` checks the target when the file is listed and again just before the received copy replaces it, so a newer copy is kept and
counted as skipped. Nothing excludes other writers between that last check and the replace: what another copy or program
writes there in between is overwritten, and what it writes after the replace is outside the copy. Transfers to
the same peer and direction queue on one lock, so a waiting copy sees what the one before it wrote.
`taskq copy` uses nanosecond mtimes for both its preview and the copy. Scratch caches allow whole-second precision.
The public address must be https (plain http only to localhost; `taskq check` reports it). Each transfer is a session whose random
token travels in a request header, never in the URL, and allows only the files in its list; received files never get setuid, setgid
or sticky bits. One file server process on the listen address serves all sessions and exits when idle (never while `taskq hub run` is up on that
machine: there only that process starts or replaces it, and a dry run starts none); before using it, a transfer
checks that the server answers a challenge with a key only this account can read (`tunnel_srv/serve.key` in the state dir, 0700):
another account's process on that address makes the transfer fail without sending it anything, and our server of an older version
is stopped and replaced.

#### Agents

The hub uses machine names for commands. `common.argv_on` uses the route from `mtab.via`. Local commands run in the
account's home with Hub-only variables removed. Agent routes use `sync/xssh --machine <machine>`, and SSH routes invoke
the configured SSH destination directly. A machine with `ssh_master` requires a live control socket. Losing the socket
between the check and the command cannot open a second login. Agent routes require the store's file service.
External programs such as rsync can use `sync/xssh` with the SSH destination as well.
The agent only connects out, to the same file server and public address as transfers (a VPN or inbound ssh is not needed once it
runs): it long-polls `/agent/<machine>/next` for commands, runs each in bash in the home dir as an ssh login would (`~/.bashrc`
first, a clean environment however the agent was started), streams stdin in and stdout / stderr back while the command runs, and
reports the exit code. The agent confirms each launch with the hub first. A caller that is killed stops refreshing its `.alive`
file and the agent stops the command. Failed stdin transfers fail the call. If launch confirmation or the command heartbeat is
lost, xssh reports failure rather than silently replaying a command of uncertain outcome. An agent not
seen for `AGENT_STALE` is unreachable: xssh exits 255 at once, as ssh does when it cannot connect, and `-O check` answers for an
ssh master the same way.
The hub contacts a machine only when `relay_remote.unreachable` finds no reason against it: the machine is not paused (a pausing one is contacted), its agent
has called lately (`agent=True`), and its persistent ssh connection is up (`ssh_master`: opening another could fail its sign-in).

- Mailbox on the hub: `tunnel_srv/agent/<machine>/` in the state dir (`key`, `seen`, `info.json`, `inbox/`, `run/`; details in
  `sync/agent_box.py`). The file server stays up while any machine has a mailbox or a front proxy is recorded (The web
  console, below); on the hub `taskq hub run` keeps it up.
- Security: each machine has its own key (on the hub in the mailbox, on the machine in `~/.taskq/config/agent-<machine>.json`,
  both 0600). Every agent request is signed (timestamp within `AGENT_SKEW`, nonce never reused); commands, stdin and agent code from
  the hub carry the hub's signature, and the agent refuses anything without it, so the public address and the proxy in front of it
  cannot inject commands.
- Install: `taskq site agent install <machine>` (on the hub; the one step that still uses ssh, so a machine without ssh keeps
  the agent it has: install refuses there; for a machine with `ssh_master` it refuses while that persistent connection is down,
  since opening another would sign in again) puts `~/.taskq/agent/agent.py` and the key there, adds one crontab line (every minute: start it unless it
  runs) and starts it. Then set `agent=True` for that machine in the machine table. The agent updates itself: when the
  hub's `agent.py` differs, it fetches it, checks signature and digest, runs its selftest and restarts on it while idle.
- Status: `taskq site agent status` (last call, host, python, version); an agent that has not called for `AGENT_REVIVE` is started
  again over ssh by the next pass (`AUTO["revive"]`, when that ssh can be opened safely), and one silent for `AGENT_DOWN` is reported
  (`agent:<machine>`; `taskq site agent start <machine>` starts it over ssh when cron cannot), as are two agents of one machine
  taking turns ("The hub loop"). The agent's own log is
  `~/.taskq/logs/agent-<machine>.log` on that machine.
- Clock: the agent also runs the machine's timed commands, so crontab holds only the agent's own line. `taskq site setup` writes
  them into `~/.taskq/config/agent-<machine>.clock.json`: on a machine with `gpu_log`, the GPU usage log at `@reboot`
  (`monitor/gpu_log.sh`), and each `cron` entry of `.taskq.toml` for that machine (`python3 queue/cfg.py cron <machine>`:
  an entry names its machine third, by default the hub) calling the `entry` setting in that machine's repo. Times are crontab times in local time; `@reboot` runs once per boot (the boot id changed since the agent last ran).
  Minutes missed while the agent was down are made up for at most `AGENT_CATCHUP` back, each command once; commands run detached and
  log their start and output to `~/.taskq/logs/agent-<machine>.clock.log`. Stop the hub's clock with
  `echo '[]' | python3 "$(taskq path core)/sync/agent.py" clock <hub>` on the hub (in its container: `docker exec`), start it again
  with `taskq site setup`.
- The hub takes no agent: `taskq hub run` (`monitor/hubrun.py`) runs its clock and the hub loop ("The hub loop"), in the foreground,
  as the main process of its container (`deploy/hub/`) or of a service on a bare host. Only local GPU logging or
  project cron entries require `taskq site setup`. Otherwise startup publishes a checked empty clock. Setup failure
  pauses the clock and retries independently. Each `HUB_STEP` the Hub steps a nonempty verified clock
  (`@reboot` once per boot of its host or start of its container), checks the file server on a separate thread and
  records itself in `<state>/hub-run.json` (`taskq hub run --check`, the container's health check, fails once that is older than `HUB_LATE`);
  a part that fails is logged and tried again at the next step. The running Hub refuses manual `taskq self update`
  on its live checkout. Independent development checkouts can update normally. An in-place restart keeps the file
  server and detached Hub jobs running. SIGTERM
  (or SIGINT) stops the running pass and the file server and exits 0; independent hub jobs keep running (a container stop ends them, and the next passes start
  the lost ones again). One runs per account (`hub-run.lock`), and it refuses to start where this machine is not the hub or the
  project is not the hub's repo in the machine table. While it is up, only it starts or replaces the file server on the hub: transfers and dry runs do not start
  it, and it does not exit when idle. A pass only reports it (`agent:<hub>`, after a few minutes) and does not start it. `taskq check` reports a
  hub with `agent=True`.

#### Commands on the hub

The commands that read or change the hub queue (`proto.HUB_COMMANDS`: `status`, `show`, `submit`, `stop`, `rm`, `drain`,
`hub poke`, `site ...` and the like) run on the hub; elsewhere they refuse, saying where the hub is. When the hub runs in a
docker container on a machine's host (the hub's `container` in the machine table, and neither it nor this machine has `ssh`),
`taskq` on that host runs such a command in the container instead, as typed: `docker exec -i [-t] -e TASKQ_BY=<user>@<host>
<container> taskq --project <the hub's repo> <command> <arguments>` (`proto.HUB_EXEC`), so stdin, the output and the exit code
are the command's own and Ctrl-C stops it. A dir it names (`taskq submit`) goes as its real path, with that path's
device and inode (`TASKQ_SEEN`): the container refuses a path that is not the same file or dir there (its own home, say, is
another dir at the same path). Not with `--here` (this machine's own state), with `TASKQ_ROOT` set (a task on its
executor's own queue), or for `--help`, which runs here. Outside a project the installed client uses
`--no-project`. A previous project's location is never used as a default. A core checkout run by its path (not the installed
taskq, `TASKQ_HOME`) refuses such a command on that host: run the installed taskq, or the checkout inside the container.

The command runs in the hub's clone of origin/main, not in the checkout it was typed in. Commands in `HUB_COMMANDS` use `read` for queries, `change` for mutations that request a scheduling pass,
and `write` for commands that need matching code without a scheduling wakeup. Options and subcommands such as
`site env MACHINE --build` and `jobs stop ID` can raise the required access. For `change` and `write`, taskq refuses to proceed unless
the checkout's HEAD is on origin/main (`push it first`); otherwise it carries the checkout's origin and commit (`TASKQ_AT`), and
in the container it first waits until the hub's clone has that commit: when it does not yet, it asks `taskq hub run` for its git
step now (wake kind `git`). Preparation can overlap a pass. The command waits at most `GIT_WAIT` and stops
early, saying why, when that step failed or ended without the commit. A checkout of another repo than the one the hub runs is
refused. Read commands (`status`, `problems`, `events`, `show`, `log`, `progress`, `wait`, ...) run at once, and they and `taskq plan`
never change the hub database (`TASKQ_DRY`, `db.dry_path`: with none yet they use a private one in a temp dir). A database older
than schema 17 requires offline conversion. A newer schema requires matching code. The site settings directory is read as it is. Who typed it (`TASKQ_BY`) goes into the switches and intents it sets.

#### The web console

The read-only console at `<public address>/ui/` shares its status documents with the CLI.

- **Documents** (`monitor/hubapi.py`): `taskq hub get <document> [<parameter>=<value> ...]` prints one document of the hub API
  as a line of JSON, on the hub, from what the last pass left on disk (it connects to no machine). When the store is separate, the hub combines its current queue with
  the last successful store observations. The summary flags missing or stale observations after `SITE_FRESH`.
  Scheduling still checks the store directly. `index` lists the available documents and parameters.
  `summary` and `tasks` feed the main views. Use `summary machine=NAME` for detailed machine readings and
  `task key=KEY` for a task. Add `detail=1` for execution, related jobs, diagnostics and each own pipeline step's changes of
  state and machine (`changes`, oldest first). With `machine=NAME`, `worker_stats` joins the Slurm job list with the workers'
  usage reports and `taskq site eta`'s latest predicted starts (`proto.API_WORKER_STATS`).
  `activity` returns ten events per page. Pass the response's `next` value as `cursor` with the same filters.
  `transfers` carries only active transfers and backup status. `jobs` lists retained Hub operations and
  `job job=ID record=RECORD` reads the matching job and its bounded log preview. Always pass the exact record
  from the listing. Task display names are matched by key and full-precision submission timestamp.
  Transfers sample local byte counts every second, independently of remote process checks. Each Hub job keeps its
  latest sample in an atomic `.xfer` file (`jobs.merge`, model `proto.XFER_MODEL`): the wait reason, the current file step
  (`proto.XFER_OPS`) with a total only once that total is fixed, the bytes sent and confirmed (retries are counted in sent only),
  per-stream handoff, and the business outcome (`proto.XFER_OUTCOMES`) reported by the step that owns it. A wait ends only
  with a `waited` event for the same reason and channel, or with bytes on that channel. File counts carry a `batch` label
  from the machine that ran the step; the Hub orders batches by when it first saw each label, never by machine clocks: a
  label seen earlier is ignored, a new one may start again from zero, and inside one batch a step does not go back
  (`proto.XFER_STAGES`), its count does not fall and a fixed total is kept. The byte reading follows the stream that
  started reporting last. A job that moved no bytes says why (`body`, `proto.XFER_BODIES`), set by the call that knows the
  whole operation: a skip after a precheck, links only, empty files only, a shared-disk copy. A `body` is refused once
  bytes were sent and cleared when they are. A backup mirror's stream ends where it closes, so its reading is closed and
  keeps its receipt. The byte reading, its channel and direction are one record, so the route shown with it
  (`hubapi.route`) is that stream's. `transfers` returns this as `progress`, with `lanes` (the directions that carried
  traffic: with one, confirmed bytes are the job's delivered bytes); v10 projects the older top-level fields only from this reading.
  Each producer labels its operation. Missing or malformed samples, other models and other job generations leave counters unknown.
  Traffic is the ordered suffix of complete minute bins, written together with cumulative bytes. The Hub commits both
  resolutions with the job cursor. A gap keeps the cursor open and retains the sample for inspection.
  Job exit status and retry eligibility remain independent of progress. Logs remain available for diagnostics.
  Fields are in `proto.py` (`API_*`) and are add-only: a field that changes or goes bumps `API_VERSION`,
  which is in the path and in every document. A request that cannot be answered prints `{version, error: {kind, text}}` and
  exits 2 (`bad_request`), 4 (`not_found`), or 5 (`failed`: the queue could not be read to confirm whether the task exists).
- **Gateway** (`sync/web.py`, on the file service) serves the documents under `/ui/`. `GET /ui/api/v10/` reports the API
  version and who is signed in. `GET /ui/api/v10/<document>?<parameter>=<value>` returns a document. When the console is enabled,
  each scheduling and progress pass publishes `summary` and `tasks` together in `tunnel_srv/serve.queue`. Both use the same
  queue, executor readings and store observations. The gateway checks the live project, grant epoch, API version, window boundaries and snapshot age before
  serving either one. Conditional requests with a matching ETag return 304.
  Missing or expired snapshots, task details and job logs use `taskq hub get` in a child process in the hub's
  live project. The gateway shares these answers for `API_CACHE` seconds (`API_LIVE` for live transfers), with up to `API_BUILDS` concurrent builds.
  A previous success up to `API_STALE` seconds old can stand in after `API_WAIT` seconds. `Age` reports the age of the
  answer in seconds. For live transfers the wait is `API_LIVE` and the maximum fallback age is `API_CACHE`.
  `X-Taskq-Stale: 1` flags a stale response, including a conditional 304. Refusals carry the HTTP status of their kind (`proto.API_ERRORS`).
- **Page** (`sync/ui/`) opens on current work and issues. Tasks, machines and transfers are tables; a row's details open
  over the page (a `#task?key=` or `#machine?name=` link opens them over the list). The browser
  reads Hub observations only. Restricted Slurm accounts show personal allocations when node data is unavailable.
  Leave the page open for automatic refresh. A failed refresh keeps the last successful reading with a warning.
  Run `taskq self test test_ui.sh` to exercise the local fixtures. Set `TQTEST_NODE` to the Node executable
  if it is outside the test PATH. Set `TQTEST_NODE_PATH` and `TQTEST_BROWSERS` to the Playwright module directory
  and browser cache for the Chromium and WebKit checks. Use `TQTEST_WEBKIT` to specify a local WebKit launcher.
- **Finish estimate** (`monitor/summary.py`, `monitor/workload.py`) schedules running tasks, prepared tasks and queued work
  on eligible workers with serial transfers. Runtime samples are grouped by device and workspace step, independent of the summary's
  directory groups. They include earlier intervals of resumed tasks and exclude failed attempts. The model uses site medians
  with at least three samples, falls back to comparable steps, and favors live progress estimates.
  Resident worker windows restrict available hours. Slurm capacity uses observed workers and throughput on recent busy days.
  A partial estimate covers only tasks with a usable duration and placement. Hover over the estimate for the counts.
- **History** (`taskq hub get history`) uses the first observed transition to done per submission. Only observed active time
  is counted towards GPU hours, split by slots on a shared GPU, with the current executor configuration as a fallback for
  older samples. A task contributes at completion. The chart shows the opening balance, cumulative totals and interval gains.
  The Hub saves resource samples and traffic independently of open browsers. It keeps minute buckets for 26 hours and
  hourly aggregates for 368 days. Resident machines report host CPU and enabled GPUs. Slurm reports allocated workers. Means exclude
  absent observations. Traffic counts observed bytes including retries, with earlier jobs assigned to their last recorded
  time and direction. Average bandwidth divides bytes by the whole selected period, including idle time.
- **Text** (`monitor/views.py`): what `taskq status` (with `--all` or `<words>`) and `taskq problems` print, drawn
  from the documents alone, so the console and the commands show the same.

Who gets in:

- Only requests that come from a front proxy that signs people in and carry the signed-in person in `Remote-User`; everything
  else under `/ui/` gets 404, so the listen address has no console. The proxy must
  route every path under `/ui` through its sign-in and set `Remote-User` itself (overwriting one the caller sent). Transfers and
  agents are untouched: they never use `/ui/` and need no sign-in.
- Turn it on: set the hub's `ui_proxy` to the proxy's IP address or addresses, as the file service sees them (the hub must be
  the store and have `transfer`; `taskq check` reports otherwise). Each pass writes them to `tunnel_srv/serve.front` in
  the state dir, which the file service reads again whenever it changes; without `ui_proxy` the record goes and the console with
  it. When the record cannot be written a pass reports `web:<hub>`.
- Executor bundles do not carry the console. A file server started from a bundle copy (a store operation found none running)
  serves transfers and agents only; the next step of `taskq hub run` sees its lower level and restarts it with the console.

### GPU fill

Inside a Slurm job, when the machine table has `gpu_fill=(floor, target, high)` (MiB), `queue/gpu_pad_start.sh` starts `queue/gpu_pad.py` in
the job: hold floor while nothing trains; grow to target once training memory is stable; yield when total usage exceeds high. The worker
requests room before training and waits for the pad to acknowledge that request or report zero usage.
The same switch enables idle matrix multiplication (`queue/gpu_busy.py`): while the worker runs no task and the queue has nothing
claimable, it multiplies matrices on its visible GPUs. After claiming a task, the worker confirms that the helper has exited before
starting training. If it cannot confirm the exit, it releases the claim. It also stops the helper when claims are blocked, on bundle
switches and on shutdown. The helper uses the worker's environment (which needs torch).
If the pad cannot publish its memory usage, it releases the allocation and exits so the supervisor can retry.
The pad runs silently and creates no log file. A manual `--dry-run` prints proposed allocations and leaves the live handshake files untouched.
The pad and the worker talk through files in this account's private dir on the node (`proto.gpu_pad_base`: `/tmp/taskq_gpu_pad_<uid>/<job>.mib`,
`.ready`, `.start`; the pad does not run when that dir is a link or another account's), read and written only as regular files of this
account, never through a link.
The thresholds come only from the machine table's `gpu_fill` (`gpu_pad_start.sh` passes them as `TASKQ_GPU_PAD_FLOOR_MIB` / `TARGET_MIB` /
`HIGH_MIB`); gpu_pad.py's other settings (chunk size, intervals) are its command-line options, with the defaults in its `Config`.

### Envs

A child spec using `base:` uses the base variant selected on that machine. If a matching child lock is missing,
make it with `taskq env lock CHILD --variant VARIANT` before building; TaskQ does not use the default child lock
against another base variant. New child environments bind to the base's verified version directory, not its moving name.
An existing child built before that change is rebuilt into a new directory; running jobs keep their original files.

Each machine's `envs` in the machine table says how to activate an env name: `'spec'` / `('spec', variant)` = built from a description,
or `('venv', dir)` = a venv made by hand there (`<dir>/bin/activate`; always counts as ready). The core's own scripts on executors run with
`python3` from PATH.

#### Building envs

The description is `<config>/specs/<env>.yml`, one of three kinds: a Python env (`python: "3.X"` or `"3.X.Y"`, quoted; a standalone
Python build from python-build-standalone plus `torch: {variant: {index_url, packages}}`, `pip`, `pip_no_deps`), a venv on another spec env
(`base`, plus `pip` / `pip_no_deps`), or an env of conda packages (`conda` and `channels`, which alone are searched; no pip or torch), made by
micromamba. The check is the same-named `.check.py`. A machine needs the envs written as `'spec'` in its `envs` and their base
envs (`envs.wanted`). Builds run only on demand: `taskq site env <machine> --build [<env>...]` starts one hub job (`env_build:<machine>`, one per
machine at a time) that builds the named envs, or with none named every needed env that is not ready, base envs first (an env whose base
is not ok is skipped), and returns; `--wait` builds in the foreground (what the job runs). An env without a lock is not built. Each build first checks the free
space under `env_root` against what the lock needs (not enough writes `.failed` with `nospace`), then generates a bash snippet and runs it on
that machine's CPU (Slurm uses `env_job`'s srun). A new version is built in `<name>-<hash>/` and only after a passing check does the
`<name>` symlink switch and `.ok` get written; running tasks are unaffected. A failed build fails the job (`taskq jobs log <id>` says why)
and is not retried. Executors whose env is not ready are not chosen when assigning tasks, and each pass reads the marker files with the
executor's status and reports one problem `site:<machine>:env` listing every needed env that is not ok with its state (not built, spec
changed, check failed, no space, building) and the command `taskq site env <machine> --build` (recorded, not pushed, while every one of them is building).
`taskq env lock` names that command for each machine using the env it locked.

A managed environment has a version only when the YAML and the full chain of locks match. Manual and workspace
locking serialize publication per environment and variant. Each build and scheduling pass uses the same validation.
The Hub passes the exact versions verified on the selected machine to staging. Subsequent transfers reuse that
placement's saved versions. Before claiming and again at launch, the executor checks the full digest in `.ok`
and the fixed directory's `.built`, plus its activation script. A mismatch leaves the step waiting.
An existing complete version can be checked again without reinstalling its packages. A damaged or conflicting
directory is never overwritten in place. Inspect it and its users before recovery.

#### Env locks

`taskq env lock <name> [--variant V]` (or `--all`) resolves a description into `<name>.<variant>.lock.json`: exact versions, URLs and sha256
of every file the env is built from, downloaded into the hub state dir's `wheelhouse/`. It needs only Python and network access: a Python
env's standalone Python (the newest release that has the asked version) also runs pip's resolver, and a conda env's micromamba (the
newest conda-forge package) solves it, capped at `glibc_floor`. Executors build offline: the hub pushes the locked files into that root's
`pkgs/` (`<first two>/<sha256>`), and the build checks each file's sha256 before it unpacks the standalone Python and runs its
`pip install --no-index --require-hashes`, makes a venv on the base env, or runs `micromamba create --offline`; once the env is built
and checked, the packages it used are removed from `pkgs/` (a failed build keeps them for the next try, except for a cached
package confirmed to have a wrong checksum). Foreground and queued builds share an executor-wide reservation before package
transfer. An unconfirmed transfer or build termination leaves that reservation in place: confirm the former owner is no longer
writing before manually recovering an interrupted reservation. A cleanup warning after publication does not invalidate the environment.
A pip package with no usable wheel is an error unless `--build-sdist` is given: building a wheel from its source package runs the
package's setup code on the hub. Only pure-Python (`none-any`) wheels built that way are kept (`wheelhouse/built/`), and later locks
use them without the flag.

#### Envs from a workspace's env file

A workspace step's `env` ending in `.yml` / `.yaml` is a file inside the workspace written like `<config>/specs/<env>.yml` (`base:` may
name a project env). `taskq submit` (and the pass that queues a later step) copies it into the hub state dir's `ws_envs/` as
`ws-<first 12 hex digits of its sha256>.yml` and locks it there as `taskq env lock` would (the default variant, and for a venv each
variant its base uses on an executor); same content, same env and no new lock. A file that is missing, outside the workspace, not a valid
description or does not lock makes submit fail with that reason. Such an env needs no machine table entry: it counts as `'spec'` on every
executor (variant as for the project's envs). When a step's env is not built on the executor chosen for it, the pass starts
`taskq site env <machine> --build <env>` there (the same hub job, one per machine at a time) and the step waits; `taskq show` says it is being
built. Only a failure marker for the requested version blocks its automatic retry. Other members of the same batch
remain eligible after a delay of at least one regular pass interval. A missing or invalid lock needs attention,
and an unreachable executor must be observed again before a build is scheduled.

### Format cutovers

The on-disk format has a version, `proto.FORMAT`. Each place records the version its state is in, one line in a stamp file: the hub state
dir (`format`) and each executor and store root (`state/format`); no stamp is format 0. Code runs only on state in its own format: on
another, a scheduling pass does nothing but say (and push once) that `taskq self migrate` is needed, `taskq internal
stage/fetch` refuse, and `taskq worker next` claims nothing (exit code 12, paused; tasks already running keep going); `taskq plan` notes it. Workers
of older bundles do not read the stamp. A new root made by relay and a new hub (no database yet) are stamped with the current format.

`taskq self migrate` checks the Hub and all configured roots. Only Hub schema 17 is supported.
The default `--apply` initializes an empty Hub database under the pass lock after a snapshot. It does not
upgrade existing roots remotely.

Format 10 requires `workspace-10` arguments on workspace operations, including queue edits, and a
durable inventory receipt per shared input. Each job carries a permanent attempt ID for accounting and retry.
Each active pause has a request ID in Hub metadata. Its timestamp measures elapsed time only.
Upgrade all writers together, including the tunnel server (version 35). The public status, collect and Worker
handoff versions remain unchanged.

1. Restrict new assignments under the old release. Keep contact for old jobs to finish, return results and retire
   their copies. Reconcile uncertain removals, pending publication, old part journals, incomplete baselines and
   suspicious missing files there. Preserve both originals when intent is unclear. Respect paused sites.
2. Check fresh reports, scheduler queues, detached receivers, command sessions and idle workers independently.
   Stop all writers, including Hub passes and launchers. Archive old binaries, database, stamps and result evidence.
   Test the actual target mounts and free space. A missing report is a blocker.
3. With the candidate available offline run `taskq self migrate --offline-root PATH` locally on each root, then
   `taskq self migrate --offline-hub` at the Hub. These local inventories cannot prove external processes have
   exited. Review those checks separately. After approval repeat each command with `--apply` to stamp drained
   format 7, 8 or 9 state. Supply trusted Store inventory JSON via repeated `--inventory FILE`. For an unknown or
   dirty shared version explicitly select `--quarantine NAME` after confirming no references. The entire root
   moves to a recoverable private location on its volume. Keep the archive, including job records.
   The Hub snapshots its database and stamp. Unmatched traffic or conflicting retry evidence blocks conversion.
   Old upstream steps without proof of advancement stay unverified and need explicit review before continuation.
4. Switch bundles and verify the format check across the installation before reopening assignments. Observe
   admission, hot reuse, partial progress, successful publication, next-step eligibility and last-user cache cleanup.
   Stop on identity errors, unaccounted writers, content conflicts or early release.
5. Before any new writes the old installation can resume with its original stamps. After conversion keep
   scheduling closed and reconcile with the writer for each format. Never roll old binaries back onto new state
   or overwrite later user results with an old snapshot.

### Moving a dir tree

When a dir tree on the hub's host moves (every `OLD/x` becomes `NEW/x`: a disk mounted elsewhere), the hub's records still name
`OLD`. `taskq self repath OLD NEW` lists what it would change (per table, with a few examples); `--apply` changes it, holding the pass
lock (a pass running: exit code `pass_busy`). It rewrites, in one transaction of the hub database, every absolute path under `OLD` and every
workspace step key whose workspace is under `OLD` (`ws.key_of`): the hub queue's tasks (key, params, spec), the records named after
a task (marks and progress), intents (key and arguments) and the relay records' task keys; then, in each workspace of the
hub queue's tasks and every absolute symlink pointing under `OLD` (relative links stay). It leaves the event log and
the executors' paths (`abs/...` copies on an executor stay as they are; inputs are sent again under the new path, the old copies go cold),
and lists the lines of `pipeline.toml` files naming `OLD` for editing by hand. It refuses, changing nothing, while a task under `OLD`
is claimed, in an executor's queue, placed on an executor (relay record) or has a hub job running: run it once they are back. Run
again it changes nothing.

Order: stop `taskq hub run` (in the hub container: start it with `HUB_IDLE=1`, deploy/hub/README.md), move the tree, update the machine
table and the container's mounts, run `taskq self repath OLD NEW --apply`, then start the loop again and check `taskq plan`. An executor
root under `OLD` keeps paths in its envs (activate scripts, venvs) and launchers: rebuild its envs (`taskq site env <site> --build`, after removing
`envs/` and `state/envs/`) and its bundle (`taskq site bundle <site>`).

## File layout

Executor and store root R (the machine table's `root`, `proto.ROOT`):

| path | contents |
|---|---|
| `code/<bundle>/`, `code/current` | bundles; `current` points at the one in use |
| `queue/` | this machine's task queue |
| `data/` | data dir: private workspace copies and versioned shared inputs, `logs/tasks/` (part logs), `logs/seglogs.json` (what a pass last read from each part log; only new or changed logs are read again), `logs/workers/` |
| `pkgs/<first two>/<sha256>` | env packages pushed from the hub's wheelhouse, until the build that uses them succeeds |
| `state/` | `jobs/` (a resident executor's workers), `envs/` (env `.ok`), `data.lock`, `deploy.lock`, `format` (on-disk format stamp), `overrides.json` (this machine's switches from the hub) |
| `tmp/` | half-transferred files |
| `envs/` | envs built on this machine |

Hub state dir: `relay/` (bundles and stage locks), `health/` (the pass lock `proto.PASS`), `jobs/` (the hub's jobs), `hub-run.json` (`taskq
hub run`'s heartbeat and loop state) and `hub-run.lock`, `wake/` (one empty file per reason for a pass), `taskq.db` (the hub queue, `queue/qstore.py`; events, problems, progress by submission; and the hub's bookkeeping, `queue/hubstate.py`:
what relay last read on each executor, relay's placement record per staged task, each
distinct list of staged input files once, and each executor's cold input paths; the daily upkeep compacts it when mostly free pages), `format` (on-disk format stamp),
`snapshots/` (taken by `taskq self migrate --apply`), `wheelhouse/`, `tunnel*` etc., and:

- `last/`: one JSON file per logged or pushed value (`common.changed`), so an unchanged one is not logged or pushed again;
- `envlock/`: the Python and micromamba `taskq env lock` unpacks to resolve locks, and micromamba's package index cache;
- `slurm_eta/` (`proto.ETA`): one dir per Slurm partition with `taskq site eta`'s queue snapshots, predictions and the starts and
  ends it saw.

Core source:

| dir | contents |
|---|---|
| `bin/taskq` | command line entry (`TREE`) |
| `queue/` | queue, worker, task specs, scheduling (advance, relay, refill), site_ops, protocol `proto.py`, field tables `schema.py`, checks `check.py` |
| `queue/consumers/` | worker environments and admission policies |
| `sites/` | machine table (`mtab.py`), executor types (`executors.py`; resident / Slurm: `resident.py`, `slurm.py`), ssh adapter helpers (`remote.py`), env builds (`envs.py`, `envlock.py`) |
| `sync/` | SSH and Agent connections, tunnel transfers, the Web gateway and console |
| `monitor/` | `taskq hub run` and its loop, the scheduling pass, pushes, GPU usage records, state summaries |

## Adding things

Where a new field, command, constant, executor difference, scheduling method or result path goes: `../CLAUDE.md` "Style".

### Priorities, progress and forecasts

Each step inherits the submitted priority. The worker accepts progress written atomically to
`TASKQ_PROGRESS`, for example `{"phase":"Analysis","done":12,"total":30}`. A stage can include
`started` (Unix seconds) and `initial` (completed before this run). With those values the first new
sample gives the remaining time. Otherwise the rate uses observations from the same stage and claim.
A new phase or total starts another series. Progress history separates submissions by `added`.
The `data.word` field in `taskq progress --json` uses the same status codes as the Web API and `wait`.
A history sample (`events.sample_sql`, `sample_word`) has a non-empty key, a finite positive `added`, a JSON object as data and a
known status word. `taskq progress` shows every row (corrupt data as null); every statistic, timeline, completion time, last
executor and GPU-hour credit uses samples only, and compares each with the previous sample of the same submission, also one
before the window (a run already going then is cut at the window start). A completion is a sample whose state turns done; a
submission first seen done has none. The writer records only samples of submissions in the Hub queue at the moment of writing,
checked in its transaction, and never one older than the latest sample, so a late observation cannot turn a removed, resubmitted
or finished submission back into a running one.
Progress refreshes reuse the validated executor observations from the merge transaction for both history and Web documents.
Historical copies may supply progress for unassigned work. They never replace an active or uncertain claim's readings.
For a dispatched step, the executor's
completion marker starts result collection. The Hub waits for verified publication before reporting success
or advancing dependent steps.

Task rows use the current rate first (`eta_source=progress`). With insufficient samples, a running task
can use the median duration of comparable completed work (`history`).
The fallback applies the outstanding fraction at the latest observation or current start, whichever is later.
Waiting rows carry `left`, the median of at least three completed runs of the same family; the forecast alone also uses
the broader stage's median. `ran` and `ran_since` are the submission's running time and the start of its current run;
`chain`, `stage` and `stages` place a pipeline in its chain of one-to-one dependencies (`task_detail.lineage`).
Time passing never creates a progress percentage. Only a measured estimate can trigger an overdue alert.
Expired estimates and completed phases awaiting a new report leave the outstanding time unknown.

For resident machines, `slots` is configured capacity, `open_slots` excludes paused or drained workers and
workers outside their window, and `free_slots` counts what the last pass found free on those open workers (`refill.idle`, which
`relay.write_status` records in the executor's snapshot as `idle`, from every row of the executor queue, an older copy's or one
the snapshot's task list leaves out included): the worker jobs (`worker_jobs`, so a worker out of restarts has none) less the
slots those rows tie up (`refill.held_slots`: claimed and busy rows, and finished ones their worker still holds,
the same rows the GPU figures and the worker list count as busy). It is null when the worker jobs or the queue were not read,
or while the executor's queue refuses claims; `refusing` then names that refusal, which `taskq status` and the console show
in place of a count.
The machine table and per-machine history average only GPUs running tasks, counting each device once.
The overview averages all enabled GPUs reporting utilization and weights CPU readings by core count.
A zero is a reading. Missing devices contribute no weight. Older buckets use the available machine readings.
Machine details retain the
physical inventory and mark each device's eligibility. Slurm aggregates cover running allocations.

The finish forecast (`summary.forecast`) uses historical stage runtimes, observed transfer durations, and for each pending task
the executors the last pass allowed it (`placement.targets`) and the reasons it gave, so skips, maintenance and pinned owners come from the
scheduler's own answer; a decision older than `PLAN_FRESH` gives neither. Capacity is credible only from when each worker takes work
again (`refill.openings`, the same projection the pass's free slots and worker starts use: now, the latest end of the timed drains
on it or its machine, never for a drain without an end or for a pause in any state, whose wind-down the clock cannot vouch for;
working hours are applied by the schedule itself): a resident worker whose job runs or that its executor would start
(`worker_jobs`, from the recorded worker jobs; unread jobs prove nothing), a Slurm template its observed workers of that device
now and, for gpu, taskq's pending worker jobs from their predicted start (`sites/slurm_eta.py`); a stale executor contributes
none. A running task is estimated to its own end; its slot serves a later task only when that worker is credibly open, so a
drained or out-of-hours worker's running task frees nothing for the queue, and a running task on a paused, pausing or unknown
executor gets no finish there. A step starts after its upstream steps' estimated
finish, results returned included; once they are done it is free to start. Tasks that need someone (skipped, error, no
room), have no allowed executor, an upstream without evidence (failed, held, not queued) or no credible capacity are
uncovered: the forecast then gives the finish of the estimable part and counts the rest as unknown. It reads only local
state and never changes assignment.
Task input aliases with identical source identity and version cross the network once and become independent
local copies. Directories stay whole and existing workspace links keep their own targets.

All transfers use one continuous queue per peer and tree. The receiver verifies and replaces each file
independently. Small files share bounded HTTP bodies over persistent connections. Each peer can send and receive at
the same time. Two pushes to the same peer queue, as do two pulls from that peer. Backups have their own pair
of locks. A relayed backup takes the source pull lock and destination push lock in machine name order.
Interrupted backups reuse confirmed file signatures until the verification interval expires.
A forced audit checks every source entry and preserves destination-only paths. The console distinguishes
source entries scanned, destination paths checked (including missing ones), and checks skipped using the index.
The current number awaiting checks can grow as more files are discovered. The byte counters distinguish traffic
including retries from files the receiver has verified. A task may recheck its working copy after transmission.
It estimates completion only when the remaining volume is known, using a rolling ten-second rate.

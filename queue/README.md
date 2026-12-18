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
   site_ops: probe, export,    data/ pkgs/ state/        sites/slurm.py submits worker jobs
   pull, collect, backup       worker (consume.py)       a worker (consume.py) runs in the job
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
- Executors run bundles built by the hub (`queue/relay_bundle.py`: the core files executors need go into `scripts/taskq/` inside the
  bundle, plus the config dir (one outside the repo: its `*.py` and `specs/`) and the dirs listed in `.taskq.toml`'s `bundle`,
  minus `bundle_skip`, both read from `.taskq.toml` at the commit being bundled); the bundle name is a content hash; it is pushed
  to `R/code/<bundle>` and `R/code/current` points at the one in use.

## Switches and config

Each account has one machine table in `~/.taskq/config/machines.py`, plugins under `~/.taskq/plugins/`, and
environment specifications, checks and locks under `~/.taskq/envs/`. The config directory also holds site notes in
`notes/` and runtime settings such as `live.json`, `ntfy_topic` and `agent-*.json`. An explicit `TASKQ_CONFIG`
or project config uses its own `specs/`. Existing installations may link `envs/` to `config/specs/`.
Executor bundles pin the machine table, environment files, recipes and readers. They ignore host plugin overrides.

The optional `~/.taskq/workflows/workflow.json` contains `version = 1` and an array `tables`. Each table holds a
group name `rq`, an array `experiments` (EXP_FIELDS) and optional `final` steps (STEP_FIELDS). Its top-level
`settings` may specify `bundle`, `bundle_skip`, `task_vars` and `task_unset`. Runtime paths are relative to
the workflow directory. Only explicitly listed runtime files and directories are packaged. The hub loads JSON directly.
`taskq submit --exp NAME` preserves experiment task keys, priorities and dependencies.

Fields, types, defaults and meanings are in `queue/schema.py`:
`taskq machines fields [table...]` prints them (MACHINE_FIELDS, WORKER_FIELDS, PROJECT_FIELDS, EXP_FIELDS, STEP_FIELDS,
RECIPE_FIELDS, PIPELINE_FIELDS, PIPELINE_STEP_FIELDS, PIPELINE_RESOURCE_FIELDS, PIPELINE_MOUNT_FIELDS, and WS_FIELDS and WS_STEP_FIELDS for a workspace's pipeline file), and `taskq check` verifies against it (unknown fields are errors).
Fields marked `strs` accept a single string as a one-item list. The loader normalizes both forms before use.
Changes in the machine table or specs outside the project also invalidate the bundle cache. The bundle uses the same files
that determined the cache key.

### Machine table

`MACHINES = {name: dict(...)}`, one entry per physical machine. Roles `roles`: `hub` (hub queue, scheduling), `store` (home of
results), `backup` (scheduled directory backups under its `backup` dir). An entry with `root` and `scheduler` is an executor; `scheduler` names its executor type (built in:
resident, slurm; see "Executor types"):

- `scheduler="resident"`: write `workers=[dict(...), ...]`, one resident worker per entry (fields in WORKER_FIELDS). The resident type names workers
  in order: with a GPU it is `gpu<number>`, without it `cpu` (`cpu<number>` when several); the id is `<machine>-<name>`, also the
  name of the job the worker runs as (see "Jobs").
- `scheduler="slurm"`: write `jobs=dict(gpu=...)` (sbatch options, plus `qos` and `slots`; Slurm executors run only GPU worker jobs).
  `qos` says how many jobs and how long: `{QOS: (time limit per job, jobs left for others)}` fills each QOS up to its limit minus
  the reserve. Finite job limits must exceed `MIN_LEFT` so a worker can claim a task. The hub skips shorter limits and
  `taskq check` reports them. Without `qos` it submits no jobs.
  An entry's `slots` (default 1) is how many trainings one job runs at once (not an sbatch option: the worker reads the entry from the
  machine table when the job starts, so a change applies to jobs already queued); each
  task then gets its share of the job's cores and memory.

A `~` in local paths such as `root`, `data`, `repo` is expanded on this machine; a leading `~` in a remote command is left for the other
side to expand. An executor's `ready` (default 1) is how many unclaimed tasks with their data in place to keep there per worker kind.

### Project file

`.taskq.toml` at the project root (TOML; fields in PROJECT_FIELDS, dirs relative to the project root): where the config dir, plugins
and experiment tables are, what executor bundles carry (`bundle`, `bundle_skip`), the main loop `entry` and the `cron`
entries that call it, the state dir, the push title prefix `name`, the `quiet_hours` (hub time) in which only urgent problems are
pushed, the `[auto]` table, and env vars for the project's tasks per machine (`task_vars`, `task_unset`). Every command reads it
again, so a pushed change applies from the next pass.

- `[auto]`: `advance` (queue the next step after training), `revive` (start a machine's agent again when it stops calling the hub). Each is on unless set to `false`;
  a part that is off only records "what it would do" and changes nothing.
- `cron`: `taskq site setup` clones the hub repo's git origin into the repo of each machine an entry names, when it is missing.
- `[task_vars.<machine>]` (`NAME = "value"` lines) and `[task_unset]` (`<machine> = ["NAME", ...]`), keyed by machine table names:
  on that machine `run_task.sh` first drops the `task_unset` names from the task's env (set for the whole job, the task computes its
  own), then exports each `task_vars` entry not set (non-empty) already. They reach executors in the bundle's `.taskq.toml`; workspace
  steps get neither. `taskq check` reports a machine name not in the machine table.

Push settings belong to the hub's deployment, not the project: the channel name is in `~/.taskq/config/ntfy_topic` and an access token
in `~/.taskq/config/ntfy_token` (files on the hub, not in the repo); `TASKQ_PUSH_URL` is the ntfy server (default https://ntfy.sh;
https only, except on this machine); `TASKQ_PUSH_DETAIL=0` makes a push say only how many items need attention, never task names,
paths or error text; `TASKQ_HEARTBEAT` is a URL `taskq hub run` fetches every `HEARTBEAT_EVERY` while its passes succeed, so an outside dead-man's
switch alerts when they stop. The hub container sets them from `HUB_PUSH_URL`, `HUB_PUSH_DETAIL` and `HUB_HEARTBEAT` (deploy/hub/README.md).

State dir order: `TASKQ_STATE` > `TASKQ_ROOT` (processes on an executor: queue in `R/queue`, the rest in `R/state`) > the `state` setting
(default `~/.taskq/hub/state/`). Data dir order: `TASKQ_DATA` > `TASKQ_ROOT/data` > the machine table's `data` when this machine is the store.

Account directories are defined in `proto.py`. Existing installs under `~/.local/share/taskq`, settings under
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
| `queue` (`taskq queue off`) | none | the hub queue's master switch: nothing is assigned or sent; running tasks keep running; alerts `tqoff` with the reason |
| `drain` (`taskq drain`) | machine or machine/worker | `on`: stop those workers now (resident: SIGTERM to the worker's job; any worker: `consumers/drain.py`), release their tasks, start none; `soft`: running tasks finish, nothing new is claimed. A drained machine is sent no tasks and a drained Slurm executor submits no jobs |
| `pause` (`taskq pause`) | machine | no connections or sends. Scheduled backups involving a paused machine wait |

Executors get their part in each pass (`relay.push_switches`; `taskq drain` wakes the hub, so the pass it starts brings it): `R/state/overrides.json`
(`ROOT["overrides"]`: under `drain` each drained worker id, or `*` for the whole machine, each with its value, end time, reason and who set it); a
write that fails alerts `site:<machine>:switches` and is retried by the next pass. The end time travels with the entry, so a drain ends
on time even while the hub cannot reach the machine. When a queue status read fails, the hub still sends active hard drains
to reachable, unpaused executors and asks the affected resident workers to stop. A blocked stop raises an urgent alert.
A resident worker with a `window` (`WORKER_FIELDS`) is drained by each pass, before anything is sent, while the hub's clock is outside
it (`switches.window_drains`): `on`, by `proto.WINDOW_BY`, until the window next starts, so its own end time lifts it; a worker or
machine with any drain already is left alone, so a drain set by hand is never changed.

### Experiment table

Each file `.taskq.toml`'s `experiments` matches holds `EXPERIMENTS = [dict(...), ...]` (one per experiment, EXP_FIELDS) and may also
define `FINAL = [steps...]` (steps after all experiments). Steps are the entries in `after`, `group_after` and `FINAL` (STEP_FIELDS).

A step's `place` lists the executors it may run on, in preference order (none = any executor with a worker of its device). The hub records
this order at submission and checks worker availability each pass. Steps with one name share `place`, `label` (its
plain name in pushes and progress reports) and `quiet` (left out of progress reports); `taskq check` reports same-named steps that
disagree. Training tasks go to any executor with a worker of their kind, unless the recipe's `place` (or a task's) limits them.

Names usable in templates: recipe params, `each` values, `names`, and `{data}` (the data dir on the executor). `{name}` puts the value
in as is (in a command the shell splits it at spaces and reads any shell syntax in it); `{name:q}` puts it in shell-quoted, as one word
whatever it holds (use it for values that may hold spaces, quotes, `;`, `$` and the like). Instance ids: a per-task step
is `<step>/<experiment id>_<short>`, an experiment-level one is `<step>/<experiment id>`, and a `FINAL` one is `<step>`. `taskq exp steps`
lists expanded steps, `taskq dag` shows the order, and `taskq dag --who <file>` tells whose output a file is.

### Recipes

A recipe (`command` in `queue/recipes.py`, plus `RECIPES` in the project's `recipes.py`) is a template for a kind of task: `params` are
parameters and defaults (`REQUIRED` = must be given, defaults may use `{other param}`); the other fields form the task spec (templates,
`{param}` replaced by the value; RECIPE_FIELDS). A task param named after a spec field (and not in the recipe's `params`) sets that
spec field (dicts merge, everything else is replaced); an experiment entry's `params` naming such a field (other than `key`) reach the
spec the same way. Any other param the recipe does not list is an error.

### Plugins

Plugins are found by filename under `~/.taskq/plugins/` and its direct subdirectories (overrides are `TASKQ_PLUGINS`, separated by `:`, or a legacy `plugins` list); only these names are read per kind, and they import only
`taskq_api` (`queue/taskq_api.py`). Plugins dirs inside the repo are carried in the executor bundle without listing them:

| file | exports | purpose |
|---|---|---|
| `recipes.py` | `RECIPES`, `VERIFY`, `PICK` | recipes; `VERIFY[name](spec, src, root)` checks a fetched result on the store before it is moved into place (raises `RelayError`), named by a recipe's or step's `verify`; `PICK[name](spec, root)` lists the files of a task's input dirs to send, named by a recipe's `pick` (`sites/names.py`) |
| `labels.py` | `PLAN_TITLES` | analysis titles for pushes and progress reports (`monitor/plain.py`; steps use their `label`) |
| `readers/*.py` | `PROGRESS`, `INFO` | how to read progress and training settings (`queue/spec.py` reads them, standard library only) |

Merging tables with duplicate keys is an error.

A task without its own progress reader (a plain command) can still report progress: `run_task.sh` gives its command
`TASKQ_PROGRESS` (`<out>/PROGRESS.json`). A command that writes `{"done": n, "total": m}` there (a temp file, then rename) gets a
percentage, and from the points each pass sees (kept under the data dir in `logs/progress.json` for `PROGRESS_KEEP`) an expected
finish time, in `taskq status --all` and `taskq progress`, carried to the hub like training progress. A task with its own reader
ignores the file.

## Problems

Which command or file answers what (what is wrong now, what happened, one task, one executor, the hub loop, agents, logs) is in the
taskq-check skill ([`../skills/taskq-check/SKILL.md`](../skills/taskq-check/SKILL.md)).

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
`taskq hub poke` asks for one now (`--wait`: wait until it has run, then print how it ended). A pass holds the pass lock
(`proto.PASS`, in the health state dir), as does `taskq self migrate --apply`; a pass that finds it taken exits 76 and the loop tries
again.

Wake files, in `<state>/wake/` (each a reason, logged and given to the pass as `--why`):

- **commands**: a command that may change the queue (a `change` of `proto.HUB_COMMANDS`, not a dry run, not run by a pass:
  `TASKQ_PASS`), run on the hub, writes one when it ends (`cmd.<command>.<nonce>`, `hubstate.poke`); so does `taskq hub poke`
  (`poke.<nonce>`).
- **hub jobs**: a hub job started by a pass (a transfer, fetch or backup: `refill.add`) writes one when it
  ends (`job.<id>.<nonce>`, `jobs.py`).
- A wake of kind `git` (`git.<nonce>`: a command waiting for the hub's clone, "Commands on the hub") makes no pass: it makes the git
  step due now.

Everything else is found by the next pass, at most `PASS_EVERY` later: what changed on an executor (each pass reads them), a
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

The loop's own timers (last runs in `<state>/hub-run.json`, carried across restarts):

- **progress**, every `PROGRESS_EVERY` while tasks run: a read-only `--progress` pass reads the executors that run them and records
  progress, expected finish times, GPU use and GPU usage logs. It acts on nothing and pushes nothing.
- **git**, every `GIT_EVERY`, between passes: fetch pinned revisions and check the candidate core and project together in temporary
  worktrees before fast-forwarding either live checkout. Failed preflight leaves the old pair in use. If publication itself is
  interrupted, pause scheduling and heartbeats until a retry verifies both live checkouts. A changed core also runs `skills/link.sh`;
  changing either checkout restarts `taskq hub run` in place.
  Local changes, divergent history or commits ahead of the remote block the update and are reported. Each step's start, end and error go into `hub-run.json` (`git`). Checks that keep failing are reported after `GIT_ALERT`
  (`health:git`).
- **housekeep**, every `HOUSEKEEP_EVERY`: a `--housekeep` pass drops input file lists no record names, compacts the hub database and prunes old bundles on the hub.
- **heartbeat**, every `HEARTBEAT_EVERY` while passes succeed: fetch `TASKQ_HEARTBEAT` when the hub's deployment sets it.

What the loop notices but only a pass can report (failing git checks) goes into `hub-run.json` (`loop.alerts`), and the next pass
raises it as a problem. Pushes follow `.taskq.toml`'s `quiet_hours` (hub time): in those hours only urgent problems are pushed, the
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
| `PROGRESS_EVERY` | 30 min | while tasks run, a progress pass (observation only) runs this often |
| `GIT_EVERY` | 5 min | hub run checks the core's and the project's origin for new commits this often |
| `GIT_ALERT` | 2 h | hub run reports failing origin checks once they have failed this long |
| `HOUSEKEEP_EVERY` | 24 h | daily upkeep: drop input file lists no record names, compact the hub database, prune bundles |
| `BACKUP_EVERY` | 24 h | a backup machine's backup_paths are copied there again this long after the last copy started |
| `BACKUP_VERIFY_EVERY` | 7 d | recheck backup destinations even for unchanged source files |
| `HEARTBEAT_EVERY` | 10 min | TASKQ_HEARTBEAT is fetched this often while hub run is healthy |
| `RETRY_WAITS` | 30 min, 90 min, 270 min | a failure of a class in RETRY_CLASSES is run again on its executor after each wait |
| `WORKER_WAITS` | 0 s, 30 min, 1 h | a resident worker that failed is started again after each wait (resident.resident_plan) |
| `XFER_WAITS` | 0 s, 0 s | a failed transfer (stage / fetch) of one claim is queued again after each wait (since the bundle last changed; relay.again) |
| `RETRY_KEEP` | 3 d | automatic retries further apart than this count from zero again |
| `DRAIN_FAILS` | 3 | this many different tasks failing on one executor within DRAIN_WINDOW (counted since its drain last changed; tasks of one workspace dir or one experiment count once, classes in DRAIN_SKIP not at all) drain it (soft) with the reason and a pushed problem, until taskq drain <machine> --clear |
| `DRAIN_WINDOW` | 1 h | the window of DRAIN_FAILS |
| `STRANDED_WAIT` | 6 h | a task waiting on an executor where no worker can run it (each worker of its kind drained with no end time, none of its kind, or the machine paused) this long: handed back to the hub queue when it has no progress there, else a problem naming taskq move (relay.stranded) |
| `BEAT` | 5 min | worker heartbeat interval |
| `MIN_LEFT` | 1 h | claim only with more than this many seconds remaining in the allocation |
| `STALE_BEAT` | 20 min | a claim whose heartbeat has not been renewed for this long is stale |
| `FRESH_LOG` | 15 min | a part log updated within this long counts as still running (not claimed) |
| `SITE_FRESH` | 2 h | executor state recorded by relay counts as current for this long; a machine with claimed tasks unreadable this long is reported |
| `FETCH_LATE` | 1 h | a fetch that succeeded this long ago while the hub still does not see the task done is reported |
| `PROGRESS_KEEP` | 6 h | PROGRESS_CACHE keeps points this recent |
| `AGENT_SKEW` | 5 min | an agent's signed request may differ from the hub's clock by this much (sync/agent_box.py) |
| `API_CACHE` | 10 s | seconds an answer also serves later requests for the same document and parameters |
| `API_TIMEOUT` | 1 min | seconds one document may take (it is not made then) |
| `API_WAIT` | 10 s | seconds a request waits for a new answer when the document kept may stand in (sync/web.py Documents) |
| `API_STALE` | 15 min | the oldest a document kept may be to stand in; Age (header): seconds since an answer began to be made |
| `GIT_WAIT` | 10 min | seconds a command waits for the hub's clone to have the caller's commit (TASKQ_AT) |
| `STOP_POLL` | 5 s | a worker looks for stop requests (taskq stop) of its running tasks this often |
| `STOP_WAIT` | 20 s | then it gives the stopped training this long to exit before SIGKILL, and releases the task |
| `STALL_WINDOW` | 7 d | legacy worker stall event lookback |
| `UNREADABLE_WAIT` | 10 min | a task whose data disk could not be read is released and not claimed by that worker again for this long |
| `AGENT_STALE` | 2 min | a machine whose agent has not called for this long is unreachable: xssh exits 255 at once |
| `AGENT_CATCHUP` | 10 min | clock entries missed while the agent was down still run, once each, when due this recently (sync/agent.py keeps a copy) |
| `HUB_STEP` | 1 min | hub run's own step (taskq site setup when needed, its clock, the file server, hub-run.json) runs this often |
| `HUB_LATE` | 3 min | taskq hub run --check (the container's health check) fails when the last step is older than this |
| `JOB_KEEP` | 24 h | an ended job is pruned this long after it ended, unless it is the newest of its name and failed |
| `EVENTS_BACK` | 24 h | taskq events without --since, -n or --key reaches back this far |
| `INTENT_KEEP` | 24 h | rm and move give up after this long (a stop they made is undone) |
| `SUMMARY_WINDOW` | 24 h | taskq status (monitor/summary.py): "due in the next" / "last" window |
| `SUMMARY_RUNS` | 30 d | finish estimate (taskq status, the overview): a step's typical run time is the median of its runs that ended done within this |
| `SUMMARY_PACE` | 7 d | finish estimate: the pace is the running task-hours per day within this |
| `META_TIMEOUT` | 10 min | a staging's file lists, checks and small writes (export, have, place; no bulk data) may take this long plus META_PER_FILE per input file, at most META_MAX; then they fail and the staging is retried (only the push of the data itself may take days; its tunnel, sync/tunnel.py, stops after an hour without progress) |
| `META_MAX` | 2 h | the most META_TIMEOUT grows to |
| `STAGE_HOLD` | 1 h | a staging (or cleanup) holding an executor's staging lock this long is reported (site:<machine>:stagelock) until it lets go |
| `STAGE_POLL` | 30 s | a staging waiting for that lock asks this often whether the hub queue still wants its task (stopped or removed: it gives up) |
| `JOB_CANCELS` | 3 | this many worker jobs of an executor in a row cancelled by someone else before they started raise site:<machine>:jobs, until one of its worker jobs starts |
| `JOB_CUTS` | 3 | a task whose run was ended this many times by its worker job's end (cancelled by someone else; preemption while it has no checkpoint) is stopped in the hub queue (site:<machine>:cut:<key>; taskq resume <key>); a time limit counts only with confirmed timing on the longest allocation; one full non-resumable run (JOB_LIMIT_FULL) with no checkpoint can stop the task at once |
| `JOB_END_WAIT` | 24 h | a worker job gone from the scheduler's list whose end state cannot be read yet is asked again each pass for this long |
<!-- /timings -->

### Task queues

The hub queue and each executor queue are the same kind of queue (`queue/taskq.py`): `tasks.jsonl` has one task per line (nice `nice`,
arrival `order`, key, recipe, params), `claims/<key>/` is a claim (heartbeat every `BEAT`, stale after `STALE_BEAT` without one), and
there are records for failures, skips, missing inputs, releases and stops. Task states are in `proto.STATES`. The hub keeps the same
records in its database `taskq.db` instead of files (`queue/qstore.py`, tables `task`, `claim`, `mark`, `switch`, `intent`), each
edit one transaction; executor queues stay files. Only the hub queue has a master switch (the `queue` row of `switch`); an executor's
queue is always on (to stop a machine, `taskq drain`).

The task row holds the submitted parameters and identity. The hub stores only the differences and explicit references
to identical fields in the resolved definition. Reading a task restores the full definition without running the current
plugins. Plans keep their own definitions even after a task leaves the queue. Skip records are lines in one mark per
task in their original order. Database migration leaves active claims and their task rows untouched.

The hub stores an assignment's executor once in `assigned`. Queue readers also expose it as `worker` and `host`.
On an executor the job and host keep their distinct names. `taskq status --all --json` uses overview version 2
(`proto.OVERVIEW_VERSION`). The worker commands `status --json` and `collect --json` use `proto.VERSION`.

A failure has one record: `release --failed` writes `failtail/<key>` (`proto.FAIL_TAIL_FIELDS`) with the reason given and the last 50
lines of the run's part log (each cut to 300 characters, about 8 KB at most; for progress bars only the text after the last carriage
return). While it is there the task is failed and nobody claims it; the worker keeps no other count of failures. The hub's check copies
it into the hub queue (with the machine), so it stays after the executor drops the task and its logs. `taskq show <key>` prints it, and
`--spec` with the failure and skip records; `taskq status` on an executor and `taskq site status` add its last meaningful line (`; last failure: ...`) to
the task's line, and the hub's event and alert for the failure name it too.

`taskq retry <key>...` clears the skips and the failure record in the hub queue, and logs an `EV_RETRY_CLEAR` event from which
automatic retries count again;
the next pass clears a failure that ended before that event in the queue of the executor holding the task, without waiting for
`RETRY_WAITS` and whatever its class. `taskq retry worker <machine>/<worker>` does the same for a resident worker whose restarts are
used up: a worker whose job failed is started again by a pass after each wait in `WORKER_WAITS`, then reported. `taskq retry <key>`
also removes that key's failed hub jobs, so the next pass queues its staging or fetch again.

Commands that edit the hub queue (`add`, `set`, `nice`, `take`, `rm`, `stop`, `resume`, `retry`, `proto.HUB_EDITS`) or write the hub
database (`note`, `notify`, `problems post` / `clear`) refuse to run inside a task's command when what they would write is the
executor's own copy (`TASKQ_TASK` set by `run_task.sh` and `TASKQ_ROOT` pointing at that executor root; `cfg.refuse_in_task`): there
`taskq add` would silently go to the executor's queue, where the hub never placed it, and `taskq note` to a database nobody reads. Run them
on the hub without `TASKQ_ROOT` and `TASKQ_STATE`. The hub's own calls to executor queues (the relay) run outside task
commands, and a local executor's calls drop `TASKQ_TASK` with the other hub-only variables.

Claim order: lower nice first; within a nice, half-done tasks first (has a checkpoint, or this machine has part logs and no failure record);
then arrival order. A `taskq stop`ped task is not claimed again; a worker
of the same queue running it stops and releases it within `STOP_POLL` + `STOP_WAIT`, while for a task the hub sent to an executor the stop reaches
the executor in the pass the command starts; `taskq resume` undoes it. After the release the entry stays in the
executor's queue as `stopped` (its results kept) and does not disappear: check that a stop has finished by the "released" line in
`taskq events --source relay` or by the hub queue's state. Resumed before the release, the task continues on the same executor;
resumed after it, the next pass deletes the executor's copy and its results and the hub queue dispatches it again with its current
params (a way to resend a not-yet-started task with changed params).

Operations that need more than one pass are rows of the hub database's `intent` table (`queue/intents.py`), advanced by every
pass before sending (rm intents again after it) and each change of state logged as an `EV_INTENT` event; `taskq intents` lists
them, `--drop ID` gives one up and undoes the stop it made. An intent not finished by its deadline (`INTENT_KEEP`) expires and undoes its stop;
it is reported once (`intent:<id>`) unless it is a move whose task already waits free in the hub queue, stopped by no one: then only
the pin to its target is lifted, and the task goes wherever it can like any other.
- `taskq rm` of a task in use: stopped at once in the hub queue (the next pass stops it on its executor), removed once released;
  resuming it or replacing it with a new task of the same name cancels the removal. The intent checks the original task and its
  own stop record together. Older intents without those identifiers are dropped and leave the stop for manual review.
  Unclaimed tasks are removed at once. `taskq rm --exp E [--only PARAM=VALUE...]`
  selects the experiment's queue entries and the matching step instances from the flow (a shared key suffix alone never matches); `-n`
  only shows what would be done. Removal also deactivates matching registered steps, including those not queued yet. Frozen
  definitions remain available; submit the branch explicitly with `taskq add --exp` to reactivate it.
- `taskq move <key> --to <executor> [--restart]`: stops it where it is, resumes it once released, and `refill.choose` sends it only to
  that executor (`intents.only`) until it is assigned there. A task half-done elsewhere is refused without `--restart`; the executor
  must be one the step's `place`, the spec's `place` and its worker kind allow; that executor's skip record for it is cleared.
  Replacing the task under the same key does not transfer a move or its stop to the replacement.

### Jobs

A job is a command a machine runs detached, with its own record in a jobs dir (`queue/jobs.py`): the hub runs its transfers,
fetches, backups and env builds as jobs in `<state>/jobs`, named `<step>:<key>`, and a resident executor runs each
worker as a job in `R/state/jobs`, named by its worker id. At most one job of a name runs at a time. The command waits until its
pid record is published; an earlier stop request cancels startup. A job ends done, failed or
stopped; one whose processes are gone without an exit code (a reboot) is lost, and its owner starts it again (a worker once there is
work for it) without counting a failure. Ended jobs are pruned `JOB_KEEP` after they end, except a name's newest failed one, which
stays until that name runs again or `taskq retry <key>` removes it. `taskq jobs [<machine>] [--all]` lists them, `taskq jobs log <id> [<machine>]` prints one's output. `taskq jobs stop <id>`
stops one of the hub's jobs with every process it started: TERM to the process group its command leads, KILL to what is left
after `jobs.STOP_WAIT` seconds (a job that ended leaving processes behind has those stopped); an executor's workers stop with
`taskq drain`, which lets each worker stop its own trainings.

### Workers (consume.py) and consumers

A bundle packs the worker and its consumer plugins into one executable Python zipapp, `worker.pyz`.
It requires Python 3 and the other runtime files in the bundle. Inspect with `python3 -m zipfile -l worker.pyz`.
The small `consume.py` launcher preserves the self-test and handoff used by installed workers.

On the hub, `taskq show KEY --log` includes the most recent snapshot of an active task's output and its
Slurm GPU pad log when present. Each executor probe returns up to `LIVE_TAIL_LINES` lines per log and
`LIVE_TAIL_LIMIT` bytes of text per site. The next successful probe replaces the snapshot. Check the timestamp
if the site is offline. Explicit `--data` and JSON output keep the original history format.
TaskQ filters common token and password patterns in snapshots and new failure records. This filter can miss secrets.
Keep secrets out of program output. Original logs remain on the executor for progress and recovery.
Fetching results still copies full part logs to the store.

A worker is `queue/consume.py` (`queue/worker_start.sh` activates the machine table's `worker_env` the same way as a task's env, and
starts it; without one it runs on `python3` from PATH, and a GPU pad needs `worker_env`): it claims tasks from this
machine's queue, starts `queue/run_task.sh`, collects exit codes, sends heartbeats, stops and releases. `run_task.sh` activates the env
from the spec, sets env vars and runs the command at the project root inside the bundle, writing output to the part log; the training
command must resume from its checkpoint (after a release another worker continues from it). A spec may hold tokens in `vars`, so it
never goes on a command line, which any user of the node can list: the worker starts `run_task.sh --stdin` with the task's arguments
on stdin (from a file only its account can read, already unlinked), `run_task.sh` hands them to `spec.py` on stdin.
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
| `TASKQ_STAGE_ROOT` | the `slurm` consumer plugin | node-local staging root: with `res.local_inputs` the inputs are copied there |
| `TASK_INPUT_MANIFEST` | TaskQ | internal path to the Store-resolved input manifest |
| `TASK_DYNAMIC_INPUTS` | TaskQ | internal marker requiring that manifest |
| `TASK_INPUTS_ROOT` | `run_task.sh` | where the command reads its inputs, at the same relative paths as in the data dir: the data dir, or the node-local copy |
| `TASKQ_DATA`, `TASKQ_LIB` | `run_task.sh` | the data dir; the core's `queue/` (the core's `bin/` comes first on `PATH`) |
| `TASKQ_PROGRESS` | `run_task.sh` | where the task's command may write its progress: `<out>/PROGRESS.json` |
| `TASKQ_TASK` | `run_task.sh` | the task's key; with `TASKQ_ROOT` set, hub queue and database edits from the command are refused (see "Task queues") |
| the spec's `vars`, `.taskq.toml`'s `task_vars` | `run_task.sh` | exported for the command (minus `task_unset`; a `task_vars` entry set already keeps its value; neither for a workspace step) |

`RUN_TASK_STOP_WAIT`, `RUN_TASK_BOSS_POLL` and `WORKER_TEST_GPU` replace timings and GPU records in tests only. The shell
variables `spec.py shell` prints for `run_task.sh` (`TASK_CMD`, `TASK_OUT`, ...) are in `proto.SHELL_VARS`.
`run_task.sh` runs the command once: the worker checks the GPU before claiming and handles a failure. Use `device` to choose a CPU or GPU worker.
Older inputs with `res.wait_gpu` or a single GPU count still load. These hints are omitted from the execution requirements.
Each GPU worker provides one GPU per task.

#### Consumers

Differences between executor kinds live in consumer plugins, the core's `queue/consumers/` (in `consume.plugin_list` order). Every hook
is optional:

| hook | when |
|---|---|
| `active(w)` | start: whether this plugin applies (absent = yes) |
| `setup(w)` | start: set the worker's name, concurrency, time limit etc. |
| `admit(w)` | before claiming another task: returning a reason means do not claim yet |
| `before_start(w)` | before training starts |
| `env(w, env)` | before training starts: change env vars for `run_task.sh` |
| `tick(w)` | every round |
| `idle(w, why, now, since, err_since)` | nothing running: return seconds to sleep, `None` = exit |
| `on_exit(w)` | before exiting |

A hook that raises never stops the worker: it is logged with the plugin and hook names and the worker falls back (a failing `active`
keeps the plugin, so its `admit` still decides; a failing `admit` means do not claim now; a failing `before_start` starts anyway; a
failing `env` leaves the env vars unchanged; a failing `idle` checks again after `TASKQ_POLL` seconds and exits once idle for
`TASKQ_IDLE_MAX`). Any other unexpected error in the worker goes through the normal shutdown: it stops training, releases the claims
of what has stopped, runs `on_exit` and exits 1.

| plugin | what it does |
|---|---|
| `slurm` | in a Slurm job: job id as the worker name, concurrency from the jobs entry's `slots` (read when the job starts, default 1), job time limit, node-local staging dir, exit after an idle period or after tasks fail shortly after start |
| `resident` | resident worker (a job named by its worker id): worker id as the name, cores and concurrency from the machine table's worker, exit after an idle period (exit 0, a pass starts it again when there is work for it) |
| `gpu_pad` | with a GPU pad: grow it to floor before training, subtract its memory when computing free GPU memory |
| `drain` | `taskq drain` (the hub writes `ROOT["overrides"]` over there): while this worker or its whole machine is drained, claim nothing; `on`: stop and release current tasks and exit 0; `soft`: exit once nothing runs, except under an automatic drain, where the worker's idle rule decides (a Slurm job waits up to `TASKQ_IDLE_MAX` for it to clear); an entry past its end time no longer counts |
| `gpu_idle` | claim only when, on every GPU in `CUDA_VISIBLE_DEVICES` (by index or UUID), no one else's processes are there; a GPU nvidia-smi cannot tell about (missing, failing, timing out, unreadable output) is not free |
| `gpu_share` | a second task on one GPU: after the first has trained for a while, claim another when average utilisation is low and half the memory is still free |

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
| `status_args(name)`, `read_status(A)`, `parse_status(name, raw)` | `relay.remote_status`, `site_ops status` | extra status args; the raw read on the executor (inside the bundle); the hub's parse into the remote status (`jobs`, `squeue`) |
| `plan(name, rs, run)`, `describe(sub)`, `start(name, subs, run)` | `relay.topup`, `taskq plan`, `relay.submit` | which workers to start this pass (built-ins: `resident.resident_plan`, `slurm.slurm_plan`) and their problems; start them |
| `env_launch(name, m, minutes)` | env builds (`sites/envs.py`) | how a build runs on a CPU there (None: nice, no GPUs, time limit) |
| `worker_cmd(name, w)` | `taskq machines show` | the command that starts a worker, or None |

#### Workers in Slurm jobs

The hub tops up Slurm executors in each pass through `slurm.slurm_plan` (`sites/slurm.py`, which also submits the jobs): when the machine
has tasks needing a GPU (ready and unclaimed, or training), fill every QOS quota in the machine's `jobs` gpu `qos` so queued jobs
keep accumulating queue time. Slurm executors run only GPU worker jobs; pure CPU tasks go to resident CPU workers.
Each job is `sbatch R/code/current/.../queue/worker.sbatch R/code/current/.../worker_start.sh`, every option on the command line (a script
file, not `--wrap`: one cluster cancels every job without a script after an hour in the queue); `current` is resolved
when the job starts, so it uses the bundle of that moment; a worker switches to a new `current` only when claiming a new task.
When inputs must be copied to node-local disk (`res.local_inputs`), the copy runs in the background after training starts
(`queue/inputs.py`). The node-local dir must be a private dir of this account (created 0700; one made by another account, or a link,
means inputs are read in place), only this account's other job dirs on the node are hard-linked from or cleaned up. Local copies use
a versioned path per source (canonical path, file identity, change time, size and exact mtime). Views keep the original relative
paths. Copies are read-only, checked by MD5 before publication and compared by SHA-256 with the source before reuse across jobs.

How worker jobs end (`relay.job_fate`, the executor type's `job_ends`): each pass follows the account's worker jobs in `squeue` (the
names `slurm.jobname` makes) and the tasks each held while running. For those gone from it since the last pass, one `sacct` call per
executor reads the end state, and each job is one event (`proto.EV_JOB_END`, `taskq events --site <machine> --kind job_end`) in
plain words: cancelled by you, by the system (root) or by another user, before it started (after how long in the queue, with
Slurm's reason) or after running how long; time limit; preemption; node failure; out of memory; ended by itself; failed with its exit
code. A job `sacct` cannot tell about (not installed, accounting off) is asked again each pass for `JOB_END_WAIT`, then recorded
with its end unknown. When the last `JOB_CANCELS` worker jobs of an executor were all cancelled by someone else before they started,
the problem `site:<machine>:jobs` gives the last one's reason, until one of its worker jobs starts. A task whose run is cut by its
job's end (cancelled by someone else; preemption while it has no checkpoint) counts it; at `JOB_CUTS` it is stopped in the hub queue
(with the reason `proto.JOB_CUT_WHY`). A time limit on a shorter allocation, or without confirmed timing, is inconclusive.
On the longest allocation it can stop a non-resumable task without a checkpoint at once (`proto.JOB_LIMIT_WHY`) if the run held
at least `JOB_LIMIT_FULL` of the job's run time. This interval ends at the `sacct` end time, not when the hub noticed it. A run the worker took later in the job only counts towards
`JOB_CUTS`, since a whole job may still fit it. Either way the problem `site:<machine>:cut:<key>` stands until `taskq resume <key>`,
which starts the count again. "No checkpoint" is the task's `resumable` in the executor's status as read in that pass: none of its
spec's `resume` globs matches a file under its output dir. Your own cancels and node failures are not counted. Relay state `jobfate` keeps, per executor, the
jobs followed, the run of cancels and the count per task.

### Sending tasks: relay -> refill.choose

There is one entry point for sending tasks: each pass calls `run_all` in `queue/relay.py`. Each pass:

1. **Read** (`prepare`): one ssh per unpaused executor reads its queue, each task's progress, jobs, free space, envs and bundle
   (`site_ops status`, one `@@JSON` line); when its bundle differs from the hub's, push the new one first and read again. When space is
   below the first `budget` item, remove cold inputs (see "Data").
2. **Per-machine actions** (`plan`): for each task assigned to this machine in the hub queue --
   - not yet in its queue -> `stage` (start `taskq internal stage` as a hub job: the store sends the input files not there yet, then
     the hub checks they are all there and adds the task to that queue);
   - queued or training there -> `beat` (renew the hub queue claim); finished there -> `fetch` (fetch to the store and verify);
   - verified on the store -> release the claim and drop the executor's copy. A newly fetched result
     carries an acknowledgement of its exact placement and file listing, written by the Store after durable publication.
     Lost replies replay that receipt rather than republishing the same result. A legacy Store that cannot acknowledge the
     generation must update its bundle before the executor's copy is dropped;
   - failed there: keep the claim and follow the retry policy (see "Failures" below): `forget` there once its wait has passed, or report
     it; `forget` at once when `taskq retry` was asked after the failure ended (`EV_RETRY_CLEAR` later than the failure record's time;
     not counted as an automatic retry); a failure record there that the hub queue does not have yet and that no such `taskq retry`
     covers -> `failtail` (copied into the hub queue, then `EV_FAILED` logged);
   - stopped in the hub queue, stop undone, nice changed -> `rstop`, `rresume`, `rnice`; missing inputs there -> `restage`. These
     follow `taskq stop`, `rm`, `move`, `resume` and `nice`, which change only the hub queue; `rnice` sets only the stored nice of a
     task queued or running there (a running task keeps running); `taskq nice` changes only the hub queue, so a value set while a
     pass runs reaches that queue at the next pass;
   - stopped in the hub queue before it reached that queue: the staging does not send it (it asks the hub queue before the transfer,
     every `STAGE_POLL` while it waits for the executor's staging lock, and again before placing and adding), and the claim is
     released only once its staging has ended;
   - its spec refused by that queue at staging (`add` exits `EXIT["spec_refused"]`: its bundle cannot read it) -> the staged inputs are
     dropped and the claim is released without counting a failure; that executor does not take it again until it switches bundles
     (relay state `refused`, also listed as `held` per machine in `taskq status`); bad there (its bundle cannot read the queued spec)
     -> released without counting a failure and dropped there, to be sent again with a fresh spec;
   - in that queue but no longer assigned to this machine in the hub queue (released, assigned elsewhere, removed): running -> reported;
     finished -> `fetch` first, and `drop` only once the store has the results; otherwise stopped or dropped there;
   - a failed `stage` / `fetch` / `restage` (mostly not the task's fault: tunnel down, busy disk timing out) is queued again by a pass
     after each wait in `XFER_WAITS` (from the failed run's end), and reported once those are used up, counting failures
     within one claim since the bundle last changed (a new bundle gets fresh tries); stopped by hand is not retried; an old failed one queued again later is not reported by a pass. Input work
     for one executor (`have` -> `push` -> `place`, and cleanup's `gc`) runs one at a time (a lock per executor on the hub), so
     stagings sharing files do not send the same file twice and cleanup never removes a file a staging has just found there. A
     staging's file lists and checks (`export`, `have`, `place`) each get `META_TIMEOUT` plus `META_PER_FILE` per file, at most
     `META_MAX`; running out fails the stage, which is retried as above. Only the push of the data may take days (its tunnel stops
     after an hour without progress). The holder of that lock writes its task, pid and start into the lock file; held longer than
     `STAGE_HOLD`, it is the problem `site:<machine>:stagelock` naming the task (or the cleanup), until it lets go.
3. **Assign** (`assign`, `refill.choose`): unclaimed tasks in the hub queue are assigned to machines in one pass. Order: nice -> half-done
   first -> arrival order. Each task's possible executors = its step's `place` (saved at submission) intersected
   with the spec's `place`, limited to machines with that worker kind (gpu / cpu), and to one executor for a task under `taskq move`; drop
   machines that skipped it (`skipped_by`; all skipped -> report `tqblocked`); a half-done task only goes
   to the machine with its progress; tasks whose inputs are already there come first. For `Site.fit`, the machine needs
   an eligible worker that is not drained, an active environment, a free slot (ready unclaimed below the
   machine's `ready`; when full it may swap out one without progress; all priorities need capacity), one job there may run as long as the spec's `hours` (its executor type's `job_hours`: on Slurm the longest qos time limit; skipped when the spec is `resumable` or has `resume`; with none left the reason says so, and `taskq move` there is refused), inputs present on the store, fits (after inputs + `out_gb` at least the second `budget` item remains on the root's disk), and its queue has not refused the spec with the bundle it uses now. Input sizes are measured on the store
   (`site_ops probe`). Executors on one disk share the reserve. Each task reserves its remaining estimated output, floored at zero.
   Inputs still staging remain reserved until the executor accepts the task or its claim is cancelled. Partial transfers still
   count at their full estimated size, and an unmeasurable pending input delays new disk-consuming placements on that disk.
   Extra bytes written by one task never raise the free space available to others.
4. **Do** (`finish`): carry it out, then top up workers: on a resident executor start a worker whose job is not running and
   not waiting out a failure, when a ready unclaimed task of its kind is there; on a Slurm machine submit jobs by the rules above.
   How many to start is computed only here; adapters in `sites/` only read state and follow instructions.

#### Failures

One policy, at the hub (`relay.plan`), by the class of the failure record (`proto.fail_class`: the first of `proto.FAIL_CLASSES` whose
pattern its log lines or reason match; none: `error`):

| class | what the hub does |
| --- | --- |
| `killed`, `oom` (`proto.RETRY_CLASSES`) | keeps the claim and, after each wait in `RETRY_WAITS` (measured from the failure or the last retry), runs `taskq.py forget` there (clears the failure record, so a worker there claims it again and resumes from its progress); once they are used up, a problem that needs you |
| `stall`, `missing`, `error` | keeps the claim and pushes a problem at once (`taskq show`, then `taskq retry` or `taskq move <key> --to <executor>`); `stall`: the part log has the worker's `proto.STALL_LINE` (it stalled again within `STALL_WINDOW`) |

`proto.EV_RETRY` events count the retries since the last `taskq retry` (`EV_RETRY_CLEAR`); retries further apart than `RETRY_KEEP`
count from zero again. When `DRAIN_FAILS` different tasks fail on one executor within `DRAIN_WINDOW` (counting `EV_FAILED` events
since its drain last changed; classes in `proto.DRAIN_SKIP`, `stall` and `oom`, lie in the task and do not count, and the tasks of
one workspace dir or of one experiment count once), the hub drains it (`soft`, by `proto.DRAIN_BY`, with the keys as the reason): running tasks finish,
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

A task claimed for an executor where no worker can run it for `STRANDED_WAIT` (every worker of its kind drained with no end time,
no worker of its kind there, or the executor paused with no end time; counted from the claim or the latest of those switches) is
handled by `relay.stranded` in `assign`: staged there, unclaimed and with no progress there or on the store, it is dropped there and
released into the hub queue like a swap (the release is a relay event with the reason); half-done, it stays and a problem
`site:<executor>:stranded:<key>` names the drain to clear and `taskq move <key> --to <executor> --restart`; on a paused executor
(not read, its workers may still run it) only that problem, asking to clear the pause. A drain or pause with an end time waits for it.

Alert when a machine is unreachable for more than `SITE_FRESH`. Tasks assigned to a
name that is not an executor are reported by `relay.py`.

#### Check on add

`taskq add` on the hub already refuses a spec that could only fail on an executor (`check.preflight`): a `{name}` left unfilled in
`cmd` or `inputs_cmd` (`{data}` and `{repo}` are filled there), or a repo file named there that the bundle built from `origin/main`
leaves out (its suffix, size or `bundle_skip`, with the reason) or does not have (not committed and pushed, or outside the bundle's dirs).
Remote output directories (`out` and `fetch.also`) must be at least two levels below the data directory. `taskq check` also
verifies that at least one executor satisfies each expanded task's placement, worker, environment, resource and time requirements together.

### After training: advance and flow

`queue/flow/compile.py` derives instances and order from the experiment table: within one task in order (training -> `after`'s first step
-> second ...); an input (wildcards included) that falls in another instance's outputs is ordered after that instance, across experiments;
inputs that fall in no output are raw data. Checks: unknown names in templates (`cmd` and `inputs_cmd` are filled here too, so a bad name
shows at once), wildcard outputs, overlapping outputs, an input inside its own outputs, `temp` patterns that leave the output or match a
done marker, and cycles.

At submission, `experiments.compile_plan` records the selected sources and their consumers. It includes other
prerequisites as read-only dependencies. A summary can wait for results of another experiment without scheduling
that experiment. Invalid dependencies block submission. Use `taskq check` to validate the full catalog. Later edits
to the catalog do not change submitted commands, dependencies, placement or priorities. Use `taskq nice` to
change a priority and `taskq move` to request a different eligible executor.

`queue/advance.py` evaluates all submitted work in one pass.

1. Check completion on the store. An active fetch keeps the result unavailable.
2. Apply explicit `rerun` rules. When an input is newer, delete the literal completion files and verify their absence.
3. Add ready steps in one queue edit. Skip queued tasks and read-only dependencies. A workspace holds its
   directory until its last copy has been cleaned up.
4. Delete temporary files only after every consumer has finished and its result has been fetched. A directory
   must be empty before removal.

`taskq plan` previews the same decisions. Turning off `AUTO["advance"]` previews both workflow and workspace
advancement without applying it. Worker capacity and available machines are evaluated at dispatch time.

### Workspaces

### Explicit mounts

Use `[[step]]` with a single `command`, an optional `name`, one optional `env`, and optional
`[step.resources]` (`gpu` defaults to false, `memory_gb` and `vram_gb` accept positive integers).
The project generates combinations and verifies its own results. A nonzero exit fails that step.
Keep scripts idempotent and resume from files under writable targets. Later steps run in order,
possibly on another executor. Only confirmed success advances the pipeline.

A pipeline can name itself with `name`. Its top-level `after` names other pipelines by directory,
TOML path or a submitted workspace key printed by submit. A key waits for the entire pipeline.
Relative paths start at the pipeline directory. Submit a directory with no pipeline at the top
to discover mounted pipelines beneath it. Discovery skips hidden and linked directories and stops
at each pipeline. The hub checks the batch before inserting all first steps in one transaction.
Existing task keys keep their identity. Use separate directories for distinct runs.

Declare `[[mounts]]` with `source`, `target` and `mode`. Sources must be visible to the store.
Targets are disjoint relative paths below the workspace, outside its reserved `.taskq` directory.
A source may be a file or directory, including a hidden path. A missing writable source starts
as a directory. Mount its parent to produce a new file. Input availability is checked during
staging, so a previous pipeline can create it. Submission freezes the plan and does not snapshot
file contents. Leave the sources alone once submitted. Do not patch a mounted step.

* `ro` shares a cached copy per executor and input version. The command must never modify it.
  TaskQ does not impose OS-level write protection. External links in the workspace also share
  inputs. Specify dependencies with `after` even for linked data.
* `rw` starts from the store's contents. Only one task may use the writable source at a time.
  Arrange this in the project using separate directories or dependencies. The executor sends
  its inventory, the store verifies incoming files and applies additions, changes and deletions.
  Internal relative links are allowed. Keep links inside their own writable mount.
  An unreachable executor retains its claim. Failed or stopped tasks synchronize available
  results before retry or release, without publishing a success marker. Do not change a
  writable source concurrently. Unexpected local additions can block publication.
* Unmounted files belong to the step. Keep cross-step outputs and checkpoints under `rw`.
  A pipeline with no mounts only returns task metadata and logs.

Use `taskq submit --cmd 'sh run.sh' --mount ./run.sh:run.sh:ro --mount ./out:out:rw` to send
one command without a local workspace. Relative paths start at the calling directory.
Repeat `--mount` and `--after` as needed. Optional flags include `--name`, `--env`, `--gpu`,
`--memory-gb`, `--vram-gb`, `--nice` and `-n`. Only declared files reach the executor.
The hub keeps the frozen plan and creates bookkeeping under its state directory at staging.

### Whole-workspace pipelines using cmd

`taskq submit DIR` and `taskq submit DIR/pipeline.toml` use the same task keys and markers.
`taskq submit DIR/trial.toml` takes the containing directory as the workspace and uses `trial.toml@N` as its step token.
Two files in one directory share data, so only one can be active at a time. Use `taskq patch DIR/trial.toml` for its running step.

Optional `[params]` scalars are shared. Arrays expand into combinations in declaration order. The steps run serially
for each combination. Use `{seed:q}` for a shell-quoted value. Trailing `gather = true` steps run once with
`{seed_list}` holding the values separated by spaces. A step's `after` can name earlier steps. The top-level
`after` waits for other workspaces or named pipeline files.

A workspace is a dir on the hub's disk with a pipeline file `pipeline.toml` at its top: an optional `label` and one `[[step]]` table per
step, in order, each with its commands (`cmd`, run one after another with bash; the first that exits non-zero fails the step), and
optionally `env` (none: the commands run in the worker's own shell), `vars`, `device`, `res`, `place`, `out_gb`, `name`, `quiet_min`, `hours` and `resumable` (WS_FIELDS and WS_STEP_FIELDS; `vars` and the last three as
in a recipe, and `taskq submit` warns at once when `hours` is above every allowed executor's job time limit and the step is not resumable), and an optional top-level `after` (below). A step gets neither `task_vars` nor `task_unset` (they are a project's settings). `taskq submit <dir> [--nice N] [-n]` reads it on
the hub and queues one step at a time: each step is one task in the hub queue (recipe `ws`, key = the workspace's real path without the
leading `/`, then `@` and the step number from 1). It starts at the first step whose done marker `.taskq/done/<step>` is missing in the
workspace, and refuses a workspace with a step in the hub queue that is not done, or with every step done. A step without `out_gb` gets
the workspace's size with a little headroom. A step's `env` may name an env file in the workspace instead of an env (`env = "environment.yml"`, ending in
`.yml` / `.yaml`, in the format of the env descriptions below); see Envs from a workspace's env file.

`<dir>` becomes its real path (links resolved) where the command is typed, and when the command runs in the hub's container ("Commands
on the hub"), the container refuses a dir that is not the same dir there, naming the dirs mounted into it ("the hub does not see ...").
A dir without a pipeline file is queued in one command: `taskq submit <dir> --cmd "<command>" [--cmd ...] [--gpu] [--env <name>]
[--hours N] [--place <machine>] [--var NAME=value]` writes a one-step `pipeline.toml` from these flags (`-n`: only shows it), then
queues it as usual. With `--cmd` it refuses a dir that has a pipeline file and never overwrites it; without `--cmd` these flags are
refused (the pipeline file says how the steps run). For example `taskq submit . --cmd "python train.py" --gpu --env torch`.

Submission saves all steps and their dependency counts together with the first queued task. The hub sends a copy
of the workspace to the executor and accepts its completion marker last during fetch. The next step inherits
the previous step's priority and uses the saved command and environment. Its disk allowance accounts for the
current size of the directory. Editing the pipeline file cannot change a submitted step. File changes can still
be sent with `taskq patch` and retain the normal conflict checks.

What a workspace may hold: readable regular files, dirs and links, and no whitespace, control characters, `*`, `?` or `[` in its
names; its own path has none of these or braces, and it is not the store's data dir or a dir directly in it. `taskq show <key>` prints
a step's commands; `taskq status` shows "<label>, step i/n" next to it. Its Progress counts
workspace steps by dir, not by label: rows start one level below the common parent of all workspace dirs, and the row with most
tasks is split into the level below while the rows stay within `SUMMARY_DIRS` (`queue/taskstate.py`). `taskq status <words>`
matches labels as well as keys and counts the matches per dir holding their workspaces. Other steps of a single task that is done
or not queued yet share one "other steps" row at the end; one with a task running, waiting, failed or otherwise unfinished keeps its
own.

A link inside the workspace can refer to another readable file or dir in the same workspace. The target must exist and cannot
be a parent of the link or under `.taskq`. The executor recreates the link inside its copy. An external link must point to
a readable file or dir outside the workspace, away from any ancestor of the workspace, and cannot point to the
store's data dir or a path directly in it; a hidden path (any part starting with `.`) or one holding the home dir is never sent. What it points to (its real path) goes to that path's own place on the executor,
`R/data/<exec_rel>` (the same rule as the workspace dir), like any input: once per executor, shared by the tasks there, skipped when
size and mtime match, and cleaned up through cold (a linked dir is a view). The copy gets a link at the same place pointing there
(site_ops `ws_links`, after `place`: an executor whose bundle lacks it fails the stage, which is retried). Fetch keeps the links the workspace sent and can bring back a new link within the copy.
It refuses a result that puts a file or dir where
a link was sent or would write or delete through a link of the workspace dir. When what a link points to changed on the store while
another unfinished task on that executor still reads the old version, the stage is held until that task is done (relay state `in_use`;
`taskq show` says by which task).

`after` lists workspace dirs (relative to this one, or absolute) that must have every step done before any step of this one is sent; a
link into another workspace (the nearest dir above its target with a pipeline file, recorded in `.taskq/linked.json` when a step is
queued or staged) adds that workspace the same way. The hub sends no step while one of them has steps left or its last copy is still
on an executor; `taskq show` and `taskq plan` say "waiting for <dir> (k/n steps done)", or which of its steps failed (the waiting one
stays held until that is fixed). `taskq submit` refuses an `after` entry that is not another workspace and a cycle through after and
links.

A workspace fetch includes user files ending in `.tmp`. It waits for an executor bundle that can confirm a complete listing.
The store checks the sent list and the local versions again before applying downloads or deletions. A concurrent edit stops
the merge so the next attempt can plan again. A different existing conflict copy must be moved aside first.

`taskq patch <dir> [file...] [-n]` sends the files changed in the workspace since its current step went out (against
`.taskq/sent.json`, the list its copy was sent with), or only the named files or dirs, into that step's copy: the store pushes them
under the copy's `.taskq/in`, then the executor's `ws_patch` moves each into place under its lock, except a file whose version in the
copy is no longer the one sent (the step changed it: kept and named); a file the copy already has in that version is not sent again.
The sent list then records the new versions, so these files come back without side files, and the task's events record the patch. A
file deleted in the workspace stays in the copy. The executor rechecks the step and its queue entry under the lock before applying a patch. A step that has finished there is not patched; a running one keeps what it has read
already (`taskq stop`, then `taskq resume` starts it again); a failed one runs with the new files on `taskq retry`. An executor whose
bundle has no `ws_patch` yet refuses, and the command says to try again once it has switched bundle.

### Store and site_ops

All operations that read or write data run on the machine holding the data: the hub runs `queue/site_ops.py <op>` inside that machine's
bundle through `relay_remote.op` (executor) or `store_op` (store) (arguments are JSON on stdin, the result one `@@JSON` line). The list of
operations is at the top of `site_ops.py`: for an executor root, `status`, `states`, `have`, `place`, `ws_links`, `list`, `drop`, `gc`, `env_mark`, `env_states`, `ws_patch`;
for the store, `done`, `probe`, `rm`, `export`, `pull`, `sent`, `collect`, `backup`; and `push` for sending files.

### Data: inputs, cleanup, fetching

- **inputs**: a task's input files sit on an executor as plain files at the same path relative to `R/data` as in the store data dir,
  and commands read paths under `{data}` as usual. Tasks on one executor share them by path. The store's `export` lists each file with
  its size and mtime (no hashing); a file counts as there when it is a regular file with the same size and mtime (`have`, stat only).
  Staging asks `have`, has the store `push` the rest (the receiving side checks each file's MD5 and renames it into place), then
  `place` writes the task's small text inputs and checks every file again under the executor's lock (`R/state/data.lock`); anything
  still missing fails the stage, which is retried, and the task is added to that queue only after that check. A stage interrupted
  halfway sends only what is not there yet when it runs again. A task's `views` are the input dirs it reads whole, `placed` its input
  files outside them; the hub keeps both, and the list of input files, in its record of the task. What a workspace's links point to
  is an input of its steps the same way (Workspaces).
- **cleanup** (`gc`, `queue/relay_store.py`): dropping a task removes its outputs and cleanup paths at once (those no other task uses);
  its input paths no other task uses go cold (relay state `cold`, with the time). When a machine with a `budget` has less free space than
  the first item, each pass removes its cold paths oldest first until that much is free again; paths a staged task uses are never
  removed, and cleanup waits while a staging to that machine holds its lock. Staging a task whose inputs are cold takes them out of cold
  first and reuses whatever is still there.
- **fetch** (`fetch` -> the store's `pull`): that side lists outputs (`list`, same rule as "done") and fetches them to `.relay_in/<key>` under
  the store data dir, verifies them, moves them into place, and writes marker files (`MANIFEST.json`, top-level files) last. Done is judged
  by actual files on disk; while a copy, fetch or transfer is running it is not done and the source is not cleaned up.
- **backups** (`queue/backup.py`). On a backup machine set `backup_paths` to a list like
  `["store1:/data/results", "lab1:/data/results", "lab1:/scratch/results"]`, using names from the machine table.
  Each goes under `<backup>/<machine>/<absolute path without leading slash>`. Bare paths are rejected.
  To include fetched results, list their parent data directory in `backup_paths`. A fetch completes independently
  of the backup schedule. Until the next successful copy, the store may hold the only copy of new results.
  When a container is the store, set its `backup_host` to the machine sharing that mount.
  The store validates sources and destinations before copying. Missing, nested, conflicting or unsafe roots fail the job.
  A paused or unreachable machine delays the batch. Remote sources transfer in batches through the store.
  The hub runs a job per target every `BACKUP_EVERY`. A source scan still runs each time. An index on the store lets
  unchanged files skip destination checks until `BACKUP_VERIFY_EVERY`. Run `taskq internal backup <machine> --full`
  to check destination sizes and mtimes immediately, for example after restoring a disk. This does not compare file hashes.
  The transfer uses `BACKUP_LIST` entries per check and adaptive batches capped at `BACKUP_FILES` files and `BACKUP_BATCH` bytes (except a larger single file) per push. Each batch yields to queued task transfers. Missing source files leave the existing destination intact. Links to copied paths
  point to the copy. Deleting a source file leaves its backup intact.

#### Transfer

Bulk files between the store and executors go through `sync/tunnel.py`: the store runs a file service at the machine table's store
`transfer` address, and all connections are initiated by the other side. Sending to a machine with ssh is a push (the other side
downloads), fetching from it a pull (the other side uploads in chunks); `taskq check` asks for the store's `transfer` when any
executor has ssh. A file already at the target as a regular file with the source's size and mtime is skipped without being read;
any other is written to `<name>.tunnelpart`, checked against the size and MD5 of the bytes sent, flushed to disk, renamed into place
and given the source's mtime. Failed uploads discard their temporary files and report the error. A missing receipt never deletes a prior copy. Transfers on the same
machine (such as a store that is also an executor, or an executor with `ssh=None`) copy directly: a push hard-links when both sides
share a filesystem (checking inode and size), anything else is copied and its MD5 compared with the source's. `taskq copy` copies a
file or a tree by relative path to or from a machine the same way (one side `<machine or ssh name>:<path>`; `-n` lists, `-u` keeps
copies at the target that are newer, `--exclude` / `--only` match path components); the other side is listed with one ssh command.
`taskq copy` uses nanosecond mtimes for both its preview and the copy. Scratch caches allow whole-second precision.
The public address must be https (plain http only to localhost; `taskq check` reports it). Each transfer is a session whose random
token travels in a request header, never in the URL, and allows only the files in its list; received files never get setuid, setgid
or sticky bits. One file server process on the listen address serves all sessions and exits when idle (never while `taskq hub run` is up on that
machine: there only that process starts or replaces it, and a dry run starts none); before using it, a transfer
checks that the server answers a challenge with a key only this account can read (`tunnel_srv/serve.key` in the state dir, 0700):
another account's process on that address makes the transfer fail without sending it anything, and our server of an older version
is stopped and replaced.

#### Agents

Every command the hub runs on another machine (reading status, adding tasks, starting workers, submitting Slurm jobs, starting and
polling transfers, scheduled backups) goes through `sync/xssh`, an ssh stand-in that takes a machine name where ssh takes a host
(`xssh <machine> <command>`; `--machine <machine>` and plain ssh names work too; `taskq check`
reports a machine name that is also another machine's ssh name). For a machine with `agent=True` in the machine table it goes to
that machine's resident agent (`sync/agent.py`) instead of ssh; for every other machine it runs the real ssh at the machine's `ssh`.
Only the store can use agents (they call its file service); elsewhere xssh goes to the machine's `ssh`, and to a machine without
ssh exits 255.
The agent only connects out, to the same file server and public address as transfers (a VPN or inbound ssh is not needed once it
runs): it long-polls `/agent/<machine>/next` for commands, runs each in bash in the home dir as an ssh login would (`~/.bashrc`
first, a clean environment however the agent was started), streams stdin in and stdout / stderr back while the command runs, and
reports the exit code. The agent confirms each launch with the hub first. A caller that is killed stops refreshing its `.alive`
file and the agent stops the command. Failed stdin transfers fail the call. If launch confirmation or the command heartbeat is
lost, xssh reports failure rather than silently replaying a command of uncertain outcome. An agent not
seen for `AGENT_STALE` is unreachable: xssh exits 255 at once, as ssh does when it cannot connect, and `-O check` answers for an
ssh master the same way.
The hub contacts a machine only when `relay_remote.unreachable` finds no reason against it: the machine is not paused, its agent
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
  as the main process of its container (`deploy/hub/`) or of a service on a bare host. Every `HUB_STEP` it runs `taskq site setup` when
  needed (the first step, after one that failed), steps the clock (`@reboot` once per boot of its host or start of its container),
  starts the file server again when it does not answer on the transfer bind as ours, and
  records itself in `<state>/hub-run.json` (`taskq hub run --check`, the container's health check, fails once that is older than `HUB_LATE`);
  a part that fails is logged and tried again at the next step. When `taskq self update`
  brings new code it starts itself again in place, once the new code loads and no pass or git step runs (it starts no new pass
  meanwhile); the file server and the hub's jobs keep running. SIGTERM
  (or SIGINT) stops the running pass and the file server and exits 0; independent hub jobs keep running (a container stop ends them, and the next passes start
  the lost ones again). One runs per account (`hub-run.lock`), and it refuses to start where this machine is not the hub or the
  project is not the hub's repo in the machine table. While it is up, only it starts or replaces the file server on the hub: transfers and dry runs do not start
  it, and it does not exit when idle. A pass only reports it (`agent:<hub>`, after a few minutes) and does not start it. `taskq check` reports a
  hub with `agent=True`.

#### Commands on the hub

The commands that read or change the hub queue (`proto.HUB_COMMANDS`: `status`, `show`, `add`, `set`, `stop`, `rm`, `drain`,
`hub poke`, `site ...` and the like) run on the hub; elsewhere they refuse, saying where the hub is. When the hub runs in a
docker container on a machine's host (the hub's `container` in the machine table, and neither it nor this machine has `ssh`),
`taskq` on that host runs such a command in the container instead, as typed: `docker exec -i [-t] -e TASKQ_BY=<user>@<host>
<container> taskq --project <the hub's repo> <command> <arguments>` (`proto.HUB_EXEC`), so stdin, the output and the exit code
are the command's own and Ctrl-C stops it. A dir it names (`taskq submit`, `taskq patch`) goes as its real path, with that path's
device and inode (`TASKQ_SEEN`): the container refuses a path that is not the same file or dir there (its own home, say, is
another dir at the same path). Not with `--here` (this machine's own state), with `TASKQ_ROOT` set (a task on its
executor's own queue), or for `--help`, which runs here. Outside a project the installed client uses
`--no-project`. A previous project's location is never used as a default. A core checkout run by its path (not the installed
taskq, `TASKQ_HOME`) refuses such a command on that host: run the installed taskq, or the checkout inside the container.

The command runs in the hub's clone of origin/main, not in the checkout it was typed in. A command that changes something (one
`HUB_COMMANDS` calls `change`, or a read one with a modifying option or subcommand in `HUB_RAISES` or `HUB_ACTIONS`, including `jobs stop`) typed in a git checkout is refused unless
the checkout's HEAD is on origin/main (`push it first`); otherwise it carries the checkout's origin and commit (`TASKQ_AT`), and
in the container it first waits until the hub's clone has that commit: when it does not yet, it asks `taskq hub run` for its git
step now (wake kind `git`), which runs at once or when the running pass ends, and waits for it, at most `GIT_WAIT`; it stops
early, saying why, when that step failed or ended without the commit. A checkout of another repo than the one the hub runs is
refused. Read commands (`status`, `problems`, `events`, `show`, `log`, `progress`, `wait`, ...) run at once, and they and `taskq plan`
never change the hub database (`TASKQ_DRY`, `db.dry_path`: with none yet they use a private one in a temp dir). A database older
than the code running it is refused (migrate it with an older taskq first); one newer opens read-only. Changes not committed in the experiment table (or in a config dir inside the repo) are not
used; the site settings dir is read as it is. Who typed it (`TASKQ_BY`) goes into the switches and intents it sets.

#### The web console

The hub's queue can be read in a browser at `<public address>/ui/`, by people only and read only. Four layers, each usable on
its own:

- **Documents** (`monitor/hubapi.py`): `taskq hub get <document> [<parameter>=<value> ...]` prints one document of the hub API
  as a line of JSON, on the hub, from what the last pass left on disk (it connects to no machine). When the store is separate, the hub combines its current queue with
  the last successful store observations. The summary flags missing or stale observations after `SITE_FRESH`.
  Scheduling still checks the store directly. `index` lists the
  documents; `summary` is what `taskq status` prints, `tasks` what `taskq status --all` prints, `task key=<key>` what `taskq show`
  prints, each as data. `transfers` lists running transfers with progress, speed and recent log output. Its `history` lists
  retained transfer jobs in reverse finish order. Both lists exclude environment builds. `transfer_log job=<id>` reads one
  transfer's recent output. Log previews contain up to 50 lines from the last 16 KiB.
  Fields are in `proto.py` (`API_*`) and are add-only: a field that changes or goes bumps `API_VERSION`,
  which is in the path and in every document. A request that cannot be answered prints `{version, error: {kind, text}}` and
  exits 2 (`bad_request`), 4 (`not_found`), or 5 (`failed`: the queue could not be read to confirm whether the task exists).
- **Gateway** (`sync/web.py`, on the file service) serves the documents under `/ui/`. `GET /ui/api/v6/` reports the API
  version and who is signed in. `GET /ui/api/v6/<document>?<parameter>=<value>` returns a document. When the console is enabled,
  each scheduling and progress pass publishes `summary` and `tasks` together in `tunnel_srv/serve.queue`. Both use the same
  queue, executor readings and store observations. The gateway checks the live project, API version and snapshot age before
  serving either one. Conditional requests with a matching ETag return 304.
  Missing or expired snapshots, task details and transfer logs use `taskq hub get` in a child process in the hub's
  live project. The gateway shares these answers for `API_CACHE` seconds, with up to `API_BUILDS` concurrent builds.
  A previous success up to `API_STALE` seconds old can stand in after `API_WAIT` seconds. `Age` reports the age of the
  answer in seconds. Refusals carry the HTTP status of their kind (`proto.API_ERRORS`).
- **Page** (`sync/ui/`) shows alerts, running, waiting and unfinished task counts, estimated time remaining, running
  tasks in stage ETA order, machines and transfers. The task alert links to currently blocked tasks. The 24-hour
  panel counts distinct tasks that failed during that period, including tasks that have since been retried.
  Selecting a machine shows its latest reading and a link to its tasks.
  Resident executors report host CPU and memory, load and individual GPU readings. Slurm executors report the configured
  account's jobs and the resource allocations on each visible node. After Slurm denies node access, the hub remembers
  the restriction in that executor's saved report. Subsequent checks skip the node query and read personal allocations
  with the same account-scoped `squeue` call that lists jobs. The executor status check gathers these readings.
  Opening the page never probes a machine. Use `/` to search tasks. Search, filters and sort order are in the URL.
  Task details include scheduling decisions and a timeline of recent events. Both transfer views estimate the finish of
  the current batch using its last progress sample. Later batches have no known total. The Transfers tab displays recent
  output for each running job. Expand a row in Transfer history to read its log while the hub retains the job (`JOB_KEEP`).
  The visible page checks for updates every five seconds and checks again on returning to the tab. The header also has
  a manual refresh control. A failed refresh keeps the last successful reading with a warning.
  Run `node sync/test_ui.cjs` with Playwright and Chromium installed for browser tests using local fixtures only.
- **Finish estimate** (`monitor/summary.py`) uses stage progress, historical step runtimes, worker slots, dependencies
  and transfer times. The forecast can include dependent work that has yet to enter the queue. The page shows how
  many tasks the forecast covers when some are blocked or lack an estimate.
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

### GPU pad

Inside a Slurm job, when the machine table has `gpu_pad=(floor, target, high)` (MiB), `queue/gpu_pad_start.sh` starts `queue/gpu_pad.py` in
the job: hold floor while nothing trains; grow to target once training memory is stable; yield when total usage exceeds high. The worker
grows it to floor before training (the `gpu_pad` consumer, or `taskq pad room`), and its memory is subtracted when computing free GPU memory.
The pad and the worker talk through files in this account's private dir on the node (`proto.gpu_pad_base`: `/tmp/taskq_gpu_pad_<uid>/<job>.mib`,
`.ready`, `.start`; the pad does not run when that dir is a link or another account's), read and written only as regular files of this
account, never through a link.
The thresholds come only from the machine table's `gpu_pad` (`gpu_pad_start.sh` passes them as `TASKQ_GPU_PAD_FLOOR_MIB` / `TARGET_MIB` /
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
envs (`envs.wanted`). Builds run only on demand: `taskq site env <machine> [<env>...]` starts one hub job (`env_build:<machine>`, one per
machine at a time) that builds the named envs, or with none named every needed env that is not ready, base envs first (an env whose base
is not ok is skipped), and returns; `--wait` builds in the foreground (what the job runs). An env without a lock is not built. Each build first checks the free
space under `env_root` against what the lock needs (not enough writes `.failed` with `nospace`), then generates a bash snippet and runs it on
that machine's CPU (Slurm uses `env_job`'s srun). A new version is built in `<name>-<hash>/` and only after a passing check does the
`<name>` symlink switch and `.ok` get written; running tasks are unaffected. A failed build fails the job (`taskq jobs log <id>` says why)
and is not retried. Executors whose env is not ready are not chosen when assigning tasks, and each pass reads the marker files with the
executor's status and reports one problem `site:<machine>:env` listing every needed env that is not ok with its state (not built, spec
changed, check failed, no space, building) and the command `taskq site env <machine>` (recorded, not pushed, while every one of them is building).
`taskq env lock` names that command for each machine using the env it locked.

The hash (`mtab.spec_hash`, what `.ok` records) is the description plus the lock of the variant used there. A lock pins its base's lock,
so a venv with a current lock keeps its hash; a stale lock (`mtab.lock_stale`: the description changed
after locking, or the base was locked again) changes the hash and is not built from (lock it again), so an env never shows ready while
built from an old description or on an old base.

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
`taskq site env <machine> <env>` there (the same hub job, one per machine at a time) and the step waits; `taskq show` says it is being
built. A failed build makes the step wait with the end of the build log as reason (and the next executor that can take it builds it
there), and the machine's env problem names it with the command to build it again; it is not retried by itself. Built envs stay like
any other.

### Format cutovers

The on-disk format has a version, `proto.FORMAT`. Each place records the version its state is in, one line in a stamp file: the hub state
dir (`format`) and each executor and store root (`state/format`); no stamp is format 0. Code runs only on state in its own format: on
another, a scheduling pass does nothing but say (and push once) that `taskq self migrate` is needed, `taskq internal
stage/fetch` refuse, and `taskq worker next` claims nothing (exit code 12, paused; tasks already running keep going); `taskq plan` notes it. Workers
of older bundles do not read the stamp. A new root made by relay and a new hub (no database yet) are stamped with the current format.

The separate `taskq self migrate --tasks` command imports an existing hub queue without changing the format.
It compiles the existing table with the queued sources, including ad hoc inputs to global summaries. Run the preview
first. With `--apply` it takes the pass lock between passes, snapshots the database, checks for concurrent edits
and records the plan and task specifications in one transaction. Running tasks keep their original rows and claims.
Their frozen specifications are stored in `mark` until the matching release promotes them. An incomplete claim is
also preserved. Missing definitions or stale locks for pending workspace steps prevent the import. Fix the inputs
and repeat the same command. No executor switch, requeue or process stop is involved.

`taskq self migrate` checks the Hub and all configured roots against `proto.FORMAT`. It lists pending database upgrades
without changing the queue. If a root is unreachable or uses another format, resolve that first with a compatible release.
With `--apply` it holds the scheduling lock, snapshots the database and format stamp under the Hub state directory and
runs the pending schema upgrades in one transaction. It keeps the newest `proto.SNAPSHOT_KEEP` snapshots. Repeating
the command after a successful upgrade leaves the existing database and executor roots untouched.

### Moving a dir tree

When a dir tree on the hub's host moves (every `OLD/x` becomes `NEW/x`: a disk mounted elsewhere), the hub's records still name
`OLD`. `taskq self repath OLD NEW` lists what it would change (per table, with a few examples); `--apply` changes it, holding the pass
lock (a pass running: exit code `pass_busy`). It rewrites, in one transaction of the hub database, every absolute path under `OLD` and every
workspace step key whose workspace is under `OLD` (`ws.key_of`): the hub queue's tasks (key, params, spec), the records named after
a task (marks, lines, progress, stored), intents (key and arguments) and the relay records' task keys; then, in each workspace of the
hub queue's tasks, `.taskq/linked.json` and every absolute symlink pointing under `OLD` (relative links stay). It leaves the event log and
the executors' paths (`abs/...` copies on an executor stay as they are; inputs are sent again under the new path, the old copies go cold),
and lists the lines of `pipeline.toml` files naming `OLD` for editing by hand. It refuses, changing nothing, while a task under `OLD`
is claimed, in an executor's queue, placed on an executor (relay record) or has a hub job running: run it once they are back. Run
again it changes nothing.

Order: stop `taskq hub run` (in the hub container: start it with `HUB_IDLE=1`, deploy/hub/README.md), move the tree, update the machine
table and the container's mounts, run `taskq self repath OLD NEW --apply`, then start the loop again and check `taskq plan`. An executor
root under `OLD` keeps paths in its envs (activate scripts, venvs) and launchers: rebuild its envs (`taskq site env <site>`, after removing
`envs/` and `state/envs/`) and its bundle (`taskq site bundle <site>`).

## File layout

Executor and store root R (the machine table's `root`, `proto.ROOT`):

| path | contents |
|---|---|
| `code/<bundle>/`, `code/current` | bundles; `current` points at the one in use |
| `queue/` | this machine's task queue |
| `data/` | data dir: task inputs (at the store data dir's relative paths) and outputs, `logs/tasks/` (part logs), `logs/seglogs.json` (what a pass last read from each part log; only new or changed logs are read again), `logs/workers/` |
| `pkgs/<first two>/<sha256>` | env packages pushed from the hub's wheelhouse, until the build that uses them succeeds |
| `state/` | `jobs/` (a resident executor's workers), `envs/` (env `.ok`), `data.lock`, `deploy.lock`, `format` (on-disk format stamp), `overrides.json` (this machine's switches from the hub) |
| `tmp/` | half-transferred files |
| `envs/` | envs built on this machine |

Hub state dir: `relay/` (bundles and stage locks), `health/` (the pass lock `proto.PASS`), `jobs/` (the hub's jobs), `hub-run.json` (`taskq
hub run`'s heartbeat and loop state) and `hub-run.lock`, `wake/` (one empty file per reason for a pass), `taskq.db` (the hub queue, `queue/qstore.py`; events, problems, progress, results on the store; and the hub's bookkeeping, `queue/hubstate.py`:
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
| `queue/flow/` | experiment table -> instances and order |
| `queue/consumers/` | consumer plugins |
| `sites/` | machine table (`mtab.py`), executor types (`executors.py`; resident / Slurm: `resident.py`, `slurm.py`), ssh adapter helpers (`remote.py`), env builds (`envs.py`, `envlock.py`) |
| `sync/` | tunnel transfer |
| `monitor/` | `taskq hub run` and its loop, the scheduling pass, pushes, GPU usage records, state summaries |

## Adding things

Where a new field, command, constant, executor difference, scheduling method or result path goes: `../CLAUDE.md` "Style".

### Priorities, progress and forecasts

Experiment stages inherit the experiment priority. Per-task stages follow the submitted source priority.
An independent FINAL task keeps its own priority. The worker accepts progress written atomically to
`TASKQ_PROGRESS`, for example `{"phase":"Analysis","done":12,"total":30}`. A stage can include
`started` (Unix seconds) and `initial` (completed before this run). With those values the first new
sample gives the remaining time. Otherwise the rate uses observations from the same stage and claim.
A new phase or total starts another series. The task's done markers still determine success.

The finish forecast uses historical stage runtimes, assignment restrictions, worker slots and observed
transfer durations. It includes registered dependent stages. Missing baselines and blocked tasks are shown
separately. External scheduler delays, new jobs and changes to capacity can shift this estimate.
Task input aliases with identical source identity and version cross the network once and become independent
local copies. Directories stay whole and existing workspace links keep their own targets.

Task transfers take priority at the next backup batch boundary. Background batches adapt to measured
throughput, targeting a minute with at most 2 GB or 2,000 files. One larger file travels intact.
A missing source leaves the destination copy in place. An interrupted audit can reuse acknowledged
pages until the verification interval expires. A forced audit checks all pages again.

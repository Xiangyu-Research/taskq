# taskq

taskq queues work on a hub and runs it on workstations or Slurm. Place a `pipeline.toml` next to your scripts in a directory the hub can see.

```toml
name = "example"

[[mounts]]
source = "../inputs"
target = "data"
mode = "ro"

[[mounts]]
source = "../results"
target = "results"
mode = "rw"

[[step]]
name = "run"
env = "python"
command = "python run.py --data data --output results"

[step.resources]
gpu = true
memory_gb = 16
vram_gb = 8

[[step]]
command = "ls results"
```

```bash
taskq submit ./job -n                 # preview
taskq submit ./job                    # same as ./job/pipeline.toml
taskq submit ./batch                  # discover independent pipeline directories
taskq submit --cmd 'sh run.sh' --mount ./run.sh:run.sh:ro --mount ./output:out:rw
taskq status --all
```

With `command`, keep every result and checkpoint in an `rw` mount. Each step gets a fresh copy.
The hub synchronizes writable files, including deletions. Treat shared `ro` inputs as immutable.
An omitted mount means scratch space. Use explicit `after = ["../prepare"]` above the first table
for dependencies. Submit prerequisites first or in the same batch. A resumed pipeline uses the
original frozen steps. Use explicit mounts for external files and keep workspace symlinks internal.
A directory-free command resolves file arguments relative to the calling directory.
`memory_gb` and `vram_gb` are minimums. The hub sends a task nowhere it is proven too small for, and a worker
claims it only once it has proven each one (RAM from its allocation, GPU memory from its smallest card); an executor that
reports neither does not refuse the task, but its workers leave it waiting (`unproven`) until one can prove them.
`vram_gb` needs `gpu = true`.
See [workspace semantics](queue/README.md#workspaces) for details.
A workspace needs no Git checkout, project file or plugin. Configure the machines once on the account.
For scheduling, transfers and task configuration see [how taskq works](queue/README.md).

## Install

```bash
bash install.sh      # in a clone of taskq; to curl install.sh without cloning first, see the top of install.sh
```

It clones to `${TASKQ_HOME:-~/.taskq/core}` and links `~/.local/bin/taskq` to its `bin/taskq`; `TASKQ_ORIGIN` changes the clone
source. Repeating the installation uses `taskq self update` to pull `origin/main`. A running Hub owns updates to its
active checkout. Use `taskq hub run --check` there to see process liveness, the last verified scheduling decision and
any current blocker. The exit code only checks liveness. `taskq hub get summary` exposes the same scheduling information
in `schedule`, and the Web overview shows it above the history charts.

Claude Code skills for operating taskq are in [`skills/`](skills/): `taskq-check` (check, alerts and failures), `taskq-ship` (releasing
changes), `taskq-add` (adding work to the queue) and `taskq-slurm` (Slurm executors: next GPU, utilisation, cancellation risk, priority). `install.sh` runs `skills/link.sh`, which links them into `~/.claude/skills` when `~/.claude` exists.
The Hub refreshes the links after updating its core. Elsewhere run the link script again after an update that adds or removes a skill. The skills hold only what
is general; the site's notes on its machines and operations go in `~/.taskq/config/notes/<skill name without taskq->.md` (`check.md`,
`add.md`, ...), valid for every project and for workspaces with no project, and a project adds its own in `.claude/taskq/<same name>`.
Each skill reads the site note first, then the project's, which wins on project matters.

TaskQ requires Python 3.11+ on the hub and executors for TOML configuration (the core uses only the standard library; PyYAML is needed on the hub to read, lock and verify managed environments from
`~/.taskq/config/specs/*.yml`), ssh; `python3` on executors' PATH (envs come from env specs or hand-made venvs).
`taskq site setup [machine]` writes a machine's agent clock (the GPU usage log at boot and the project's timed commands). For
another machine with a root it first brings that machine's bundle up to date (as `taskq site bundle`), so what it writes there comes
from the current core and project, and a new machine can be set up before a pass has reached it.

## Directories

Use `taskq path` to see the paths on this account and the targets of links. A single name such as `taskq path logs` prints
one path for scripts. `taskq path --machine NAME` shows the table and account defaults without contacting that machine.
A leading `~` belongs to that account. Use `taskq path site` for site settings and `taskq path config` for the current project.

| Under `~/.taskq/` | Contents |
|---|---|
| `config/`, `core/`, `agent/` | Machine settings, installed scheduler and standalone agent |
| `plugins/` | Trusted labels and progress readers, optionally in one directory per plugin |
| `config/specs/` | Shared environment specifications, checks and locks. Built environments stay on each executor. |
| `runtime/` | Optional bundle files and `settings.json` |
| `projects/` | Working copies for automation. Keep development checkouts separate. |
| `state/`, `logs/` | Local agent and file service state, agent logs and links to existing task and worker logs |
| `hub/state/` | Hub queue database, locks, jobs, snapshots and scheduling records |
| `executor/`, `store/` | Machine roots. The site can keep these on another disk. |
| `cache/`, `tmp/` | Disposable files. Default test reports go to `tmp/tests/`. |

For an existing installation, run `taskq self layout` on each account, including inside the hub container.
Review the preview and use `taskq self layout --apply` to create links. The command skips missing sources, checks
for conflicting destinations first and leaves open files and their original names in place. It is safe to repeat.
Link an existing installation to `~/.taskq/core` or set `TASKQ_HOME` before upgrading. Keep machines, site files and
`specs/` together under `config/`. An old `~/.taskq/envs` link to that same directory can stay. If it is a separate
directory, reconcile its specifications, checks and locks with `taskq path envs` before switching.
Keep the old paths while these links, services, jobs or mount points use them. Explicit settings still take priority.
A workspace keeps its own `.taskq/` records with its files.

## Runtime settings

The Hub reads `bundle` and `bundle_skip` from `~/.taskq/runtime/settings.json` to select additional runtime files.
Paths are relative to the runtime directory. The selection file stays on the Hub. Put command variables in the
step's `vars` table.
Keep experiment design, parameter expansion, scripts and aggregation in the project.
Use `--project DIR` to select a `.taskq.toml` site configuration or `--no-project` for the account alone.
When neither mode is selected, an account with `runtime/settings.json` takes precedence over implicit project discovery.
An executor always reads the configuration packaged in its bundle.

### Resident worker hours

Use the Hub clock for daily hours. Set a regular window once or cover it for a limited time.
For example, if a worker normally runs overnight, open it for the rest of today with the third command.

```bash
taskq switches --windows
taskq queue window workstation/gpu0 21:00-09:00
taskq queue window workstation/gpu0 always --today
```

Use `--for 4h` or `--until "18:30"` for a different deadline. A temporary window can also be a time range.
At expiry the current regular hours apply again. Use `taskq queue window workstation/gpu0 --clear` to end the
temporary override early or `--reset` to remove the regular setting and use the machine table as the default.
Use `always` without a deadline for permanent all-day access. `taskq switches --windows --json` lists both layers.

When hours close, the Hub stops that worker and releases its tasks on the scheduling pass. Running work can lose progress
since its last checkpoint. Manual drains, pauses and GPU sharing checks still apply. These commands leave the machine table
and executor bundles unchanged.

## Web console

Open `/ui/` on the hub file service. The read-only console uses Simplified Chinese and follows the system light or dark theme.

Set the pipeline `name` and optional step `name` to describe the work. The console shows those names and numbers multi-step pipelines.
Hover over a task to see its key.

To label an existing submission, put a JSON object in `task_titles.json` in the hub config directory.
Use the exact key and unrounded `added` from `taskq hub get tasks`, for example
`{"work/demo@1":{"added":1780000000.12345,"title":"Validate sample predictions"}}`.
Names apply only to that submission and leave the queue and submitted files unchanged.

Lists are tables; clicking a row opens its details over the page.
Every table shows the same kind of value the same way: durations in hours and minutes, times as relative times with the full time
on hover (details show the full time), states as coloured labels, tasks and machines as links that open their details, progress as a bar
with a whole percentage and the amounts on hover, sizes in binary units (KiB, MiB, GiB), and "—" for a missing value with the reason on hover.

- **概览** shows alerts, cumulative completions and GPU hours with the period gain at the end of each curve,
  average GPU and CPU utilization, cumulative transfer volume and average bandwidth by direction.
  One row of buttons (1 小时 to 1 年) sets the time range of all charts. Open `/ui/#activity` for the event log.
  Use × to hide an alert in this browser and 恢复提醒 to show hidden alerts again. A changed or recurring alert reappears.
  Hiding alerts leaves the queue and other browsers unchanged.
- **任务** lists tasks with priority, state, machine, progress, time used and time remaining. Pipelines that follow one another one to one
  (each needs only the one before it, and nothing else needs that one) are the stages of one task and share a row: it shows the first
  unfinished stage, its place (which stage of how many), the running time of all stages so far, and the running time still ahead; waiting and transfers
  count in neither. ≥ means some stage ahead has no estimate. Every task has one
  main state, the same in lists, details, pipelines, counts, sorting and filters: 等待中, 传输中 (输入发送或结果回传), 运行中,
  已停止, 已失败, 已完成, 已取消. The detail word says why (待分配, 等待依赖, 已就绪待领取, 超出预计 and so on); 受阻 marks a
  missing input or an unreadable definition; 停止中, 取消中 and 移动中 overlay the last known state; 待确认 with its reason means
  the Hub has no trustworthy report. Quick views pick a main state, or one waiting reason.
  **等待依赖** shows tasks waiting for upstream work in the latest scheduling pass. **待分配** lists the other unassigned tasks.
  For both, the machine column shows the destination requested by a move, or — if none is set.
  The waiting reason stays visible until assignment. A requested destination does not count toward machine occupancy.
  The time remaining uses live progress first; hover over it to see whether it comes from progress or historical runtimes. A waiting
  stage has an estimate once at least three runs like it have finished. A task's details give its waiting reason or failure, the whole
  pipeline (every stage and the work that follows, with machine, progress, start, running time, transfer time and time remaining), the
  events of all its stages and, last, the tail of its log with the time of the latest update.
  A stage starts at its first observed assignment. Its breakdown shows running time and input and return transfer time
  per assignment. Waiting for a worker or reassignment is shown separately.
- **机器** lists machines with running and ready task counts, capacity and GPU use. Resident totals cover workers open for new tasks.
  A partial drain shows open and free slots separately: open slots are those of workers not drained, paused or outside
  their window; free slots are what the last pass found free on them (a slot whose worker still cleans up or settles after a
  task counts as busy), shown as unknown, never 0, when the pass could not read them. A machine's details show all physical GPUs, CPU and
  memory, or for a Slurm cluster its jobs (with the predicted start of queued ones), what each running job uses, and its tasks.
- **传输** has two tables. 进行中 shows start, route and task, files, copying, live speed and estimated time remaining; each row draws at most
  one bar, for an unfinished step with a fixed total (copying first), and writes the other as numbers. Copying amount,
  percentage and speed come from the same stream. A speed reading counts for
  8 seconds; after 60 seconds without one the row says how long ago the last update came. Total time is wall-clock time.
  A row's details add average speed, items per second, the last sample and total time, and leave out what the transfer does not have.
  A running job without a sample says 等待上报. A row's route is the direction of the stream its numbers come from.
  已结束 shows start, result, route and task, files, data and total time, five rows at first. Data names what it counts: 已确认 for
  bytes the receiver confirmed, 累计流量 for traffic that includes retries or more than one direction, or, only when no
  bytes moved, why (无需传输, 仅更新链接, 仅写入空文件, 共享盘复制); 未记录 means the job left no sample. When an ongoing row ends it stays as
  确认结果中, without speed or running time, until the history records its result; if two fresh history readings, or
  30 seconds, pass without it, it is shown as 结果暂不可用 above the recorded rows (at most three, for two minutes), so
  the five newest recorded results stay in view. Open details follow the same rows. When the history cannot be read, or the
  hub marks it delayed, its title says how old the shown copy is, and a delayed copy confirms nothing.

New submissions record `TASKQ_BY` (defaults to `user@host`). Set it to a distinct name for each agent that shares an account.
Automatic stages are attributed to TaskQ. Historical submissions without a recorded caller have no submitter label.

## Commands

Start with `taskq --help` for everyday commands. Use `taskq --help --all` for the full directory,
`taskq <command> --help` for one command and `taskq status --json --help` for the machine-readable fields.
Commands that read or change the hub queue run on the hub; on another machine on its host they run in its container, and read-only
ones never change the hub database (queue/README.md "Commands on the hub"). Commands with `--json` print one JSON line (fields in `queue/proto.py`).

<!-- commands -->

**Queue**

| command | what it does |
|---|---|
| `taskq submit` | queue a pipeline file, a directory of pipelines, or one command with explicit mounts. Preview with `-n` |
| `taskq nice` | change priority with `taskq nice N KEY`. Lower numbers run first. Once ready, a higher priority GPU task can interrupt a less urgent training. That training can resume from its last saved checkpoint. Preview with `-n` |
| `taskq show` | current state, progress, blocking reason and next step for one task. Use `--details` for scheduling decisions, `--spec` for its definition or `--log` for history, recent output and jobs |
| `taskq status` | Hub summary or matching tasks. `--all` groups tasks by state. Add search terms to narrow the list. `--inventory` probes machines for result copies and part logs |
| `taskq stop` | stop a task (not claimed again; running in this queue: its worker stops and releases it within seconds; sent to an executor: by the pass the command starts) |
| `taskq resume` | undo a stop |
| `taskq retry` | run failed or skipped tasks again now: clears skips, the failure record here and its failed hub jobs; the hub's next pass clears the failure on the executor (<key>...; worker <machine>/<worker>: restart a failed resident worker) |
| `taskq rm` | remove tasks by key; one in use is stopped (on its executor at the hub's next pass) and removed once released; an unfinished one is recorded as cancelled (`-n`: only show) |
| `taskq wait` | wait until tasks are running, done, failed or settled (cancelled included), then exit (reads only; follows the submission it first saw; the exit code says which, `proto.WAIT_EXIT`) |

**One-step operations** (kept in the hub database and carried on by each pass; `taskq intents` lists them)

| command | what it does |
|---|---|
| `taskq move` | send a task to one executor (`--to`; stops it where it is first; `--restart`: start over though half-done elsewhere) |
| `taskq intents` | operations under way and what each is waiting for (`--all`, `--json`, `--drop ID`) |

**Scheduling**

| command | what it does |
|---|---|
| `taskq plan` | dry run of one scheduling pass: problems it would find, what it would queue downstream, which tasks it would send (changes nothing) |
| `taskq jobs` | active jobs and unresolved failures. Use `--all` for retained history, `log ID [MACHINE]` for output and `stop ID` for a Hub job. Use `jobs MACHINE` to inspect resident workers |
| `taskq problems` | what needs you (the same list as taskq status, with ids; [--all]: also info problems and those not reported yet; [--json]); `post <name> [--push] [--at T] [text...]`: post one by hand (reads stdin without text), listed until `clear <name>...` |
| `taskq events` | event log: what happened (--since --key --site --source --kind --grep, -f, --json; --site takes a machine name or label) |
| `taskq note` | record a line in the event log (what happened, what was done) |
| `taskq progress` | task progress over time ([--key K] [--since T] [--json]) |
| `taskq notify` | push a message to a phone (ntfy) and record it in the event log |

**Switches** (temporary changes that last until `--clear` or their end time; each change is one event, see queue/README.md "Day-to-day switches")

| command | what it does |
|---|---|
| `taskq switches` | list active switches or use `--windows` to show resident worker hours (optional `--json`) |
| `taskq queue` | set worker hours with `window MACHINE/WORKER` (see Resident worker hours), or use the master switch off (nothing is assigned or sent, and no task is fetched, stopped, removed or brought back; running tasks keep running, but drains and pauses are still pushed, so a hard drain still stops its resident workers) \| --clear |
| `taskq drain` | stop a machine's or one worker's tasks now and start none (`machine[/worker]`; --soft: let them finish; --for / --until: ends by itself; --why; --clear) |
| `taskq pause` | take a machine out: nothing new starts there, its workers stop at once and each of its tasks comes back one by one to run elsewhere, bringing what its `rw` mounts and logs hold on disk (what was only in memory is lost: the command resumes from its own checkpoints); `taskq switches` shows pausing, then paused once all are back and the hub stops contacting it; a failed task comes back still failed and runs again only after `taskq retry` (--for / --until, --why; --clear) |

**Executors**

| command | what it does |
|---|---|
| `taskq site status` | machine capacity, task counts, environment readiness, the code it runs and issues |
| `taskq site bundle` | build, push and switch current |
| `taskq site resend` | verify frozen definitions on an executor and recover missing acknowledgements without changing its queue |
| `taskq site env` | inspect environments on `MACHINE`. Use `MACHINE --build [ENV ...]` to start a build. Add `--wait` to build in the foreground or `-n` to preview |
| `taskq site agent` | resident agent on that machine: install, start, status (the hub reaches machines with `agent=True` through it instead of ssh) |
| `taskq site eta` | Slurm executors: when each gets its next GPU, simulated from one snapshot of the whole partition; keeps snapshots and predictions in the state dir and compares them with the actual starts (`--backtest`, `--replay`) |
| `taskq site setup` | agent clock (no name: this machine; takes the table name only; another machine's bundle is brought up to date first) |
| `taskq env lock` | resolve an env description into a lock <name>.<variant>.lock.json and download the files into the wheelhouse (not installed anywhere) |

**Other**

| command | what it does |
|---|---|
| `taskq copy` | copy a file or a tree to or from a machine (one side `<machine>:<path>`), skipping files with the same size and mtime ([-n] [-u] [--exclude PAT]... [--only PAT]...) |
| `taskq pad room` | let the pad grow to floor and wait for it to say ready ([--wait seconds]; does nothing without a pad) |
| `taskq check` | check the whole project (machines, configuration, plugins and bundle) |
| `taskq hub get` | one document of the hub API as a line of JSON: what the web console reads (<document> [<parameter>=<value>...]; `index` lists them) |
| `taskq hub run` | on the hub (the main process of its container, deploy/hub/, or of a bare host's service): keep its clock and file server running and schedule (a pass when woken and every `PASS_EVERY`, queue/README.md "The hub loop"), in the foreground until stopped; starts itself again in place when the code changes (`--check`: whether one is up here) |
| `taskq hub poke` | ask taskq hub run for a scheduling pass now (`--wait`: until it has run, also while another pass holds the lock, then print how it ended) |
| `taskq path` | show account paths, or print one (`[NAME] [--machine MACHINE]`) |
| `taskq machines` | look up machine settings. `names backup` lists backup hosts and `show [NAME ...]` returns JSON |
| `taskq self update` | preflight the pinned revision and fast-forward a clean checkout to origin/main (up to 5 fetch attempts). The running Hub updates its own checkout automatically |
| `taskq self version` | version |
| `taskq self test` | run every core test (own temp HOME, several at once, result table) |
| `taskq self layout` | preview links from the account directory to existing files on this machine (`--apply` creates them) |
| `taskq self clean` | remove generated test logs and reports under the default test directory (`-n` previews) |
| `taskq self migrate` | check root formats and Hub schema 17. For format 7, [drain and upgrade offline](queue/README.md#format-cutovers) before enabling workspace writes |
| `taskq self repath` | after a dir tree on the hub's host moved (OLD/x is now NEW/x), `taskq self repath OLD NEW` rewrites the hub's records and workspace links naming OLD (lists by default, --apply changes; queue/README.md "Moving a dir tree") |

**Low-level commands (workers, programs on executors, the scheduler itself; arguments and exit codes do not change)**

| command | what it does |
|---|---|
| `taskq log` | `taskq show <key> --log` for one data dir (`<key> --data DIR [--json]`) |
| `taskq worker next` | claim one task |
| `taskq worker beat` | heartbeat |
| `taskq worker release` | release |
| `taskq worker missing` | missing inputs, release |
| `taskq spec shell` | shell statements for run_task.sh (expanded for this machine) |
| `taskq spec collect` | training state on this machine (for cross-version reads): one @@JSON line |
| `taskq internal stage` | transfer data and add to the executor queue |
| `taskq internal fetch` | fetch finished tasks (into the store) |
| `taskq internal backup` | copy `backup_paths` now (each `machine:/path` maps to `<backup>/machine/path`). Use `--full` to recheck all destination metadata |
| `taskq internal pass` | one scheduling pass (taskq hub run starts these; `--progress`: observe only, `--housekeep`: daily upkeep) |

<!-- /commands -->

## Tests

`taskq self test` runs the core's own tests; for developers, how they run, CI and which to run after which change are in
[`CLAUDE.md`](CLAUDE.md) "Tests".

## Example project

[`example/`](example/) is a minimal project: one hub (this machine, also the store), one resident executor, one Slurm executor (fake hostname,
unreachable), and a workspace. Read-only commands need no other machine:

```bash
taskq --project example check
taskq --project example submit example -n
taskq --project example plan
```

The fixed test config [`queue/testdata/`](queue/testdata/) shows every field in use.

## Conventions

- On the Hub, `taskq status --all --json` and `taskq hub get tasks` return the same document as the console.
  Use `word` for state, `where` for the machine key, `frac` for progress and `eta` for the estimated finish in Unix seconds.
  Check `queue_ok` before treating an empty list as an empty queue.
- For diagnostics, `taskq status --inventory` prints JSON with the best available result copy per key, part logs,
  training commits, machines and jobs. Add `--no-remote` to skip remote probes. A copy may predate the current submission.
  Use `taskq problems --all --json` for alerts.
- `taskq show KEY --json`, `taskq switches --json` and `taskq intents --json` each print one JSON object.
  `taskq show KEY --spec --json` prints the resolved spec. `taskq events --json` prints one object per event.
- The worker protocols `taskq status --json` and `taskq spec collect --json` prefix their output with `@@JSON `.
  The Hub reads only the framed line over SSH. See `queue/proto.py` for field definitions.
- `taskq worker`, `taskq spec` and `taskq internal` are low-level: for workers, programs on executors and the scheduler itself.
- Half-written files end in `.tmp` and are renamed when done.

Exit codes (`proto.EXIT`):

| command | exit codes |
|---|---|
| `taskq` itself | 0 fine; 1 error; 2 usage error, no project found, not on the hub and no local queue; 5 data dir unreadable (not created, disk not mounted) |
| `taskq show`, `stop`, `nice` | 4 not in the queue (several keys: 4 when any is missing) |
| `taskq submit` | 0 queued or previewed; 2 invalid submission; 3 already queued; 6 every step done |
| `taskq rm` | 0 removed, or stopped and removed once released (assigned or claimed tasks); 3 not removed (its part log changed within `FRESH_LOG`, or its files could not be read); 4 none of them in the queue. Dependent pipelines wait until their prerequisites finish |
| `taskq status` | 1 queue unreadable |
| `taskq worker next` | 0 claimed; 10 nothing to claim; 11 wait first (leave room for queued, recently stopped tasks); 12 paused (the worker or machine is drained or its controls are unreadable, the data dir is unreadable, or the on-disk format is not this code's: `taskq self migrate`); 0 prints the claim as one JSON line |
| `taskq worker beat --strict` | 13 some claims are no longer ours |
| `taskq worker missing` | 1 not claimed by us |
| `taskq worker beat`, `release`, `missing` | 3 refused unless `--token -` reads a nonempty line from stdin |
| `queue/run_task.sh` | 0 done; 1 training failed; 2 bad spec or env; 3 command exited normally but training did not finish; 4 missing inputs (did not start); 5 disk unreadable, cannot tell whether training finished (its worker releases it and leaves it for `UNREADABLE_WAIT`); 143 got SIGTERM |
| `queue/spec.py done` | 0 done; 1 not done; 2 bad spec; 5 data dir unreadable |
| `taskq internal pass` | 76 another pass holds the pass lock (`taskq hub run` tries again shortly) |
| `taskq hub get` | 0 the document; 2 bad request (unknown, repeated or missing parameter); 4 not found (no such document, or nothing under that parameter); 5 cannot confirm because the queue is unreadable |
| `taskq hub poke --wait` | 0 the pass ran and succeeded; 1 it failed, `taskq hub run` is not up or stopped, or no pass ran in time |
| external commands the scheduler runs | 124 timeout or failed to start |
| `taskq check` | 0 no problems; 1 problems |

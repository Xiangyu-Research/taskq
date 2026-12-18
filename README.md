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
for dependencies. A directory-free command submits metadata without writing a local pipeline.
Pipelines using `cmd` retain their whole-directory merge. Review [workspace semantics](queue/README.md#workspaces)
before converting existing jobs.
A workspace needs no Git checkout, project file or plugin. Configure the machines once on the account.
For scheduling, transfers and task configuration see [how taskq works](queue/README.md).

## Install

```bash
bash install.sh      # in a clone of taskq; to curl install.sh without cloning first, see the top of install.sh
```

It clones to `${TASKQ_HOME:-~/.taskq/core}` and links `~/.local/bin/taskq` to its `bin/taskq`; `TASKQ_ORIGIN` changes the clone
source. Repeating is fine: an existing install is updated (`taskq self update`, pulls `origin/main`).

Claude Code skills for operating taskq are in [`skills/`](skills/): `taskq-check` (check, alerts and failures), `taskq-ship` (releasing
changes), `taskq-add` (adding work to the queue) and `taskq-slurm` (Slurm executors: next GPU, utilisation, cancellation risk, priority). `install.sh` runs `skills/link.sh`, which links them into `~/.claude/skills` when `~/.claude` exists;
run it again after an update that adds or removes a skill (on the hub, `taskq hub run` runs it after each `taskq self update` it does). The skills hold only what
is general; the site's notes on its machines and operations go in `~/.taskq/config/notes/<skill name without taskq->.md` (`check.md`,
`add.md`, ...), valid for every project and for workspaces with no project, and a project adds its own in `.claude/taskq/<same name>`.
Each skill reads the site note first, then the project's, which wins on project matters.

TaskQ requires Python 3.11+ on the hub and executors for TOML configuration (the core uses only the standard library; PyYAML is needed on the hub only to lock and build envs from env specs
`~/.taskq/envs/*.yml`), ssh; `python3` on executors' PATH (envs come from env specs or hand-made venvs).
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
| `plugins/` | Trusted recipes, labels and progress readers, optionally in one directory per plugin |
| `envs/` | Shared environment specifications, checks and locks. Built environments stay on each executor. |
| `workflows/` | Optional saved experiments in `workflow.json` and their runtime files |
| `projects/` | Working copies for automation. Keep development checkouts separate. |
| `state/`, `logs/` | Local agent and file service state, agent logs and links to existing task and worker logs |
| `hub/state/` | Hub queue database, locks, jobs, snapshots and scheduling records |
| `executor/`, `store/` | Machine roots. The site can keep these on another disk. |
| `cache/`, `tmp/` | Disposable files. Default test reports go to `tmp/tests/`. |

For an existing installation, run `taskq self layout` on each account, including inside the hub container.
Review the preview and use `taskq self layout --apply` to create links. The command skips missing sources, checks
for conflicting destinations first and leaves open files and their original names in place. It is safe to repeat.
The installation, settings and state under the old account directories remain usable during upgrades.
Keep the old paths while these links, services, jobs or mount points use them. Explicit settings still take priority.
A workspace keeps its own `.taskq/` records with its files.

## Migrating saved experiments

Run `taskq --project DIR self export OUT` on a trusted project. It executes its experiment tables locally and writes
a new staging directory containing `workflows/` and any `plugins/`. Review the files and copy those directories under
`~/.taskq/` on the hub and submitting account. Check scripts for paths pointing back to the checkout. Retain the current
machine table, environment files and database. Run `taskq --no-project check` and compare `taskq path db` with
`taskq --no-project path db` before switching the service. Active workers finish with their pinned bundle.
See [hub deployment](deploy/hub/README.md) for the container switch.

Use `taskq submit --exp NAME -n` to preview a saved experiment. The explicit form
`taskq submit ~/.taskq/workflows/workflow.json --exp NAME --only seed=1` selects the same installed file.
The hub saves the expanded steps, dependencies, placement preferences and completion rules on submission.
Keep the file for future submissions and runtime files in the bundle. A changed definition needs a new task name.
To adjust an existing job, use `taskq nice`, `taskq move` or `taskq stop`. New independent jobs can use any workspace TOML file.

For an existing hub, run `taskq self migrate --tasks` to preview the import of the previous table and queue.
Legacy rows can omit inputs and metrics declared by their experiment. If a named experiment is missing or
its expansion no longer matches a queued task, restore the original experiment table and repeat the preview.
Run `taskq self migrate --tasks --apply` between scheduling passes. It takes a snapshot, retains assignments and
freezes the definitions in a single database transaction. It never restarts workers. Repeating the command is safe.
The separate format migration below is only needed for a format or schema change.

## Optional legacy project (`.taskq.toml`)

Put a `.taskq.toml` in the project root: the project's settings (`taskq machines fields PROJECT_FIELDS`; dirs relative to the
project root), e.g.

```toml
config = "config"                         # the dir holding machines.py (default ~/.taskq/config)
plugins = ["plugins"]                     # plugins dir (recipes.py, labels.py, readers/)
experiments = "exps/*/experiments.py"     # experiment tables
bundle = ["exps", "plugins"]              # project dirs carried in executor bundles

[auto]                                    # automatic parts, each on unless set false
advance = false

[task_vars.gpu-box]                       # env vars for this project's tasks on machine gpu-box
FAST_LOADER = "1"

[task_unset]                              # env vars dropped from this project's tasks, per machine
cluster = ["OMP_NUM_THREADS"]
```

Use `--no-project` to ignore project discovery or `--project DIR` to select a legacy checkout.
The installed account workflow takes precedence over a nearby project file. Without a workflow, taskq recognizes
`TASKQ_PROJECT` and a project file above the current directory. A recorded hub project is a fallback only on
an installed account without a machine table. `TASKQ_CONFIG` selects a machine configuration directory.
An explicit plugin list replaces the account plugins, including when the list is empty.

| file | what it holds |
|---|---|
| `.taskq.toml` | settings: where config, plugins and experiment tables are, what bundles carry, cron entries, state dir, automatic parts |
| `<config>/machines.py` | machine table `MACHINES`: one entry per physical machine, roles (hub, store, backup, with the dirs copied to a backup machine), executor roots and scheduling (resident workers, Slurm jobs with their QOS, how many tasks to keep ready) |
| `<config>/specs/<env>.yml` | envs built on executors from a description (`sites/envs.py`) |
| `<plugins>/recipes.py` | recipes: how a kind of task runs, which env and data it needs, and how it counts as done |
| the files `experiments` matches | experiment table `EXPERIMENTS`, `FINAL`: what each experiment trains, which steps run after it, where each step may run (`place`) and what it is called in pushes (`label`, `quiet`) |

`taskq machines fields` prints every field with its type, default and meaning. After changing config run `taskq check`.
A resident worker given `window=("23:00", "09:00")` runs tasks only in those hours (hub time): outside them each pass drains it
until the window opens again (`taskq switches` shows it), unless it or its machine is drained already.

## Web console

Open `/ui/` on the hub file service. The console is read-only.

- **Overview** shows the last 24 hours of completions, upcoming finishes and machine capacity.
- **Workflows** groups planned and queued stages. Open a stage for its inputs, dependencies, next stages and queue history.
- **Tasks → Recently finished** orders tasks by the last observed transition to done. If the first reading already showed done, the finish time is unknown.
- **Jobs** lists Hub operations, environment builds and executor jobs. **Machines** links each environment to its machine’s build history.
- **Transfers** shows live output and history. **Activity** shows switches, pending operations, problems and events.

New submissions record `TASKQ_BY` (defaults to `user@host`). Set it to a distinct name for each agent that shares an account.
Automatic stages are attributed to TaskQ. Historical submissions without a recorded caller have no submitter label.

## Commands

`taskq --help` lists everything; `taskq <command> --help` shows one command.
Commands that read or change the hub queue run on the hub; on another machine on its host they run in its container, and read-only
ones never change the hub database (queue/README.md "Commands on the hub"). Commands with `--json` print one JSON line (fields in `queue/proto.py`).

<!-- commands -->

**Queue**

| command | what it does |
|---|---|
| `taskq add` | add a task: experiment table (--exp) or recipe (--recipe) |
| `taskq submit` | queue a saved experiment (`--exp NAME`), a pipeline TOML file or a workspace dir (`pipeline.toml` at its top): its first step without a done marker; each later step is queued once the one before is back; no step is sent while a workspace in its `after` or one its links point into has steps left; in a dir without `pipeline.toml`, `--cmd` writes a one-step one from the flags first (`taskq submit . --cmd "python train.py" --gpu --env torch`; `--hours`, `--place`, `--var NAME=value`), and never overwrites one; a step's env may be an env file in the workspace (`env = "environment.yml"`), locked at submit and built where the step goes when it is not built there yet (`--nice`, `-n`: only show; queue/README.md "Workspaces") |
| `taskq patch` | send the files of a workspace changed since its current step went to an executor (or only the named files or dirs) into that step's copy there and record them as sent, so the copy comes back without side files for them; says which files went where, keeps a file the step changed over there, warns when the step is running (`-n`: only show) |
| `taskq set` | explicitly update an unassigned task’s parameters |
| `taskq nice` | change nice (order); a task sent to an executor changes there at the hub's next pass (-n: only show) |
| `taskq show` | one task on one page: its state, claim, marks, failures and retry times, why the last pass sent it to no executor (each executor's reason), switches and intents touching it, recent events, one suggested next command; `--spec`: its spec and state in the queue here, failure and skip records, the end of the last failed run's log (`--json`: the resolved spec); `--log [--data DIR]`: training history, events and jobs. Text output on the Hub includes a recent executor log snapshot unless you specify `--data` |
| `taskq status` | on the hub or another machine on its host: a one-screen summary (--all: every task by state; <words>: the tasks whose key or label holds every word, their counts first) |
| `taskq stop` | stop a task (not claimed again; running in this queue: its worker stops and releases it within seconds; sent to an executor: by the pass the command starts) |
| `taskq resume` | undo a stop |
| `taskq retry` | run failed or skipped tasks again now: clears skips, the failure record here and its failed hub jobs; the hub's next pass clears the failure on the executor (<key>...; worker <machine>/<worker>: restart a failed resident worker) |
| `taskq rm` | remove tasks, or an experiment's tasks (`--exp`, `--only`); one in use is stopped (on its executor at the hub's next pass) and removed once released (`-n`: only show) |
| `taskq wait` | wait until tasks are running, done, failed or settled, then exit (reads only; the exit code says which, `proto.WAIT_EXIT`) |

**One-step operations** (kept in the hub database and carried on by each pass; `taskq intents` lists them)

| command | what it does |
|---|---|
| `taskq move` | send a task to one executor (`--to`; stops it where it is first; `--restart`: start over though half-done elsewhere) |
| `taskq intents` | operations under way and what each is waiting for (`--all`, `--json`, `--drop ID`) |

**Scheduling**

| command | what it does |
|---|---|
| `taskq plan` | dry run of one scheduling pass: problems it would find, what it would queue downstream, which tasks it would send (changes nothing) |
| `taskq jobs` | the hub's jobs (transfers, fetches, backups, env builds) or, given a machine, a resident executor's workers: running, failed and lost ones and those ended in the last hour (`--all`: every job kept); `log <id> [<machine>]`: one job's output; `stop <id>`: stop one of the hub's jobs and every process it started |
| `taskq problems` | what needs you (the same list as taskq status, with ids; [--all]: also info problems and those not reported yet; [--json]); `post <name> [--push] [--at T] [text...]`: post one by hand (reads stdin without text), listed until `clear <name>...` |
| `taskq events` | event log: what happened (--since --key --site --source --kind --grep, -f, --json; --site takes a machine name or label) |
| `taskq note` | record a line in the event log (what happened, what was done) |
| `taskq progress` | task progress over time ([--key K] [--since T] [--json]) |
| `taskq notify` | push a message to a phone (ntfy) and record it in the event log |

**Switches** (temporary changes that last until `--clear` or their end time; each change is one event, see queue/README.md "Day-to-day switches")

| command | what it does |
|---|---|
| `taskq switches` | switches in force: drains, pauses, queue off, with reason and end ([--json]) |
| `taskq queue` | the hub queue's master switch: off (nothing is assigned or sent; running tasks keep running) \| --clear |
| `taskq drain` | stop a machine's or one worker's tasks now and start none (`machine[/worker]`; --soft: let them finish; --for / --until: ends by itself; --why; --clear) |
| `taskq pause` | no connections or sends to a machine (--for / --until, --why; --clear) |

**Executors and experiments**

| command | what it does |
|---|---|
| `taskq site status` | that machine's queue, disk, code and jobs |
| `taskq site bundle` | build, push and switch current |
| `taskq site resend` | resend the stored task definitions to an executor |
| `taskq site env` | build envs on that machine as one hub job and return (<machine> [<env>...]; none named: every spec env not ready, base envs first; --wait: build here; -n: the commands only; <machine> -n: each env's state) |
| `taskq site agent` | resident agent on that machine: install, start, status (the hub reaches machines with `agent=True` through it instead of ssh) |
| `taskq site eta` | Slurm executors: when each gets its next GPU, simulated from one snapshot of the whole partition; keeps snapshots and predictions in the state dir and compares them with the actual starts (`--backtest`, `--replay`) |
| `taskq site setup` | agent clock (no name: this machine; takes the table name only; another machine's bundle is brought up to date first) |
| `taskq env lock` | resolve an env description into a lock <name>.<variant>.lock.json and download the files into the wheelhouse (not installed anywhere) |
| `taskq exp list` | list experiments |
| `taskq exp tasks` | expanded tasks (--json) |
| `taskq exp env-of` | model dir -> the env used to train it |
| `taskq exp name-of` | model dir -> the entries of its experiment's names (one per line) |
| `taskq exp steps` | steps with commands filled from names (--done checks done files, --needs lists inputs; JSON) |

**Dependencies**

| command | what it does |
|---|---|
| `taskq dag` | order between instances (--dot draws it, --check verifies, --who FILE: which instance produces this file) |

**Other**

| command | what it does |
|---|---|
| `taskq copy` | copy a file or a tree to or from a machine (one side `<machine>:<path>`), skipping files with the same size and mtime ([-n] [-u] [--exclude PAT]... [--only PAT]...) |
| `taskq pad room` | let the pad grow to floor and wait for it to say ready ([--wait seconds]; does nothing without a pad) |
| `taskq check` | check the whole project (config, plugins, experiment table, all tasks) |
| `taskq hub get` | one document of the hub API as a line of JSON: what the web console reads (<document> [<parameter>=<value>...]; `index` lists them) |
| `taskq hub run` | on the hub (the main process of its container, deploy/hub/, or of a bare host's service): keep its clock and file server running and schedule (a pass when woken and every `PASS_EVERY`, queue/README.md "The hub loop"), in the foreground until stopped; starts itself again in place when the code changes (`--check`: whether one is up here) |
| `taskq hub poke` | ask taskq hub run for a scheduling pass now (`--wait`: until it has run, also while another pass holds the lock, then print how it ended) |
| `taskq path` | show account paths, or print one (`[NAME] [--machine MACHINE]`) |
| `taskq machines` | machine table (get, names, activate, show, ...) |
| `taskq self update` | preflight the pinned revision, then fast-forward a clean checkout to origin/main (up to 5 fetch attempts) |
| `taskq self version` | version |
| `taskq self test` | run every core test (own temp HOME, several at once, result table) |
| `taskq self export` | snapshot a trusted project into a new directory for review and migration |
| `taskq self layout` | preview links from the account directory to existing files on this machine (`--apply` creates them) |
| `taskq self clean` | remove generated test logs and reports under the default test directory (`-n` previews) |
| `taskq self migrate` | rewrite old on-disk formats and the hub database schema to current ones (run once at a cutover; lists by default, --apply changes) |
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
| `taskq spec resolve` | resolved spec (one JSON line) |
| `taskq spec collect` | training state on this machine (for cross-version reads): one @@JSON line |
| `taskq spec export` | what sending a task needs: files to transfer, views, dirs to fetch (JSON) |
| `taskq spec import` | check fetched results (done markers, verify), place them in --dst (JSON) |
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
unreachable), one recipe, two experiments, and one step queued after each task finishes. Read-only commands need no other machine:

```bash
taskq --project example check
taskq --project example exp tasks
taskq --project example plan
```

The fixed test config [`queue/testdata/`](queue/testdata/) shows every field in use.

## Conventions

- Commands with `--json` print one JSON line with a `version`, its fields in `queue/proto.py`; fields are add-only. Commands the hub
  reads back over ssh (`taskq status --json`, `taskq spec collect --json`) put that line behind `@@JSON `, and the hub reads only that line.
- `taskq worker`, `taskq spec` and `taskq internal` are low-level: for workers, programs on executors and the scheduler itself.
- Half-written files end in `.tmp` and are renamed when done.

Exit codes (`proto.EXIT`):

| command | exit codes |
|---|---|
| `taskq` itself | 0 fine; 1 error; 2 usage error, no project found, not on the hub and no local queue; 5 data dir unreadable (not created, disk not mounted) |
| `taskq show`, `set`, `stop`, `nice`, `add --exp`, `dag` | 4 not in the queue (or experiment table) (several keys: 4 when any is missing) |
| `taskq add` | 2 a spec it cannot read (`--update-only`: one line starting `cannot replace: ` for each) |
| `taskq submit` | 0 queued (or shown, `-n`); 2 the workspace cannot be queued (the reason on one line: no pipeline file, a field, an env file that is missing or does not lock, a link that cannot be sent, a name, its place, a cycle through `after` and links, a pipeline file there already with `--cmd`, a dir the hub does not see); 3 one of its steps is in the hub queue and not done, or the step to queue is there as done though its done marker is missing; 6 every step is done |
| `taskq patch` | 0 sent (or nothing changed, or shown with `-n`); 1 the executor cannot be reached, a file did not arrive, or the code in use there cannot patch yet (try again once it switches bundle); 2 a named file is not in the workspace, or the hub does not see a path it names; 3 nothing to patch (no step out, the step finished there) or a file was kept because the step changed it over there |
| `taskq rm` | 0 removed, or stopped and removed once released (assigned or claimed tasks); 3 not removed (its part log changed within `FRESH_LOG`, or its files could not be read); 4 none of them in the queue. Tasks waiting for it are not checked, and a step instance the experiment table still wants is queued again by the next advance |
| `taskq status` | 1 queue unreadable |
| `taskq worker next` | 0 claimed; 10 nothing to claim; 11 wait first (leave room for queued, recently stopped tasks); 12 paused (data dir unreadable, or the on-disk format is not this code's: `taskq self migrate`) |
| `taskq worker beat --strict` | 13 some claims are no longer ours |
| `taskq worker missing` | 1 not claimed by us |
| `queue/run_task.sh` | 0 done; 1 training failed; 2 bad spec or env; 3 command exited normally but training did not finish; 4 missing inputs (did not start); 5 disk unreadable, cannot tell whether training finished (its worker releases it and leaves it for `UNREADABLE_WAIT`); 143 got SIGTERM |
| `queue/spec.py done` | 0 done; 1 not done; 2 bad spec; 5 data dir unreadable |
| `taskq internal pass` | 76 another pass holds the pass lock (`taskq hub run` tries again shortly) |
| `taskq hub get` | 0 the document; 2 bad request (unknown, repeated or missing parameter); 4 not found (no such document, or nothing under that parameter); 5 cannot confirm because the queue is unreadable |
| `taskq hub poke --wait` | 0 the pass ran and succeeded; 1 it failed, `taskq hub run` is not up or stopped, or no pass ran in time |
| external commands the scheduler runs | 124 timeout or failed to start |
| `taskq check` | 0 no problems; 1 problems |

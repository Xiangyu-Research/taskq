# taskq

A general task scheduler: a hub queue on one machine (the hub), executors (workstations with resident pueue workers, Slurm clusters)
joined through a machine table that claim tasks from the queue, train, and release them. Data has one home (the store): inputs are
sent from the store to executors, results are fetched back to the store and archived to a backup machine when needed, and executor
disk is only a staging area. Downstream steps (inference, evaluation, summaries, ...) are queued automatically from the experiment table.

On the hub, `taskq hub run` runs a scheduling pass whenever something changes: check every machine, push problems, queue downstream
steps, send tasks to executors, top up workers, and fetch results. A command that changes the queue wakes it, each executor's agent
reports when that machine's queue or jobs change, and each pass records when it next needs to look again (a retry wait, the end of a
switch or of the quiet hours). One pass runs at a time; a slow pass is reported and one that hangs is
killed, a broken config or a crashing pass is pushed, and with `OUTPUTS["heartbeat"]` set the hub fetches that URL while its passes
succeed, so an outside service notices when they stop. How the hub loop works and its timings are in [`queue/README.md`](queue/README.md)
("The hub loop", "Timings"). The scheduler knows no specific model or training code: how a kind of task runs,
which env and data it needs, and how it counts as done all live in the project's recipes (plugins) and experiment table; how many
tasks share a GPU and when to yield memory follows live state (GPU utilisation, memory, failure records).

A project uses it through only three things: a config dir (`machines.py`, `policy.py`), a plugins dir, and the command line.
Mechanisms, config fields and how to write plugins are in [`queue/README.md`](queue/README.md).

## Install

```bash
bash install.sh      # in a clone of taskq; to curl install.sh without cloning first, see the top of install.sh
```

It clones to `${TASKQ_HOME:-~/.local/share/taskq}` and links `~/.local/bin/taskq` to its `bin/taskq`; `TASKQ_ORIGIN` changes the clone
source. Repeating is fine: an existing install is updated (`taskq self update`, pulls `origin/main`).

Claude Code skills for operating taskq are in [`skills/`](skills/): `taskq-check` (check, alerts and failures), `taskq-ship` (releasing
changes), `taskq-add` (adding work to the queue) and `taskq-slurm` (Slurm executors: next GPU, utilisation, cancellation risk, priority). `install.sh` runs `skills/link.sh`, which links them into `~/.claude/skills` when `~/.claude` exists;
run it again after an update that adds or removes a skill (on the hub, `taskq hub run` runs it after each `taskq self update` it does). The skills hold only what
is general; a project adds its own notes in `.claude/taskq/<skill name without taskq->.md` (`check.md`, `add.md`, ...), which each skill reads first.

Needs: Python 3 (the core uses only the standard library; PyYAML is needed on the hub only to build envs from env specs
`<config>/specs/*.yml`), ssh; [pueue](https://github.com/Nukesor/pueue) on pueue machines, the hub and the store
(`queue/install_pueue.sh` installs it, checking each file's sha256: pinned for the default version, given on the command line for any
other); conda on executors (the machine table's `conda`).
`taskq site setup [machine]` creates each machine's pueue daemon and groups and writes its agent clock (boot step and the project's
timed commands). For another machine with a root it first brings that machine's bundle up to date (as `taskq site bundle`), so what it
writes there comes from the current core and project, and a new machine can be set up before a pass has reached it. On the hub, where
`taskq hub run` is up, only that process starts the pueue daemon.

## Project (`.taskq.toml`)

Put a `.taskq.toml` in the project root naming the config and plugins dirs (relative to the project root):

```toml
config = "config"        # the dir holding machines.py and policy.py
plugins = ["plugins"]    # plugins dir (recipes.py, relay_plugins.py, consumers.py, smoke.py, labels.py, readers/)
```

Project lookup order: `taskq --project <dir>` (passed to children through `TASKQ_PROJECT`) > search upward from the current dir for
`.taskq.toml`. The config dir can also be set with `TASKQ_CONFIG`. Each pass on the hub writes `~/.config/taskq/live.json`
(the repo it runs and its git origin): the hub's file service makes documents and runs commands for signed-in machines in that
repo (queue/README.md "Runs"). Read-only commands (`status`, `problems`, `events`, `show`, `log`, `progress`, `wait`, ...) and `taskq plan` never migrate
the hub database: when it is older than the code running them (a checkout ahead of the installed taskq), they read a migrated private
copy (`TASKQ_DRY`, `db.dry_path`) and leave the database to the next real pass of the installed code.

| file | what it holds |
|---|---|
| `<config>/machines.py` | machine table `MACHINES`: one entry per physical machine, roles (hub, store, backup), executor roots and scheduling (pueue workers, Slurm jobs) |
| `<config>/policy.py` | how to use them: automatic switches `AUTO`, pauses `PAUSE`, holds `HOLD`, allowed destinations `PLACE`, how many to keep ready `READY`, how many Slurm jobs `SLURM`, project outputs `OUTPUTS` |
| `<config>/specs/<env>.yml` | envs built on executors from a description (`sites/envs.py`) |
| `<plugins>/recipes.py` | recipes: how a kind of task runs, which env and data it needs, and how it counts as done |
| the file `OUTPUTS["experiments"]` points to | experiment table `EXPERIMENTS`, `FINAL`: what each experiment trains and which steps run after it |

Field tables are in [`queue/README.md`](queue/README.md)'s "config", or `taskq machines fields`. After changing config run `taskq check`.

## Commands

`taskq --help` lists everything; `taskq <command> --help` (or `taskq help <command>`) shows one command.
Read-only commands only read; commands that change the queue run on the hub. Commands with `--json` print one JSON line (fields in `queue/proto.py`).

<!-- commands -->

**Queue**

| command | what it does |
|---|---|
| `taskq add` | add a task: experiment table (--exp), recipe (--recipe) or task file (--file) |
| `taskq set` | change a task's params |
| `taskq nice` | change nice (order); a task sent to an executor changes there too (-n: only show) |
| `taskq show` | one task on one page: its state, claim, marks, failures and retry times, why the last pass sent it to no executor (each executor's reason), switches and intents touching it, recent events, one suggested next command; `--spec`: its spec and state in the queue here, failure and skip records, the end of the last failed run's log (`--json`: the resolved spec); `--log [--data DIR]`: each training part (part logs), event log rows about it, hub task records |
| `taskq status` | on the hub or a machine signed in to it: a one-screen summary (--all: every task by state; <words>: matching tasks) |
| `taskq stop` | stop a task (not claimed again; running in this queue: stops within 30 seconds; sent to an executor: by the pass the command starts) |
| `taskq resume` | undo a stop |
| `taskq retry` | run failed or skipped tasks again now: clears skips, failures and the failure tail here and on the executor (--site, --exp, --all-failed; worker <machine>/<worker>: restart a failed pueue worker) |
| `taskq rm` | remove tasks; one in use is stopped now and removed once its executor releases it |
| `taskq wait` | wait until tasks are running, done, failed or settled, then exit (reads only; the exit code says which, `proto.WAIT_EXIT`) |

**One-step operations** (kept in the hub database and carried on by each pass; `taskq intents` lists them)

| command | what it does |
|---|---|
| `taskq move` | send a task to one executor (`--to`; stops it where it is first; `--restart`: start over though half-done elsewhere) |
| `taskq now` | put a task first in line; after 10 min waiting on an executor, one lower-priority task there makes room and resumes once this one runs (`--on`, `--no-preempt`) |
| `taskq after` | run one taskq command once a task is running, done or failed (`<key> <when> [--within 7d] -- <command>`); the experiment table is checked again first |
| `taskq cancel` | remove an experiment's tasks (`--exp`, `--only`; in use: stop, remove once released; `--hold`: hold their downstream steps) |
| `taskq intents` | operations under way and what each is waiting for (`--all`, `--json`, `--drop ID`) |

**Scheduling**

| command | what it does |
|---|---|
| `taskq plan` | dry run of one scheduling pass: problems it would find, what it would queue downstream, which tasks it would send (changes nothing) |
| `taskq problems` | what needs you (the same list as taskq status, with ids) and due notices ([--all]: also info problems and every notice; [--json]) |
| `taskq notice set` | post or edit text (<name> [--push] [--at T] [text...]; reads stdin without text) |
| `taskq notice clear` | remove (<name>...) |
| `taskq events` | event log: what happened (--since --key --site --source --kind --grep, -f, --json; --site takes a machine name or label) |
| `taskq note` | record a line in the event log (what happened, what was done) |
| `taskq progress` | task progress over time ([--key K] [--since T] [--json]) |
| `taskq notify` | push a message to a phone (ntfy) and record it in the event log |

**Switches** (override `policy.py` until `--clear` or their end time; each change is one event, see queue/README.md "Day-to-day switches")

| command | what it does |
|---|---|
| `taskq switches` | switches in force: drains, pauses, holds, queue off, GPU pad off, with reason and end ([--json]) |
| `taskq queue` | the hub queue's master switch: off (nothing is assigned or sent; running tasks keep running) \| --clear |
| `taskq drain` | stop a machine's or one worker's tasks now and start none (`machine[/worker]`; --soft: let them finish; --for / --until: ends by itself; --why; --clear) |
| `taskq pause` | no connections or sends to a machine (--for / --until, --why; --clear) |
| `taskq hold` | do not queue downstream steps matching a pattern (added to `policy.py` `HOLD`; --for / --until, --why; --clear) |

**Executors and experiments**

| command | what it does |
|---|---|
| `taskq site status` | that machine's queue, disk, code and jobs, then its pueue groups with tasks finished in the last 24 hours (a machine with only pueue groups: those) |
| `taskq site bundle` | build, push and switch current |
| `taskq site resend` | replace the specs of sent tasks there with the hub's current recipe and params |
| `taskq site env` | build an env on that machine and run its check (<machine> <env>; -n: the commands only; <machine> -n: each env's state) |
| `taskq site agent` | resident agent on that machine: install, start, status (the hub reaches machines with `agent=True` through it instead of ssh) |
| `taskq site eta` | Slurm executors: when each gets its next GPU, simulated from one snapshot of the whole partition; keeps snapshots and predictions in the state dir and compares them with the actual starts (`--record` for a periodic job, `--backtest`, `--replay`) |
| `taskq site setup` | pueue daemon, groups, agent clock (no name: this machine; takes the table name only; another machine's bundle is brought up to date first) |
| `taskq env lock` | resolve an env description into a lock <name>.<variant>.lock.json and download the files into the wheelhouse (not installed anywhere) |
| `taskq smoke status` | each machine's records ([executor] [--json]) |
| `taskq smoke retry` | queue failed kinds again (<executor> [kind]) |
| `taskq smoke adopt` | mark kinds of assigned tasks that finished and were released as passed ([--dry-run]) |
| `taskq exp list` | list experiments |
| `taskq exp tasks` | expanded tasks (--json) |
| `taskq exp env-of` | model dir -> the env used to train it |
| `taskq exp name-of` | model dir -> the entries of its experiment's names (one per line) |
| `taskq exp steps` | steps with commands filled from names (--done checks done files, --needs lists inputs; JSON) |

**Dependencies**

| command | what it does |
|---|---|
| `taskq dag` | order between instances (--dot draws it, --check verifies, --who FILE: which instance produces this file) |

**Using the hub from another machine** (signed in, every command the hub has is run by it as far as the key's scope goes, read, operate or admin, its output streamed back and its exit code kept; changes are recorded with the device's name; `--here` uses this machine; queue/README.md "Hub API")

| command | what it does |
|---|---|
| `taskq login` | sign this machine in to a hub with a device key; then the hub runs its commands typed here, as far as the key's scope goes (no url: the current login) |
| `taskq logout` | forget this machine's device key (the hub takes it until taskq device rm there) |
| `taskq device add` | on the hub: make a key for one device and print it, once (<name> [--scope read\|operate\|admin] [--note TEXT] [--replace]) |
| `taskq device list` | on the hub: the devices, who made each key and when each last asked something ([--json]) |
| `taskq device rm` | on the hub: revoke keys; their requests are refused from now on (<name>...) |

**Other**

| command | what it does |
|---|---|
| `taskq tunnel rsync` | rsync stand-in: transfer through the tunnel first, then run rsync unchanged |
| `taskq pad off` | no GPU pad on an executor's jobs (a switch: <executor> [--for / --until] [--why] \| --clear) |
| `taskq pad room` | let the pad grow to floor and wait for it to say ready ([--wait seconds]; does nothing without a pad) |
| `taskq pueue-add` | add a one-off task to this machine's pueue manual group (manual_groups; working dir is this machine's repo; the command is written to a script file and queued as `bash <file>`) |
| `taskq check` | check the whole project (config, plugins, experiment table, all tasks) |
| `taskq hub get` | one document of the hub API as a line of JSON: what the web console reads (<document> [<parameter>=<value>...]; `index` lists them; `ops` who changed what; on the hub or a machine signed in to it) |
| `taskq hub run` | on the hub (the main process of its container, deploy/hub/, or of a bare host's service): keep its pueue daemon, clock and file server running and schedule (a pass whenever something changes, queue/README.md "The hub loop"), in the foreground until stopped; starts itself again in place when the code changes (`--check`: whether one is up here) |
| `taskq hub poke` | ask taskq hub run for a scheduling pass now (`--full`: a reconcile, as at its start; `--wait`: until it has run, then print how it ended) |
| `taskq path` | where things are: api (queue/, for plugins), core (the core's root), db (the hub database; in a project) |
| `taskq machines` | machine table (get, names, activate, show, ...) |
| `taskq self update` | pull origin/main (5 retries; stays on the old version when it cannot) |
| `taskq self version` | version |
| `taskq self test` | run every core test (own temp HOME, several at once, result table) |
| `taskq self migrate` | rewrite old on-disk formats and the hub database schema to current ones (run once at a cutover; lists by default, --apply changes) |

**Low-level commands (workers, programs on executors, the scheduler itself; arguments and exit codes do not change)**

| command | what it does |
|---|---|
| `taskq log` | `taskq show <key> --log` for one data dir (`<key> --data DIR [--json]`) |
| `taskq boot` | boot (the clock's @reboot): start pueued, put interrupted tasks back |
| `taskq pueue-status` | each pueue machine's queue (--json: one line for the scheduling pass; people read `taskq site status <machine>`) |
| `taskq worker next` | claim one task |
| `taskq worker beat` | heartbeat |
| `taskq worker release` | release |
| `taskq worker missing` | missing inputs, release |
| `taskq spec shell` | shell statements for run_task.sh (expanded for this machine) |
| `taskq spec done` | done exits 0, not done 1, bad spec 2, data dir unreadable 5 |
| `taskq spec resolve` | resolved spec (one JSON line) |
| `taskq spec lookup` | find a task by key (the queue first, then the experiment table) and print its spec (JSON) |
| `taskq spec outputs` | this task's outputs (JSON); --sh: shell statements for archive_task.sh |
| `taskq spec collect` | training state on this machine (for cross-version reads): one @@JSON line |
| `taskq spec export` | what a relay plugin sends: files, views, fetched dirs (JSON) |
| `taskq spec import` | relay plugin fetch check, written under --dst (JSON) |
| `taskq internal stage` | transfer data and add to the executor queue (exit 75 when no slot) |
| `taskq internal fetch` | fetch finished tasks (into the store) |
| `taskq internal archive` | archive results from the store to the backup machine |
| `taskq internal pass` | one scheduling pass (taskq hub run starts these; `--full`, `--progress`: observe only, `--housekeep`: daily upkeep) |
| `taskq internal sweep` | the store's orphan sweep (queued by the daily upkeep) |
| `taskq internal digest` | one line per state of this machine's queue (the agent's watch reports a hash of it) |

<!-- /commands -->

## Tests

```bash
taskq self test              # everything: test_*.py, test_*.sh under queue/, sites/, sync/, monitor/, several at once (-j N, default 4)
taskq self test -l           # only list what would run
taskq self test relay spec   # only names or paths containing these (relay -> test_relay*.py; * and ? work)
taskq self test --gpu        # also run tests that need a real GPU (files starting with "# needs-gpu")
```

Each file runs at the core root with its own temp HOME, an environment holding only `PATH`, `LANG`, `HOME`, `TMPDIR` and `TQTEST_*`
settings for optional tests, and the fixed config in `queue/testdata/`; it does not read the user's project. Tests use a fake ssh;
`test_real_ssh.py` sends the core's ssh commands through a real sshd instead when `TQTEST_SSH_HOST` names one that logs into this same
machine as this user with key auth (an alias in `~/.ssh/config` works), and skips otherwise. One result line per file (result, seconds,
count of "PASS:" lines, skip reason) is written to `~/.cache/taskq-test/report.tsv`, and each file's output to `log_<file>.txt` in the
same dir. Tests missing numpy, pueue, rsync etc. exit 77 and count as skipped; a file that leaves out only some checks prints a `SKIP:`
line for each, and the reasons go in its note. Exit codes: 0 all pass (or skip), 1 some failed, 2 no matching tests.

CI (`.github/workflows/test.yml`, job `test`) runs the lint, the whole suite and the example project check on every push to any branch
and on every pull request, with the full git history (a shallow clone skips the checks that build old bundles from older commits); its
job `ssh` starts a local sshd (key made on the fly) and runs `test_real_ssh.py` through it. Protect `main` in the repository's
GitHub settings (a branch rule requiring the `test` check): then a change goes to a branch first, and reaches `main` (goes live) only
once CI has passed on it.

Which tests to run after changing which file (run the full suite once at the end of a change; shared files such as `queue/proto.py`
and `bin/taskq` mean the full suite):

<!-- tests -->
| changed | run |
|---|---|
| `bin/taskq`, `monitor/wait.py` | `test_cli.py`, `test_cli_json.py`, `test_readme.py`, `test_hubclient.py`, `test_runs.py` |
| `monitor/show.py` | `test_show.py`, `test_relay_store.py` |
| `queue/run_tests.py` | `test_run_tests.py` |
| `README.md`, `queue/README.md`, `queue/schema.py` | `test_readme.py`, `test_check.py` |
| `queue/proto.py` | `test_protocol.py`, `test_core_clean.py`, then the full suite |
| any core file (no specific project, machine or path) | `test_core_clean.py` |
| `queue/cfg.py`, `queue/project.py`, `sites/mtab.py` | `test_cfg.py`, `test_common.py` |
| `queue/common.py` | `test_common.py` |
| `queue/check.py` | `test_check.py`, `test_example.py` |
| `example/` | `test_example.py` |
| `queue/taskq.py`, `queue/qstore.py` | `test_taskq.py`, `test_hubq.py`, `test_races.py`, `test_worker.sh`, `test_hubapi.py` |
| `queue/consume.py`, `queue/consumers/`, `queue/worker_start.sh` | `test_consume.sh`, `test_worker.sh`, `test_worker_code.sh`, `test_worker_stall.sh`, `test_worker_stop.sh` |
| `queue/run_task.sh`, `queue/inputs.py` | `test_run_task.sh`, `test_inputs.py` |
| `queue/gpu_pad.py`, `queue/gpu_pad_start.sh` | `test_gpu_pad.py`, `test_pad_room.py`, `test_gpu_pad_launcher.sh`; with a GPU also `test_gpu_pad_integration.sh` (`--gpu`) |
| `queue/spec.py`, `queue/recipes.py` | `test_spec.py` |
| `queue/experiments.py` | `test_experiments_cli.py`, `test_example.py` |
| `queue/flow/` | `test_flow_compile.py`, `test_advance.py` |
| `queue/advance.py` | `test_advance.py`, `test_smoke.py` |
| `queue/feed.py` | `test_feed.py` |
| `queue/refill.py` | `test_refill.py`, `test_relay.py` |
| `queue/relay.py`, `queue/relay_remote.py`, `queue/relay_transfer.py` | `test_relay.py`, `test_races.py`, `test_bundle_paths.py` |
| `queue/relay_store.py`, `queue/site_ops.py` | `test_relay_store.py`, `test_relay.py` |
| `queue/relay_bundle.py` | `test_relay_bundle.py`, `test_bundle_paths.py` |
| `queue/bundle_gate.py` | `test_bundle_gate.py` |
| `queue/relay_plugins.py`, `sites/names.py` | `test_relay_plugins.py` |
| `queue/smoke_gate.py` | `test_smoke.py` |
| `queue/switches.py`, `queue/consumers/drain.py` | `test_switches.py` |
| `queue/intents.py` | `test_intents.py`, `test_refill.py` |
| `queue/archive_task.sh` | `test_archive_task.sh` |
| `queue/db.py`, `queue/events.py`, `queue/tasklog.py`, `queue/hubstate.py` | `test_db.py`, `test_tasklog.py`, `test_common.py`, `test_relay.py` |
| `queue/cli_json.py` | `test_cli_json.py` |
| `queue/migrate.py` | `test_migrate.py`, `test_hubq.py` |
| `sites/executors.py` | `test_executors.py`, `test_adapters.py` |
| `sites/slurm_eta.py` | `test_slurm_eta.py` |
| `sites/pueue.py`, `sites/slurm.py`, `sites/remote.py`, `queue/setup.sh`, `queue/worker.sbatch`, `queue/cpu_worker.sbatch` | `test_adapters.py`, `test_executors.py`, `test_bundle_paths.py`, `test_e2e.py` (the Slurm chain) |
| `sites/envs.py`, `sites/envs_cli.py` | `test_envs.py` |
| `sites/machine_name.py` | `test_adapters.py`, `test_relay.py`, `test_db.py` |
| `sites/envlock.py` | `test_envlock.py` |
| `sync/tunnel.py` | `test_tunnel.py` |
| `sync/agent.py`, `sync/agent_box.py`, `sync/xssh` | `test_agent.py` |
| `sync/web.py`, `sync/ui/` | `test_web.py`, `test_runs.py` |
| `sync/runs.py` | `test_runs.py` |
| `sync/devices.py` | `test_devices.py`, `test_web.py`, `test_hubclient.py` |
| `sync/hubclient.py` | `test_hubclient.py`, `test_runs.py`, `test_cli.py` |
| `monitor/health.py`, `monitor/notice.py`, `monitor/plain.py`, `monitor/push.py` | `test_health.py`, `test_probe.py`, `test_db.py` |
| `monitor/overview.py` | `test_overview.py` |
| `monitor/summary.py`, `monitor/views.py`, `queue/taskstate.py` | `test_summary.py`, `test_overview.py`, `test_hubclient.py` |
| `monitor/hubapi.py` | `test_hubapi.py`, `test_web.py`, `test_hubclient.py` |
| `monitor/hubrun.py`, `deploy/hub/` | `test_hubrun.py`, `test_hubloop.py` |
| `monitor/hubloop.py` | `test_hubloop.py`, `test_hubrun.py` |
| `monitor/gpu_log.sh` | `test_gpu_log.py` |
| frozen interfaces in `queue/taskq.py`, `queue/consume.py`, `queue/spec.py`, `queue/proto.py` (worker calls and exit codes, `status --json`, `collect --json`, bundle switch handoff, launcher path) | `test_compat.py` (pinned field names, and an old commit's worker and queue against the current ones; that part is skipped in a shallow clone) |
| commands sent over ssh: `queue/common.py`, `queue/relay_remote.py`, `monitor/health.py`, `sync/tunnel.py` | `test_real_ssh.py` with `TQTEST_SSH_HOST` set (a real sshd; CI's `ssh` job starts one) |
| anything crossing modules (send, transfer, finish, fetch in one pass) | `test_e2e.py` (pueue, separate store and fake Slurm layouts) |
<!-- /tests -->

## Example project

[`example/`](example/) is a minimal project: one hub (this machine, also the store), one pueue executor, one Slurm executor (fake hostname,
unreachable), one recipe, two experiments, and one step queued after each task finishes. Read-only commands need no other machine:

```bash
taskq --project example check
taskq --project example exp tasks
taskq --project example plan
```

The fixed test config [`queue/testdata/`](queue/testdata/) shows every field in use.

## Conventions

- One version only: pushing to `main` is going live; `taskq hub run` sees the new commit within `GIT_EVERY` and runs `taskq self update`,
  executor bundles are rebuilt and pushed by the next pass, and running workers switch bundles when they go idle.
- On-disk names, time constants, task states, exit codes, field tables, alert formats and `TASKQ_*` env vars are defined only in
  `queue/proto.py`; when a format changes, `proto.FORMAT` goes up and the rewrite of old state goes into `taskq self migrate` as that
  version's step, run once in one cutover (see [`queue/README.md`](queue/README.md)'s "Format cutovers").
- Commands with `--json` print one JSON line with a `version`; fields are add-only. Commands the hub reads back over ssh
  (`taskq status --json`, `taskq spec collect --json`) put that line behind `@@JSON `.
- Changes that go live without a cutover do not change the arguments and exit codes of `taskq worker next/beat/release` (running workers
  and queued Slurm jobs use them).

Exit codes (`proto.EXIT`):

| command | exit codes |
|---|---|
| `taskq` itself | 0 fine; 1 error; 2 usage error, no project found, not on the hub and no local queue; 5 data dir unreadable (not created, disk not mounted) |
| `taskq show`, `set`, `stop`, `nice`, `add --exp` | 4 not in the queue (or experiment table) (several keys: 4 when any is missing) |
| `taskq rm` | 0 removed, or stopped and removed once released (assigned or claimed tasks); 3 not removed (its part log changed within `FRESH_LOG`, or its files could not be read); 4 none of them in the queue. Tasks waiting for it are not checked, and a step instance the experiment table still wants is queued again by the next advance (`HOLD` keeps it out) |
| `taskq status` | 1 queue unreadable |
| `taskq worker next` | 0 claimed; 10 nothing to claim; 11 wait first (leave room for queued, recently stopped tasks); 12 paused (3 failures in 3 hours across the queue, data dir unreadable, or the on-disk format is not this code's: `taskq self migrate`) |
| `taskq worker beat --strict` | 13 some claims are no longer ours |
| `taskq worker missing` | 1 not claimed by us |
| `queue/run_task.sh` | 0 done; 1 training failed; 2 bad spec or env; 3 command exited normally but training did not finish; 4 missing inputs (did not start); 5 disk unreadable, cannot tell whether training finished; 143 got SIGTERM |
| `taskq spec done` | 0 done; 1 not done; 2 bad spec; 5 data dir unreadable |
| `taskq internal stage` | 75 no slot now, staged again `STAGE_RETRY` later (not reported) |
| `taskq internal pass` | 76 another pass holds the pass lock (`taskq hub run` tries again shortly) |
| `taskq hub poke --wait` | 0 the pass ran and succeeded; 1 it failed, `taskq hub run` is not up or stopped, or no pass ran in time |
| external commands the scheduler runs | 124 timeout or failed to start |
| `taskq check` | 0 no problems; 1 problems |

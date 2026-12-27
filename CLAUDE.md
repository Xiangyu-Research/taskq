# Notes for Claude Code: changing the taskq core

taskq is a general task scheduler (the hub queue lives on the hub; executors join through the machine table). Use `taskq submit DIR` or `taskq submit FILE.toml` with account settings in `~/.taskq`.
Legacy project support and migration are described in `README.md` and `queue/README.md`.

## Sync and release

- Run `git pull --rebase` before changing anything; there is only one version, `main`, and pushing to it is going live (`taskq hub run`
  checks for the new commit every `GIT_EVERY` and publishes verified updates). Never force-push; resolve conflicts before committing.
- Develop in a separate checkout: the installed copy (`taskq path core`) is the one the Hub updates, so never edit it.
- When the user's repo must change at the same time, push taskq first and the user's repo after (the core must arrive first when the
  user needs something new from it).
- If you changed files executors use, the bundle is rebuilt automatically at the next pass and running workers switch when they
  go idle; batch such changes (comments included) into one push.
- Never edit a running shell script in place (Write / Edit, `sed -i` and writing from Python all count; `pgrep -af <script>` on each
  machine involved says whether it runs): write a temp file and `mv` it over.
- Before releasing a new scheduler script, run it once in a clean environment: `env -i HOME=$HOME PATH=/usr/bin:/bin bin/taskq --project <user repo> plan`
  (the dry-run form; it never writes the hub database), not only the unit tests. `plan` runs on the hub: where the hub runs in a
  container, run it there (`docker exec`, from a checkout at a path the container sees); on another machine of the hub's host a
  checkout run by its path refuses commands that run on the hub.

## Skills

- `skills/taskq-*` are Claude Code skills, held to the same rule as the core (`test_core_clean.py` scans them): nothing about a specific
  project or machine. Project specifics go in that project's `.claude/taskq/<add|check|ship|slurm>.md`; site specifics (machines,
  operations) go in `~/.taskq/config/notes/<same name>`. Skills and `skills/link.sh` are not in executor bundles, so changing them
  does not change the bundle. When a command or convention they mention changes, update them too.

## Tests

```bash
bin/taskq self test              # everything: test_*.py, test_*.sh under queue/, sites/, sync/, monitor/, several at once (-j N, default 4)
bin/taskq self test -l           # only list what would run
bin/taskq self test relay spec   # only names or paths containing these (relay -> test_relay*.py; * and ? work)
bin/taskq self test --gpu        # also run tests that need a real GPU (files starting with "# needs-gpu")
```

- Run the full suite once per change; when it fails, find the cause and then rerun that one file.
- Core tests use the fixed config and temporary workspaces. Exercise real commands with isolated inputs.
- Tests kill only PIDs they recorded themselves (`$!`, `pgrep` limited to the test dir); never use broad matches such as `pkill -f`:
  real tasks run the same commands.

Each file runs at the core root with a temporary HOME containing only a test Git identity.
The runner passes `PATH`, `LANG`, `HOME`, `TMPDIR` and optional `TQTEST_*` settings. Tests use fake SSH by default.
`test_real_ssh.py` sends the core's ssh commands through a real sshd instead when `TQTEST_SSH_HOST` names one that logs into this same
machine as this user with key auth (an alias in `~/.ssh/config` works), and skips otherwise. One result line per file (result, seconds,
count of "PASS:" lines, skip reason) is written to `~/.taskq/tmp/tests/report.tsv`, and each file's output to `log_<file>.txt` in the
same dir; a file that fails also leaves a copy in `log_<file>.fail.txt`, which only its next failure replaces. Tests missing tools such as rsync exit 77 and count as skipped; a file that leaves out only some checks prints a `SKIP:`
line for each, and the reasons go in its note. Exit codes: 0 all pass (or skip), 1 some failed, 2 no matching tests.

CI (`.github/workflows/test.yml`, job `test`) runs the lint, the whole suite and the example project check on every push to any branch
and on every pull request, with the full git history (a shallow clone skips the checks that build old bundles from older commits); its
job `ssh` starts a local sshd (key made on the fly) and runs `test_real_ssh.py` through it. Protect `main` in the repository's
GitHub settings (a branch rule requiring the `test` check): then a change goes to a branch first, and reaches `main` (goes live) only
once CI has passed on it.

Which tests to run after changing which file: always the file's own test, `test_<its name>.py` or `.sh` (`taskq self test <name>`
finds it), plus those in the table (run the full suite once at the end of a change; shared files such as `queue/proto.py` and
`bin/taskq` mean the full suite):

<!-- tests -->
| changed | run |
|---|---|
| `install.sh`, `deploy/hub/entry.sh`, `bin/taskq`, `queue/layout.py`, `monitor/wait.py` | `test_install.sh`, `test_layout.py`, `test_cli.py`, `test_cli_json.py`, `test_readme.py` |
| `monitor/show.py` | `test_show.py`, `test_relay_store.py`, `test_ws.py` |
| `README.md`, `queue/README.md`, `CLAUDE.md`, `queue/schema.py` | `test_readme.py`, `test_check.py` |
| `queue/proto.py` | `test_protocol.py`, `test_core_clean.py`, then the full suite |
| any core file (no specific project, machine or path) | `test_core_clean.py` |
| `queue/cfg.py`, `queue/project.py`, `sites/mtab.py` | `test_cfg.py`, `test_common.py` |
| `queue/jobs.py`, `monitor/telemetry.py` | `test_telemetry.py`, `test_hubapi.py`, `test_jobs.py`, `test_relay.py`, `test_backup.py`, `test_envs.py`, `test_adapters.py`, `test_executors.py` |
| `queue/check.py` | `test_check.py`, `test_example.py` |
| `example/` | `test_example.py` |
| `queue/taskq.py`, `queue/qstore.py` | `test_taskq.py`, `test_retry_auth.py`, `test_hubq.py`, `test_take.py`, `test_races.py`, `test_worker.sh`, `test_hubapi.py`, `test_ws.py` |
| `queue/consume.py`, `queue/consumers/`, `queue/worker_start.sh` | `test_consume.sh`, `test_consume_oom.py`, `test_worker.sh`, `test_worker_code.sh`, `test_worker_gpu.py`, `test_worker_launch.py`, `test_worker_loop.py`, `test_worker_process.py`, `test_worker_resources.py`, `test_worker_run.py`, `test_worker_stall.sh`, `test_worker_stop.sh`, `test_worker_usage.py` |
| `queue/run_task.sh` | `test_run_task.sh`, `test_terminal_logs.sh`, `test_pipeline.py` |
| `queue/gpu_pad.py`, `queue/gpu_pad_start.sh`, `queue/gpu_busy.py`, `queue/consumers/gpu_busy.py` | `test_gpu_pad.py`, `test_pad_room.py`, `test_gpu_pad_launcher.sh`, `test_gpu_busy.py`, `test_worker_gpu.py`, `test_consume.sh`; with a GPU also `test_gpu_pad_integration.sh` (`--gpu`) |
| `queue/spec.py` | `test_spec.py` |
| `queue/advance.py` | `test_example.py`, `test_advance.py`, `test_workspace_schedule.py` |
| `queue/ws.py` | `test_ws.py`, `test_health.py` |
| `queue/refill.py`, `queue/budget.py` | `test_refill.py`, `test_budget.py`, `test_eligibility.py`, `test_relay.py`, `test_envs.py`, `test_worker_demand.py` |
| `queue/relay.py`, `queue/relay_remote.py`, `queue/relay_transfer.py` | `test_relay.py`, `test_copy_removal.py`, `test_relay_pass.py`, `test_pass_order.py`, `test_relay_retire.py`, `test_copy_trust.py`, `test_stage_recovery.py`, `test_take.py`, `test_idle_remove.py`, `test_races.py`, `test_bundle_paths.py` |
| `queue/relay_store.py`, `queue/site_ops.py`, `queue/mounted.py` | `test_relay_store.py`, `test_workspace_copy.py`, `test_executor_edits.py`, `test_publication.py`, `test_relay.py`, `test_worker_usage.py`, `test_copy_trust.py` |
| `queue/relay_bundle.py` | `test_relay_bundle.py`, `test_bundle_paths.py` |
| `queue/delivery.py` | `test_delivery.py`, `test_workspace_copy.py`, `test_workspace_schedule.py`, `test_stage_recovery.py`, `test_relay.py`, `test_tunnel.py`, `test_publication.py`, `test_cutover.py` |
| `queue/ws_files.py` | `test_delivery.py`, `test_ws_files.py`, `test_relay.py` |
| `queue/switches.py`, `queue/consumers/drain.py`, `monitor/hubloop.py` | `test_switches.py`, `test_coordinator.py`, `test_relay.py` |
| `queue/intents.py` | `test_intents.py`, `test_refill.py`, `test_cancel.py` |
| `queue/db.py`, `queue/events.py`, `queue/tasklog.py`, `queue/hubstate.py` | `test_db.py`, `test_history.py`, `test_tasklog.py`, `test_common.py`, `test_relay.py`, `test_cancel.py` |
| `queue/migrate.py` | `test_migrate.py`, `test_hubq.py` |
| `sites/executors.py` | `test_executors.py`, `test_adapters.py` |
| `sites/resident.py`, `sites/slurm.py`, `sites/remote.py`, `queue/setup.sh` | `test_adapters.py`, `test_executors.py`, `test_bundle_paths.py`, `test_e2e.py` (the Slurm chain), `test_switches.py` (resident plans), `test_worker_demand.py` |
| `sites/envs.py`, `sites/envs_cli.py` | `test_envs.py`, `test_pinned_task_env.py` |
| `sites/machine_name.py` | `test_adapters.py`, `test_relay.py`, `test_db.py` |
| `sync/agent.py`, `sync/agent_box.py`, `sync/xssh` | `test_agent.py`, `test_agent_lifecycle.py`, `test_agent_clock.py`, `test_registry.py` |
| `sync/web.py`, `sync/ui/` | `test_web.py`, `test_ui.sh` |
| `monitor/health.py`, `monitor/problems.py`, `monitor/plain.py`, `monitor/push.py` | `test_health.py`, `test_probe.py`, `test_db.py` |
| `monitor/summary.py`, `monitor/views.py`, `queue/taskstate.py` | `test_summary.py`, `test_overview.py` |
| `monitor/hubapi.py`, `sync/web.py`, `sync/ui/` | `test_hubapi.py`, `test_web.py`, `test_ui.sh` (Chromium and WebKit), `test_tunnel.py` |
| `monitor/hubrun.py`, `deploy/hub/` | `test_hubrun.py`, `test_hubloop.py` |
| `monitor/hubloop.py` | `test_hubloop.py`, `test_hubrun.py`, `test_coordinator.py` |
| frozen interfaces in `queue/taskq.py`, `queue/consume.py`, `queue/spec.py`, `queue/proto.py` (worker calls, their arguments and exit codes, `status --json`, `collect --json`, bundle switch handoff, launcher path) | `test_compat.py` (pinned field names, and the previous release’s worker and queue against the current ones; requires the pinned commit when TQTEST_REQUIRE_OLD_CORE=1), `test_cutover.py` (mixed writer rejection, previous Hub, Store and executor drain, offline upgrade and recovery) |
| commands sent over ssh: `queue/common.py`, `queue/relay_remote.py`, `monitor/health.py`, `sync/tunnel.py` | `test_remote_transport.py`, `test_tunnel_control.py`, `test_transfer_rules.py` (`sync/tunnel.py`), `test_real_ssh.py` with `TQTEST_SSH_HOST` set (a real sshd; CI's `ssh` job starts one) |
| anything crossing modules (send, transfer, finish, fetch in one pass) | `test_e2e.py` (resident, separate store and fake Slurm layouts); for pause, drain, claims and recovery also `test_two_site.py` |
<!-- /tests -->

## Changing formats (on-disk layout, queue, marker files, JSON fields, bundles)

- When a format changes, bump `proto.FORMAT` and include the actual migration and its tests in the same commit.
  For the coordinated format 7, 8 or 9 to 10 cutover follow queue/README.md, Format cutovers. Finish old transfers, placements and
  workers with their original writers. Stop all writers before changing stamps. The Hub schema stays at 17.
  Exercise both pinned revisions in CI. Keep same-format worker handoff coverage independent of offline migrations.
- New code writes hub state before `migrate --apply` (bundle switches, the first passes' refusals): a write never deletes rows by what
  records name; such sweeps run in the upkeep pass, which waits for the format check (a renamed field once emptied the input file lists).
- Changes that go live without a cutover do not change:
  - the arguments and exit codes of `taskq worker next/beat/release` (running workers and queued Slurm jobs use them); the tests in `self test` guarding this interface (worker calls,
    stops, bundles) must pass. What `next` prints (one JSON line, `proto.CLAIM_REPLY`) is read only by the worker of the same bundle,
    so it is not frozen;
  - the versioned `taskq status --json` and `spec collect --json` the hub reads from executors (one line starting with `@@JSON`), fields add-only;
  - the launcher path inside a bundle (queued Slurm jobs find it at the same path under `code/current` when they start).

## Style

- **The protocol lives only in `queue/proto.py`**: on-disk names (root layout, queue dirs, marker files), time constants, task states,
  exit codes, field tables, alert formats and `TASKQ_*` env vars (`proto.ENV`) are defined only there; the rest of the core writes no literals
  (`test_protocol.py` checks); to change a value see "Changing formats" above.
- **The core is general**: no specific project, model, training code, dataset, machine name, hostname or path (`test_core_clean.py` checks);
  project-specific things go through config and plugins (labels and progress readers), and plugins import only `taskq_api`. When an expression is missing,
  add a general mechanism to the core (place, condition, plugin kind) with tests, not a special path per step or machine.
- **Where new things go**: a new command goes into `bin/taskq`'s `TREE` and `SECTIONS` and gets a row in README.md's command table
  (`test_readme.py` checks); put worker policies in `queue/consumers/` and call them explicitly from `consume.py`.
  A new scheduling method is an executor type in `sites/`, listed in
  `executors.TYPES` and implementing the interface in `sites/executors.py`'s docstring: the core never branches on the `scheduler` value.
- **Do not classify by model**: how many tasks share a GPU, when to refill the GPU pad, whether training can start all follow live state
  (GPU utilisation, memory, failure records); do not add "training code -> kind / threshold" tables.
- **One path per job**: sending tasks is one step inside a pass; reading Slurm state and the resident workers' jobs, submitting jobs and starting workers
  go only through adapters in `sites/`; "how many to start" is computed once by the caller, adapters do not repeat that rule; a leading
  `~` in a remote command is left for the other side to expand.
- **"Done" means the outputs are there**: count actual files on disk, not just marker files or manifests; when copying, write marker files
  (`MANIFEST.json`, top-level files) last; while a copy, fetch or transfer is running, it is not done and the source is not cleaned up.
  Follow these three rules when adding a new result path, and add a "copied halfway" test.
- Emit plain JSON for user commands and JSON Lines for event streams. Reserve `@@JSON ` for the cross-machine
  protocols listed above and internal site operations. Define versioned field tables in `proto.py`.
- Config fields are defined only in `queue/schema.py` (type, default, description), and `check` reports unknown fields against it;
  `taskq machines fields` prints them (README links there, no copies).
- README.md is for users and queue/README.md describes the mechanisms; developer rules and the test table live only here. The READMEs
  describe only current general mechanisms, never history or dates, and project-specific notes stay in the project.

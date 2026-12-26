---
name: taskq-ship
description: Safely release changes to the taskq core or to a project's scheduler side (.taskq.toml, machine table, plugins, experiment table, cron and monitor scripts): run the matching tests, avoid running scripts, run once in a clean environment, push, then verify every machine has the new code. Use after such changes, or when the user says 上线、部署、推上去、确保和在跑的作业兼容.
---

# Ship scheduler changes

Light testing: unit tests plus at most one real run, then release. No repeated benchmarking. The core's rules (releasing, running scripts, tests, the clean-environment run, format changes) are in its `CLAUDE.md` (`$(taskq path core)/CLAUDE.md`); read that before changing the core. Its rules on running scripts, the clean-environment run and pushes hold for the project's scheduler side too.

## Project notes

The project root is `$TASKQ_PROJECT`, or the nearest directory above the current one holding `.taskq.toml`. Outside any project, `$(taskq path site)/live.json` on the hub names the repo the hub runs. If `$(taskq path site)/notes/ship.md` exists, read it first and follow it: the site's notes on its machines and operations, valid for every project and for workspaces with no project. Then, if `<project root>/.claude/taskq/ship.md` exists, read it and follow it: it lists the project's tests, how its code reaches the machines, and how it records changes, and wins over the site notes on project matters.

## Two sides, released separately

- **The core** is its own repo; pushing to its `main` is going live (its `CLAUDE.md` "Sync and release").
- **The project** releases through its own repo, as its notes describe.
- **The site settings** (`$(taskq path site)` on the hub: the machine table, env specs, site notes) are a plain dir, not a repo: a change there applies from the hub's next pass without a push, and reaches executors in the bundle that pass builds.
- When both change: push the core first, then the project, so the core arrives before anything needs it.

## Steps

1. **Before changing**: pull both repos; for a script, check on each machine involved whether it is running before touching it (the core's `CLAUDE.md`).
2. **Test**: for a core change, the core's `CLAUDE.md` "Tests". If the change touches what plugins or project scripts rely on, also run the project's plugin tests and `taskq check`.
3. **New scheduler scripts**: run once in a clean environment, as the core's `CLAUDE.md` describes (`plan` with `--project <project>`, where the hub runs).
4. **Docs with code**: keep the project's rules (its `.claude/taskq/` notes) and the site notes (`$(taskq path site)/notes/`) in step with the change; the core's `CLAUDE.md` says which core docs to update.
5. **Commit and push**: the commit message says what changed and why; `git pull --rebase`, `git push`, never force-push. Batch changes to files executors use (comments included) into one push, because each one rebuilds the bundle.
6. **Verify it took effect**:
   - Core: within a few minutes (the hub's git check) `taskq self version` on the hub is the commit you pushed. Check `taskq hub run --check` and the Git result in `hub-run.json` if the version lags. The Hub owns updates to its active checkout.
   - Executors have only bundles. Check the code line of `taskq site status <machine>`; the bundle is rebuilt by the next pass when files executors use changed, and running workers switch when idle. If it is urgent, `taskq site bundle <machine>`.
   - Queued Slurm jobs read the new bundle when they start. If a worker interface changed, confirm old and new jobs both run.
   - On-disk names, constants, exit codes or fields changed: follow "Changing formats" in the core's `CLAUDE.md`.
7. **Record**: the commit message carries the change. Record a scheduler incident's fix with `taskq note --kind fix "<cause, fix, commit>"`.

## Report

First sentence: what went live and whether running jobs are affected. Then one line each on which tests ran (all passed, or which failed and why), what was run for real, and when each machine gets the new code.

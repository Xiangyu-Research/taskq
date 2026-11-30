---
name: taskq-check
description: Check a taskq project across the hub and every executor, and handle what is wrong: a one-page plain-language report with expected finish times, then for a health alert or an entry in `taskq problems`, decide false alarm or real fault, recover by the project's rules and record it with `taskq note`. Use when the user asks 检查一下各台机器、一切正常吗、进展如何、现在训到哪了、什么时候训完、看看有没有问题, says ntfy 又报了、手机收到报警、这个报错是什么、怎么又失败了、problems 里那条是什么意思, pastes alert text, or asks about a failed or stuck task.
---

# Check a taskq project and handle alerts

Goal: answer "how is it going, does anything need me, when will it finish" within minutes, and when something is wrong, separate false alarms from real faults and fix real ones so work resumes by itself. The check itself is read only; only the handling section changes anything. Alerts come from the hub's scheduling passes, which `taskq hub run` starts every few minutes and when a command or a hub job wakes it. The core's `queue/README.md` has the full "Where to look when something is wrong" table.

## Project notes

The project root is `$TASKQ_PROJECT`, or the nearest directory above the current one holding `.taskq.toml`. Commands that read or change the hub queue run on the hub; on another machine of the hub's host `taskq` runs them in the hub's container, in the hub's own clone of the project (`--here` runs one on this machine instead), and one that changes something needs this checkout's commit pushed first. If `<project root>/.claude/taskq/check.md` exists, read it first and follow it: it adds the project's own checks, report format and rules on what to fix alone and what to ask about, and wins over this file on project matters.

## Check (send what can run in parallel together)

1. In the project repo: `git pull --rebase --autostash`, then `git log --oneline -15` to see what other sessions just changed (another session may already be on a fault).
2. Everything at once: `taskq plan`. It uses the same checks as a real pass, prints each problem (`[level/kind] id + text`) and what a pass would do now, pushes nothing and changes no file.
3. Details, only as needed:
   - All tasks with state, machine, progress and expected finish: `taskq status --all`. The hub queue: `taskq status`.
   - One executor's queue, disk, bundle and jobs: `taskq site status <machine>`; a resident executor's workers: `taskq jobs <machine>`; the hub's transfers, fetches, archives and env builds: `taskq jobs`. Use a name from `taskq machines names` or the label shown in event text.
   - What the scheduler did recently: `taskq events --since <time>`, filtered with `--source relay|feed|advance|health|notify|note`.
   - Problems and how long they have lasted: `taskq problems --all` (`--json` for every field), `taskq events --source health --since 1d`. Problems with the same cause (such as one disk short for many tasks) are one line in the push and one item in `taskq status`, "+N more with the same cause"; `taskq problems --json` gives each one's `cause` and `members`.
   - One task: `taskq show <key>` first (state, claim, marks, failures and retry times, why the last pass sent it nowhere, switches, intents, events, the end of the last failed run's log, a suggested next command), then `taskq show <key> --spec` (spec, failure and skip records), `taskq show <key> --log` (each training part, events, its hub jobs), `taskq progress --key <key>` as needed.
   - Switches in force (queue off, drained workers or machines, pauses, with reason and end time): `taskq switches`; who changed them: `taskq events --source switch`.

## When something is wrong

1. Is it still there: `taskq plan`. One that has gone was usually transient (a fetch just finished, a job just changed part); explain why and stop.
2. Follow the problem id (`<kind>:<machine or key>...`, kinds in `proto.ALERTS`):
   - `site:<machine>:...`, an executor (claiming, transfers, job submission, workers not starting, fetches, disk cleanup): `taskq site status <machine>`, `taskq plan`, and `taskq events --source relay --site <machine>`. `--site` and `site` commands take a machine name or label. Relay events recorded before `site` was filled in have it empty: for those use `--grep <machine label>`.
   - `site:<machine>:env`, spec envs there that are not ready (each with its state; tasks using them are not sent there): nothing builds them by itself. Remove the cause (a stale lock, no space), then `taskq site env <machine>` starts one hub job that builds them; `taskq jobs log <id>` says why a build failed, `taskq site env <machine> -n` lists the states.
   - `taskq:<hub>`, `tqoff:<hub>`, `tqblocked:` (the hub queue): `taskq status --all`, `taskq show <key>`, `taskq switches`.
   - `advance:` or a stalled step after a task finished: `taskq events --source advance`, `taskq show <key> --log`, `taskq plan`, then `taskq jobs log <id>` for that step's hub job.
   - A failed or stuck task: `taskq show <key>`, `taskq show <key> --log`, the part log, and the executor's failure record shown by `taskq site status <machine>`. A failed task keeps its claim on that executor. A `killed` or `oom` failure is cleared and run again there after each wait of `RETRY_WAITS` (the timings table in the core's `queue/README.md`; `taskq show <key>` says when), and the alert comes once those are used up; a `missing` or `error` failure alerts at once (fix the cause, then `taskq retry <key>` or `taskq move <key> --to <machine>`). A failed resident worker is restarted after waits too. `DRAIN_FAILS` different tasks failing on one executor within `DRAIN_WINDOW` drain it automatically (`site:<machine>:drained`, the reason in `taskq switches`): find what is wrong with the machine (disk, GPU, env), fix it, then `taskq drain <machine> --clear`.
   - The same task running in two places is urgent: confirm both logs are really advancing, then stop the one that started later.
   - `intent:<id>`: a `taskq move` or `rm` that failed or expired; `taskq intents --all` says why. Operations still under way are in `taskq intents` (and in `taskq plan`).
   - `health:<sub>` (the hub loop: a slow pass, failing git checks) or `agent:<machine>` (an agent silent, or two agents of one machine taking turns): `taskq hub run --check` on the hub, `taskq events --source health`, `taskq site agent status`; the core's `queue/README.md` "The hub loop" says what each means.
3. Judge "finished" and "stuck" by the actual files on disk (count them, read modification times), not only by marker files, manifests or log lines. While a copy or fetch is running, nothing is finished.
4. Fix without asking, unless the project notes say otherwise. To send a task elsewhere: `taskq move <key> --to <machine>` (stops it, resumes it once released, sends it only there; `--restart` when it is half-done elsewhere); never stop, release and edit by hand. Otherwise: remove the cause, then `taskq retry <key>` so the task runs again at once (it clears the skips and the failure record on the hub and on the executor holding it; `taskq retry worker <machine>/<worker>` for a resident worker whose restarts are used up), when the cause is fixed or had nothing to do with the task. A `killed` or `oom` failure retries by itself after a wait (`taskq show <key>` says when), so one with an obvious transient cause needs nothing. Stop a hung process; `taskq retry <key>` also clears that key's failed hub jobs, so the next pass queues the step again. Commands that change the queue wake the hub by themselves; after a fix made some other way (files moved, a process stopped), `taskq hub poke --wait` has the hub act on it now and prints how that pass ended.
5. Ask first, each time, naming the object: cancelling a scheduler job, submitting extra jobs by hand, any deletion that loses data, turning off the hub queue (`taskq queue off`). To take a machine or one worker out for a while, use `taskq drain <machine>[/<worker>] --for <length> --why <reason>` (`--soft` lets running tasks finish), and `taskq pause` to stop contacting a machine; both end by themselves, never edit config or kill workers for this. `taskq rm` of a task in use stops it and removes it once released by itself; `taskq rm --exp <id> [--only k=v] [--hold] -n` shows what removing a whole experiment would do.
6. Add no new watchdog, patrol or switch file (temporary on/off is `taskq drain`, `pause`, `hold`, `queue`, each ended with `--clear`). If the root cause is in code, fix the code with a test, and ship it with `taskq-ship`.

## Report

- First sentence is the conclusion: all fine, or how many things need attention; for an alert, false alarm or real fault, fixed or not.
- One or two lines per machine: what is running, how the GPUs are used, expected finish (to the hour, in the user's time zone).
- For a fault, one or two sentences on cause and impact: was progress lost, was any data affected.
- Then what needs handling: what is already recovering by itself, what a session should do, what the user must decide. Omit this section when empty.
- Plain language, no raw output, no invented abbreviations. Do not promise to keep watching and do not start polling. When a specific result is needed (a task running again after a fix), one background `taskq wait <key> --until running|done|failed|settled --timeout <time>` waits and ends by itself; its exit code says how it ended.
- A check writes no log. Record what you fixed with `taskq note --kind fix`, or as the project notes say.

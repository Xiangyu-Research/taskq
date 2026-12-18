---
name: taskq-add
description: Submit taskq workspaces, pipeline batches or mounted commands. Use when asked to queue tasks or experiments.
---

# Add work to the queue

Goal: new work in the hub queue that runs and continues through its later steps without anyone watching.

## Workspace submission

For a directory or TOML file, read the site notes in `$(taskq path site)/notes/add.md` when present.
Inspect the input files and commands. Use a local `pipeline.toml` or a named pipeline, and shared environments
from `taskq path envs`. Run `taskq submit PATH -n`, then `taskq submit PATH` when authorized and check
`taskq status --all`.
For new pipelines use one `command` per step. Mount every persistent output with `mode = "rw"`
and treat shared `ro` inputs as immutable. A failed or stopped step can propagate deletions too.
For batch submission, preview the parent and check explicit dependencies and independent write paths.
Use `taskq submit --cmd COMMAND --mount SOURCE:TARGET:MODE` without a directory for a single command.

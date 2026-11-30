"""Training recipes: how one training run (or another task) runs, which env and data it needs, where results go, what counts as
done, and how to fetch and archive them.
Scheduling follows only recipe fields and knows no specific model. Fields, defaults and descriptions are in queue/schema.py's
RECIPE_FIELDS (a recipe that omits a field takes the default); resolving is in queue/spec.py's resolve. Each recipe also has:
  params     params and defaults (REQUIRED = must be given). A default may use {another param} (e.g. model). A field puts a
             value in as is with {param}, shell-quoted (one word) with {param:q}; on a closed recipe a value a task gives that cmd
             or inputs_cmd takes as is may not hold shell syntax.
  open       True = a task may carry params not listed here and set any field (the command recipe); otherwise a wrong param name
             is an error.
  override   fields (beyond schema.TASK_SETS: key, machines, res, device, out_gb, owner) a task's params may set on this recipe,
             e.g. ["vars", "inputs"]; an experiment table's fields and a smoke definition's vars count as params too. cmd and
             inputs_cmd (schema.OPEN_ONLY) cannot be listed: a recipe whose tasks bring their own command is open.

Domain-specific recipes live in each TASKQ_PLUGINS dir's recipes.py (exporting RECIPES, VERIFY and PICK; see the top of cfg.py)
and are merged on load. A recipe's (or step's) verify and pick name functions there:
  VERIFY     name -> function(spec, src, root): checks results fetched from an executor (under src) against the store (root);
             raises taskq_api.RelayError when they do not match
  PICK       name -> function(spec, root) -> [paths relative to the data dir]: the files of the task's input dirs to send; each dir
             stays one view; inputs no picked file falls under are sent whole
"""

from taskq_api import REQUIRED  # noqa: E402

RECIPES = {
    # everything comes from the task itself (use it directly, or copy it to write a new recipe)
    "command": dict(
        params=dict(key=REQUIRED, cmd=REQUIRED, env=REQUIRED, out=REQUIRED, done=REQUIRED),
        open=True,
        key="{key}", env="{env}", cmd="{cmd}", out="{out}", done="{done}",
    ),
}

import cfg  # noqa: E402

VERIFY = {}
PICK = {}

cfg.extend(globals(), "recipes")

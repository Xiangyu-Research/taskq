"""Training recipes: how one training run (or another task) runs, which env and data it needs, where results go, what counts as
done, and how to fetch them.
Scheduling follows only recipe fields and knows no specific model. Fields, defaults and descriptions are in queue/schema.py's
RECIPE_FIELDS (a recipe that omits a field takes the default); resolving is in queue/spec.py's resolve. Each recipe also has:
  params     params and defaults (REQUIRED = must be given). A default may use {another param} (e.g. model). A field puts a
             value in as is with {param}, shell-quoted (one word) with {param:q}. A task param named after a field sets that field;
             any other param name the recipe does not list is an error.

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
        key="{key}", env="{env}", cmd="{cmd}", out="{out}", done="{done}",
    ),
    # a workspace step (queue/ws.py params_for builds the params from the pipeline file)
    "ws": dict(
        params=dict(key=REQUIRED, ws=REQUIRED, step=REQUIRED, n=REQUIRED, cmd=REQUIRED, env=REQUIRED, out=REQUIRED, done=REQUIRED,
                    label=None, name=None, mounted=None),
        key="{key}", env="{env}", cmd="{cmd}", out="{out}", done="{done}", ws="{ws}", log=None,
    ),
}

import cfg  # noqa: E402

VERIFY = {}
PICK = {}

cfg.extend(globals(), "recipes")

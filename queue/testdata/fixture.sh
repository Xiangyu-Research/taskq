# Fixed config for core tests (same as fixture.py): after sourcing, TASKQ_PROJECT, TASKQ_CONFIG and TASKQ_PLUGINS point here, TASKQ_LOGIN at a file that does not exist, TASKQ_REPO at the repo holding this core, and noremote/ is before the real ssh on PATH
_fx=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export TASKQ_PROJECT=$_fx TASKQ_CONFIG=$_fx/config TASKQ_PLUGINS=$_fx/plugins TASKQ_LOGIN=$_fx/noremote/login.json
_core=$(dirname "$(dirname "$_fx")")
export TASKQ_REPO=${TASKQ_REPO:-${_core%/scripts/taskq}}
export TASKQ_FORMAT_ANY=${TASKQ_FORMAT_ANY:-1}  # state built by hand has no format stamp (same as fixture.use())
PATH=$(python3 "$_fx/fixture.py" path "$PATH") || exit 1  # put noremote/ before the real ssh and scp (same as fixture.use())
export PATH
unset _fx _core

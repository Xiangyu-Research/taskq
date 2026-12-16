#!/bin/bash
set -uo pipefail
HERE=$(cd -P "$(dirname "${BASH_SOURCE[0]}")" && pwd)  # real path: entered through code/current, stay pinned to the bundle it started with
eval "$(python3 "$HERE/proto.py" sh)"; [[ -n ${TQ_SAFE:-} ]] || { echo "cannot read $HERE/proto.py" >&2; exit 1; }
CORE=$(cd "$HERE/.." && pwd)
if [[ $CORE == */scripts/taskq && -f $CORE/VERSION && -f $CORE/../../.taskq.toml ]]; then
    unset TASKQ_REPO TASKQ_PROJECT TASKQ_CONFIG TASKQ_PLUGINS TASKQ_STANDALONE
fi
[[ -n ${TASKQ_REPO:-} || $CORE == */scripts/taskq ]] || eval "$(python3 "$CORE/queue/project.py" sh 2> /dev/null)"
if _act=$(python3 "$CORE/sites/mtab.py" worker-activate . 2> /dev/null); then  # worker_env; none: python3 from PATH, no GPU pad
    eval "$_act" || echo "$(date '+%F %T') !! activating the worker env failed: tasks still activate their own envs; the GPU pad most likely will not start"
fi
unset _act
TASKQ_DATA=$(python3 "$CORE/queue/cfg.py" data)  # executor data dir: data under the root (views, results, logs)
export TASKQ_DATA
source "$HERE/gpu_pad_start.sh"
exec python3 "$HERE/consume.py"

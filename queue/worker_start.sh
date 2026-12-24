#!/bin/bash
set -uo pipefail
# taskq-worker-preflight-v2
_pref=${1:-}
HERE=$(cd -P "$(dirname "${BASH_SOURCE[0]}")" && pwd)  # real path: entered through code/current, stay pinned to the bundle it started with
if [[ $_pref == --prepared ]]; then
    _python=${TASKQ_CHECKED_WORKER_PY:-}
    [[ $_python = /* && -x $_python ]] || exit 1
    unset TASKQ_CHECKED_WORKER_PY
    source "$HERE/gpu_pad_start.sh"
    exec "$_python" "$HERE/consume.py"
fi
# Keep the launcher's original environment, not the one layered onto the previous bundle.
_worker_env_keys=(PATH VIRTUAL_ENV VIRTUAL_ENV_PROMPT PYTHONHOME _OLD_VIRTUAL_PATH _OLD_VIRTUAL_PYTHONHOME CONDA_PREFIX CONDA_DEFAULT_ENV CONDA_SHLVL)
if [[ ${TASKQ_WORKER_ORIGIN:-} == 1 && -n ${TASKQ_WORKER_ORIGIN_PATH:-} && -n ${TASKQ_HANDOFF:-} ]]; then
    for _key in "${_worker_env_keys[@]}"; do
        _original=TASKQ_WORKER_ORIGIN_$_key
        if [[ -v $_original ]]; then export "$_key=${!_original}"; else unset "$_key"; fi
    done
else
    export TASKQ_WORKER_ORIGIN=1
    for _key in "${_worker_env_keys[@]}"; do
        _original=TASKQ_WORKER_ORIGIN_$_key
        if [[ -v $_key ]]; then export "$_original=${!_key}"; else unset "$_original"; fi
    done
fi
unset _worker_env_keys _key _original
eval "$(python3 "$HERE/proto.py" sh)"; [[ -n ${TQ_SAFE:-} ]] || { echo "cannot read $HERE/proto.py" >&2; exit 1; }
CORE=$(cd "$HERE/.." && pwd)
if [[ $CORE == */scripts/taskq && -f $CORE/VERSION && -f $CORE/../../.taskq.toml ]]; then
    unset TASKQ_REPO TASKQ_PROJECT TASKQ_CONFIG TASKQ_PLUGINS TASKQ_STANDALONE
fi
[[ -n ${TASKQ_REPO:-} || $CORE == */scripts/taskq ]] || eval "$(python3 "$CORE/queue/project.py" sh 2> /dev/null)"
_act=$(python3 "$CORE/sites/mtab.py" worker-activate . 2> /dev/null)
_act_rc=$?
if [[ $_act_rc == 0 ]]; then
    if ! eval "$_act"; then
        [[ $_pref != --probe ]] || exit 1
        echo "$(date '+%F %T') !! activating the worker env failed: tasks still activate their own envs; the GPU pad most likely will not start"
    fi
elif [[ $_pref == --probe && $_act_rc != "$TQ_EXIT_GONE" ]]; then
    exit 1
fi
unset _act _act_rc
TASKQ_DATA=$(python3 "$CORE/queue/cfg.py" data) || { [[ $_pref != --probe ]] || exit 1; }
export TASKQ_DATA
if [[ $_pref == --probe ]]; then
    [[ -n $TASKQ_DATA ]] && python3 "$CORE/sites/mtab.py" get . root >/dev/null 2>&1 || exit 1
    python3 "$HERE/consume.py" --selftest >&2 || exit 1
    # Import the same queue CLI, configuration and Python library versions used by the new worker.
    exec python3 - "$HERE" <<'PY2'
import json, os, subprocess, sys
sys.path.insert(0, sys.argv[1])
import taskq
fd, hand = os.environ.pop("TASKQ_PREFLIGHT_FD", None), os.environ.pop("TASKQ_HANDOFF_FD", None)
sender = os.environ.pop("TASKQ_HANDOFF_PID", "")
out = {"python": sys.executable, "env": dict(os.environ)}
if hand is not None:
    try:
        with os.fdopen(int(hand)) as f:
            r = subprocess.run([sys.executable, os.path.join(sys.argv[1], "consume.py"), "--dry-read", sender],
                               stdin=f, capture_output=True, text=True, timeout=10)
        out["handoff"] = json.loads(r.stdout) if r.returncode == 0 else {"error": "the dry read failed"}
    except (OSError, ValueError, subprocess.SubprocessError) as e:
        out["handoff"] = {"error": f"the dry read failed ({type(e).__name__})"}
if fd is not None:
    with os.fdopen(int(fd), "w") as private:
        json.dump(out, private)
print("worker preflight ready")
PY2
fi
source "$HERE/gpu_pad_start.sh"
exec python3 "$HERE/consume.py"

#!/bin/bash
set -euo pipefail
T=${TASKQ_HOME:-$HOME/.local/share/taskq}
: "${TASKQ_PROJECT:?set TASKQ_PROJECT (.env)}"
[[ -w $HOME ]] || { echo "$HOME is not writable by uid $(id -u): chown the home dir next to docker-compose.yml to HUB_UID:HUB_GID" >&2; exit 1; }
case ${1:-run} in
    run)
        if [[ ! -d $T/.git ]]; then
            mkdir -p "$(dirname "$T")"
            git clone -q "${TASKQ_ORIGIN:-git@github.com:Xiangyu-Research/taskq.git}" "$T"
        fi
        bash "$T/install.sh"
        if [[ ! -d $TASKQ_PROJECT/.git ]]; then
            : "${HUB_PROJECT_ORIGIN:?set HUB_PROJECT_ORIGIN (.env): $TASKQ_PROJECT is not cloned yet}"
            mkdir -p "$(dirname "$TASKQ_PROJECT")"
            git clone -q --recurse-submodules "$HUB_PROJECT_ORIGIN" "$TASKQ_PROJECT"
        fi
        if [[ -n ${HUB_IDLE:-} ]]; then exec sleep infinity; fi
        exec python3 "$T/bin/taskq" --project "$TASKQ_PROJECT" hub run ;;
    check)
        exec python3 "$T/bin/taskq" --project "$TASKQ_PROJECT" hub run --check ;;
    *)
        exec "$@" ;;
esac

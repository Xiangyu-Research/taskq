#!/bin/bash
set -euo pipefail
# docker exec starts a fresh process without PID 1's exported variables. The
# taskq command in this image also enters here so it resolves exactly the same project.
if [[ ${0##*/} != taskq ]]; then
    case ${1:-run} in run|check) ;; *) exec "$@" ;; esac
fi
T=${TASKQ_HOME:-$HOME/.taskq/core}
if [[ -z ${TASKQ_HOME:-} && ! -f $T/bin/taskq && -f $HOME/.local/share/taskq/bin/taskq ]]; then
    echo "Existing installation in ~/.local/share/taskq. Run taskq self layout --apply or set TASKQ_HOME to that directory." >&2
    exit 1
fi
has_project() { [[ -e $1/.git || -f $1/.taskq.toml ]]; }
if [[ -z ${TASKQ_PROJECT:-} && -n ${HUB_PROJECT_ORIGIN:-} ]]; then
    name=${HUB_PROJECT_ORIGIN%/}
    name=${name##*/}; name=${name##*:}; name=${name%.git}
    case $name in ''|.|..) echo "Cannot infer project name, set HUB_PROJECT in .env" >&2; exit 1 ;; esac
    TASKQ_PROJECT=$HOME/.taskq/projects/$name
    if ! has_project "$TASKQ_PROJECT" && has_project "$HOME/auto/$name"; then
        echo "Existing project in ~/auto/$name. Set HUB_PROJECT=$HOME/auto/$name or link it at $TASKQ_PROJECT." >&2
        exit 1
    fi
fi
mode=(--no-project)
if [[ -n ${TASKQ_PROJECT:-} ]]; then mode=(--project "$TASKQ_PROJECT"); fi
if [[ ${0##*/} == taskq ]]; then exec python3 "$T/bin/taskq" "${mode[@]}" "$@"; fi
[[ -w $HOME ]] || { echo "$HOME is not writable by uid $(id -u): chown the home dir next to docker-compose.yml to HUB_UID:HUB_GID" >&2; exit 1; }
if [[ ${1:-run} == check ]]; then
    exec python3 "$T/bin/taskq" "${mode[@]}" hub run --check
fi
if [[ ! -e $T/.git ]]; then
    mkdir -p "$(dirname "$T")"
    git clone -q "${TASKQ_ORIGIN:-git@github.com:Xiangyu-Research/taskq.git}" "$T"
    # A fresh clone needs its local links only. The Hub owns all subsequent updates.
    TASKQ_HOME=$T bash "$T/install.sh" --link-only
fi
[[ -x $T/bin/taskq ]] || { echo "Missing Hub launcher at $T/bin/taskq" >&2; exit 1; }
if [[ -n ${TASKQ_PROJECT:-} ]] && ! has_project "$TASKQ_PROJECT"; then
    : "${HUB_PROJECT_ORIGIN:?set HUB_PROJECT_ORIGIN (.env): $TASKQ_PROJECT is not cloned yet}"
    mkdir -p "$(dirname "$TASKQ_PROJECT")"
    git clone -q --recurse-submodules "$HUB_PROJECT_ORIGIN" "$TASKQ_PROJECT"
fi
if [[ -n ${HUB_IDLE:-} ]]; then exec sleep infinity; fi
exec python3 "$T/bin/taskq" "${mode[@]}" hub run

#!/bin/bash
# Write a machine's clock (sync/agent.py clock) and refresh its agent's crontab line; repeating is fine.
#   taskq site setup           this machine (bash queue/setup.sh)
#   taskq site setup <name>    from the hub: bring that machine's bundle up to date first (taskq site bundle; a machine without a
#                              root runs from its repo clone), so what is written there comes from this core and the current settings;
#                              then go there the way mtab.py via says and run setup.sh from that bundle
# The clock: on a machine with gpu_log, an @reboot entry starting monitor/gpu_log.sh; the cron setting's entries for this machine
# (cfg.py cron), each calling the entry setting in this machine's repo (cloned from the hub repo's origin when missing).
# Its agent runs the clock (crontab keeps only the agent's line); on the hub taskq hub run does.
set -euo pipefail
CORE=$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)
M="python3 $CORE/sites/mtab.py"
C="python3 $CORE/queue/cfg.py"
eval "$(python3 "$CORE/queue/proto.py" sh)"
PROG=${TASKQ_PROG:-setup.sh}
unset TASKQ_PROG
(( $# <= 1 )) && [[ ${1:-} != -* ]] || { echo "usage: $PROG [name]" >&2; exit 2; }
rc=0
[[ -z ${1:-} ]] || $M get "$1" label > /dev/null 2>&1 || rc=$?
(( rc != TQ_EXIT_GONE )) || { echo "$PROG: no $1 in the machine table" >&2; exit "$rc"; }
if [[ -n ${1:-} ]]; then
    how=$($M via "$1") || exit 1
    if [[ $how == here ]]; then
        export TASKQ_MACHINE=$1
        set --
    else
        core=$($M get "$1" core)
        [[ -n $core ]] || { echo "$1: no root or repo in the table (cannot tell where its scheduler code is)" >&2; exit 1; }
        if [[ -n $($M get "$1" code) ]]; then
            bundle=(python3 "$CORE/queue/relay.py" bundle)
            [[ -z ${TASKQ_TEST_SETUP_BUNDLE:-} ]] || read -ra bundle <<< "$TASKQ_TEST_SETUP_BUNDLE"
            out=$("${bundle[@]}" "$1") || { echo "$PROG: $1 not set up: its bundle could not be brought up to date (see above)" >&2; exit 1; }
            [[ $out == unchanged ]] || echo "$out"
        fi
        [[ $how == agent* ]] && to=(--machine "${how#agent }") || to=("${how#ssh }")
        exec "$CORE/sync/xssh" "${to[@]}" "TASKQ_MACHINE='$1' SETUP_GPU_LOG='$($M get "$1" gpu_log)' SETUP_ORIGIN='$(git -C "$($C repo)" remote get-url origin 2> /dev/null || true)' bash $core/queue/setup.sh"
    fi
fi
me=$($M whoami) || { echo "this machine ($(hostname -s)) is not in the machine table (machines.py)" >&2; exit 1; }
core=$($M get . core) H=$($M get . repo)
[[ -n $H ]] || H=$($C repo)
clock=()
if [[ -n ${SETUP_GPU_LOG-$($M get . gpu_log)} ]]; then
    if [[ -n $core && $CORE == "$(readlink -f "$core")" ]]; then gl="bash $(printf %q "$core/monitor/gpu_log.sh")"
    else gl="TASKQ_PROJECT=$(printf %q "$H") bash $(printf %q "$CORE/monitor/gpu_log.sh")"; fi
    clock+=("@reboot"$'\t'"TASKQ_MACHINE=$me $gl")
fi
entry=$($C get entry) mine=$($C cron "$me")
if [[ -n $entry && -n $mine ]]; then
    origin=${SETUP_ORIGIN-$(git -C "$($C repo)" remote get-url origin 2> /dev/null || true)}
    [[ -d $H/.git || -n $origin ]] || { echo "$me: $H is not cloned and the hub repo has no git origin to clone it from" >&2; exit 1; }
    [[ -d $H/.git ]] || git clone -q --recurse-submodules "$origin" "$H"
    while IFS=$'\t' read -r when sub; do
        [[ -n $when ]] && clock+=("$when"$'\t'"bash $H/$entry $sub")
    done <<< "$mine"
fi
printf '%s\n' "${clock[@]}" | python3 -c 'import json, sys; print(json.dumps([l.rstrip("\n").split("\t", 1) for l in sys.stdin if l.strip()]))' \
    | python3 "$CORE/sync/agent.py" clock "$me"
AG=${TASKQ_AGENT_HOME:-$HOME}/.local/share/taskq/agent.py hub=
[[ " $($M names hub) " == *" $me "* ]] && hub=1
if command -v crontab > /dev/null; then
    cur=$(crontab -l 2> /dev/null || true)
    new=$(printf '%s\n' "$cur" | { if [[ -n $hub ]]; then grep -v -- "# taskq-agent $me\$"; else cat; fi; } || true)
    [[ $new == "$cur" ]] || printf '%s\n' "$new" | crontab -
    if [[ -z $hub && -f $AG ]]; then
        python3 "$CORE/sync/agent.py" cron "$me" "$(command -v python3)" "$AG"
        python3 "$AG" ensure "$me" || echo "$me: the agent did not start" >&2
    fi
fi
if [[ -n $hub ]]; then echo "$me: the hub, its clock runs under taskq hub run"
elif [[ ! -f $AG ]]; then echo "$me: no agent installed, its clock does not run until taskq site agent install $me (on the hub)" >&2; fi
echo "$me clock:"
(( ${#clock[@]} )) && printf '  %s\n' "${clock[@]}" || echo "  (empty)"

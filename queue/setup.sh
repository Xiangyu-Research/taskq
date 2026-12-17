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
M=(python3 "$CORE/sites/mtab.py")
C=(python3 "$CORE/queue/cfg.py")
eval "$(python3 "$CORE/queue/proto.py" sh)"
PROG=${TASKQ_PROG:-setup.sh}
unset TASKQ_PROG
(( $# <= 1 )) && [[ ${1:-} != -* ]] || { echo "usage: $PROG [name]" >&2; exit 2; }
rc=0
[[ -z ${1:-} ]] || "${M[@]}" get "$1" label > /dev/null 2>&1 || rc=$?
(( rc != TQ_EXIT_GONE )) || { echo "$PROG: no $1 in the machine table" >&2; exit "$rc"; }
project=$("${C[@]}" project)
project_origin() {
    [[ -n $project && -e $project/.git ]] || return 0
    git -C "$project" remote get-url origin 2> /dev/null || true
}
if [[ -n ${1:-} ]]; then
    how=$("${M[@]}" via "$1") || exit 1
    if [[ $how == here ]]; then
        export TASKQ_MACHINE=$1
        set --
    else
        core=$("${M[@]}" get "$1" core)
        [[ -n $core ]] || { echo "$1: no root or repo in the table (cannot tell where its scheduler code is)" >&2; exit 1; }
        if [[ -n $("${M[@]}" get "$1" code) ]]; then
            bundle=(python3 "$CORE/queue/relay.py" bundle)
            [[ -z ${TASKQ_TEST_SETUP_BUNDLE:-} ]] || bundle=("$TASKQ_TEST_SETUP_BUNDLE")
            out=$("${bundle[@]}" "$1") || { echo "$PROG: $1 not set up: its bundle could not be brought up to date (see above)" >&2; exit 1; }
            [[ $out == unchanged ]] || echo "$out"
        fi
        [[ $how == agent* ]] && to=(--machine "${how#agent }") || to=("${how#ssh }")
        printf -v script %q "$core/queue/setup.sh"
        [[ $core != "~/"* ]] || script="~/${script#*/}"  # expand only the remote account home
        printf -v origin %q "$(project_origin)"
        exec "$CORE/sync/xssh" "${to[@]}" "TASKQ_MACHINE='$1' SETUP_GPU_LOG='$("${M[@]}" get "$1" gpu_log)' SETUP_ORIGIN=$origin bash $script"
    fi
fi
me=$("${M[@]}" whoami) || { echo "this machine ($(hostname -s)) is not in the machine table (machines.py)" >&2; exit 1; }
H='' entry='' mine=''
if [[ -n $project ]]; then
    core=$("${M[@]}" get . core) H=$("${M[@]}" get . repo)
    [[ -n $H ]] || H=$project
    entry=$("${C[@]}" get entry) mine=$("${C[@]}" cron "$me")
fi
clock=()
if [[ -n ${SETUP_GPU_LOG-$("${M[@]}" get . gpu_log)} ]]; then
    if [[ -z $H ]]; then
        gl="TASKQ_STANDALONE=1 bash $(printf %q "$CORE/monitor/gpu_log.sh")"
        [[ -z ${TASKQ_CONFIG:-} ]] || gl="TASKQ_CONFIG=$(printf %q "$TASKQ_CONFIG") $gl"
    elif [[ -n $core && $CORE == "$(readlink -f "$core")" ]]; then
        gl="bash $(printf %q "$core/monitor/gpu_log.sh")"
    else
        gl="TASKQ_PROJECT=$(printf %q "$H") bash $(printf %q "$CORE/monitor/gpu_log.sh")"
    fi
    clock+=("@reboot"$'\t'"TASKQ_MACHINE=$me $gl")
fi
if [[ -n $mine ]]; then
    [[ -n $entry ]] || { echo "$me: project cron needs an entry; existing clock left unchanged" >&2; exit 1; }
    if [[ ! -f $H/$entry || ! -r $H/$entry ]]; then
        [[ ! -e $H && ! -L $H ]] || { echo "$me: cannot read $H/$entry; repair the checkout first (clock left unchanged)" >&2; exit 1; }
        origin=${SETUP_ORIGIN-$(project_origin)}
        [[ -n $origin ]] || { echo "$me: $H is not cloned and the hub repo has no git origin to clone it from" >&2; exit 1; }
        parent=$(dirname "$H")
        mkdir -p "$parent"
        work=$(mktemp -d "$parent/.taskq-project.XXXXXXXX")
        trap 'rm -rf -- "${work:?}"' EXIT
        git clone -q --recurse-submodules "$origin" "$work/repo"
        python3 - "$parent" "$work/repo" "$H" "$entry" <<'PUBLISH_PROJECT'
import fcntl, os, sys
parent, staged, dest, entry = sys.argv[1:]
def good(root):
    path = os.path.join(root, entry)
    return os.path.isfile(path) and os.access(path, os.R_OK)
if not good(staged):
    sys.exit("setup.sh: cloned project is missing its entry; existing clock left unchanged")
fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
fcntl.flock(fd, fcntl.LOCK_EX)
if not os.path.lexists(dest):
    os.rename(staged, dest)
elif not good(dest):
    sys.exit("setup.sh: project destination changed while cloning; existing clock left unchanged")
PUBLISH_PROJECT
    fi
    while IFS=$'\t' read -r when sub; do
        [[ -n $when ]] && clock+=("$when"$'\t'"bash $(printf %q "$H/$entry") $sub")
    done <<< "$mine"
fi
AG=$(python3 "$CORE/sync/agent.py" path)
hubs=$("${M[@]}" names hub)
hub=
[[ " $hubs " == *" $me "* ]] && hub=1
printf '%s\n' "${clock[@]}" | python3 -c 'import json, sys; print(json.dumps([l.rstrip("\n").split("\t", 1) for l in sys.stdin if l.strip()]))' \
    | python3 "$CORE/sync/agent.py" clock "$me"
rc=0
if [[ -z $hub && -f $AG ]]; then
    if ! command -v crontab > /dev/null; then
        echo "$me: clock saved; crontab is unavailable, so agent restart on this host is not configured" >&2
        rc=1
    elif ! python3 "$CORE/sync/agent.py" cron "$me" "$(command -v python3)"; then
        echo "$me: clock saved, but the agent's crontab entry could not be updated; retry setup" >&2
        rc=1
    fi
    if ! python3 "$AG" ensure "$me"; then
        echo "$me: clock saved, but the agent did not start; retry setup" >&2
        rc=1
    fi
fi
if [[ -n $hub ]]; then echo "$me: the hub, its clock runs under taskq hub run"
elif [[ ! -f $AG ]]; then echo "$me: no agent installed, its clock does not run until taskq site agent install $me (on the hub)" >&2; fi
echo "$me clock:"
(( ${#clock[@]} )) && printf '  %s\n' "${clock[@]}" || echo "  (empty)"
exit "$rc"

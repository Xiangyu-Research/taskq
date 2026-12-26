#!/bin/bash
# Run one frozen step in the executor copy.
#   run_task.sh --spec <JSON>
#   run_task.sh --stdin           the worker passes the frozen task (the same JSON object) on stdin
#                                 to keep task arguments out of process listings.
# From the task spec (queue/spec.py): activate the env (machine table machines.py's envs), set env vars,
# run the command at the repo root (a workspace step: in its copy, TASK_OUT). Command output goes to the part log <data dir>/logs/tasks/<key>__<job>_part<part>.log (part number
# TASK_PART); the first line records job, machine, task and code version (read by taskq log and the user's ledger). Job = TASK_JOBTAG,
# which the worker sets (the job id in Slurm, "worker id-time" for a resident worker); without it this script does not start.
# The command runs once: the worker checks the GPU before claiming and handles a failure.
# Exit codes (README.md's "conventions"): 0 done; 3 command exited normally but training did not finish; 2 bad spec or env; 1 training
# failed (the command's exit code is in the part log); 4 missing inputs (not all files in inputs, did not start); 5 disk unreadable,
# cannot tell whether training finished (spec.py done exits 5); >=128 stopped by a signal (SIGTERM to itself is 143, the training
# command's kill propagates as is).
# A spec or env problem (exit 2) also writes the reason to the part log (key from the worker's TASK_KEY or the arguments).
# Stop the task with SIGTERM: stop training first (force after 8 seconds) and then exit; next time it resumes from the checkpoint.
# Training never outlives its task: whatever the command leaves in its session when it exits is stopped too, and a watcher stops
# the training once the worker that started this script is gone (killed) or this script was killed.
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SPEC_JSON=  # this task's frozen spec (a JSON object): spec.py gets it on stdin, never on its command line
if [[ ${1:-} == --stdin ]]; then IFS= read -r -d '' SPEC_JSON; exec < /dev/null; fi  # read first; nothing after reads this stdin
LAUNCH_CLAIM=
if [[ -n ${TASKQ_LAUNCH_FD:-} ]]; then
    [[ ${TASKQ_SESSION_FD:-} =~ ^[0-9]+$ ]] || exit 5
    IFS= read -r -d '' LAUNCH_CLAIM <&"$TASKQ_LAUNCH_FD"
    exec {TASKQ_LAUNCH_FD}<&-
    unset TASKQ_LAUNCH_FD
    [[ -n $LAUNCH_CLAIM ]] || LAUNCH_CLAIM='{}'  # an empty permit must fail closed
fi
eval "$(python3 "$HERE/proto.py" sh)"; [[ -n ${TQ_SAFE:-} ]] || { echo "cannot read $HERE/proto.py" >&2; exit 2; }  # shared names and exit codes TQ_*
CORE=$(cd "$HERE/.." && pwd)  # scheduler core root; the user's repo root REPO (TASKQ_REPO, else like cfg.py)
if [[ $CORE == */scripts/taskq && -f $CORE/VERSION && -f $CORE/../../.taskq.toml ]]; then
    unset TASKQ_REPO TASKQ_PROJECT TASKQ_CONFIG TASKQ_PLUGINS TASKQ_STANDALONE
fi
if [[ -n ${TASKQ_REPO:-} ]]; then REPO=$TASKQ_REPO; elif [[ $CORE == */scripts/taskq ]]; then REPO=${CORE%/scripts/taskq}; else eval "$(python3 "$CORE/queue/project.py" sh 2> /dev/null)"; REPO=${TASKQ_REPO:-$CORE}; fi
{ [[ ${1:-} == --stdin && $# == 1 ]] || [[ ${1:-} == --spec && $# == 2 ]]; } || { echo "usage: run_task.sh --spec <JSON> | --stdin (the JSON on stdin)" >&2; exit "$TQ_EXIT_RUN_BAD"; }
[[ $1 == --stdin ]] || SPEC_JSON=$2
DATA=$(python3 "$CORE/queue/cfg.py" data)
[[ -n $DATA ]] || { echo "no data dir here (not the store, and not running under an executor root); export TASKQ_DATA=<data dir>" >&2; exit "$TQ_EXIT_RUN_BAD"; }
export TASKQ_DATA=$DATA
ts() { date '+%F %T'; }
[[ -n ${TASK_JOBTAG:-} ]] || { echo "TASK_JOBTAG is not set: the worker sets it (by hand: TASK_JOBTAG=<name> run_task.sh ...)" >&2; exit "$TQ_EXIT_RUN_BAD"; }
JOBTAG=$TASK_JOBTAG
PART=${TASK_PART:-1}
COMMIT=$(basename "$(readlink -f "$REPO")")
launch_id=
spec_py() { python3 "$HERE/spec.py" "$1" --stdin <<< "$SPEC_JSON"; }  # spec.py shell / done with this task's spec
early() {  # stop before training: write the reason to stderr and this task's part log
    echo "$1" >&2
    local k=${TASK_KEY:-}
    [[ -n $k ]] || k=$(python3 -c 'import json, sys
a = json.loads(sys.stdin.read())
print(a.get("key", ""))' <<< "$SPEC_JSON" 2> /dev/null)
    [[ -n $k ]] || return 0
    mkdir -p "$DATA/$TQ_TASK_LOGS" 2> /dev/null
    local log="$DATA/$TQ_TASK_LOGS/${TASK_SAFE:-${k//\//$TQ_SAFE}}$TQ_SAFE${JOBTAG}_$TQ_LOG_PART${PART}.log"
    { [[ ! -s $log ]] || printf '\n'
      printf "$TQ_LOG_HEAD_FMT\n" "${JOBTAG}_${PART}" "$(hostname -s)" "$k" "$PART" "${TASK_ENV:-unknown}" "$COMMIT" "$(ts)"
      printf "$(ts) $TQ_LOG_NOT_STARTED_FMT\n" "$1"; } 2> /dev/null >> "$log"
}
# Keep diagnostics out of eval, even if Python prints warnings on success.
shell_errors() { local last; last=$(tail -n 1); [[ $last != spec.py:* ]] || early "bad task spec: $last"; }
SH=$(spec_py shell 2> >(shell_errors)) || exit "$TQ_EXIT_RUN_BAD"
eval "$SH"
marker() {  # Only a clean "not done" may allow a launch. A Python crash can also exit 1.
    local msg rc
    msg=$(spec_py "$1" 2>&1); rc=$?
    if [[ -n $msg ]]; then
        echo "$msg" >&2
        (( rc == TQ_EXIT_DONE_NO )) && return "$TQ_EXIT_DONE_UNREADABLE"
    fi
    return "$rc"
}
marker done; rc=$?
(( rc == TQ_EXIT_DONE_YES )) && { echo "$(ts) already done: $TASK_KEY"; exit "$TQ_EXIT_RUN_DONE"; }
(( rc == TQ_EXIT_DONE_BAD )) && { early "bad task spec during completion check"; exit "$TQ_EXIT_RUN_BAD"; }
(( rc == TQ_EXIT_DONE_NO )) || { early "disk unreadable, cannot tell whether training finished"; exit "$TQ_EXIT_RUN_UNREADABLE"; }
pinned_activation() { python3 "$CORE/sites/mtab.py" pinned-activate "$TASK_ENV" "$TASK_ENV_PINS"; }
ACT=
if [[ -n ${TASK_ENV_PINS:-} ]]; then
    ACT=$(pinned_activation) || { early "the task's pinned environment is not ready"; exit "$TQ_EXIT_RUN_UNREADABLE"; }
elif [[ -n $TASK_ENV ]]; then
    ACT=$(python3 "$CORE/sites/mtab.py" activate "$TASK_ENV") || { early "this machine has no env $TASK_ENV (machine table machines.py)"; exit "$TQ_EXIT_RUN_BAD"; }
fi
mkdir -p "$DATA/$TQ_TASK_LOGS" || exit "$TQ_EXIT_RUN_UNREADABLE"
RUN_DIR=$REPO
[[ ${TASK_WS:-0} == 1 ]] && RUN_DIR=$TASK_OUT
LOG=$DATA/$TQ_TASK_LOGS/${TASK_SAFE}$TQ_SAFE${JOBTAG}_$TQ_LOG_PART${PART}.log
STOP_WAIT=${RUN_TASK_STOP_WAIT:-8} # tests only

kill_tree() { local c s=${2:-TERM}; for c in $(pgrep -P "$1"); do kill_tree "$c" "$s"; done; kill -"$s" "$1" 2> /dev/null; }
session_gone() {  # Only a complete scan of this session can confirm all writers have exited.
    python3 -c 'import sys
sys.path.insert(0, sys.argv[1])
import common
sys.exit({False: 0, True: 3, None: 2}[common.session_state(int(sys.argv[2]))])' "$HERE" "$1"
}
stop_session() {  # $1 training pid (leader of its own session and group): SIGTERM the group and the session (with $2=tree also the
    # process tree, only while the leader is not reaped yet: its pid cannot be reused), SIGKILL after STOP_WAIT seconds (checkpoints
    # are written atomically); return once nothing is left
    local sid=$1 tree=${2:-} _
    [[ $sid =~ ^[0-9]+$ ]] && (( sid > 1 )) || return 0  # kill -- -1 would signal every process of the account
    kill -TERM -- -"$sid" 2> /dev/null; pkill -TERM -s "$sid" 2> /dev/null; [[ -n $tree ]] && kill_tree "$sid"
    for _ in $(seq "$STOP_WAIT"); do session_gone "$sid" && return 0; sleep 1; done
    echo "$(ts) training did not stop within $STOP_WAIT seconds, forcing" | tee -a "$LOG"
    kill -KILL -- -"$sid" 2> /dev/null; pkill -KILL -s "$sid" 2> /dev/null; [[ -n $tree ]] && kill_tree "$sid" KILL
    for _ in 1 2 3; do session_gone "$sid" && return 0; sleep 1; done
    echo "$(ts) cannot confirm training session ended after the force kill" | tee -a "$LOG"
    return 1
}
BOSS=$PPID  # the worker that started this script (same pid across a code switch: the switch and worker_start.sh exec in place)
BOSS_POLL=${RUN_TASK_BOSS_POLL:-5} # tests only
ppid_of() { local s; s=$(< "/proc/$1/stat") || return 1; s=${s##*) }; set -- $s; echo "$2"; }  # fields after "(name) ": state ppid ...
watch_boss() {  # $1 training pid. Every BOSS_POLL seconds: this script gone (killed with SIGKILL) -> stop the training session from
    # here; this script has another parent (the worker was killed) -> stop signal to this script (on_term stops the training)
    local sid=$1 me=$BASHPID  # this watcher (inside $(...) BASHPID is that subshell)
    while sleep "$BOSS_POLL"; do
        if [[ $(ppid_of "$me" 2> /dev/null) != "$$" ]]; then
            echo "$(ts) run_task.sh is gone, stopping its training" >> "$LOG"
            stop_session "$sid"; return
        fi
        if [[ $(ppid_of $$ 2> /dev/null) != "$BOSS" ]]; then
            echo "$(ts) the worker that started this task is gone, stopping" >> "$LOG"
            kill -TERM $$; return
        fi
    done
}
# the training process (session and group leader) and whether it is not reaped yet; the watcher's pid. Own names: bash scoping is
# dynamic, so a trap firing inside a function sees that function's locals
train_pid= train_up= WPID=
append_record() { printf '\n%s\n' "$1" >> "$LOG"; }
not_started() {
    local note
    note=$(printf "%s $TQ_LOG_NOT_STARTED_FMT" "$(ts)" "$1")
    append_record "$note"
    printf '%s\n' "$note"
}
command_ended() {
    local note
    note=$(printf "%s $TQ_LOG_ENDED_FMT" "$(ts)" "$1" "$2")
    append_record "$note"
    printf '%s\n' "$note"
}
finish_run() {
    if [[ -z $launch_id ]]; then marker done; return; fi
    python3 "$HERE/taskq.py" finish-run "$1" -- "$TASK_KEY" <<< "[$LAUNCH_CLAIM,\"$launch_id\"]" || return "$TQ_EXIT_DONE_UNREADABLE"
    [[ $1 == success ]] && return "$TQ_EXIT_DONE_YES"
    return "$TQ_EXIT_DONE_NO"
}
on_term() {  # stop the training (whole session, forced after STOP_WAIT seconds), exit once it is gone
    trap '' TERM INT
    [[ -n $WPID ]] && kill "$WPID" 2> /dev/null
    if [[ $train_pid =~ ^[0-9]+$ ]] && (( train_pid > 1 )); then
        echo "$(ts) got stop signal, stopping training"
        if ! stop_session "$train_pid" ${train_up:+tree}; then
            command_ended "$TQ_EXIT_RUN_TERM" "cannot confirm training session ended"
            exit "$TQ_EXIT_RUN_UNREADABLE"
        fi
        [[ -z $launch_id ]] || finish_run failed
    fi
    command_ended "$TQ_EXIT_RUN_TERM" "stopped by the worker"
    exit "$TQ_EXIT_RUN_TERM"
}
trap on_term TERM INT
export CUDA_DEVICE_ORDER=PCI_BUS_ID

printf "$TQ_LOG_HEAD_FMT\n" "${JOBTAG}_${PART}" "$(hostname -s)" "$TASK_KEY" "$PART" "$TASK_ENV" "$COMMIT" "$(ts)" >> "$LOG"
echo "$(ts) start: $TASK_KEY (env $TASK_ENV, log $LOG)"
trap '[[ -n $WPID ]] && kill "$WPID" 2> /dev/null' EXIT
if [[ -n ${TASK_ENV_PINS:-} ]] && ! ACT=$(pinned_activation); then
    not_started "the verified environment changed before launch; waiting for the pinned version"
    exit "$TQ_EXIT_RUN_UNREADABLE"
fi
if [[ -n $LAUNCH_CLAIM ]]; then
    msg=$(python3 "$HERE/taskq.py" launch-check -- "$TASK_KEY" <<< "[$LAUNCH_CLAIM,$SPEC_JSON]" 2>> "$LOG"); rc=$?
else
    msg=$(spec_py inputs); rc=$?
fi
(( rc == TQ_EXIT_RUN_MISSING )) && { not_started "$msg"; exit "$rc"; }
(( rc == 0 )) || { not_started "the queue did not confirm this task can still start"; exit "$TQ_EXIT_RUN_UNREADABLE"; }
launch_id=$msg
# Activate and publish the session before applying task variables. Keep launcher
# parameters in positional arguments so a task's TASK_CMD or ACT cannot replace them.
( unset LAUNCH_CLAIM launch_id msg
  eval "$ACT" && cd "$RUN_DIR" || exit 1
  export -f task_env
  # Publish the actual session id before running user code. A dead wrapper can no
  # longer hide its already orphaned training between worker polls.
  exec setsid -w bash -c '
    if [[ -n ${TASKQ_SESSION_FD:-} ]]; then
        tq_st=$(< /proc/$$/stat) && read -ra tq_st <<< "${tq_st##*) }" || exit 1
        [[ ${tq_st[3]:-} == "$$" && ${tq_st[19]:-} =~ ^[1-9][0-9]*$ ]] || exit 1
        printf "%s %s\n" "$$" "${tq_st[19]}" >&"$TASKQ_SESSION_FD" || exit 1
        exec {TASKQ_SESSION_FD}>&-
        unset TASKQ_SESSION_FD tq_st
    fi
    task_env || exit 1
    unset -f task_env
    export TASKQ_LIB=$2 TASKQ_PROGRESS=$3 TASKQ_TASK=$4 PATH="$5:$PATH"
    exec "$6" -c "$1"
  ' bash "$TASK_CMD" "$HERE" "$TASK_OUT/$TQ_PROGRESS_FILE" "$TASK_KEY" "$CORE/bin" "$BASH"
) >> "$LOG" 2>&1 < /dev/null &
train_pid=$! train_up=1
if [[ -n ${TASKQ_SESSION_FD:-} ]]; then
    exec {TASKQ_SESSION_FD}>&-
    unset TASKQ_SESSION_FD
fi
watch_boss "$train_pid" > /dev/null 2>&1 < /dev/null & WPID=$!
wait "$train_pid"; rc=$?; train_up=
kill "$WPID" 2> /dev/null; WPID=
session_gone "$train_pid"; state=$?
if (( state == 3 )); then  # background children would keep the GPU and keep writing into out
    echo "$(ts) the command exited but left processes in its session, stopping them" | tee -a "$LOG"
    stop_session "$train_pid"; state=$?
fi
train_pid=
if (( state != 0 )); then
    command_ended "$rc" "cannot confirm training session ended"
    exit "$TQ_EXIT_RUN_UNREADABLE"
fi
if (( rc == 0 )); then finish_run success; else finish_run failed; fi
drc=$?
if (( drc == TQ_EXIT_DONE_YES )); then
    append_record "$TQ_DONE_LINE $(ts)"; echo "$(ts) done: $TASK_KEY"; exit "$TQ_EXIT_RUN_DONE"
elif (( drc != TQ_EXIT_DONE_NO )); then
    command_ended "$rc" "$TQ_LOG_UNREADABLE, cannot tell whether training finished"; exit "$TQ_EXIT_RUN_UNREADABLE"
fi
command_ended "$rc" "not done"
(( rc == 0 )) && exit "$TQ_EXIT_RUN_NOT_DONE"
exit $(( rc >= 128 ? rc : TQ_EXIT_RUN_FAILED ))

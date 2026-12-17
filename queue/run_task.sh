#!/bin/bash
# Run one training task: started by an executor's worker (consume.py) on every machine.
#   run_task.sh <recipe> k=v...   (e.g. run_task.sh command key=demo/a 'cmd=python3 train.py' env=<env> out=demo/a done=DONE)
#   run_task.sh --spec <JSON>     run a resolved spec (sent to an executor queue by the hub, the format spec.py resolve makes)
#   run_task.sh --stdin           either form's arguments as one JSON list on stdin (["--spec", "<JSON>"] or ["<recipe>", "k=v", ...]):
#                                 the worker starts it so, as the spec (tokens in vars) must not appear on a command line, which every
#                                 user of the node can read; this script hands them to spec.py on stdin too
# From the task spec (queue/spec.py, recipes in queue/recipes.py): activate the env (machine table machines.py's envs), set env vars,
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
ARGS_JSON=  # this task's arguments as a JSON list: spec.py gets them on stdin, never on its command line
if [[ ${1:-} == --stdin ]]; then IFS= read -r -d '' ARGS_JSON; exec < /dev/null; fi  # read first; nothing after reads this stdin
LAUNCH_CLAIM=
if [[ -n ${TASKQ_LAUNCH_FD:-} ]]; then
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
(( $# >= 1 )) && [[ $1 != --stdin || $# == 1 ]] || { echo "usage: run_task.sh <recipe> k=v... | --spec <JSON> | --stdin (the arguments as a JSON list on stdin)" >&2; exit "$TQ_EXIT_RUN_BAD"; }
[[ $1 == --stdin ]] || ARGS_JSON=$(printf '%s\0' "$@" | python3 -c 'import json, sys; print(json.dumps(sys.stdin.read().split("\0")[:-1]))')
DATA=$(python3 "$CORE/queue/cfg.py" data)
[[ -n $DATA ]] || { echo "no data dir here (not the store, and not running under an executor root); export TASKQ_DATA=<data dir>" >&2; exit "$TQ_EXIT_RUN_BAD"; }
export TASKQ_DATA=$DATA
ts() { date '+%F %T'; }
[[ -n ${TASK_JOBTAG:-} ]] || { echo "TASK_JOBTAG is not set: the worker sets it (by hand: TASK_JOBTAG=<name> run_task.sh ...)" >&2; exit "$TQ_EXIT_RUN_BAD"; }
JOBTAG=$TASK_JOBTAG
PART=${TASK_PART:-1}
COMMIT=$(basename "$(readlink -f "$REPO")")
spec_py() { python3 "$HERE/spec.py" "$1" --stdin <<< "$ARGS_JSON"; }  # spec.py shell / done with this task's arguments
early() {  # stop before training: write the reason to stderr and this task's part log
    echo "$1" >&2
    local k=${TASK_KEY:-}
    [[ -n $k ]] || k=$(python3 -c 'import json, sys
a = json.loads(sys.stdin.read())
print(json.loads(a[1]).get("key") or "" if a[0] == "--spec" else next((x[4:] for x in a[1:] if x.startswith("key=")), ""))' <<< "$ARGS_JSON" 2> /dev/null)
    [[ -n $k ]] || return 0
    mkdir -p "$DATA/$TQ_TASK_LOGS" 2> /dev/null
    local log="$DATA/$TQ_TASK_LOGS/${TASK_SAFE:-${k//\//$TQ_SAFE}}$TQ_SAFE${JOBTAG}_$TQ_LOG_PART${PART}.log"
    { [[ ! -s $log ]] || printf '\n'
      printf "$TQ_LOG_HEAD_FMT\n" "${JOBTAG}_${PART}" "$(hostname -s)" "$k" "$PART" "${TASK_ENV:-unknown}" "$COMMIT" "$(ts)"
      printf "$(ts) $TQ_LOG_NOT_STARTED_FMT\n" "$1"; } 2> /dev/null >> "$log"
}
if ! SH=$(spec_py shell 2> /dev/null); then
    early "bad task spec: $(spec_py shell 2>&1 > /dev/null | tail -n 1)"; exit "$TQ_EXIT_RUN_BAD"
fi
eval "$SH"
done_() { spec_py done; }
done_; rc=$?
(( rc == TQ_EXIT_DONE_YES )) && { echo "$(ts) already done: $TASK_KEY"; exit "$TQ_EXIT_RUN_DONE"; }
(( rc == TQ_EXIT_DONE_UNREADABLE )) && { early "disk unreadable, cannot tell whether training finished"; exit "$TQ_EXIT_RUN_UNREADABLE"; }
pinned_activation() { python3 "$CORE/sites/mtab.py" pinned-activate "$TASK_ENV" "$TASK_ENV_PINS"; }
ACT=
if [[ -n ${TASK_ENV_PINS:-} ]]; then
    ACT=$(pinned_activation) || { early "the task's pinned environment is not ready"; exit "$TQ_EXIT_RUN_UNREADABLE"; }
elif [[ -n $TASK_ENV ]]; then
    ACT=$(python3 "$CORE/sites/mtab.py" activate "$TASK_ENV") || { early "this machine has no env $TASK_ENV (machine table machines.py)"; exit "$TQ_EXIT_RUN_BAD"; }
fi
mkdir -p "$DATA/$TQ_TASK_LOGS" "$TASK_OUT"
RUN_DIR=$REPO
[[ ${TASK_WS:-0} == 1 ]] && RUN_DIR=$TASK_OUT
LOG=$DATA/$TQ_TASK_LOGS/${TASK_SAFE}$TQ_SAFE${JOBTAG}_$TQ_LOG_PART${PART}.log
STOP_WAIT=${RUN_TASK_STOP_WAIT:-8} # tests only

kill_tree() { local c s=${2:-TERM}; for c in $(pgrep -P "$1"); do kill_tree "$c" "$s"; done; kill -"$s" "$1" 2> /dev/null; }
left() { ps -o stat= -s "$1" 2> /dev/null | grep -q '^[^Z]'; }  # a live process left in training session $1 (zombies do not count)
stop_session() {  # $1 training pid (leader of its own session and group): SIGTERM the group and the session (with $2=tree also the
    # process tree, only while the leader is not reaped yet: its pid cannot be reused), SIGKILL after STOP_WAIT seconds (checkpoints
    # are written atomically); return once nothing is left
    local sid=$1 tree=${2:-} _
    [[ $sid =~ ^[0-9]+$ ]] && (( sid > 1 )) || return 0  # kill -- -1 would signal every process of the account
    kill -TERM -- -"$sid" 2> /dev/null; pkill -TERM -s "$sid" 2> /dev/null; [[ -n $tree ]] && kill_tree "$sid"
    for _ in $(seq "$STOP_WAIT"); do left "$sid" || return 0; sleep 1; done
    echo "$(ts) training did not stop within $STOP_WAIT seconds, forcing" | tee -a "$LOG"
    kill -KILL -- -"$sid" 2> /dev/null; pkill -KILL -s "$sid" 2> /dev/null; [[ -n $tree ]] && kill_tree "$sid" KILL
    for _ in 1 2 3; do left "$sid" || return 0; sleep 1; done
    echo "$(ts) training process still there after the force kill (likely stuck in I/O)" | tee -a "$LOG"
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
on_term() {  # stop the training (whole session, forced after STOP_WAIT seconds), exit once it is gone
    [[ -n $WPID ]] && kill "$WPID" 2> /dev/null
    if [[ $train_pid =~ ^[0-9]+$ ]] && (( train_pid > 1 )); then
        echo "$(ts) got stop signal, stopping training"
        stop_session "$train_pid" ${train_up:+tree}
    fi
    command_ended "$TQ_EXIT_RUN_TERM" "stopped by the worker"
    exit "$TQ_EXIT_RUN_TERM"
}
trap on_term TERM INT
export CUDA_DEVICE_ORDER=PCI_BUS_ID

printf "$TQ_LOG_HEAD_FMT\n" "${JOBTAG}_${PART}" "$(hostname -s)" "$TASK_KEY" "$PART" "$TASK_ENV" "$COMMIT" "$(ts)" >> "$LOG"
echo "$(ts) start: $TASK_KEY (env $TASK_ENV, log $LOG)"
# Inputs (the spec's inputs): check they are all there before starting, exit 4 when not; with a node-local staging dir (TASKQ_STAGE_ROOT,
# from the consumer's slurm plugin) and the task's res.local_inputs, build a private view there and copy in the background
# (queue/inputs.py). The command reads inputs from TASK_INPUTS_ROOT (same relative paths as the data dir)
TASK_INPUTS_ROOT=$DATA CPID=
if [[ -n ${TASK_INPUT_MANIFEST:-} ]] || (( ${#TASK_INPUTS[@]} )); then
    LROOT=
    [[ ${TASK_LOCAL:-0} == 1 && -n ${TASKQ_STAGE_ROOT:-} ]] && LROOT=$TASKQ_STAGE_ROOT
    if [[ -n ${TASK_INPUT_MANIFEST:-} ]]; then
        V=$(python3 "$HERE/inputs.py" prepare-manifest "$DATA" "$TASK_SAFE" "$LROOT" "$TASK_INPUT_MANIFEST" 2>> "$LOG"); rc=$?
    else
        # Older placements may lack dynamic members. A partial private view would hide files already staged.
        [[ ${TASK_DYNAMIC_INPUTS:-0} == 1 ]] && LROOT=
        V=$(python3 "$HERE/inputs.py" prepare "$DATA" "$TASK_SAFE" "$LROOT" "${TASK_INPUTS[@]}" 2>> "$LOG"); rc=$?
    fi
    if (( rc == TQ_EXIT_RUN_MISSING )); then
        not_started "$(tail -n 1 "$LOG")"
        exit "$TQ_EXIT_RUN_MISSING"
    elif (( rc == 0 )) && [[ -n $V && -d $V ]]; then
        TASK_INPUTS_ROOT=$V
        if [[ $V != "$DATA" ]]; then
            ( [[ -z ${TASKQ_SESSION_FD:-} ]] || exec {TASKQ_SESSION_FD}>&-
              exec python3 "$HERE/inputs.py" copy "$LROOT" "$TASK_SAFE" ) >> "$LOG" 2>&1 &
            CPID=$!
            echo "$(ts) inputs read from $V (copying to local disk in the background)" | tee -a "$LOG"
        fi
    else
        not_started "could not verify inputs (checker exit $rc); can retry"
        exit "$TQ_EXIT_RUN_UNREADABLE"
    fi
fi
export TASK_INPUTS_ROOT
trap '[[ -n $CPID ]] && kill "$CPID" 2> /dev/null; [[ -n $WPID ]] && kill "$WPID" 2> /dev/null' EXIT
if [[ -n $LAUNCH_CLAIM ]] && ! python3 "$HERE/taskq.py" launch-check -- "$TASK_KEY" <<< "$LAUNCH_CLAIM" >> "$LOG" 2>&1; then
    not_started "the queue did not confirm this task can still start"
    exit "$TQ_EXIT_RUN_UNREADABLE"
fi
unset LAUNCH_CLAIM
if [[ -n ${TASK_ENV_PINS:-} ]] && ! ACT=$(pinned_activation); then
    not_started "the verified environment changed while preparing inputs; waiting for the pinned version"
    exit "$TQ_EXIT_RUN_UNREADABLE"
fi
# own process group so a stop takes the whole group; the task's command gets its vars and task_vars (task_env, only in this subshell), the core's library (TASKQ_LIB), commands (bin/ first on PATH), its progress file (TASKQ_PROGRESS) and its key (TASKQ_TASK)
( task_env; eval "$ACT" && cd "$RUN_DIR" || exit 1
  export TASKQ_LIB=$HERE TASKQ_PROGRESS="$TASK_OUT/$TQ_PROGRESS_FILE" TASKQ_TASK="$TASK_KEY" PATH="$CORE/bin:$PATH"
  # Publish the actual session id before running user code. A dead wrapper can no
  # longer hide its already orphaned training between worker polls.
  exec setsid -w bash -c '
    if [[ -n ${TASKQ_SESSION_FD:-} ]]; then
        printf "%s\n" "$$" >&"$TASKQ_SESSION_FD" || exit 1
        exec {TASKQ_SESSION_FD}>&-
        unset TASKQ_SESSION_FD
    fi
    exec bash -c "$1"
  ' bash "$TASK_CMD"
) >> "$LOG" 2>&1 < /dev/null &
train_pid=$! train_up=1
if [[ -n ${TASKQ_SESSION_FD:-} ]]; then
    exec {TASKQ_SESSION_FD}>&-
    unset TASKQ_SESSION_FD
fi
watch_boss "$train_pid" > /dev/null 2>&1 < /dev/null & WPID=$!
wait "$train_pid"; rc=$?; train_up=
kill "$WPID" 2> /dev/null; WPID=
if left "$train_pid"; then  # background children would keep the GPU and keep writing into out
    echo "$(ts) the command exited but left processes in its session, stopping them" | tee -a "$LOG"
    stop_session "$train_pid"
fi
train_pid=
done_; drc=$?
if (( drc == TQ_EXIT_DONE_YES )); then
    append_record "$TQ_DONE_LINE $(ts)"; echo "$(ts) done: $TASK_KEY"; exit "$TQ_EXIT_RUN_DONE"
elif (( drc == TQ_EXIT_DONE_UNREADABLE )); then
    command_ended "$rc" "$TQ_LOG_UNREADABLE, cannot tell whether training finished"; exit "$TQ_EXIT_RUN_UNREADABLE"
fi
command_ended "$rc" "not done"
(( rc == 0 )) && exit "$TQ_EXIT_RUN_NOT_DONE"
exit $(( rc >= 128 ? rc : TQ_EXIT_RUN_FAILED ))

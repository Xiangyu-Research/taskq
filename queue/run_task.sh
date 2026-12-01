#!/bin/bash
# Run one training task: shared by all machines (an executor's worker consume.py, or manually).
#   run_task.sh <recipe> k=v...   (e.g. run_task.sh command key=demo/a 'cmd=python3 train.py' env=<env> out=demo/a done=DONE)
#   run_task.sh --spec <JSON>     run a resolved spec (sent to an executor queue by the hub, the format spec.py resolve makes)
#   run_task.sh --stdin           either form's arguments as one JSON list on stdin (["--spec", "<JSON>"] or ["<recipe>", "k=v", ...]):
#                                 the worker starts it so, as the spec (tokens in vars) must not appear on a command line, which every
#                                 user of the node can read; this script hands them to spec.py on stdin too
# From the task spec (queue/spec.py, recipes in queue/recipes.py): activate the env (machine table machines.py's envs), set env vars,
# run the command at the repo root (a workspace step: in its copy, TASK_OUT). Command output goes to the part log <data dir>/logs/tasks/<key>__<job>_part<part>.log (part number
# TASK_PART); the first line records job, machine, task and code version (read by taskq log and the user's ledger). Job = TASK_JOBTAG
# (worker sets it: the job id in Slurm, "worker id-time" for a resident worker), else "hostname-time".
# Outside Slurm, with CUDA_VISIBLE_DEVICES set (a resident GPU worker), wait while any GPU in it is busy (or nvidia-smi cannot tell: missing,
# failing, timing out, unreadable output), checking every minute; with the task's
# res.wait_gpu minutes, wait at most that long and then fail (exit 1), otherwise wait forever; with TASKQ_ADMITTED=1 set by the worker,
# do not wait (it checked the GPU before claiming); with TASK_GPU_IDLE (minutes, a worker's idle in machines.py), also require that the
# GPU usage records (monitor/gpu_log.sh, in cfg.gpu_log_dir) show no one else on this GPU for that long.
# Retry a failed training after 5 minutes, up to 3 times (a worker runs it once and releases the task to the queue).
# Exit codes (README.md's "conventions"): 0 done; 3 command exited normally but training did not finish; 2 bad spec or env; 1 training
# failed (the command's exit code is in the part log); 4 missing inputs (not all files in inputs, did not start); 5 disk unreadable,
# cannot tell whether training finished (spec.py done exits 5); >=128 stopped by a signal (SIGTERM to itself is 143, the training
# command's kill propagates as is).
# A spec or env problem (exit 2) also writes the reason to the part log (key from the worker's TASK_KEY or the arguments).
# Stop the task with SIGTERM: stop training first (force after 8 seconds) and then exit; next time it resumes from the checkpoint.
# Training never outlives its task: whatever the command leaves in its session when it exits is stopped too, and when a worker
# started this script (TASK_JOBTAG set), a watcher stops the training once the worker is gone (killed) or this script was killed.
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ARGS_JSON=  # this task's arguments as a JSON list: spec.py gets them on stdin, never on its command line
if [[ ${1:-} == --stdin ]]; then IFS= read -r -d '' ARGS_JSON; exec < /dev/null; fi  # read first; nothing after reads this stdin
eval "$(python3 "$HERE/proto.py" sh)"; [[ -n ${TQ_SAFE:-} ]] || { echo "cannot read $HERE/proto.py" >&2; exit 2; }  # shared names and exit codes TQ_*
CORE=$(cd "$HERE/.." && pwd)  # scheduler core root; the user's repo root REPO (TASKQ_REPO, else like cfg.py)
if [[ -n ${TASKQ_REPO:-} ]]; then REPO=$TASKQ_REPO; elif [[ $CORE == */scripts/taskq ]]; then REPO=${CORE%/scripts/taskq}; else eval "$(python3 "$CORE/queue/project.py" sh 2> /dev/null)"; REPO=${TASKQ_REPO:-$CORE}; fi
(( $# >= 1 )) && [[ $1 != --stdin || $# == 1 ]] || { echo "usage: run_task.sh <recipe> k=v... | --spec <JSON> | --stdin (the arguments as a JSON list on stdin)" >&2; exit "$TQ_EXIT_RUN_BAD"; }
[[ $1 == --stdin ]] || ARGS_JSON=$(printf '%s\0' "$@" | python3 -c 'import json, sys; print(json.dumps(sys.stdin.read().split("\0")[:-1]))')
DATA=$(python3 "$CORE/queue/cfg.py" data)
[[ -n $DATA ]] || { echo "no data dir here (not the store, and not running under an executor root); export TASKQ_DATA=<data dir>" >&2; exit "$TQ_EXIT_RUN_BAD"; }
export TASKQ_DATA=$DATA
ts() { date '+%F %T'; }
JOBTAG=${TASK_JOBTAG:-$(hostname -s)-$(date +%Y%m%d%H%M)}
PART=${TASK_PART:-1}
if [[ $(git -C "$REPO" rev-parse --show-toplevel 2> /dev/null) == "$(readlink -f "$REPO")" ]]; then
    COMMIT=$(git -C "$REPO" rev-parse --short HEAD 2> /dev/null || echo unknown)
    CODE_DIRS=$(python3 "$HERE/cfg.py" get code_dirs 2> /dev/null)
    [[ -z $CODE_DIRS ]] || git -C "$REPO" diff --quiet HEAD -- $CODE_DIRS 2> /dev/null || COMMIT="$COMMIT+dirty"
else
    COMMIT=$(basename "$(readlink -f "$REPO")")  # bundle (relay_bundle.py): the name is a content hash (16 chars)
fi
spec_py() { python3 "$HERE/spec.py" "$1" --stdin <<< "$ARGS_JSON"; }  # spec.py shell / done with this task's arguments
early() {  # stop before training: write the reason to stderr and this task's part log
    echo "$1" >&2
    local k=${TASK_KEY:-}
    [[ -n $k ]] || k=$(python3 -c 'import json, sys
a = json.loads(sys.stdin.read())
print(json.loads(a[1]).get("key") or "" if a[0] == "--spec" else next((x[4:] for x in a[1:] if x.startswith("key=")), ""))' <<< "$ARGS_JSON" 2> /dev/null)
    [[ -n $k ]] || return 0
    mkdir -p "$DATA/$TQ_TASK_LOGS" 2> /dev/null
    { printf "$TQ_LOG_HEAD_FMT\n" "${JOBTAG}_${PART}" "$(hostname -s)" "$k" "$PART" "${TASK_ENV:-unknown}" "$COMMIT" "$(ts)"
      printf "$(ts) $TQ_LOG_NOT_STARTED_FMT\n" "$1"; } 2> /dev/null >> "$DATA/$TQ_TASK_LOGS/${TASK_SAFE:-${k//\//$TQ_SAFE}}$TQ_SAFE${JOBTAG}_$TQ_LOG_PART${PART}.log"
}
if ! SH=$(spec_py shell 2> /dev/null); then
    early "bad task spec: $(spec_py shell 2>&1 > /dev/null | tail -n 1)"; exit "$TQ_EXIT_RUN_BAD"
fi
eval "$SH"
done_() { spec_py done; }
done_; rc=$?
(( rc == TQ_EXIT_DONE_YES )) && { echo "$(ts) already done: $TASK_KEY"; exit "$TQ_EXIT_RUN_DONE"; }
(( rc == TQ_EXIT_DONE_UNREADABLE )) && { early "disk unreadable, cannot tell whether training finished"; exit "$TQ_EXIT_RUN_UNREADABLE"; }
ACT=$(python3 "$CORE/sites/mtab.py" activate "$TASK_ENV") || { early "this machine has no env $TASK_ENV (machine table machines.py)"; exit "$TQ_EXIT_RUN_BAD"; }
mkdir -p "$DATA/$TQ_TASK_LOGS" "$TASK_OUT"
RUN_DIR=$REPO
[[ ${TASK_WS:-0} == 1 ]] && RUN_DIR=$TASK_OUT
LOG=$DATA/$TQ_TASK_LOGS/${TASK_SAFE}$TQ_SAFE${JOBTAG}_$TQ_LOG_PART${PART}.log
TRIES=3
[[ -n ${SLURM_JOB_ID:-}${TASK_JOBTAG:-} ]] && TRIES=1  # in Slurm and run by a worker (TASK_JOBTAG set) try once, the worker handles failure
TRIES=${RUN_TASK_TRIES:-$TRIES}   # tests only
POLL=${RUN_TASK_POLL:-300}        # tests only
GPU_POLL=${RUN_TASK_GPU_POLL:-60} # tests only
STOP_WAIT=${RUN_TASK_STOP_WAIT:-8} # tests only

smi() {  # SMI_OUT = output of nvidia-smi "$@" (at most 60 seconds); nonzero (exit code in SMI_RC) when it failed, timed out or is
    # missing. Read with read, which a stop signal interrupts at once ($(...) would hold the trap until nvidia-smi exits)
    local all=
    IFS= read -r -d '' all < <(timeout 60 nvidia-smi "$@" 2> /dev/null; printf '\n%s' "$?")
    SMI_OUT=${all%$'\n'*} SMI_RC=${all##*$'\n'}
    [[ $SMI_RC == 0 ]]
}
GPU_IDX= GPU_WHY=
gpu_free() {  # 0 when every GPU in CUDA_VISIBLE_DEVICES (indices or UUIDs, as given) has no one else's processes and others' memory
    # on it is <= 500 MiB (our own account's processes do not count); 1 busy; 2 nvidia-smi cannot tell (missing, failed, timed out,
    # unreadable output; GPU_WHY says which), not free either. GPU_IDX gets the GPUs' indices (the usage records name GPUs by index)
    GPU_IDX= GPU_WHY=
    [[ -z ${CUDA_VISIBLE_DEVICES:-} || -n ${SLURM_JOB_ID:-} ]] && return 0
    local gpus gpu gidx gused grest apid amem amine me
    me=$(id -un)
    IFS=, read -r -a gpus <<< "$CUDA_VISIBLE_DEVICES"
    for gpu in "${gpus[@]}"; do
        gpu=${gpu// /}; [[ -n $gpu ]] || continue
        smi -i "$gpu" --query-gpu=index,memory.used --format=csv,noheader,nounits || { GPU_WHY="nvidia-smi failed for GPU $gpu (exit $SMI_RC)"; return 2; }
        IFS=', ' read -r gidx gused grest <<< "$SMI_OUT"
        [[ $gidx =~ ^[0-9]+$ && $gused =~ ^[0-9]+$ && -z $grest ]] || { GPU_WHY="nvidia-smi gave '${SMI_OUT%%$'\n'*}' for GPU $gpu"; return 2; }
        smi -i "$gpu" --query-compute-apps=pid,used_memory --format=csv,noheader,nounits || { GPU_WHY="nvidia-smi failed listing the processes on GPU $gpu (exit $SMI_RC)"; return 2; }
        amine=0
        while IFS=', ' read -r apid amem; do
            [[ -z $apid ]] && continue
            [[ $apid =~ ^[0-9]+$ ]] || { GPU_WHY="nvidia-smi listed '$apid $amem' on GPU $gpu"; return 2; }
            [[ $(ps -o user= -p "$apid" 2> /dev/null | tr -d ' ') == "$me" ]] || return 1
            [[ $amem =~ ^[0-9]+$ ]] && amine=$(( amine + amem ))
        done <<< "$SMI_OUT"
        (( gused - amine <= 500 )) || return 1
        GPU_IDX+="$gidx "
    done
    [[ -n $GPU_IDX ]] || { GPU_WHY="no GPU in CUDA_VISIBLE_DEVICES"; return 2; }
}
gpu_quiet() {  # no one else on these GPUs (GPU_IDX) in the last TASK_GPU_IDLE minutes of GPU usage records; if there is, GPU_SEEN gets the last time. No log files -> only look now
    GPU_SEEN=
    [[ -z ${TASK_GPU_IDLE:-} || ${TASK_GPU_IDLE} == 0 || -z ${CUDA_VISIBLE_DEVICES:-} || -n ${SLURM_JOB_ID:-} ]] && return 0
    local since files f
    [[ -n ${GLD:-} ]] || GLD=$(python3 "$CORE/queue/cfg.py" gpu-log-dir) || return 0  # looked up once
    local dir=$GLD
    since=$(date -d "-$TASK_GPU_IDLE min" '+%F %T')
    files=("$dir/$(date -d "-$TASK_GPU_IDLE min" +"$TQ_GPU_LOG_FILE")")
    f="$dir/$(date +"$TQ_GPU_LOG_FILE")"; [[ $f == "${files[0]}" ]] || files+=("$f")
    GPU_SEEN=$(for f in "${files[@]}"; do [[ -f $f ]] && tail -n 20000 "$f"; done |
        awk -F, -v s="$since" -v g="$GPU_IDX" -v me="$(id -un)" 'BEGIN {n = split(g, a, " "); for (i = 1; i <= n; i++) G[a[i]] = 1}
            $1 >= s && ($2 in G) && $6 != "" && $6 != me {t = $1} END {print t}')
    [[ -z $GPU_SEEN ]]
}
wait_gpu() {  # GPUs free -> 0; still busy (or not checkable) after TASK_WAIT_GPU minutes -> 1. Every check writes a line to the task log (the worker uses the log to spot stalls)
    local waited=0 extra st
    while :; do
        GPU_SEEN=; gpu_free; st=$?
        (( st == 0 )) && gpu_quiet && return 0
        if [[ -n ${TASK_WAIT_GPU:-} ]] && (( waited >= TASK_WAIT_GPU * 60 )); then
            extra=", waited $TASK_WAIT_GPU minutes"
            [[ -z ${GPU_SEEN:-} ]] || extra=" (free, someone $GPU_SEEN still using it, needs $TASK_GPU_IDLE minutes free), waited $TASK_WAIT_GPU minutes"
            (( st == 2 )) && extra=" (cannot tell: $GPU_WHY), waited $TASK_WAIT_GPU minutes"
            printf "$(ts) $TQ_LOG_GPU_BUSY_FMT\n" "$CUDA_VISIBLE_DEVICES" "$extra" | tee -a "$LOG"
            return 1
        fi
        if (( st == 2 )); then
            echo "$(ts) GPU $CUDA_VISIBLE_DEVICES cannot be checked ($GPU_WHY); waiting until it can (waited $(( waited / 60 )) minutes${TASK_WAIT_GPU:+, at most $TASK_WAIT_GPU minutes})" | tee -a "$LOG"
        elif [[ -n ${GPU_SEEN:-} ]]; then
            echo "$(ts) GPU $CUDA_VISIBLE_DEVICES free, but someone $GPU_SEEN still used it; waiting $TASK_GPU_IDLE minutes of quiet (waited $(( waited / 60 )) minutes)" | tee -a "$LOG"
        else
            echo "$(ts) GPU $CUDA_VISIBLE_DEVICES busy, waiting for it (waited $(( waited / 60 )) minutes${TASK_WAIT_GPU:+, at most $TASK_WAIT_GPU minutes})" | tee -a "$LOG"
        fi
        sleep "$GPU_POLL" & wait $!
        waited=$(( waited + GPU_POLL ))
    done
}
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
# dynamic, so a trap firing inside a function sees that function's locals; gpu_free's pid (from nvidia-smi) once made on_term
# signal pid 1, i.e. every process of the account
train_pid= train_up= WPID=
on_term() {  # stop the training (whole session, forced after STOP_WAIT seconds), exit once it is gone
    [[ -n $WPID ]] && kill "$WPID" 2> /dev/null
    if [[ $train_pid =~ ^[0-9]+$ ]] && (( train_pid > 1 )); then
        echo "$(ts) got stop signal, stopping training"
        stop_session "$train_pid" ${train_up:+tree}
    fi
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
if (( ${#TASK_INPUTS[@]} )); then
    LROOT=
    [[ ${TASK_LOCAL:-0} == 1 && -n ${TASKQ_STAGE_ROOT:-} ]] && LROOT=$TASKQ_STAGE_ROOT
    V=$(python3 "$HERE/inputs.py" prepare "$DATA" "$TASK_SAFE" "$LROOT" "${TASK_INPUTS[@]}" 2>> "$LOG"); rc=$?
    if (( rc == TQ_EXIT_RUN_MISSING )); then
        echo "$(ts) not starting: $(tail -n 1 "$LOG")"
        exit "$TQ_EXIT_RUN_MISSING"
    elif (( rc == 0 )) && [[ -n $V ]]; then
        TASK_INPUTS_ROOT=$V
        if [[ $V != "$DATA" ]]; then
            python3 "$HERE/inputs.py" copy "$LROOT" "$TASK_SAFE" >> "$LOG" 2>&1 &
            CPID=$!
            echo "$(ts) inputs read from $V (copying to local disk in the background)" | tee -a "$LOG"
        fi
    else
        echo "$(ts) input check failed (exit $rc), reading $DATA as usual" | tee -a "$LOG"
    fi
fi
export TASK_INPUTS_ROOT
trap '[[ -n $CPID ]] && kill "$CPID" 2> /dev/null; [[ -n $WPID ]] && kill "$WPID" 2> /dev/null' EXIT
for (( try = 1; ; try++ )); do
    [[ ${TASKQ_ADMITTED:-} == 1 ]] || wait_gpu || exit "$TQ_EXIT_RUN_FAILED"  # the consumer checked the GPU before claiming
    # own process group so a stop takes the whole group; the task's command gets the core's library (TASKQ_LIB), commands (bin/ first on PATH), its progress file (TASKQ_PROGRESS) and its key (TASKQ_TASK)
    ( eval "$ACT" && cd "$RUN_DIR" && export TASKQ_LIB=$HERE TASKQ_PROGRESS="$TASK_OUT/$TQ_PROGRESS_FILE" TASKQ_TASK="$TASK_KEY" PATH="$CORE/bin:$PATH" && exec setsid -w bash -c "$TASK_CMD" ) >> "$LOG" 2>&1 < /dev/null &
    train_pid=$! train_up=1
    [[ -n ${TASK_JOBTAG:-} ]] && { watch_boss "$train_pid" > /dev/null 2>&1 < /dev/null & WPID=$!; }
    wait "$train_pid"; rc=$?; train_up=
    [[ -n $WPID ]] && kill "$WPID" 2> /dev/null; WPID=
    if left "$train_pid"; then  # background children would keep the GPU and keep writing into out
        echo "$(ts) the command exited but left processes in its session, stopping them" | tee -a "$LOG"
        stop_session "$train_pid"
    fi
    train_pid=
    done_; drc=$?
    if (( drc == TQ_EXIT_DONE_YES )); then
        echo "$TQ_DONE_LINE $(ts)" >> "$LOG"; echo "$(ts) done: $TASK_KEY"; exit "$TQ_EXIT_RUN_DONE"
    elif (( drc == TQ_EXIT_DONE_UNREADABLE )); then
        printf "$(ts) $TQ_LOG_ENDED_FMT\n" "$rc" "$TQ_LOG_UNREADABLE, cannot tell whether training finished" | tee -a "$LOG"; exit "$TQ_EXIT_RUN_UNREADABLE"
    fi
    printf "$(ts) $TQ_LOG_ENDED_FMT\n" "$rc" "not done (attempt $try)" | tee -a "$LOG"
    (( rc == 0 )) && exit "$TQ_EXIT_RUN_NOT_DONE"
    (( try >= TRIES )) && exit $(( rc >= 128 ? rc : TQ_EXIT_RUN_FAILED ))
    sleep "$POLL" & wait $!
done

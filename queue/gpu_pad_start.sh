_padhere=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# Start only when this machine's table entry has gpu_fill=(floor, target, high) in MiB
_pf= _pt= _ph=
if [[ -n ${SLURM_JOB_ID:-} && -z ${SLURM_STEP_ID:-} && -n ${CUDA_VISIBLE_DEVICES:-} ]] && command -v nvidia-smi > /dev/null 2>&1; then
    read -r _pf _pt _ph < <(python3 "$_padhere/../sites/mtab.py" get . gpu_fill 2> /dev/null) || true
fi
if [[ -n ${_pf:-} && -n ${_pt:-} && -n ${_ph:-} ]]; then
    export TASKQ_GPU_PAD_FLOOR_MIB=$_pf TASKQ_GPU_PAD_TARGET_MIB=$_pt TASKQ_GPU_PAD_HIGH_MIB=$_ph
    _pad=${TASKQ_GPU_PAD_SCRIPT:-$_padhere/gpu_pad.py}
    if [[ -f $_pad && -z ${TASKQ_GPU_PAD_STARTED:-} ]]; then
        export TASKQ_GPU_PAD_STARTED=1
        _py=$(command -v python3)
        # Restart if it exits during the job (delay 1, 2, 4... times RETRY_DELAY, at most 16); give up after MAX_FAILS consecutive runs shorter than RESET_AFTER seconds
        _sup='
            n=0 m=1
            while :; do
                t0=$SECONDS
                "$3" "$1" --parent-pid "$2" --supervisor-pid "$BASHPID"
                rc=$?
                (( rc == 0 )) && exit 0
                (( rc == 2 )) && exit 1
                kill -0 "$2" 2> /dev/null || exit 0
                (( SECONDS - t0 >= $6 )) && { n=0; m=1; }
                n=$((n + 1))
                (( n >= $5 )) && exit 1
                for ((i = 0; i < m; i++)); do sleep "$4"; done
                (( m < 16 )) && m=$((m * 2))
            done'
        nohup nice -n 19 bash -c "$_sup" _ "$_pad" "$$" "$_py" "${TASKQ_GPU_PAD_RETRY_DELAY:-30}" \
            "${TASKQ_GPU_PAD_MAX_FAILS:-5}" "${TASKQ_GPU_PAD_RESET_AFTER:-600}" </dev/null >/dev/null 2>&1 &
    fi
    unset _pad _py _sup
fi
unset _padhere _pf _pt _ph

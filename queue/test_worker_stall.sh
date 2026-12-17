#!/bin/bash
# Stall detection outside Slurm (resident worker, worker_start.sh → consume.py): the log name is host-time, not WORKER_ID;
# a quiet training retains its claim; no Slurm, no GPU.
#   bash queue/test_worker_stall.sh
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$HERE/testdata/fixture.sh"
T=$(mktemp -d)
trap 'rm -rf "${T:?}"' EXIT
export TASKQ_DIR=$T/tq TASKQ_DATA=$T/data TASKQ_MACHINE=site-res WORKER_ID=site-res-gpu1   # this machine is a resident executor, worker on GPU 1
source "$HERE/testdata/worker_harness.sh"
reset
table << EOT
t/a base
t/b base
EOT
(TASKQ_CONFIG=$(slots_cfg 1) TASKQ_BEAT=1 TASKQ_STALL_MAX=2 FAKE_HANG=t/a exec bash "$HERE/worker_start.sh") > "$T/w.out" 2>&1 &
wpid=$!
waitfor 30 'grep -q "keeping the task running" $T/w.out'
check "quiet task stays claimed after warning" 'grep -q "keeping the task running" $T/w.out && [[ -e $TASKQ_DIR/claims/t__a && ! -e $TASKQ_DIR/failtail/t__a ]] && ! grep -q "^term t/a" $T/train.log'
kill -TERM "$wpid"; wait "$wpid"

# unstoppable (run_task.sh exited, training still running): reserve the slot, keep heartbeating, release only once it really stops; do not exit while it runs
reset
rm -rf "$TASKQ_DATA/logs/tasks"   # the part log from t/b above would make it count as half-done and claim it first
table << EOT
t/z base
t/b base
EOT
mkdir -p "$T/binz"; printf '#!/bin/bash\nexit 0\n' > "$T/binz/pkill"; chmod +x "$T/binz/pkill"   # makes the session-wide force kill a no-op
(TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 TASKQ_STALL_MAX=2 TASKQ_STOP_WAIT=1 TASKQ_GIVEUP=3 TASKQ_BEAT=1 \
  FAKE_ESCAPE=t/z FAKE_ESCAPE_SECS=25 PATH=$T/binz:$PATH exec bash "$HERE/worker_start.sh") > "$T/wz.out" 2>&1 &
wpid=$!
waitfor 30 '[[ -s $FAKE_LOG.escape ]]'
python3 "$HERE/taskq.py" stop t/z > /dev/null
waitfor 15 'grep -q "unstoppable training" $T/wz.out'
sleep 1.5
beat=$(python3 -c 'import json, sys, time; print(int(time.time() - json.load(open(sys.argv[1]))["beat"]))' "$TASKQ_DIR/claims/t__z/info" 2> /dev/null)
check "unstoppable: holds the slot, worker does not exit" 'kill -0 $wpid && ! grep -q "^start .* t/b" $T/train.log && grep -q "t/z has not stopped for 3 seconds" $T/wz.out && grep -q "unstoppable training" $T/wz.out'
check "unstoppable: keeps heartbeating, no release (claim heartbeat $beat seconds ago)" '[[ -n $beat ]] && (( beat <= 3 ))'
[[ -s $FAKE_LOG.escape ]] && kill -KILL "$(cat "$FAKE_LOG.escape")" 2> /dev/null
waitfor 40 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "unstoppable task stops: release, no failure, then the worker exits" '[[ $rc == 0 ]] && grep -q "^end .* t/b" $T/train.log && grep -q "unstoppable t/z finally stopped; releasing" $T/wz.out && [[ ! -e $TASKQ_DIR/claims/t__z && ! -e $TASKQ_DIR/failtail/t__z ]]'

# a task's own quiet_min (1 min) replaces the worker's limit (2 s)
reset
table << EOT
t/q base
EOT
python3 -c 'import json, sys; p = sys.argv[1]; ts = [json.loads(ln) for ln in open(p)]; [t["params"].update(quiet_min=1) for t in ts]; open(p, "w").write("".join(json.dumps(t) + "\n" for t in ts))' "$TASKQ_DIR/tasks.jsonl"
(TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_STALL_MAX=2 FAKE_HANG=t/q exec bash "$HERE/worker_start.sh") > "$T/wq.out" 2>&1 &
wpid=$!
waitfor 30 'grep -q "^start .* t/q" $T/train.log'
sleep 6
check "a task's quiet_min replaces the worker's stall limit: still running after twice the worker's own" '! grep -q "keeping the task running" $T/wq.out && kill -0 $wpid'
kill -TERM "$wpid"; wait "$wpid"

# heartbeat finds the claim is no longer ours: stop the training, no release, no failure
reset
table << EOT
t/l base
EOT
(TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 TASKQ_BEAT=1 FAKE_SECS=30 exec bash "$HERE/worker_start.sh") > "$T/wl.out" 2>&1 &
wpid=$!
waitfor 30 'grep -q "^start .* t/l" $T/train.log'
python3 -c 'import json, sys; p = sys.argv[1]; c = json.load(open(p)); c["worker"] = "other"; json.dump(c, open(p, "w"))' "$TASKQ_DIR/claims/t__l/info"
waitfor 40 '! kill -0 $wpid 2> /dev/null'; wait $wpid
check "claim taken over: stop the training, no release, no failure" 'grep -q "t/l: claim is no longer" $T/wl.out && grep -q "^term t/l" $T/train.log && grep -q "\"other\"" $TASKQ_DIR/claims/t__l/info && [[ ! -e $TASKQ_DIR/failtail/t__l ]]'

finish

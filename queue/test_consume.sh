#!/bin/bash
# Simulated worker tests for hot updates, GPU sharing, Slurm, supervision and spec privacy
#   bash queue/test_consume.sh        WORKER_TEST_ONLY="h idle" runs only these cases
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CORE=$(cd "$HERE/.." && pwd)
source "$HERE/testdata/fixture.sh"
T=$(mktemp -d)
trap 'rm -rf "${T:?}"' EXIT
export TASKQ_DIR=$T/tq TASKQ_DATA=$T/data TASKQ_MACHINE=site-res   # this machine is a resident executor (the Slurm cases set site-slurm instead)
source "$HERE/testdata/worker_harness.sh"
unset TASKQ_GPU_PAD_BASE   # the resident worker has no GPU pad
bundle() {  # bundles a and b (the full core); b's worker_start.sh prints a line, then runs its real launcher (whose probe it runs as a child, as a forking env shim would)
    rm -rf "$T/code"; mkdir -p "$T/code/a/scripts/taskq" "$T/code/b/scripts/taskq"
    cp -r "$CORE/." "$T/code/a/scripts/taskq/"; cp -r "$CORE/." "$T/code/b/scripts/taskq/"
    local q=$T/code/b/scripts/taskq/queue
    mv "$q/worker_start.sh" "$q/worker_start_real.sh"
    printf '#!/bin/bash\n# taskq-worker-preflight-v2\nif [[ ${1:-} == --probe ]]; then bash "$(dirname "$0")/worker_start_real.sh" "$@"; exit; fi\necho "new bundle start"\nexec bash "$(dirname "$0")/worker_start_real.sh" "$@"\n' > "$q/worker_start.sh"
    ln -sfn a "$T/code/current"
}
nclaims() { ls "$TASKQ_DIR/claims" 2> /dev/null | grep -vc '\.'; }

# h. bundle switch with training running: exec the new bundle, the new process takes over, and receives and releases the exit codes of done and failed tasks
if want h; then
fresh_queue 't/h base' 't/f base'
bundle
(unset TASKQ_REPO; WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 3) TASKQ_SLOTS=1 TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 FAKE_SECS=4 FAKE_FAIL=t/f \
  exec bash "$T/code/a/scripts/taskq/queue/worker_start.sh") > "$T/wh.out" 2>&1 &
wpid=$!
waitfor 30 '[[ $(grep -c "started" $T/wh.out) == 2 ]]'
check "resident: slots from its machine table worker (3), not a TASKQ_SLOTS=1 in the environment" 'grep -q "job site-res-gpu1 @ .*at most 3 at once" $T/wh.out'
ln -sfn b "$T/code/current"
waitfor 30 'grep -q "taking over t/f" $T/wh.out'
check "switch: both running tasks handed to the new process" 'grep -q "switching to new code b and continuing (2 running handed to the new code)" $T/wh.out && grep -q "taking over t/h" $T/wh.out && [[ $(nclaims) == 2 ]] && kill -0 $wpid'
waitfor 30 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "switch: done and failed exit codes received in the new process, then released" '[[ $rc == 0 ]] && sed -n "/new bundle start/,\$p" $T/wh.out | grep -q "done t/h" && sed -n "/new bundle start/,\$p" $T/wh.out | grep -q "t/f training failed (run_task.sh exit code 1)" && [[ $(nclaims) == 0 && -e $TASKQ_DIR/failtail/t__f ]]'
check "switch: the new process records the new bundle as code" 'grep -q ", code b$" $T/wh.out'
fi

# hs. new bundle fails its probe (its code does not import) while a task runs: stay on the old bundle, finish what runs, claim nothing new, then end
if want hs; then
fresh_queue 't/s base'
bundle
printf 'import time; time.sleep(1.1); raise RuntimeError("broken")\n' > "$T/code/b/scripts/taskq/queue/consumers/slurm.py"
(unset TASKQ_REPO; WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 2) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=120 FAKE_SECS=6 \
  exec bash "$T/code/a/scripts/taskq/queue/worker_start.sh") > "$T/whs.out" 2>&1 &
wpid=$!
waitfor 30 'grep -q "started t/s (" $T/whs.out'
ln -sfn b "$T/code/current"
waitfor 20 'grep -q "could not validate" $T/whs.out'
table 't/s base' 't/s2 base'
waitfor 40 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "probe fails: said once, the running task finishes on the old bundle, nothing new is claimed, then the worker ends without waiting to idle out" '[[ $rc == 0 && $(grep -c "new bundle b could not validate its worker environment; staying on a, finishing what runs here and claiming nothing new" $T/whs.out) == 1 ]] && grep -q "done t/s$" $T/whs.out && ! grep -q "started t/s2" $T/whs.out && ! grep -q "new bundle start" $T/whs.out && grep -q "new bundle unusable; ending" $T/whs.out'
fi

# retry. after a failed release nobody claims the task, this worker included: its failure record waits for the hub, which runs it
#   again (taskq forget) after a wait or hands it to you
if want retry; then
fresh_queue 't/r base'
(WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=2 FAKE_FAIL=t/r \
  exec bash "$HERE/worker_start.sh") > "$T/wr.out" 2>&1 &
wpid=$!
waitfor 60 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "retry: one failure, then not claimed again while its failure record is there" '[[ $rc == 0 && $(grep -c "^fail t/r$" $FAKE_LOG) == 1 && $(nclaims) == 0 && -f $TASKQ_DIR/failtail/t__r ]]'
fi

# hi. bundle switch while idle: the idle start goes to the new process, which exits once idle for IDLE_EXIT in total instead
#   of counting again from the switch (a CPU worker whose bundle changed every half hour never exited)
if want hi; then
reset
table < /dev/null
bundle
t0=$(date +%s)
(unset TASKQ_REPO; WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=7 \
  exec bash "$T/code/a/scripts/taskq/queue/worker_start.sh") > "$T/whi.out" 2>&1 &
wpid=$!
waitfor 10 '(( $(date +%s) - t0 >= 4 ))'
ln -sfn b "$T/code/current"
waitfor 20 'grep -q "new bundle start" $T/whi.out'
t1=$(date +%s)
waitfor 30 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
t2=$(date +%s)
check "idle switch: idle time carried over, exits once idle for IDLE_EXIT in total" '[[ $rc == 0 ]] && grep -q "idle time carried over: idle for" $T/whi.out && sed -n "/new bundle start/,\$p" $T/whi.out | grep -q "exiting (the next pass starts it again" && (( t2 - t1 < 6 && t2 - t0 < 11 ))'
fi

# idle. waiting for a free GPU (gpu_idle): no claims while someone else is on it or nvidia-smi cannot tell (do not exit), claim once free; run_task.sh itself does not check the GPU
if want idle; then
fresh_queue 't/i base'
mkdir -p "$T/bini"
printf '#!/bin/bash\n[[ -e %q ]] && exit 9\ncase "$*" in\n    *compute-apps*) [[ -e %q ]] && echo "GPU-a, 99999999, 2000" ;;\n    *query-gpu=index,uuid,memory.used,memory.total*) if [[ -e %q ]]; then echo "1, GPU-a, 2000, 4096"; else echo "1, GPU-a, 0, 4096"; fi ;;\nesac\nexit 0\n' \
  "$T/smifail" "$T/busy" "$T/busy" > "$T/bini/nvidia-smi"; chmod +x "$T/bini/nvidia-smi"
touch "$T/busy"
(WORKER_ID=site-res-gpu1 CUDA_VISIBLE_DEVICES=1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 \
  PATH=$T/bini:$PATH exec bash "$HERE/worker_start.sh") > "$T/widle.out" 2>&1 &
wpid=$!
waitfor 20 'grep -q "GPU 1 busy, waiting for it (waited 0 minutes)" $T/widle.out'
sleep 2
check "someone else's process on the GPU: no claim, and no idle exit" 'kill -0 $wpid && [[ ! -s $T/train.log && $(nclaims) == 0 ]]'
touch "$T/smifail"; rm -f "$T/busy"
waitfor 20 'grep -q "GPU 1 cannot be checked (nvidia-smi failed for GPU 1); not claiming until it can" $T/widle.out'
sleep 1
check "nvidia-smi fails: the GPU does not count as free, no claim, no exit" 'kill -0 $wpid && [[ ! -s $T/train.log && $(nclaims) == 0 ]]'
rm -f "$T/smifail"
waitfor 30 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "GPU free: claim and finish" '[[ $rc == 0 ]] && grep -q "done t/i" $T/widle.out'
touch "$T/busy"
TASK_JOBTAG=x TASK_KEY=t/r CUDA_VISIBLE_DEVICES=1 PATH=$T/bini:$PATH \
  timeout 8 python3 "$HERE/testdata/sample.py" run key=t/r "cmd=bash $T/fake_train.sh t/r" env=base out=runs/t/r 'done=["DONE"]' device=gpu > "$T/rt.out" 2>&1; rc=$?
check "run_task.sh does not check the GPU itself (the worker did before claiming)" '[[ $rc == 0 ]] && ! grep -q "GPU 1 busy" $T/rt.out && grep -q "^end .* t/r" $T/train.log'
fi

# fill. GPU fill idle matrix multiplication: starts only while no task is claimable, stops before a training starts and on worker exit
if want fill; then
reset
cfg=$(mktemp -d "$T/fillcfg.XXXXXX"); cp -r "$(slots_cfg 1)/." "$cfg/"
printf '\nMACHINES["site-slurm"]["gpu_fill"] = (5000, 8000, 9000)\n' >> "$cfg/machines.py"
table < /dev/null
mkdir -p "$T/binfill"
printf '#!/bin/bash\ncase "$*" in\n    *compute-apps*) ;;\n    *timestamp*) echo "t, 0, 0, 81920, 0 %%, GPU-a" ;;\n    *utilization.gpu*) echo "0, GPU-a, 0, 81920, 0" ;;\n    *memory.used*) echo "0, GPU-a, 0, 81920" ;;\nesac\nexit 0\n' > "$T/binfill/nvidia-smi"
chmod +x "$T/binfill/nvidia-smi"
cat > "$T/fake_busy.py" <<'EOT'
import os, signal, sys, time
log, stop = os.environ["FAKE_LOG"], False
with open(log, "a") as f:
    f.write(f"busy-start {os.getpid()} {' '.join(sys.argv[1:])}\n")
def term(*_):
    global stop
    stop = True
    with open(log, "a") as f:
        f.write(f"busy-term {os.getpid()}\n")
signal.signal(signal.SIGTERM, term)
while not stop:
    time.sleep(0.03)
EOT
(TASKQ_CONFIG=$cfg TASKQ_MACHINE=site-slurm SLURM_JOB_ID=900500 SLURM_MEM_PER_NODE=65536 TASKQ_GPU_PAD_BASE=$T/nopad \
  TASKQ_GPU_PAD_SCRIPT=$T/no-pad.py TASKQ_GPU_BUSY_SCRIPT=$T/fake_busy.py TASKQ_POLL=0.2 TASKQ_IDLE_MAX=30 \
  CUDA_VISIBLE_DEVICES=0 PATH=$T/binfill:$PATH exec bash "$HERE/worker_start.sh") > "$T/wfill.out" 2>&1 &
wpid=$!
waitfor 20 'grep -q "^busy-start " $T/train.log && grep -q "GPU idle work: multiplying matrices on GPU 0 while no task is claimable" $T/wfill.out'
check "GPU fill: matrix multiplication starts on an idle Slurm GPU worker with no claimable task" 'grep -q "^busy-start .*--parent-pid [0-9]*" $T/train.log'
table 't/f base'
waitfor 20 'grep -q "^end .* t/f$" $T/train.log'
waitfor 20 '[[ $(grep -c "^busy-start " $T/train.log) -ge 2 ]]'
python3 - "$T/train.log" <<'PY'
import sys
lines = open(sys.argv[1]).read().splitlines()
starts = [i for i, l in enumerate(lines) if l.startswith("start ") and l.split()[2] == "t/f"]
ends = [i for i, l in enumerate(lines) if l.startswith("end ") and l.split()[2] == "t/f"]
bstart = [i for i, l in enumerate(lines) if l.startswith("busy-start ")]
bterm = [i for i, l in enumerate(lines) if l.startswith("busy-term ")]
assert starts and ends and len(bstart) >= 2, lines
assert bstart[0] < starts[0], lines
assert any(bstart[0] < i < starts[0] for i in bterm), lines
assert ends[0] < bstart[1], lines
sys.exit(0)
PY
pyrc=$?
check "GPU fill: matrix multiplication stops before the ready task starts and restarts after it ends" '[[ $pyrc == 0 ]]'
kill -TERM $wpid
wait $wpid; rc=$?
nstart=$(grep -c "^busy-start " $T/train.log); nterm=$(grep -c "^busy-term " $T/train.log)
alive=
for p in $(awk '/^busy-start / {print $2}' "$T/train.log"); do kill -0 "$p" 2> /dev/null && alive="$p"; done
check "GPU fill: worker shutdown stops the idle matrix multiplication" '[[ $rc == 143 && $nstart == $nterm && -z $alive ]]'
fi

# slurm. Slurm job: the job id is the name, 1 slot when its jobs entry sets none, an unknown time limit checked again later
if want slurm; then
reset
PYTHONPATH="$HERE/testdata" python3 - "$TASKQ_DIR/tasks.jsonl" "$T" << 'EOT'
import json, sys
p, t = sys.argv[1:]
cmd = f'mkdir -p "$TASKQ_DATA/runs/t/s"; touch "$TASKQ_DATA/runs/t/s/DONE"'
open(p, "w").write(json.dumps(__import__("sample").row(dict(key="t/s", cmd=cmd, env="base", out="runs/t/s", done=["DONE"], device="gpu"))) + "\n")
EOT
eval "$(python3 "$HERE/proto.py" sh)"
mkdir -p "$T/bins"; printf '#!/bin/bash\nexit 1\n' > "$T/bins/squeue"; chmod +x "$T/bins/squeue"
(TASKQ_CONFIG=$FIXTURE_CFG TASKQ_MACHINE=site-slurm SLURM_JOB_ID=900300 SLURM_MEM_PER_NODE=65536 TASKQ_GPU_PAD_BASE=$T/nopad PATH=$T/bins:$PATH \
  exec bash "$HERE/worker_start.sh") > "$T/wslurm.out" 2>&1
rc=$?
n=$(python3 -c "import os; print(len(os.sched_getaffinity(0)))")
mb=$(PYTHONPATH="$HERE" python3 -c "import common; print(common.memory_limit_mb(65536))")
check "Slurm: job id as the name, 1 slot when the jobs entry sets no slots (whatever the CPUs and memory), unknown time limit" '[[ $rc == 0 ]] && grep -q "job 900300 @ .*at most 1 at once, CPU $n, memory ${mb}M.*time limit not known yet, checking later" $T/wslurm.out && grep -q "done t/s" $T/wslurm.out || { cat $T/wslurm.out; false; }'
# a job on a machine whose jobs entry says slots=2: the worker reads it from the machine table; a TASKQ_SLOTS in the
# environment (a login shell's, carried by --export=ALL) changes nothing
(TASKQ_SLOTS=1 TASKQ_CONFIG=$(slots_cfg 2) TASKQ_MACHINE=site-slurm SLURM_JOB_ID=900302 SLURM_MEM_PER_NODE=65536 TASKQ_GPU_PAD_BASE=$T/nopad \
  PATH=$T/bins:$PATH exec bash "$HERE/worker_start.sh") > "$T/wslurm2.out" 2>&1
check "Slurm: the job takes the slots of its machine table jobs entry (slots=2), not a TASKQ_SLOTS=1 in the environment" 'grep -q "job 900302 @ .*at most 2 at once" $T/wslurm2.out || { tail -5 $T/wslurm2.out; false; }'
fi

# Unexpected main-loop failures still stop and release existing training.
if want error; then
fresh_queue 't/x base'
WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 FAKE_SECS=60 \
  PYTHONPATH="$HERE" python3 - "$T/sabotage" <<'EOT' > "$T/wk.out" 2>&1 &
import os, sys, consume
w = consume.Worker()
def check():
    if os.path.exists(sys.argv[1]):
        raise RuntimeError("unexpected main loop failure")
w.own_fails = check
sys.exit(w.run())
EOT
wpid=$!
waitfor 30 'grep -q "^start .* t/x" $T/train.log'
touch "$T/sabotage"
waitfor 40 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "unexpected main loop error stops training, releases the claim without failure and exits 1" \
  '[[ $rc == 1 && $(nclaims) == 0 && ! -e $TASKQ_DIR/failtail/t__x ]] && grep -q "^term t/x" $T/train.log && grep -q "worker error (RuntimeError: unexpected main loop failure)" $T/wk.out'
fi

# Exercise policy failures and recovery without starting a process or waiting on the clock.
if want unit; then
WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 3 16) PYTHONPATH="$HERE" python3 - "$T" <<'EOT' > "$T/unit.out" 2>&1
import os, sys, types
from unittest.mock import patch
import consume
from consumers import gpu_pad, gpu_share, resident

os.environ.update(TASKQ_SLOTS="1", TASKQ_CPUS="8", CUDA_VISIBLE_DEVICES="1")
w = consume.Worker()
assert w.backend is resident and w.slots == 3 and not w.setup_error
assert w.nvsel == ["-i", "1"] and "base" in w.envs.split(",")
with patch.dict(os.environ, WORKER_ID="site-res-cpu", WORKER_DEVICE="cpu", TASKQ_ENVS="alt"):
    with patch.object(consume.cfg, "mtab", side_effect=OSError):
        cpu = consume.Worker()
        assert cpu.setup_error and not cpu.can_add()[0]
    cpu.configure()
    assert cpu.can_add()[0] and not cpu.setup_error and cpu.envs == "alt"
    assert cpu.slots == 1 and cpu.ncpu == min(16, len(os.sched_getaffinity(0)))
with patch.dict(os.environ, WORKER_ID="site-res-gpu9"):
    unknown = consume.Worker()
    assert "no matching worker" in unknown.setup_error and not unknown.can_add()[0]
with patch.object(gpu_share, "admit", side_effect=RuntimeError):
    assert not w.can_add()[0]
with patch.object(gpu_share, "admit", return_value=None):
    assert w.can_add()[0]
w.POLL, w.IDLE_MAX, w.idle_since = 7, 100, 1000
with patch.object(resident, "idle", side_effect=RuntimeError):
    assert w.idle_wait("nothing", 1050, 0) == 7 and w.idle_wait("nothing", 1200, 0) is None
    w.runs = {1: types.SimpleNamespace(detached=True)}
    assert w.idle_wait("nothing", 1200, 0) == 7
w.runs = {}
w.pad_base = sys.argv[1] + "/pad"
with patch.object(gpu_pad, "make_room", side_effect=RuntimeError):
    assert not w.make_room()
with open(w.pad_base + ".mib", "w") as f:
    f.write("0")
assert w.make_room() and os.path.exists(w.pad_base + ".start")
with open(w.pad_base + ".mib", "w") as f:
    f.write("5000")
with patch.object(gpu_pad.time, "monotonic", side_effect=[0, 31]):
    assert not w.make_room()
print("ok")
EOT
check "resident and GPU policies block unconfirmed starts, recover and keep following live sessions" 'grep -qx ok $T/unit.out || { cat $T/unit.out; false; }'
fi

# secret. a spec with a token in vars: the worker hands it to run_task.sh and spec.py on stdin (a 0600 file already unlinked), so
#   it is on no command line (every user of the node can read those), and the worker log names only the task
if want secret; then
env -u PYTHONOPTIMIZE python3 - "$HERE" << 'EOT' > "$T/secret_unit.out" 2>&1
import json, os, stat, sys
sys.path.insert(0, sys.argv[1])
import consume
said, calls = [], {}
consume.say = said.append
class Proc:
    pid = 4242
def popen(cmd, stdin=None, env=None, pass_fds=()):
    assert pass_fds == (int(env["TASKQ_SESSION_FD"]), int(env["TASKQ_LAUNCH_FD"]))
    assert json.loads(os.read(pass_fds[1], 4096)) == {"worker": "fixture-worker", "token": "tok1"}
    assert stat.S_IMODE(os.fstat(pass_fds[1]).st_mode) == 0o600
    os.write(pass_fds[0], b"9001 9123\n")
    st = os.fstat(stdin.fileno())
    calls["popen"] = (cmd, stdin.read(), stat.S_IMODE(st.st_mode), st.st_nlink, env.get("TASK_KEY"))
    return Proc()
consume.subprocess.Popen = popen
w = consume.Worker.__new__(consume.Worker)
w.data, w.get_end, w.pad_base, w.task_cpus, w.runs = "/d", None, None, 1, {}
w.W = "fixture-worker"
frozen = dict(key="t/x", cmd="true", out="out", done=["done"], inputs=[], res={}, vars={"TOKEN": "s3cr3t"})
w.claim_started = 0
w.start(w.claimed(0, consume.spec.claim_reply("t/x", frozen, "tok1"), "", "job-1")[1])
w.sid_of(w.runs[4242])
assert w.runs[4242].sid == 9001 and w.runs[4242].sid_fd is None
cmd, data, mode, nlink, key = calls["popen"]
assert cmd == ["bash", consume.RUN_TASK, "--stdin"] and json.loads(data) == frozen and key == "t/x", calls["popen"]
assert mode == 0o600 and nlink == 0, (oct(mode), nlink)  # readable only by this account, no name in any directory
assert said == ["started t/x (pid 4242)"], said
assert (w.runs[4242].outdir, w.runs[4242].safe, w.runs[4242].token) == ("/d/out", "t__x", "tok1"), vars(w.runs[4242])
print("ok")
EOT
secret_unit_status=$?
check "start: run_task.sh --stdin gets the arguments from a 0600 unlinked file, the log line names only the task" \
  '[[ $secret_unit_status == 0 ]] && grep -qx ok $T/secret_unit.out || { cat $T/secret_unit.out; false; }'
reset
SECRET=sec-$RANDOM$RANDOM$RANDOM  # its own token: ps sees other tests' processes too
PYTHONPATH="$HERE/testdata" python3 - "$TASKQ_DIR/tasks.jsonl" "$T" "$HERE" "$SECRET" << 'EOT'
import json, sys
p, t, here, secret = sys.argv[1:]
sys.path.insert(0, here)
import spec as S
cmd = (f'tr "\\0" " " < /proc/$PPID/cmdline > {t}/rt_cmdline; ps -eo args > {t}/ps_seen; printf %s "$TOKEN" > {t}/token_seen; '
       'mkdir -p "$TASKQ_DATA/runs/t/sec"; touch "$TASKQ_DATA/runs/t/sec/DONE"')
params = dict(key="t/sec", cmd=cmd, env="base", out="runs/t/sec", done=["DONE"], device="gpu", vars={"TOKEN": secret})
open(p, "w").write(json.dumps(dict(order=1, nice=0, key="t/sec", exp=None, recipe="ws", params=params,
                                   spec=S.sendable(__import__("testdata.sample", fromlist=["step"]).step(params)))) + "\n")
EOT
(WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 exec bash "$HERE/worker_start.sh") > "$T/wsec.out" 2>&1
rc=$?
check "spec with a token: done, the command gets it, run_task.sh's command line is only --stdin, nothing running holds the token on its command line" \
  '[[ $rc == 0 && $(cat $T/token_seen) == "$SECRET" ]] && grep -q "done t/sec" $T/wsec.out && [[ $(cat $T/rt_cmdline) == "bash $HERE/run_task.sh --stdin " ]] && ! grep -q "$SECRET" $T/ps_seen'
check "spec with a token: the worker log names the task, not its spec" 'grep -q "started t/sec (pid [0-9]*)$" $T/wsec.out && ! grep -q "$SECRET" $T/wsec.out'
fi

finish

#!/bin/bash
# Simulated tests for the worker (worker_start.sh → consume.py, like test_worker.sh): resident outside Slurm, bundles, pad_now
#   bash queue/test_worker_code.sh        WORKER_TEST_ONLY="6 6e" runs only these cases
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CORE=$(cd "$HERE/.." && pwd)  # scheduler code root; the user's repo root REPO (TASKQ_REPO, else as in cfg.py)
REPO=${TASKQ_REPO:-$CORE}; [[ -z ${TASKQ_REPO:-} && $CORE == */scripts/taskq ]] && REPO=${CORE%/scripts/taskq}
source "$HERE/testdata/fixture.sh"
T=$(mktemp -d)
trap 'rm -rf "${T:?}"' EXIT
export TASKQ_DIR=$T/tq TASKQ_DATA=$T/data TASKQ_MACHINE=site-res   # this machine is a resident executor
source "$HERE/testdata/worker_harness.sh"

copy_core() {
    mkdir -p "$1"
    local area
    for area in queue sites monitor sync bin; do
        if [[ -d $CORE/$area ]]; then cp -r "$CORE/$area" "$1/"; fi
    done
}

stub_launcher() {  # $1 queue dir, $2 the stub's own lines; its probe is the real launcher's
    mv "$1/worker_start.sh" "$1/worker_start_real.sh"
    printf '#!/bin/bash\n# taskq-worker-preflight-v2\n[[ ${1:-} == --probe ]] && exec bash "$(dirname "$0")/worker_start_real.sh" --probe\n%s\n' "$2" > "$1/worker_start.sh"
}

# 6. outside Slurm (a resident worker of site-res, on GPU 1): WORKER_ID is the name, slots from the machine table worker's slots (unset → 1), only the GPU in CUDA_VISIBLE_DEVICES;
#    idle less than IDLE_EXIT (default 30 minutes) and queue errors do not exit, failures do not stop claiming
if want 6; then
mkdir -p "$T/bin6"; printf '#!/bin/bash\necho "$*" >> %q\n[[ $* == *query-gpu=index,uuid,memory.used,memory.total* ]] && echo "1, GPU-b, 0, 8192"\nexit 0\n' "$T/nvsmi.args" > "$T/bin6/nvidia-smi"; chmod +x "$T/bin6/nvidia-smi"
fresh_queue 't/a base' 't/b base'
(TASKQ_CONFIG=$FIXTURE_CFG WORKER_ID=site-res-gpu1 CUDA_VISIBLE_DEVICES=1 TASKQ_IDLE_POLL=0.3 PATH=$T/bin6:$PATH exec bash "$HERE/worker_start.sh") > "$T/w6.out" 2>&1 &
wpid=$!
waitfor 60 '[[ $(grep -c ^end $T/train.log) == 2 ]]'
check "outside Slurm: one at a time per slots (no second even when the GPU is idle), both finish one after the other" '[[ $(sed -n 2p $T/train.log) == end* && $(grep -c ^end $T/train.log) == 2 ]] && grep -q "job site-res-gpu1 @ .*at most 1 at once.*time limit none" $T/w6.out'
check "outside Slurm: nvidia-smi looks only at the GPU in CUDA_VISIBLE_DEVICES" '[[ -s $T/nvsmi.args ]] && ! grep -qv "^-i 1 " $T/nvsmi.args'
waitfor 20 'grep -q "no claimable tasks; checking again every 0.3 seconds" $T/w6.out'
sleep $(( TASKQ_IDLE_MAX + 1 ))
check "outside Slurm: does not exit after idling past IDLE_MAX" 'kill -0 $wpid 2> /dev/null && grep -q "no claimable tasks; checking again every 0.3 seconds" $T/w6.out && ! grep -q "ending the job" $T/w6.out'
mv "$TASKQ_DIR/tasks.jsonl" "$TASKQ_DIR/tasks.jsonl.bak"
waitfor 20 'grep -q "queue error" $T/w6.out'
sleep $(( TASKQ_ERR_MAX + 1 ))
check "outside Slurm: does not exit when the queue keeps failing past ERR_MAX" 'kill -0 $wpid 2> /dev/null && grep -q "queue error" $T/w6.out && ! grep -q "queue kept failing" $T/w6.out'
mv "$TASKQ_DIR/tasks.jsonl.bak" "$TASKQ_DIR/tasks.jsonl"
kill -TERM $wpid; wait $wpid 2> /dev/null
fi

if want 6d; then
reset
: > "$TASKQ_DIR/tasks.jsonl"
(WORKER_ID=site-res-gpu1 TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 exec bash "$HERE/worker_start.sh") > "$T/w6d.out" 2>&1 &
wpid=$!
waitfor 20 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "outside Slurm: exits after idling past IDLE_EXIT (exit 0)" '[[ $rc == 0 ]] && grep -q "exiting (the next pass starts it again when there are tasks ready)" $T/w6d.out'
fi

if want 6c; then
fresh_queue 't/a base' 't/b base' 't/c base'
(WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 FAKE_FAIL="t/a t/b" exec bash "$HERE/worker_start.sh") > "$T/w6c.out" 2>&1 &
wpid=$!
waitfor 30 '[[ $(grep -c "^fail" $T/train.log) == 2 ]]'
waitfor 30 'grep -q "^end .* t/c" $T/train.log'
check "outside Slurm: two failures shortly after start; keeps claiming (the hub drains a machine whose tasks keep failing) and does not exit" 'kill -0 $wpid 2> /dev/null && grep -q "^end .* t/c" $T/train.log && ! grep -q "failed shortly after starting" $T/w6c.out'
kill -TERM $wpid; wait $wpid 2> /dev/null
fi

# CPU worker outside Slurm (site-res's resident CPU worker): uses at most its machine table worker's cpus cores, not an old TASKQ_CPUS in the environment
if want 6f; then
fresh_queue 't/c1 base cpu'
(WORKER_ID=site-res-cpu WORKER_DEVICE=cpu TASKQ_CONFIG=$(slots_cfg 2 1) TASKQ_CPUS=4 TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 exec bash "$HERE/worker_start.sh") > "$T/w6f.out" 2>&1 &
wpid=$!
waitfor 30 '! kill -0 $wpid 2> /dev/null'; wait $wpid
check "CPU worker outside Slurm: uses at most the table's cpus cores (1), not TASKQ_CPUS=4" 'grep -q "worker (cpu).*CPU 1," $T/w6f.out && grep -q "^start .* t/c1 .*cpus=1$" $T/train.log'
fi

# 6e. bundles (<root>/code/<bundle>, current points at the one in use): when current changes and the worker is idle, exec the new bundle's worker_start.sh and keep running in the same process
if want 6e; then
fresh_queue 't/k base'
for bundle in a b; do copy_core "$T/code/$bundle/scripts/taskq"; done  # config and plugins come from the fixture
stub_launcher "$T/code/b/scripts/taskq/queue" 'echo "new bundle start $WORKER_ID"'
ln -sfn a "$T/code/current"
touch -d "5 days ago" "$T/code/a"
(unset TASKQ_REPO; WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=30 exec bash "$T/code/a/scripts/taskq/queue/worker_start.sh") > "$T/w6e.out" 2>&1 &
wpid=$!
waitfor 20 'grep -q "no claimable tasks" $T/w6e.out 2> /dev/null'
ln -sfn b "$T/code/current"
waitfor 20 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "bundle changed: execs the new bundle's worker_start.sh while idle and keeps running, no exit and restart" '[[ $rc == 0 ]] && grep -q "switching to new code b and continuing" $T/w6e.out && grep -q "new bundle start site-res-gpu1" $T/w6e.out'
check "bundle: worker and task log record the bundle name as the code version (not \"unknown+dirty\")" 'grep -q "code a$" $T/w6e.out && grep -q "^end .* t/k" $T/train.log && head -1 $TASKQ_DATA/logs/tasks/t__k__*_part1.log | grep -q ", code a,"'
check "bundle: the worker touches the bundle it uses (cleanup deletes only ones untouched for 4 days)" '[[ -n $(find "$T/code/a" -maxdepth 0 -mtime -1) ]]'
fi

# 6s. A broken candidate holds an idle worker: it says why once, claims nothing and ends instead of waiting to idle out.
if want 6s; then
fresh_queue 't/recover base cpu'
rm -rf "$T/code"
copy_core "$T/code/a/scripts/taskq"
mkdir -p "$T/code/b/scripts/taskq/queue"
printf '#!/bin/bash\n# taskq-worker-preflight-v1\nexit 1\n' > "$T/code/b/scripts/taskq/queue/worker_start.sh"
ln -s b "$T/code/current"
(unset TASKQ_REPO; WORKER_ID=site-res-cpu WORKER_DEVICE=cpu TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=120 \
  exec bash "$T/code/a/scripts/taskq/queue/worker_start.sh") > "$T/w6s.out" 2>&1 &
wpid=$!
waitfor 30 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "candidate preflight failure on an idle worker: said once, nothing claimed, the worker ends at once" \
      '[[ $rc == 0 && $(grep -c "could not validate its worker environment; staying on a, finishing what runs here and claiming nothing new" "$T/w6s.out") == 1 ]] && grep -q "new bundle unusable; ending" "$T/w6s.out" && ! grep -q "t/recover" "$FAKE_LOG" && [[ -z $(ls "$TASKQ_DIR/claims" 2> /dev/null) ]]'
fi

# 6z. bundle change with unstoppable training still running: hand it to the new bundle on exec, the new code keeps heartbeating, release once it stops
if want 6z; then
fresh_queue 't/z base'
rm -rf "$T/code"; mkdir -p "$T/binz"
for bundle in a b; do copy_core "$T/code/$bundle/scripts/taskq"; done
stub_launcher "$T/code/b/scripts/taskq/queue" 'echo "new bundle start"; exec bash "$(dirname "$0")/worker_start_real.sh" "$@"'
printf '#!/bin/bash\nexit 0\n' > "$T/binz/pkill"; chmod +x "$T/binz/pkill"
ln -sfn a "$T/code/current"
(unset TASKQ_REPO; WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 TASKQ_STALL_MAX=2 TASKQ_STOP_WAIT=1 TASKQ_GIVEUP=3 TASKQ_BEAT=1 \
  FAKE_ESCAPE=t/z FAKE_ESCAPE_SECS=25 PATH=$T/binz:$PATH exec bash "$T/code/a/scripts/taskq/queue/worker_start.sh") > "$T/w6z.out" 2>&1 &
wpid=$!
waitfor 30 '[[ -s $FAKE_LOG.escape ]]'
python3 "$HERE/taskq.py" stop t/z > /dev/null
waitfor 30 'grep -q "unstoppable training" $T/w6z.out'
ln -sfn b "$T/code/current"
waitfor 20 'grep -q "following unstoppable t/z" $T/w6z.out'
check "bundle changed with an unstoppable task: execs the new bundle and hands it over" 'grep -q "switching to new code b and continuing" $T/w6z.out && grep -q "new bundle start" $T/w6z.out && grep -q "following unstoppable t/z" $T/w6z.out && [[ -e $TASKQ_DIR/claims/t__z ]]'
[[ -s $FAKE_LOG.escape ]] && kill -KILL "$(cat "$FAKE_LOG.escape")" 2> /dev/null
waitfor 40 '! kill -0 $wpid 2> /dev/null'; wait $wpid; rc=$?
check "new code follows it: releases only once it stops, then exits" '[[ $rc == 0 ]] && grep -q "unstoppable t/z finally stopped; releasing" $T/w6z.out && [[ ! -e $TASKQ_DIR/claims/t__z ]]'
fi

# 6m. Upgrade a resident worker running a real synthetic child, then roll back while the same child is alive.
if want 6m; then
baseline=01d8408b16bda2a05dc646fe269cfa0c2eb12c58
if git -C "$CORE" cat-file -e "$baseline^{commit}" 2> /dev/null; then
    rm -rf "$T/code"
    old=$T/code/baseline/scripts/taskq
    new=$T/code/candidate/scripts/taskq
    mkdir -p "$old"
    (set -o pipefail; git -C "$CORE" archive "$baseline" queue sites monitor sync bin | tar -x -C "$old") || exit 1
    copy_core "$new"
    set_current() { ln -s "$1" "$T/code/next" && mv -Tf "$T/code/next" "$T/code/current"; }
    record() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$TASKQ_DIR/claims/t__live/info" "$1"; }
    starts_once() { [[ $(grep -c "^start .* $1 " "$FAKE_LOG") == 1 && $(grep -c "^end .* $1$" "$FAKE_LOG") == 1 ]]; }
    finish_resident() {
        waitfor 30 '! kill -0 $wpid 2> /dev/null' || { cat "$T/migrate.log"; exit 1; }
        wait "$wpid"; rc=$?
        trap 'rm -rf "${T:?}"' EXIT
    }
    for slots in 2 1; do
        fresh_queue 't/live base' 't/pending base cpu'
        rm -f "$T/go" "$T/train.pid"
        set_current baseline || exit 1
        (unset TASKQ_REPO; WORKER_ID=site-res-gpu1 TASKQ_CONFIG=$(slots_cfg "$slots") TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=4 TASKQ_BEAT=1 \
          FAKE_GATE_TASK=t/live FAKE_GATE_FILE=$T/go FAKE_PID=$T/train.pid exec bash "$old/queue/worker_start.sh") > "$T/migrate.log" 2>&1 &
        wpid=$!
        trap 'kill -TERM "$wpid" 2> /dev/null; wait "$wpid" 2> /dev/null; rm -rf "${T:?}"' EXIT
        waitfor 20 '[[ -s $T/train.pid && -s $TASKQ_DIR/claims/t__live/info ]]' || { cat "$T/migrate.log"; exit 1; }
        train_pid=$(cat "$T/train.pid")
        lease=$(record token)
        beat=$(record beat)
        if [[ $slots == 2 ]]; then
            set_current candidate || exit 1
            waitfor 20 'grep -q "switching to new code candidate and continuing (1 running handed to the new code)" "$T/migrate.log"' || { cat "$T/migrate.log"; exit 1; }
            waitfor 20 '[[ $(grep -c "code candidate$" "$T/migrate.log") == 1 ]]' || { cat "$T/migrate.log"; exit 1; }
            waitfor 20 '[[ $(record token 2> /dev/null) == "$lease" && $(record beat 2> /dev/null) != "$beat" ]]'
            check "candidate: keeps both PIDs, claim generation and heartbeat; CPU task still pending" \
                  'kill -0 "$wpid" "$train_pid" && [[ $(cat "$T/train.pid") == "$train_pid" && -n $lease && $(record token) == "$lease" && $(record beat) != "$beat" ]] && ! grep -q "start .* t/pending" "$FAKE_LOG"'
            beat=$(record beat)
            set_current baseline || exit 1
            waitfor 20 'grep -q "new bundle baseline cannot check a handoff of running tasks; staying on candidate" "$T/migrate.log"' || { cat "$T/migrate.log"; exit 1; }
            waitfor 20 '[[ $(record beat 2> /dev/null) != "$beat" ]]'
            check "rollback to a bundle that cannot dry-read a handoff: the running training stays here, renewed, and nothing is handed over" \
                  'kill -0 "$wpid" "$train_pid" && [[ $(record token) == "$lease" && $(record beat) != "$beat" ]] && ! grep -q "switching to new code baseline" "$T/migrate.log"'
        else
            set_current candidate || exit 1
            waitfor 10 '[[ $(record beat 2> /dev/null) != "$beat" ]]'
            check "a full worker keeps running its old bundle and original training after the new bundle is published" \
                  'kill -0 "$wpid" "$train_pid" && [[ $(record beat) != "$beat" && $(record token) == "$lease" ]] && ! grep -q "switching to new code" "$T/migrate.log"'
        fi
        touch "$T/go"
        if [[ $slots == 1 ]]; then
            waitfor 20 'grep -q "switching to new code candidate and continuing" "$T/migrate.log"' || { cat "$T/migrate.log"; exit 1; }
            check "old worker finishes before adopting the new bundle; it does not hand the completed task over" \
                  '[[ -f $TASKQ_DATA/runs/t/live/DONE && ! -e $TASKQ_DIR/claims/t__live ]] && ! grep -q "running handed" "$T/migrate.log"'
            waitfor 10 'grep -q "code candidate$" "$T/migrate.log"' || { cat "$T/migrate.log"; exit 1; }
            set_current baseline || exit 1
        fi
        waitfor 20 'grep -q "switching to new code baseline and continuing$" "$T/migrate.log"' || { cat "$T/migrate.log"; exit 1; }
        finish_resident
        check "after rollback (slots=$slots): output completes exactly once; no stop, failure, or claim leak" \
              '[[ $rc == 0 && -f $TASKQ_DATA/runs/t/live/DONE && ! -e $TASKQ_DIR/claims/t__live && ! -e $TASKQ_DIR/failtail/t__live ]] && starts_once t/live && ! grep -q "^term t/live$" "$FAKE_LOG"'
        (unset TASKQ_REPO; WORKER_ID=site-res-cpu WORKER_DEVICE=cpu TASKQ_CONFIG=$(slots_cfg 1) TASKQ_IDLE_POLL=0.3 TASKQ_IDLE_EXIT=1 \
          timeout 30 bash "$old/queue/worker_start.sh") > "$T/migrate-pending.log" 2>&1
        rc=$?
        check "previous-bundle CPU worker finishes the pending task once (slots=$slots)" \
              '[[ $rc == 0 && -f $TASKQ_DATA/runs/t/pending/DONE && ! -e $TASKQ_DIR/claims/t__pending ]] && starts_once t/pending'
    done
elif [[ ${TQTEST_REQUIRE_OLD_CORE:-} == 1 ]]; then
    echo "baseline required for real worker upgrade test: $baseline" >&2
    exit 1
else
    echo "SKIP:baseline $baseline is not in this clone: real worker upgrade and rollback not run"
fi
fi

# worker_start.sh activates worker_env as tasks activate their envs; a failed activation is logged clearly and the worker still starts
# (consume.py in the code copy is replaced by one that only prints)
if want ws; then
mkdir -p "$T/ws" "$T/wscfg" "$T/wsvenv/bin"
cp -r "$HERE" "$T/ws/queue"; cp -r "$HERE/../sites" "$T/ws/sites"
printf 'import os\nprint("worker start in", os.environ.get("WS_WORKER_ENV"))\n' > "$T/ws/queue/consume.py"
printf 'MACHINES = {"ws": dict(hostname=r".*", ssh="fake-ws", scheduler="resident", root="%s")}\n' "$T/wsroot" > "$T/wscfg/machines.py"
TASKQ_CONFIG=$T/wscfg TASKQ_MACHINE=ws bash "$T/ws/queue/worker_start.sh" > "$T/ws0.out" 2>&1; rc=$?
check "worker_start: no worker_env, nothing activated, no !!, worker starts" '[[ $rc == 0 ]] && grep -q "worker start in None" $T/ws0.out && ! grep -q "!!" $T/ws0.out'
printf 'return 1\n' > "$T/wsvenv/bin/activate"
printf 'MACHINES = {"ws": dict(hostname=r".*", ssh="fake-ws", scheduler="resident", root="%s", worker_env="wv", envs={"wv": ("venv", "%s")})}\n' "$T/wsroot" "$T/wsvenv" > "$T/wscfg/machines.py"
TASKQ_CONFIG=$T/wscfg TASKQ_MACHINE=ws bash "$T/ws/queue/worker_start.sh" > "$T/ws.out" 2>&1; rc=$?
check "worker_start: the worker env's activate fails, logs !!, worker still starts" '[[ $rc == 0 ]] && grep -q "!! activating the worker env failed" $T/ws.out && grep -q "worker start" $T/ws.out'
mkdir -p "$T/wsroot/envs/wenv"
printf 'export WS_WORKER_ENV=wenv\n' > "$T/wsroot/envs/wenv/.activate"
printf 'MACHINES = {"ws": dict(hostname=r".*", ssh="fake-ws", scheduler="resident", root="%s", worker_env="wenv", envs={"wenv": "spec"})}\n' "$T/wsroot" > "$T/wscfg/machines.py"
TASKQ_CONFIG=$T/wscfg TASKQ_MACHINE=ws bash "$T/ws/queue/worker_start.sh" > "$T/ws2.out" 2>&1; rc=$?
check "worker_start: a spec worker env is activated through its .activate" '[[ $rc == 0 ]] && grep -q "worker start in wenv" $T/ws2.out && ! grep -q "!!" $T/ws2.out'
rm -r "$T/wsroot/envs/wenv"
TASKQ_CONFIG=$T/wscfg TASKQ_MACHINE=ws bash "$T/ws/queue/worker_start.sh" > "$T/ws3.out" 2>&1; rc=$?
check "worker_start: that env not built yet, logs !!, worker still starts" '[[ $rc == 0 ]] && grep -q "!! activating the worker env failed" $T/ws3.out && grep -q "worker start in None" $T/ws3.out'
# Exercise three real launcher handoffs; the stub only prints env state and execs the selected launcher.
for v in a b; do
    mkdir -p "$T/$v/bin" "$T/cfg-$v"
    printf 'export PATH="%s/bin:$PATH"\n' "$T/$v" > "$T/$v/bin/activate"
    printf 'MACHINES = {"ws": dict(hostname=r".*", ssh="fake-ws", scheduler="resident", root="%s", worker_env="v", envs={"v": ("venv", "%s")})}\n' "$T/wsroot" "$T/$v" > "$T/cfg-$v/machines.py"
done
mkdir -p "$T/cfg-none"
printf 'MACHINES = {"ws": dict(hostname=r".*", ssh="fake-ws", scheduler="resident", root="%s")}\n' "$T/wsroot" > "$T/cfg-none/machines.py"
cat > "$T/ws/queue/consume.py" <<'PY2'
import os
targets = os.environ.pop("WS_NEXT", "").split(":")
print(os.environ["PATH"], flush=True)
if targets[0]:
    target = targets.pop(0)
    os.environ.update(TASKQ_CONFIG=target, TASKQ_HANDOFF="{}", WS_NEXT=":".join(targets))
    os.execvpe("bash", ["bash", os.environ["WS_LAUNCHER"]], os.environ)
PY2
first_path=$PATH
TASKQ_CONFIG="$T/cfg-a" TASKQ_MACHINE=ws WS_NEXT="$T/cfg-b:$T/cfg-none:$T/cfg-a" WS_LAUNCHER="$T/ws/queue/worker_start.sh" \
    bash "$T/ws/queue/worker_start.sh" > "$T/ws-chain.out" 2>&1
rc=$?
expected=$(printf '%s\n' "$T/a/bin:$first_path" "$T/b/bin:$first_path" "$first_path" "$T/a/bin:$first_path")
check "worker_start: A to B to no env to A restores the cold launch PATH without layering" \
      '[[ $rc == 0 && $(cat "$T/ws-chain.out") == "$expected" ]]'

# Preserve cold-launch variables before any interpreter can be trusted.
python3 - "$HERE" <<'PY2'
import json, os, pathlib, re, sys
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
import consume as c
launcher = pathlib.Path(sys.argv[1], "worker_start.sh").read_text()
assert re.search(r"^_worker_env_keys=\((.*)\)$", launcher, re.M)[1].split() == list(c.proto.WORKER_ORIGIN_KEYS)
w = c.Worker.__new__(c.Worker)
w.pending_exits, w.hold_until = {}, {}
w.runs = {20: c.Run(20, "a/b", token="first", sid=21)}
r = w.runs[20]
with patch.object(w, "new_core", return_value=None) as lookup:
    for rc in (1, 137):
        r.ended, r.rc = True, rc
        assert not w.switch("next") and not lookup.called and r.rc == rc
    r.ended = False
    r.lease_unknown = True
    assert not w.switch("next") and not lookup.called
    r.lease_unknown = False
    w.pending_exits = {"other": ("prev", 200, "release", ())}
    assert not w.switch("next") and not lookup.called
w.t0 = w.changed = 1
w.excl, w.later, w.fail_at, w.idle_since = [], {}, [], 0
r.session_start = "5"
w.pending_exits = {}
h = w.handoff()
for bad in (dict(h, n=2, tasks=h["tasks"] + [dict(h["tasks"][0], pid=1, key="a/c")]), dict(h, n=2, tasks=h["tasks"] + [dict(h["tasks"][0], pid=30, sid=0, key="a/c")]),
            dict(h, pending_missing={"missing": "u"}), dict(h, pending_stopped={"stopped": ["v", 100]})):
    os.environ["TASKQ_HANDOFF"] = json.dumps(bad)
    w.runs.clear()
    with patch.object(c, "say"):
        w.adopt()
    assert not w.runs and w.handoff_error and not w.pending_exits
PY2
rc=$?
check "handoff: launcher origin keys, settlement deferral, and a handoff with any invalid identity or unsettled exit adopted not at all" '[[ $rc == 0 ]]'

# Probe using the actual candidate core and the activated interpreter; it must not launch the Worker.
python3 -c 'import sys; sys.path.insert(0, sys.argv[1]); import consume, json
w = consume.Worker.__new__(consume.Worker)
w.t0 = w.changed = 1
w.excl, w.later, w.fail_at, w.idle_since, w.runs = [], {}, [], 0, {}
print(json.dumps(w.handoff()))' "$HERE" > "$T/probe-handoff.json"
probe="$(TASKQ_CONFIG=$T/cfg-none TASKQ_MACHINE=ws TASKQ_PREFLIGHT_FD=3 TASKQ_HANDOFF_FD=4 TASKQ_HANDOFF_PID=$$ bash "$HERE/worker_start.sh" --probe \
    3>"$T/probe-private.json" 4<"$T/probe-handoff.json" 2>"$T/probe.log")"
rc=$?
if [[ $rc != 0 ]]; then cat "$T/probe.log" >&2; fi
check "worker preflight verifies the real queue imports, dry-reads the handoff once (no separate selftest) and supplies the checked interpreter" \
      '[[ $rc == 0 && $probe == "worker preflight ready" && $(python3 -c "import json, sys; print(json.load(open(sys.argv[1]))[\"handoff\"][\"n\"])" "$T/probe-private.json") == 0 ]] && ! grep -q selftest "$T/probe.log"'
copy_core "$T/badrun"
echo 'if then' >> "$T/badrun/queue/run_task.sh"
TASKQ_CONFIG=$T/cfg-none TASKQ_MACHINE=ws TASKQ_PREFLIGHT_FD=3 bash "$T/badrun/queue/worker_start.sh" --probe 3>"$T/badrun.json" > "$T/badrun.log" 2>&1
rc=$?
check "candidate preflight rejects a bundle whose run_task.sh does not parse" '[[ $rc != 0 ]] && ! grep -q "worker preflight ready" "$T/badrun.log"'
mkdir -p "$T/badpython/bin" "$T/cfg-badpython"
printf '#!/bin/bash\nexit 71\n' > "$T/badpython/bin/python3"
chmod +x "$T/badpython/bin/python3"
printf 'export PATH="%s/bin:$PATH"\n' "$T/badpython" > "$T/badpython/bin/activate"
printf 'MACHINES = {"ws": dict(hostname=r".*", ssh="fake-ws", scheduler="resident", root="%s", worker_env="v", envs={"v": ("venv", "%s")})}\n' "$T/wsroot" "$T/badpython" > "$T/cfg-badpython/machines.py"
TASKQ_CONFIG=$T/cfg-badpython TASKQ_MACHINE=ws bash "$HERE/worker_start.sh" --probe > "$T/badprobe.log" 2>&1
rc=$?
check "candidate preflight rejects an unusable activated Python instead of passing under the previous interpreter" \
      '[[ $rc != 0 ]] && ! grep -q "worker preflight ready" "$T/badprobe.log"'

TASKQ_CONFIG=$T/cfg-a TASKQ_MACHINE=ws TASKQ_HANDOFF='{}' TASKQ_WORKER_ORIGIN=1 TASKQ_WORKER_ORIGIN_PATH=$PATH \
    TASKQ_CHECKED_WORKER_PY=$(command -v python3) PATH="$T/a/bin:$PATH" \
    bash "$T/ws/queue/worker_start.sh" --prepared > "$T/prepared.out" 2>&1
rc=$?
check "prepared launcher reuses the environment it checked rather than restoring another PATH" \
      '[[ $rc == 0 && $(cat "$T/prepared.out") == "$T/a/bin:$first_path" ]]'

fi

# GPU pad reports how much memory can be reclaimed while its record is fresh.
if want gpu; then
PADBASE=$T/pad
pad_now() { python3 -c 'import sys; sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[1] + "/consumers"); import gpu_pad
print(gpu_pad.pad_now(sys.argv[2]))' "$HERE" "$PADBASE"; }
echo 12000 > "$PADBASE.mib"
check "pad_now: <base>.mib just updated, use it" '[[ $(pad_now) == 12000 ]]'
touch -d "-2 minutes" "$PADBASE.mib"
check "pad_now: <base>.mib not updated for over 60 seconds (pad gone), counts as 0" '[[ $(pad_now) == 0 ]]'
fi

finish

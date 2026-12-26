#!/bin/bash
# Tests for run_task.sh: the command recipe, a temp data dir, fake envs activated from the test machine table (testdata/config), no GPU.
#   bash queue/test_run_task.sh
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$HERE/testdata/fixture.sh"
base=$(mktemp -d)
trap 'rm -rf "${base:?}"' EXIT
T=$base/data
mkdir "$T"
export TASKQ_DATA=$T TASK_JOBTAG=test-1
unset TASK_PART
unset CUDA_VISIBLE_DEVICES SLURM_JOB_ID
ok=1
check() { if eval "$2"; then echo "PASS:$1"; else echo "FAIL:$1"; ok=0; fi; }
R="bash $HERE/run_task.sh"

python3 "$HERE/testdata/sample.py" run key=toy/a 'cmd=echo "venv=${DEMO_ACTIVE_VENV:-none}"; touch $TASKQ_DATA/toy/a/DONE' env=base out=toy/a 'done=["DONE"]' > "$T/o1"; rc=$?
L=$T/logs/tasks/toy__a__test-1_part1.log
check "done: exit 0" "(( rc == 0 ))"
check "the first part log line records job, task, env and code" "head -1 '$L' | grep -q '^job test-1_1 @ .*task=toy/a, part 1, env base, code '"
check "the command runs in the base env (machine table: local base is venv base0)" "grep -q '^venv=base0$' '$L'"
check "the log ends with done" "tail -1 '$L' | grep -q '^DONE'"
python3 "$HERE/testdata/sample.py" run key=toy/a 'cmd=false' env=base out=toy/a 'done=["DONE"]' > "$T/o2"; rc=$?
check "already done: not run again, exit 0" "(( rc == 0 )) && grep -q 'already done' '$T/o2'"
python3 "$HERE/testdata/sample.py" run key=toy/b 'cmd=true' env=base out=toy/b 'done=["DONE"]' > /dev/null; rc=$?
check "command exited normally but training did not finish: exit 3" "(( rc == 3 ))"
python3 "$HERE/testdata/sample.py" run key=toy/c 'cmd=echo run >> $TASKQ_DATA/toy/c/n; exit 7' env=base out=toy/c 'done=["DONE"]' > /dev/null; rc=$?
check "training fails: run once, exit 1, the command exit code is in the log" "(( rc == 1 )) && (( \$(wc -l < '$T/toy/c/n') == 1 )) && grep -q 'exit 7' $T/logs/tasks/toy__c__test-1_part1.log"
python3 "$HERE/testdata/sample.py" run key=toy/f 'cmd=exit 2' env=base out=toy/f 'done=["DONE"]' > /dev/null; rc=$?
check "training command exits 2: run_task exits 1 (2 is only for bad spec or env)" "(( rc == 1 )) && grep -q 'exit 2' $T/logs/tasks/toy__f__test-1_part1.log"
python3 "$HERE/testdata/sample.py" run key=toy/g 'cmd=kill -KILL $$' env=base out=toy/g 'done=["DONE"]' > /dev/null; rc=$?
check "training command killed by a signal: exit code passed through (137)" "(( rc == 137 ))"
env -u TASK_JOBTAG python3 "$HERE/testdata/sample.py" run key=toy/j 'cmd=touch $TASKQ_DATA/toy/j/ran' env=base out=toy/j 'done=["DONE"]' > /dev/null 2> "$T/oj"; rc=$?
check "TASK_JOBTAG not set (not started by a worker): exit 2, command not run" "(( rc == 2 )) && [[ ! -e $T/toy/j/ran ]] && grep -q 'TASK_JOBTAG is not set' $T/oj"
python3 "$HERE/testdata/sample.py" run key=toy/d 'cmd=true' env=nosuchenv out=toy/d 'done=["DONE"]' > /dev/null 2>&1; rc=$?
check "env missing on this machine: exit 2" "(( rc == 2 ))"
$R toy ds=D101_alpha frag=0 variantt=x > /dev/null 2>&1; rc=$?
check "bad params: exit 2" "(( rc == 2 ))"
SP=$(python3 "$HERE/testdata/sample.py" spec key=toy/s 'cmd=touch {data}/toy/s/DONE' env=base out=toy/s 'done=["DONE"]')
mkdir -p "$T/noplug"; TASKQ_PLUGINS=$T/noplug $R --spec "$SP" > /dev/null; rc=$?
check "--spec: run the spec resolved by the hub, without the recipe plugin on the executor" "(( rc == 0 )) && [[ -e $T/toy/s/DONE ]] && head -1 $T/logs/tasks/toy__s__test-1_part1.log | grep -q 'task=toy/s'"
printf '%s\n' 's=$(< /proc/$$/stat); read -ra f <<< "${s##*) }"; echo "$$ ${f[19]}" > "$TASKQ_DATA/toy/sid.want"; touch "$TASKQ_DATA/toy/sid/DONE"' > "$T/sid.sh"
SPI=$(python3 "$HERE/testdata/sample.py" spec key=toy/sid "cmd=. $T/sid.sh" env=base out=toy/sid 'done=["DONE"]')
TASKQ_SESSION_FD=9 $R --spec "$SPI" 9> "$T/sid.got" > /dev/null; rc=$?
check "the launcher reports the session leader's number with its birth, as the leader reads them itself" \
  "(( rc == 0 )) && [[ -s $T/sid.got ]] && cmp -s $T/sid.got $T/toy/sid.want && grep -Eq '^[0-9]+ [0-9]+\$' $T/sid.got"
for fail in unreadable short closed; do
    sed "s@/proc/\\\$\\\$/stat@$T/birth@" "$HERE/run_task.sh" > "$T/runner-$fail"
    # Keep the same source tree while replacing only the supervisor's stat input.
    sed -i "s|^HERE=.*|HERE=$HERE|" "$T/runner-$fail"
    [[ $fail == short ]] && echo "1 (bash) S 1 2" > "$T/birth"
    spec=$(python3 "$HERE/testdata/sample.py" spec key=toy/$fail "cmd=touch $T/ran-$fail" env=base out=toy/$fail 'done=["DONE"]')
    if [[ $fail == closed ]]; then
        TASKQ_SESSION_FD=9 $R --spec "$spec" 9>&- > /dev/null
    else
        TASKQ_SESSION_FD=9 bash "$T/runner-$fail" --spec "$spec" 9> "$T/sid-$fail" > /dev/null
    fi
    rc=$?
    check "$fail session publication prevents user code" "(( rc != 0 )) && [[ ! -e $T/ran-$fail && ! -s $T/sid-$fail ]]"
done
$R --spec '{"key": "x"}' > /dev/null 2>&1; rc=$?
check "--spec with missing fields: exit 2" "(( rc == 2 ))"
check "bad spec: the reason goes into the task's part log (header line as usual)" "head -1 $T/logs/tasks/x__test-1_part1.log | grep -q 'task=x,' && grep -q 'not started: bad task spec: .' $T/logs/tasks/x__test-1_part1.log"
check "missing env: the reason goes into the part log" "grep -q 'not started: this machine has no env nosuchenv' $T/logs/tasks/toy__d__test-1_part1.log"
SPV=$(python3 -c 'import json, sys
s = json.loads(sys.argv[1]); s.update(key="toy/v1", out="toy/v1", vars={"A; touch " + sys.argv[2] + "; B": "1"}); print(json.dumps(s))' "$SP" "$T/pwned")
$R --spec "$SPV" > /dev/null 2>&1; rc=$?
check "a vars name that is not a shell variable name: exit 2, none of it runs" "(( rc == 2 )) && [[ ! -e $T/pwned ]] && grep -q 'not started: bad task spec: .*vars name' $T/logs/tasks/toy__v1__test-1_part1.log"
python3 "$HERE/testdata/sample.py" run key=toy/v2 'cmd=printf %s "$V" > $TASKQ_DATA/toy/v2.txt; touch $TASKQ_DATA/toy/v2/DONE' env=base out=toy/v2 'done=["DONE"]' \
  "vars={\"V\": \"\$(touch $T/pwned) \`touch $T/pwned\` ; it's\"}" > /dev/null; rc=$?
check "vars values reach the command literally (run_task.sh evaluates quoted shell lines)" "(( rc == 0 )) && [[ ! -e $T/pwned && \$(cat $T/toy/v2.txt) == \"\\\$(touch $T/pwned) \\\`touch $T/pwned\\\` ; it's\" ]]"
# --stdin (how a worker starts it): the arguments as a JSON list on stdin, handed on to spec.py on stdin; no command line holds the
#   spec. python3 on PATH is a spy that records the command line of every python3 run_task.sh starts
mkdir -p "$T/spy"
printf '#!/bin/bash\nprintf "%%s\\n" "$*" >> %q\nexec %q "$@"\n' "$T/spy.log" "$(command -v python3)" > "$T/spy/python3"; chmod +x "$T/spy/python3"
SPS=$(python3 "$HERE/testdata/sample.py" spec key=toy/st 'cmd=printf %s "$TOKEN" > {data}/toy/st.txt; touch {data}/toy/st/DONE' env=base out=toy/st \
      'done=["DONE"]' 'vars={"TOKEN": "s3cr3t-st"}')
printf '%s' "$SPS" > "$T/st.json"
: > "$T/spy.log"; PATH=$T/spy:$PATH $R --stdin < "$T/st.json" > /dev/null; rc=$?
check "--stdin: runs the spec from stdin, the command gets its vars" "(( rc == 0 )) && [[ \$(cat $T/toy/st.txt) == s3cr3t-st && -e $T/toy/st/DONE ]]"
check "--stdin: spec.py shell and done get the spec on stdin, no python3 command line holds it" \
  "grep -q 'spec.py shell --stdin' $T/spy.log && grep -q 'spec.py done --stdin' $T/spy.log && ! grep -q s3cr3t $T/spy.log"
python3 -c 'import json; print(json.dumps(["command", "key=toy/st2", "cmd=printf %s \"$TOKEN\" > $TASKQ_DATA/toy/st2.txt; touch $TASKQ_DATA/toy/st2/DONE",
                                           "env=base", "out=toy/st2", "done=[\"DONE\"]", "vars={\"TOKEN\": \"s3cr3t-st2\"}"]))' > "$T/st2.json"
: > "$T/spy.log"; PATH=$T/spy:$PATH $R --stdin < "$T/st2.json" > /dev/null; rc=$?
check "old argument list is refused" "(( rc == 2 ))"
SPS3=$(python3 -c 'import json, sys; s = json.loads(sys.argv[1]); s.update(key="toy/st3", out="toy/st3", cmd="touch {data}/toy/st3/DONE"); print(json.dumps(s))' "$SPS")
: > "$T/spy.log"; PATH=$T/spy:$PATH $R --spec "$SPS3" > /dev/null; rc=$?
check "--spec <JSON> by hand: spec.py still gets it on stdin" "(( rc == 0 )) && [[ -e $T/toy/st3/DONE ]] && grep -q 'spec.py shell --stdin' $T/spy.log && ! grep -q s3cr3t $T/spy.log"
echo '{"key": "st4"}' | $R --stdin > /dev/null 2>&1; rc=$?
check "--stdin with a bad spec: exit 2, the reason in the part log of the key it names" "(( rc == 2 )) && grep -q 'not started: bad task spec: .' $T/logs/tasks/st4__test-1_part1.log"
$R --stdin extra < "$T/st.json" > /dev/null 2>&1; rc=$?
check "--stdin with more arguments: usage, exit 2" "(( rc == 2 ))"
# unreadable disk (spec.py done exits 5): the copy's spec.py exits 5 from done while the FAKE_DONE5 file exists
mkdir -p "$T/core"; cp -r "$HERE" "$T/core/queue"; cp -r "$HERE/../sites" "$T/core/sites"
sed -i '1a import os, sys\nif __name__ == "__main__" and sys.argv[1] in ("done", "failed") and os.path.exists(os.environ.get("FAKE_DONE5", "/nonexistent")): sys.exit(int(os.environ.get("FAKE_DONE_RC", "5")))' "$T/core/queue/spec.py"
R5="env FAKE_DONE5=$T/unreadable python3 $T/core/queue/testdata/sample.py"
touch "$T/unreadable"
$R5 run key=toy/u1 'cmd=touch $TASKQ_DATA/toy/u1/ran' env=base out=toy/u1 'done=["DONE"]' > /dev/null 2>&1; rc=$?
check "unreadable before start: exit 5, command not run, reason in the log" "(( rc == 5 )) && [[ ! -e $T/toy/u1/ran ]] && grep -q 'not started: disk unreadable' $T/logs/tasks/toy__u1__test-1_part1.log"
for status in 2 127 137; do
    FAKE_DONE_RC=$status $R5 run key=toy/u1 'cmd=touch $TASKQ_DATA/unexpected' env=base out=toy/u1 'done=["DONE"]' > /dev/null 2>&1; rc=$?
    check "abnormal completion check ($status) cannot authorize launch" "(( rc == (status == 2 ? 2 : 5) )) && [[ ! -e $T/unexpected ]]"
done
rm -f "$T/unreadable"
# A filesystem fault (ELOOP) must not be treated as a missing input.
mkdir -p "$T/toy/m"
ln -s input "$T/toy/m/input"
for expected in 5 4; do
    python3 "$HERE/testdata/sample.py" run key=toy/m 'cmd=touch $TASKQ_DATA/unexpected' env=base out=toy/m 'done=["DONE"]' \
        'mounted={"virtual":false,"mounts":[{"source":"/fixture","target":"input","mode":"ro"}]}' > /dev/null 2>&1; rc=$?
    check "read-only mount unreadable (5) or missing (4), expected $expected" "(( rc == expected )) && [[ ! -e $T/unexpected ]]"
    rm -f "$T/toy/m/input"
done
$R5 run key=toy/u2 "cmd=touch $T/unreadable; exit 1" env=base out=toy/u2 'done=["DONE"]' > /dev/null 2>&1; rc=$?
check "unreadable after the command: exit 5 (not treated as not done)" "(( rc == 5 )) && grep -q 'disk unreadable, cannot tell whether training finished' $T/logs/tasks/toy__u2__test-1_part1.log && ! grep -q 'not done' $T/logs/tasks/toy__u2__test-1_part1.log"
rm -f "$T/unreadable"
# desc: all descendants of a process; started: wait for a descendant whose command line is exactly $2 (up to 60 seconds) and print descendants whose command line contains $2
desc() { local c; for c in $(pgrep -P "$1"); do echo "$c"; desc "$c"; done; }
started() {
    local p n
    for (( n = 0; n < 600; n++ )); do
        for p in $(desc "$1"); do
            if [[ $(ps -o args= -p "$p" 2> /dev/null) == "$2" ]]; then
                for p in $(desc "$1"); do ps -o args= -p "$p" 2> /dev/null | grep -qF "$2" && echo "$p"; done
                return 0
            fi
        done
        sleep 0.1
    done
    return 1
}
python3 "$HERE/testdata/sample.py" run key=toy/e 'cmd=sleep 300' env=base out=toy/e 'done=["DONE"]' > /dev/null & rp=$!
child=$(started $rp "sleep 300" | tr '\n' ' ')
kill -TERM $rp; wait $rp; rc=$?
for _ in $(seq 10); do ps -o args= -p ${child// /,}0 2> /dev/null | grep -q 'sleep 300' || break; sleep 0.1; done
check "SIGTERM: exit 143, the training process stops too" "(( rc == 143 )) && [[ -n '$child' ]] && ! pgrep -P $rp > /dev/null && ! ps -o args= -p ${child// /,}0 2> /dev/null | grep -q 'sleep 300'"
# training ignores SIGTERM: run_task.sh waits RUN_TASK_STOP_WAIT seconds, SIGKILLs the whole process group, and training is gone when it exits
RUN_TASK_STOP_WAIT=2 python3 "$HERE/testdata/sample.py" run key=toy/i "cmd=trap '' TERM; sleep 307 & wait; sleep 307" env=base out=toy/i 'done=["DONE"]' > /dev/null & rp=$!
kids=$(started $rp "sleep 307" | tr '\n' ' ')
kill -TERM $rp; wait $rp; rc=$?
check "training ignores SIGTERM: forced stop, no training processes left when run_task.sh exits" "(( rc == 143 )) && [[ -n '$kids' ]] && ! ps -o pid= -p ${kids// /,}0 2> /dev/null | grep -q . && grep -q forcing $T/logs/tasks/toy__i__test-1_part1.log"
# training never outlives its task. gone_in: within $1 seconds none of the pids is alive (zombies count as gone)
gone_in() {
    local n p a
    for (( n = 0; n < $1 * 10; n++ )); do
        a=0; for p in "${@:2}"; do [[ $(ps -o stat= -p "$p" 2> /dev/null) == [^Z]* ]] && a=1; done
        (( a )) || return 0
        sleep 0.1
    done
    return 1
}
printf '#!/bin/bash\n"$@" > /dev/null &\nwait\n' > "$T/boss.sh"  # a stand-in worker: starts run_task.sh and waits
RUN_TASK_BOSS_POLL=1 bash "$T/boss.sh" python3 "$HERE/testdata/sample.py" run key=toy/k1 'cmd=sleep 317' env=base out=toy/k1 'done=["DONE"]' & boss=$!
kids=$(started $boss "sleep 317" | tr '\n' ' '); rt=$(pgrep -P $boss)
kill -KILL $boss; wait $boss 2> /dev/null
check "the worker is killed (SIGKILL): run_task.sh notices it has another parent and stops the training" "[[ -n '$kids' && -n '$rt' ]] && gone_in 20 $rt $kids && grep -q 'the worker that started this task is gone' $T/logs/tasks/toy__k1__test-1_part1.log"
RUN_TASK_BOSS_POLL=1 python3 "$HERE/testdata/sample.py" run key=toy/k2 'cmd=sleep 318' env=base out=toy/k2 'done=["DONE"]' > /dev/null & rp=$!
kids=$(started $rp "sleep 318" | tr '\n' ' ')
kill -KILL $rp; wait $rp 2> /dev/null
check "run_task.sh itself is killed (SIGKILL): its watcher stops the training" "[[ -n '$kids' ]] && gone_in 20 $kids && grep -q 'run_task.sh is gone' $T/logs/tasks/toy__k2__test-1_part1.log"
python3 "$HERE/testdata/sample.py" run key=toy/l 'cmd=sleep 319 & echo $! > $TASKQ_DATA/toy/l/pid; touch $TASKQ_DATA/toy/l/DONE' env=base out=toy/l 'done=["DONE"]' > /dev/null; rc=$?
lp=$(cat "$T/toy/l/pid" 2> /dev/null)
check "the command exits leaving a background process: it is stopped, done as usual" "(( rc == 0 )) && [[ -n '$lp' ]] && gone_in 5 $lp && grep -q 'left processes in its session' $T/logs/tasks/toy__l__test-1_part1.log"

is_machine() { [[ $(TASKQ_MACHINE=$1 python3 "$HERE/../sites/mtab.py" whoami) == "$1" ]]; }
check "test machine table: TASKQ_MACHINE resolves to site-res / hub / site-slurm" "is_machine site-res && is_machine hub && is_machine site-slurm"

# the task's command sees the core: TASKQ_LIB = the core's queue/, the core's bin/ first on PATH; TASKQ_PROGRESS = its progress file
python3 "$HERE/testdata/sample.py" run key=toy/lib 'cmd=echo "$TASKQ_LIB|${PATH%%:*}" > $TASKQ_DATA/toy/lib.txt; echo "$TASKQ_PROGRESS" > $TASKQ_DATA/toy/lib.pf; echo "$TASKQ_TASK" > $TASKQ_DATA/toy/lib.key; touch $TASKQ_DATA/toy/lib/DONE' env=base out=toy/lib 'done=["DONE"]' > /dev/null; rc=$?
check "task env: TASKQ_LIB and the core's bin/ first on PATH" "(( rc == 0 )) && [[ \$(cat $T/toy/lib.txt) == \"$(cd "$HERE" && pwd)|$(cd "$HERE/.." && pwd)/bin\" ]]"
check "task env: TASKQ_PROGRESS = PROGRESS.json in its out dir" "[[ \$(cat $T/toy/lib.pf) == $T/toy/lib/PROGRESS.json ]]"
check "task env: TASKQ_TASK = the task's key" "[[ \$(cat $T/toy/lib.key) == toy/lib ]]"

TASK_PART=2 python3 "$HERE/testdata/sample.py" run key=toy/o2 'cmd=touch $TASKQ_DATA/toy/o2/DONE' env=base out=toy/o2 'done=["DONE"]' > /dev/null; rc=$?
check "new worker: TASK_PART=2 -> _part2.log, the first line says part 2" "(( rc == 0 )) && head -1 $T/logs/tasks/toy__o2__test-1_part2.log | grep -q 'part 2'"
SPW=$(python3 -c 'import json, sys
sys.path.insert(0, sys.argv[1])
import pipeline
st = [dict(command="pwd > where.txt && rm gone.txt && echo {data} > made.txt", env="base", name=None, resources={"gpu":False})]
print(json.dumps(pipeline.execution_spec("/nowhere/wsx", dict(steps=st, mounted=dict(virtual=False, mounts=[])), 1)))' "$HERE" "$T")
W=$T/$(python3 -c 'import sys,json;print(json.loads(sys.argv[1])["out"])' "$SPW")
mkdir -p "$W" && touch "$W/gone.txt"
python3 "$HERE/testdata/launch.py" "$SPW" "$HERE/run_task.sh" > /dev/null; rc=$?
check "workspace step: runs its commands in its copy (TASK_OUT), not the repo; no completion marker in the copy" \
  "(( rc == 0 )) && [[ \$(cat $W/where.txt) == $W && ! -e $W/gone.txt && ! -e $W/.taskq/done/1 && \$(cat $W/made.txt) == '{data}' ]]"
SPW2=$(python3 -c 'import json, sys
sys.path.insert(0, sys.argv[1])
import pipeline
st = [dict(command="echo \"${DEMO_JOB:-none}/${DEMO_ACTIVE_VENV:-none}/$MINE/$WHERE\" > seen.txt", env=None, name=None, resources={"gpu":False})]
sp = pipeline.execution_spec("/nowhere/wsy", dict(steps=st, mounted=dict(virtual=False, mounts=[])), 1)
sp["vars"] = {"MINE": "x y", "WHERE": "{data}/w"}
print(json.dumps(sp))' "$HERE" "$T")
W=$T/$(python3 -c 'import sys,json;print(json.loads(sys.argv[1])["out"])' "$SPW2")
mkdir -p "$W"
env -u DEMO_ACTIVE_VENV DEMO_JOB=job TASKQ_MACHINE=site-res python3 "$HERE/testdata/launch.py" "$SPW2" "$HERE/run_task.sh" > /dev/null; rc=$?
check "workspace step inherits job variables, expands its own vars and activates nothing without an env" \
  "(( rc == 0 )) && [[ \$(cat $W/seen.txt) == 'job/none/x y/$T/w' ]]"
SPW3=$(python3 -c 'import json, sys
s = json.loads(sys.argv[1])
s.update(cmd="echo \"$TASK_CMD:$ACT:$RUN_DIR\" > seen.txt; exit 7", vars={"TASK_CMD":"true", "ACT":"false", "RUN_DIR":"/"})
print(json.dumps(s))' "$SPW2")
owner="$base/state/copies/${W##*/}"
python3 "$HERE/testdata/launch.py" "$SPW3" "$HERE/run_task.sh" > /dev/null; rc=$?
check "command variables cannot replace launcher parameters" \
  "(( rc == 1 )) && [[ \$(cat $W/seen.txt) == true:false:/ && ! -e $W/.taskq/done/1 ]]"
# A new process group in the same training session survives group kills. Simulate
# a session-wide kill which did not actually stop it.
printf '#!/bin/bash\nexit 0\n' > "$T/spy/pkill"; chmod +x "$T/spy/pkill"
linger=$(python3 -c 'import json, sys
s = json.loads(sys.argv[1])
s["cmd"] = "set -m; sleep 15 & echo $! > held"
print(json.dumps(s))' "$SPW2")
RUN_TASK_STOP_WAIT=0 PATH=$T/spy:$PATH python3 "$HERE/testdata/launch.py" "$linger" "$HERE/run_task.sh" > /dev/null; rc=$?
held=$(cat "$W/held")
check "training still live after the force kill leaves completion pending" \
  "(( rc == 5 )) && kill -0 $held && [[ ! -e $W/.taskq/done/1 ]] && grep -q launch "$owner""
kill -KILL "$held" 2> /dev/null
rm -f "$W/held"
linger=$(python3 -c 'import json, sys
s = json.loads(sys.argv[1])
s["cmd"] = "set -m; (sleep 15 & echo $! > held); trap \"\" TERM; sleep 30 & wait"
print(json.dumps(s))' "$SPW2")
RUN_TASK_STOP_WAIT=0 PATH=$T/spy:$PATH python3 "$HERE/testdata/launch.py" "$linger" "$HERE/run_task.sh" > /dev/null & rp=$!
for _ in $(seq 100); do [[ -s $W/held ]] && break; sleep 0.1; done
held=$(cat "$W/held")
kill -TERM $rp; wait $rp; rc=$?
check "a stop whose training survives the force kill leaves completion pending, not failed" \
  "(( rc == 5 )) && kill -0 $held && [[ ! -e $W/.taskq/done/1 ]] && grep -q launch "$owner" && grep -q 'cannot confirm' $T/logs/tasks/*part1.log"
kill -KILL "$held" 2> /dev/null
echo 'def session_state(sid): return None' >> "$T/core/queue/common.py"
python3 "$HERE/testdata/launch.py" "$SPW2" "$T/core/queue/run_task.sh" > /dev/null; rc=$?
check "unknown session state leaves completion pending" "(( rc == 5 )) && [[ ! -e $W/.taskq/done/1 ]] && grep -q launch "$owner""
(( ok )) && echo "all pass" || { echo "failed"; exit 1; }

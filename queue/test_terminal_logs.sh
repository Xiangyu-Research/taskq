#!/bin/bash
# Local worker-entry and reader fixture: no real task, machine, network or GPU.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/testdata/fixture.sh"
D=$(mktemp -d)
trap 'rm -rf "${D:?}"' EXIT
export TASKQ_DATA=$D TASK_JOBTAG=fixture-logs
unset TASK_PART SLURM_JOB_ID CUDA_VISIBLE_DEVICES
RUN=(bash "$HERE/run_task.sh")

python3 "$HERE/testdata/sample.py" run key=fixture/done 'cmd=printf hello; touch {data}/fixture/done/DONE' env=base out=fixture/done 'done=["DONE"]' >/dev/null || exit 1
python3 "$HERE/testdata/sample.py" run key=fixture/failed 'cmd=printf problem; exit 7' env=base out=fixture/failed 'done=["DONE"]' >/dev/null
[[ $? == 1 ]] || exit 1
python3 "$HERE/testdata/sample.py" run key=fixture/wait 'cmd=printf "DONE preparing"' env=base out=fixture/wait 'done=["DONE"]' >/dev/null
[[ $? == 3 ]] || exit 1
python3 "$HERE/testdata/sample.py" run key=fixture/missing 'cmd=touch {data}/fixture/missing/should-not-run' env=base out=fixture/missing 'done=["DONE"]' 'inputs=["fixture/unavailable.txt"]' >/dev/null
[[ $? == 4 && ! -e "$D/fixture/missing/should-not-run" ]] || exit 1
python3 "$HERE/testdata/sample.py" run key=fixture/again 'cmd=printf first' env=base out=fixture/again 'done=["DONE"]' >/dev/null
[[ $? == 3 ]] || exit 1
python3 "$HERE/testdata/sample.py" run key=fixture/again 'cmd=printf second; touch {data}/fixture/again/DONE' env=base out=fixture/again 'done=["DONE"]' >/dev/null || exit 1
python3 "$HERE/testdata/sample.py" run key=fixture/stopped 'cmd=printf active; touch {data}/fixture/stopped/started; sleep 30' env=base out=fixture/stopped 'done=["DONE"]' >/dev/null &
runner=$!
for ((i=0; i<300; i++)); do
    [[ ! -f "$D/fixture/stopped/started" ]] || break
    sleep .08
done
if [[ ! -f "$D/fixture/stopped/started" ]]; then
    kill -TERM "$runner" 2>/dev/null
    wait "$runner"
    exit 1
fi
kill -TERM "$runner"
wait "$runner"
[[ $? == 143 ]] || exit 1
PYTHONPATH="$HERE${PYTHONPATH:+:$PYTHONPATH}" python3 - "$D" <<'PY'
import sys
import tasklog
import spec
D = sys.argv[1]
for case, state, rc in (("done", "done", 0), ("failed", "failed", 7), ("wait", "not_done", 0), ("missing", "not_started", None)):
    found = tasklog.attempts(f"fixture/{case}", D)
    assert len(found) == 1 and found[0]["state"] == state and found[0]["exit"] == rc, found
    print(f"PASS: actual worker entry and reader agree for {case}: {state}")
again = tasklog.attempts("fixture/again", D)
assert [x["state"] for x in again] == ["not_done", "done"], again
print("PASS: two attempts writing to the same log preserve both terminal records")
stopped = tasklog.attempts("fixture/stopped", D)
assert len(stopped) == 1 and (stopped[0]["state"], stopped[0]["exit"], stopped[0]["note"]) == ("ended", 143, "stopped by the worker"), stopped
print("PASS: a synthetic stopped worker writes its terminal record before exiting")
a = {x["name"]: x["trained"] for x in spec.seg_logs(D)}
assert a['fixture__done__fixture-logs_part1.log'] and not a['fixture__wait__fixture-logs_part1.log'], a
print("PASS: ordinary application output beginning with DONE does not set a trained marker")
PY

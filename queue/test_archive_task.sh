#!/bin/bash
# Tests for archive_task.sh: the store (data dir TASKQ_DATA) and backup machine are temp dirs, fake ssh runs locally, the file
# server listens on 127.0.0.1 only, nothing goes online.
#   bash queue/test_archive_task.sh
set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$HERE/testdata/fixture.sh"
T=$(mktemp -d)
stop_srv() { local p; p=$(cat "$T/tunnel_srv/serve.pid" 2> /dev/null) && kill "$p" 2> /dev/null; }
trap 'stop_srv; chmod -R u+w "${T:?}" 2> /dev/null; rm -rf "${T:?}"' EXIT
ok=1
check() { if eval "$2"; then echo "PASS:$1"; else echo "FAIL:$1"; ok=0; fi; }

mkdir -p "$T/config" "$T/bin" "$T/home"
cp -r "$TASKQ_CONFIG/." "$T/config/"
python3 - "$T" << 'EOF'
import sys
t = sys.argv[1]
p = f"{t}/config/machines.py"
s = open(p).read()
inj = f"""
import socket
MACHINES["hub"].update(hostname=re.escape(socket.gethostname().split(".")[0]), backup_host="physical", data={t + '/hub'!r})
MACHINES["physical"] = dict(hostname="physical-host", ssh=None)
MACHINES["site-slurm"].update(ssh="t-backup", backup={t + '/bk'!r})
"""
open(p, "w").write(s + inj)
EOF
# fake ssh; $T/fail holds error (every MD5 of final.ckpt on the backup is wrong) or silent (the transfer on the backup claims
# every file was already there and transfers nothing)
cat > "$T/bin/ssh" << EOF
#!/bin/bash
while [[ \${1:-} == -* ]]; do case \$1 in -o|-p|-i|-l) shift 2 ;; *) shift ;; esac; done
case \${1:-} in site-slurm|t-backup) ;; *) echo "fake ssh: unknown machine \${1:-}" >&2; exit 255 ;; esac
shift
mode=\$(cat "$T/fail" 2> /dev/null)
[[ \$mode == error ]] && export TUNNEL_TEST_BADMD5=\$(cat "$T/badrel")
if [[ \$mode == silent && \$* =~ nohup\ bash\ ([^ ]+)/run\.sh ]]; then
    wd=\${BASH_REMATCH[1]}
    cd "\$HOME" && cd "\$wd" && python3 -c 'import json; [print(json.dumps([f[0], "="])) for f in json.load(open("plan.json"))["files"]]' > results.v2.jsonl && touch done
    exit 0
fi
cd "\$HOME" && exec bash -c "\$*"
EOF
chmod +x "$T/bin/ssh"
PORT=$(python3 -c 'import sys; sys.path.insert(0, sys.argv[1]); import fixture; print(fixture.free_port(12000, 14000))' "$HERE/testdata")
export TASKQ_CONFIG=$T/config HOME=$T/home PATH=$T/bin:$PATH TASKQ_DATA=$T/hub TASKQ_STATE=$T/state TASKQ_DIR=$T/taskq \
       TUNNEL_URL=http://127.0.0.1:$PORT TUNNEL_BIND=127.0.0.1:$PORT TUNNEL_LOCK=$T/lock TUNNEL_IDLE=3 TUNNEL_POLL=0.1 \
       TASKQ_SSH=$T/bin/ssh

BKD=$T/bk/physical$T/hub
KEY=D101_alpha/V_save/0 OUT=results/D101_alpha/V_save__PlanM__full/frag_0 SAFE=D101_alpha__V_save__0
echo "$OUT/final.ckpt" > "$T/badrel"
GOOD=$(head -c 20000 /dev/urandom | base64)
# archive spec: the one the hub resolved and sent to the store through site_ops archive (spec.sendable)
SPEC=$(cd "$HERE" && python3 -c 'import sys, json; sys.path.insert(0, "."); import spec as S; print(json.dumps(S.sendable(S.lookup(sys.argv[1]))))' "$KEY")
NOARC=$(python3 -c 'import sys, json; s = json.loads(sys.argv[1]); s["archive"] = False; print(json.dumps(s))' "$SPEC")
# set up each scenario again: a task trained and fetched on the store, backup machine empty
world() {
    rm -rf "$T/hub" "$T/bk" "$T/fail"
    mkdir -p "$T/hub/$OUT/check" "$T/hub/logs/tasks" "$T/bk"
    echo '{"a": 1}' > "$T/hub/$OUT/check/summary.json"
    echo val > "$T/hub/$OUT/check/val.dat"
    echo "$GOOD" > "$T/hub/$OUT/final.ckpt"
    echo log > "$T/hub/$OUT/train_log_1.txt"
    echo '{}' > "$T/hub/$OUT/MANIFEST.json"
    echo plans > "$T/hub/$(dirname "$OUT")/plans.json"
    echo seg > "$T/hub/logs/tasks/${SAFE}__w-1_part1.log"
    echo other > "$T/hub/logs/tasks/${SAFE}__x__w-1_part1.log"  # another task with a longer key (D101_alpha/V_save/0/x)
    touch -d '2026-11-01 10:00' "$T/hub/$OUT/final.ckpt" "$T/hub/$OUT/check/val.dat"
}
half() {  # final.ckpt is only half there on the backup (left by an interrupted transfer), everything else is there
    mkdir -p "$BKD/$OUT"
    cp -a "$T/hub/$OUT/." "$BKD/$OUT/"
    head -c 1000 "$T/hub/$OUT/final.ckpt" > "$BKD/$OUT/final.ckpt"
    touch -d '2026-11-02 10:00' "$BKD/$OUT/final.ckpt"
}
A() { bash "$HERE/archive_task.sh" --spec "$SPEC" "$@"; }

world
A --dry-run > "$T/o0" 2>&1; rc=$?
check "dry-run: exit 0, nothing written to the backup, says what it would copy" "(( rc == 0 )) && [[ -z \$(ls -A '$T/bk') ]] && grep -q 'would copy 7 of 7 files' '$T/o0' && grep -q final.ckpt '$T/o0'"

world
mkdir -p "$BKD"
echo keep > "$BKD/history"
A > "$T/o1" 2>&1; rc=$?
check "archive uses the physical host and full path, preserving destination-only files" '[[ ! -e $T/bk/hub && $(cat "$BKD/history") == keep ]]'
check "normal: exit 0, backup matches the store with the same mtimes; a longer-key task's part log is not included" "(( rc == 0 )) && diff -r '$T/hub/$OUT' '$BKD/$OUT' > /dev/null && [[ \$(stat -c %Y '$BKD/$OUT/final.ckpt') == \$(stat -c %Y '$T/hub/$OUT/final.ckpt') ]] && cmp -s '$T/hub/logs/tasks/${SAFE}__w-1_part1.log' '$BKD/logs/tasks/${SAFE}__w-1_part1.log' && [[ -f $BKD/results/D101_alpha/V_save__PlanM__full/plans.json && ! -e $BKD/logs/tasks/${SAFE}__x__w-1_part1.log ]]"
A --dry-run > "$T/o1b" 2>&1; rc=$?
check "dry-run after a backup: nothing to copy" "(( rc == 0 )) && grep -q 'would copy 0 of 7 files' '$T/o1b'"

world
bash "$HERE/archive_task.sh" hub "$KEY" > "$T/o2" 2>&1; rc=$?
check "usage other than --spec: exit 2, nothing written to the backup" "(( rc == 2 )) && grep -q usage '$T/o2' && [[ -z \$(ls -A '$T/bk') ]]"
bash "$HERE/archive_task.sh" --spec "$NOARC" > "$T/o2" 2>&1; rc=$?
check "archive off in the spec: exit 2, nothing written to the backup" "(( rc == 2 )) && [[ -z \$(ls -A '$T/bk') ]]"
bash "$HERE/archive_task.sh" --spec '{"key": 1' > "$T/o2" 2>&1; rc=$?
check "spec is not JSON: exit 2" "(( rc == 2 )) && grep -q 'bad spec' '$T/o2'"
rm "$T/hub/$OUT/final.ckpt"
A > "$T/o2" 2>&1; rc=$?
check "not fully fetched on the store (missing a done file): exit 1, nothing written to the backup" "(( rc == 1 )) && [[ -z \$(ls -A '$T/bk') ]]"

world
# Fail midway through enumeration even as root, then retry against the same store.
mkdir -p "$T/fault"
cat > "$T/fault/sitecustomize.py" << 'PY'
import os
scan = os.scandir
def fault(path):
    if path == os.path.join(os.environ["TASKQ_DATA"], os.environ["FAULT_DIR"]):
        raise PermissionError("unreadable output")
    return scan(path)
os.scandir = fault
PY
PYTHONPATH="$T/fault" FAULT_DIR="$OUT/check" A > "$T/scan" 2>&1; rc=$?
check "unreadable subtree: no backup or markers written" '(( rc != 0 )) && grep -q "unreadable output" "$T/scan" && [[ -z $(ls -A "$T/bk") ]]'
A > "$T/retry" 2>&1; rc=$?
check "retry after scan error copies the full tree" '(( rc == 0 )) && diff -r "$T/hub/$OUT" "$BKD/$OUT"'

world; half
A > "$T/o3" 2>&1; rc=$?
check "half a file with the same name on the backup: completed and verified, exit 0" "(( rc == 0 )) && cmp -s '$T/hub/$OUT/final.ckpt' '$BKD/$OUT/final.ckpt'"

world; half; echo error > "$T/fail"
A > "$T/o4" 2>&1; rc=$?
check "completing a half file fails: exit non-zero" "(( rc != 0 ))"

world; echo "$OUT/check/val.dat" > "$T/badrel"; echo error > "$T/fail"
A > "$T/o4b" 2>&1; rc=$?
echo "$OUT/final.ckpt" > "$T/badrel"
check "a data file fails: exit 1, markers (done files, manifest) not written on the backup" "(( rc == 1 )) && [[ -f $BKD/$OUT/train_log_1.txt && ! -e $BKD/$OUT/final.ckpt && ! -e $BKD/$OUT/check/summary.json && ! -e $BKD/$OUT/MANIFEST.json ]]"

world; half; rm "$BKD/$OUT/check/val.dat"; echo silent > "$T/fail"
A > "$T/o5" 2>&1; rc=$?
check "backup missing a file and holding a half file, transfer silently did nothing: verify catches it, exit 1" "(( rc == 1 )) && grep -q 'differs' '$T/o5' && grep -q 'val.dat' '$T/o5' && grep -q 'final.ckpt' '$T/o5'"

# run through site_ops.py archive on the store (the hub's relay.py archive uses this): the data dir is the data argument, not the outer TASKQ_DATA
world
OPIN=$(python3 -c 'import sys, json; print(json.dumps(dict(spec=json.loads(sys.argv[1]), data=sys.argv[2])))' "$SPEC" "$T/hub")
OPOUT=$(TASKQ_DATA=$T/nosuch python3 "$HERE/site_ops.py" archive <<< "$OPIN" 2> "$T/o6"); rc=$?
check "site_ops.py archive: backups and verifies, one @@JSON true line" "(( rc == 0 )) && [[ \$OPOUT == '@@JSON true' ]] && diff -r '$T/hub/$OUT' '$BKD/$OUT' > /dev/null"
echo error > "$T/fail"; rm -rf "$T/bk"; mkdir -p "$T/bk"
TASKQ_DATA=$T/nosuch python3 "$HERE/site_ops.py" archive <<< "$OPIN" > "$T/o7" 2>&1; rc=$?
check "site_ops.py archive: transfer fails -> non-zero exit, says archive failed" "(( rc != 0 )) && grep -q 'archive failed' '$T/o7'"
# the spec reaches archive_task.sh and spec.py on stdin, never on a command line: bash and python3 on PATH are spies recording the
#   command line of every start
world
mkdir -p "$T/spy"
for x in bash python3; do
    printf '#!/bin/bash\nprintf "%%s\\n" "$*" >> %q\nexec %q "$@"\n' "$T/spy.log" "$(command -v $x)" > "$T/spy/$x"; chmod +x "$T/spy/$x"
done
OPIN=$(python3 -c 'import sys, json; s = json.loads(sys.argv[1]); s["vars"]["TOKEN"] = "s3cr3t-arc"; print(json.dumps(dict(spec=s, data=sys.argv[2])))' "$SPEC" "$T/hub")
: > "$T/spy.log"; OPOUT=$(TASKQ_DATA=$T/nosuch PATH=$T/spy:$PATH python3 "$HERE/site_ops.py" archive <<< "$OPIN" 2> "$T/o8"); rc=$?
check "site_ops.py archive: the spec goes to archive_task.sh (--spec -) and spec.py (--stdin) on stdin, on no command line" \
  "(( rc == 0 )) && [[ \$OPOUT == '@@JSON true' ]] && grep -q 'archive_task.sh --spec -' $T/spy.log && grep -q 'spec.py outputs --stdin --sh' $T/spy.log && ! grep -q s3cr3t $T/spy.log"
world
A_IN() { bash "$HERE/archive_task.sh" --spec - "$@" <<< "$SPEC"; }
A_IN > "$T/o9" 2>&1; rc=$?
check "archive_task.sh --spec - by hand: the spec read from stdin, backup matches the store" "(( rc == 0 )) && diff -r '$T/hub/$OUT' '$BKD/$OUT' > /dev/null"

(( ok )) && echo "all pass" || { echo "failed"; exit 1; }

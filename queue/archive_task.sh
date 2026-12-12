#!/bin/bash
# Back up a task fetched to the store onto the backup machine (role backup), into <its backup dir>/<the store data dir's name>,
# and verify it. Runs on the store (site_ops.py archive); the data dir is TASKQ_DATA.
#   archive_task.sh --spec <resolved spec JSON>|- [--dry-run]     - : the spec on stdin (a spec never goes on a command line)
# Files: the task's outputs (spec.py outputs): every file under outs, extra files next to out, part logs. They go through
# tunnel.py push (skipped when the backup has the same size and mtime), markers (the manifest, done markers) last, then one listing
# of the backup checks size and mtime of every file. Files only on the backup stay. Exit 1 when not fetched, not copied or different.
set -euo pipefail
USAGE="usage: archive_task.sh --spec <spec JSON>|- [--dry-run]"
[[ ${1:-} == --spec && -n ${2:-} ]] || { echo "$USAGE" >&2; exit 2; }
SPEC=$2 DRY=${3:-}
if [[ $SPEC == - ]]; then SPEC=$(cat); exec < /dev/null; fi
CORE=$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)
M="python3 $CORE/sites/mtab.py"
T=(python3 "$CORE/sync/tunnel.py")
HOST=$($M names store | head -1)
LD=${TASKQ_DATA:?run on the store: TASKQ_DATA is the data dir of the store}
BK=$($M backups | grep -vx "$HOST" | head -1)
[[ -n $BK ]] || { echo "the machine table (machines.py) has no backup machine (role backup) other than $HOST" >&2; exit 2; }
BKD=$($M get "$BK" backup)/$(basename "$($M get "$HOST" data)")
SH=$(python3 "$CORE/queue/spec.py" outputs --stdin --sh <<< "$SPEC") || { echo "bad spec (spec.py outputs failed, above)" >&2; exit 2; }
eval "$SH"
(( ARCHIVE )) || { echo "the recipe for $KEY does not archive (no archive in the spec)" >&2; exit 2; }
SRC=$LD/${OUTS[0]}
log() { echo "$(date '+%F %T') $*"; }
[[ -d $SRC ]] && (cd "$SRC" && eval "$TEST") || { log "this task is not fully fetched on $HOST: $SRC"; exit 1; }
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
python3 "$CORE/queue/spec.py" outputs --stdin <<< "$SPEC" | python3 -c '
import json, os, sys
core, ld, w = sys.argv[1:]
sys.path.insert(0, os.path.join(core, "queue"))
import fnmatch, proto as P
o = json.load(sys.stdin)
out = o["outs"][0]
par = os.path.dirname(out)
def files(d, keep=lambda n: True):
    for top, _, names in os.walk(os.path.join(ld, d)):
        for n in names:
            p = os.path.join(top, n)
            if keep(n) and not n.endswith(".tunnelpart") and os.path.isfile(p):
                yield os.path.relpath(p, ld)
got = {r for d in o["outs"] for r in files(d)}
if par:
    got |= {os.path.join(par, n) for n in os.listdir(os.path.join(ld, par)) if any(fnmatch.fnmatch(n, x) for x in o["extra"])
            and os.path.isfile(os.path.join(ld, par, n))}
if o["logs"]:
    d, b = os.path.split(o["logs"])
    if os.path.isdir(os.path.join(ld, d)):
        got |= {os.path.join(d, n) for n in os.listdir(os.path.join(ld, d)) if n.startswith(b) and P.SAFE not in n[len(b):]}
marks = {os.path.normpath(os.path.join(out, a)) for item in o["done"] for a in item} | {os.path.join(out, P.MANIFEST)}
for name, rels in (("data", got - marks), ("markers", got & marks), ("all", got)):
    with open(os.path.join(w, name), "w") as f:
        f.writelines(r + "\n" for r in sorted(rels))
' "$CORE" "$LD" "$W"
N=$(wc -l < "$W/all")

if [[ $DRY == --dry-run ]]; then
    rc=0; diff=$("${T[@]}" check "$BK" "$LD" "$BKD" "$W/all") || rc=$?
    (( rc == 0 || ${#diff} )) || { log "cannot list the copy on $BK"; exit 1; }
    log "(dry-run) $HOST -> $BK: would copy $(grep -c . <<< "$diff" || true) of $N files"
    [[ -z $diff ]] || head -20 <<< "$diff"
    exit 0
fi
log "1. backup: $N files of ${OUTS[*]} ($HOST -> $BK:$BKD)"
for part in data markers; do
    [[ -s $W/$part ]] || continue
    "${T[@]}" push "$BK" "$LD" "$BKD" "$W/$part" || { log "backup to $BK failed (tunnel.py push exit $?, above)"; exit 1; }
done
log "2. verify (size and mtime of every file on $BK)"
rc=0; diff=$("${T[@]}" check "$BK" "$LD" "$BKD" "$W/all") || rc=$?
(( rc == 0 || ${#diff} )) || { log "cannot list the copy on $BK"; exit 1; }
[[ -z $diff ]] || { log "the copy on $BK differs from $HOST:"; head -20 <<< "$diff"; exit 1; }
log "the copy on $HOST is backed up to $BK and verified"

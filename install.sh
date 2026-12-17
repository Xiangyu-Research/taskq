#!/bin/bash
# Install taskq: clone to ${TASKQ_HOME:-~/.taskq/core}, link ~/.local/bin/taskq to its bin/taskq and its skills into
# ~/.claude/skills (skills/link.sh; only when ~/.claude exists). Repeating is fine:
# an existing install is updated (taskq self update, pulls origin/main).
#   bash install.sh
#   curl -fsSL https://raw.githubusercontent.com/Xiangyu-Research/taskq/main/install.sh | bash
# TASKQ_ORIGIN: clone source (default the GitHub repo).
set -euo pipefail
DEST=${TASKQ_HOME:-$HOME/.taskq/core}
if [[ -z ${TASKQ_HOME:-} && ! -L $DEST && ! -f $DEST/bin/taskq && -f $HOME/.local/share/taskq/bin/taskq ]]; then
    DEST=$HOME/.local/share/taskq
fi
ORIGIN=${TASKQ_ORIGIN:-git@github.com:Xiangyu-Research/taskq.git}
BIN=$HOME/.local/bin
if [[ -d $DEST/.git ]]; then
    python3 "$DEST/bin/taskq" self update || echo "install.sh: update failed, staying on the old version" >&2
else
    parent=$(dirname "$DEST")
    mkdir -p "$parent"
    work=$(mktemp -d "$parent/.taskq-install.XXXXXXXX")
    trap 'rm -rf -- "${work:?}"' EXIT
    installed() { [[ -d $DEST/.git && -f $DEST/bin/taskq ]]; }
    for i in 1 2 3 4 5; do
        installed && break
        [[ ! -e $DEST && ! -L $DEST ]] || { echo "install.sh: $DEST exists and is not a git checkout; move it away first" >&2; exit 1; }
        candidate=$work/try-$i
        if git clone --quiet "$ORIGIN" "$candidate"; then
            # Cooperating installers publish one complete checkout on the same filesystem.
            python3 - "$candidate" "$DEST" "$parent" <<'PY'
import fcntl, os, sys
candidate, dest, parent = sys.argv[1:]
fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
fcntl.flock(fd, fcntl.LOCK_EX)
def valid(path):
    return os.path.isdir(os.path.join(path, ".git")) and os.path.isfile(os.path.join(path, "bin", "taskq"))
if not valid(candidate):
    sys.exit("install.sh: clone is missing the taskq entry point")
if not os.path.lexists(dest):
    os.rename(candidate, dest)
elif not valid(dest):
    sys.exit("install.sh: destination changed during clone; not replacing " + dest)
PY
            break
        fi
        installed && break
        [[ $i == 5 ]] && { echo "install.sh: clone of $ORIGIN failed (5 tries)" >&2; exit 1; }
        sleep $((i * 5))
    done
fi
mkdir -p "$BIN"
ln -sfn "$DEST/bin/taskq" "$BIN/taskq"
bash "$DEST/skills/link.sh" || echo "install.sh: some Claude Code skills were not linked" >&2
echo "taskq $(python3 "$BIN/taskq" self version) -> $BIN/taskq"
case ":$PATH:" in *":$BIN:"*) ;; *) echo "($BIN is not on PATH)" ;; esac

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
DEST=$(python3 -c 'import os,sys;print(os.path.abspath(os.path.expanduser(sys.argv[1])))' "$DEST")
ORIGIN=${TASKQ_ORIGIN:-git@github.com:Xiangyu-Research/taskq.git}
BIN=$HOME/.local/bin
mkdir -p "$BIN"
entry() {
    python3 - "$BIN" "$DEST/bin/taskq" "$HOME" "$1" <<'PYENTRY'
import fcntl, os, sys, tempfile
bin_dir, target, home, action = sys.argv[1:]
path = os.path.join(bin_dir, "taskq")
mark = os.path.join(bin_dir, ".taskq-install-target")
fd = os.open(bin_dir, os.O_RDONLY | os.O_DIRECTORY)
fcntl.flock(fd, fcntl.LOCK_EX)
recorded = None
if os.path.isfile(mark) and not os.path.islink(mark):
    with open(mark, encoding="utf-8") as f:
        recorded = f.read().strip()
elif os.path.lexists(mark):
    sys.exit(f"install.sh: not replacing the installer record {mark}")
known = {os.path.join(home, p, "bin", "taskq") for p in (".taskq/core", ".local/share/taskq")
         if not os.path.islink(os.path.join(home, p))}
if os.path.lexists(path):
    if not os.path.islink(path):
        sys.exit(f"install.sh: not replacing your existing command {path}")
    current = os.path.abspath(os.path.join(bin_dir, os.readlink(path)))
    if current not in known and current != recorded and current != target:
        sys.exit(f"install.sh: not replacing your existing link {path}")
else:
    current = None
if action == "publish":
    with tempfile.TemporaryDirectory(prefix=".taskq-link-", dir=bin_dir) as work:
        if current is None:  # never replace a new command created outside the installer
            os.symlink(target, path)
        elif current != target:
            tmp = os.path.join(work, "link")
            os.symlink(target, tmp)
            os.replace(tmp, path)
        if recorded != target:
            tmp = os.path.join(work, "record")
            with open(tmp, "x", encoding="utf-8") as f:
                f.write(target + "\n")
            os.replace(tmp, mark)
PYENTRY
}
entry check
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
entry publish
bash "$DEST/skills/link.sh" || echo "install.sh: some Claude Code skills were not linked" >&2
echo "taskq $(python3 "$BIN/taskq" self version) -> $BIN/taskq"
case ":$PATH:" in *":$BIN:"*) ;; *) echo "($BIN is not on PATH)" ;; esac

#!/bin/bash
# Installer and container bootstrap in empty homes. Fake git copies only the entry points, so no remote is contacted.
set -euo pipefail
CORE=$(cd "$(dirname "$0")/.." && pwd)
T=$(mktemp -d)
trap 'rm -rf "${T:?}"' EXIT
unset TASKQ_HOME TASKQ_PROJECT HUB_IDLE
export PATH="$T/bin:$PATH" TASKQ_ORIGIN="$T/source" HUB_PROJECT_ORIGIN="local:group/demo.git"
mkdir -p "$T/bin" "$T/source"/{.git,bin,skills}
cp "$CORE/install.sh" "$T/source/"
cp "$CORE/skills/link.sh" "$T/source/skills/"
cat > "$T/source/bin/taskq" <<'PY'
import sys
if sys.argv[1] in ("--project", "--no-project"):
    print(*sys.argv)
PY
cat > "$T/bin/git" <<'SH'
#!/bin/bash
set -eu
[[ $1 == clone ]]
if [[ ${@: -2:1} == "$TASKQ_ORIGIN" ]]; then
    cp -r "$TASKQ_ORIGIN/." "${!#}"
else
    [[ ${@: -2:1} == "$HUB_PROJECT_ORIGIN" ]]
    mkdir -p "${!#}/.git"
fi
SH
chmod +x "$T/bin/git"

hub="$CORE/deploy/hub/entry.sh"
check_paths() {
    local expected="$1/bin/taskq --project $2 hub run"
    bash "$hub" run > "$T/out"
    [[ $(tail -1 "$T/out") == "$expected" && -d $2/.git ]]
    [[ $(bash "$hub" check) == "$expected --check" ]]
    bash "$CORE/install.sh" > "$T/out"
    [[ $(readlink "$HOME/.local/bin/taskq") == "$1/bin/taskq" ]]
}

export HOME="$T/new home"
mkdir -p "$HOME"
if HUB_PROJECT_ORIGIN=local:group/.. bash "$hub" run > "$T/out" 2>&1; then exit 1; fi
[[ ! -e "$HOME/.taskq" ]]
echo "PASS: a project name cannot escape the projects directory"
check_paths "$HOME/.taskq/core" "$HOME/.taskq/projects/demo"
echo "PASS: fresh hub, health check and installer share the new layout"

export HOME="$T/old"
mkdir -p "$HOME/.local/share" "$HOME/auto/demo/.git" "$HOME/.taskq/core" "$HOME/.taskq/projects/demo"
cp -r "$T/source" "$HOME/.local/share/taskq"
check_paths "$HOME/.local/share/taskq" "$HOME/auto/demo"
echo "PASS: existing scheduler and project are reused"

cp -r "$T/source/." "$HOME/.taskq/core"
mkdir "$HOME/.taskq/projects/demo/.git"
check_paths "$HOME/.taskq/core" "$HOME/.taskq/projects/demo"
echo "PASS: new checkouts win when both layouts are present"

export TASKQ_HOME="$HOME/custom core" TASKQ_PROJECT="$HOME/custom project"
check_paths "$TASKQ_HOME" "$TASKQ_PROJECT"
unset HUB_PROJECT_ORIGIN
check_paths "$TASKQ_HOME" "$TASKQ_PROJECT"
echo "PASS: explicit overrides take precedence"

unset TASKQ_PROJECT
expected="$TASKQ_HOME/bin/taskq --no-project hub run"
bash "$hub" run > "$T/out"
[[ $(tail -1 "$T/out") == "$expected" && $(bash "$hub" check) == "$expected --check" ]]
[[ -d "$HOME/auto/demo/.git" && -d "$HOME/.taskq/projects/demo/.git" ]]
echo "PASS: without a project the hub and its health check ignore existing project checkouts"

export TASKQ_PROJECT="$HOME/nongit"
mkdir "$TASKQ_PROJECT"
touch "$TASKQ_PROJECT/.taskq.toml"
bash "$hub" run > "$T/out"
[[ $(tail -1 "$T/out") == "$TASKQ_HOME/bin/taskq --project $TASKQ_PROJECT hub run" && ! -e "$TASKQ_PROJECT/.git" ]]
echo "PASS: a project file can be used without a git checkout"

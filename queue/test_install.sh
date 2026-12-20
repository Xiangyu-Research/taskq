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
#!/usr/bin/env python3
import os
import sys
if sys.argv[1:] == ["self", "version"]:
    print("fixture-version")
elif sys.argv[1:] == ["self", "update"]:
    sys.exit(1 if os.environ.get("TQTEST_FAIL_UPDATE") else 0)
elif sys.argv[1] in ("--project", "--no-project"):
    print(*sys.argv)
PY
chmod +x "$T/source/bin/taskq"
cat > "$T/bin/git" <<'SH'
#!/bin/bash
set -eu
[[ -z ${OFFLINE_GIT:-} ]]
[[ $1 == clone ]]
if [[ ${@: -2:1} == "$TASKQ_ORIGIN" ]]; then
    if [[ -n ${TQTEST_OTHER_INSTALL:-} ]]; then
        cp -r "$TASKQ_ORIGIN" "$TASKQ_HOME"
        echo other > "$TASKQ_HOME/marker"
        [[ $TQTEST_OTHER_INSTALL != fail ]] || exit 1
    fi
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
    TQTEST_FAIL_UPDATE=1 bash "$hub" run > "$T/out"
    [[ $(tail -1 "$T/out") == "$expected" && -d $2/.git ]]
    TQTEST_FAIL_UPDATE=1 OFFLINE_GIT=1 bash "$hub" run > "$T/out"
    [[ $(tail -1 "$T/out") == "$expected" ]]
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
echo "PASS: fresh hub, offline restart, health check and installer share the new layout"
mv "$HOME/.taskq/core/install.sh" "$T/unused-installer"
OFFLINE_GIT=1 bash "$hub" run > "$T/out"
[[ $(tail -1 "$T/out") == "$HOME/.taskq/core/bin/taskq --project $HOME/.taskq/projects/demo hub run" ]]
echo "PASS: restarting an installed Hub needs no installer or network"

export HOME="$T/old"
mkdir -p "$HOME/.local/share" "$HOME/auto/demo/.git"
cp -r "$T/source" "$HOME/.local/share/taskq"
for start in "$hub" "$CORE/install.sh"; do
    if bash "$start" > "$T/out" 2>&1; then exit 1; fi
    grep -q TASKQ_HOME "$T/out"
    [[ ! -e $HOME/.taskq ]]
done
export TASKQ_HOME="$HOME/.local/share/taskq"
if bash "$hub" run > "$T/out" 2>&1; then exit 1; fi
grep -q HUB_PROJECT "$T/out"
export TASKQ_PROJECT="$HOME/auto/demo"
check_paths "$HOME/.local/share/taskq" "$HOME/auto/demo"
unset TASKQ_HOME TASKQ_PROJECT
mkdir -p "$HOME/.taskq/projects"
ln -s "$HOME/.local/share/taskq" "$HOME/.taskq/core"
ln -s "$HOME/auto/demo" "$HOME/.taskq/projects/demo"
check_paths "$HOME/.taskq/core" "$HOME/.taskq/projects/demo"
echo "PASS: existing scheduler and project require explicit paths or links and never trigger a second clone"

unlink "$HOME/.taskq/core"
unlink "$HOME/.taskq/projects/demo"
mkdir "$HOME/.taskq/core" "$HOME/.taskq/projects/demo"
cp -r "$T/source/." "$HOME/.taskq/core"
touch "$HOME/.taskq/projects/demo/.taskq.toml"
expected="$HOME/.taskq/core/bin/taskq --project $HOME/.taskq/projects/demo hub run"
bash "$hub" run > "$T/out"
[[ $(tail -1 "$T/out") == "$expected" && $(bash "$hub" check) == "$expected --check" && ! -e $HOME/.taskq/projects/demo/.git ]]
echo "PASS: an inferred project with only .taskq.toml wins over an old clone"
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

for outcome in fail success; do
    export TASKQ_HOME="$HOME/racing installer $outcome"
    TQTEST_OTHER_INSTALL=$outcome bash "$CORE/install.sh" > "$T/out"
    [[ $(cat "$TASKQ_HOME/marker") == other && -f $TASKQ_HOME/bin/taskq ]]
    ! compgen -G "$HOME/.taskq-install.*" >/dev/null
done
echo "PASS: a competing installation survives either result of this clone, only private staging is discarded"

# Install into fresh temporary homes, never taking over another command.
base_home=$HOME
for kind in file directory external; do
    export HOME="$T/entry-$kind" TASKQ_HOME="$T/core-$kind"
    mkdir -p "$HOME/.local/bin"
    entry="$HOME/.local/bin/taskq"
    case $kind in
        file) printf "my command\n" > "$entry"; chmod 0750 "$entry" ;;
        directory) mkdir "$entry"; touch "$entry/keep" ;;
        external) touch "$T/external"; ln -s "$T/external" "$entry" ;;
    esac
    if bash "$CORE/install.sh" > "$T/conflict.out" 2>&1; then exit 1; fi
    grep -q "not replacing your existing" "$T/conflict.out"
    [[ ! -e $TASKQ_HOME ]]
    case $kind in
        file) grep -qx "my command" "$entry"; [[ $(stat -c %a "$entry") == 750 ]] ;;
        directory) [[ $(ls "$entry") == keep ]] ;;
        external) [[ $(readlink "$entry") == "$T/external" && -f "$T/external" ]] ;;
    esac
done
echo "PASS: existing files, directories and external links are not overwritten"

export HOME="$T/path home" TASKQ_HOME='~/nested TaskQ'
mkdir -p "$HOME"
(cd "$T" && bash "$CORE/install.sh" > "$T/out")
[[ $(readlink "$HOME/.local/bin/taskq") == "$HOME/nested TaskQ/bin/taskq" && ! -e "$T/~" ]]
first=$(stat -c %i "$HOME/.local/bin/taskq")
(cd "$T" && bash "$CORE/install.sh" > "$T/out")
[[ $(stat -c %i "$HOME/.local/bin/taskq") == "$first" ]]
export TASKQ_HOME="relative path"
(cd "$T" && bash "$CORE/install.sh" > "$T/out")
[[ $(readlink "$HOME/.local/bin/taskq") == "$T/relative path/bin/taskq" && -f "$HOME/.local/bin/taskq" ]]
echo "PASS: install paths expand tilde and relative paths, and a repeat preserves the existing link"
export HOME=$base_home

export HOME="$T/broken installs"
mkdir -p "$HOME"
export TASKQ_HOME="$HOME/known working core"
bash "$CORE/install.sh" > "$T/out"
first=$(readlink "$HOME/.local/bin/taskq")
if TQTEST_FAIL_UPDATE=1 bash "$CORE/install.sh" > "$T/failed-update.out" 2>&1; then exit 1; fi
grep -q 'update did not complete (version now: fixture-version)' "$T/failed-update.out"
[[ $(readlink "$HOME/.local/bin/taskq") == "$first" ]]
for broken in missing nonexecutable fails; do
    cp -r "$T/source" "$T/fixture-$broken"
    launcher="$T/fixture-$broken/bin/taskq"
    case $broken in
        missing) rm "$launcher" ;;
        nonexecutable) chmod 0600 "$launcher" ;;
        fails) printf '#!/bin/sh\nexit 1\n' > "$launcher" ;;
    esac
    dest="$HOME/core-$broken"
    if TASKQ_ORIGIN="$T/fixture-$broken" TASKQ_HOME="$dest" bash "$CORE/install.sh" > "$T/broken.out" 2>&1; then exit 1; fi
    [[ ! -e $dest && $(readlink "$HOME/.local/bin/taskq") == "$first" ]]
    grep -q 'no runnable taskq entry point' "$T/broken.out"
done
echo "PASS: broken clones are not published and incomplete updates report their actual version"
export HOME=$base_home

# Run the container command through its real CLI, without booting the service.
ln -s "$hub" "$T/bin/taskq"
export TASKQ_HOME="$CORE" TASKQ_MACHINE=hub HUB_PROJECT_ORIGIN="local:group/demo.git"
unset TASKQ_PROJECT TASKQ_CONFIG TASKQ_STATE TASKQ_DB TASKQ_ROOT
project="$HOME/.taskq/projects/demo"
mkdir -p "$HOME/.taskq/config/specs"
printf 'MACHINES = {"hub": dict(roles=("hub",))}\n' > "$HOME/.taskq/config/machines.py"
printf 'config = "%s"\nstate = "%s"\n' "$CORE/queue/testdata/config" "$HOME/isolated state" > "$project/.taskq.toml"
explicit=$(python3 "$CORE/bin/taskq" --project "$project" path db)
manual=$(bash "$T/bin/taskq" path db)
[[ $explicit == "$HOME/isolated state/"* && $manual == "$explicit" ]]
standalone=$(bash "$T/bin/taskq" --no-project path db)
[[ $standalone == "$HOME/.taskq/hub/state/"* ]]
[[ $(bash "$T/bin/taskq" --no-project path envs) == "$HOME/.taskq/config/specs" ]]
[[ $(bash "$T/bin/taskq" path envs) == "$CORE/queue/testdata/config/specs" ]]
echo "PASS: the container CLI and the hub agree on the project database, an explicit override still wins"

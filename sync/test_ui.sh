#!/bin/bash
# The two DOM fixtures need only Node. Browser tests additionally use local Playwright installations.
set -eu
node=${TQTEST_NODE:-node}
if ! command -v "$node" >/dev/null; then
    echo 'SKIP: Node unavailable (set TQTEST_NODE to its absolute path)'
    exit 77
fi
cd "$(dirname "$0")"
for test in test_ui_session.cjs test_ui_refresh.cjs; do
    "$node" "$test"
    echo "PASS:$test"
done
export NODE_PATH=${TQTEST_NODE_PATH:-}
if [[ -n ${TQTEST_BROWSERS:-} ]]; then export PLAYWRIGHT_BROWSERS_PATH=$TQTEST_BROWSERS; fi
for engine in chromium webkit; do
    exe=""
    if [[ "$engine" == webkit ]]; then exe=${TQTEST_WEBKIT:-}; fi
    if [[ -z "$exe" ]] && ! "$node" -e 'require("node:fs").accessSync(require("playwright")[process.argv[1]].executablePath())' "$engine" 2>/dev/null; then
        echo "SKIP: $engine needs Playwright and its browser (TQTEST_NODE_PATH, TQTEST_BROWSERS)"
        continue
    fi
    if [[ -n "$exe" ]]; then export TQTEST_BROWSER="$exe"; else unset TQTEST_BROWSER; fi
    "$node" test_ui.cjs "--$engine"
done

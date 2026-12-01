#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Self-test for maintenance-window upgrade tests (`tests/upgrade/refuse.sh` and `tests/upgrade/window.sh`):
#   1. `refuse.sh` passes clean.
#   2. `refuse.sh` MUST fail when `TSDB_PEERLINK_MUTANT=helloignorever` bypasses the HELLO version/triple check.
#   3. `window.sh` passes clean.
#   4. `window.sh` MUST fail when `TSDB_TEST_NETIMP_MUTANT=netimpskiprow` drops a row during `import --server`.
#   5. `window.sh` MUST fail when `--selftest-mutant dropvol` drops a volume during migration.
#
# Usage: tests/upgrade/window_selftest.sh [SCRATCH_DIR] [BASE_DIR] [UPGRADE_DIR]
set -u
cd "$(dirname "$0")/../.."

SCRATCH_ROOT=${1:-${TMPDIR:-/tmp}}
BASE_DIR=${2:-${BASE_DIR:-}}
if [ -z "$BASE_DIR" ]; then
    if [ -x build-upgrade-base/tsdbd ]; then
        BASE_DIR=build-upgrade-base
    else
        BASE_DIR=build
    fi
fi
UPGRADE_DIR=${3:-${UPGRADE_DIR:-build-upgrade}}

mkdir -p "$SCRATCH_ROOT" || exit 1
scratch=$(mktemp -d "${SCRATCH_ROOT%/}/tsdb-p2-win-self.XXXXXX") || exit 1

CLEANED=0
cleanup() {
    [ "$CLEANED" -eq 0 ] || return 0
    CLEANED=1
    trap - EXIT
    trap '' INT TERM
    rm -rf "${scratch:?}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "upgrade/window_selftest.sh: FAIL: $*" >&2
    for f in "$scratch"/*.log; do
        [ -f "$f" ] || continue
        echo "--- $f ---" >&2
        head -n 15 "$f" >&2
        tail -n 30 "$f" >&2
    done
    exit 1
}

echo "upgrade/window_selftest.sh: 1/5 refuse.sh clean (must pass)"
bash tests/upgrade/refuse.sh "$scratch" "$BASE_DIR" "$UPGRADE_DIR" >"$scratch/refuse_clean.log" 2>&1 \
    || fail "refuse.sh clean failed unexpectedly"

echo "upgrade/window_selftest.sh: 2/5 refuse.sh with TSDB_PEERLINK_MUTANT=helloignorever (must fail)"
rc=0
TSDB_PEERLINK_MUTANT=helloignorever bash tests/upgrade/refuse.sh "$scratch" "$BASE_DIR" "$UPGRADE_DIR" \
    --kind meta >"$scratch/refuse_mut.log" 2>&1 || rc=$?
[ "$rc" -eq 1 ] || fail "refuse.sh under helloignorever exited $rc, expected 1"
grep -qE "FAIL: .*(unexpectedly allowed .* to join|did not log .* triple|peer logs did not log both)" \
    "$scratch/refuse_mut.log" \
    || fail "refuse.sh under helloignorever failed for an unexpected reason"

echo "upgrade/window_selftest.sh: 3/5 window.sh clean (must pass)"
bash tests/upgrade/window.sh "$scratch" "$BASE_DIR" "$UPGRADE_DIR" --kind disk >"$scratch/window_clean.log" 2>&1 \
    || fail "window.sh clean failed unexpectedly"

echo "upgrade/window_selftest.sh: 4/5 window.sh with TSDB_TEST_NETIMP_MUTANT=netimpskiprow (must fail)"
rc=0
TSDB_TEST_NETIMP_MUTANT=netimpskiprow bash tests/upgrade/window.sh "$scratch" "$BASE_DIR" "$UPGRADE_DIR" \
    --kind disk >"$scratch/window_skiprow.log" 2>&1 || rc=$?
[ "$rc" -eq 1 ] || fail "window.sh under netimpskiprow exited $rc, expected 1"
grep -qE "FAIL: .*(bump tsdb import --server failed|differed from oracle)" "$scratch/window_skiprow.log" \
    || fail "window.sh under netimpskiprow failed for an unexpected reason"

echo "upgrade/window_selftest.sh: 5/5 window.sh with --selftest-mutant dropvol (must fail)"
rc=0
bash tests/upgrade/window.sh "$scratch" "$BASE_DIR" "$UPGRADE_DIR" --kind disk \
    --selftest-mutant dropvol >"$scratch/window_dropvol.log" 2>&1 || rc=$?
[ "$rc" -eq 1 ] || fail "window.sh under dropvol exited $rc, expected 1"
grep -qE "FAIL: .*(dump-server on new bump cluster failed|differed from oracle)" "$scratch/window_dropvol.log" \
    || fail "window.sh under dropvol failed for an unexpected reason"

echo "upgrade/window_selftest.sh: ok"

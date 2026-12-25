#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Automated test suite for P6 soak scheduled operations & alert watch (E45, §10.5):
#   1. Short-form live soak (5 nodes, 45 s) with prepare, backup, restore-compare,
#      redundancy conversion, fault injection, and alert watch -> PASS.
#   1b. A soak that ends while a step is still waiting runs it, and does not pass without it.
#   2. Mutant 1 (extra-rule): copy of rules with `expr: vector(1)` added -> FAIL naming alert.
#   3. Mutant 2 (missing-rule): copy of rules with required alert rule removed -> FAIL naming alert.
set -eu

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

SCRATCH="${1:-/tmp/tsdb-p6-soakops}"
mkdir -p "$SCRATCH"
CLEANUP_SCRATCH=0
if [ $# -eq 0 ]; then
    CLEANUP_SCRATCH=1
fi
cleanup() {
    if [ "$CLEANUP_SCRATCH" -eq 1 ]; then
        rm -rf "$SCRATCH"
    fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

BIN="${JEPSEN_CLUSTER_BIN:-./build/jepsen_cluster}"
SOAK_SH="./tests/cluster/soak.sh"
RULES_SRC="./dist/alerts/tsdb-cluster.rules.yml"

[ -x "$BIN" ] || { echo "test_soakops: missing $BIN (build first)" >&2; exit 2; }
[ -x "./build/tsdbd" ] || { echo "test_soakops: missing ./build/tsdbd (build first)" >&2; exit 2; }
[ -x "./build/tsdb" ] || { echo "test_soakops: missing ./build/tsdb (build first)" >&2; exit 2; }
[ -x "$SOAK_SH" ] || { echo "test_soakops: $SOAK_SH not executable" >&2; exit 2; }
[ -f "$RULES_SRC" ] || { echo "test_soakops: missing $RULES_SRC" >&2; exit 2; }

echo "=== 1. Live short-form soak with prepare, backup, restore-compare, redundancy & alert watch ==="
PASS_DIR="$SCRATCH/soakops-pass"
rm -rf "$PASS_DIR"
"$SOAK_SH" \
    --bin "$BIN" \
    --dir "$PASS_DIR" \
    --nodes 5 \
    --seconds 45 \
    --sample-s 2 \
    --redund-s 5 \
    --fault-s 12 \
    --backup-s 24 \
    --restore-s 26 \
    --prepare-s 32 \
    --rate 2000 \
    --budget-gb 0 \
    --alert-poll-s 1

grep -q "^STATUS: PASS" "$PASS_DIR/summary.txt" || {
    echo "FAIL: summary.txt missing STATUS: PASS" >&2
    cat "$PASS_DIR/summary.txt" >&2
    exit 1
}
grep -q "^OPS_FAIL: 0" "$PASS_DIR/summary.txt" || {
    echo "FAIL: summary.txt OPS_FAIL != 0" >&2
    cat "$PASS_DIR/summary.txt" >&2
    exit 1
}
for kind in prepare backup restore-compare redundancy; do
    grep -q "^OP: kind=${kind} .*status=PASS" "$PASS_DIR/summary.txt" || {
        echo "FAIL: summary.txt missing PASS op for $kind" >&2
        cat "$PASS_DIR/summary.txt" >&2
        exit 1
    }
done
grep -q "^ALERT_WATCH: PASS" "$PASS_DIR/summary.txt" || {
    echo "FAIL: summary.txt missing ALERT_WATCH: PASS" >&2
    cat "$PASS_DIR/summary.txt" >&2
    exit 1
}
grep -q "soak operations summary" "$PASS_DIR/soak.log" || {
    echo "FAIL: soak.log missing operations summary" >&2
    exit 1
}
[ -s "$PASS_DIR/resources.csv" ] || { echo "FAIL: missing resources.csv" >&2; exit 1; }
[ -s "$PASS_DIR/ops.log" ] || { echo "FAIL: missing ops.log" >&2; exit 1; }
[ -s "$PASS_DIR/events.jsonl" ] || { echo "FAIL: missing events.jsonl" >&2; exit 1; }
echo "ok: live short-form soak passed with all 4 operations and alert watch PASS"

echo "=== 1b. A step that is still waiting when the time is up gets its turn: the restore outlasts the run, prepare was due ==="
# The restore builds a cluster of its own, which takes longer than the 3 s between its start and the last moment at which
# a step may still begin. A soak that ended there said PASS without the prepare it was asked for (a slow disk, 2026-12-25).
OWED_DIR="$SCRATCH/soakops-owed"
rm -rf "$OWED_DIR"
"$SOAK_SH" \
    --bin "$BIN" \
    --dir "$OWED_DIR" \
    --nodes 5 \
    --seconds 15 \
    --sample-s 2 \
    --redund-s 0 \
    --fault-s 0 \
    --backup-s 8 \
    --restore-s 9 \
    --prepare-s 12 \
    --rate 1000 \
    --budget-gb 0 \
    --alert-poll-s 1
for kind in backup restore-compare prepare; do
    grep -q "^OP: kind=${kind} .*status=PASS" "$OWED_DIR/summary.txt" || {
        echo "FAIL: the soak ended without the $kind that was due in it" >&2
        cat "$OWED_DIR/summary.txt" >&2
        exit 1
    }
done
echo "ok: a step that was due before the end is not left out"

echo "=== 2. Mutant 1 (extra-rule): added expr: vector(1) rule must fail naming unexpected alert ==="
MUT1_RULES="$SCRATCH/rules-extra.yml"
python3 - "$RULES_SRC" "$MUT1_RULES" <<'PY'
import os, sys
sys.path.insert(0, os.path.join(os.getcwd(), "tests", "alerts"))
import eval_local
doc = eval_local.load_yaml(sys.argv[1])
doc["groups"][0]["rules"].append({
    "alert": "TsdbMutantExtraAlwaysFiring",
    "expr": "vector(1)",
    "for": "0m",
    "labels": {"severity": "page"},
    "annotations": {"summary": "mutant always firing"},
})
eval_local.dump_yaml(doc, sys.argv[2])
PY

MUT1_DIR="$SCRATCH/mut-extra"
rm -rf "$MUT1_DIR"
set +e
out=$("$SOAK_SH" \
    --bin "$BIN" \
    --dir "$MUT1_DIR" \
    --nodes 5 \
    --seconds 20 \
    --sample-s 2 \
    --fault-s 0 \
    --prepare-s 0 \
    --backup-s 0 \
    --restore-s 0 \
    --redund-s 0 \
    --rate 1000 \
    --budget-gb 0 \
    --alert-poll-s 1 \
    --rules "$MUT1_RULES" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: extra-rule vector(1) mutant unexpectedly passed!" >&2
    echo "$out" >&2
    exit 1
fi
grep -q "^STATUS: FAIL" "$MUT1_DIR/summary.txt" || {
    echo "FAIL: extra-rule summary.txt missing STATUS: FAIL" >&2
    cat "$MUT1_DIR/summary.txt" >&2
    exit 1
}
echo "$out" | grep -q "TsdbMutantExtraAlwaysFiring" || {
    echo "FAIL: extra-rule output did not name TsdbMutantExtraAlwaysFiring" >&2
    echo "$out" >&2
    exit 1
}
echo "ok: extra-rule vector(1) mutant caught (TsdbMutantExtraAlwaysFiring)"

echo "=== 3. Mutant 2 (missing-rule): removed TsdbMemberDown/TsdbServerNotScraped must fail naming missing alert ==="
MUT2_RULES="$SCRATCH/rules-missing.yml"
python3 - "$RULES_SRC" "$MUT2_RULES" <<'PY'
import os, sys
sys.path.insert(0, os.path.join(os.getcwd(), "tests", "alerts"))
import eval_local
doc = eval_local.load_yaml(sys.argv[1])
drop = {"TsdbMemberDown", "TsdbServerNotScraped"}
for grp in doc["groups"]:
    grp["rules"] = [r for r in grp.get("rules", []) if r.get("alert") not in drop]
eval_local.dump_yaml(doc, sys.argv[2])
PY

MUT2_DIR="$SCRATCH/mut-missing"
rm -rf "$MUT2_DIR"
set +e
out=$("$SOAK_SH" \
    --bin "$BIN" \
    --dir "$MUT2_DIR" \
    --nodes 5 \
    --seconds 25 \
    --sample-s 2 \
    --fault-s 6 \
    --prepare-s 0 \
    --backup-s 0 \
    --restore-s 0 \
    --redund-s 0 \
    --rate 1000 \
    --budget-gb 0 \
    --alert-poll-s 1 \
    --rules "$MUT2_RULES" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: missing-rule mutant unexpectedly passed!" >&2
    echo "$out" >&2
    exit 1
fi
grep -q "^STATUS: FAIL" "$MUT2_DIR/summary.txt" || {
    echo "FAIL: missing-rule summary.txt missing STATUS: FAIL" >&2
    cat "$MUT2_DIR/summary.txt" >&2
    exit 1
}
echo "$out" | grep -qE "TsdbMemberDown|TsdbServerNotScraped" || {
    echo "FAIL: missing-rule output did not name TsdbMemberDown or TsdbServerNotScraped" >&2
    echo "$out" >&2
    exit 1
}
echo "ok: missing-rule mutant caught (named TsdbMemberDown/TsdbServerNotScraped)"

echo "test_soakops: ALL PASSED"

#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Self-test for tools/release-gates.sh and tools/check-release-ops.sh, with real runs (make test-release-gates; minutes):
#   (a) Short real run via git archive writes a valid 9-column manifest line.
#   (b) --status same commit vs different commit refusal, dropnemesis --check refusal,
#       missing soak.sh refusal, --no-archive commit/dirty checks, and missing make target refusal.
#   (c) An exit 1 stays failed and is never rerun, --waive, --resume skips passed and runs the waived one again;
#       parallel LANES=2 URING_LANES=1 with 3 runs; SIGTERM cleanup leaves zero orphan processes.
#   (d) tools/check-release-ops.sh on a synthetic --root passes when complete, fails naming
#       missing alert rule (p4-rules) and missing runbook + owning step when removed.
# The rules of the runner on a stub repository (what counts as a pass, never rerunning an exit 1, waivers, attempts,
# paths, stale binaries, the soak) are tests/test_release_gates_rules.sh, which `make test` runs in seconds.
set -eu

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)

BASE_TMP=${1:-${TMPDIR:-/tmp}}
mkdir -p "$BASE_TMP"
WORK_DIR=$(mktemp -d "$BASE_TMP/tsdb-p6-runner.XXXXXX")

# Resolve target commit dynamically: TEST_COMMIT env, else HEAD if it has --release-set, else p6-geom.
if [ -n "${TEST_COMMIT:-}" ]; then
    TARGET_REF=$TEST_COMMIT
elif git -C "$REPO_ROOT" show HEAD:tests/jepsen/jepsen_cluster.c 2>/dev/null | grep -q -- '--release-set'; then
    TARGET_REF=HEAD
elif git -C "$REPO_ROOT" rev-parse --verify "p6-geom^{commit}" >/dev/null 2>&1; then
    TARGET_REF=p6-geom
else
    echo "test_release_gates: FAIL: cannot find a commit with jepsen_cluster --release-set (set TEST_COMMIT)" >&2
    exit 1
fi

OTHER_REF=${TEST_OTHER_COMMIT:-"${TARGET_REF}~1"}
TARGET_FULL=$(git -C "$REPO_ROOT" rev-parse --verify "${TARGET_REF}^{commit}")
TARGET_TREE=$(git -C "$REPO_ROOT" rev-parse "${TARGET_FULL}^{tree}")
OTHER_FULL=$(git -C "$REPO_ROOT" rev-parse --verify "${OTHER_REF}^{commit}")

export RELEASE_BUILD_DIR="$WORK_DIR/build-release"
SIG_PID=""

kill_pid_safe() {
    local sig=$1
    local pid=${2:-}
    case "$pid" in
        ''|*[!0-9]*|0*|1) return 0 ;;
    esac
    if kill -0 "$pid" 2>/dev/null; then
        kill "-$sig" "$pid" 2>/dev/null || true
    fi
}

cleanup() {
    local rc=$?
    if [ -n "${SIG_PID:-}" ]; then
        kill_pid_safe TERM "$SIG_PID"
        wait "$SIG_PID" 2>/dev/null || true
        SIG_PID=""
    fi
    rm -rf "$WORK_DIR"
    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup EXIT

fail() {
    echo "test_release_gates: FAIL: $*" >&2
    exit 1
}

echo "=== (a) real short run via git archive $TARGET_REF ($TARGET_FULL) ==="
GATE_A="$WORK_DIR/gate-a"
RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta SECONDS=15 \
    LANES=1 GATE_MACHINE=test \
    bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$GATE_A"

[ -d "$RELEASE_BUILD_DIR/$TARGET_FULL/src/build" ] \
    || fail "(a) expected git archive build in $RELEASE_BUILD_DIR/$TARGET_FULL/src/build"
[ -f "$GATE_A/manifest.tsv" ] || fail "(a) manifest.tsv missing in $GATE_A"

MANIFEST_LINES_A=$(grep -cvE '^(#|[[:space:]]*$)' "$GATE_A/manifest.tsv" || true)
[ "$MANIFEST_LINES_A" -eq 1 ] || fail "(a) expected 1 manifest line, got $MANIFEST_LINES_A"

python3 -I - "$GATE_A/manifest.tsv" "$TARGET_FULL" "$TARGET_TREE" "jc:kill:replicas=3:meta" "test" <<'PY'
import os
import sys

mpath, exp_c, exp_t, exp_id, exp_m = sys.argv[1:6]
rows = [ln.rstrip("\n") for ln in open(mpath, encoding="utf-8") if ln.strip() and not ln.startswith("#")]
assert len(rows) == 1, f"expected 1 row, got {len(rows)}"
cols = rows[0].split("\t")
assert len(cols) == 9, f"expected 9 tab-separated columns, got {len(cols)}: {cols}"
c, t, rid, seed, args, mach, rc, wall, logp = cols
assert c == exp_c, f"commit mismatch: {c} != {exp_c}"
assert t == exp_t, f"tree mismatch: {t} != {exp_t}"
assert rid == exp_id, f"run_id mismatch: {rid} != {exp_id}"
assert int(seed) >= 1, f"bad seed: {seed}"
assert "--workload meta" in args and "--seconds 15" in args, f"unexpected args: {args}"
assert mach == exp_m, f"machine mismatch: {mach} != {exp_m}"
assert int(rc) == 0, f"expected exit_code 0, got {rc}"
assert int(wall) >= 0, f"bad wall_s: {wall}"
assert os.path.isfile(logp), f"missing log file: {logp}"
PY
echo "test_release_gates: (a) ok"

echo "=== (b) --status, commit mismatch refusal, dropnemesis, soak, missing target, --no-archive ==="
STATUS_A=$(RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta \
    bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$GATE_A" --seconds 15 --status)
printf '%s\n' "$STATUS_A"
# the run was 15 s long: against the full 300 s plan it does not count (a short run must not pass for a long one)
STATUS_A_FULL=$(RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta \
    bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$GATE_A" --status)
printf '%s\n' "$STATUS_A_FULL" | grep -q "0 passed, 0 failed, 1 remaining" \
    || fail "(b) a 15 s run counted against the plan of the release set's own duration: $STATUS_A_FULL"
printf '%s\n' "$STATUS_A" | grep -q "1 passed, 0 failed, 0 remaining" \
    || fail "(b) --status did not show '1 passed, 0 failed, 0 remaining': $STATUS_A"

set +e
DIFF_ERR=$(RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta \
    bash "$REPO_ROOT/tools/release-gates.sh" "$OTHER_REF" --dir "$GATE_A" --status 2>&1)
DIFF_RC=$?
set -e
[ "$DIFF_RC" -ne 0 ] || fail "(b) --status on different commit $OTHER_REF should have failed"
printf '%s\n' "$DIFF_ERR" | grep -q "$TARGET_FULL" \
    || fail "(b) refusal message did not name manifest commit $TARGET_FULL: $DIFF_ERR"

# Test --release-set --check refusal via dropnemesis mutant (works regardless of whether P2/P3/P6 are built).
set +e
DROP_ERR=$(TSDB_JEPSEN_MUTANT=dropnemesis \
    bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$WORK_DIR/gate-drop" --dry-run 2>&1)
DROP_RC=$?
set -e
[ "$DROP_RC" -ne 0 ] || fail "(b) dropnemesis full --dry-run should fail"
printf '%s\n' "$DROP_ERR" | grep -q "mfail" \
    || fail "(b) dropnemesis refusal did not name mfail: $DROP_ERR"

# Test --soak (dry-run when soak.sh exists, refusal when absent).
if [ -f "$REPO_ROOT/tests/cluster/soak.sh" ]; then
    SOAK_OUT=$(bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$WORK_DIR/gate-soak" --soak --dry-run 2>&1) \
        || fail "(b) --soak --dry-run failed: $SOAK_OUT"
    printf '%s\n' "$SOAK_OUT" | grep -q "soak:72h" || fail "(b) --soak --dry-run did not plan soak:72h: $SOAK_OUT"
else
    set +e
    SOAK_ERR=$(bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$WORK_DIR/gate-soak" --soak 2>&1)
    SOAK_RC=$?
    set -e
    [ "$SOAK_RC" -ne 0 ] || fail "(b) --soak should fail cleanly when soak.sh is absent"
    printf '%s\n' "$SOAK_ERR" | grep -q "soak.sh" || fail "(b) --soak error did not name soak.sh: $SOAK_ERR"
fi

# Test --suite-gates --dry-run (plans all suite gates when present, refuses cleanly when missing).
MAKE_DB=$(MAKEFLAGS= make -C "$REPO_ROOT" -qp 2>/dev/null || true)
if printf '%s\n' "$MAKE_DB" | grep -q '^upgrade-test:' \
   && printf '%s\n' "$MAKE_DB" | grep -q '^runbook-test:' \
   && printf '%s\n' "$MAKE_DB" | grep -q '^alert-test:'; then
    SUITE_OUT=$(RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta \
        bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$WORK_DIR/gate-suite" --suite-gates --dry-run 2>&1) \
        || fail "(b) --suite-gates --dry-run failed: $SUITE_OUT"
    for g in gate:check-release-ops gate:make-test gate:make-upgrade-test gate:make-runbook-test gate:make-alert-test; do
        printf '%s\n' "$SUITE_OUT" | grep -q "$g" || fail "(b) --suite-gates --dry-run missing $g: $SUITE_OUT"
    done
else
    set +e
    SUITE_ERR=$(RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta \
        bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$WORK_DIR/gate-suite" --suite-gates --dry-run 2>&1)
    SUITE_RC=$?
    set -e
    [ "$SUITE_RC" -ne 0 ] || fail "(b) --suite-gates should fail when required make targets (e.g. upgrade-test) are missing"
    printf '%s\n' "$SUITE_ERR" | grep -qE "missing|upgrade-test|runbook-test|alert-test" \
        || fail "(b) --suite-gates error did not name missing make target: $SUITE_ERR"
fi

# Test --no-archive refuses when COMMIT != HEAD, and taints tree hash when worktree is dirty.
HEAD_FULL=$(git -C "$REPO_ROOT" rev-parse HEAD)
if [ "$HEAD_FULL" != "$OTHER_FULL" ]; then
    set +e
    NOARCH_ERR=$(bash "$REPO_ROOT/tools/release-gates.sh" "$OTHER_REF" --no-archive --dir "$WORK_DIR/gate-noarch" --dry-run 2>&1)
    NOARCH_RC=$?
    set -e
    [ "$NOARCH_RC" -ne 0 ] || fail "(b) --no-archive with non-HEAD commit should have failed"
    printf '%s\n' "$NOARCH_ERR" | grep -q "HEAD" \
        || fail "(b) --no-archive mismatch error did not mention HEAD: $NOARCH_ERR"
fi
if [ -n "$(git -C "$REPO_ROOT" status --porcelain)" ]; then
    NOARCH_DRY=$(RELEASE_SET=kill RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta \
        bash "$REPO_ROOT/tools/release-gates.sh" HEAD --no-archive --dir "$WORK_DIR/gate-dirty" --dry-run)
    printf '%s\n' "$NOARCH_DRY" | grep -q -- "-dirty" \
        || fail "(b) --no-archive on dirty working tree did not taint tree hash with -dirty: $NOARCH_DRY"
fi
# the release set runs backup twice: plain (two complete incremental backups) and with kill, pause and partition (a fault
# in a volume copy); a release set that runs only one of them loses the floor of the other
BK_PLAN=$(RELEASE_SET=backup RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta,kv \
    bash "$REPO_ROOT/tools/release-gates.sh" HEAD --no-archive --dir "$WORK_DIR/gate-bk" --dry-run 2>&1) \
    || fail "(b) backup --dry-run failed: $BK_PLAN"
printf '%s\n' "$BK_PLAN" | grep -q -- "--nemesis backup --workload" \
    || fail "(b) the release set does not run a plain backup: $BK_PLAN"
printf '%s\n' "$BK_PLAN" | grep -q -- "--nemesis backup,kill,pause,partition --workload" \
    || fail "(b) the release set does not run backup with kill, pause and partition: $BK_PLAN"
echo "test_release_gates: (b) ok"

echo "=== (c1) an exit 1 stays failed (never rerun), --waive, --resume skips passed and runs the waived one again ==="
GATE_C="$WORK_DIR/gate-c"
cp -a "$GATE_A" "$GATE_C"
c_run() { # args of release-gates: kill and partition, one lane
    env RELEASE_SET=kill,partition RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta SECONDS=10 LANES=1 GATE_MACHINE=test \
        bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$GATE_C" "$@"
}
c_rows() { grep -c "jc:partition:replicas=3:meta" "$GATE_C/manifest.tsv" || true; }

# A server that never listens makes jepsen_cluster exit 1 (a failed run is a violation as far as the gate can tell).
set +e
TSDBD=/bin/false c_run --resume >"$WORK_DIR/fail_run.out" 2>&1
FAIL_RC=$?
set -e
[ "$FAIL_RC" -ne 0 ] || fail "(c1) simulated failure should exit non-zero"
[ "$(c_rows)" -eq 1 ] || fail "(c1) expected 1 partition row after the failed run, got $(c_rows)"
python3 -I - "$GATE_C/manifest.tsv" <<'PY'
import sys
rows = [ln.rstrip("\n").split("\t") for ln in open(sys.argv[1], encoding="utf-8") if ln.strip() and not ln.startswith("#")]
part = [r for r in rows if r[2] == "jc:partition:replicas=3:meta"]
assert len(part) == 1 and int(part[0][6]) == 1, f"expected one partition row with exit 1: {part}"
assert "env:TSDBD=/bin/false" in part[0][4], f"a TSDBD override must be recorded in the args: {part[0][4]}"
PY

set +e
STATUS_C_FAIL=$(c_run --status 2>&1)
STATUS_C_RC=$?
set -e
[ "$STATUS_C_RC" -ne 0 ] || fail "(c1) --status after an exit 1 should exit non-zero"
printf '%s\n' "$STATUS_C_FAIL" | grep -q "1 passed, 1 failed, 0 remaining" \
    || fail "(c1) --status did not show '1 passed, 1 failed, 0 remaining': $STATUS_C_FAIL"

# --resume with the real tsdbd must NOT start the failed run again: that would turn a violation green.
set +e
RESUME_FAIL=$(c_run --resume 2>&1)
RESUME_FAIL_RC=$?
set -e
[ "$RESUME_FAIL_RC" -ne 0 ] || fail "(c1) --resume of an exit 1 run exited 0: $RESUME_FAIL"
[ "$(c_rows)" -eq 1 ] || fail "(c1) --resume started the exit 1 run again ($(c_rows) partition rows): $RESUME_FAIL"
printf '%s\n' "$RESUME_FAIL" | grep -q "not running again: jc:partition:replicas=3:meta" \
    || fail "(c1) --resume did not say it keeps the exit 1 run: $RESUME_FAIL"

# Waive the attempt: it is then run again with the next seed and must pass; the waiver is shown.
set +e
c_run --waive "jc:partition:replicas=3:meta:99" "not an attempt" >"$WORK_DIR/waive_bad.out" 2>&1
WAIVE_BAD_RC=$?
c_run --waive "jc:partition:replicas=3:meta:1" "   " >"$WORK_DIR/waive_empty.out" 2>&1
WAIVE_EMPTY_RC=$?
set -e
[ "$WAIVE_BAD_RC" -ne 0 ] || fail "(c1) --waive of an attempt that is not in the manifest passed"
[ "$WAIVE_EMPTY_RC" -ne 0 ] || fail "(c1) --waive without a reason passed"
c_run --waive "jc:partition:replicas=3:meta:1" "the server binary was a stub" || fail "(c1) --waive failed"

RESUME_OUT=$(c_run --resume)
printf '%s\n' "$RESUME_OUT"
printf '%s\n' "$RESUME_OUT" | grep -q "skip (already passed): jc:kill:replicas=3:meta" \
    || fail "(c1) --resume did not skip already-passed run"

python3 -I - "$GATE_C/manifest.tsv" <<'PY'
import sys

rows = [ln.rstrip("\n").split("\t") for ln in open(sys.argv[1], encoding="utf-8") if ln.strip() and not ln.startswith("#")]
kill_rows = [r for r in rows if r[2] == "jc:kill:replicas=3:meta"]
part_rows = [r for r in rows if r[2] == "jc:partition:replicas=3:meta"]

assert len(kill_rows) == 1, f"passed run should NOT be rerun; got {len(kill_rows)} kill rows"
assert int(kill_rows[0][6]) == 0
assert len(part_rows) == 3, f"expected the failed attempt, its waiver and one resumed attempt; got {len(part_rows)} rows"
assert part_rows[1][6] == "waive" and "the server binary was a stub" in part_rows[1][4], part_rows[1]
assert int(part_rows[0][6]) == 1 and int(part_rows[2][6]) == 0, f"unexpected rc sequence: {[r[6] for r in part_rows]}"
assert int(part_rows[0][3]) < int(part_rows[2][3]), f"expected a higher seed for the resumed attempt: {[r[3] for r in part_rows]}"
PY

STATUS_C_OK=$(c_run --status)
printf '%s\n' "$STATUS_C_OK" | grep -q "2 passed, 0 failed, 0 remaining" \
    || fail "(c1) final --status did not show '2 passed, 0 failed, 0 remaining': $STATUS_C_OK"
printf '%s\n' "$STATUS_C_OK" | grep -q "waived: jc:partition:replicas=3:meta seed 1: the server binary was a stub" \
    || fail "(c1) --status did not list the waiver: $STATUS_C_OK"
echo "test_release_gates: (c1) ok"

echo "=== (c2) parallel LANES=2 URING_LANES=1 with 3 runs ==="
GATE_PAR="$WORK_DIR/gate-par"
RELEASE_SET=kill,partition,pause RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta SECONDS=5 \
    LANES=2 URING_LANES=1 GATE_MACHINE=test-par \
    bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$GATE_PAR"

python3 -I - "$GATE_PAR/manifest.tsv" <<'PY'
import sys

rows = [ln.rstrip("\n").split("\t") for ln in open(sys.argv[1], encoding="utf-8") if ln.strip() and not ln.startswith("#")]
assert len(rows) == 3, f"expected 3 rows from 3 parallel runs, got {len(rows)}: {rows}"
for r in rows:
    assert len(r) == 9, f"malformed row: {r}"
    assert int(r[6]) == 0, f"expected rc 0 for {r[2]}, got {r[6]}"
ios = [r[4] for r in rows]
assert any("--io auto" in a for a in ios), f"expected at least one '--io auto' slot: {ios}"
assert any("--io epoll" in a for a in ios), f"expected at least one '--io epoll' overflow slot with LANES=2 URING_LANES=1: {ios}"
PY
echo "test_release_gates: (c2) ok"

echo "=== (c3) SIGTERM cleanup leaves zero orphan child processes ==="
GATE_SIG="$WORK_DIR/gate-sig"
RELEASE_SET=kill,partition RELEASE_GEOMS=replicas=3 RELEASE_WORKLOADS=meta SECONDS=30 \
    LANES=2 URING_LANES=1 GATE_MACHINE=test-sig \
    bash "$REPO_ROOT/tools/release-gates.sh" "$TARGET_REF" --dir "$GATE_SIG" \
    >"$WORK_DIR/sig.log" 2>&1 &
SIG_PID=$!

# Wait until at least one jepsen_cluster/tsdbd process referencing GATE_SIG is active.
seen_child=0
for _ in $(seq 1 100); do
    if python3 -I - "$GATE_SIG" <<'PY'
import glob, sys
needle = sys.argv[1].encode()
for p in glob.glob("/proc/[0-9]*/cmdline"):
    try:
        data = open(p, "rb").read()
    except OSError:
        continue
    if needle in data and (b"jepsen_cluster" in data or b"tsdbd" in data):
        sys.exit(0)
sys.exit(1)
PY
    then
        seen_child=1
        break
    fi
    kill -0 "$SIG_PID" 2>/dev/null || break
    sleep 0.2
done
[ "$seen_child" -eq 1 ] || fail "(c3) timed out waiting for child process referencing $GATE_SIG"

kill -TERM "$SIG_PID"
set +e
wait "$SIG_PID" 2>/dev/null
SIG_RC=$?
set -e
SIG_PID=""
[ "$SIG_RC" -ne 0 ] || fail "(c3) expected non-zero exit after SIGTERM"

# Give exiting tsdbd --exit-with-parent processes a brief moment to vanish, then verify 0 orphans.
orphans=1
for _ in $(seq 1 30); do
    if python3 -I - "$GATE_SIG" <<'PY'
import glob, sys
needle = sys.argv[1].encode()
hits = []
for p in glob.glob("/proc/[0-9]*/cmdline"):
    try:
        data = open(p, "rb").read()
    except OSError:
        continue
    if needle in data and (b"jepsen_cluster" in data or b"tsdbd" in data):
        hits.append(p)
sys.exit(1 if hits else 0)
PY
    then
        orphans=0
        break
    fi
    sleep 0.1
done
[ "$orphans" -eq 0 ] || fail "(c3) orphan jepsen_cluster/tsdbd processes remain referencing $GATE_SIG after SIGTERM"
echo "test_release_gates: (c3) ok"

echo "=== (d) tools/check-release-ops.sh on synthetic --root ==="
OPS_ROOT="$WORK_DIR/ops-root"
mkdir -p "$OPS_ROOT/tools" "$OPS_ROOT/dist/alerts" "$OPS_ROOT/docs" "$OPS_ROOT/tests/alerts" "$OPS_ROOT/tests/cluster/runbooks"

cat > "$OPS_ROOT/dist/alerts/tsdb.rules.yml" <<'YAML'
groups:
  - name: tsdb-tier
    rules: []
YAML

cat > "$OPS_ROOT/docs/metrics.md" <<'MD'
# Metrics
- `tsdb_cluster_quorum_ok`
MD

cat > "$OPS_ROOT/tests/alerts/release.test.yml" <<'YAML'
rule_files:
  - dist/alerts/tsdb-cluster.rules.yml
tests: []
YAML

python3 -I - "$OPS_ROOT" <<'PY'
import os, sys

root = sys.argv[1]
alerts = [
    "TsdbClusterQuorumLost", "TsdbServerNotScraped",
    "TsdbVolumeYoungMarginZero", "TsdbVolumeSettledMarginZero",
    "TsdbVolumeYoungMarginDegraded", "TsdbVolumeSettledMarginDegraded",
    "TsdbVolumeUnavailable", "TsdbVolumeLost", "TsdbVolumeDiverged",
    "TsdbVolumeLocalFault", "TsdbInsertsRefusedFull", "TsdbNoRoomToRebuild",
    "TsdbOutGuardPassed", "TsdbDamageHealBlocked",
    "TsdbDamagedReplicaMinIsrHeld", "TsdbChunkRepairUnrecoverable",
    "TsdbMemberDown", "TsdbDiskDown", "TsdbChunkStoreDown",
    "TsdbFastDiskFilling", "TsdbChunkStoresFull7d", "TsdbRebuildStalled",
    "TsdbSnapshotStalled", "TsdbSettleBacklogOverdue", "TsdbScrubOverdue",
    "TsdbChunkScrubOverdue", "TsdbClockOffset", "TsdbClockUnsynchronized",
    "TsdbVersionsMixed", "TsdbBackupOverdue",
]

with open(os.path.join(root, "dist/alerts/tsdb-cluster.rules.yml"), "w", encoding="utf-8") as f:
    f.write("groups:\n  - name: tsdb-cluster\n    rules:\n")
    for a in alerts:
        f.write(f"      - alert: {a}\n        expr: tsdb_cluster_quorum_ok == 0\n        labels:\n          severity: page\n        annotations:\n          summary: {a}\n          description: {a}\n          runbook: docs/cluster-operations.md#alerts\n")

runbooks = [
    "install", "add-node", "move-replica", "transfer-leader", "reset-replica", "diverged",
    "dead-disk", "dead-node", "two-or-more-down", "salvage",
    "rolling-upgrade", "format-change", "backup-restore",
]
with open(os.path.join(root, "docs/cluster-operations.md"), "w", encoding="utf-8") as f:
    f.write("# Cluster operations\n\n## Alerts\n\n")
    for r in runbooks:
        f.write(f"<!-- runbook {r} -->\n```sh\necho {r}\n```\n\n")
        sp = os.path.join(root, "tests/cluster/runbooks", f"{r}.sh")
        with open(sp, "w", encoding="utf-8") as sf:
            sf.write(f"#!/bin/bash\n# {r}\n")
        os.chmod(sp, 0o755)
PY

cat > "$OPS_ROOT/tests/cluster/runbooks/run.sh" <<'SH'
#!/bin/bash
exit 0
SH
cat > "$OPS_ROOT/tests/cluster/runbooks/lib.sh" <<'SH'
#!/bin/bash
# lib
SH
chmod +x "$OPS_ROOT/tests/cluster/runbooks/run.sh"

cat > "$OPS_ROOT/tools/check-alerts.sh" <<'SH'
#!/bin/bash
set -eu
RULES=""
RELEASE=0
while [ $# -gt 0 ]; do
    case "$1" in
        --release) RELEASE=1; shift ;;
        --no-promtool) shift ;;
        --rules) RULES=$2; shift 2 ;;
        --metrics|--ops|--tests-dir) shift 2 ;;
        *) shift ;;
    esac
done
[ "$RELEASE" -eq 1 ] || { echo "expected --release" >&2; exit 2; }
python3 -I - "$RULES" <<'PY'
import re, sys
REQUIRED = [
    "TsdbClusterQuorumLost", "TsdbServerNotScraped",
    "TsdbVolumeYoungMarginZero", "TsdbVolumeSettledMarginZero",
    "TsdbVolumeYoungMarginDegraded", "TsdbVolumeSettledMarginDegraded",
    "TsdbVolumeUnavailable", "TsdbVolumeLost", "TsdbVolumeDiverged",
    "TsdbVolumeLocalFault", "TsdbInsertsRefusedFull", "TsdbNoRoomToRebuild",
    "TsdbOutGuardPassed", "TsdbDamageHealBlocked",
    "TsdbDamagedReplicaMinIsrHeld", "TsdbChunkRepairUnrecoverable",
    "TsdbMemberDown", "TsdbDiskDown", "TsdbChunkStoreDown",
    "TsdbFastDiskFilling", "TsdbChunkStoresFull7d", "TsdbRebuildStalled",
    "TsdbSnapshotStalled", "TsdbSettleBacklogOverdue", "TsdbScrubOverdue",
    "TsdbChunkScrubOverdue", "TsdbClockOffset", "TsdbClockUnsynchronized",
    "TsdbVersionsMixed", "TsdbBackupOverdue",
]
text = open(sys.argv[1], encoding="utf-8").read()
present = set(re.findall(r"^\s*-\s*alert:\s*(\S+)", text, re.MULTILINE))
missing = [a for a in REQUIRED if a not in present]
if missing:
    sys.stderr.write(f"check-alerts: --release missing required §14.4/§15.4 alerts: {', '.join(missing)}\n")
    sys.exit(1)
PY
SH
chmod +x "$OPS_ROOT/tools/check-alerts.sh"

# (d1) Complete synthetic root must PASS.
bash "$REPO_ROOT/tools/check-release-ops.sh" --root "$OPS_ROOT"

# (d2) Removing one required rule must FAIL naming that rule and p4-rules.
cp "$OPS_ROOT/dist/alerts/tsdb-cluster.rules.yml" "$WORK_DIR/rules.orig.yml"
grep -v "TsdbBackupOverdue" "$WORK_DIR/rules.orig.yml" > "$OPS_ROOT/dist/alerts/tsdb-cluster.rules.yml"
set +e
RULE_ERR=$(bash "$REPO_ROOT/tools/check-release-ops.sh" --root "$OPS_ROOT" 2>&1)
RULE_RC=$?
set -e
[ "$RULE_RC" -ne 0 ] || fail "(d) check-release-ops.sh passed with TsdbBackupOverdue removed"
printf '%s\n' "$RULE_ERR" | grep -q "TsdbBackupOverdue" || fail "(d) missing rule output did not name TsdbBackupOverdue: $RULE_ERR"
printf '%s\n' "$RULE_ERR" | grep -q "p4-rules" || fail "(d) missing rule output did not name p4-rules: $RULE_ERR"
mv "$WORK_DIR/rules.orig.yml" "$OPS_ROOT/dist/alerts/tsdb-cluster.rules.yml"

# (d3) Removing one p5-guide1 runbook script must FAIL naming the runbook and p5-guide1.
cp "$OPS_ROOT/tests/cluster/runbooks/move-replica.sh" "$WORK_DIR/move-replica.sh"
rm "$OPS_ROOT/tests/cluster/runbooks/move-replica.sh"
set +e
RB1_ERR=$(bash "$REPO_ROOT/tools/check-release-ops.sh" --root "$OPS_ROOT" 2>&1)
RB1_RC=$?
set -e
[ "$RB1_RC" -ne 0 ] || fail "(d) check-release-ops.sh passed with move-replica.sh removed"
printf '%s\n' "$RB1_ERR" | grep -q "move-replica" || fail "(d) missing runbook output did not name move-replica: $RB1_ERR"
printf '%s\n' "$RB1_ERR" | grep -q "p5-guide1" || fail "(d) missing runbook output did not name owning step p5-guide1: $RB1_ERR"
mv "$WORK_DIR/move-replica.sh" "$OPS_ROOT/tests/cluster/runbooks/move-replica.sh"

# (d4) Removing one p1-prepare runbook script must FAIL naming the runbook and p1-prepare.
rm "$OPS_ROOT/tests/cluster/runbooks/rolling-upgrade.sh"
set +e
RB_ERR=$(bash "$REPO_ROOT/tools/check-release-ops.sh" --root "$OPS_ROOT" 2>&1)
RB_RC=$?
set -e
[ "$RB_RC" -ne 0 ] || fail "(d) check-release-ops.sh passed with rolling-upgrade.sh removed"
printf '%s\n' "$RB_ERR" | grep -q "rolling-upgrade" || fail "(d) missing runbook output did not name rolling-upgrade: $RB_ERR"
printf '%s\n' "$RB_ERR" | grep -q "p1-prepare" || fail "(d) missing runbook output did not name owning step p1-prepare: $RB_ERR"

echo "test_release_gates: (d) ok"

echo "test_release_gates: ALL PASSED"

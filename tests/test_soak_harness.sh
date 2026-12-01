#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fast automated test suite for P6 soak harness:
#   - soak.sh preflight checks (--budget-gb 999999999 refusal, invalid numeric arg refusal, --dry-run pass)
#   - jepsen_cluster --soak-check-csv (clean flat CSV, 1-sample blip pass, 0/1 post-warmup fail,
#     sustained >10% drift with accurate inc ID, cross-incarnation leak, leakseries CSV)
#   - 30 s mini-soak via soak.sh passing cleanly with summary.txt + resources.csv
#   - live soak mutants (leakseries via real tsdbd VmRSS growth, noretention, lostwrite) all caught
set -eu

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

SCRATCH="${1:-/tmp/tsdb-p6-soak}"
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

BIN="${JEPSEN_CLUSTER_BIN:-./build/jepsen_cluster}"
SOAK_SH="./tests/cluster/soak.sh"

[ -x "$BIN" ] || { echo "test_soak_harness: missing $BIN (build first)" >&2; exit 2; }
[ -x "$SOAK_SH" ] || { echo "test_soak_harness: $SOAK_SH not executable" >&2; exit 2; }

echo "=== 1. soak.sh preflight refusal (--budget-gb 999999999 and invalid --budget-gb abc) ==="
set +e
out=$("$SOAK_SH" --dir "$SCRATCH/preflight-fail" --budget-gb 999999999 --dry-run 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: soak.sh --budget-gb 999999999 unexpectedly succeeded" >&2
    exit 1
fi
echo "$out" | grep -qi "insufficient disk space" || {
    echo "FAIL: soak.sh refusal did not mention insufficient disk space: $out" >&2
    exit 1
}
echo "ok: soak.sh refused excessive disk budget ($out)"

set +e
out=$("$SOAK_SH" --dir "$SCRATCH/preflight-bad" --budget-gb abc --dry-run 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: soak.sh --budget-gb abc unexpectedly succeeded" >&2
    exit 1
fi
echo "$out" | grep -qi "non-negative number" || {
    echo "FAIL: soak.sh did not reject non-numeric --budget-gb: $out" >&2
    exit 1
}
echo "ok: soak.sh rejected invalid --budget-gb ($out)"

echo "=== 2. soak.sh preflight pass (--dry-run) ==="
"$SOAK_SH" --dir "$SCRATCH/preflight-ok" --nodes 5 --seconds 30 --budget-gb 0 --dry-run

echo "=== 3. --soak-check-csv clean flat CSV ==="
CLEAN_CSV="$SCRATCH/clean.csv"
{
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads"
    for k in $(seq 0 15); do
        ts=$((k * 60))
        echo "$ts,0,1,$ts,51200,64,12"
        echo "$ts,1,1,$ts,50800,62,12"
    done
} >"$CLEAN_CSV"
"$BIN" --soak-check-csv "$CLEAN_CSV"

echo "=== 4a. --soak-check-csv 0/1 post-warmup samples fails ==="
SHORT_CSV="$SCRATCH/short.csv"
cat >"$SHORT_CSV" <<'EOF'
ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads
0,0,1,0,50000,64,12
60,0,1,60,50000,64,12
120,0,1,120,50000,64,12
EOF
set +e
out=$("$BIN" --soak-check-csv "$SHORT_CSV" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-check-csv silently passed with <=1 post-warmup sample" >&2
    exit 1
fi
echo "$out" | grep -qi "insufficient post-warmup samples" || {
    echo "FAIL: --soak-check-csv did not report insufficient post-warmup samples: $out" >&2
    exit 1
}
echo "ok: --soak-check-csv failed on insufficient post-warmup samples ($out)"

echo "=== 4b. --soak-check-csv 1-sample transient blip passes ==="
BLIP_CSV="$SCRATCH/blip.csv"
{
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads"
    for k in $(seq 0 14); do
        ts=$((k * 60))
        rss=50000
        thr=12
        if [ "$k" -eq 10 ]; then
            rss=75000
            thr=18
        fi
        echo "$ts,0,1,$ts,$rss,64,$thr"
    done
} >"$BLIP_CSV"
"$BIN" --soak-check-csv "$BLIP_CSV"
echo "ok: --soak-check-csv ignored 1-sample transient blip"

echo "=== 4c. --soak-check-csv sustained >10% drift in inc 2 names inc 2 ==="
INC2_CSV="$SCRATCH/inc2_drift.csv"
{
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads"
    # Warmup samples in inc 1, then inc 2 runs post-warmup and sustains +25% drift
    echo "0,0,1,0,50000,64,12"
    echo "60,0,1,60,50000,64,12"
    echo "120,0,1,120,50000,64,12"
    for k in $(seq 3 14); do
        ts=$((k * 60))
        age=$(( (k - 3) * 60 ))
        rss=50000
        if [ "$k" -ge 10 ]; then
            rss=62500
        fi
        echo "$ts,0,2,$age,$rss,64,12"
    done
} >"$INC2_CSV"
set +e
out=$("$BIN" --soak-check-csv "$INC2_CSV" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-check-csv did not catch sustained drift in inc 2" >&2
    exit 1
fi
echo "$out" | grep -q "RSS drift" && echo "$out" | grep -q "inc 2" || {
    echo "FAIL: --soak-check-csv did not name RSS drift and inc 2: $out" >&2
    exit 1
}
echo "ok: --soak-check-csv caught sustained inc 2 drift ($out)"

echo "=== 4d. --soak-check-csv cross-incarnation leak fails ==="
XINC_CSV="$SCRATCH/xinc_leak.csv"
{
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads"
    for k in $(seq 0 7); do
        ts=$((k * 60))
        echo "$ts,0,1,$ts,50000,64,12"
    done
    for k in $(seq 8 15); do
        ts=$((k * 60))
        age=$(( (k - 8) * 60 ))
        echo "$ts,0,2,$age,60000,64,12"
    done
} >"$XINC_CSV"
set +e
out=$("$BIN" --soak-check-csv "$XINC_CSV" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-check-csv did not catch cross-incarnation leak" >&2
    exit 1
fi
echo "$out" | grep -q "RSS drift across incarnations" || {
    echo "FAIL: --soak-check-csv did not name RSS drift across incarnations: $out" >&2
    exit 1
}
echo "ok: --soak-check-csv caught cross-incarnation leak ($out)"

echo "=== 4e. --soak-check-csv leakseries growing CSV (+3%/sample) ==="
LEAK_CSV="$SCRATCH/leak.csv"
awk 'BEGIN {
    print "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads"
    rss = 50000.0
    for (k = 0; k < 20; k++) {
        ts = k * 60
        printf "%d,0,1,%d,%.0f,64,12\n", ts, ts, rss
        printf "%d,1,1,%d,50000,64,12\n", ts, ts
        rss = rss * 1.03
    }
}' >"$LEAK_CSV"
set +e
out=$("$BIN" --soak-check-csv "$LEAK_CSV" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-check-csv did not catch growing leakseries CSV" >&2
    exit 1
fi
echo "$out" | grep -q "RSS drift" || {
    echo "FAIL: --soak-check-csv did not name 'RSS drift': $out" >&2
    exit 1
}
echo "ok: --soak-check-csv caught leakseries CSV ($out)"

echo "=== 4f. --soak-check-csv m=5 post-warmup with 1-sample FD spike passes ==="
M5_BLIP_CSV="$SCRATCH/m5_blip.csv"
cat >"$M5_BLIP_CSV" <<'EOF'
ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads
0,0,1,0,50000,147,12
60,0,1,60,50000,147,12
120,0,1,120,50000,147,12
180,0,1,180,50000,147,12
240,0,1,240,50000,147,12
300,0,1,300,50000,147,12
360,0,1,360,50000,210,12
420,0,1,420,50000,146,12
EOF
"$BIN" --soak-check-csv "$M5_BLIP_CSV"
echo "ok: --soak-check-csv ignored 1-sample FD spike at m=5"

echo "=== 4g. --soak-check-csv m=5 post-warmup with 2-sample FD tail drift fails ==="
M5_DRIFT_CSV="$SCRATCH/m5_drift.csv"
cat >"$M5_DRIFT_CSV" <<'EOF'
ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads
0,0,1,0,50000,147,12
60,0,1,60,50000,147,12
120,0,1,120,50000,147,12
180,0,1,180,50000,147,12
240,0,1,240,50000,147,12
300,0,1,300,50000,147,12
360,0,1,360,50000,210,12
420,0,1,420,50000,210,12
EOF
set +e
out=$("$BIN" --soak-check-csv "$M5_DRIFT_CSV" 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-check-csv did not catch 2-sample FD tail drift at m=5" >&2
    exit 1
fi
echo "$out" | grep -q "FDs drift" || {
    echo "FAIL: --soak-check-csv did not name 'FDs drift' at m=5: $out" >&2
    exit 1
}
echo "ok: --soak-check-csv caught 2-sample FD tail drift at m=5 ($out)"

echo "=== 5. --soak-check-csv clean CSV with --soak-mutant leakseries ==="
set +e
out=$("$BIN" --soak-check-csv "$CLEAN_CSV" --soak-mutant leakseries 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-check-csv --soak-mutant leakseries did not fail" >&2
    exit 1
fi
echo "$out" | grep -q "RSS drift" || {
    echo "FAIL: --soak-mutant leakseries on CSV did not name 'RSS drift': $out" >&2
    exit 1
}
echo "ok: --soak-check-csv --soak-mutant leakseries caught ($out)"

echo "=== 6. Mini-soak pass (5 nodes, 30 s, sample 2 s, fault 8 s) via soak.sh ==="
PASS_DIR="$SCRATCH/mini-pass"
rm -rf "$PASS_DIR"
"$SOAK_SH" --dir "$PASS_DIR" --nodes 5 --seconds 30 --sample-s 2 --fault-s 8 --rate 2000 --budget-gb 0
grep -q "^STATUS: PASS" "$PASS_DIR/summary.txt" || {
    echo "FAIL: summary.txt missing STATUS: PASS" >&2
    cat "$PASS_DIR/summary.txt" >&2
    exit 1
}
[ -s "$PASS_DIR/resources.csv" ] || { echo "FAIL: missing resources.csv" >&2; exit 1; }
echo "ok: mini-soak passed with summary.txt and resources.csv"

echo "=== 7. Mini-soak mutant: leakseries (real tsdbd VmRSS growth) ==="
LEAK_DIR="$SCRATCH/mut-leakseries"
rm -rf "$LEAK_DIR"
mkdir -p "$LEAK_DIR"
set +e
out=$("$BIN" --dir "$LEAK_DIR" --soak-nodes 5 --soak-seconds 22 --soak-sample-s 2 --soak-fault-s 0 --rate 1000 --soak-mutant leakseries 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-mutant leakseries unexpectedly passed" >&2
    echo "$out" >&2
    exit 1
fi
echo "$out" | grep -q "RSS drift" || {
    echo "FAIL: --soak-mutant leakseries did not fail naming 'RSS drift': $out" >&2
    exit 1
}
echo "ok: live mini-soak caught mutant leakseries (real VmRSS growth)"

echo "=== 8. Mini-soak mutant: noretention ==="
NORET_DIR="$SCRATCH/mut-noretention"
rm -rf "$NORET_DIR"
mkdir -p "$NORET_DIR"
set +e
out=$("$BIN" --dir "$NORET_DIR" --soak-nodes 5 --soak-seconds 22 --soak-sample-s 2 --soak-fault-s 0 --rate 5000 --soak-mutant noretention 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-mutant noretention unexpectedly passed" >&2
    echo "$out" >&2
    exit 1
fi
echo "$out" | grep -qi "retention\|disk growth" || {
    echo "FAIL: --soak-mutant noretention did not fail on disk/retention growth: $out" >&2
    exit 1
}
echo "ok: live mini-soak caught mutant noretention"

echo "=== 9. Mini-soak mutant: lostwrite (real write-path drop) ==="
LOST_DIR="$SCRATCH/mut-lostwrite"
rm -rf "$LOST_DIR"
mkdir -p "$LOST_DIR"
set +e
out=$("$BIN" --dir "$LOST_DIR" --soak-nodes 5 --soak-seconds 15 --soak-sample-s 2 --soak-fault-s 0 --rate 1000 --soak-mutant lostwrite 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: --soak-mutant lostwrite unexpectedly passed" >&2
    echo "$out" >&2
    exit 1
fi
echo "$out" | grep -qi "lost write\|oracle" || {
    echo "FAIL: --soak-mutant lostwrite did not fail on oracle verification: $out" >&2
    exit 1
}
echo "ok: live mini-soak caught mutant lostwrite"

echo "test_soak_harness: ALL PASSED"

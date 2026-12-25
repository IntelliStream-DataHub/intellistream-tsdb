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
SHIMS="$(dirname "$BIN")" # make builds them beside the binary (soak.sh looks for them there as well)
for so in libcrashfs.so liboutagefs.so libclockjump.so; do
    [ -r "$SHIMS/$so" ] || { echo "test_soak_harness: missing $SHIMS/$so (build first)" >&2; exit 2; }
done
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

echo "=== 4h. --soak-check-csv: a server that takes over a volume, or its lead, needs more, and that is no drift ==="
# the last column says which roles the server has had (one bit each); $1 its value after the take-over, $2 a leak on top from ts 1140 on
roles_csv() {
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads,roles"
    for k in $(seq 0 24); do
        ts=$((k * 60)); rss=120000 fds=198 thr=362 roles=2
        if [ "$k" -ge 12 ]; then rss=140000 fds=230 thr=489 roles=$1; fi
        if [ "$k" -ge 19 ]; then rss=$((rss + $2)); fi
        echo "$ts,0,1,$ts,$rss,$fds,$thr,$roles"
    done
}
roles_csv 3 0 >"$SCRATCH/roles_gain.csv"
roles_csv 2 0 >"$SCRATCH/roles_same.csv"
roles_csv 3 20000 >"$SCRATCH/roles_leak.csv"
"$BIN" --soak-check-csv "$SCRATCH/roles_gain.csv" || { echo "FAIL: a gained role was called drift" >&2; exit 1; }
set +e
out=$("$BIN" --soak-check-csv "$SCRATCH/roles_same.csv" 2>&1); rc=$?
out2=$("$BIN" --soak-check-csv "$SCRATCH/roles_leak.csv" 2>&1); rc2=$?
set -e
if [ "$rc" -ne 1 ] || ! echo "$out" | grep -q "drift on node 0"; then
    echo "FAIL: the same rise without a new role passed (exit $rc): $out" >&2; exit 1
fi
if [ "$rc2" -ne 1 ] || ! echo "$out2" | grep -q "RSS drift on node 0"; then
    echo "FAIL: a leak after a gained role passed (exit $rc2): $out2" >&2; exit 1
fi
echo "ok: --soak-check-csv compares samples with the same roles only"

echo "=== 4i. --soak-check-csv: the slack of a short run has no step ==="
# an honest 100 s run went from 43.3 to 48.1 MB and failed, where one from 40.9 to 49.1 passed; more than 8 MiB fails at either size
short_csv() {
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads,roles"
    for k in $(seq 0 20); do rss=$1; [ "$k" -ge 15 ] && rss=$2; echo "$((k * 5)),0,1,$((k * 5)),$rss,64,12,1"; done
}
short_csv 43300 48080 >"$SCRATCH/short_ok.csv"
short_csv 43300 52000 >"$SCRATCH/short_bad.csv"
short_csv 90000 100000 >"$SCRATCH/short_big.csv"
"$BIN" --soak-check-csv "$SCRATCH/short_ok.csv" || { echo "FAIL: 4.8 MB in a short run were called drift" >&2; exit 1; }
for b in short_bad short_big; do
    set +e; out=$("$BIN" --soak-check-csv "$SCRATCH/$b.csv" 2>&1); rc=$?; set -e
    [ "$rc" -eq 1 ] && echo "$out" | grep -q "RSS drift" || { echo "FAIL: $b passed (exit $rc): $out" >&2; exit 1; }
done
echo "ok: --soak-check-csv allows a short run 8 MiB or 10%, whichever is more"

echo "=== 4j. --soak-check-csv: a pool of workers that starts in a server's second life only ==="
# an honest 100 s run failed with 224 threads in the first life and 256 in the second; $1 threads in the second, $2 s between samples
pool_csv() {
    echo "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads,roles"
    for k in $(seq 0 13); do echo "$((k * $2)),3,1,$((k * $2)),60000,64,224,1"; done # the first half of a run is warm-up
    for k in $(seq 14 19); do echo "$((k * $2)),3,2,$(((k - 14) * $2)),60000,64,$1,1"; done
}
pool_csv 256 5 >"$SCRATCH/pool_ok.csv"
pool_csv 270 5 >"$SCRATCH/pool_bad.csv"
pool_csv 256 60 >"$SCRATCH/pool_long.csv"
"$BIN" --soak-check-csv "$SCRATCH/pool_ok.csv" || { echo "FAIL: 32 threads more in a short run were called drift" >&2; exit 1; }
for b in pool_bad pool_long; do
    set +e; out=$("$BIN" --soak-check-csv "$SCRATCH/$b.csv" 2>&1); rc=$?; set -e
    [ "$rc" -eq 1 ] && echo "$out" | grep -q "Threads drift" || { echo "FAIL: $b passed (exit $rc): $out" >&2; exit 1; }
done
echo "ok: --soak-check-csv allows a short run 40 threads or 10%, a long one 10%"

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
# the disk's baseline is taken at 10 s (retention 6 s and two partitions), and 2.2 times that in three samples running fails
NORET_DIR="$SCRATCH/mut-noretention"
rm -rf "$NORET_DIR"
mkdir -p "$NORET_DIR"
set +e
out=$("$BIN" --dir "$NORET_DIR" --soak-nodes 5 --soak-seconds 36 --soak-sample-s 2 --soak-fault-s 0 --rate 5000 --soak-mutant noretention 2>&1)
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

echo "=== 10. Mini-soak, server drops acknowledged inserts (TSDBD_TEST_DROP_INSERTS): the rows check must name the loss ==="
# The oracle (32 keys) cannot see this: tsdbd acknowledges every insert frame of 16 rows or more after the 30th and
# writes nothing. Only the check of the stream and bulk series (and the arch series) can.
DROP_DIR="$SCRATCH/mut-dropinserts"
rm -rf "$DROP_DIR"
mkdir -p "$DROP_DIR"
set +e
out=$(TSDBD_TEST_DROP_INSERTS=30 "$BIN" --dir "$DROP_DIR" --soak-nodes 5 --soak-seconds 30 --soak-sample-s 3 --soak-fault-s 0 --rate 1000 2>&1)
rc=$?
set -e
if [ "$rc" -ne 1 ]; then
    echo "FAIL: a tsdbd that drops acknowledged inserts ended with exit $rc, not 1 (the rows check missed it): $out" >&2
    exit 1
fi
echo "$out" | grep -q "acked row missing" || {
    echo "FAIL: the soak failed but did not name the missing rows: $out" >&2
    exit 1
}
echo "$out" | grep -q "soak rows check:" || { echo "FAIL: no rows-check summary line: $out" >&2; exit 1; }
echo "ok: live mini-soak caught a server that drops acknowledged inserts ($(echo "$out" | grep 'acked row missing' | head -1))"

echo "=== 11. soak.sh passes the fault shims; a soak with faults and no crashfs/outagefs is refused ==="
out=$("$SOAK_SH" --dir "$SCRATCH/shims" --nodes 5 --seconds 30 --budget-gb 0 --dry-run 2>&1)
for f in "--crashfs " "--outagefs " "--clockjump "; do
    echo "$out" | grep -q -- "$f" || { echo "FAIL: soak.sh --dry-run command lacks $f: $out" >&2; exit 1; }
done
set +e
out=$("$BIN" --dir "$SCRATCH/noshims" --soak-nodes 5 --soak-seconds 20 --soak-fault-s 5 --rate 1000 2>&1)
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
    echo "FAIL: a soak with faults and without crashfs/outagefs passed: $out" >&2
    exit 1
fi
echo "$out" | grep -q "eligible faults lack power and slow" || {
    echo "FAIL: the soak without shims did not say that power and slow are missing: $out" >&2
    exit 1
}
echo "ok: soak.sh passes crashfs, outagefs and clockjump; a shimless soak with faults is refused"

echo "=== 12. a leak with the shims preloaded (what soak.sh passes): the RSS check must still name it ==="
# crashfs used to keep 16 KB of memory per directory operation for ever, so the RSS check was switched off whenever it was
# preloaded and the 72 h soak, which always has it, never looked for a leak; the shim's memory is bounded now
LEAKSH_DIR="$SCRATCH/mut-leakseries-shims"
rm -rf "$LEAKSH_DIR"
mkdir -p "$LEAKSH_DIR"
set +e
out=$("$BIN" --dir "$LEAKSH_DIR" --soak-nodes 5 --soak-seconds 40 --soak-sample-s 2 --soak-fault-s 0 --rate 1000 \
    --crashfs "$SHIMS/libcrashfs.so" --outagefs "$SHIMS/liboutagefs.so" --clockjump "$SHIMS/libclockjump.so" \
    --soak-mutant leakseries 2>&1)
rc=$?
set -e
if [ "$rc" -ne 1 ]; then
    echo "FAIL: --soak-mutant leakseries with the shims ended with exit $rc, not 1: $out" >&2
    exit 1
fi
echo "$out" | grep -q "RSS drift" || {
    echo "FAIL: --soak-mutant leakseries with the shims did not fail naming 'RSS drift': $out" >&2
    exit 1
}
echo "ok: the RSS check names a leak with the shims preloaded"

echo "=== 13. honest soaks with a slow read (retention moves under the window) and a slow write (the tick's later calls) ==="
# slowread: 2.6 s between the cut of the records and the first read, retention 6 s (2.2 s of it are the clock skew that the
# check allows). slowwrite: 2.5 s between a tick's insert
# and its bulk insert, delete and replace, which then land below the window the verifier chose. Neither is a fault of tsdb.
for m in slowread slowwrite,slowread; do
    HONEST_DIR="$SCRATCH/honest-$m"
    rm -rf "$HONEST_DIR"
    mkdir -p "$HONEST_DIR"
    set +e
    out=$("$BIN" --dir "$HONEST_DIR" --soak-nodes 5 --soak-seconds 60 --soak-sample-s 3 --soak-fault-s 0 --rate 1000 \
        --soak-mutant "$m" 2>&1)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ]; then
        echo "FAIL: an honest soak ($m) ended with exit $rc: $(echo "$out" | grep -E 'FAIL' | head -3)" >&2
        exit 1
    fi
    echo "$out" | grep -q "soak rows check: [1-9]" || { echo "FAIL: ($m) the rows check read no window: $out" >&2; exit 1; }
done
echo "ok: slow reads and slow writes are not violations"

echo "=== 13b. an honest soak whose record ring forgets operations while the rows check looks for the volume's leader ==="
# smallring: the ring holds about 2 s of the worker's operations and the check waits 0.4 s between choosing its window and
# taking the records. The check chose the window above what was forgotten, but by then more was: it reported rows whose
# inserts it had forgotten as "row ... that the operations on it rule out".
RING_DIR="$SCRATCH/honest-smallring"
rm -rf "$RING_DIR"
mkdir -p "$RING_DIR"
set +e
out=$("$BIN" --dir "$RING_DIR" --soak-nodes 5 --soak-seconds 20 --soak-sample-s 3 --soak-fault-s 0 --rate 1000 \
    --soak-mutant smallring 2>&1)
rc=$?
set -e
if [ "$rc" -ne 0 ]; then
    echo "FAIL: an honest soak (smallring) ended with exit $rc: $(echo "$out" | grep -E 'FAIL' | head -3)" >&2
    exit 1
fi
echo "$out" | grep -q "soak rows check: [1-9]" || { echo "FAIL: (smallring) the rows check read no window: $out" >&2; exit 1; }
echo "ok: operations the ring forgot are not violations"

echo "=== 14. a rows check that read no window is a failure, not a pass ==="
# the arch rows count into the rows total, so a run whose every window was skipped used to end "soak ok" with 124800 rows verified
NOWIN_DIR="$SCRATCH/mut-nowindow"
rm -rf "$NOWIN_DIR"
mkdir -p "$NOWIN_DIR"
set +e
out=$("$BIN" --dir "$NOWIN_DIR" --soak-nodes 5 --soak-seconds 20 --soak-sample-s 3 --soak-fault-s 0 --rate 1000 \
    --soak-mutant nowindow 2>&1)
rc=$?
set -e
if [ "$rc" -ne 1 ]; then
    echo "FAIL: a soak that read no window ended with exit $rc, not 1: $out" >&2
    exit 1
fi
echo "$out" | grep -q "rows check read no window" || { echo "FAIL: the soak did not name the unread windows: $out" >&2; exit 1; }
echo "ok: a rows check that read no window fails"

echo "=== 15. the rebuild fault in a soak: the refused volume of the member whose directory was removed is not a replica that stopped ==="
# nem_rebuild makes the member refuse its volume until `replica reset`; the LOCAL_FAULT check of the soak (ec_div_check) used
# to fail every run that drew it (13 eligible faults, about 140 faults in 72 h)
REB_DIR="$SCRATCH/honest-rebuild"
rm -rf "$REB_DIR"
mkdir -p "$REB_DIR"
set +e
out=$("$BIN" --dir "$REB_DIR" --soak-nodes 5 --soak-seconds 100 --soak-sample-s 5 --soak-fault-s 20 --rate 1000 \
    --soak-mutant onlyrebuild 2>&1)
rc=$?
set -e
echo "$out" | grep -q "fault #[0-9]*: rebuild" || { echo "FAIL: the soak drew no rebuild fault: $out" >&2; exit 1; }
# 100 s, not 150: the settle backlog bound is 120 s for runs up to 300 s and a soak without any fault already shows 118 s
# of oldest wait at 150 s (a key waits for its grace), which is not what this section tests. Nothing else is excused: the run is
# honest and must end with 0 (its descriptor counts too: they drifted only while tsdbd kept the files queued for a dead replica open).
if [ "$rc" -ne 0 ] || echo "$out" | grep -q 'LOCAL_FAULT'; then
    echo "FAIL: an honest soak with the rebuild fault ended with exit $rc: $(echo "$out" | grep -E 'FAIL|LOCAL_FAULT' | head -3)" >&2
    echo "$out" | tail -n 15 >&2
    exit 1
fi
echo "ok: the rebuild fault passes in a soak"

echo "=== 16. a rebuild round whose server lost the volume to a move is void, not a violation, and the next one counts ==="
# the cluster moves replicas by itself (a server that had been OUT): the round removed the directory of a server that had just
# handed kvr on, waited 60 s for a refusal that server had no reason to write, and called it a violation (a 900 s soak did)
MOV_DIR="$SCRATCH/honest-rebuildmoved"
rm -rf "$MOV_DIR"
mkdir -p "$MOV_DIR"
set +e
out=$("$BIN" --dir "$MOV_DIR" --soak-nodes 5 --soak-seconds 100 --soak-sample-s 5 --soak-fault-s 10 --rate 1000 \
    --soak-mutant rebuildmoved 2>&1)
rc=$?
set -e
if [ "$rc" -ne 0 ]; then
    echo "FAIL: a soak whose rebuild round lost its volume to a move ended with exit $rc: $(echo "$out" | grep -E 'FAIL|LOCAL_FAULT' | head -3)" >&2
    echo "$out" | tail -n 15 >&2
    exit 1
fi
echo "$out" | grep -q "rebuildmoved: planted" || { echo "FAIL: the move was not planted: $out" >&2; exit 1; }
[ "$(echo "$out" | grep -c "rebuild: void")" -eq 1 ] || { echo "FAIL: not exactly the planted round was void: $out" >&2; exit 1; }
echo "ok: a round the cluster made void is counted as void"

echo "test_soak_harness: ALL PASSED"

#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Track L0 lossy compression measurement suite (docs/design-lossy.md §5.9, §9, §14).
#
#   bench/lossy/run.sh [--hydraulic SERIES_DIR] [--reps 5] [--n 524288]
#                      [--effort merge|fast] [--skip-db] [--skip-cluster]
#                      [--out RESULTS.md]
#
# Measures today's lossless baseline side by side with error-bounded quantization,
# mantissa truncation, store-on-change, deadband, and swinging door across:
#   1. synthetic sensors (tools/datasets.h), float32 and float64, repeated --reps times
#   2. real UCI hydraulic rig sensors + psi variants (when SERIES_DIR is present)
#   3. dividing-step probe gate misses (O2)
#   4. summary granule entry size via gix_encode (O3)
#   5. columnar WAL bytes/row (O4)
#   6. whole database: tsdb-bench --series 100 --points 1000000 lossless vs --lossy
#   7. cluster peer bytes/row: tools/bench-cluster.sh --mode replicas=3 --quick lossless vs --lossy
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HYDRAULIC=""
HYDRAULIC_EXPLICIT=0
REPS=5
NROWS=524288
EFFORT=merge
SKIP_DB=0
SKIP_CLUSTER=0
OUT=""
WAL_DIR="${TMPDIR:-/tmp}/tsdb-lossy-wal-$$"
WORK_DB="${TMPDIR:-/tmp}/tsdb-lossy-db-$$"
CWORK="${TMPDIR:-/tmp}/tsdb-lossy-cluster-$$"
trap 'rm -rf "$WAL_DIR" "$WORK_DB" "$CWORK"' EXIT

while [ $# -gt 0 ]; do
    case $1 in
    --hydraulic) HYDRAULIC=${2:?}; HYDRAULIC_EXPLICIT=1; shift ;;
    --reps) REPS=${2:?}; shift ;;
    --n) NROWS=${2:?}; shift ;;
    --effort) EFFORT=${2:?}; shift ;;
    --skip-db) SKIP_DB=1 ;;
    --skip-cluster) SKIP_CLUSTER=1 ;;
    --out) OUT=${2:?}; shift ;;
    -h|--help)
        sed -n '2,17p' "$0"
        exit 0 ;;
    *)
        echo "run.sh: unknown option $1" >&2
        exit 2 ;;
    esac
    shift
done

if [ "$HYDRAULIC_EXPLICIT" = 1 ] && [ ! -d "$HYDRAULIC" ]; then
    echo "run.sh: --hydraulic directory not found: $HYDRAULIC" >&2
    exit 2
fi
if [ -z "$HYDRAULIC" ] && [ -d /var/tmp/hydraulic/series ]; then
    HYDRAULIC=/var/tmp/hydraulic/series
fi

make -C "$ROOT" -j"$(nproc 2>/dev/null || echo 4)" -s \
    build/codec-bench build/type-bench build/tsdb-bench build/lossy-bench >&2

run_all() {
    echo "# Lossy compression L0 measurement results"
    echo ""
    echo "- Date: $(date '+%Y-%m-%d %H:%M %Z')"
    echo "- Commit: $(git -C "$ROOT" rev-parse --short HEAD)"
    echo "- Reps: $REPS, synthetic N: $NROWS, codec effort: $EFFORT"
    echo ""

    "$ROOT/build/lossy-bench" --self-test
    "$ROOT/build/lossy-bench" --datasets --n "$NROWS" --reps "$REPS" --effort "$EFFORT"

    if [ -n "$HYDRAULIC" ] && [ -d "$HYDRAULIC" ]; then
        "$ROOT/build/lossy-bench" --hydraulic "$HYDRAULIC" --reps "$REPS" --effort "$EFFORT"
    else
        echo ""
        echo "=== Real hydraulic rig data ==="
        echo "(skipped: pass --hydraulic SERIES_DIR after running bench/hydraulic/get.sh and convert.py)"
    fi

    "$ROOT/build/lossy-bench" --dividing-probe
    "$ROOT/build/lossy-bench" --summary-entries
    "$ROOT/build/lossy-bench" --wal --dir "$WAL_DIR"
    rm -rf "$WAL_DIR"

    if [ "$SKIP_DB" = 0 ]; then
        echo ""
        echo "=== Whole database: tsdb-bench --series 100 --points 1000000 (100 M rows, mixed, n = 1) ==="
        echo ""
        echo "| type | mode | as-loaded B/row | optimized B/row | storage MiB | ratio vs lossless | insert M/s | raw scan M/s |"
        echo "|---|---|---:|---:|---:|---:|---:|---:|"
        mkdir -p "$WORK_DB"
        for vtype in float32 float64; do
            local base_opt=""
            for mode in lossless lossy; do
                local extra=()
                [ "$vtype" = "float64" ] && extra+=(--type float64)
                [ "$mode" = "lossy" ] && extra+=(--lossy)
                local out_txt
                out_txt=$("$ROOT/build/tsdb-bench" --dir "$WORK_DB/$vtype-$mode" --series 100 --points 1000000 --no-fsync "${extra[@]}")
                local loaded opt mib ins raw_s
                loaded=$(printf '%s\n' "$out_txt" | awk '/^as loaded / { print $5 }')
                opt=$(printf '%s\n' "$out_txt" | awk '/^storage / { print $4 }')
                mib=$(printf '%s\n' "$out_txt" | awk '/^storage / { print $2 }')
                ins=$(printf '%s\n' "$out_txt" | awk '/^insert\+generate / { print $4 }')
                raw_s=$(printf '%s\n' "$out_txt" | awk '/^raw scan,/ { print $9 }')
                if [ "$mode" = "lossless" ]; then
                    base_opt=$opt
                    printf '| %s | %s | %s | **%s** | %s | 1.00x | %s | %s |\n' \
                        "$vtype" "$mode" "$loaded" "$opt" "$mib" "$ins" "$raw_s"
                else
                    local ratio
                    ratio=$(awk -v a="$opt" -v b="$base_opt" 'BEGIN { printf "%.2fx", a / b }')
                    printf '| %s | %s | %s | **%s** | %s | %s | %s | %s |\n' \
                        "$vtype" "$mode" "$loaded" "$opt" "$mib" "$ratio" "$ins" "$raw_s"
                fi
            done
        done
        rm -rf "$WORK_DB"
    fi

    if [ "$SKIP_CLUSTER" = 0 ]; then
        echo ""
        echo "=== Cluster replication: bench-cluster.sh --mode replicas=3 --quick (O4) ==="
        echo ""
        echo "| mode | peer total B/row | peer repl B/row | cluster disk B/row | ratio vs lossless |"
        echo "|---|---:|---:|---:|---:|"
        mkdir -p "$CWORK"
        local base_peer=""
        for mode in lossless lossy; do
            local cextra=()
            [ "$mode" = "lossy" ] && cextra+=(--lossy)
            "$ROOT/tools/bench-cluster.sh" --mode replicas=3 --quick --build "$ROOT/build" \
                --dir "$CWORK/scratch-$mode" --out "$CWORK/out-$mode" "${cextra[@]}" >&2
            local netf="$CWORK/out-$mode/raw/cluster-net.1.txt"
            local bpr rbpr dbpr
            bpr=$(awk -F'bytes_per_row=' '/^RESULT / { split($2, a, " "); print a[1] }' "$netf")
            rbpr=$(awk -F'repl_bytes_per_row=' '/^RESULT / { split($2, a, " "); print a[1] }' "$netf")
            dbpr=$(awk -F'disk_bytes_per_row=' '/^RESULT / { split($2, a, " "); print a[1] }' "$netf")
            if [ "$mode" = "lossless" ]; then
                base_peer=$bpr
                printf '| %s | **%s** | %s | %s | 1.00x |\n' "$mode" "$bpr" "$rbpr" "$dbpr"
            else
                local ratio
                ratio=$(awk -v a="$bpr" -v b="$base_peer" 'BEGIN { printf "%.2fx", a / b }')
                printf '| %s | **%s** | %s | %s | %s |\n' "$mode" "$bpr" "$rbpr" "$dbpr" "$ratio"
            fi
        done
        rm -rf "$CWORK"
    fi
}

if [ -n "$OUT" ]; then
    run_all | tee "$OUT"
else
    run_all
fi

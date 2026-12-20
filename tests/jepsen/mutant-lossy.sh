#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Jepsen lossy compression checks must have teeth:
#   - quantafterwal (single-node): WAL holds raw unrounded values while memtable rounds -> jepsen --workload lossy
#     must exit 1 with a raw/off-grid violation after crash/replay.
#   - gennocheck (single-node): small writes skip lossy_gen recheck across a racing finer change -> jepsen --workload
#     lossy must exit 1 with a STEP10(2) bound violation.
#   - replicaquant (cluster): follower apply re-quantizes replicated rows -> jepsen_cluster --workload meta,lossy
#     must exit 1 with a replica difference.
#
# Usage: tests/jepsen/mutant-lossy.sh JEPSEN_DIR [all|single|cluster]
# Env: JEPSEN_BIN, JEPSEN_CLUSTER_BIN, JEPSEN_TSDBD
set -u
dir=${1:?usage: mutant-lossy.sh JEPSEN_DIR [all|single|cluster]}
mode=${2:-all}
case "$mode" in
all | single | cluster) ;;
*) echo "usage: mutant-lossy.sh JEPSEN_DIR [all|single|cluster]" >&2; exit 2 ;;
esac
root=$(cd "$(dirname "$0")/../.." && pwd)
jbin=${JEPSEN_BIN:-$root/build/jepsen}
jcbin=${JEPSEN_CLUSTER_BIN:-$root/build/jepsen_cluster}
tbin=${JEPSEN_TSDBD:-$root/build/tsdbd}
rc=0

run_single() {
    local mut=$1 pat=$2 desc=$3
    local st=0 out=""
    out=$(TSDB_LOSSY_MUTANT="$mut" JEPSEN_TSDBD="$tbin" "$jbin" --dir "$dir" --workload lossy \
        --nemesis kill --seconds 10 --seed 1 2>&1); st=$?
    if [ "$st" -ne 1 ] || ! echo "$out" | grep -Eq "$pat"; then
        echo "mutant-lossy: $mut ($desc) went unnoticed (rc $st, wanted 1)"
        echo "$out" | tail -n 15
        rc=1
    else
        echo "mutant-lossy: $mut caught: $(echo "$out" | grep -E "$pat" | head -n 1)"
    fi
}

run_cluster() {
    local mut=$1 pat=$2 desc=$3
    local st=0 out=""
    out=$(TSDB_LOSSY_MUTANT="$mut" TSDBD="$tbin" TSDB_CLI="${TSDB_CLI:-$root/build/tsdb}" "$jcbin" --dir "$dir-cluster" \
        --workload meta,lossy --nemesis kill --seconds 25 --seed 1 2>&1); st=$?
    if [ "$st" -ne 1 ] || ! echo "$out" | grep -Eq "$pat"; then
        echo "mutant-lossy: $mut ($desc) went unnoticed (rc $st, wanted 1)"
        echo "$out" | tail -n 15
        rc=1
    else
        echo "mutant-lossy: $mut caught: $(echo "$out" | grep -E "$pat" | head -n 1)"
    fi
}

if [ "$mode" = all ] || [ "$mode" = single ]; then
    run_single quantafterwal 'raw/off-grid' 'values logged raw to WAL before rounding'
    run_single gennocheck 'documented STEP10\(2\)' 'racing write skipped lossy_gen recheck'
fi
if [ "$mode" = all ] || [ "$mode" = cluster ]; then
    run_cluster replicaquant 'difference\(s\) between the replicas of lossy' 'follower re-quantized replicated rows'
fi
exit $rc

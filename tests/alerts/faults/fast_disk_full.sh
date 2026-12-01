#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: fill fast disk via TSDB_DISK_USAGE_FILE -> TsdbFastDiskFilling (78%) & TsdbInsertsRefusedFull (92%) -> clear -> resolves.

_fault_fast_disk_full() {
    local rep_nodes target="" n
    rep_nodes=$(vol_replicas_of rep3)
    for n in $rep_nodes; do
        target="$n"
        break
    done
    [ -n "$target" ] || target=1
    local ufile="${E2E_SCRATCH}/n${target}/disk_usage"

    e2e_log "fast_disk_full: setting node $target nvme usage to 78% (>= 75%)"
    printf 'nvme 78 0\n' > "$ufile"
    wait_alert_firing "TsdbFastDiskFilling" 20 "TsdbFastDiskFilling"

    e2e_log "fast_disk_full: setting node $target nvme usage to 92% (>= 90%)"
    printf 'nvme 92 0\n' > "$ufile"
    wait_alert_firing "TsdbInsertsRefusedFull" 20 "TsdbFastDiskFilling|TsdbInsertsRefusedFull"

    e2e_log "fast_disk_full: clearing disk usage override on node $target"
    rm -f "$ufile"
    wait_alerts_resolved 25
}

_fault_fast_disk_full

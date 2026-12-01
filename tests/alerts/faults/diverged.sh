#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: trigger DIVERGED on a rep3 replica -> TsdbVolumeDiverged -> restart to rebuild -> resolves.

_fault_diverged() {
    local rep_lead rep_nodes target="" n
    rep_lead=$(vol_leader_of rep3)
    rep_nodes=$(vol_replicas_of rep3)
    for n in $rep_nodes; do
        [ "$n" != "$rep_lead" ] && { target="$n"; break; }
    done
    [ -n "$target" ] || e2e_fail "diverged: no non-leader replica found for rep3"

    e2e_log "diverged: restarting rep3 replica node $target with plantdiverge,snaphold"
    stop_node "$target" TERM
    start_node "$target" "TSDB_REPLD_TEST=plantdiverge,snaphold"
    wait_node_up "$target" 30
    wait_vol_isr_count rep3 3 30
    wait_alerts_resolved 20

    local allowed="TsdbVolumeDiverged|TsdbVolumeLocalFault|TsdbVolumeUnavailable|TsdbVolumeYoungMarginDegraded|TsdbVolumeYoungMarginZero|TsdbMemberDown|TsdbServerNotScraped"
    e2e_log "diverged: planting DIVERGED on node $target volume 1"
    : > "${E2E_SCRATCH}/n${target}/nvme0/diverge.1"

    wait_alert_firing "TsdbVolumeDiverged" 20 "$allowed"
    wait_alert_firing "TsdbVolumeLocalFault" 20 "$allowed"

    e2e_log "diverged: restarting node $target without snaphold to rebuild from leader snapshot"
    stop_node "$target" TERM
    rm -f "${E2E_SCRATCH}/n${target}/nvme0/diverge.1"
    start_node "$target"
    wait_node_up "$target" 30
    wait_vol_isr_count rep3 3 30
    wait_alerts_resolved 35
}

_fault_diverged

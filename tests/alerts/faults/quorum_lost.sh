#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: stop 3 of 5 voters -> TsdbClusterQuorumLost -> restart -> resolves.

_fault_quorum_lost() {
    local victims="3 4 5"
    local allowed="TsdbClusterQuorumLost|TsdbServerNotScraped|TsdbMemberDown|TsdbVolumeYoungMarginDegraded|TsdbVolumeYoungMarginZero|TsdbVolumeSettledMarginDegraded|TsdbVolumeSettledMarginZero|TsdbVolumeUnavailable"

    e2e_log "quorum_lost: killing 3 of 5 voters ($victims)"
    local n
    for n in $victims; do
        stop_node "$n" KILL
    done

    wait_alert_firing "TsdbClusterQuorumLost" 25 "$allowed"

    e2e_log "quorum_lost: restarting voters ($victims)"
    for n in $victims; do
        start_node "$n"
    done
    wait_status_grep '^group voters 1,2,3,4,5 ' 30
    wait_vol_isr_count rep3 3 30
    if [ "${E2E_HAS_EC:-0}" = "1" ]; then
        wait_vol_isr_count ec21 2 30
    fi
    wait_alerts_resolved 30
}

_fault_quorum_lost

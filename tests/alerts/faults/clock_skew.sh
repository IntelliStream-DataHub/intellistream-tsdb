#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: restart a node with TSDB_TEST_CLOCK_SKEW_MS -> TsdbClockOffset -> restart without skew -> resolves.

_fault_clock_skew() {
    local target=5
    local allowed="TsdbClockOffset|TsdbMemberDown|TsdbServerNotScraped|TsdbVolumeYoungMarginDegraded|TsdbVolumeYoungMarginZero|TsdbVolumeSettledMarginZero|TsdbVolumeSettledMarginDegraded"

    e2e_log "clock_skew: restarting node $target with TSDB_TEST_CLOCK_SKEW_MS=2000"
    stop_node "$target" TERM
    start_node "$target" "TSDB_CLUSTER_TEST=1" "TSDB_TEST_CLOCK_SKEW_MS=2000"
    wait_node_up "$target" 30

    wait_alert_firing "TsdbClockOffset" 25 "$allowed"

    e2e_log "clock_skew: restarting node $target without clock skew"
    stop_node "$target" TERM
    start_node "$target"
    wait_node_up "$target" 30

    # Peer min-RTT window is 60s (CLOCK_EST_WINDOW_NS), so peers clear old skewed samples within ~60s.
    wait_alerts_resolved 80
}

_fault_clock_skew

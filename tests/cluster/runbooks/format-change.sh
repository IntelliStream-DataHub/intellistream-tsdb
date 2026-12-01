#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Format change` (`<!-- runbook format-change -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 3
}

runbook_fault() {
    return 0
}

runbook_check() {
    local new_sec="$RUNBOOK_CLUSTER_DIR/new/secret"
    [ -s "$RUNBOOK_CLUSTER_DIR/cluster.tsdbdump" ] \
        || rb_die "missing exported TSDBDUMP file"
    [ -f "$new_sec" ] || rb_die "missing new cluster secret $new_sec"

    local new_pport1 new_peer1 new_cport1
    new_pport1=$(cut -d' ' -f4 "$RUNBOOK_CLUSTER_DIR/new/n1/port")
    new_peer1="127.0.0.1:$new_pport1"

    local st_json
    st_json=$("$B/tsdb" cluster status --json "$new_peer1" --secret-file "$new_sec") \
        || rb_die "new cluster status --json failed"
    printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
assert d["quorum"]["has_quorum"] is True, d["quorum"]
assert d["health"]["members_up"] == 3, d["health"]
assert d["health"]["volumes_ok"] == 1, d["health"]
' || rb_die "new cluster status check failed"

    rb_wait_volume_isr "$new_peer1" "$new_sec" plant 3
    local lead
    lead=$(rb_vol_leader "$new_peer1" "$new_sec" plant)
    new_cport1=$(cut -d' ' -f1 "$RUNBOOK_CLUSTER_DIR/new/n$lead/port")
    rb_check_data 127.0.0.1 "$new_cport1" "$RUNBOOK_ORACLE_DIR/data.rowbinary"

    local pf pid
    for pf in "$RUNBOOK_CLUSTER_DIR"/new/n*/pid; do
        [ -f "$pf" ] || continue
        pid=$(cat "$pf" 2>/dev/null || true)
        rb_stop_pid "$pid"
    done
    echo "format-change: check ok"
}

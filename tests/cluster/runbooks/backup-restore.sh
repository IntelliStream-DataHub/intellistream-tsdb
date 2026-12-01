#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Backup and restore` (`<!-- runbook backup-restore -->`) in docs/cluster-operations.md.

runbook_setup() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    mkdir -p "$RUNBOOK_ORACLE_DIR"
    rb_make_oracle "$RUNBOOK_ORACLE_DIR/data.rowbinary" 3 4000
    "$B/tsdb" cluster secret "$sec" >/dev/null || rb_die "tsdb cluster secret failed"

    local i
    for i in 1 2 3; do
        local ndir="$RUNBOOK_CLUSTER_DIR/n$i"
        mkdir -p "$ndir/nvme0" "$ndir/hdd0" "$ndir/state"
        "$B/tsdb" disk init "$ndir/nvme0:nvme" >/dev/null || rb_die "disk init nvme0 failed on node $i"
        "$B/tsdb" disk init "$ndir/hdd0:hdd" >/dev/null || rb_die "disk init hdd0 failed on node $i"
        rb_start_node_custom "$i" \
            --disk "$ndir/nvme0:nvme" --disk "$ndir/hdd0:hdd" \
            --ec-settle-grace-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200
    done

    rb_wait_status "$(rb_peer 1)" "$sec" '^node 0 '
    "$B/tsdb" cluster init "$(rb_peer 1)" --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster init failed"
    "$B/tsdb" cluster node add "$(rb_peer 1)" "$(rb_peer 2)" --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster node add 2 failed"
    "$B/tsdb" cluster node add "$(rb_peer 1)" "$(rb_peer 3)" --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster node add 3 failed"
    rb_wait_leader "$(rb_peer 1)" "$sec"
    rb_wait_status "$(rb_peer 1)" "$sec" '^group voters 1,2,3 learners -$'
    for i in 1 2 3; do
        rb_wait_status "$(rb_peer 1)" "$sec" "^member $i up .* volumes_ok 1 "
    done

    "$B/tsdb" cluster volume add "$(rb_peer 1)" plant --redundancy ec=2+1 --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster volume add plant ec=2+1 failed"
    rb_wait_volume_isr "$(rb_peer 1)" "$sec" plant 2

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    sleep 0.5
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    rb_wait_ec_settled "$(rb_peer 1)" "$sec" plant

    "$B/tsdb" cluster status --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["cluster"]["uuid"])' \
        > "$RUNBOOK_ORACLE_DIR/old_uuid.txt" || rb_die "failed to read old cluster UUID"
}

runbook_fault() {
    return 0
}

runbook_check() {
    local new_sec="$RUNBOOK_CLUSTER_DIR/new/secret"
    [ -f "$new_sec" ] || rb_die "missing new cluster secret $new_sec"

    grep -q 'complete=yes' "$RUNBOOK_BLOCK_OUT" || rb_die "missing complete=yes from backup list"
    grep -q 'restore complete' "$RUNBOOK_BLOCK_OUT" || rb_die "missing restore complete line"
    grep -q 'gc_suspended 1' "$RUNBOOK_BLOCK_OUT" || rb_die "expected gc_suspended 1 before gc resume"

    local old_uuid new_pport1 new_peer1 st_json
    old_uuid=$(cat "$RUNBOOK_ORACLE_DIR/old_uuid.txt")
    new_pport1=$(cut -d' ' -f4 "$RUNBOOK_CLUSTER_DIR/new/n1/port")
    new_peer1="127.0.0.1:$new_pport1"

    st_json=$("$B/tsdb" cluster status --json "$new_peer1" --secret-file "$new_sec") \
        || rb_die "restored cluster status --json failed"
    printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
old_uuid = sys.argv[1]
assert d["cluster"]["uuid"] != old_uuid, d["cluster"]
assert d["quorum"]["has_quorum"] is True, d["quorum"]
assert d["health"]["members_up"] == 3, d["health"]
assert d["health"]["volumes_ok"] == 1, d["health"]
' "$old_uuid" || rb_die "restored cluster status check failed"

    local vol_json lead new_cport
    vol_json=$("$B/tsdb" cluster status volume plant --json "$new_peer1" --secret-file "$new_sec") \
        || rb_die "restored volume plant status --json failed"
    lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["redundancy"] == "ec=2+1", v
assert v["gc_suspended"] is False, v
assert v["health"] == "ok", v
assert v["settled_margin"] == 1, v
assert len(v["isr"]) == 2, v
print(v["leader"])
') || rb_die "restored volume plant check failed"

    new_cport=$(cut -d' ' -f1 "$RUNBOOK_CLUSTER_DIR/new/n$lead/port")
    rb_check_data 127.0.0.1 "$new_cport" "$RUNBOOK_ORACLE_DIR/data.rowbinary"

    local pf pid
    for pf in "$RUNBOOK_CLUSTER_DIR"/new/n*/pid; do
        [ -f "$pf" ] || continue
        pid=$(cat "$pf" 2>/dev/null || true)
        rb_stop_pid "$pid"
    done
    echo "backup-restore: check ok"
}

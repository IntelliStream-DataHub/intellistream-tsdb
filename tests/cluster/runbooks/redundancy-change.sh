#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `### Changing volume redundancy` (`<!-- runbook redundancy-change -->`) in docs/cluster-operations.md.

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

    "$B/tsdb" cluster volume add "$(rb_peer 1)" plant --redundancy replicas=3 --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster volume add plant replicas=3 failed"
    rb_wait_volume_isr "$(rb_peer 1)" "$sec" plant 3

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    sleep 0.5
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
}

runbook_fault() {
    return 0
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local vol_json lead
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "status volume plant --json failed"
    lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["redundancy"] == "ec=2+1", v
assert v["health"] == "ok", v
assert v["settled_margin"] == 1, v
assert v["conversion"] is None, v
assert len(v["isr"]) == 2 and len(v["stripe"]) == 3, v
print(v["leader"])
') || rb_die "post-conversion volume status check failed"

    rb_wait_ec_settled "$(rb_peer 1)" "$sec" plant
    find "$RUNBOOK_CLUSTER_DIR"/n*/nvme0/v1 -maxdepth 1 -name '*.ec' ! -name 'retired_*' ! -name 'tmp_*' 2>/dev/null | grep -q . \
        || rb_die "expected .ec parts after conversion to ec=2+1"

    rb_check_data 127.0.0.1 "$(rb_cport "$lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "redundancy-change: check ok"
}

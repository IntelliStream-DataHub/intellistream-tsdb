#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Dead disk` (`<!-- runbook dead-disk -->`) in docs/cluster-operations.md.

runbook_setup() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    mkdir -p "$RUNBOOK_ORACLE_DIR"
    rb_make_oracle "$RUNBOOK_ORACLE_DIR/data.rowbinary" 3 4000
    "$B/tsdb" cluster secret "$sec" >/dev/null || rb_die "tsdb cluster secret failed"

    local i
    for i in 1 2 3; do
        local ndir="$RUNBOOK_CLUSTER_DIR/n$i"
        mkdir -p "$ndir/nvme0" "$ndir/hdd0" "$ndir/hdd1" "$ndir/state"
        "$B/tsdb" disk init "$ndir/nvme0:nvme" >/dev/null || rb_die "disk init nvme0 failed on node $i"
        "$B/tsdb" disk init "$ndir/hdd0:hdd" >/dev/null || rb_die "disk init hdd0 failed on node $i"
        "$B/tsdb" disk init "$ndir/hdd1:hdd" >/dev/null || rb_die "disk init hdd1 failed on node $i"
        rb_start_node_custom "$i" \
            --disk "$ndir/nvme0:nvme" --disk "$ndir/hdd0:hdd" --disk "$ndir/hdd1:hdd" \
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
        rb_wait_status "$(rb_peer 1)" "$sec" "^member $i up .* volumes_ok 1 .* disks 3$"
    done

    "$B/tsdb" cluster volume add "$(rb_peer 1)" plant --redundancy ec=2+1 --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster volume add plant ec=2+1 failed"
    rb_wait_volume_isr "$(rb_peer 1)" "$sec" plant 2

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    sleep 0.5
    # A second load triggers idle merge/rewrite_alone so parts reach level >= 1 and settle to HDDs.
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    rb_wait_ec_settled "$(rb_peer 1)" "$sec" plant
}

runbook_fault() {
    local cand sid="" dir=""
    for cand in "$RUNBOOK_CLUSTER_DIR/n1/hdd0" "$RUNBOOK_CLUSTER_DIR/n1/hdd1"; do
        if find "$cand/chunks" -type f 2>/dev/null | grep -q .; then
            dir="$cand"
            sid=$("$B/tsdb" disk show "$cand" | awk '$1 == "store_id:" { print $2 }')
            break
        fi
    done
    [ -n "$sid" ] || rb_die "expected settled chunks on at least one HDD of node 1"
    printf '%s %s\n' "$dir" "$sid" > "$RUNBOOK_ORACLE_DIR/old_hdd.txt"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local old_dir old_sid new_sid
    read -r old_dir old_sid < "$RUNBOOK_ORACLE_DIR/old_hdd.txt"

    grep -q 'marked out' "$RUNBOOK_BLOCK_OUT" || rb_die "missing 'marked out' output in block"
    grep -q 'marked destroyed for replacement' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing 'marked destroyed for replacement' output in block"

    grep -q 'complete; store retired' "$RUNBOOK_CLUSTER_DIR/n1/log" \
        || rb_die "the server never logged that the drain finished ('store retired') before the disk was replaced"

    new_sid=$("$B/tsdb" disk show "$old_dir" | awk '$1 == "store_id:" { print $2 }')
    [ -n "$new_sid" ] && [ "$new_sid" != "$old_sid" ] \
        || rb_die "expected new store_id on $old_dir after disk replace (old=$old_sid new=${new_sid:-})"

    local disks_json
    disks_json=$("$B/tsdb" cluster status disks --json "$(rb_peer 2)" --secret-file "$sec") \
        || rb_die "status disks --json failed"
    printf '%s\n' "$disks_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
old_sid, new_sid = sys.argv[1], sys.argv[2]
hdd = [c for c in d["classes"] if c["class"] == "hdd"]
assert len(hdd) == 1 and hdd[0]["disks_up"] == 6, hdd
by_id = {x["store_id"]: x for x in d["disks"]}
assert new_sid in by_id and by_id[new_sid]["state"] == "up", by_id
assert old_sid not in by_id or by_id[old_sid]["state"] == "destroyed", by_id
' "$old_sid" "$new_sid" || rb_die "post-replace disk status check failed"

    local vol_json lead
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 2)" --secret-file "$sec") \
        || rb_die "status volume plant --json failed"
    lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["health"] == "ok", v
assert v["settled_margin"] == 1, v
assert len(v["isr"]) == 2, v
print(v["leader"])
') || rb_die "post-replace volume plant check failed"

    rb_check_data 127.0.0.1 "$(rb_cport "$lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "dead-disk: check ok"
}

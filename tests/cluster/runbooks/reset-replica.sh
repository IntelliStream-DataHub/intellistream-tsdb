#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `### Resetting a lost or broken replica` (`<!-- runbook reset-replica -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 3
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local lost old_rid
    read -r lost old_rid < <("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
lead = v["leader"]
for r in v["replicas"]:
    if r["node"] != lead:
        print(r["node"], r["rid"])
        break
')
    [ -n "${lost:-}" ] && [ -n "${old_rid:-}" ] || rb_die "failed to select follower replica"
    printf '%s %s\n' "$lost" "$old_rid" > "$RUNBOOK_ORACLE_DIR/lost_replica.txt"

    local survivor=$((lost % 3 + 1))
    rb_stop_node "$lost"
    rb_wait_status "$(rb_peer "$survivor")" "$sec" "^member $lost down "

    rm -rf "$RUNBOOK_CLUSTER_DIR/n$lost/nvme/v1"
    rb_start_node "$lost"
    rb_wait_status "$(rb_peer "$survivor")" "$sec" "^member $lost up "

    local found=0
    for _ in $(seq 150); do
        if grep -q 'tsdb cluster replica reset' "$RUNBOOK_CLUSTER_DIR/n$lost/log" 2>/dev/null; then
            found=1
            break
        fi
        sleep 0.2
    done
    [ "$found" -eq 1 ] || rb_die "node $lost log did not report missing v1 / replica reset"

    local vpeer
    vpeer=$(rb_peer "$survivor")
    for _ in $(seq 150); do
        if "$B/tsdb" cluster status volume plant "$vpeer" --secret-file "$sec" 2>/dev/null \
            | grep -qE "^replica node $lost .* report_health local-fault "; then
            return 0
        fi
        sleep 0.2
    done
    rb_die "volume plant did not show report_health local-fault for node $lost"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local lost old_rid
    read -r lost old_rid < "$RUNBOOK_ORACLE_DIR/lost_replica.txt"

    grep -qE "^volume 1: reset of node $lost proposed" "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing reset proposed line for node $lost in block output"

    local vol_json
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "tsdb cluster status volume plant --json failed"
    printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
lost, old_rid = int(sys.argv[1]), sys.argv[2]
assert v["health"] == "ok", v
assert v["young_margin"] == 2, v
assert sorted(v["isr"]) == [1, 2, 3], v
rep = [r for r in v["replicas"] if r["node"] == lost]
assert len(rep) == 1, v["replicas"]
assert rep[0]["rid"] != old_rid, (old_rid, rep[0])
assert rep[0]["learner"] is False, rep[0]
' "$lost" "$old_rid" || rb_die "post-reset volume check failed"

    [ -d "$RUNBOOK_CLUSTER_DIR/n$lost/nvme/v1" ] || rb_die "rebuilt v1 directory missing on node $lost"
    rb_transfer_and_verify "$(rb_peer 1)" "$sec" 1 plant "$lost"
    echo "reset-replica: check ok"
}

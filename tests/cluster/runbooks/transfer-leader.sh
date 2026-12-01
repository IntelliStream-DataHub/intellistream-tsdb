#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `### Transferring volume leadership` (`<!-- runbook transfer-leader -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 3
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    "$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["health"] == "ok" and sorted(v["isr"]) == [1, 2, 3], v
print(v["leader"], v["epoch"])
' > "$RUNBOOK_ORACLE_DIR/before_transfer.txt" || rb_die "failed to record pre-transfer leader"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local xfer_line target new_ep
    xfer_line=$(grep -m1 -E '^node [0-9]+ leads at epoch [0-9]+' "$RUNBOOK_BLOCK_OUT" || true)
    [ -n "$xfer_line" ] || rb_die "missing transfer confirmation line in block output"
    read -r target new_ep < <(printf '%s\n' "$xfer_line" | sed -E 's/^node ([0-9]+) leads at epoch ([0-9]+).*/\1 \2/')

    local old_lead old_epoch new_lead
    read -r old_lead old_epoch < "$RUNBOOK_ORACLE_DIR/before_transfer.txt"

    local vol_json
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "tsdb cluster status volume plant --json failed"
    new_lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
old_lead, old_epoch = int(sys.argv[1]), int(sys.argv[2])
target, new_ep = int(sys.argv[3]), int(sys.argv[4])
assert v["health"] == "ok", v
assert v["young_margin"] == 2, v
assert sorted(v["isr"]) == [1, 2, 3], v
assert v["leader"] == target and v["leader"] != old_lead, v
assert v["epoch"] >= new_ep and v["epoch"] > old_epoch, v
print(v["leader"])
' "$old_lead" "$old_epoch" "$target" "$new_ep") || rb_die "post-transfer volume check failed"

    # Verify oracle data directly from the new leader and from a follower.
    rb_check_data 127.0.0.1 "$(rb_cport "$new_lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    rb_check_data 127.0.0.1 "$(rb_cport "$old_lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "transfer-leader: check ok"
}

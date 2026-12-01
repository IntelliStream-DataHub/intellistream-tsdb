#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `### Moving a log replica` (`<!-- runbook move-replica -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 4
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    "$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["health"] == "ok", v
assert len(v["replicas"]) == 3 and len(v["isr"]) == 3, v
reps = sorted(r["node"] for r in v["replicas"])
spare = [n for n in (1, 2, 3, 4) if n not in reps]
assert len(spare) == 1, (reps, spare)
print(v["leader"], ",".join(str(x) for x in reps), spare[0])
' > "$RUNBOOK_ORACLE_DIR/before_move.txt" || rb_die "failed to record pre-move state"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local move_line from to_node
    move_line=$(grep -m1 -E '^move of volume 1 from node [0-9]+ to node [0-9]+: proposed' "$RUNBOOK_BLOCK_OUT" || true)
    [ -n "$move_line" ] || rb_die "missing move proposed line in block output"
    read -r from to_node < <(printf '%s\n' "$move_line" | sed -E 's/^move of volume 1 from node ([0-9]+) to node ([0-9]+): proposed.*/\1 \2/')

    local lead before_reps spare
    read -r lead before_reps spare < "$RUNBOOK_ORACLE_DIR/before_move.txt"
    [ "$to_node" = "$spare" ] || rb_die "expected move target $spare, got $to_node"

    local vol_json
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "tsdb cluster status volume plant --json failed"
    printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
spare = int(sys.argv[1])
from_node = int(sys.argv[2])
before = {int(x) for x in sys.argv[3].split(",")}
reps = [r["node"] for r in v["replicas"]]
assert v["health"] == "ok", v
assert v["young_margin"] == 2, v
assert len(v["isr"]) == 3 and len(reps) == 3, v
assert all(not r["learner"] for r in v["replicas"]), v["replicas"]
assert spare in reps and spare in v["isr"], (spare, v)
assert from_node not in reps and from_node not in v["isr"], (from_node, v)
assert set(reps) != before, (before, reps)
' "$spare" "$from" "${before_reps// /,}" || rb_die "post-move volume check failed"

    [ -d "$RUNBOOK_CLUSTER_DIR/n$spare/nvme/v1" ] \
        || rb_die "moved replica directory missing on node $spare"
    local gone=0
    for _ in $(seq 50); do
        if [ ! -e "$RUNBOOK_CLUSTER_DIR/n$from/nvme/v1" ]; then
            gone=1
            break
        fi
        sleep 0.1
    done
    [ "$gone" -eq 1 ] || rb_die "old replica directory n$from/nvme/v1 was not removed"

    rb_transfer_and_verify "$(rb_peer 1)" "$sec" 1 plant "$spare"
    echo "move-replica: check ok"
}

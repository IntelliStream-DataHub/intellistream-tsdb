#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Dead node` (`<!-- runbook dead-node -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 4
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local victim surv
    read -r victim surv < <("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
lead = v["leader"]
reps = [r["node"] for r in v["replicas"]]
victim = [n for n in reps if n != lead][0]
surv = lead
print(victim, surv)
')
    [ -n "${victim:-}" ] && [ -n "${surv:-}" ] || rb_die "failed to select victim follower"
    printf '%s %s\n' "$victim" "$surv" > "$RUNBOOK_ORACLE_DIR/dead_node.txt"

    rb_stop_node "$victim"
    rb_wait_status "$(rb_peer "$surv")" "$sec" "^member $victim down "
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local victim surv
    read -r victim surv < "$RUNBOOK_ORACLE_DIR/dead_node.txt"

    grep -q "held" "$RUNBOOK_BLOCK_OUT" || rb_die "missing hold confirmation in block output"
    grep -q "hold released" "$RUNBOOK_BLOCK_OUT" || rb_die "missing hold release confirmation in block output"
    grep -qE "^member $victim (marked )?out|out" "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing node out confirmation in block output"
    grep -q "declared destroyed" "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing node destroyed confirmation in block output"

    local st_json
    st_json=$("$B/tsdb" cluster status --json "$(rb_peer "$surv")" --secret-file "$sec") \
        || rb_die "cluster status --json failed"
    printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
victim = int(sys.argv[1])
h = d["health"]
assert h["members_up"] == 3 and h["members_destroyed"] == 1, h
assert h["volumes_ok"] == 1 and h["volumes_degraded"] == 0, h
mv = [m for m in d["members"] if m["id"] == victim]
assert len(mv) == 1 and mv[0]["state"] == "destroyed", mv
' "$victim" || rb_die "post-dead-node status check failed"

    local vol_json lead
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer "$surv")" --secret-file "$sec") \
        || rb_die "status volume plant --json failed"
    lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
victim = int(sys.argv[1])
assert v["health"] == "ok", v
assert v["young_margin"] == 2, v
assert len(v["isr"]) == 3 and victim not in v["isr"], v
assert all(not r["learner"] for r in v["replicas"]), v["replicas"]
print(v["leader"])
' "$victim") || rb_die "post-dead-node volume check failed"

    rb_check_data 127.0.0.1 "$(rb_cport "$lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "dead-node: check ok"
}

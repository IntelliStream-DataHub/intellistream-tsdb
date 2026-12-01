#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `<!-- runbook diverged -->` (`## Two or more down`) in docs/cluster-operations.md.

runbook_setup() {
    export TSDB_REPLD_TEST=plantdiverge
    rb_setup_cluster 3
    unset TSDB_REPLD_TEST
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local old_lead old_epoch old_rid
    read -r old_lead old_epoch old_rid < <("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
lead = v["leader"]
rid = [r["rid"] for r in v["replicas"] if r["node"] == lead][0]
print(lead, v["epoch"], rid)
')
    [ -n "${old_lead:-}" ] || rb_die "failed to query volume plant leader"
    printf '%s %s %s\n' "$old_lead" "$old_epoch" "$old_rid" > "$RUNBOOK_ORACLE_DIR/before_diverge.txt"

    # Trigger DIVERGED on the volume leader: it deposes, fails over, persists v1/DIVERGED,
    # and remains in local-fault out of the ISR until reset and rebuilt.
    : > "$RUNBOOK_CLUSTER_DIR/n$old_lead/nvme/diverge.1"

    local survivor=$((old_lead % 3 + 1))
    local vpeer
    vpeer=$(rb_peer "$survivor")
    for _ in $(seq 150); do
        if [ -f "$RUNBOOK_CLUSTER_DIR/n$old_lead/nvme/v1/DIVERGED" ] \
            && "$B/tsdb" cluster status volume plant --json "$vpeer" --secret-file "$sec" 2>/dev/null \
            | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
old_lead, old_epoch = int(sys.argv[1]), int(sys.argv[2])
ok = (
    v["leader"] != old_lead
    and v["epoch"] > old_epoch
    and old_lead not in v["isr"]
    and v["health"] == "degraded"
    and "replica_fault" in (v.get("warnings") or [])
)
sys.exit(0 if ok else 1)
' "$old_lead" "$old_epoch" 2>/dev/null; then
            "$B/tsdb" cluster status volume plant "$vpeer" --secret-file "$sec" 2>/dev/null \
                | grep -qE "^replica node $old_lead .* report_health local-fault " && return 0
        fi
        sleep 0.2
    done
    rb_die "timed out waiting for DIVERGED failover and local-fault on node $old_lead"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local old_lead old_epoch old_rid
    read -r old_lead old_epoch old_rid < "$RUNBOOK_ORACLE_DIR/before_diverge.txt"

    grep -q 'DIVERGED\|planted by a test' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing DIVERGED inspection output in block output"
    grep -qE "^volume 1: reset of node $old_lead proposed" "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing reset proposed line for node $old_lead in block output"

    local vol_json
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "tsdb cluster status volume plant --json failed"
    printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
old_lead, old_epoch, old_rid = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
assert v["health"] == "ok", v
assert v["young_margin"] == 2, v
assert sorted(v["isr"]) == [1, 2, 3], v
assert v["epoch"] > old_epoch, v
rep = [r for r in v["replicas"] if r["node"] == old_lead]
assert len(rep) == 1 and rep[0]["rid"] != old_rid and rep[0]["learner"] is False, rep
' "$old_lead" "$old_epoch" "$old_rid" || rb_die "post-diverged rebuild check failed"

    [ -d "$RUNBOOK_CLUSTER_DIR/n$old_lead/nvme/v1.lost-$old_rid" ] \
        || rb_die "expected set-aside directory v1.lost-$old_rid on node $old_lead"
    [ ! -e "$RUNBOOK_CLUSTER_DIR/n$old_lead/nvme/v1/DIVERGED" ] \
        || rb_die "rebuilt v1 on node $old_lead still contains DIVERGED"

    rb_transfer_and_verify "$(rb_peer 1)" "$sec" 1 plant "$old_lead"
    echo "diverged: check ok"
}

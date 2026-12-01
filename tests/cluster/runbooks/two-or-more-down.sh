#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Two or more down` (`<!-- runbook two-or-more-down -->`) in docs/cluster-operations.md.

runbook_setup() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    mkdir -p "$RUNBOOK_ORACLE_DIR"
    rb_make_oracle "$RUNBOOK_ORACLE_DIR/data.rowbinary" 3 4000
    "$B/tsdb" cluster secret "$sec" >/dev/null || rb_die "tsdb cluster secret failed"

    local i
    for i in 1 2 3 4 5; do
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
    for i in 2 3 4 5; do
        "$B/tsdb" cluster node add "$(rb_peer 1)" "$(rb_peer "$i")" --secret-file "$sec" >/dev/null \
            || rb_die "tsdb cluster node add $i failed"
    done
    rb_wait_leader "$(rb_peer 1)" "$sec"
    rb_wait_status "$(rb_peer 1)" "$sec" '^group voters 1,2,3,4,5 learners -$'
    for i in 1 2 3 4 5; do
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
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local d1 d2 surv
    read -r d1 d2 surv < <("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
stripe = [s["node"] for s in v["stripe"]]
d1, d2 = stripe[0], stripe[1]
surv = [n for n in (1, 2, 3, 4, 5) if n not in (d1, d2)][0]
print(d1, d2, surv)
')
    [ -n "${d1:-}" ] && [ -n "${d2:-}" ] && [ -n "${surv:-}" ] || rb_die "failed to select two stripe holders"
    printf '%s %s %s\n' "$d1" "$d2" "$surv" > "$RUNBOOK_ORACLE_DIR/two_down.txt"

    rb_stop_node "$d1"
    rb_stop_node "$d2"
    rb_wait_status "$(rb_peer "$surv")" "$sec" "^member $d1 down "
    rb_wait_status "$(rb_peer "$surv")" "$sec" "^member $d2 down "

    local p_surv
    p_surv=$(rb_peer "$surv")
    for _ in $(seq 150); do
        if "$B/tsdb" cluster status volume plant --json "$p_surv" --secret-file "$sec" 2>/dev/null \
            | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
sys.exit(0 if v["health"] == "unavailable" and v["settled_state"] == "unavailable" else 1)
' 2>/dev/null; then
            return 0
        fi
        sleep 0.2
    done
    rb_die "volume plant did not report health=unavailable / settled_state=unavailable"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local d1 d2 surv
    read -r d1 d2 surv < "$RUNBOOK_ORACLE_DIR/two_down.txt"

    grep -qE '^volume 1 name plant .* health unavailable ' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing unavailable volume state in block output"
    grep -q 'settled_state unavailable' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing settled_state unavailable in block output"

    local vol_json lead
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer "$surv")" --secret-file "$sec") \
        || rb_die "status volume plant --json failed"
    lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["health"] == "ok", v
assert v["settled_state"] == "ok", v
assert v["settled_margin"] == 1, v
assert v["young_margin"] == 1, v
assert len(v["isr"]) == 2, v
print(v["leader"])
') || rb_die "post-recovery volume plant check failed"

    rb_check_data 127.0.0.1 "$(rb_cport "$lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "two-or-more-down: check ok"
}

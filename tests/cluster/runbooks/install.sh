#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Install` in docs/cluster-operations.md.

runbook_setup() {
    mkdir -p "$RUNBOOK_ORACLE_DIR"
    rb_make_oracle "$RUNBOOK_ORACLE_DIR/data.rowbinary" 3 500
}

runbook_fault() {
    return 0
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    [ -f "$sec" ] || rb_die "missing cluster secret $sec"

    grep -qE '^initialised: node 1 at 127\.0\.0\.1:[0-9]+$' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing cluster init line in block output"
    local added_count
    added_count=$(grep -cE '^added 127\.0\.0\.1:[0-9]+$' "$RUNBOOK_BLOCK_OUT" || true)
    [ "$added_count" -eq 2 ] || rb_die "expected 2 'added 127.0.0.1:PORT' lines, got $added_count"
    grep -qxF 'added volume plant: number 1' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing 'added volume plant: number 1' in block output"
    rb_check_client_example_output "$RUNBOOK_BLOCK_OUT"

    local p1 p2 p3
    p1=$(rb_peer 1)
    p2=$(rb_peer 2)
    p3=$(rb_peer 3)

    local peer st_json
    for peer in "$p1" "$p2" "$p3"; do
        st_json=$("$B/tsdb" cluster status --json "$peer" --secret-file "$sec") \
            || rb_die "tsdb cluster status --json failed on $peer"
        printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
q = d["quorum"]
h = d["health"]
assert q["has_quorum"] is True, q
assert q["voters"] == [1, 2, 3], q
assert q["learners"] == [], q
assert h["members_total"] == 3 and h["members_up"] == 3, h
assert h["volumes_total"] == 1 and h["volumes_ok"] == 1, h
assert h["volumes_degraded"] == 0 and h["volumes_unavailable"] == 0 and h["volumes_lost"] == 0, h
' || rb_die "cluster status --json check failed on $peer"
    done

    local vol_json
    vol_json=$("$B/tsdb" cluster status volume plant --json "$p1" --secret-file "$sec") \
        || rb_die "tsdb cluster status volume plant --json failed"
    printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert v["name"] == "plant", v
assert v["redundancy"] == "replicas=3", v
assert v["health"] == "ok", v
assert sorted(v["isr"]) == [1, 2, 3], v
assert v["young_margin"] == 2, v
assert len(v["replicas"]) == 3, v
for r in v["replicas"]:
    assert r["open_gen"] >= 1, r
' || rb_die "volume plant status --json check failed"

    # Re-run client-example through node 2 and verify against the mathematical oracle.
    local c2_out="$RUNBOOK_ORACLE_DIR/client2.out"
    TSDB_VOLUME=plant "$B/client-example" 127.0.0.1 "$(rb_cport 2)" >"$c2_out" \
        || rb_die "client-example failed against node 2"
    rb_check_client_example_output "$c2_out"

    # Load oracle dataset via node 1 and verify exact equality against the oracle via node 3.
    rb_load_data 127.0.0.1 "$(rb_cport 1)" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    rb_check_data 127.0.0.1 "$(rb_cport 3)" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "install: check ok"
}

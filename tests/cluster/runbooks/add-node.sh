#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `### Adding a node` (`<!-- runbook add-node -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 3
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    local st_json
    st_json=$("$B/tsdb" cluster status --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "baseline status failed"
    printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
assert d["health"]["members_total"] == 3 and d["health"]["members_up"] == 3, d["health"]
' || rb_die "expected 3 up members before add-node"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    grep -qE '^added 127\.0\.0\.1:[0-9]+$' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing 'added 127.0.0.1:PORT' line in block output"

    local p1 p4 peer st_json
    p1=$(rb_peer 1)
    p4=$(rb_peer 4)
    rb_wait_port_file "$RUNBOOK_CLUSTER_DIR/n4/port" "$(cat "$RUNBOOK_CLUSTER_DIR/n4/pid")"

    for peer in "$p1" "$p4"; do
        st_json=$("$B/tsdb" cluster status --json "$peer" --secret-file "$sec") \
            || rb_die "tsdb cluster status --json failed on $peer"
        printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
is_core = sys.argv[1] == "core"
q = d["quorum"]
h = d["health"]
if is_core:
    assert d["node"]["mode"] == "core", d["node"]
    assert q["has_quorum"] is True, q
    assert q["voters"] == [1, 2, 3], q
else:
    assert d["node"]["mode"] == "watch", d["node"]
assert h["members_total"] == 4 and h["members_up"] == 4, h
assert h["volumes_total"] == 1 and h["volumes_ok"] == 1, h
m4 = [m for m in d["members"] if m["id"] == 4]
assert len(m4) == 1 and m4[0]["state"] == "up" and m4[0]["volumes_ok"] is True, m4
' "$( [ "$peer" = "$p1" ] && echo core || echo watch )" || rb_die "cluster status --json check failed on $peer"
    done

    # Verify client read/write forwarding through the newly added node 4,
    # and verify exact oracle data equality across the volume replicas.
    local c4_out="$RUNBOOK_ORACLE_DIR/client4.out"
    TSDB_VOLUME=plant "$B/client-example" 127.0.0.1 "$(rb_cport 4)" >"$c4_out" \
        || rb_die "client-example failed against node 4"
    rb_check_client_example_output "$c4_out"

    rb_check_data 127.0.0.1 "$(rb_cport 1)" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    rb_check_data 127.0.0.1 "$(rb_cport 2)" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "add-node: check ok"
}

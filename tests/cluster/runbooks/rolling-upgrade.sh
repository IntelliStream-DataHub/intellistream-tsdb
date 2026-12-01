#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Rolling upgrades` (`<!-- runbook rolling-upgrade -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 3
}

runbook_fault() {
    return 0
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    grep -q 'rolling upgrade possible' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing 'rolling upgrade possible' from upgrade check"
    local ready_cnt
    ready_cnt=$(grep -c 'READY' "$RUNBOOK_BLOCK_OUT" || true)
    [ "$ready_cnt" -ge 3 ] || rb_die "expected READY output for all 3 prepared nodes, got $ready_cnt"

    local upg_json
    upg_json=$("$B/tsdb" cluster upgrade status --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "upgrade status --json failed"
    printf '%s\n' "$upg_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
assert d["mixed_builds"] is False, d
assert d["prepared"] is None, d
assert len(d["members"]) == 3, d
for m in d["members"]:
    assert m["state"] == "up", m
    assert m["prepared"] is False, m
' || rb_die "post-upgrade status --json check failed"

    local st_json
    st_json=$("$B/tsdb" cluster status --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "cluster status --json failed"
    printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
assert d["quorum"]["has_quorum"] is True, d["quorum"]
assert d["health"]["members_up"] == 3, d["health"]
assert d["health"]["volumes_ok"] == 1, d["health"]
for m in d["members"]:
    assert m["incarnation"] >= 2, m
' || rb_die "post-upgrade member incarnation check failed"

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    rb_wait_volume_isr "$(rb_peer 1)" "$sec" plant 3
    rb_check_data 127.0.0.1 "$(rb_cport "$lead")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
    echo "rolling-upgrade: check ok"
}

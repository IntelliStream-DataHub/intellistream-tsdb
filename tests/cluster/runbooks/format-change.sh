#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Format change` (`<!-- runbook format-change -->`) in docs/cluster-operations.md.

runbook_setup() {
    rb_setup_cluster 3
}

# A producer that keeps writing while the window opens: round i sends an oracle of i series (the first i-1 series
# are the same rows again, series i is new) and, once the cluster acknowledged it, records i in "acked". It stops
# when the block says so ("writers-stop": the operator's "stop your producers"), after the round that is running,
# and then writes "writers-done". A round that fails (the servers were stopped under it) is never recorded, so
# "acked" is only ever what a client was told is on disk. The new cluster must hold all of it.
rb_format_writer() {
    local d="$RUNBOOK_CLUSTER_DIR" o="$RUNBOOK_ORACLE_DIR" lead i=3
    lead=$(rb_vol_leader "$(rb_peer 1)" "$d/secret" plant)
    echo 3 > "$d/acked"
    while [ ! -e "$d/writers-stop" ]; do
        i=$((i + 1))
        "$B/tsdb-bench" --export "$o/w$i.rowbinary" --series "$i" --points 500 >/dev/null || return 1
        if "$B/tsdbc-bench" load "$o/w$i.rowbinary" --host 127.0.0.1 --port "$(rb_cport "$lead")" \
            --volume plant --conns 1 >/dev/null 2>&1; then
            echo "$i" > "$d/acked.tmp" && mv "$d/acked.tmp" "$d/acked"
        else
            return 1
        fi
        sleep 0.5
    done
    : > "$d/writers-done"
}

runbook_fault() {
    ( rb_format_writer ) &
    RB_PIDS+=("$!")
}

runbook_check() {
    local new_sec="$RUNBOOK_CLUSTER_DIR/new/secret"
    [ -s "$RUNBOOK_CLUSTER_DIR/cluster.tsdbdump" ] \
        || rb_die "missing exported TSDBDUMP file"
    [ -f "$new_sec" ] || rb_die "missing new cluster secret $new_sec"

    local new_pport1 new_peer1 new_cport1
    new_pport1=$(cut -d' ' -f4 "$RUNBOOK_CLUSTER_DIR/new/n1/port")
    new_peer1="127.0.0.1:$new_pport1"

    local st_json
    st_json=$("$B/tsdb" cluster status --json "$new_peer1" --secret-file "$new_sec") \
        || rb_die "new cluster status --json failed"
    printf '%s\n' "$st_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
assert d["quorum"]["has_quorum"] is True, d["quorum"]
assert d["health"]["members_up"] == 3, d["health"]
assert d["health"]["volumes_ok"] == 1, d["health"]
' || rb_die "new cluster status check failed"

    rb_wait_volume_isr "$new_peer1" "$new_sec" plant 3
    local lead
    lead=$(rb_vol_leader "$new_peer1" "$new_sec" plant)
    new_cport1=$(cut -d' ' -f1 "$RUNBOOK_CLUSTER_DIR/new/n$lead/port")
    # Everything the writer was told is on disk, down to the last round before it stopped.
    local acked
    acked=$(cat "$RUNBOOK_CLUSTER_DIR/acked")
    [ "$acked" -ge 5 ] || rb_die "the writer acknowledged only $acked series: too little to prove anything"
    rb_check_data 127.0.0.1 "$new_cport1" "$RUNBOOK_ORACLE_DIR/w$acked.rowbinary"
    [ -e "$RUNBOOK_CLUSTER_DIR/writers-done" ] || rb_die "the writer did not stop cleanly"

    local pf pid
    for pf in "$RUNBOOK_CLUSTER_DIR"/new/n*/pid; do
        [ -f "$pf" ] || continue
        pid=$(cat "$pf" 2>/dev/null || true)
        rb_stop_pid "$pid"
    done
    echo "format-change: check ok"
}

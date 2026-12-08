#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runbook check for `## Salvage` (`<!-- runbook salvage -->`) in docs/cluster-operations.md.

runbook_setup() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    mkdir -p "$RUNBOOK_ORACLE_DIR"
    # Generate two RowBinary halves of incompressible float values in one partition (> 64 KiB settled part)
    # so ec=2+1 uses full k=2, m=1 across all 3 stripe nodes.
    python3 -I - "$RUNBOOK_ORACLE_DIR/half1.rowbinary" "$RUNBOOK_ORACLE_DIR/half2.rowbinary" << 'PY'
import struct, sys
day0 = 20000 * 86400000
for half_idx, out_path in enumerate(sys.argv[1:3]):
    start = half_idx * 15000
    with open(out_path, "wb") as f:
        buf = bytearray()
        for j in range(start, start + 15000):
            z = (j * 0xbf58476d1ce4e5b9 + 0x9e3779b97f4a7c15) & 0xffffffffffffffff
            z = ((z ^ (z >> 30)) * 0x94d049bb133111eb) & 0xffffffffffffffff
            z ^= z >> 31
            bits = (z & 0x7fffff) | ((127 + (z >> 61)) << 23)
            val = struct.unpack("<f", struct.pack("<I", bits))[0]
            buf.extend(struct.pack("<Iqf", 0, day0 + j * 1000, val))
        f.write(buf)
PY
    "$B/tsdb" cluster secret "$sec" >/dev/null || rb_die "tsdb cluster secret failed"

    local ndir1="$RUNBOOK_CLUSTER_DIR/n1"
    mkdir -p "$ndir1/nvme0" "$ndir1/hdd0" "$ndir1/state"
    "$B/tsdb" disk init "$ndir1/nvme0:nvme" >/dev/null || rb_die "disk init n1 nvme0 failed"
    "$B/tsdb" disk init "$ndir1/hdd0:hdd" >/dev/null || rb_die "disk init n1 hdd0 failed"
    rb_start_node_custom 1 \
        --disk "$ndir1/nvme0:nvme" --disk "$ndir1/hdd0:hdd" \
        --ec-settle-grace-s 0 --ec-settle-keep-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200

    local ndir2="$RUNBOOK_CLUSTER_DIR/n2"
    mkdir -p "$ndir2/nvme0" "$ndir2/state"
    "$B/tsdb" disk init "$ndir2/nvme0:nvme" >/dev/null || rb_die "disk init n2 nvme0 failed"
    rb_start_node_custom 2 \
        --disk "$ndir2/nvme0:nvme" --role compute,coordinator \
        --ec-settle-grace-s 0 --ec-settle-keep-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200

    local i
    for i in 3 4; do
        local ndir="$RUNBOOK_CLUSTER_DIR/n$i"
        mkdir -p "$ndir/hdd0" "$ndir/state"
        "$B/tsdb" disk init "$ndir/hdd0:hdd" >/dev/null || rb_die "disk init n$i hdd0 failed"
        rb_start_node_custom "$i" \
            --disk "$ndir/hdd0:hdd" --role storage,coordinator \
            --ec-settle-grace-s 0 --ec-settle-keep-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200
    done

    rb_wait_status "$(rb_peer 1)" "$sec" '^node 0 '
    "$B/tsdb" cluster init "$(rb_peer 1)" --voters 3 --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster init failed"
    for i in 2 3 4; do
        "$B/tsdb" cluster node add "$(rb_peer 1)" "$(rb_peer "$i")" --secret-file "$sec" >/dev/null \
            || rb_die "tsdb cluster node add $i failed"
    done
    rb_wait_leader "$(rb_peer 1)" "$sec"
    rb_wait_status "$(rb_peer 1)" "$sec" '^group voters 1,2,3 learners -$'
    for i in 1 2 3 4; do
        rb_wait_status "$(rb_peer 1)" "$sec" "^member $i up .* volumes_ok 1 "
    done

    "$B/tsdb" cluster volume add "$(rb_peer 1)" plant --redundancy ec=2+1 --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster volume add plant ec=2+1 failed"
    rb_wait_volume_isr "$(rb_peer 1)" "$sec" plant 2

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/half1.rowbinary"
    sleep 0.5
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/half2.rowbinary"
    rb_wait_ec_settled "$(rb_peer 1)" "$sec" plant
    find "$RUNBOOK_CLUSTER_DIR/n4/hdd0/chunks" -name '*.2.chunk' 2>/dev/null | grep -q . \
        || rb_die "expected full-width k=2,m=1 chunks on node 4 before fault"
}

runbook_fault() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    # Stop two of three stripe holders (nodes 3 and 4; > m=1), keep young writes un-settled,
    # then mark both out and destroyed so settled partitions become permanently LOST.
    rb_stop_node 3
    rb_stop_node 4
    rb_wait_status "$(rb_peer 1)" "$sec" '^member 3 down '
    rb_wait_status "$(rb_peer 1)" "$sec" '^member 4 down '

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    TSDB_VOLUME=plant "$B/client-example" 127.0.0.1 "$(rb_cport "$lead")" >/dev/null \
        || rb_die "client-example young write before destroy failed"

    local i
    for i in 3 4; do
        "$B/tsdb" cluster node out "$(rb_peer 1)" "$i" --secret-file "$sec" >/dev/null \
            || rb_die "node out $i failed"
        "$B/tsdb" cluster node destroyed "$(rb_peer 1)" "$i" --secret-file "$sec" >/dev/null \
            || rb_die "node destroyed $i failed"
    done

    for _ in $(seq 150); do
        if "$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec" 2>/dev/null \
            | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
sys.exit(0 if v["health"] == "lost" and v["settled_state"] == "lost" else 1)
' 2>/dev/null; then
            return 0
        fi
        sleep 0.2
    done
    rb_die "volume plant did not enter health=lost / settled_state=lost"
}

runbook_check() {
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    grep -q 'health lost' "$RUNBOOK_BLOCK_OUT" || rb_die "missing pre-salvage 'health lost' in block output"
    grep -qE 'dropped [1-9][0-9]* lost object' "$RUNBOOK_BLOCK_OUT" \
        || rb_die "missing 'dropped N lost object' line in block output"

    local vol_json lead
    vol_json=$("$B/tsdb" cluster status volume plant --json "$(rb_peer 1)" --secret-file "$sec") \
        || rb_die "status volume plant --json failed"
    lead=$(printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
assert len(v["isr"]) == 2, v
print(v["leader"])
') || rb_die "post-salvage volume status check failed"

    if find "$RUNBOOK_CLUSTER_DIR"/n1/nvme0/v1 "$RUNBOOK_CLUSTER_DIR"/n2/nvme0/v1 -maxdepth 1 -name '*.ec' ! -name 'retired_*' ! -name 'tmp_*' 2>/dev/null | grep -q .; then
        rb_die "expected 0 active .ec parts remaining after salvage"
    fi

    local cex_out="$RUNBOOK_ORACLE_DIR/post_salvage_client.out"
    TSDB_VOLUME=plant "$B/client-example" 127.0.0.1 "$(rb_cport "$lead")" >"$cex_out" \
        || rb_die "client-example failed on plant after salvage"
    rb_check_client_example_output "$cex_out"
    echo "salvage: check ok"
}

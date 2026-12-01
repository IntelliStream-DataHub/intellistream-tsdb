#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Smoke test for P2 upgrade bump builds (docs/design-cluster-data.md §10.6, E37-E41):
#   1. All five binaries (base, bump, disk, meta, peer) report the exact expected --compat lines
#      from both tsdbd and tsdb, differing only in the intended field.
#   2. The disk-bump build refuses a standalone DB directory created by base (naming both formats).
#   3. The meta-bump build refuses a cluster state dir / snapshot created by base (naming both
#      snapshot versions) and is refused at HELLO by a base cluster (both triples logged, never joins).
#   4. The peer-bump build is refused at HELLO by a base cluster (both triples logged, never joins).
#   5. The behaviour-only bump build joins a 3-node base cluster cleanly (same compat triple),
#      reports level=2 and rules=0x0 in HBS_BUILD, and does NOT log "rule test-bump applied" while
#      cluster version < 2; once cluster version >= 2 (a bump-initialised cluster), it reports
#      rules=0x1 and logs "rule test-bump applied" exactly once.
#
# Usage: tests/upgrade/builds.sh [SCRATCH_DIR] [BASE_DIR] [UPGRADE_DIR]
set -u
cd "$(dirname "$0")/../.."

SCRATCH_ROOT=${1:-${TMPDIR:-/tmp}}
BASE_DIR=${2:-${BASE_DIR:-}}
if [ -z "$BASE_DIR" ]; then
    if [ -x build-upgrade-base/tsdbd ]; then
        BASE_DIR=build-upgrade-base
    else
        BASE_DIR=build
    fi
fi
UPGRADE_DIR=${3:-${UPGRADE_DIR:-build-upgrade}}

scratch=$(mktemp -d "${SCRATCH_ROOT%/}/tsdb-p2-bump.XXXXXX") || exit 1
PIDS=()

stop_pid() {
    local pid="$1"
    case $pid in ''|*[!0-9]*|0*|1) return 0 ;; esac
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        for _ in $(seq 50); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.1
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -9 "$pid" 2>/dev/null || true
        fi
        wait "$pid" 2>/dev/null || true
    fi
}

cleanup() {
    for pid in ${PIDS[@]+"${PIDS[@]}"}; do
        stop_pid "$pid"
    done
    rm -rf "$scratch"
}
trap cleanup EXIT INT TERM

fail() {
    echo "upgrade/builds.sh: FAIL: $*" >&2
    for f in "$scratch"/*.log "$scratch"/*.err; do
        [ -f "$f" ] || continue
        echo "--- $f ---" >&2
        tail -n 30 "$f" >&2
    done
    exit 1
}

# Run a tsdbd invocation expected to refuse startup and exit non-zero within 10 s.
run_expect_refuse() {
    local label="$1" logf="$2"
    shift 2
    "$@" >"$logf" 2>&1 &
    local pid=$!
    PIDS+=("$pid")
    local exited=0
    for _ in $(seq 100); do
        if ! kill -0 "$pid" 2>/dev/null; then
            exited=1
            break
        fi
        sleep 0.1
    done
    if [ "$exited" -ne 1 ]; then
        stop_pid "$pid"
        fail "$label did not exit within 10s (unexpectedly started serving)"
    fi
    local rc=0
    wait "$pid" || rc=$?
    [ "$rc" -ne 0 ] || fail "$label unexpectedly exited 0"
}

check_hello_refusal_logs() {
    local peer_log="$1" label="$2" want_base="$3" want_other="$4"
    grep -q "compat ${want_base}" "$peer_log" || fail "$peer_log did not log base triple '${want_base}'"
    grep -q "compat ${want_other}" "$peer_log" || fail "$peer_log did not log ${label} triple '${want_other}'"
    local base_ok=0
    for lf in "$scratch/n1.log" "$scratch/n2.log" "$scratch/n3.log"; do
        if grep -q "compat ${want_base}" "$lf" && grep -q "compat ${want_other}" "$lf"; then
            base_ok=1
            break
        fi
    done
    [ "$base_ok" -eq 1 ] || fail "none of base node logs (n1..n3) logged both '${want_base}' and '${want_other}'"
}

wait_port_file() {
    local pf="$1" child="$2" need_peer="${3:-1}"
    for _ in $(seq 150); do
        if [ -s "$pf" ]; then
            read -r _cport fpid _mport _pport < "$pf"
            if [ "$fpid" = "$child" ]; then
                if [ "$need_peer" = "0" ] && [ -n "${_cport:-}" ]; then
                    return 0
                fi
                if [ "$need_peer" = "1" ] && [ -n "${_pport:-}" ]; then
                    return 0
                fi
            fi
        fi
        kill -0 "$child" 2>/dev/null || fail "tsdbd pid $child exited before writing $pf"
        sleep 0.1
    done
    fail "timed out waiting for port file $pf"
}

peer_of() {
    cut -d' ' -f4 "$1"
}

# Fetch raw F_ADMIN CLUSTER_OP_STATUS reply bytes from a cluster peer port (used to inspect HBS_BUILD sections
# directly without depending on p1-cli's `upgrade status`).
fetch_status_raw() {
    local addr="$1" secfile="$2" disk="$3" meta="$4" peer="$5"
    python3 -I - "$addr" "$secfile" "$disk" "$meta" "$peer" <<'PY'
import hashlib, hmac, os, socket, struct, sys

addr, sec_path, disk, meta, peer = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
host, port_s = addr.rsplit(":", 1)
port = int(port_s)
sec = open(sec_path, "rb").read()
if sec.endswith(b"\n"):
    sec = sec[:-1]
if sec.endswith(b"\r"):
    sec = sec[:-1]

def hs_mac(label, tr):
    return hmac.new(sec, label + tr, hashlib.sha256).digest()

def read_exact(s, n):
    buf = bytearray()
    while len(buf) < n:
        ch = s.recv(n - len(buf))
        if not ch:
            raise EOFError("short read")
        buf.extend(ch)
    return bytes(buf)

def read_frame(s):
    ln = struct.unpack("<I", read_exact(s, 4))[0]
    body = read_exact(s, ln)
    return body[0], body[1:]

s = socket.create_connection((host, port), timeout=5.0)
s.settimeout(5.0)
try:
    nc = os.urandom(32)
    bstr = b"builds-probe"
    hello_payload = (
        struct.pack("<IBI", 0x43445354, peer, 0)
        + bytes(16)
        + bytes(16)
        + nc
        + struct.pack("<H", 0)
        + struct.pack("<B", 0)
        + struct.pack("<IIIH", disk, meta, peer, len(bstr))
        + bstr
    )
    s.sendall(struct.pack("<IB", 1 + len(hello_payload), 1) + hello_payload)
    tr = bytearray(hello_payload)

    ft, p = read_frame(s)
    if ft != 2 or len(p) != 100:
        sys.stderr.write(f"unexpected HELLO reply type={ft} len={len(p)}\n")
        sys.exit(2)
    tr.extend(p[:-32])
    if not hmac.compare_digest(p[-32:], hs_mac(b"tsdb-cluster-s", bytes(tr))):
        sys.stderr.write("bad server MAC\n")
        sys.exit(2)
    tr.extend(p[-32:])

    cmac = hs_mac(b"tsdb-cluster-c", bytes(tr))
    kout = hs_mac(b"tsdb-cluster-k>", bytes(tr))
    kin = hs_mac(b"tsdb-cluster-k<", bytes(tr))

    auth = struct.pack("<IB", 1 + 32, 3) + cmac
    admin_body = struct.pack("<BBI", 10, 3, 1)  # F_ADMIN=10, CLUSTER_OP_STATUS=3, reqid=1
    tag_out = hmac.new(kout, struct.pack("<Q", 0) + admin_body, hashlib.sha256).digest()
    admin_frame = struct.pack("<I", len(admin_body) + 32) + admin_body + tag_out
    s.sendall(auth + admin_frame)

    seq_in = 0
    while True:
        ft, p = read_frame(s)
        if len(p) < 32:
            sys.exit(2)
        payload, tag = p[:-32], p[-32:]
        want = hmac.new(kin, struct.pack("<QB", seq_in, ft) + payload, hashlib.sha256).digest()
        seq_in += 1
        if not hmac.compare_digest(tag, want):
            sys.stderr.write("bad reply tag\n")
            sys.exit(2)
        if ft == 11:  # F_ADMIN_REPLY
            reqid, rc = struct.unpack("<Ii", payload[:8])
            if reqid == 1:
                if rc != 0:
                    sys.stderr.write(f"STATUS rc={rc}\n")
                    sys.exit(3)
                sys.stdout.buffer.write(payload[8:])
                sys.exit(0)
finally:
    s.close()
PY
}

# ---- 0. Verify all five binary pairs exist ----

for pair in "$BASE_DIR" "$UPGRADE_DIR/bump" "$UPGRADE_DIR/disk" "$UPGRADE_DIR/meta" "$UPGRADE_DIR/peer"; do
    [ -x "$pair/tsdbd" ] || fail "missing executable $pair/tsdbd"
    [ -x "$pair/tsdb" ]  || fail "missing executable $pair/tsdb"
done

# ---- 1. Verify --compat output for all five builds (both tsdbd and tsdb) ----

parse_compat() {
    local prog="$1" out
    out=$("$prog" --compat 2>&1) || fail "$prog --compat failed: $out"
    printf '%s\n' "$out"
}

base_d=$(parse_compat "$BASE_DIR/tsdbd")
base_c=$(parse_compat "$BASE_DIR/tsdb")
[ "$base_d" = "$base_c" ] || fail "base tsdbd/tsdb --compat differ: '$base_d' vs '$base_c'"

read -r kw base_disk base_meta base_peer lkw base_level bkw base_build extra <<< "$base_d"
if [ "$kw" != "compat" ] || [ "$lkw" != "level" ] || [ "$bkw" != "build" ] || [ -z "${base_build:-}" ] || [ -n "${extra:-}" ]; then
    fail "malformed base --compat line: '$base_d'"
fi
case "$base_disk:$base_meta:$base_peer:$base_level" in
    *[!0-9:]*) fail "non-numeric compat fields in base: '$base_d'" ;;
esac

check_variant_compat() {
    local name="$1" dir="$2" want_d="$3" want_m="$4" want_p="$5" want_l="$6"
    local vd vc prefix
    vd=$(parse_compat "$dir/tsdbd")
    vc=$(parse_compat "$dir/tsdb")
    [ "$vd" = "$vc" ] || fail "$name tsdbd/tsdb --compat differ: '$vd' vs '$vc'"
    prefix="compat ${want_d} ${want_m} ${want_p} level ${want_l} build "
    case "$vd" in
        "${prefix}"?*) ;;
        *) fail "$name --compat printed '$vd', want prefix '${prefix}<build>'" ;;
    esac
    echo "  compat $name: $vd"
}

echo "upgrade/builds.sh: phase 1 (--compat across all 5 builds)"
echo "  compat base: $base_d"
check_variant_compat bump "$UPGRADE_DIR/bump" "$base_disk" "$base_meta" "$base_peer" "$((base_level + 1))"
check_variant_compat disk "$UPGRADE_DIR/disk" "$((base_disk + 1))" "$base_meta" "$base_peer" "$base_level"
check_variant_compat meta "$UPGRADE_DIR/meta" "$base_disk" "$((base_meta + 1))" "$base_peer" "$base_level"
check_variant_compat peer "$UPGRADE_DIR/peer" "$base_disk" "$base_meta" "$((base_peer + 1))" "$base_level"

# ---- 2. Disk-bump build refuses a standalone directory created by base ----

echo "upgrade/builds.sh: phase 2 (disk-bump refusal on base standalone dir)"
me=${BASHPID:-$(exec sh -c 'echo $PPID')}
mkdir -p "$scratch/standalone"
"$BASE_DIR/tsdbd" --no-auth --io epoll --dir "$scratch/standalone" --port 0 \
    --port-file "$scratch/sa.port" --exit-with-parent="$me" >"$scratch/sa-base.log" 2>&1 &
sa_pid=$!
PIDS+=("$sa_pid")
wait_port_file "$scratch/sa.port" "$sa_pid" 0
stop_pid "$sa_pid"
PIDS=()

[ -f "$scratch/standalone/META" ] || fail "base tsdbd did not create $scratch/standalone/META"

run_expect_refuse "disk-bump tsdbd on base standalone dir" "$scratch/sa-disk.log" \
    "$UPGRADE_DIR/disk/tsdbd" --no-auth --io epoll --dir "$scratch/standalone" --port 0 \
    --port-file "$scratch/sa-disk.port" --exit-with-parent="$me"
grep -q "version ${base_disk}" "$scratch/sa-disk.log" \
    || fail "disk-bump tsdbd stderr did not name base format ${base_disk}: $(cat "$scratch/sa-disk.log")"
grep -q "version $((base_disk + 1))" "$scratch/sa-disk.log" \
    || fail "disk-bump tsdbd stderr did not name bumped format $((base_disk + 1)): $(cat "$scratch/sa-disk.log")"

rc=0
"$UPGRADE_DIR/disk/tsdb" "$scratch/standalone" stats >"$scratch/sa-disk-cli.out" 2>"$scratch/sa-disk-cli.err" || rc=$?
[ "$rc" -ne 0 ] || fail "disk-bump tsdb stats unexpectedly succeeded on base standalone dir"
grep -q "version ${base_disk}" "$scratch/sa-disk-cli.err" \
    || fail "disk-bump tsdb stderr did not name base format ${base_disk}: $(cat "$scratch/sa-disk-cli.err")"
grep -q "version $((base_disk + 1))" "$scratch/sa-disk-cli.err" \
    || fail "disk-bump tsdb stderr did not name bumped format $((base_disk + 1)): $(cat "$scratch/sa-disk-cli.err")"

# ---- 3. Start 3-node base cluster ----

echo "upgrade/builds.sh: phase 3 (3-node base cluster)"
sec="$scratch/cluster.secret"
"$BASE_DIR/tsdb" cluster secret "$sec" >"$scratch/secret.out" 2>&1 || fail "cluster secret failed"

declare -a NPEER
for i in 1 2 3; do
    mkdir -p "$scratch/n$i/state"
    "$BASE_DIR/tsdbd" --cluster --witness --no-auth --io epoll --state-dir "$scratch/n$i/state" \
        --cluster-secret-file "$sec" --port 0 --peer-port 0 --port-file "$scratch/n$i/port" \
        --exit-with-parent="$me" >"$scratch/n$i.log" 2>&1 &
    npid=$!
    PIDS+=("$npid")
    wait_port_file "$scratch/n$i/port" "$npid" 1
    NPEER[$i]="127.0.0.1:$(peer_of "$scratch/n$i/port")"
done
p1="${NPEER[1]}"
p2="${NPEER[2]}"
p3="${NPEER[3]}"

"$BASE_DIR/tsdb" cluster init "$p1" --secret-file "$sec" --node-timeout-ms 2000 --heartbeat-ms 200 \
    >"$scratch/init.out" 2>&1 || fail "cluster init failed: $(cat "$scratch/init.out")"
"$BASE_DIR/tsdb" cluster node add "$p1" "$p2" --secret-file "$sec" \
    >"$scratch/add2.out" 2>&1 || fail "node add 2 failed: $(cat "$scratch/add2.out")"
"$BASE_DIR/tsdb" cluster node add "$p1" "$p3" --secret-file "$sec" \
    >"$scratch/add3.out" 2>&1 || fail "node add 3 failed: $(cat "$scratch/add3.out")"

ready=0
for _ in $(seq 150); do
    st=$("$BASE_DIR/tsdb" cluster status "$p1" --secret-file "$sec" 2>/dev/null || true)
    if printf '%s\n' "$st" | grep -q '^group voters 1,2,3 learners -$' && \
       [ "$(printf '%s\n' "$st" | grep -c '^member [123] up ')" -eq 3 ]; then
        ready=1
        break
    fi
    sleep 0.1
done
[ "$ready" -eq 1 ] || fail "3-node base cluster did not reach 3 UP voters: $st"

# ---- 4. Meta-bump build refuses base cluster state dir / snapshot AND is refused at HELLO ----

echo "upgrade/builds.sh: phase 4 (meta-bump state-dir refusal and HELLO refusal)"
[ -f "$scratch/n1/state/snapshot" ] || fail "expected $scratch/n1/state/snapshot after cluster init"
mkdir -p "$scratch/meta-open/state"
chmod 700 "$scratch/meta-open/state"
cp "$scratch/n1/state/NODE" "$scratch/n1/state/IDENT" "$scratch/n1/state/snapshot" "$scratch/meta-open/state/"
chmod 600 "$scratch/meta-open/state/NODE" "$scratch/meta-open/state/IDENT" "$scratch/meta-open/state/snapshot"

run_expect_refuse "meta-bump tsdbd on base snapshot state dir" "$scratch/meta-open.log" \
    "$UPGRADE_DIR/meta/tsdbd" --cluster --witness --no-auth --io epoll --state-dir "$scratch/meta-open/state" \
    --cluster-secret-file "$sec" --port 0 --peer-port 0 --port-file "$scratch/meta-open/port" \
    --exit-with-parent="$me"
grep -q "snapshot version ${base_meta}" "$scratch/meta-open.log" \
    || fail "meta-bump state-dir refusal lacked base snapshot version ${base_meta}: $(cat "$scratch/meta-open.log")"
grep -q "version $((base_meta + 1))" "$scratch/meta-open.log" \
    || fail "meta-bump state-dir refusal lacked bumped snapshot version $((base_meta + 1)): $(cat "$scratch/meta-open.log")"

mkdir -p "$scratch/meta-join/state"
"$UPGRADE_DIR/meta/tsdbd" --cluster --witness --no-auth --io epoll --state-dir "$scratch/meta-join/state" \
    --cluster-secret-file "$sec" --port 0 --peer-port 0 --port-file "$scratch/meta-join/port" \
    --exit-with-parent="$me" >"$scratch/meta-join.log" 2>&1 &
meta_pid=$!
PIDS+=("$meta_pid")
wait_port_file "$scratch/meta-join/port" "$meta_pid" 1
meta_peer="127.0.0.1:$(peer_of "$scratch/meta-join/port")"

rc=0
"$BASE_DIR/tsdb" cluster node add "$p1" "$meta_peer" --secret-file "$sec" \
    >"$scratch/meta-add.out" 2>"$scratch/meta-add.err" || rc=$?
[ "$rc" -ne 0 ] || fail "meta-bump node unexpectedly joined base cluster"

base_triple="${base_disk} ${base_meta} ${base_peer}"
meta_triple="${base_disk} $((base_meta + 1)) ${base_peer}"
check_hello_refusal_logs "$scratch/meta-join.log" "meta-bump" "$base_triple" "$meta_triple"

st=$("$BASE_DIR/tsdb" cluster status "$p1" --secret-file "$sec") || fail "status after meta refusal failed"
nmem=$(printf '%s\n' "$st" | grep -c '^member ')
[ "$nmem" -eq 3 ] || fail "expected 3 members after meta refusal, got $nmem"
stop_pid "$meta_pid"

# ---- 5. Peer-bump build is refused at HELLO by base cluster ----

echo "upgrade/builds.sh: phase 5 (peer-bump HELLO refusal)"
mkdir -p "$scratch/peer-join/state"
"$UPGRADE_DIR/peer/tsdbd" --cluster --witness --no-auth --io epoll --state-dir "$scratch/peer-join/state" \
    --cluster-secret-file "$sec" --port 0 --peer-port 0 --port-file "$scratch/peer-join/port" \
    --exit-with-parent="$me" >"$scratch/peer-join.log" 2>&1 &
peer_pid=$!
PIDS+=("$peer_pid")
wait_port_file "$scratch/peer-join/port" "$peer_pid" 1
peer_peer="127.0.0.1:$(peer_of "$scratch/peer-join/port")"

rc=0
"$BASE_DIR/tsdb" cluster node add "$p1" "$peer_peer" --secret-file "$sec" \
    >"$scratch/peer-add.out" 2>"$scratch/peer-add.err" || rc=$?
[ "$rc" -ne 0 ] || fail "peer-bump node unexpectedly joined base cluster"

peer_triple="${base_disk} ${base_meta} $((base_peer + 1))"
check_hello_refusal_logs "$scratch/peer-join.log" "peer-bump" "$base_triple" "$peer_triple"

st=$("$BASE_DIR/tsdb" cluster status "$p1" --secret-file "$sec") || fail "status after peer refusal failed"
nmem=$(printf '%s\n' "$st" | grep -c '^member ')
[ "$nmem" -eq 3 ] || fail "expected 3 members after peer refusal, got $nmem"
stop_pid "$peer_pid"

# ---- 6. Behaviour-only bump build joins 3-node base cluster cleanly (level 2, rules=0x0) ----

echo "upgrade/builds.sh: phase 6 (bump build joins 3-node base cluster, level=$((base_level + 1)), rules=0x0)"
mkdir -p "$scratch/bump-join/state"
"$UPGRADE_DIR/bump/tsdbd" --cluster --witness --no-auth --io epoll --state-dir "$scratch/bump-join/state" \
    --cluster-secret-file "$sec" --port 0 --peer-port 0 --port-file "$scratch/bump-join/port" \
    --exit-with-parent="$me" >"$scratch/bump-join.log" 2>&1 &
bump_pid=$!
PIDS+=("$bump_pid")
wait_port_file "$scratch/bump-join/port" "$bump_pid" 1
bump_peer="127.0.0.1:$(peer_of "$scratch/bump-join/port")"

out=$("$BASE_DIR/tsdb" cluster node add "$p1" "$bump_peer" --secret-file "$sec" 2>"$scratch/bump-add.err") \
    || fail "bump node failed to join base cluster: $(cat "$scratch/bump-add.err")"
[ "$out" = "added $bump_peer" ] || fail "unexpected node add output for bump node: '$out'"

want_bump_hbs="build node=4 compat=${base_disk},${base_meta},${base_peer} level=$((base_level + 1)) rules=0x0 "
want_base_hbs="build node=1 compat=${base_disk},${base_meta},${base_peer} level=${base_level} rules=0x0 "
got_hbs=0
for _ in $(seq 150); do
    if fetch_status_raw "$p1" "$sec" "$base_disk" "$base_meta" "$base_peer" >"$scratch/status4.bin" 2>/dev/null; then
        if grep -a -F -q "$want_bump_hbs" "$scratch/status4.bin" && \
           grep -a -F -q "$want_base_hbs" "$scratch/status4.bin"; then
            got_hbs=1
            break
        fi
    fi
    sleep 0.1
done
[ "$got_hbs" -eq 1 ] || fail "HBS_BUILD did not show '$want_bump_hbs' and '$want_base_hbs' on leader"

# Wait across extra heartbeats and confirm the dummy rule was NOT applied before CLUSTER_VERSION raise.
sleep 0.5
if grep -q "rule test-bump applied" "$scratch/bump-join.log"; then
    fail "bump node applied test-bump rule before CLUSTER_VERSION raise!"
fi

# ---- 7. Verify dummy rule activates (rules=0x1, logged once) when cluster version >= 2 ----

echo "upgrade/builds.sh: phase 7 (bump-initialised cluster at version $((base_level + 1)): rules=0x1, logged once)"
mkdir -p "$scratch/bump-init/state"
"$UPGRADE_DIR/bump/tsdbd" --cluster --witness --no-auth --io epoll --state-dir "$scratch/bump-init/state" \
    --cluster-secret-file "$sec" --port 0 --peer-port 0 --port-file "$scratch/bump-init/port" \
    --exit-with-parent="$me" >"$scratch/bump-init.log" 2>&1 &
bi_pid=$!
PIDS+=("$bi_pid")
wait_port_file "$scratch/bump-init/port" "$bi_pid" 1
bi_peer="127.0.0.1:$(peer_of "$scratch/bump-init/port")"

"$UPGRADE_DIR/bump/tsdb" cluster init "$bi_peer" --secret-file "$sec" --node-timeout-ms 2000 --heartbeat-ms 200 \
    >"$scratch/bump-init.out" 2>&1 || fail "bump cluster init failed: $(cat "$scratch/bump-init.out")"

want_active_hbs="build node=1 compat=${base_disk},${base_meta},${base_peer} level=$((base_level + 1)) rules=0x1 "
got_active=0
for _ in $(seq 150); do
    if fetch_status_raw "$bi_peer" "$sec" "$base_disk" "$base_meta" "$base_peer" >"$scratch/status-bi.bin" 2>/dev/null; then
        if grep -a -F -q "$want_active_hbs" "$scratch/status-bi.bin"; then
            got_active=1
            break
        fi
    fi
    sleep 0.1
done
[ "$got_active" -eq 1 ] || fail "bump-init HBS_BUILD did not show '$want_active_hbs'"

# Wait across multiple heartbeats to confirm the log line is emitted exactly once.
sleep 0.6
cnt=$(grep -c "rule test-bump applied" "$scratch/bump-init.log" || true)
[ "$cnt" -eq 1 ] || fail "expected 'rule test-bump applied' exactly once in bump-init.log, got $cnt"

echo "upgrade/builds.sh: ok"

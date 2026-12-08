#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Maintenance-window format-change refusal tests (docs/design-cluster-data.md §10.6 second bullet, §14.2; P2):
#
# Runs against a 3-node base data+cluster cluster and each format-bump build (`disk`, `meta`, `peer`):
#   1. `tsdb cluster upgrade check PEER --to <bump-tsdbd>` exits 3 naming both triples and the maintenance-window
#      message; cluster metadata (`cluster status --json` and `upgrade status --json`) is completely unchanged.
#   2. `tsdb cluster node prepare PEER 1 --to <bump-tsdbd>` exits 3 naming both triples and the maintenance-window
#      message; cluster metadata is unchanged and NO `NODE_PREPARE` is held (`prepared == null`).
#   3. Stopping base node 3, hashing every file in its state/data dirs (`sha256sum`), starting `<bump-tsdbd>` on
#      base node 3's directories (bounded timeout):
#        - for `disk` and `meta`: exits 1 naming both versions, and every file hash is byte-identical.
#        - for `peer` (which only bumps the wire protocol): opens local dirs, is refused at HELLO by base peers
#          (both triples logged on both sides, never joins), then stops cleanly.
#      Base node 3 is then restarted and verified back in the 3-voter quorum.
#   4. Starting `<bump-tsdbd>` on fresh empty dirs and running base `node add` -> refused at HELLO by base peers
#      (both triples logged on both sides, never joins).
#   5. Starting a bump cluster and refusing base `node add` (both triples logged on both sides, never joins).
#
# Usage:
#   tests/upgrade/refuse.sh [SCRATCH_DIR] [BASE_DIR] [UPGRADE_DIR] [--kind disk|meta|peer|all] \
#       [--selftest-mutant helloignorever]
set -u -o pipefail
cd "$(dirname "$0")/../.."

SCRATCH_ROOT=""
BASE_DIR=""
UPGRADE_DIR=""
KINDS_ARG="all"
SELFTEST_MUTANT=""

pos=()
while [ $# -gt 0 ]; do
    case "$1" in
    --kind)
        [ $# -ge 2 ] || { echo "refuse.sh: --kind requires an argument" >&2; exit 2; }
        KINDS_ARG="$2"
        shift 2
        ;;
    --kind=*)
        KINDS_ARG="${1#--kind=}"
        shift
        ;;
    --selftest-mutant)
        [ $# -ge 2 ] || { echo "refuse.sh: --selftest-mutant requires an argument" >&2; exit 2; }
        SELFTEST_MUTANT="$2"
        shift 2
        ;;
    --selftest-mutant=*)
        SELFTEST_MUTANT="${1#--selftest-mutant=}"
        shift
        ;;
    -h|--help)
        sed -n '3,26p' "$0"
        exit 0
        ;;
    -*)
        echo "refuse.sh: unknown option: $1" >&2
        exit 2
        ;;
    *)
        pos+=("$1")
        shift
        ;;
    esac
done

SCRATCH_ROOT=${pos[0]:-${TMPDIR:-/tmp}}
BASE_DIR=${pos[1]:-${BASE_DIR:-}}
if [ -z "$BASE_DIR" ]; then
    if [ -x build-upgrade-base/tsdbd ]; then
        BASE_DIR=build-upgrade-base
    else
        BASE_DIR=build
    fi
fi
UPGRADE_DIR=${pos[2]:-${UPGRADE_DIR:-build-upgrade}}
IO_BACKEND=${IO:-epoll}

if [ -n "$SELFTEST_MUTANT" ]; then
    case "$SELFTEST_MUTANT" in
    helloignorever)
        export TSDB_PEERLINK_MUTANT=helloignorever
        ;;
    *)
        echo "refuse.sh: unknown --selftest-mutant '$SELFTEST_MUTANT' (expected helloignorever)" >&2
        exit 2
        ;;
    esac
fi

case "$KINDS_ARG" in
all) KINDS=(disk meta peer) ;;
disk|meta|peer) KINDS=("$KINDS_ARG") ;;
*) echo "refuse.sh: invalid --kind '$KINDS_ARG' (expected disk, meta, peer, or all)" >&2; exit 2 ;;
esac

mkdir -p "$SCRATCH_ROOT" || exit 1
scratch=$(mktemp -d "${SCRATCH_ROOT%/}/tsdb-p2-refuse.XXXXXX") || exit 1
PIDS=()

valid_pid() {
    local pid="$1"
    case $pid in ''|*[!0-9]*|0*|1) return 1 ;; esac
    [ "$pid" -gt 1 ]
}

stop_pid() {
    local pid="$1"
    valid_pid "$pid" || return 0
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

CLEANED=0
cleanup() {
    [ "$CLEANED" -eq 0 ] || return 0
    CLEANED=1
    trap - EXIT
    trap '' INT TERM
    for pid in ${PIDS[@]+"${PIDS[@]}"}; do
        stop_pid "$pid"
    done
    rm -rf "${scratch:?}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "upgrade/refuse.sh: FAIL: $*" >&2
    for f in "$scratch"/*.log "$scratch"/*.err; do
        [ -f "$f" ] || continue
        echo "--- $f ---" >&2
        tail -n 30 "$f" >&2
    done
    exit 1
}

wait_port_file() {
    local pf="$1" child="$2"
    for _ in $(seq 150); do
        if [ -s "$pf" ]; then
            read -r _cport fpid _mport _pport < "$pf"
            if [ "$fpid" = "$child" ] && [ -n "${_cport:-}" ] && [ -n "${_pport:-}" ]; then
                return 0
            fi
        fi
        kill -0 "$child" 2>/dev/null || fail "tsdbd pid $child exited before writing $pf"
        sleep 0.1
    done
    fail "timed out waiting for port file $pf"
}

cport_of() { cut -d' ' -f1 "$1"; }
pport_of() { cut -d' ' -f4 "$1"; }

run_expect_refuse_1() {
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
    [ "$rc" -eq 1 ] || fail "$label exited $rc, expected 1: $(cat "$logf")"
}

file_size_bytes() {
    wc -c < "$1" | tr -d ' '
}

check_hello_refusal_new_logs() {
    local peer_log="$1" label="$2" want_base="$3" want_other="$4"
    shift 4
    # Remaining args are pairs: <log_path> <byte_offset>. Poll briefly (up to 2 s) so stderr flush cannot race.
    local pairs=("$@")
    local peer_ok=0 cluster_ok=0
    local attempt idx lf off
    for attempt in $(seq 40); do
        peer_ok=0
        cluster_ok=0
        if grep -q "compat ${want_base}" "$peer_log" && grep -q "compat ${want_other}" "$peer_log"; then
            peer_ok=1
        fi
        idx=0
        while [ "$idx" -lt "${#pairs[@]}" ]; do
            lf="${pairs[$idx]}"
            off="${pairs[$((idx + 1))]}"
            idx=$((idx + 2))
            if tail -c "+$((off + 1))" "$lf" 2>/dev/null | grep -q "compat ${want_base}" && \
               tail -c "+$((off + 1))" "$lf" 2>/dev/null | grep -q "compat ${want_other}"; then
                cluster_ok=1
                break
            fi
        done
        if [ "$peer_ok" -eq 1 ] && [ "$cluster_ok" -eq 1 ]; then
            return 0
        fi
        sleep 0.05
    done
    grep -q "compat ${want_base}" "$peer_log" || fail "$peer_log did not log base triple '${want_base}'"
    grep -q "compat ${want_other}" "$peer_log" || fail "$peer_log did not log ${label} triple '${want_other}'"
    fail "peer logs did not log both '${want_base}' and '${want_other}' during ${label} HELLO refusal"
}

assert_metadata_unchanged() {
    local label="$1" st_before="$2" st_after="$3" up_before="$4" up_after="$5"
    python3 -I - "$label" "$st_before" "$st_after" "$up_before" "$up_after" <<'PY' || fail "$label altered cluster metadata"
import json, sys

label, stb_p, sta_p, upb_p, upa_p = sys.argv[1:6]
stb = json.load(open(stb_p))
sta = json.load(open(sta_p))
def norm_st(d):
    d = dict(d)
    d["members"] = [{k: v for k, v in m.items() if k != "heard_ms"} for m in d.get("members", [])]
    return d

nstb = norm_st(stb)
nsta = norm_st(sta)
for k in ("cluster", "members", "volumes", "group", "settings", "quorum"):
    if k in nstb or k in nsta:
        if nstb.get(k) != nsta.get(k):
            sys.stderr.write(f"{label}: cluster status '{k}' changed\n")
            sys.exit(1)
if stb["node"]["commit"] != sta["node"]["commit"] or stb["node"]["applied"] != sta["node"]["applied"]:
    sys.stderr.write(f"{label}: Raft commit/applied changed ({stb['node']} -> {sta['node']})\n")
    sys.exit(1)

upb = json.load(open(upb_p))
upa = json.load(open(upa_p))
if upa.get("prepared") is not None:
    sys.stderr.write(f"{label}: expected prepared=null, got {upa.get('prepared')}\n")
    sys.exit(1)

def norm_upg(d):
    d = dict(d)
    d["members"] = [{k: v for k, v in m.items() if k != "hb_age_ms"} for m in d.get("members", [])]
    return d

if norm_upg(upb) != norm_upg(upa):
    sys.stderr.write(f"{label}: upgrade status changed\n")
    sys.exit(1)
PY
}

wait_base_ready() {
    local peer="$1" sec="$2"
    local ready=0 st=""
    for _ in $(seq 200); do
        st=$("$BASE_DIR/tsdb" cluster status --json "$peer" --secret-file "$sec" 2>/dev/null || true)
        if [ -n "$st" ] && printf '%s\n' "$st" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
q = d.get("quorum") or {}
ms = d.get("members") or []
up = [m for m in ms if m.get("state") == "up"]
ok = (
    q.get("has_quorum") is True
    and (q.get("raft_leader") or 0) >= 1
    and len(q.get("voters") or []) == 3
    and len(q.get("learners") or []) == 0
    and q.get("voters_up") == 3
    and len(up) == 3
    and len(ms) == 3
    and all(m.get("read_barrier") is not None for m in ms)
)
sys.exit(0 if ok else 1)
' 2>/dev/null; then
            ready=1
            break
        fi
        sleep 0.1
    done
    [ "$ready" -eq 1 ] || fail "3-node base cluster did not reach 3 UP voters with leader: $st"
}

wait_vol_v1_ready() {
    local min_n3_gen="${1:-1}"
    local vol_ok=0
    for _ in $(seq 200); do
        local all_nodes_ok=1 px
        for px in "$p1" "$p2" "$p3"; do
            if ! "$BASE_DIR/tsdb" cluster status volumes --json "$px" --secret-file "$sec" 2>/dev/null | python3 -I -c '
import json, sys
min_n3 = int(sys.argv[1])
vs = {v["name"]: v for v in json.load(sys.stdin).get("volumes", [])}
v = vs.get("v1", {})
reps = v.get("replicas") or []
n3_gen = max(((r.get("open_gen") or 0) for r in reps if r.get("node") == 3), default=0)
ok = (
    (v.get("leader") or 0) > 0
    and len(v.get("isr") or []) == 3
    and v.get("health") == "ok"
    and len(reps) == 3
    and all((r.get("open_gen") or 0) >= 1 for r in reps)
    and n3_gen >= min_n3
)
sys.exit(0 if ok else 1)
' "$min_n3_gen" 2>/dev/null; then
                all_nodes_ok=0
                break
            fi
        done
        if [ "$all_nodes_ok" -eq 1 ]; then
            vol_ok=1
            break
        fi
        sleep 0.1
    done
    [ "$vol_ok" -eq 1 ] || fail "volume v1 did not reach healthy ISR=3 (n3 open_gen >= $min_n3_gen) on all 3 nodes"
}

n3_open_gen() {
    "$BASE_DIR/tsdb" cluster status volumes --json "$p1" --secret-file "$sec" 2>/dev/null | python3 -I -c '
import json, sys
vs = {v["name"]: v for v in json.load(sys.stdin).get("volumes", [])}
v = vs.get("v1", {})
reps = v.get("replicas") or []
print(max(((r.get("open_gen") or 0) for r in reps if r.get("node") == 3), default=0))
'
}

# ---- 0. Verify required binaries and parse compat triples ----

[ -x "$BASE_DIR/tsdbd" ] || fail "missing executable $BASE_DIR/tsdbd"
[ -x "$BASE_DIR/tsdb" ]  || fail "missing executable $BASE_DIR/tsdb"
for k in "${KINDS[@]}"; do
    [ -x "$UPGRADE_DIR/$k/tsdbd" ] || fail "missing executable $UPGRADE_DIR/$k/tsdbd"
    [ -x "$UPGRADE_DIR/$k/tsdb" ]  || fail "missing executable $UPGRADE_DIR/$k/tsdb"
done

base_compat=$("$BASE_DIR/tsdbd" --compat 2>&1) || fail "base --compat failed"
read -r kw base_disk base_meta base_peer lkw base_level bkw base_build extra <<< "$base_compat"
if [ "$kw" != "compat" ] || [ "$lkw" != "level" ] || [ "$bkw" != "build" ] || [ -z "${base_build:-}" ] || [ -n "${extra:-}" ]; then
    fail "malformed base --compat: '$base_compat'"
fi
base_triple="${base_disk} ${base_meta} ${base_peer}"
echo "upgrade/refuse.sh: base compat = $base_compat (io=$IO_BACKEND)"

# ---- 1. Start 3-node base data+cluster cluster and seed volume v1 ----

me=${BASHPID:-$(exec sh -c 'echo $PPID')}
sec="$scratch/cluster.secret"
mkdir -p "$scratch/nosys"
"$BASE_DIR/tsdb" cluster secret "$sec" >"$scratch/secret.out" 2>&1 || fail "cluster secret failed"

declare -a NPID NCLI NPEER
start_base_node() {
    local i="$1"
    mkdir -p "$scratch/n$i/data" "$scratch/n$i/state"
    TSDB_DISK_SYSROOT="$scratch/nosys" "$BASE_DIR/tsdbd" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
        --disk "$scratch/n$i/data:nvme" --allow-shared-device --state-dir "$scratch/n$i/state" \
        --rack "rack$i" --cluster-secret-file "$sec" --port 0 --peer-port 0 \
        --port-file "$scratch/n$i/port" --exit-with-parent="$me" >>"$scratch/n$i.log" 2>&1 &
    local pid=$!
    PIDS+=("$pid")
    NPID[$i]=$pid
    wait_port_file "$scratch/n$i/port" "$pid"
    NCLI[$i]="127.0.0.1:$(cport_of "$scratch/n$i/port")"
    NPEER[$i]="127.0.0.1:$(pport_of "$scratch/n$i/port")"
}

for i in 1 2 3; do
    mkdir -p "$scratch/n$i/data" "$scratch/n$i/state"
    "$BASE_DIR/tsdb" disk init "$scratch/n$i/data:nvme" >/dev/null 2>&1 || fail "disk init n$i failed"
    start_base_node "$i"
done

p1="${NPEER[1]}"
p2="${NPEER[2]}"
p3="${NPEER[3]}"

"$BASE_DIR/tsdb" cluster init "$p1" --secret-file "$sec" --node-timeout-ms 2000 --heartbeat-ms 200 \
    --voter-replace-s 600 >"$scratch/init.out" 2>&1 || fail "cluster init failed: $(cat "$scratch/init.out")"
"$BASE_DIR/tsdb" cluster node add "$p1" "$p2" --secret-file "$sec" >"$scratch/add2.out" 2>&1 \
    || fail "node add 2 failed: $(cat "$scratch/add2.out")"
"$BASE_DIR/tsdb" cluster node add "$p1" "$p3" --secret-file "$sec" >"$scratch/add3.out" 2>&1 \
    || fail "node add 3 failed: $(cat "$scratch/add3.out")"
wait_base_ready "$p1" "$sec"

"$BASE_DIR/tsdb" cluster volume add "$p1" v1 --replicas 3 --secret-file "$sec" >"$scratch/vol_add.out" 2>&1 \
    || fail "volume add v1 failed: $(cat "$scratch/vol_add.out")"
wait_vol_v1_ready

# Seed a few rows via CSV -> export -> import --server so node 3 holds real volume files (v1/META, v1/REPL, etc.).
cat >"$scratch/seed.csv" <<'CSV'
refuse.s1,1717200000000,1.5
refuse.s1,1717200001000,2.5
refuse.s1,1717200002000,3.5
CSV
"$BASE_DIR/tsdb" "$scratch/seed_emb" create refuse.s1 >"$scratch/seed_create.err" 2>&1 \
    || fail "seed create failed: $(cat "$scratch/seed_create.err")"
"$BASE_DIR/tsdb" "$scratch/seed_emb" import "$scratch/seed.csv" >"$scratch/seed_csv.err" 2>&1 \
    || fail "seed csv import failed: $(cat "$scratch/seed_csv.err")"
"$BASE_DIR/tsdb" "$scratch/seed_emb" export -o "$scratch/seed.tsdbdump" >"$scratch/seed_exp.err" 2>&1 \
    || fail "seed export failed: $(cat "$scratch/seed_exp.err")"
"$BASE_DIR/tsdb" import --server "${NCLI[1]},${NCLI[2]},${NCLI[3]}" "$scratch/seed.tsdbdump" --volume =v1 \
    >"$scratch/seed_net.err" 2>&1 || fail "seed import --server failed: $(cat "$scratch/seed_net.err")"

# ---- 2. Run all 5 refusal checks per format-bump build ----

for kind in "${KINDS[@]}"; do
    bump_tsdbd="$UPGRADE_DIR/$kind/tsdbd"
    bump_tsdb="$UPGRADE_DIR/$kind/tsdb"
    bump_compat=$("$bump_tsdbd" --compat 2>&1) || fail "$kind --compat failed"
    read -r b_kw b_disk b_meta b_peer _rest <<< "$bump_compat"
    [ "$b_kw" = "compat" ] || fail "malformed $kind --compat: '$bump_compat'"
    bump_triple="${b_disk} ${b_meta} ${b_peer}"
    [ "$bump_triple" != "$base_triple" ] || fail "$kind triple '$bump_triple' equals base '$base_triple'"

    echo "upgrade/refuse.sh: checking kind=$kind ($bump_compat)"

    # 2a. `tsdb cluster upgrade check PEER --to <bump-tsdbd>` -> exit 3, both triples, window message, metadata unchanged
    "$BASE_DIR/tsdb" cluster status --json "$p1" --secret-file "$sec" >"$scratch/${kind}_st_before.json" \
        || fail "$kind: status before failed"
    "$BASE_DIR/tsdb" cluster upgrade status --json "$p1" --secret-file "$sec" >"$scratch/${kind}_up_before.json" \
        || fail "$kind: upgrade status before failed"

    rc=0
    "$BASE_DIR/tsdb" cluster upgrade check "$p1" --to "$bump_tsdbd" --secret-file "$sec" \
        >"$scratch/${kind}_check.out" 2>"$scratch/${kind}_check.err" || rc=$?
    [ "$rc" -eq 3 ] || fail "$kind: upgrade check exited $rc, expected 3: $(cat "$scratch/${kind}_check.err")"
    grep -q "cluster compat: ${base_triple}" "$scratch/${kind}_check.err" \
        || fail "$kind: upgrade check missing base triple '${base_triple}': $(cat "$scratch/${kind}_check.err")"
    grep -q "target  compat: ${bump_triple}" "$scratch/${kind}_check.err" \
        || fail "$kind: upgrade check missing target triple '${bump_triple}': $(cat "$scratch/${kind}_check.err")"
    grep -q "needs a maintenance window" "$scratch/${kind}_check.err" \
        || fail "$kind: upgrade check missing maintenance window message: $(cat "$scratch/${kind}_check.err")"

    "$BASE_DIR/tsdb" cluster status --json "$p1" --secret-file "$sec" >"$scratch/${kind}_st_after_chk.json" \
        || fail "$kind: status after upgrade check failed"
    "$BASE_DIR/tsdb" cluster upgrade status --json "$p1" --secret-file "$sec" >"$scratch/${kind}_up_after_chk.json" \
        || fail "$kind: upgrade status after upgrade check failed"
    assert_metadata_unchanged "${kind} upgrade check" \
        "$scratch/${kind}_st_before.json" "$scratch/${kind}_st_after_chk.json" \
        "$scratch/${kind}_up_before.json" "$scratch/${kind}_up_after_chk.json"

    # 2b. `tsdb cluster node prepare PEER 1 --to <bump-tsdbd>` -> exit 3, both triples, window message, no hold
    rc=0
    "$BASE_DIR/tsdb" cluster node prepare "$p1" 1 --to "$bump_tsdbd" --secret-file "$sec" \
        >"$scratch/${kind}_prep.out" 2>"$scratch/${kind}_prep.err" || rc=$?
    [ "$rc" -eq 3 ] || fail "$kind: node prepare exited $rc, expected 3: $(cat "$scratch/${kind}_prep.err")"
    grep -q "cluster compat: ${base_triple}" "$scratch/${kind}_prep.err" \
        || fail "$kind: node prepare missing base triple '${base_triple}': $(cat "$scratch/${kind}_prep.err")"
    grep -q "target  compat: ${bump_triple}" "$scratch/${kind}_prep.err" \
        || fail "$kind: node prepare missing target triple '${bump_triple}': $(cat "$scratch/${kind}_prep.err")"
    grep -q "needs a maintenance window" "$scratch/${kind}_prep.err" \
        || fail "$kind: node prepare missing maintenance window message: $(cat "$scratch/${kind}_prep.err")"

    "$BASE_DIR/tsdb" cluster status --json "$p1" --secret-file "$sec" >"$scratch/${kind}_st_after_prep.json" \
        || fail "$kind: status after node prepare failed"
    "$BASE_DIR/tsdb" cluster upgrade status --json "$p1" --secret-file "$sec" >"$scratch/${kind}_up_after_prep.json" \
        || fail "$kind: upgrade status after node prepare failed"
    assert_metadata_unchanged "${kind} node prepare" \
        "$scratch/${kind}_st_before.json" "$scratch/${kind}_st_after_prep.json" \
        "$scratch/${kind}_up_before.json" "$scratch/${kind}_up_after_prep.json"

    # 2c. Stop base node 3, hash state/data dirs, start <bump-tsdbd> on node 3's dirs
    prev_n3_gen=$(n3_open_gen) || fail "$kind: failed to query n3 open_gen"
    case "$prev_n3_gen" in
        ''|*[!0-9]*) fail "$kind: invalid n3 open_gen '$prev_n3_gen'" ;;
    esac
    [ "$prev_n3_gen" -ge 1 ] || fail "$kind: expected n3 open_gen >= 1, got '$prev_n3_gen'"
    stop_pid "${NPID[3]}"
    NPID[3]=""
    find "$scratch/n3/state" "$scratch/n3/data" -type f | LC_ALL=C sort | xargs -r sha256sum \
        > "$scratch/${kind}_n3_before.sha256" || fail "$kind: failed to hash n3 directories before start"
    [ -s "$scratch/${kind}_n3_before.sha256" ] || fail "$kind: no files found under n3 state/data"

    if [ "$kind" = "disk" ] || [ "$kind" = "meta" ]; then
        run_expect_refuse_1 "${kind}-bump tsdbd on base node 3 dirs" "$scratch/${kind}_n3_try.log" \
            env TSDB_DISK_SYSROOT="$scratch/nosys" "$bump_tsdbd" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
            --disk "$scratch/n3/data:nvme" --allow-shared-device --state-dir "$scratch/n3/state" \
            --rack rack3 --cluster-secret-file "$sec" --port 0 --peer-port 0 \
            --port-file "$scratch/n3/port_try" --exit-with-parent="$me"

        if [ "$kind" = "disk" ]; then
            grep -q "version ${base_disk}" "$scratch/${kind}_n3_try.log" \
                || fail "disk-bump n3 refusal lacked base version ${base_disk}: $(cat "$scratch/${kind}_n3_try.log")"
            grep -q "reads ${b_disk}" "$scratch/${kind}_n3_try.log" \
                || fail "disk-bump n3 refusal lacked bumped version ${b_disk}: $(cat "$scratch/${kind}_n3_try.log")"
        else
            grep -q "version ${base_meta}" "$scratch/${kind}_n3_try.log" \
                || fail "meta-bump n3 refusal lacked base version ${base_meta}: $(cat "$scratch/${kind}_n3_try.log")"
            grep -qE "reads (version )?${b_meta}" "$scratch/${kind}_n3_try.log" \
                || fail "meta-bump n3 refusal lacked bumped version ${b_meta}: $(cat "$scratch/${kind}_n3_try.log")"
        fi
        grep -q "maintenance window" "$scratch/${kind}_n3_try.log" \
            || fail "$kind n3 refusal lacked maintenance window message: $(cat "$scratch/${kind}_n3_try.log")"

        find "$scratch/n3/state" "$scratch/n3/data" -type f | LC_ALL=C sort | xargs -r sha256sum \
            > "$scratch/${kind}_n3_after.sha256" || fail "$kind: failed to hash n3 directories after refusal"
        diff -u "$scratch/${kind}_n3_before.sha256" "$scratch/${kind}_n3_after.sha256" \
            || fail "$kind-bump tsdbd modified files in base node 3's directories!"
    else
        # `peer` bumps only PL_CL_VERSION (on-disk disk/meta formats match): server opens local dirs and is refused at
        # HELLO by base peers 1 & 2, never rejoining the cluster.
        n1_off=$(file_size_bytes "$scratch/n1.log")
        n2_off=$(file_size_bytes "$scratch/n2.log")
        TSDB_DISK_SYSROOT="$scratch/nosys" "$bump_tsdbd" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
            --disk "$scratch/n3/data:nvme" --allow-shared-device --state-dir "$scratch/n3/state" \
            --rack rack3 --cluster-secret-file "$sec" --port 0 --peer-port 0 \
            --port-file "$scratch/n3/port_peer_try" --exit-with-parent="$me" >"$scratch/peer_n3_try.log" 2>&1 &
        peer_n3_pid=$!
        PIDS+=("$peer_n3_pid")
        wait_port_file "$scratch/n3/port_peer_try" "$peer_n3_pid"

        got_ref=0
        for _ in $(seq 150); do
            if grep -q "compat ${base_triple}" "$scratch/peer_n3_try.log" && \
               grep -q "compat ${bump_triple}" "$scratch/peer_n3_try.log"; then
                if tail -c "+$((n1_off + 1))" "$scratch/n1.log" 2>/dev/null | grep -q "compat ${bump_triple}" || \
                   tail -c "+$((n2_off + 1))" "$scratch/n2.log" 2>/dev/null | grep -q "compat ${bump_triple}"; then
                    got_ref=1
                    break
                fi
            fi
            sleep 0.1
        done
        [ "$got_ref" -eq 1 ] || fail "peer-bump on base n3 dirs was not refused at HELLO with both triples logged"
        check_hello_refusal_new_logs "$scratch/peer_n3_try.log" "peer-n3" "$base_triple" "$bump_triple" \
            "$scratch/n1.log" "$n1_off" "$scratch/n2.log" "$n2_off"
        stop_pid "$peer_n3_pid"
    fi

    # Restart base node 3 and confirm 3 UP voters and volume v1 healthy again (open_gen incremented).
    start_base_node 3
    p3="${NPEER[3]}"
    wait_base_ready "$p1" "$sec"
    wait_vol_v1_ready "$((prev_n3_gen + 1))"

    # 2d. Start <bump-tsdbd> on fresh empty dirs -> refused at HELLO by base peers on `node add`
    cand_dir="$scratch/cand_${kind}"
    mkdir -p "$cand_dir/data" "$cand_dir/state"
    "$bump_tsdb" disk init "$cand_dir/data:nvme" >/dev/null 2>&1 || fail "$kind: cand disk init failed"
    n1_off=$(file_size_bytes "$scratch/n1.log")
    n2_off=$(file_size_bytes "$scratch/n2.log")
    n3_off=$(file_size_bytes "$scratch/n3.log")
    TSDB_DISK_SYSROOT="$scratch/nosys" "$bump_tsdbd" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
        --disk "$cand_dir/data:nvme" --allow-shared-device --state-dir "$cand_dir/state" \
        --rack rack4 --cluster-secret-file "$sec" --port 0 --peer-port 0 \
        --port-file "$cand_dir/port" --exit-with-parent="$me" >"$scratch/${kind}_cand.log" 2>&1 &
    cand_pid=$!
    PIDS+=("$cand_pid")
    wait_port_file "$cand_dir/port" "$cand_pid"
    cand_peer="127.0.0.1:$(pport_of "$cand_dir/port")"

    rc=0
    "$BASE_DIR/tsdb" cluster node add "$p1" "$cand_peer" --secret-file "$sec" \
        >"$scratch/${kind}_cand_add.out" 2>"$scratch/${kind}_cand_add.err" || rc=$?
    [ "$rc" -ne 0 ] || fail "$kind: base node add unexpectedly allowed ${kind}-bump node to join"

    check_hello_refusal_new_logs "$scratch/${kind}_cand.log" "${kind}-cand" "$base_triple" "$bump_triple" \
        "$scratch/n1.log" "$n1_off" "$scratch/n2.log" "$n2_off" "$scratch/n3.log" "$n3_off"

    st_out=$("$BASE_DIR/tsdb" cluster status "$p1" --secret-file "$sec") \
        || fail "$kind: cluster status after refused cand node add failed"
    st_cnt=$(printf '%s\n' "$st_out" | grep -c '^member ' || true)
    [ "$st_cnt" -eq 3 ] || fail "$kind: expected 3 base members after refused node add, got $st_cnt"
    stop_pid "$cand_pid"

    # 2e. Start a bump cluster and refuse base `node add` (both triples logged on both sides, never joins)
    bclus="$scratch/bclus_${kind}"
    bcand="$scratch/bcand_${kind}"
    mkdir -p "$bclus/data" "$bclus/state" "$bcand/data" "$bcand/state"
    "$bump_tsdb" disk init "$bclus/data:nvme" >/dev/null 2>&1 || fail "$kind: bclus disk init failed"
    "$BASE_DIR/tsdb" disk init "$bcand/data:nvme" >/dev/null 2>&1 || fail "$kind: bcand disk init failed"

    TSDB_DISK_SYSROOT="$scratch/nosys" "$bump_tsdbd" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
        --disk "$bclus/data:nvme" --allow-shared-device --state-dir "$bclus/state" \
        --rack rack1 --cluster-secret-file "$sec" --port 0 --peer-port 0 \
        --port-file "$bclus/port" --exit-with-parent="$me" >"$scratch/${kind}_bclus.log" 2>&1 &
    bclus_pid=$!
    PIDS+=("$bclus_pid")
    wait_port_file "$bclus/port" "$bclus_pid"
    bclus_peer="127.0.0.1:$(pport_of "$bclus/port")"

    "$bump_tsdb" cluster init "$bclus_peer" --secret-file "$sec" --node-timeout-ms 2000 --heartbeat-ms 200 \
        >"$scratch/${kind}_bclus_init.out" 2>&1 || fail "$kind: bump cluster init failed"

    TSDB_DISK_SYSROOT="$scratch/nosys" "$BASE_DIR/tsdbd" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
        --disk "$bcand/data:nvme" --allow-shared-device --state-dir "$bcand/state" \
        --rack rack2 --cluster-secret-file "$sec" --port 0 --peer-port 0 \
        --port-file "$bcand/port" --exit-with-parent="$me" >"$scratch/${kind}_bcand.log" 2>&1 &
    bcand_pid=$!
    PIDS+=("$bcand_pid")
    wait_port_file "$bcand/port" "$bcand_pid"
    bcand_peer="127.0.0.1:$(pport_of "$bcand/port")"

    # Base CLI targeting bump cluster is refused at admin HELLO naming both triples.
    rc=0
    "$BASE_DIR/tsdb" cluster node add "$bclus_peer" "$bcand_peer" --secret-file "$sec" \
        >"$scratch/${kind}_badd_cli.out" 2>"$scratch/${kind}_badd_cli.err" || rc=$?
    [ "$rc" -ne 0 ] || fail "$kind: base CLI node add into bump cluster unexpectedly succeeded"

    # Bump CLI tells bump cluster to probe base node -> server-to-server HELLO refusal logged on both sides.
    bclus_off=$(file_size_bytes "$scratch/${kind}_bclus.log")
    bcand_off=$(file_size_bytes "$scratch/${kind}_bcand.log")
    rc=0
    "$bump_tsdb" cluster node add "$bclus_peer" "$bcand_peer" --secret-file "$sec" \
        >"$scratch/${kind}_badd.out" 2>"$scratch/${kind}_badd.err" || rc=$?
    [ "$rc" -ne 0 ] || fail "$kind: bump cluster unexpectedly added base node"

    check_hello_refusal_new_logs "$scratch/${kind}_bcand.log" "${kind}-bcand" "$base_triple" "$bump_triple" \
        "$scratch/${kind}_bclus.log" "$bclus_off"
    tail -c "+$((bcand_off + 1))" "$scratch/${kind}_bcand.log" | grep -q "compat ${bump_triple}" \
        || fail "$kind: bcand log missing bump triple '${bump_triple}' during node add"

    bst_out=$("$bump_tsdb" cluster status "$bclus_peer" --secret-file "$sec") \
        || fail "$kind: bump cluster status after refused base node add failed"
    bst_cnt=$(printf '%s\n' "$bst_out" | grep -c '^member ' || true)
    [ "$bst_cnt" -eq 1 ] || fail "$kind: expected 1 member in bump cluster after refused base node add, got $bst_cnt"

    stop_pid "$bcand_pid"
    stop_pid "$bclus_pid"
done

echo "upgrade/refuse.sh: ok (${KINDS[*]})"

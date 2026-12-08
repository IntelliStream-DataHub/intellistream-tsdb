#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Shared helpers for executable cluster runbook tests (tests/cluster/runbooks/).
# Always uses --port 0 --port-file and --exit-with-parent; stops servers strictly by validated PID.

RB_PIDS=()
RB_DUMPED=0
RB_CHECK_DONE=0

rb_dump_logs() {
    [ "$RB_DUMPED" -eq 0 ] || return 0
    RB_DUMPED=1
    if [ -n "${RUNBOOK_BLOCK_OUT:-}" ] && [ -f "$RUNBOOK_BLOCK_OUT" ]; then
        echo "--- block output (last 40 lines) ---" >&2
        tail -n 40 "$RUNBOOK_BLOCK_OUT" >&2
    fi
    if [ -n "${RUNBOOK_CLUSTER_DIR:-}" ] && [ -d "$RUNBOOK_CLUSTER_DIR" ]; then
        local lf
        for lf in "$RUNBOOK_CLUSTER_DIR"/n*/log "$RUNBOOK_CLUSTER_DIR"/new/n*/log; do
            [ -f "$lf" ] || continue
            echo "--- $lf (last 15 lines) ---" >&2
            tail -n 15 "$lf" >&2
        done
    fi
}

rb_valid_pid() {
    local pid="${1:-}"
    case "$pid" in
        '' | *[!0-9]* | 0* | 1) return 1 ;;
    esac
    return 0
}

rb_stop_pid() {
    local pid="${1:-}"
    rb_valid_pid "$pid" || return 0
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        for _ in $(seq 50); do
            kill -0 "$pid" 2>/dev/null || return 0
            sleep 0.1
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -9 "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    fi
    return 0
}

rb_cleanup() {
    local rc=$?
    if [ "$rc" -eq 0 ] && [ "${RB_CHECK_DONE:-0}" -ne 1 ]; then
        echo "runbook(${RUNBOOK_NAME:-unknown}): FAIL: exited before runbook_check completed" >&2
        rc=1
    fi
    if [ "$rc" -ne 0 ]; then
        rb_dump_logs
    fi
    local pf pid
    if [ -n "${RUNBOOK_CLUSTER_DIR:-}" ] && [ -d "$RUNBOOK_CLUSTER_DIR" ]; then
        for pf in "$RUNBOOK_CLUSTER_DIR"/n*/pid "$RUNBOOK_CLUSTER_DIR"/new/n*/pid; do
            [ -f "$pf" ] || continue
            pid=$(cat "$pf" 2>/dev/null || true)
            rb_stop_pid "$pid"
        done
    fi
    for pid in ${RB_PIDS[@]+"${RB_PIDS[@]}"}; do
        rb_stop_pid "$pid"
    done
    if [ -n "${RUNBOOK_SCRATCH:-}" ] && [ -d "$RUNBOOK_SCRATCH" ]; then
        rm -rf "$RUNBOOK_SCRATCH"
    fi
    exit "$rc"
}

rb_die() {
    echo "runbook(${RUNBOOK_NAME:-unknown}): FAIL: $*" >&2
    rb_dump_logs
    exit 1
}

rb_wait_port_file() {
    local pf="$1" child="$2"
    rb_valid_pid "$child" || rb_die "invalid child pid '$child' for $pf"
    local cport fpid mport pport
    for _ in $(seq 150); do
        if [ -s "$pf" ]; then
            read -r cport fpid mport pport < "$pf" || true
            if [ "$fpid" = "$child" ] && [ -n "${cport:-}" ] && [ -n "${pport:-}" ]; then
                return 0
            fi
        fi
        kill -0 "$child" 2>/dev/null || rb_die "tsdbd pid $child exited before writing $pf"
        sleep 0.1
    done
    rb_die "timed out waiting for port file $pf"
}

rb_cport() {
    local pf="$RUNBOOK_CLUSTER_DIR/n$1/port"
    [ -s "$pf" ] || rb_die "missing port file $pf"
    cut -d' ' -f1 "$pf"
}

rb_pport() {
    local pf="$RUNBOOK_CLUSTER_DIR/n$1/port"
    [ -s "$pf" ] || rb_die "missing port file $pf"
    cut -d' ' -f4 "$pf"
}

rb_peer() {
    echo "127.0.0.1:$(rb_pport "$1")"
}

rb_start_node() {
    local n="$1"
    shift
    local ndir="$RUNBOOK_CLUSTER_DIR/n$n"
    local parent="${RUNBOOK_PARENT_PID:-$BASHPID}"
    mkdir -p "$ndir/nvme" "$ndir/state"
    if [ ! -f "$ndir/nvme/DISK" ]; then
        "$B/tsdb" disk init "$ndir/nvme:nvme" >/dev/null || rb_die "disk init failed for node $n"
    fi
    local io_args=()
    if [ -n "${TSDBD_IO:-}" ]; then
        io_args=(--io "$TSDBD_IO")
    elif [ "$n" -ge 3 ]; then
        io_args=(--io epoll)
    fi
    local role_args=()
    case " $* " in *" --role "*|*" --witness "*) ;; *) role_args=(--role compute,storage,coordinator) ;; esac
    "$B/tsdbd" --cluster --no-auth \
        --state-dir "$ndir/state" \
        --disk "$ndir/nvme:nvme" --allow-shared-device \
        --rack "rack$n" \
        --cluster-secret-file "$RUNBOOK_CLUSTER_DIR/secret" \
        --port 0 --peer-port 0 --port-file "$ndir/port" \
        --exit-with-parent="$parent" \
        ${role_args[@]+"${role_args[@]}"} ${io_args[@]+"${io_args[@]}"} "$@" >>"$ndir/log" 2>&1 &
    local pid=$!
    echo "$pid" > "$ndir/pid"
    RB_PIDS+=("$pid")
    rb_wait_port_file "$ndir/port" "$pid"
}

rb_start_node_custom() {
    local n="$1"
    shift
    local ndir="$RUNBOOK_CLUSTER_DIR/n$n"
    local parent="${RUNBOOK_PARENT_PID:-$BASHPID}"
    mkdir -p "$ndir/state"
    local io_args=()
    if [ -n "${TSDBD_IO:-}" ]; then
        io_args=(--io "$TSDBD_IO")
    elif [ "$n" -ge 3 ]; then
        io_args=(--io epoll)
    fi
    local role_args=()
    case " $* " in *" --role "*|*" --witness "*) ;; *) role_args=(--role compute,storage,coordinator) ;; esac
    "$B/tsdbd" --cluster --no-auth \
        --state-dir "$ndir/state" \
        --allow-shared-device \
        --rack "rack$n" \
        --cluster-secret-file "$RUNBOOK_CLUSTER_DIR/secret" \
        --port 0 --peer-port 0 --port-file "$ndir/port" \
        --exit-with-parent="$parent" \
        ${role_args[@]+"${role_args[@]}"} ${io_args[@]+"${io_args[@]}"} "$@" >>"$ndir/log" 2>&1 &
    local pid=$!
    echo "$pid" > "$ndir/pid"
    RB_PIDS+=("$pid")
    rb_wait_port_file "$ndir/port" "$pid"
}

rb_stop_node() {
    local n="$1"
    local pf="$RUNBOOK_CLUSTER_DIR/n$n/pid"
    [ -f "$pf" ] || return 0
    local pid
    pid=$(cat "$pf" 2>/dev/null || true)
    rb_stop_pid "$pid"
}

rb_wait_status() {
    local peer="$1" secret="$2" regex="$3" attempts="${4:-150}"
    local st
    for _ in $(seq "$attempts"); do
        st=$("$B/tsdb" cluster status "$peer" --secret-file "$secret" 2>/dev/null || true)
        if [ -n "$st" ] && grep -qE -- "$regex" <<<"$st"; then
            return 0
        fi
        sleep 0.2
    done
    rb_die "timed out waiting for status matching '$regex' on $peer"
}

rb_wait_leader() {
    local peer="$1" secret="$2" attempts="${3:-150}"
    local st
    for _ in $(seq "$attempts"); do
        st=$("$B/tsdb" cluster status --json "$peer" --secret-file "$secret" 2>/dev/null || true)
        if [ -n "$st" ] && printf '%s\n' "$st" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
q = d.get("quorum") or {}
sys.exit(0 if q.get("has_quorum") is True and (q.get("raft_leader") or 0) >= 1 else 1)
' 2>/dev/null; then
            return 0
        fi
        sleep 0.2
    done
    rb_die "timed out waiting for cluster leader on $peer"
}

rb_wait_volume_isr() {
    local peer="$1" secret="$2" vol="$3" want="$4" attempts="${5:-150}"
    local st
    for _ in $(seq "$attempts"); do
        st=$("$B/tsdb" cluster status volume "$vol" --json "$peer" --secret-file "$secret" 2>/dev/null || true)
        if [ -n "$st" ] && printf '%s\n' "$st" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d.get("volume") or {}
isr = v.get("isr") or []
sys.exit(0 if len(isr) >= int(sys.argv[1]) and v.get("health") == "ok" else 1)
' "$want" 2>/dev/null; then
            return 0
        fi
        sleep 0.2
    done
    rb_die "timed out waiting for volume '$vol' ISR >= $want on $peer"
}

rb_make_oracle() {
    local out="$1" series="${2:-3}" points="${3:-500}"
    "$B/tsdb-bench" --export "$out" --series "$series" --points "$points" >/dev/null \
        || rb_die "tsdb-bench --export failed for $out"
}

rb_load_data() {
    local host="$1" port="$2" vol="$3" oracle="$4"
    "$B/tsdbc-bench" load "$oracle" --host "$host" --port "$port" --volume "$vol" --conns 1 >/dev/null \
        || rb_die "tsdbc-bench load failed against $host:$port (volume $vol)"
}

rb_check_data() {
    local host="$1" port="$2" oracle="$3"
    "$B/tsdbc-bench" verify "$oracle" --host "$host" --port "$port" >/dev/null \
        || rb_die "tsdbc-bench verify failed against $host:$port"
}

rb_check_client_example_output() {
    local file="$1"
    local line
    for line in \
        "wrote 1440 rows" \
        "read 1440 rows, the first: 1717200000000 50.00" \
        "24 hours, the first average: 51.28" \
        "Oslo day 1: 1320 rows, average 50.23" \
        "Oslo day 2: 120 rows, average 47.47"; do
        grep -qxF -- "$line" "$file" || rb_die "expected client-example line '$line' in $file"
    done
}

rb_vol_leader() {
    local peer="$1" sec="$2" vol="$3"
    "$B/tsdb" cluster status volume "$vol" --json "$peer" --secret-file "$sec" \
        | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
lead = (d.get("volume") or {}).get("leader") or 0
assert lead >= 1, d
print(lead)
' || rb_die "failed to query leader for volume $vol on $peer"
}

rb_setup_cluster() {
    local n="${1:-3}"
    shift || true
    local sec="$RUNBOOK_CLUSTER_DIR/secret"
    mkdir -p "$RUNBOOK_ORACLE_DIR"
    rb_make_oracle "$RUNBOOK_ORACLE_DIR/data.rowbinary" 3 500
    "$B/tsdb" cluster secret "$sec" >/dev/null || rb_die "tsdb cluster secret failed"

    local i
    for i in $(seq "$n"); do
        rb_start_node "$i" "$@"
    done
    rb_wait_status "$(rb_peer 1)" "$sec" '^node 0 '
    "$B/tsdb" cluster init "$(rb_peer 1)" --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster init failed"
    for i in $(seq 2 "$n"); do
        "$B/tsdb" cluster node add "$(rb_peer 1)" "$(rb_peer "$i")" --secret-file "$sec" >/dev/null \
            || rb_die "tsdb cluster node add $i failed"
    done
    rb_wait_leader "$(rb_peer 1)" "$sec"
    if [ "$n" -ge 5 ]; then
        rb_wait_status "$(rb_peer 1)" "$sec" '^group voters 1,2,3,4,5 learners -$'
    elif [ "$n" -ge 3 ]; then
        rb_wait_status "$(rb_peer 1)" "$sec" '^group voters 1,2,3 learners -$'
    fi
    for i in $(seq "$n"); do
        rb_wait_status "$(rb_peer 1)" "$sec" "^member $i up .* volumes_ok 1 "
    done
    "$B/tsdb" cluster volume add "$(rb_peer 1)" plant --redundancy replicas=3 --secret-file "$sec" >/dev/null \
        || rb_die "tsdb cluster volume add plant failed"
    rb_wait_volume_isr "$(rb_peer 1)" "$sec" plant 3

    local lead
    lead=$(rb_vol_leader "$(rb_peer 1)" "$sec" plant)
    rb_load_data 127.0.0.1 "$(rb_cport "$lead")" plant "$RUNBOOK_ORACLE_DIR/data.rowbinary"
}

rb_transfer_and_verify() {
    local peer="$1" sec="$2" vol_num="$3" vol_name="$4" target="$5"
    local cur_lead
    cur_lead=$(rb_vol_leader "$peer" "$sec" "$vol_name")
    if [ "$cur_lead" != "$target" ]; then
        "$B/tsdb" cluster volume transfer "$peer" "$vol_num" "$target" --secret-file "$sec" >/dev/null \
            || rb_die "tsdb cluster volume transfer $vol_num to node $target failed"
    fi
    local vol_json
    vol_json=$("$B/tsdb" cluster status volume "$vol_name" --json "$peer" --secret-file "$sec") \
        || rb_die "status volume $vol_name --json failed after transfer to $target"
    printf '%s\n' "$vol_json" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d["volume"]
target = int(sys.argv[1])
assert v["leader"] == target, v
' "$target" || rb_die "expected volume $vol_name leader == $target after transfer"
    rb_check_data 127.0.0.1 "$(rb_cport "$target")" "$RUNBOOK_ORACLE_DIR/data.rowbinary"
}

rb_wait_ec_settled() {
    local peer="$1" sec="$2" vol="$3" attempts="${4:-200}"
    local st
    for _ in $(seq "$attempts"); do
        if find "$RUNBOOK_CLUSTER_DIR" -path "*/v1/*.ec" 2>/dev/null | grep -q .; then
            st=$("$B/tsdb" cluster status volume "$vol" --json "$peer" --secret-file "$sec" 2>/dev/null || true)
            if [ -n "$st" ] && printf '%s\n' "$st" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
v = d.get("volume") or {}
sb = v.get("settle_backlog") or {}
sys.exit(0 if v.get("health") == "ok" and (sb.get("keys_waiting") or 0) == 0 else 1)
' 2>/dev/null; then
                if ! find "$RUNBOOK_CLUSTER_DIR"/n*/nvme*/v1 -maxdepth 1 -name 'p[0-9]*.part' \
                    2>/dev/null | grep -q .; then
                    return 0
                fi
            fi
        fi
        sleep 0.2
    done
    rb_die "timed out waiting for volume '$vol' to settle .ec parts"
}

#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Shared helpers for tests/alerts/e2e.sh and tests/alerts/faults/*.sh.

e2e_log() {
    printf 'e2e: %s\n' "$*" >&2
}

e2e_fail() {
    e2e_log "FAIL: $*"
    e2e_dump_diagnostics
    exit 1
}

e2e_dump_diagnostics() {
    local alerts_json=""
    if [ -n "${E2E_PROM_PORT:-}" ]; then
        alerts_json=$(curl -sf "http://127.0.0.1:${E2E_PROM_PORT}/api/v1/alerts" 2>/dev/null || true)
        if [ -n "$alerts_json" ]; then
            e2e_log "--- /api/v1/alerts ---"
            printf '%s\n' "$alerts_json" >&2
        fi
    fi
    local n
    for n in 1 2 3 4 5; do
        if [ -f "${E2E_SCRATCH}/n${n}/log" ]; then
            e2e_log "--- n${n}/log (last 10 lines) ---"
            tail -n 10 "${E2E_SCRATCH}/n${n}/log" >&2 || true
        fi
    done
}

# Validate PID and send signal; refuses empty, non-numeric, 0, leading-zero, 1, or negative PIDs.
safe_kill() {
    local pid="${1:-}"
    local sig="${2:-TERM}"
    case "$pid" in
        ''|*[!0-9]*|0*|1)
            return 1
            ;;
    esac
    if [ "$pid" -le 1 ] 2>/dev/null; then
        return 1
    fi
    kill "-$sig" "$pid" 2>/dev/null || return 1
    return 0
}

wait_pid_exit() {
    local pid="${1:-}"
    local max_tenths="${2:-100}"
    case "$pid" in
        ''|*[!0-9]*|0*|1) return 0 ;;
    esac
    local i=0
    while [ "$i" -lt "$max_tenths" ]; do
        kill -0 "$pid" 2>/dev/null || return 0
        sleep 0.1
        i=$((i + 1))
    done
    return 1
}

stop_node() {
    local n="$1"
    local sig="${2:-TERM}"
    local pfile="${E2E_SCRATCH}/n${n}/pid"
    if [ ! -s "$pfile" ]; then
        return 0
    fi
    local pid
    pid=$(cat "$pfile" 2>/dev/null || true)
    case "$pid" in
        ''|*[!0-9]*|0*|1)
            rm -f "$pfile"
            return 0
            ;;
    esac
    if kill -0 "$pid" 2>/dev/null; then
        safe_kill "$pid" "$sig" || true
        if ! wait_pid_exit "$pid" 80; then
            safe_kill "$pid" KILL || true
            wait_pid_exit "$pid" 30 || true
        fi
    fi
    rm -f "$pfile"
}

node_cport() {
    cut -d' ' -f1 "${E2E_SCRATCH}/n${1}/port" 2>/dev/null || true
}

node_mport() {
    if [ -s "${E2E_SCRATCH}/n${1}/mport" ]; then
        cat "${E2E_SCRATCH}/n${1}/mport" 2>/dev/null || true
    else
        cut -d' ' -f3 "${E2E_SCRATCH}/n${1}/port" 2>/dev/null || true
    fi
}

node_pport() {
    cut -d' ' -f4 "${E2E_SCRATCH}/n${1}/port" 2>/dev/null || true
}

node_peer() {
    local pp
    pp=$(node_pport "$1")
    [ -n "$pp" ] && printf '127.0.0.1:%s\n' "$pp"
}

node_alive() {
    local pfile="${E2E_SCRATCH}/n${1}/pid"
    [ -s "$pfile" ] || return 1
    local pid
    pid=$(cat "$pfile" 2>/dev/null || true)
    case "$pid" in
        ''|*[!0-9]*|0*|1) return 1 ;;
    esac
    kill -0 "$pid" 2>/dev/null
}

refresh_file_sd() {
    local tmp="${E2E_FILE_SD}.tmp.$$"
    python3 - "$E2E_SCRATCH" "$tmp" <<'PY'
import json, os, sys

scratch, out_path = sys.argv[1], sys.argv[2]
targets = []
for n in range(1, 6):
    mp_file = os.path.join(scratch, f"n{n}", "mport")
    p_file = os.path.join(scratch, f"n{n}", "port")
    mp = ""
    if os.path.isfile(mp_file):
        with open(mp_file, "r", encoding="utf-8") as fh:
            mp = fh.read().strip()
    elif os.path.isfile(p_file):
        with open(p_file, "r", encoding="utf-8") as fh:
            parts = fh.read().strip().split()
            if len(parts) >= 3:
                mp = parts[2]
    if mp and mp.isdigit() and int(mp) > 0:
        targets.append(f"127.0.0.1:{mp}")

payload = [{"targets": targets, "labels": {"job": "tsdb"}}]
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2)
    fh.write("\n")
PY
    mv -f "$tmp" "$E2E_FILE_SD"
}

# start_node N [KEY=VAL ...]
start_node() {
    local n="$1"
    shift
    local ndir="${E2E_SCRATCH}/n${n}"
    mkdir -p "${ndir}/nvme0" "${ndir}/hdd0" "${ndir}/state"
    if [ ! -f "${ndir}/nvme0/DISK" ]; then
        "$E2E_TSDB" disk init "${ndir}/nvme0:nvme" >/dev/null
    fi
    if [ ! -f "${ndir}/hdd0/DISK" ]; then
        "$E2E_TSDB" disk init "${ndir}/hdd0:hdd" >/dev/null
    fi
    rm -f "${ndir}/port"
    local env_args=("TSDB_DISK_USAGE_FILE=${ndir}/disk_usage")
    if [ $# -gt 0 ]; then
        local kv
        for kv in "$@"; do
            env_args+=("$kv")
        done
    fi
    env "${env_args[@]}" "$E2E_TSDBD" \
        --disk "${ndir}/nvme0:nvme" \
        --disk "${ndir}/hdd0:hdd" \
        --allow-shared-device \
        --state-dir "${ndir}/state" \
        --no-auth \
        --io "$E2E_IO" \
        --port 0 \
        --peer-port 0 \
        --port-file "${ndir}/port" \
        --metrics-port auto \
        --exit-with-parent="$E2E_PARENT_PID" \
        --cluster \
        --role compute,storage,coordinator \
        --cluster-secret-file "$E2E_SECRET" \
        --rack "rack${n}" \
        >> "${ndir}/log" 2>&1 &
    local pid=$!
    printf '%s\n' "$pid" > "${ndir}/pid"

    local i=0
    while [ "$i" -lt 150 ]; do
        if [ -s "${ndir}/port" ]; then
            local cp mp pp
            cp=$(cut -d' ' -f1 "${ndir}/port" 2>/dev/null || true)
            mp=$(cut -d' ' -f3 "${ndir}/port" 2>/dev/null || true)
            pp=$(cut -d' ' -f4 "${ndir}/port" 2>/dev/null || true)
            if [ -n "$cp" ] && [ -n "$mp" ] && [ -n "$pp" ]; then
                printf '%s\n' "$mp" > "${ndir}/mport"
                if [ -n "${E2E_FILE_SD:-}" ]; then
                    refresh_file_sd
                fi
                return 0
            fi
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            e2e_fail "node $n exited during startup"
        fi
        sleep 0.1
        i=$((i + 1))
    done
    e2e_fail "timed out waiting for node $n port-file"
}

cluster_cli() {
    "$E2E_TSDB" cluster "$@" --secret-file "$E2E_SECRET"
}

any_alive_peer() {
    local n
    for n in 1 2 3 4 5; do
        if node_alive "$n"; then
            local p
            p=$(node_peer "$n")
            if [ -n "$p" ]; then
                printf '%s\n' "$p"
                return 0
            fi
        fi
    done
    return 1
}

any_alive_cport() {
    local n
    for n in 1 2 3 4 5; do
        if node_alive "$n"; then
            local cp
            cp=$(node_cport "$n")
            if [ -n "$cp" ]; then
                printf '%s\n' "$cp"
                return 0
            fi
        fi
    done
    return 1
}

cluster_status() {
    local peer
    peer=$(any_alive_peer) || return 1
    "$E2E_TSDB" cluster status "$peer" --secret-file "$E2E_SECRET" 2>/dev/null
}

wait_status_grep() {
    local pat="$1"
    local timeout_s="${2:-30}"
    local tries=$((timeout_s * 5))
    local i=0
    while [ "$i" -lt "$tries" ]; do
        if cluster_status | grep -E -- "$pat" >/dev/null; then
            return 0
        fi
        sleep 0.2
        i=$((i + 1))
    done
    e2e_fail "timed out waiting for cluster status matching: $pat"
}

wait_node_up() {
    local n="$1"
    local timeout_s="${2:-30}"
    wait_status_grep "^member ${n} up " "$timeout_s"
}

wait_vol_isr_count() {
    local volname="$1"
    local want_n="$2"
    local timeout_s="${3:-30}"
    local tries=$((timeout_s * 5))
    local i=0
    while [ "$i" -lt "$tries" ]; do
        local st
        st=$(cluster_status || true)
        local ok
        ok=$(printf '%s\n' "$st" | awk -v vn="$volname" -v wn="$want_n" '
            !found && $1 == "volume" && $4 == vn {
                for (i = 1; i <= NF; i++) {
                    if ($i == "isr") {
                        n = split($(i+1), a, ",")
                        if ($(i+1) == "-") n = 0
                        if (n >= wn) { print "1"; found = 1; break }
                    }
                }
            }')
        if [ "$ok" = "1" ]; then
            return 0
        fi
        sleep 0.2
        i=$((i + 1))
    done
    e2e_fail "timed out waiting for volume $volname to have $want_n ISR members"
}

# Print "leader_id" for volume name
vol_leader_of() {
    local volname="$1"
    cluster_status | awk -v vn="$volname" '
        !found && $1 == "volume" && $4 == vn {
            for (i = 1; i <= NF; i++) if ($i == "leader") { print $(i+1); found = 1; break }
        }'
}

# Print space-separated replica node IDs for volume name
vol_replicas_of() {
    local volname="$1"
    cluster_status | awk -v vn="$volname" '
        !found && $1 == "volume" && $4 == vn {
            for (i = 1; i <= NF; i++) if ($i == "replicas") {
                gsub(",", " ", $(i+1)); print $(i+1); found = 1; break
            }
        }'
}

# Print space-separated stripe node IDs for volume name
vol_stripe_of() {
    local volname="$1"
    cluster_status | awk -v vn="$volname" '
        !found && $1 == "volume" && $4 == vn {
            for (i = 1; i <= NF; i++) if ($i == "stripe") {
                gsub(",", " ", $(i+1)); print $(i+1); found = 1; break
            }
        }'
}

raft_leader_of() {
    cluster_status | awk '!found && NR == 1 {
        for (i = 1; i <= NF; i++) if ($i == "leader") { print $(i+1); found = 1; break }
    }'
}

# Check /api/v1/alerts:
#   mode="check_unexpected" <allowed_regex>
#   mode="wait_firing"      <alertname> <allowed_regex>
#   mode="check_clean"      ""
_eval_alerts_once() {
    local mode="$1"
    local arg1="${2:-}"
    local arg2="${3:-}"
    local json_data
    json_data=$(curl -sf "http://127.0.0.1:${E2E_PROM_PORT}/api/v1/alerts") || return 2
    E2E_ALERTS_JSON="$json_data" python3 - "$mode" "$arg1" "$arg2" <<'PY'
import json, os, re, sys

mode, arg1, arg2 = sys.argv[1:4]
doc = json.loads(os.environ["E2E_ALERTS_JSON"])
alerts = doc.get("data", {}).get("alerts", [])

firing = []
pending = []
for a in alerts:
    name = (a.get("labels") or {}).get("alertname", "")
    st = a.get("state", "")
    if st == "firing":
        firing.append((name, a))
    elif st == "pending":
        pending.append((name, a))

if mode == "check_clean":
    if firing or pending:
        names = [f"{n}({s})" for s, lst in (("firing", firing), ("pending", pending)) for n, _ in lst]
        print("non-clean alerts: " + ", ".join(names), file=sys.stderr)
        sys.exit(1)
    sys.exit(0)

if mode in ("wait_firing", "check_unexpected"):
    allowed_re = arg2 if mode == "wait_firing" else arg1
    pat = re.compile(f"^(?:{allowed_re})$") if allowed_re else None
    for name, a in firing:
        if pat is None or not pat.fullmatch(name):
            print(f"UNEXPECTED_ALERT:{name}:{json.dumps(a)}", file=sys.stderr)
            sys.exit(3)
    if mode == "wait_firing":
        if any(name == arg1 for name, _ in firing):
            sys.exit(0)
        sys.exit(1)
    sys.exit(0)
PY
}

wait_alert_firing() {
    local alertname="$1"
    local timeout_s="${2:-25}"
    local allowed_re="${3:-$alertname}"
    local tries=$((timeout_s * 2))
    local i=0
    local rc=0
    while [ "$i" -lt "$tries" ]; do
        rc=0
        _eval_alerts_once "wait_firing" "$alertname" "$allowed_re" || rc=$?
        if [ "$rc" -eq 0 ]; then
            return 0
        fi
        if [ "$rc" -eq 3 ]; then
            e2e_fail "unexpected alert fired while waiting for $alertname (allowed: $allowed_re)"
        fi
        sleep 0.5
        i=$((i + 1))
    done
    e2e_fail "timed out waiting for alert $alertname to fire (timeout=${timeout_s}s)"
}

assert_no_unexpected_alerts() {
    local allowed_re="$1"
    local rc=0
    _eval_alerts_once "check_unexpected" "$allowed_re" || rc=$?
    if [ "$rc" -ne 0 ]; then
        e2e_fail "unexpected alert active (allowed: $allowed_re)"
    fi
}

wait_alerts_resolved() {
    local timeout_s="${1:-35}"
    local tries=$((timeout_s * 2))
    local i=0
    while [ "$i" -lt "$tries" ]; do
        if _eval_alerts_once "check_clean" 2>/dev/null; then
            return 0
        fi
        sleep 0.5
        i=$((i + 1))
    done
    e2e_fail "alerts did not resolve cleanly within ${timeout_s}s"
}

assert_baseline_clean() {
    local secs="$1"
    local i=0
    while [ "$i" -lt "$secs" ]; do
        if ! _eval_alerts_once "check_clean"; then
            e2e_fail "baseline alert fired or pending at t=${i}s"
        fi
        # Light write load every 5s during baseline
        if [ $((i % 5)) -eq 0 ] && [ -x "${E2E_TSDBC_BENCH:-}" ]; then
            local cp
            cp=$(any_alive_cport || true)
            if [ -n "$cp" ]; then
                "$E2E_TSDBC_BENCH" insert --host 127.0.0.1 --port "$cp" --volume rep3 \
                    --series 2 --batch 10 --conns 1 --seconds 1 >/dev/null 2>&1 || true
            fi
        fi
        sleep 1
        i=$((i + 1))
    done
}

outagefs_ctl_cmd() {
    local sock="$1"
    local cmd="$2"
    python3 - "$sock" "$cmd" <<'PY'
import socket, sys
sock_path, cmd = sys.argv[1], sys.argv[2]
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.settimeout(5.0)
s.connect(sock_path)
s.sendall((cmd + "\n").encode("utf-8"))
buf = b""
while not buf.endswith(b"\n"):
    chunk = s.recv(4096)
    if not chunk:
        break
    buf += chunk
s.close()
resp = buf.decode("utf-8", errors="replace").strip()
if not resp.endswith("ok"):
    print(f"outagefs_ctl error for {cmd!r}: {resp}", file=sys.stderr)
    sys.exit(1)
PY
}

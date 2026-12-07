#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# End-to-end cluster alert verification against live scripted faults.
#
# Usage:
#   tests/alerts/e2e.sh [--quick] [--baseline-s N] [--only a,b] [--io epoll|uring]
#                       [--eval auto|native|podman|local] [--rules FILE] [--selftest] [SCRATCH_DIR]
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT_DIR"

B="${B:-build}"
QUICK=0
BASELINE_S=""
ONLY=""
E2E_IO="${E2E_IO:-epoll}"
EVAL_MODE="${EVAL_MODE:-auto}"
RULES_FILE="dist/alerts/tsdb-cluster.rules.yml"
SCALE_FILE="tests/alerts/scale.txt"
IMAGE_FILE="tests/alerts/image.txt"
SELFTEST=0
USER_SCRATCH=""

usage() {
    cat <<'EOF'
Usage: tests/alerts/e2e.sh [options] [SCRATCH_DIR]
  --quick                Fast mode (baseline 10s instead of 60s)
  --baseline-s N         Clean baseline wait duration in seconds (default 60, or 10 with --quick)
  --only a,b,...         Comma-separated fault names (default: all)
  --io epoll|uring       tsdbd IO backend (default: epoll)
  --eval auto|native|podman|local  Alert evaluator backend (default: auto [native -> podman -> local];
                                   REQUIRE_PROMETHEUS=1 requires native or podman; REQUIRE_PODMAN=1 forces podman)
  --rules FILE           Alert rules YAML to scale & evaluate (default: dist/alerts/tsdb-cluster.rules.yml)
  --selftest             Verify broken-expression and renamed-metric mutants fail e2e
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --quick) QUICK=1; shift ;;
        --baseline-s) BASELINE_S="$2"; shift 2 ;;
        --only) ONLY="$2"; shift 2 ;;
        --io) E2E_IO="$2"; shift 2 ;;
        --eval) EVAL_MODE="$2"; shift 2 ;;
        --rules) RULES_FILE="$2"; shift 2 ;;
        --selftest) SELFTEST=1; shift ;;
        -h|--help) usage; exit 0 ;;
        -*) echo "e2e: unknown option: $1" >&2; usage >&2; exit 2 ;;
        *)
            if [ -n "$USER_SCRATCH" ]; then
                echo "e2e: unexpected extra positional argument: $1" >&2
                exit 2
            fi
            USER_SCRATCH="$1"
            shift
            ;;
    esac
done

if [ -z "$BASELINE_S" ]; then
    if [ "$QUICK" = "1" ]; then
        BASELINE_S=10
    else
        BASELINE_S=60
    fi
fi

case "$EVAL_MODE" in
    auto|native|podman|local) ;;
    *) echo "e2e: unknown --eval mode: $EVAL_MODE" >&2; exit 2 ;;
esac
if [ "${REQUIRE_PODMAN:-0}" = "1" ]; then
    if [ "$EVAL_MODE" = "native" ] || [ "$EVAL_MODE" = "local" ]; then
        echo "e2e: FAIL: --eval $EVAL_MODE conflicts with REQUIRE_PODMAN=1" >&2
        exit 2
    fi
    EVAL_MODE="podman"
fi
if [ "${REQUIRE_PROMETHEUS:-0}" = "1" ] && [ "$EVAL_MODE" = "local" ]; then
    echo "e2e: FAIL: --eval local conflicts with REQUIRE_PROMETHEUS=1" >&2
    exit 2
fi

# ---------------------------------------------------------------------------
# Selftest mode: verify broken-expression and renamed-metric mutants fail e2e
# ---------------------------------------------------------------------------
if [ "$SELFTEST" = "1" ]; then
    st_tmp=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-e2e-selftest-XXXXXX")
    _st_cleaned=0
    cleanup_st() {
        [ "$_st_cleaned" = "1" ] && return 0
        _st_cleaned=1
        rm -rf "$st_tmp"
    }
    trap cleanup_st EXIT
    trap 'cleanup_st; exit 130' INT
    trap 'cleanup_st; exit 143' TERM

    run_mutant_case() {
        local label="$1"
        local rules_path="$2"
        local run_dir="$3"
        local log_file="$4"
        local rc=0
        B="$B" E2E_IO="$E2E_IO" EVAL_MODE="$EVAL_MODE" \
            PROMETHEUS_BIN="${PROMETHEUS_BIN:-}" REQUIRE_PROMETHEUS="${REQUIRE_PROMETHEUS:-0}" \
            bash "$0" \
            --quick --baseline-s 3 --only quorum_lost --rules "$rules_path" \
            "$run_dir" >"$log_file" 2>&1 || rc=$?
        if [ "$rc" -eq 0 ]; then
            echo "e2e: selftest FAIL: ${label} mutant survived (exit 0)!" >&2
            cat "$log_file" >&2 || true
            exit 1
        fi
        if [ "$rc" -ne 1 ]; then
            echo "e2e: selftest FAIL: ${label} mutant exited $rc (expected 1, not harness/binary error)!" >&2
            cat "$log_file" >&2 || true
            exit 1
        fi
        if ! grep -qF "timed out waiting for alert TsdbClusterQuorumLost to fire" "$log_file"; then
            echo "e2e: selftest FAIL: ${label} mutant failed for unexpected reason (expected TsdbClusterQuorumLost timeout):" >&2
            cat "$log_file" >&2 || true
            exit 1
        fi
    }

    echo "e2e: selftest (1): broken expression in rules copy must fail e2e"
    python3 - "$RULES_FILE" "$st_tmp/broken_expr.yml" <<'PY'
import sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    txt = fh.read()
old = "expr: tsdb_cluster_raft_quorum == 0"
new = "expr: tsdb_cluster_raft_quorum == 999"
assert old in txt
with open(sys.argv[2], "w", encoding="utf-8") as fh:
    fh.write(txt.replace(old, new, 1))
PY
    run_mutant_case "broken expression" "$st_tmp/broken_expr.yml" "$st_tmp/run1" "$st_tmp/m1.log"

    echo "e2e: selftest (2): renamed metric in rules copy must fail e2e"
    sed 's/tsdb_cluster_raft_quorum == 0/tsdb_nonexistent_mutant_metric == 0/' "$RULES_FILE" \
        > "$st_tmp/renamed_metric.yml"
    run_mutant_case "renamed metric" "$st_tmp/renamed_metric.yml" "$st_tmp/run2" "$st_tmp/m2.log"

    echo "e2e: selftest (3): lib.sh status helpers must not SIGPIPE under pipefail on large output"
    bash -c '
        set -euo pipefail
        . "$1"
        cluster_status() {
            printf "cluster term 1 leader 3\n"
            printf "volume 1 rep3 ec21 leader 2 replicas 1,2,3 isr 1,2,3 stripe 1,2,3\n"
            printf "member 2 up\n"
            # >128 KiB trailing output so any early pipe-reader close triggers SIGPIPE (141)
            python3 -c "print((\"member 99 up \" + \"x\" * 100 + \"\n\") * 2000, end=\"\")"
        }
        v=$(raft_leader_of); [ "$v" = "3" ]
        v=$(vol_leader_of ec21); [ "$v" = "2" ]
        v=$(vol_replicas_of ec21); [ "$v" = "1 2 3" ]
        v=$(vol_stripe_of ec21); [ "$v" = "1 2 3" ]
        wait_status_grep "^member 2 up" 1
        wait_vol_isr_count ec21 3 1
    ' _ "${ROOT_DIR}/tests/alerts/lib.sh"

    echo "e2e: selftest ok (broken expression + renamed metric mutants caught + lib.sh pipefail ok)"
    exit 0
fi

# ---------------------------------------------------------------------------
# Binaries & Evaluator Selection
# ---------------------------------------------------------------------------
E2E_TSDBD="${ROOT_DIR}/${B}/tsdbd"
E2E_TSDB="${ROOT_DIR}/${B}/tsdb"
E2E_TSDBC_BENCH="${ROOT_DIR}/${B}/tsdbc-bench"
E2E_LIBOUTAGEFS="${ROOT_DIR}/${B}/liboutagefs.so"

for req_bin in "$E2E_TSDBD" "$E2E_TSDB" "$E2E_LIBOUTAGEFS"; do
    if [ ! -e "$req_bin" ]; then
        echo "e2e: FAIL: missing binary $req_bin (run make first)" >&2
        exit 2
    fi
done

find_native_prometheus() {
    local cand="${PROMETHEUS_BIN:-}"
    if [ -n "$cand" ]; then
        case "$cand" in
            */*)
                if [ -f "$cand" ] && [ -x "$cand" ]; then
                    printf '%s\n' "$cand"
                    return 0
                fi
                return 1
                ;;
            *)
                command -v "$cand" 2>/dev/null && return 0
                return 1
                ;;
        esac
    fi
    command -v prometheus 2>/dev/null || return 1
}

find_podman_image() {
    command -v podman >/dev/null 2>&1 || return 1
    podman info >/dev/null 2>&1 || return 1
    local img=""
    if [ -f "$IMAGE_FILE" ]; then
        img=$(grep -vE '^\s*(#|$)' "$IMAGE_FILE" | head -n 1 || true)
    fi
    local cand
    for cand in $img quay.io/prometheus/prometheus:latest docker.io/prom/prometheus:latest prom/prometheus:latest; do
        [ -n "$cand" ] || continue
        if podman image exists "$cand" >/dev/null 2>&1; then
            printf '%s\n' "$cand"
            return 0
        fi
    done
    # Pull pinned image if Podman is working and image is absent locally
    if [ -n "$img" ] && [ "${E2E_NO_PULL:-0}" != "1" ]; then
        if podman pull "$img" >/dev/null 2>&1; then
            printf '%s\n' "$img"
            return 0
        fi
    fi
    return 1
}

NATIVE_PROM=""
PODMAN_IMAGE=""
ACTIVE_EVAL=""
case "$EVAL_MODE" in
    native)
        if ! NATIVE_PROM=$(find_native_prometheus); then
            echo "e2e: FAIL: native prometheus binary not found (set PROMETHEUS_BIN or install prometheus on PATH)" >&2
            exit 1
        fi
        ACTIVE_EVAL="native"
        ;;
    podman)
        if ! PODMAN_IMAGE=$(find_podman_image); then
            echo "e2e: FAIL: Podman or Prometheus image is unavailable (REQUIRE_PODMAN=1 / --eval podman)" >&2
            exit 1
        fi
        ACTIVE_EVAL="podman"
        ;;
    local)
        ACTIVE_EVAL="local"
        ;;
    auto)
        if NATIVE_PROM=$(find_native_prometheus); then
            ACTIVE_EVAL="native"
        elif PODMAN_IMAGE=$(find_podman_image); then
            ACTIVE_EVAL="podman"
        elif [ "${REQUIRE_PROMETHEUS:-0}" = "1" ]; then
            echo "e2e: FAIL: neither native prometheus binary nor Podman Prometheus image is available (REQUIRE_PROMETHEUS=1)" >&2
            exit 1
        else
            ACTIVE_EVAL="local"
        fi
        ;;
    *)
        echo "e2e: unknown --eval mode: $EVAL_MODE" >&2
        exit 2
        ;;
esac

# ---------------------------------------------------------------------------
# Scratch Setup & Cleanup Trap
# ---------------------------------------------------------------------------
if [ -n "$USER_SCRATCH" ]; then
    rm -rf "$USER_SCRATCH"
    mkdir -p "$USER_SCRATCH"
    E2E_SCRATCH=$(cd "$USER_SCRATCH" && pwd)
else
    E2E_SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-alert-e2e-XXXXXX")
fi

E2E_PARENT_PID=$$
E2E_SECRET="${E2E_SCRATCH}/secret"
E2E_PROM_DIR="${E2E_SCRATCH}/prom"
E2E_FILE_SD="${E2E_PROM_DIR}/file_sd/targets.json"
E2E_SCALED_RULES="${E2E_PROM_DIR}/rules.yml"
E2E_PROM_PORT=""
E2E_EVAL_PID=""
E2E_CONTAINER=""
E2E_HAS_EC=0

# shellcheck source=tests/alerts/lib.sh
. "${ROOT_DIR}/tests/alerts/lib.sh"

_e2e_cleaned=0
cleanup() {
    local rc=$?
    [ "$_e2e_cleaned" = "1" ] && return "$rc"
    _e2e_cleaned=1
    set +e
    if [ -n "${E2E_CONTAINER:-}" ]; then
        podman rm -f "$E2E_CONTAINER" >/dev/null 2>&1 || true
    fi
    if [ -n "${E2E_EVAL_PID:-}" ]; then
        safe_kill "$E2E_EVAL_PID" TERM || true
        if ! wait_pid_exit "$E2E_EVAL_PID" 30; then
            safe_kill "$E2E_EVAL_PID" KILL || true
            wait_pid_exit "$E2E_EVAL_PID" 30 || true
        fi
    fi
    local n
    for n in 1 2 3 4 5; do
        stop_node "$n" TERM || true
    done
    if [ -n "${E2E_SCRATCH:-}" ] && [ -d "${E2E_SCRATCH:-}" ]; then
        rm -rf "$E2E_SCRATCH"
    fi
    return "$rc"
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

e2e_log "evaluator=${ACTIVE_EVAL} io=${E2E_IO} baseline=${BASELINE_S}s scratch=${E2E_SCRATCH}"

# ---------------------------------------------------------------------------
# Cluster Bootstrap (5 nodes, rep3, ec21 if TSDB_EC)
# ---------------------------------------------------------------------------
mkdir -p "${E2E_PROM_DIR}/file_sd" "${E2E_PROM_DIR}/data"
"$E2E_TSDB" cluster secret "$E2E_SECRET"

for n in 1 2 3 4 5; do
    start_node "$n"
done

peer1=$(node_peer 1)
cluster_cli init "$peer1" \
    --voters 5 \
    --node-timeout-ms 1500 \
    --heartbeat-ms 250 \
    --isr-lag-ms 500 \
    --lease-ms 1000 \
    --failstop-out-s 120 \
    --rebuild-after-s 1800 \
    --voter-replace-s 600 >/dev/null

for n in 2 3 4 5; do
    cluster_cli node add "$peer1" "$(node_peer "$n")" >/dev/null
done

wait_status_grep '^group voters 1,2,3,4,5 ' 30
e2e_log "5-node voter group formed"

cluster_cli volume add "$peer1" rep3 --replicas 3 >/dev/null
wait_vol_isr_count rep3 3 30

if cluster_cli volume add "$peer1" ec21 --redundancy ec=2+1 >/dev/null 2>&1; then
    E2E_HAS_EC=1
    wait_vol_isr_count ec21 2 30
    e2e_log "created volumes rep3 (replicas=3) and ec21 (ec=2+1)"

    # Ensure rep3 and ec21 do not occupy the exact same 3 nodes so replica_down and ec_margin isolate cleanly
    rep_set=$(vol_replicas_of rep3)
    ec_set=$(vol_stripe_of ec21)
    rep_sorted=$(printf '%s\n' $rep_set | sort -n | tr '\n' ',')
    ec_sorted=$(printf '%s\n' $ec_set | sort -n | tr '\n' ',')
    if [ "$rep_sorted" = "$ec_sorted" ]; then
        rep_lead=$(vol_leader_of rep3)
        mv_from=""
        for rn in $rep_set; do
            if [ "$rn" != "$rep_lead" ]; then
                mv_from="$rn"
                break
            fi
        done
        mv_to=""
        for cand in 1 2 3 4 5; do
            case " $rep_set " in
                *" $cand "*) ;;
                *) mv_to="$cand"; break ;;
            esac
        done
        if [ -n "$mv_from" ] && [ -n "$mv_to" ]; then
            cluster_cli volume move "$peer1" 1 --log --from "$mv_from" --to "$mv_to" >/dev/null
            wait_vol_isr_count rep3 3 30
            # Wait until old replica leaves replica set
            i=0
            while [ "$i" -lt 100 ]; do
                cur_rep=$(vol_replicas_of rep3)
                case " $cur_rep " in
                    *" $mv_from "*) sleep 0.2 ;;
                    *) break ;;
                esac
                i=$((i + 1))
            done
            e2e_log "separated rep3 ($cur_rep) from ec21 ($ec_set)"
        fi
    fi
else
    e2e_log "ec21 skipped (NO_EC=1 or EC unavailable)"
fi

# Seed initial rows into rep3 (and ec21)
if [ -x "$E2E_TSDBC_BENCH" ]; then
    cp=$(any_alive_cport)
    "$E2E_TSDBC_BENCH" insert --host 127.0.0.1 --port "$cp" --volume rep3 \
        --series 4 --batch 20 --conns 1 --seconds 1 >/dev/null 2>&1 || true
    if [ "$E2E_HAS_EC" = "1" ]; then
        "$E2E_TSDBC_BENCH" insert --host 127.0.0.1 --port "$cp" --volume ec21 \
            --series 4 --batch 20 --conns 1 --seconds 1 >/dev/null 2>&1 || true
    fi
fi

# ---------------------------------------------------------------------------
# Generate Scaled Rules & File SD, Start Prometheus / Local Evaluator
# ---------------------------------------------------------------------------
python3 "${ROOT_DIR}/tests/alerts/eval_local.py" \
    --scale-rules "$RULES_FILE" "$SCALE_FILE" "$E2E_SCALED_RULES"
refresh_file_sd

if [ "$ACTIVE_EVAL" = "native" ]; then
    mkdir -p "${E2E_PROM_DIR}/data"
    python3 - "${E2E_PROM_DIR}/prometheus.yml" "$E2E_SCALED_RULES" "$E2E_FILE_SD" <<'PY'
import json, sys
cfg, rules, fsd = sys.argv[1:4]
with open(cfg, "w", encoding="utf-8") as fh:
    fh.write(
        "global:\n"
        "  scrape_interval: 1s\n"
        "  evaluation_interval: 1s\n\n"
        "rule_files:\n"
        f"  - {json.dumps(rules)}\n\n"
        "scrape_configs:\n"
        "  - job_name: tsdb\n"
        "    file_sd_configs:\n"
        "      - files:\n"
        f"          - {json.dumps(fsd)}\n"
        "        refresh_interval: 1s\n"
    )
PY
    : > "${E2E_PROM_DIR}/prom.log"
    "$NATIVE_PROM" \
        --config.file="${E2E_PROM_DIR}/prometheus.yml" \
        --storage.tsdb.path="${E2E_PROM_DIR}/data" \
        --web.listen-address=127.0.0.1:0 \
        >> "${E2E_PROM_DIR}/prom.log" 2>&1 &
    E2E_EVAL_PID=$!

    i=0
    while [ "$i" -lt 100 ]; do
        cand_port=$(sed -n 's/.*address="\{0,1\}127\.0\.0\.1:\([0-9][0-9]*\)"\{0,1\}.*/\1/p' "${E2E_PROM_DIR}/prom.log" 2>/dev/null | head -n 1 || true)
        if [ -n "$cand_port" ]; then
            if [ "$cand_port" -gt 0 ] 2>/dev/null; then
                E2E_PROM_PORT="$cand_port"
                break
            fi
            # Prometheus logged ":0" instead of the bound port; stop and retry with a probed port.
            safe_kill "$E2E_EVAL_PID" TERM || true
            if ! wait_pid_exit "$E2E_EVAL_PID" 30; then
                safe_kill "$E2E_EVAL_PID" KILL || true
                wait_pid_exit "$E2E_EVAL_PID" 30 || true
            fi
            E2E_EVAL_PID=""
            break
        fi
        if ! kill -0 "$E2E_EVAL_PID" 2>/dev/null; then
            E2E_EVAL_PID=""
            break
        fi
        sleep 0.2
        i=$((i + 1))
    done

    if [ -z "$E2E_PROM_PORT" ]; then
        if [ -n "${E2E_EVAL_PID:-}" ]; then
            safe_kill "$E2E_EVAL_PID" TERM || true
            if ! wait_pid_exit "$E2E_EVAL_PID" 30; then
                safe_kill "$E2E_EVAL_PID" KILL || true
                wait_pid_exit "$E2E_EVAL_PID" 30 || true
            fi
            E2E_EVAL_PID=""
        fi
        attempt=0
        while [ "$attempt" -lt 5 ]; do
            cand_port=$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)
            : > "${E2E_PROM_DIR}/prom.log"
            "$NATIVE_PROM" \
                --config.file="${E2E_PROM_DIR}/prometheus.yml" \
                --storage.tsdb.path="${E2E_PROM_DIR}/data" \
                --web.listen-address="127.0.0.1:${cand_port}" \
                >> "${E2E_PROM_DIR}/prom.log" 2>&1 &
            E2E_EVAL_PID=$!
            sleep 0.4
            if kill -0 "$E2E_EVAL_PID" 2>/dev/null; then
                E2E_PROM_PORT="$cand_port"
                break
            fi
            E2E_EVAL_PID=""
            attempt=$((attempt + 1))
        done
    fi
    [ -n "$E2E_PROM_PORT" ] && [ "$E2E_PROM_PORT" -gt 0 ] 2>/dev/null \
        || e2e_fail "could not determine valid native Prometheus listen port (see ${E2E_PROM_DIR}/prom.log)"
elif [ "$ACTIVE_EVAL" = "podman" ]; then
    cat > "${E2E_PROM_DIR}/prometheus.yml" <<'EOF'
global:
  scrape_interval: 1s
  evaluation_interval: 1s

rule_files:
  - /work/rules.yml

scrape_configs:
  - job_name: tsdb
    file_sd_configs:
      - files:
          - /work/file_sd/targets.json
        refresh_interval: 1s
EOF
    E2E_CONTAINER="tsdb-alert-e2e-$$-$(date +%s)"
    podman run -d --rm \
        --user 0 \
        --name "$E2E_CONTAINER" \
        --network host \
        -v "${E2E_PROM_DIR}:/work:rw" \
        "$PODMAN_IMAGE" \
        --config.file=/work/prometheus.yml \
        --storage.tsdb.path=/work/data \
        --web.listen-address=127.0.0.1:0 >/dev/null

    i=0
    while [ "$i" -lt 100 ]; do
        cand_port=$(podman logs "$E2E_CONTAINER" 2>&1 \
            | sed -n 's/.*address="\{0,1\}127\.0\.0\.1:\([0-9][0-9]*\)"\{0,1\}.*/\1/p' | head -n 1 || true)
        if [ -n "$cand_port" ]; then
            if [ "$cand_port" -gt 0 ] 2>/dev/null; then
                E2E_PROM_PORT="$cand_port"
                break
            fi
            # Prometheus logged ":0" instead of the bound port; restart with a probed ephemeral port.
            podman rm -f "$E2E_CONTAINER" >/dev/null 2>&1 || true
            break
        fi
        sleep 0.2
        i=$((i + 1))
    done

    if [ -z "$E2E_PROM_PORT" ]; then
        attempt=0
        while [ "$attempt" -lt 5 ]; do
            cand_port=$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)
            podman rm -f "$E2E_CONTAINER" >/dev/null 2>&1 || true
            if podman run -d --rm \
                --user 0 \
                --name "$E2E_CONTAINER" \
                --network host \
                -v "${E2E_PROM_DIR}:/work:rw" \
                "$PODMAN_IMAGE" \
                --config.file=/work/prometheus.yml \
                --storage.tsdb.path=/work/data \
                --web.listen-address="127.0.0.1:${cand_port}" >/dev/null 2>&1; then
                sleep 0.4
                if podman container exists "$E2E_CONTAINER" >/dev/null 2>&1; then
                    E2E_PROM_PORT="$cand_port"
                    break
                fi
            fi
            attempt=$((attempt + 1))
        done
    fi
    [ -n "$E2E_PROM_PORT" ] && [ "$E2E_PROM_PORT" -gt 0 ] 2>/dev/null \
        || e2e_fail "could not determine valid Prometheus listen port"
else
    python3 "${ROOT_DIR}/tests/alerts/eval_local.py" \
        --rules "$E2E_SCALED_RULES" \
        --file-sd "$E2E_FILE_SD" \
        --port-file "${E2E_PROM_DIR}/port" \
        --interval 1.0 \
        --exit-with-parent="$E2E_PARENT_PID" \
        >> "${E2E_PROM_DIR}/eval.log" 2>&1 &
    E2E_EVAL_PID=$!

    i=0
    while [ "$i" -lt 100 ]; do
        if [ -s "${E2E_PROM_DIR}/port" ]; then
            E2E_PROM_PORT=$(cut -d' ' -f1 "${E2E_PROM_DIR}/port" 2>/dev/null || true)
            [ -n "$E2E_PROM_PORT" ] && break
        fi
        kill -0 "$E2E_EVAL_PID" 2>/dev/null || e2e_fail "eval_local.py exited during startup"
        sleep 0.1
        i=$((i + 1))
    done
    [ -n "$E2E_PROM_PORT" ] || e2e_fail "timed out waiting for eval_local.py port-file"
fi

# Wait for /-/ready
i=0
while [ "$i" -lt 100 ]; do
    if curl -sf "http://127.0.0.1:${E2E_PROM_PORT}/-/ready" >/dev/null 2>&1; then
        break
    fi
    sleep 0.2
    i=$((i + 1))
done
curl -sf "http://127.0.0.1:${E2E_PROM_PORT}/-/ready" >/dev/null 2>&1 || e2e_fail "evaluator /-/ready failed"
e2e_log "evaluator ready on 127.0.0.1:${E2E_PROM_PORT}"

# ---------------------------------------------------------------------------
# Clean Baseline
# ---------------------------------------------------------------------------
e2e_log "running clean baseline (${BASELINE_S}s)..."
assert_baseline_clean "$BASELINE_S"
e2e_log "baseline ok (0 alerts firing or pending)"

# ---------------------------------------------------------------------------
# Scripted Faults
# ---------------------------------------------------------------------------
DEFAULT_FAULTS="replica_down quorum_lost wal_eio diverged fast_disk_full ec_margin clock_skew"
if [ -n "$ONLY" ]; then
    FAULTS_LIST=$(printf '%s\n' "$ONLY" | tr ',' ' ')
else
    FAULTS_LIST="$DEFAULT_FAULTS"
fi

ran=0
for fname in $FAULTS_LIST; do
    fscript="${ROOT_DIR}/tests/alerts/faults/${fname}.sh"
    if [ ! -f "$fscript" ]; then
        e2e_fail "unknown fault script: $fscript"
    fi
    e2e_log "=== fault: ${fname} ==="
    # Source in current shell so start_node keeps E2E_PARENT_PID as getppid()
    . "$fscript"
    wait_alerts_resolved 20
    ran=$((ran + 1))
    e2e_log "=== fault ok: ${fname} ==="
done

e2e_log "all ${ran} fault test(s) passed cleanly"

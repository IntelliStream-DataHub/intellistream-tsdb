#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# 72-hour soak runner (docs/design-cluster-data.md §10.5, E45): preflight resource checks,
# safe signal trapping, Prometheus/eval_local alert watch, jepsen_cluster --soak invocation
# (with scheduled prepare/backup/restore/redundancy operations), and summary.txt reporting.
set -u

HOURS="72"
SECONDS_OPT=""
NODES="22"
RATE="1000"
DIR="/var/tmp/tsdb-soak"
BUDGET_GB="50"
FAULT_S=""
SAMPLE_S=""
LOG_S=""
PREPARE_S=""
BACKUP_S=""
RESTORE_S=""
REDUND_S=""
MUTANT=""
DRY_RUN=0
ALERT_WATCH=1
RULES_FILE=""
ALERT_SCALE=""
ALERT_POLL_S=""
ALERT_GRACE_S=""
EVAL_MODE="${EVAL_MODE:-auto}"
REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BIN="$REPO_ROOT/build/jepsen_cluster"

usage() {
    cat >&2 <<'EOF'
usage: soak.sh [--hours H] [--seconds S] [--nodes N] [--rate R]
               [--dir DIR] [--budget-gb GB] [--fault-s S] [--sample-s S] [--log-s S]
               [--prepare-s S] [--backup-s S] [--restore-s S] [--redund-s S]
               [--rules FILE] [--alert-scale FILE|none] [--alert-poll-s S] [--alert-grace-s S]
               [--eval auto|native|podman|local] [--no-alerts]
               [--mutant NAME] [--bin PATH] [--dry-run]
EOF
    exit 2
}

require_uint() {
    local name="$1" val="$2"
    if [[ ! "$val" =~ ^[0-9]+$ ]]; then
        echo "soak.sh: $name must be a non-negative integer (got '$val')" >&2
        exit 2
    fi
}

require_ufloat() {
    local name="$1" val="$2"
    if [[ ! "$val" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
        echo "soak.sh: $name must be a non-negative number (got '$val')" >&2
        exit 2
    fi
}

while [ $# -gt 0 ]; do
    case "$1" in
    --hours)         [ $# -ge 2 ] || usage; HOURS="$2"; shift 2 ;;
    --seconds)       [ $# -ge 2 ] || usage; SECONDS_OPT="$2"; shift 2 ;;
    --nodes)         [ $# -ge 2 ] || usage; NODES="$2"; shift 2 ;;
    --rate)          [ $# -ge 2 ] || usage; RATE="$2"; shift 2 ;;
    --dir)           [ $# -ge 2 ] || usage; DIR="$2"; shift 2 ;;
    --budget-gb)     [ $# -ge 2 ] || usage; BUDGET_GB="$2"; shift 2 ;;
    --fault-s)       [ $# -ge 2 ] || usage; FAULT_S="$2"; shift 2 ;;
    --sample-s)      [ $# -ge 2 ] || usage; SAMPLE_S="$2"; shift 2 ;;
    --log-s)         [ $# -ge 2 ] || usage; LOG_S="$2"; shift 2 ;;
    --prepare-s)     [ $# -ge 2 ] || usage; PREPARE_S="$2"; shift 2 ;;
    --backup-s)      [ $# -ge 2 ] || usage; BACKUP_S="$2"; shift 2 ;;
    --restore-s)     [ $# -ge 2 ] || usage; RESTORE_S="$2"; shift 2 ;;
    --redund-s)      [ $# -ge 2 ] || usage; REDUND_S="$2"; shift 2 ;;
    --rules)         [ $# -ge 2 ] || usage; RULES_FILE="$2"; shift 2 ;;
    --alert-scale)   [ $# -ge 2 ] || usage; ALERT_SCALE="$2"; shift 2 ;;
    --alert-poll-s)  [ $# -ge 2 ] || usage; ALERT_POLL_S="$2"; shift 2 ;;
    --alert-grace-s) [ $# -ge 2 ] || usage; ALERT_GRACE_S="$2"; shift 2 ;;
    --eval)          [ $# -ge 2 ] || usage; EVAL_MODE="$2"; shift 2 ;;
    --no-alerts)     ALERT_WATCH=0; shift ;;
    --mutant)        [ $# -ge 2 ] || usage; MUTANT="$2"; shift 2 ;;
    --bin)           [ $# -ge 2 ] || usage; BIN="$2"; shift 2 ;;
    --dry-run)       DRY_RUN=1; shift ;;
    -h|--help)       usage ;;
    *)               echo "soak.sh: unknown option: $1" >&2; usage ;;
    esac
done

require_ufloat "--hours" "$HOURS"
require_ufloat "--budget-gb" "$BUDGET_GB"
require_uint "--nodes" "$NODES"
require_uint "--rate" "$RATE"
[ -n "$SECONDS_OPT" ] && require_uint "--seconds" "$SECONDS_OPT"
[ -n "$FAULT_S" ] && require_uint "--fault-s" "$FAULT_S"
[ -n "$SAMPLE_S" ] && require_uint "--sample-s" "$SAMPLE_S"
[ -n "$LOG_S" ] && require_uint "--log-s" "$LOG_S"
[ -n "$PREPARE_S" ] && require_uint "--prepare-s" "$PREPARE_S"
[ -n "$BACKUP_S" ] && require_uint "--backup-s" "$BACKUP_S"
[ -n "$RESTORE_S" ] && require_uint "--restore-s" "$RESTORE_S"
[ -n "$REDUND_S" ] && require_uint "--redund-s" "$REDUND_S"
[ -n "$ALERT_POLL_S" ] && require_ufloat "--alert-poll-s" "$ALERT_POLL_S"
[ -n "$ALERT_GRACE_S" ] && require_ufloat "--alert-grace-s" "$ALERT_GRACE_S"

if [ "$NODES" -lt 3 ] || [ "$NODES" -gt 48 ]; then
    echo "soak.sh: --nodes must be 3 to 48 (got $NODES)" >&2
    exit 2
fi
if [ "$RATE" -lt 1 ]; then
    echo "soak.sh: --rate must be >= 1 (got $RATE)" >&2
    exit 2
fi
if [ -n "$SECONDS_OPT" ] && [ "$SECONDS_OPT" -lt 1 ]; then
    echo "soak.sh: --seconds must be >= 1 (got $SECONDS_OPT)" >&2
    exit 2
fi
if [ -n "$SAMPLE_S" ] && [ "$SAMPLE_S" -lt 1 ]; then
    echo "soak.sh: --sample-s must be >= 1 (got $SAMPLE_S)" >&2
    exit 2
fi
if [ -n "$LOG_S" ] && [ "$LOG_S" -lt 1 ]; then
    echo "soak.sh: --log-s must be >= 1 (got $LOG_S)" >&2
    exit 2
fi

case "$EVAL_MODE" in
    auto|native|podman|local) ;;
    *) echo "soak.sh: --eval must be auto, native, podman, or local (got '$EVAL_MODE')" >&2; exit 2 ;;
esac
if [ "${REQUIRE_PODMAN:-0}" = "1" ]; then
    if [ "$EVAL_MODE" = "native" ] || [ "$EVAL_MODE" = "local" ]; then
        echo "soak.sh: --eval $EVAL_MODE conflicts with REQUIRE_PODMAN=1" >&2
        exit 2
    fi
    EVAL_MODE="podman"
fi
if [ "${REQUIRE_PROMETHEUS:-0}" = "1" ] && [ "$EVAL_MODE" = "local" ]; then
    echo "soak.sh: --eval local conflicts with REQUIRE_PROMETHEUS=1" >&2
    exit 2
fi

if [ -z "$RULES_FILE" ]; then
    RULES_FILE="$REPO_ROOT/dist/alerts/tsdb-cluster.rules.yml"
fi
if [ -z "$ALERT_SCALE" ]; then
    if [ -n "$SECONDS_OPT" ] && [ "$SECONDS_OPT" -lt 1800 ]; then
        ALERT_SCALE="$REPO_ROOT/tests/alerts/scale.txt"
    else
        ALERT_SCALE="none"
    fi
fi
if [ -z "$ALERT_POLL_S" ]; then
    if [ -n "$SECONDS_OPT" ] && [ "$SECONDS_OPT" -lt 1800 ]; then
        ALERT_POLL_S="1"
    else
        ALERT_POLL_S="30"
    fi
fi
if [ -z "$ALERT_GRACE_S" ]; then
    if [ -n "$SECONDS_OPT" ] && [ "$SECONDS_OPT" -lt 1800 ]; then
        ALERT_GRACE_S="10"
    else
        ALERT_GRACE_S="90"
    fi
fi

# ---- Preflight 1: disk space under --dir (nearest existing ancestor) against --budget-gb
probe_dir="$DIR"
while [ ! -d "$probe_dir" ] && [ "$probe_dir" != "/" ]; do
    probe_dir="$(dirname "$probe_dir")"
done
[ -d "$probe_dir" ] || { echo "soak.sh: refused: cannot find ancestor directory for $DIR" >&2; exit 2; }

avail_kb=$(df -Pk "$probe_dir" | awk 'NR==2 {print $4}')
case "$avail_kb" in
    ""|*[!0-9]*) echo "soak.sh: refused: could not determine free disk space on $probe_dir" >&2; exit 2 ;;
esac
need_kb=$(awk -v gb="$BUDGET_GB" 'BEGIN {
    if (gb + 0 < 0) exit 1;
    printf "%.0f\n", gb * 1024 * 1024
}') || { echo "soak.sh: invalid --budget-gb: $BUDGET_GB" >&2; exit 2; }
if [ "$avail_kb" -lt "$need_kb" ]; then
    avail_gb=$(awk -v k="$avail_kb" 'BEGIN { printf "%.2f", k / (1024 * 1024) }')
    echo "soak.sh: refused: insufficient disk space under $DIR ($probe_dir): ${avail_gb} GiB free, --budget-gb requires ${BUDGET_GB} GiB" >&2
    exit 2
fi

# ---- Preflight 2: open file descriptors (ulimit -n)
need_fds=$((NODES > 8 ? NODES * NODES * 12 + 1024 : 1024))
if [ "$NODES" -gt 8 ] && [ "$need_fds" -lt 8192 ]; then
    need_fds=8192
fi
cur_fds=$(ulimit -n)
if [ "$cur_fds" != "unlimited" ]; then
    case "$cur_fds" in
        ""|*[!0-9]*) echo "soak.sh: refused: unexpected ulimit -n value: $cur_fds" >&2; exit 2 ;;
    esac
    if [ "$cur_fds" -lt "$need_fds" ]; then
        ulimit -n "$need_fds" 2>/dev/null || true
        cur_fds=$(ulimit -n)
        if [ "$cur_fds" != "unlimited" ] && [ "$cur_fds" -lt "$need_fds" ]; then
            echo "soak.sh: refused: open descriptor limit ulimit -n is $cur_fds, $NODES nodes need at least $need_fds" >&2
            exit 2
        fi
    fi
fi

# ---- Preflight 3: available RAM (/proc/meminfo)
need_ram_mb=$((NODES * 64))
if [ -r /proc/meminfo ]; then
    avail_ram_kb=$(awk '/^MemAvailable:/ {a=$2} /^MemFree:/ {f=$2} END {print (a>0?a:f)+0}' /proc/meminfo)
    avail_ram_mb=$((avail_ram_kb / 1024))
    if [ "$avail_ram_mb" -gt 0 ] && [ "$avail_ram_mb" -lt "$need_ram_mb" ]; then
        echo "soak.sh: refused: only ${avail_ram_mb} MiB RAM available, $NODES nodes need at least ${need_ram_mb} MiB" >&2
        exit 2
    fi
fi

if [ ! -x "$BIN" ]; then
    echo "soak.sh: refused: binary not found or not executable: $BIN" >&2
    exit 2
fi
if [ "$ALERT_WATCH" -eq 1 ] && [ ! -f "$RULES_FILE" ]; then
    echo "soak.sh: refused: alert rules file not found: $RULES_FILE" >&2
    exit 2
fi

# The fault shims sit beside the binary (make builds them with it). Power loss (crashfs), slow disks (outagefs) and clock
# jumps need them, and a soak without them leaves those faults out of the 72 hours: refuse, unless the run has no faults.
SHIM_DIR="$(dirname "$BIN")"
SHIMS=()
for shim in "crashfs:libcrashfs.so" "outagefs:liboutagefs.so" "clockjump:libclockjump.so"; do
    flag="${shim%%:*}"; so="$SHIM_DIR/${shim#*:}"
    if [ -r "$so" ]; then
        SHIMS+=("--$flag" "$so")
    elif [ "${FAULT_S:-}" != "0" ] && [ "$DRY_RUN" -eq 0 ]; then
        echo "soak.sh: refused: $so not found (make builds it): without it the soak never injects the $flag faults; use --fault-s 0 for a run without faults" >&2
        exit 2
    fi
done

CMD=("$BIN" --dir "$DIR" --soak "$HOURS" --soak-nodes "$NODES" --rate "$RATE" ${SHIMS[@]+"${SHIMS[@]}"})
[ -n "$SECONDS_OPT" ] && CMD+=(--soak-seconds "$SECONDS_OPT")
[ -n "$FAULT_S" ]     && CMD+=(--soak-fault-s "$FAULT_S")
[ -n "$SAMPLE_S" ]    && CMD+=(--soak-sample-s "$SAMPLE_S")
[ -n "$LOG_S" ]       && CMD+=(--soak-log-s "$LOG_S")
[ -n "$PREPARE_S" ]   && CMD+=(--soak-prepare-s "$PREPARE_S")
[ -n "$BACKUP_S" ]    && CMD+=(--soak-backup-s "$BACKUP_S")
[ -n "$RESTORE_S" ]   && CMD+=(--soak-restore-s "$RESTORE_S")
[ -n "$REDUND_S" ]    && CMD+=(--soak-redund-s "$REDUND_S")
[ -n "$MUTANT" ]      && CMD+=(--soak-mutant "$MUTANT")

if [ "$DRY_RUN" -eq 1 ]; then
    echo "soak.sh: preflight ok (avail_kb=$avail_kb, need_kb=$need_kb, ulimit_n=$cur_fds, need_fds=$need_fds, avail_ram_mb=${avail_ram_mb:-unknown})"
    echo "soak.sh: dry-run command: ${CMD[*]}"
    exit 0
fi

mkdir -p "$DIR/prom" || exit 2
LOG_FILE="$DIR/soak.log"
ALERTS_LOG="$DIR/alerts.log"
ALERTS_READY="$DIR/prom/alerts.ready"
ALERTS_SUMMARY="$DIR/alerts_summary.txt"
OPS_LOG="$DIR/ops.log"
SUMMARY_FILE="$DIR/summary.txt"
CHILD_PID=""
ALERTS_PID=""
SIGNALLED=""

rm -f "$ALERTS_READY" "$ALERTS_SUMMARY" "$DIR/soak.done" "$OPS_LOG" "$DIR/events.jsonl"
printf '[{"targets": [], "labels": {"job": "tsdb"}}]\n' >"$DIR/targets.json"
: >"$DIR/events.jsonl"

safe_signal_pid() {
    local sig="$1" pid="$2"
    case "$pid" in
        ""|*[!0-9]*) return 1 ;;
    esac
    # Strip leading zeros before numeric compare; refuse 0, 0*, and 1.
    local num=$((10#$pid))
    if [ "$num" -le 1 ]; then
        return 1
    fi
    kill "-$sig" "$num" 2>/dev/null
}

stop_child_pid() {
    local pid="$1"
    [ -n "$pid" ] || return 0
    safe_signal_pid TERM "$pid" || true
    local i=0
    while safe_signal_pid 0 "$pid" && [ "$i" -lt 25 ]; do
        sleep 0.2
        i=$((i + 1))
    done
    if safe_signal_pid 0 "$pid"; then
        safe_signal_pid KILL "$pid" || true
    fi
    wait "$pid" 2>/dev/null || true
}

write_summary() {
    local status="$1" first_fail="$2" exit_code="$3"
    local ts
    ts=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
    {
        echo "STATUS: $status"
        echo "TIMESTAMP: $ts"
        echo "NODES: $NODES"
        echo "HOURS: $HOURS"
        [ -n "$SECONDS_OPT" ] && echo "SECONDS: $SECONDS_OPT"
        echo "RATE: $RATE"
        echo "EXIT_CODE: $exit_code"
        if [ -n "$first_fail" ]; then
            echo "FIRST_FAILURE: $first_fail"
        fi
        if [ -f "$OPS_LOG" ]; then
            local ops_total ops_pass ops_fail
            ops_total=$(wc -l <"$OPS_LOG" | tr -d ' ')
            ops_pass=$(grep -c "status=PASS" "$OPS_LOG" || true)
            ops_fail=$(grep -c "status=FAIL" "$OPS_LOG" || true)
            echo "OPS_TOTAL: $ops_total"
            echo "OPS_PASS: $ops_pass"
            echo "OPS_FAIL: $ops_fail"
            while IFS= read -r line; do
                [ -n "$line" ] && echo "OP: $line"
            done <"$OPS_LOG"
        fi
        if [ "$ALERT_WATCH" -eq 0 ]; then
            echo "ALERT_WATCH: SKIPPED"
        elif [ -f "$ALERTS_SUMMARY" ]; then
            local aw_st aw_be aw_po aw_un aw_mi aw_det
            aw_st=$(awk -F': ' '/^STATUS:/ {print $2}' "$ALERTS_SUMMARY" || true)
            aw_be=$(awk -F': ' '/^BACKEND:/ {print $2}' "$ALERTS_SUMMARY" || true)
            aw_po=$(awk -F': ' '/^POLLS:/ {print $2}' "$ALERTS_SUMMARY" || true)
            aw_un=$(awk -F': ' '/^UNEXPECTED_COUNT:/ {print $2}' "$ALERTS_SUMMARY" || true)
            aw_mi=$(awk -F': ' '/^MISSING_REQUIRED_COUNT:/ {print $2}' "$ALERTS_SUMMARY" || true)
            aw_det=$(awk -F': ' '/^DETAIL:/ {sub(/^DETAIL: /,""); print}' "$ALERTS_SUMMARY" || true)
            echo "ALERT_WATCH: ${aw_st:-UNKNOWN} (backend=${aw_be:-?}, polls=${aw_po:-0}, unexpected=${aw_un:-0}, missing_required=${aw_mi:-0}; ${aw_det})"
        else
            echo "ALERT_WATCH: FAIL (no alerts_summary.txt produced)"
        fi
        if [ -f "$DIR/resources.csv" ]; then
            echo "RESOURCES_CSV: $DIR/resources.csv"
        fi
        echo "LOG: $LOG_FILE"
    } >"$SUMMARY_FILE"
}

_CLEANED=0
cleanup() {
    local sig="${1:-EXIT}"
    if [ "$sig" = "INT" ] || [ "$sig" = "TERM" ]; then
        SIGNALLED="$sig"
    fi
    if [ "$_CLEANED" = "1" ]; then
        if [ -n "$SIGNALLED" ]; then
            local sig_rc=130
            [ "$SIGNALLED" = "TERM" ] && sig_rc=143
            exit "$sig_rc"
        fi
        return 0
    fi
    _CLEANED=1
    trap '' INT TERM
    if [ -n "$CHILD_PID" ]; then
        stop_child_pid "$CHILD_PID"
        CHILD_PID=""
    fi
    if [ -n "$ALERTS_PID" ]; then
        stop_child_pid "$ALERTS_PID"
        ALERTS_PID=""
    fi
    if [ -n "$SIGNALLED" ]; then
        local sig_rc=130
        [ "$SIGNALLED" = "TERM" ] && sig_rc=143
        write_summary "FAIL" "interrupted by signal $SIGNALLED" "$sig_rc"
        exit "$sig_rc"
    fi
}

trap 'cleanup INT' INT
trap 'cleanup TERM' TERM
trap 'cleanup EXIT' EXIT

if [ "$ALERT_WATCH" -eq 1 ]; then
    SCRAPE_S="1"
    if [ -z "$SECONDS_OPT" ] || [ "$SECONDS_OPT" -ge 1800 ]; then
        SCRAPE_S="15"
    fi
    (cd "$REPO_ROOT" && exec python3 "$REPO_ROOT/tests/cluster/soak_alerts.py" \
        --dir "$DIR" \
        --rules "$RULES_FILE" \
        --scale-file "$ALERT_SCALE" \
        --eval "$EVAL_MODE" \
        --poll-s "$ALERT_POLL_S" \
        --scrape-s "$SCRAPE_S" \
        --grace-s "$ALERT_GRACE_S" \
        --ready-file "$ALERTS_READY" \
        --parent-pid "$$") >"$ALERTS_LOG" 2>&1 &
    ALERTS_PID=$!

    i=0
    while [ "$i" -lt 300 ]; do
        if [ -s "$ALERTS_READY" ]; then
            break
        fi
        if ! safe_signal_pid 0 "$ALERTS_PID"; then
            wait "$ALERTS_PID" 2>/dev/null
            ALERTS_RC=$?
            ALERTS_PID=""
            cat "$ALERTS_LOG" >&2 || true
            first_fail=$(tail -n 1 "$ALERTS_LOG" || true)
            write_summary "FAIL" "${first_fail:-soak_alerts exited during startup}" "${ALERTS_RC:-1}"
            exit "${ALERTS_RC:-1}"
        fi
        sleep 0.1
        i=$((i + 1))
    done
    if [ ! -s "$ALERTS_READY" ]; then
        stop_child_pid "$ALERTS_PID"
        ALERTS_PID=""
        cat "$ALERTS_LOG" >&2 || true
        write_summary "FAIL" "soak_alerts timed out waiting for /-/ready" 1
        exit 1
    fi
fi

(cd "$REPO_ROOT" && exec "${CMD[@]}") >"$LOG_FILE" 2>&1 &
CHILD_PID=$!
wait "$CHILD_PID"
RC=$?
CHILD_PID=""

ALERTS_RC=0
if [ "$ALERT_WATCH" -eq 1 ] && [ -n "$ALERTS_PID" ]; then
    [ -f "$DIR/soak.done" ] || echo "rc=$RC" >"$DIR/soak.done"
    wait "$ALERTS_PID"
    ALERTS_RC=$?
    ALERTS_PID=""
fi

cat "$LOG_FILE"
if [ "$ALERT_WATCH" -eq 1 ] && [ -f "$ALERTS_LOG" ]; then
    cat "$ALERTS_LOG"
fi

FINAL_RC=0
if [ "$RC" -ne 0 ]; then
    FINAL_RC=$RC
elif [ "$ALERTS_RC" -ne 0 ]; then
    FINAL_RC=$ALERTS_RC
fi

if [ "$FINAL_RC" -eq 0 ]; then
    write_summary "PASS" "" 0
else
    first_fail=""
    if [ "$RC" -ne 0 ]; then
        first_fail=$(grep -E 'FAIL:|HARNESS ERROR|refused:' "$LOG_FILE" | head -n 1 || true)
        [ -z "$first_fail" ] && first_fail=$(tail -n 1 "$LOG_FILE" || true)
    else
        first_fail=$(grep -E 'FAIL:|UNEXPECTED|MISSING' "$ALERTS_LOG" | head -n 1 || true)
        [ -z "$first_fail" ] && first_fail=$(tail -n 1 "$ALERTS_LOG" || true)
    fi
    write_summary "FAIL" "${first_fail:-exit code $FINAL_RC}" "$FINAL_RC"
fi
exit "$FINAL_RC"

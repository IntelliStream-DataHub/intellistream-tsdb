#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# 72-hour soak runner (docs/design-cluster-data.md §10.5, E45): preflight resource checks,
# safe signal trapping, jepsen_cluster --soak invocation, and summary.txt reporting.
# Note: §10.5 operator actions (12 h `node prepare` rolling restarts, 6 h backup/restore
# comparison, and one live redundancy conversion) are deferred to track `p6-soakops`.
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
MUTANT=""
DRY_RUN=0
REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BIN="$REPO_ROOT/build/jepsen_cluster"

usage() {
    cat >&2 <<'EOF'
usage: soak.sh [--hours H] [--seconds S] [--nodes N] [--rate R]
               [--dir DIR] [--budget-gb GB] [--fault-s S] [--sample-s S]
               [--log-s S] [--mutant NAME] [--bin PATH] [--dry-run]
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
    --hours)     [ $# -ge 2 ] || usage; HOURS="$2"; shift 2 ;;
    --seconds)   [ $# -ge 2 ] || usage; SECONDS_OPT="$2"; shift 2 ;;
    --nodes)     [ $# -ge 2 ] || usage; NODES="$2"; shift 2 ;;
    --rate)      [ $# -ge 2 ] || usage; RATE="$2"; shift 2 ;;
    --dir)       [ $# -ge 2 ] || usage; DIR="$2"; shift 2 ;;
    --budget-gb) [ $# -ge 2 ] || usage; BUDGET_GB="$2"; shift 2 ;;
    --fault-s)   [ $# -ge 2 ] || usage; FAULT_S="$2"; shift 2 ;;
    --sample-s)  [ $# -ge 2 ] || usage; SAMPLE_S="$2"; shift 2 ;;
    --log-s)     [ $# -ge 2 ] || usage; LOG_S="$2"; shift 2 ;;
    --mutant)    [ $# -ge 2 ] || usage; MUTANT="$2"; shift 2 ;;
    --bin)       [ $# -ge 2 ] || usage; BIN="$2"; shift 2 ;;
    --dry-run)   DRY_RUN=1; shift ;;
    -h|--help)   usage ;;
    *)           echo "soak.sh: unknown option: $1" >&2; usage ;;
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

CMD=("$BIN" --dir "$DIR" --soak "$HOURS" --soak-nodes "$NODES" --rate "$RATE")
if [ -n "$SECONDS_OPT" ]; then
    CMD+=(--soak-seconds "$SECONDS_OPT")
fi
if [ -n "$FAULT_S" ]; then
    CMD+=(--soak-fault-s "$FAULT_S")
fi
if [ -n "$SAMPLE_S" ]; then
    CMD+=(--soak-sample-s "$SAMPLE_S")
fi
if [ -n "$LOG_S" ]; then
    CMD+=(--soak-log-s "$LOG_S")
fi
if [ -n "$MUTANT" ]; then
    CMD+=(--soak-mutant "$MUTANT")
fi

if [ "$DRY_RUN" -eq 1 ]; then
    echo "soak.sh: preflight ok (avail_kb=$avail_kb, need_kb=$need_kb, ulimit_n=$cur_fds, need_fds=$need_fds, avail_ram_mb=${avail_ram_mb:-unknown})"
    echo "soak.sh: dry-run command: ${CMD[*]}"
    exit 0
fi

mkdir -p "$DIR" || exit 2
LOG_FILE="$DIR/soak.log"
SUMMARY_FILE="$DIR/summary.txt"
CHILD_PID=""
SIGNALLED=""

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
        if [ -f "$DIR/resources.csv" ]; then
            echo "RESOURCES_CSV: $DIR/resources.csv"
        fi
        echo "LOG: $LOG_FILE"
    } >"$SUMMARY_FILE"
}

cleanup() {
    local sig="${1:-EXIT}"
    if [ -n "$CHILD_PID" ]; then
        if [ "$sig" = "INT" ] || [ "$sig" = "TERM" ]; then
            SIGNALLED="$sig"
        fi
        safe_signal_pid TERM "$CHILD_PID" || true
        local i=0
        while safe_signal_pid 0 "$CHILD_PID" && [ "$i" -lt 20 ]; do
            sleep 0.2
            i=$((i + 1))
        done
        if safe_signal_pid 0 "$CHILD_PID"; then
            safe_signal_pid KILL "$CHILD_PID" || true
        fi
        wait "$CHILD_PID" 2>/dev/null || true
        CHILD_PID=""
        if [ -n "$SIGNALLED" ]; then
            local sig_rc=130
            [ "$SIGNALLED" = "TERM" ] && sig_rc=143
            write_summary "FAIL" "interrupted by signal $SIGNALLED" "$sig_rc"
            exit "$sig_rc"
        fi
    fi
}

trap 'cleanup INT' INT
trap 'cleanup TERM' TERM
trap 'cleanup EXIT' EXIT

(cd "$REPO_ROOT" && exec "${CMD[@]}") >"$LOG_FILE" 2>&1 &
CHILD_PID=$!
wait "$CHILD_PID"
RC=$?
CHILD_PID=""

cat "$LOG_FILE"
if [ "$RC" -eq 0 ]; then
    write_summary "PASS" "" 0
else
    first_fail=$(grep -E 'FAIL:|HARNESS ERROR|refused:' "$LOG_FILE" | head -n 1 || true)
    if [ -z "$first_fail" ]; then
        first_fail=$(tail -n 1 "$LOG_FILE" || true)
    fi
    write_summary "FAIL" "${first_fail:-exit code $RC}" "$RC"
fi
exit "$RC"

#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# v0.11.0 P6 release gate runner and single-commit manifest tracker.
#
# Usage:
#   tools/release-gates.sh COMMIT [options]
#
# Options:
#   --dir DIR            Manifest, logs, and scratch directory (without it: manifest and logs in
#                        <repo>/build-release/gates-<commit>, run scratch under a short /var/tmp path, because
#                        the outagefs control sockets need paths below 108 bytes)
#   --status             Show passed/failed/remaining counts for COMMIT
#   --resume             Run only missing runs and harness errors (exit 2, at most 3 attempts) with seed =
#                        max_seed + 1. A jepsen or soak run that exited 1 (a violation, or a failed coverage
#                        check) is never run again: it stays failed for this commit, --status names its first
#                        seed and log
#   --waive RUN_ID:SEED REASON
#                        Record that attempt SEED of RUN_ID (exit 1) is understood and not a wrong answer of
#                        tsdb (a coverage check of the run itself); it is then run again and must pass. The
#                        reason is stored in the manifest and printed by --status
#   --soak               Run the 72-hour soak (tests/cluster/soak.sh)
#   --dry-run            Print planned runs and gates without executing
#   --no-archive         Use the current working tree instead of git archive COMMIT
#   --suite-gates        Include docs/release.md suite gates (test, upgrade-test,
#                        runbook-test, alert-test, check-release-ops.sh)
#   --no-suite-gates     Skip docs/release.md suite gates
#   --seconds N          Override duration per jepsen_cluster run
#   -h, --help           Show usage
#
# Environment:
#   RELEASE_SET          Comma/space-separated nemesis filter
#   RELEASE_GEOMS        Comma/space-separated geometry filter
#   RELEASE_WORKLOADS    Space-separated workload specs (e.g. "meta" or "meta,kv meta,classes")
#   SECONDS              Duration override per jepsen_cluster run (read via printenv)
#   JEPSEN_SECONDS       Alternative duration override per jepsen_cluster run
#   LANES                Concurrent jepsen_cluster lanes (default: 2)
#   URING_LANES          Max concurrent auto/io_uring lanes per machine (default: 1)
#   GATE_MACHINE         Machine label recorded in manifest (default: local)
#   NO_ARCHIVE           1 to use working tree instead of git archive COMMIT
#   RELEASE_BUILD_DIR    Archive build root (default: <repo>/build-release)
#   RELEASE_RUNS_ROOT    Run scratch root without --dir (default: /var/tmp/tsdb-rg-<uid>)
#   TSDBD, TSDB_CLI      Binaries to use instead of the build's: recorded in the manifest, and such a pass
#                        does not count (a stale binary must never pass for COMMIT)
#   SEED / JEPSEN_SEED   Base seed (default: 1)
#   BUILD_JOBS           Parallelism for make build (default: nproc or 4)
#
# A run counts as passed only when its exit code is 0, it ran at least the planned --seconds and used no
# TSDBD/TSDB_CLI override. A duration override (--seconds, SECONDS, JEPSEN_SECONDS) is not a release sign-off:
# --status says so, and a full (unfiltered) run with shortened runs exits 1.
#
# Manifest columns (tab-separated):
#   commit  tree  run_id  seed  args  machine  exit_code  wall_s  log_path
# (exit_code `waive` is a --waive row: args holds the reason)

# Read caller's SECONDS from the environment (never bash's auto-incrementing $SECONDS).
_RG_ENV_SECONDS=$(printenv SECONDS 2>/dev/null || true)

set -eu

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)

usage() {
    sed -n '3,53p' "$0" | sed 's/^# \{0,1\}//'
}

die() {
    echo "release-gates: FAIL: $*" >&2
    exit 1
}

if [ $# -lt 1 ]; then
    usage >&2
    exit 2
fi

case "$1" in
    -h|--help)
        usage
        exit 0
        ;;
    -*)
        echo "release-gates: first argument must be COMMIT" >&2
        usage >&2
        exit 2
        ;;
esac

COMMIT_ARG=$1
shift

GATE_DIR=""
MODE_STATUS=0
MODE_RESUME=0
MODE_SOAK=0
MODE_DRY_RUN=0
NO_ARCHIVE=${NO_ARCHIVE:-0}
SUITE_GATES=""
CLI_SECONDS=""
WAIVE_SPEC=""
WAIVE_REASON=""

while [ $# -gt 0 ]; do
    case "$1" in
        --dir)
            [ $# -ge 2 ] || { echo "release-gates: --dir requires a path" >&2; exit 2; }
            GATE_DIR=$2
            shift 2
            ;;
        --status)
            MODE_STATUS=1
            shift
            ;;
        --resume)
            MODE_RESUME=1
            shift
            ;;
        --soak)
            MODE_SOAK=1
            shift
            ;;
        --dry-run)
            MODE_DRY_RUN=1
            shift
            ;;
        --no-archive)
            NO_ARCHIVE=1
            shift
            ;;
        --waive)
            [ $# -ge 3 ] || { echo "release-gates: --waive requires RUN_ID:SEED and a reason" >&2; exit 2; }
            WAIVE_SPEC=$2
            WAIVE_REASON=$3
            shift 3
            ;;
        --suite-gates)
            SUITE_GATES=1
            shift
            ;;
        --no-suite-gates)
            SUITE_GATES=0
            shift
            ;;
        --seconds)
            [ $# -ge 2 ] || { echo "release-gates: --seconds requires a number" >&2; exit 2; }
            CLI_SECONDS=$2
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "release-gates: unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

LANES=${LANES:-2}
URING_LANES=${URING_LANES:-1}
GATE_MACHINE=${GATE_MACHINE:-local}
BASE_SEED=${JEPSEN_SEED:-${SEED:-1}}
BUILD_ROOT=${RELEASE_BUILD_DIR:-"$REPO_ROOT/build-release"}
RELEASE_SET=${RELEASE_SET:-}
RELEASE_GEOMS=${RELEASE_GEOMS:-}
RELEASE_WORKLOADS=${RELEASE_WORKLOADS:-}

case "$LANES" in
    ''|*[!0-9]*|0) die "LANES must be a positive integer (got '$LANES')" ;;
esac
case "$URING_LANES" in
    ''|*[!0-9]*) die "URING_LANES must be a non-negative integer (got '$URING_LANES')" ;;
esac
case "$BASE_SEED" in
    ''|*[!0-9]*|0) die "SEED must be a positive integer (got '$BASE_SEED')" ;;
esac

# Duration override priority: --seconds > JEPSEN_SECONDS > RELEASE_SECONDS > env SECONDS
RUN_SECONDS=""
if [ -n "$CLI_SECONDS" ]; then
    RUN_SECONDS=$CLI_SECONDS
elif [ -n "${JEPSEN_SECONDS:-}" ]; then
    RUN_SECONDS=$JEPSEN_SECONDS
elif [ -n "${RELEASE_SECONDS:-}" ]; then
    RUN_SECONDS=$RELEASE_SECONDS
elif [ -n "$_RG_ENV_SECONDS" ]; then
    RUN_SECONDS=$_RG_ENV_SECONDS
fi
if [ -n "$RUN_SECONDS" ]; then
    case "$RUN_SECONDS" in
        ''|*[!0-9]*|0) die "duration seconds must be a positive integer (got '$RUN_SECONDS')" ;;
    esac
fi

# Sanitize machine label for tab-separated manifest safety.
GATE_MACHINE=$(printf '%s' "$GATE_MACHINE" | tr '\t\r\n' '   ')

# Resolve commit SHA and tree hash.
FULL_COMMIT=$(git -C "$REPO_ROOT" rev-parse --verify "${COMMIT_ARG}^{commit}" 2>/dev/null) \
    || die "cannot resolve commit '$COMMIT_ARG'"
TREE_HASH=$(git -C "$REPO_ROOT" rev-parse "${FULL_COMMIT}^{tree}" 2>/dev/null) \
    || die "cannot resolve tree for commit '$FULL_COMMIT'"
SHORT_COMMIT=$(printf '%.12s' "$FULL_COMMIT")

# Enforce single-commit/clean-tree invariant under NO_ARCHIVE=1.
if [ "$NO_ARCHIVE" = "1" ]; then
    HEAD_COMMIT=$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null) \
        || die "cannot resolve working tree HEAD"
    if [ "$FULL_COMMIT" != "$HEAD_COMMIT" ]; then
        die "--no-archive / NO_ARCHIVE=1 requires COMMIT ($FULL_COMMIT) to match working tree HEAD ($HEAD_COMMIT)"
    fi
    # The binaries come from the working tree's build directory, never from a checked-out archive of COMMIT: a manifest
    # of this mode must not be taken for one of an archive run (--status and --resume refuse across the two).
    TREE_HASH="${TREE_HASH}-noarchive"
    if [ -n "$(git -C "$REPO_ROOT" status --porcelain 2>/dev/null)" ]; then
        TREE_HASH="${TREE_HASH}-dirty"
    fi
fi

short_hash() {
    printf '%s' "$1" | { sha1sum 2>/dev/null || shasum 2>/dev/null || cksum; } | cut -c1-10
}

GATE_DIR_GIVEN=1
if [ -z "$GATE_DIR" ]; then
    GATE_DIR_GIVEN=0
    # a --no-archive run (binaries of the working tree) has a directory of its own: an archive run refuses its manifest
    GATE_DIR="$REPO_ROOT/build-release/gates-$SHORT_COMMIT"
    [ "$NO_ARCHIVE" != "1" ] || GATE_DIR="$GATE_DIR-noarchive"
fi
case "$GATE_DIR" in
    /*) ;;
    *) GATE_DIR="$(pwd)/$GATE_DIR" ;;
esac
# no trailing slash: `[ -L link/ ]` is false, and the check below that refuses a symlink would pass one
strip_slashes() { local p=$1; while [ "${p%/}" != "$p" ] && [ "$p" != / ]; do p=${p%/}; done; printf '%s' "$p"; }
GATE_DIR=$(strip_slashes "$GATE_DIR")

META_FILE="$GATE_DIR/meta.env"
MANIFEST_FILE="$GATE_DIR/manifest.tsv"
LOGS_DIR="$GATE_DIR/logs"
# The run scratch holds the outagefs control sockets of every node (<runs>/<id>.seedN/run.XXXXXX/nN.octl), and a unix
# socket path stays below 108 bytes: a checkout under $HOME made every outagefs nemesis exit 2. Without --dir the
# scratch therefore lives under a short path of its own (per repository, commit and gate directory, so two checkouts of one commit
# never clean each other's runs); the manifest and the logs stay in the gate directory.
if [ "$GATE_DIR_GIVEN" = 1 ]; then
    RUNS_DIR="$GATE_DIR/runs"
    RUNS_PARENT=""
else
    RUNS_PARENT=$(strip_slashes "${RELEASE_RUNS_ROOT:-"/var/tmp/tsdb-rg-$(id -u)"}")
    # $GATE_DIR too: a --no-archive run beside an archive run of the same commit would clean the other's live runs
    RUNS_DIR="$RUNS_PARENT/$(short_hash "$REPO_ROOT $FULL_COMMIT $GATE_DIR")"
fi
MANIFEST_LOCK="$GATE_DIR/.manifest.lock"
PLAN_FILE=""
RSET_FILE=""
ARCHIVE_TMP_DIR=""

SLOT_PID=()
SLOT_IS_URING=()
SLOT_RUN_ID=()
i=0
while [ "$i" -lt "$LANES" ]; do
    SLOT_PID[$i]=""
    SLOT_IS_URING[$i]=0
    SLOT_RUN_ID[$i]=""
    i=$((i + 1))
done
SEQ_CHILD_PID=""

kill_pid_safe() {
    local sig=$1
    local pid=${2:-}
    case "$pid" in
        ''|*[!0-9]*|0*|1) return 0 ;;
    esac
    if kill -0 "$pid" 2>/dev/null; then
        kill "-$sig" "$pid" 2>/dev/null || true
    fi
}

stop_pid_bounded() {
    local pid=${1:-}
    case "$pid" in
        ''|*[!0-9]*|0*|1) return 0 ;;
    esac
    if kill -0 "$pid" 2>/dev/null; then
        kill_pid_safe TERM "$pid"
        local w=0
        while kill -0 "$pid" 2>/dev/null && [ "$w" -lt 20 ]; do
            sleep 0.1
            w=$((w + 1))
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill_pid_safe KILL "$pid"
        fi
    fi
    wait "$pid" 2>/dev/null || true
}

cleanup() {
    local rc=$?
    local s=0
    if [ -n "${SEQ_CHILD_PID:-}" ]; then
        stop_pid_bounded "$SEQ_CHILD_PID"
        SEQ_CHILD_PID=""
    fi
    while [ "$s" -lt "$LANES" ]; do
        local pid=${SLOT_PID[$s]:-}
        if [ -n "$pid" ]; then
            kill_pid_safe TERM "$pid"
        fi
        s=$((s + 1))
    done
    local waited=0
    s=0
    while [ "$s" -lt "$LANES" ]; do
        local pid=${SLOT_PID[$s]:-}
        if [ -n "$pid" ]; then
            while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt 30 ]; do
                sleep 0.1
                waited=$((waited + 1))
            done
            if kill -0 "$pid" 2>/dev/null; then
                kill_pid_safe KILL "$pid"
            fi
            wait "$pid" 2>/dev/null || true
        fi
        s=$((s + 1))
    done
    if [ -n "${ARCHIVE_TMP_DIR:-}" ] && [ -d "$ARCHIVE_TMP_DIR" ]; then
        rm -rf "$ARCHIVE_TMP_DIR"
    fi
    if [ -n "$PLAN_FILE" ] && [ -f "$PLAN_FILE" ]; then
        rm -f "$PLAN_FILE"
    fi
    if [ -n "$RSET_FILE" ] && [ -f "$RSET_FILE" ]; then
        rm -f "$RSET_FILE"
    fi
    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup EXIT

# Enforce single-commit manifest rule BEFORE reading/building anything else.
verify_gate_dir_commit() {
    if [ -f "$META_FILE" ]; then
        local m_commit="" m_tree=""
        m_commit=$(awk -F= '$1 == "COMMIT" { print $2; exit }' "$META_FILE")
        m_tree=$(awk -F= '$1 == "TREE" { print $2; exit }' "$META_FILE")
        if [ -z "$m_commit" ] || [ -z "$m_tree" ]; then
            die "metadata file $META_FILE is empty or malformed"
        fi
        if [ "$m_commit" != "$FULL_COMMIT" ]; then
            die "manifest directory $GATE_DIR belongs to commit $m_commit, refusing commit $FULL_COMMIT (single-commit rule)"
        fi
        if [ "$m_tree" != "$TREE_HASH" ]; then
            die "manifest directory $GATE_DIR belongs to tree $m_tree, refusing tree $TREE_HASH (single-commit rule)"
        fi
    fi
    if [ -f "$MANIFEST_FILE" ]; then
        local bad_line
        bad_line=$(awk -F'\t' -v c="$FULL_COMMIT" -v t="$TREE_HASH" '
            /^#/ || /^[[:space:]]*$/ { next }
            NF < 9 { print "malformed row at line " NR; exit }
            $1 != c || $2 != t { print $1 " (tree " $2 ")"; exit }
        ' "$MANIFEST_FILE")
        if [ -n "$bad_line" ]; then
            die "manifest $MANIFEST_FILE invalid for commit $FULL_COMMIT: $bad_line (single-commit rule)"
        fi
    fi
}

verify_gate_dir_commit

if [ -z "${BUILD_JOBS:-}" ]; then
    BUILD_JOBS=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)
fi

run_with_lock() {
    local lock_file=$1
    shift
    (
        if command -v flock >/dev/null 2>&1; then
            flock -x 9
        else
            python3 -I -c 'import fcntl; fcntl.flock(9, fcntl.LOCK_EX)'
        fi
        "$@"
    ) 9>"$lock_file"
}

safe_id_name() {
    printf '%s' "$1" | tr '/:=,+' '_____'
}

# Attempt SEED of RUN_ID ended with a non-zero code and a person has understood why (exit 1: a coverage check of the run
# itself, not a wrong answer of tsdb; exit 2 or another: the machine, repaired since): the row lets the run be run again,
# also after three harness errors. It stays in the manifest with its reason.
waive_attempt() {
    local rid=${WAIVE_SPEC%:*} seed=${WAIVE_SPEC##*:}
    case "$WAIVE_SPEC" in *:*) ;; *) die "--waive wants RUN_ID:SEED (got '$WAIVE_SPEC')" ;; esac
    case "$seed" in ''|*[!0-9]*) die "--waive: seed '$seed' is not a number" ;; esac
    [ -n "$(printf '%s' "$WAIVE_REASON" | tr -d '[:space:]')" ] || die "--waive needs a reason"
    [ -f "$MANIFEST_FILE" ] || die "--waive: no manifest in $GATE_DIR"
    [ ! -L "$MANIFEST_FILE" ] && [ ! -L "$MANIFEST_LOCK" ] || die "gate state file must not be a symlink"
    awk -F'\t' -v r="$rid" -v s="$seed" '$3 == r && $4 == s && $7 ~ /^[0-9]+$/ && $7 != 0 { f = 1 } END { exit !f }' "$MANIFEST_FILE" \
        || die "--waive: the manifest has no failed attempt (non-zero exit) $rid seed $seed"
    local reason
    reason=$(printf 'waive: %s' "$WAIVE_REASON" | tr '\t\r\n' '   ')
    local row
    row=$(printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s' \
        "$FULL_COMMIT" "$TREE_HASH" "$rid" "$seed" "$reason" "$GATE_MACHINE" waive 0 -)
    run_with_lock "$MANIFEST_LOCK" append_manifest_locked "$row"
    echo "release-gates: waived $rid seed $seed: $WAIVE_REASON"
}

append_manifest_locked() {
    local row="$1"
    printf '%s\n' "$row" >> "$MANIFEST_FILE"
}

if [ -n "$WAIVE_SPEC" ]; then
    waive_attempt
    exit 0
fi

extract_archive_locked() {
    local need=0
    if [ ! -f "$ARCHIVE_DIR/.tree" ] || [ "$(cat "$ARCHIVE_DIR/.tree" 2>/dev/null || true)" != "$TREE_HASH" ]; then
        need=1
    fi
    if [ ! -d "$SRC_DIR" ]; then
        need=1
    fi
    if [ "$need" -eq 1 ]; then
        mkdir -p "$ARCHIVE_DIR"
        ARCHIVE_TMP_DIR="$ARCHIVE_DIR/src.tmp.$$"
        rm -rf "$ARCHIVE_TMP_DIR"
        mkdir -p "$ARCHIVE_TMP_DIR"
        git -C "$REPO_ROOT" archive "$FULL_COMMIT" | tar -x -C "$ARCHIVE_TMP_DIR"
        rm -rf "$SRC_DIR"
        mv "$ARCHIVE_TMP_DIR" "$SRC_DIR"
        ARCHIVE_TMP_DIR=""
        printf '%s\n' "$TREE_HASH" > "$ARCHIVE_DIR/.tree.tmp.$$"
        mv "$ARCHIVE_DIR/.tree.tmp.$$" "$ARCHIVE_DIR/.tree"
    fi
}

# Always ask make: it does nothing for a current binary, and a binary left from another commit (a --no-archive run
# on a tree that moved on) is rebuilt, or its compile error stops the run, instead of passing for COMMIT.
build_bins_locked() {
    local targets=()
    local f
    for f in "$@"; do
        targets+=("$MAKE_B/$f")
    done
    echo "release-gates: make ${targets[*]} in $SRC_DIR"
    make -C "$SRC_DIR" -j"$BUILD_JOBS" B="$MAKE_B" "${targets[@]}" >/dev/null
}

# Prepare source tree & build artifacts (default: git archive COMMIT -> build-release/<full-commit>/).
if [ "$NO_ARCHIVE" = "1" ]; then
    SRC_DIR=$REPO_ROOT
    B_OPT=${B:-build}
    case "$B_OPT" in
        /*) BUILD_BIN_DIR=$B_OPT ;;
        *) BUILD_BIN_DIR="$REPO_ROOT/$B_OPT" ;;
    esac
    MAKE_B=$B_OPT
    BUILD_LOCK="$BUILD_BIN_DIR/.release-gates-build.lock"
else
    ARCHIVE_DIR="$BUILD_ROOT/$FULL_COMMIT"
    SRC_DIR="$ARCHIVE_DIR/src"
    BUILD_BIN_DIR="$SRC_DIR/build"
    MAKE_B=build
    mkdir -p "$BUILD_ROOT"
    ARCHIVE_LOCK="$BUILD_ROOT/.extract-$FULL_COMMIT.lock"
    run_with_lock "$ARCHIVE_LOCK" extract_archive_locked
    BUILD_LOCK="$ARCHIVE_LOCK"
fi

# What every run needs: the soak's workload and checker is jepsen_cluster too (soak.sh refuses without it), so a stale or
# missing one is made here for both.
_rg_bins=(tsdbd tsdb jepsen_cluster libcrashfs.so liboutagefs.so)
if [ -f "$SRC_DIR/tests/jepsen/clockjump.c" ]; then
    _rg_bins+=(libclockjump.so)
fi
if [ "$MODE_SOAK" -eq 0 ]; then
    mkdir -p "$(dirname "$BUILD_LOCK")"
    if [ "$MODE_STATUS" -eq 1 ]; then
        # --status may run beside a running matrix and only needs jepsen_cluster for the plan: it never rebuilds a binary
        # that exists (a lane may be running it); make is asked only where runs start
        [ -x "$BUILD_BIN_DIR/jepsen_cluster" ] || run_with_lock "$BUILD_LOCK" build_bins_locked jepsen_cluster
    else
        run_with_lock "$BUILD_LOCK" build_bins_locked "${_rg_bins[@]}"
    fi
fi

# A binary named in the environment is recorded with every attempt (args column) and such an attempt does not count.
OVERRIDE_NOTE=""
[ -z "${TSDBD:-}" ] || OVERRIDE_NOTE="env:TSDBD=$TSDBD"
[ -z "${TSDB_CLI:-}" ] || OVERRIDE_NOTE="${OVERRIDE_NOTE:+$OVERRIDE_NOTE }env:TSDB_CLI=$TSDB_CLI"
TSDBD_BIN=${TSDBD:-"$BUILD_BIN_DIR/tsdbd"}
TSDB_CLI_BIN=${TSDB_CLI:-"$BUILD_BIN_DIR/tsdb"}
JEPSEN_BIN="$BUILD_BIN_DIR/jepsen_cluster"
CRASHFS_SO="$BUILD_BIN_DIR/libcrashfs.so"
OUTAGEFS_SO="$BUILD_BIN_DIR/liboutagefs.so"
CLOCKJUMP_SO="$BUILD_BIN_DIR/libclockjump.so"

# Decide if this is a full run (no subset filters and not --soak).
IS_SUBSET=0
if [ -n "$RELEASE_SET" ] || [ -n "$RELEASE_GEOMS" ] || [ -n "$RELEASE_WORKLOADS" ]; then
    IS_SUBSET=1
fi
if [ -z "$SUITE_GATES" ]; then
    if [ "$MODE_SOAK" -eq 0 ] && [ "$IS_SUBSET" -eq 0 ]; then
        SUITE_GATES=1
    else
        SUITE_GATES=0
    fi
fi

# Verify suite gate make targets exist (fail explicitly, never skip silently).
check_suite_gate_targets() {
    local db t
    db=$(MAKEFLAGS= make -C "$SRC_DIR" -qp 2>/dev/null || true)
    for t in test upgrade-test runbook-test alert-test; do
        if ! printf '%s\n' "$db" | grep -q "^${t}:"; then
            die "required release gate make target '$t' is missing in $SRC_DIR/Makefile"
        fi
    done
    if [ ! -f "$SRC_DIR/tools/check-release-ops.sh" ]; then
        die "required release gate script $SRC_DIR/tools/check-release-ops.sh is missing"
    fi
}

PLAN_FILE=$(mktemp "${TMPDIR:-/tmp}/tsdb-rg-plan.XXXXXX")

if [ "$MODE_SOAK" -eq 1 ]; then
    SOAK_SCRIPT="$SRC_DIR/tests/cluster/soak.sh"
    if [ ! -f "$SOAK_SCRIPT" ]; then
        die "soak runner $SOAK_SCRIPT is not yet built (P6 / E45)"
    fi
    if [ "$MODE_DRY_RUN" -eq 0 ] && [ "$MODE_STATUS" -eq 0 ]; then
        mkdir -p "$(dirname "$BUILD_LOCK")"
        run_with_lock "$BUILD_LOCK" build_bins_locked "${_rg_bins[@]}"
    fi
    printf 'soak:72h\tsoak\tbash %s\tsoak\tall\tall\t259200\tbuilt\t0\n' "$SOAK_SCRIPT" > "$PLAN_FILE"
else
    # Always verify built release-set entries are intact.
    if ! built_err=$("$JEPSEN_BIN" --release-set --check-built 2>&1 >/dev/null); then
        echo "$built_err" >&2
        die "jepsen_cluster --release-set --check-built failed"
    fi

    # On full release run (when executing or dry-running without subset filters), --release-set --check must pass.
    if [ "$IS_SUBSET" -eq 0 ] && [ "$MODE_STATUS" -eq 0 ]; then
        if ! full_err=$("$JEPSEN_BIN" --release-set --check 2>&1 >/dev/null); then
            echo "$full_err" >&2
            die "release matrix is incomplete (jepsen_cluster --release-set --check failed)"
        fi
    fi

    if [ "$SUITE_GATES" = "1" ] && [ "$MODE_STATUS" -eq 0 ]; then
        check_suite_gate_targets
    fi

    if [ "$SUITE_GATES" = "1" ]; then
        UPG_CMD="make upgrade-test"
        [ "$NO_ARCHIVE" != "1" ] && UPG_CMD="make UPGRADE_ARCHIVE=0 upgrade-test"
        {
            printf 'gate:check-release-ops\tgate\ttools/check-release-ops.sh --root %s\tgate\tall\tall\t0\tbuilt\t0\n' "$SRC_DIR"
            printf 'gate:make-test\tgate\tmake test\tgate\tall\tall\t0\tbuilt\t0\n'
            printf 'gate:make-upgrade-test\tgate\t%s\tgate\tall\tall\t0\tbuilt\t0\n' "$UPG_CMD"
            printf 'gate:make-runbook-test\tgate\tmake runbook-test\tgate\tall\tall\t0\tbuilt\t0\n'
            printf 'gate:make-alert-test\tgate\tmake alert-test\tgate\tall\tall\t0\tbuilt\t0\n'
        } >> "$PLAN_FILE"
    fi

    # Expand jepsen_cluster --release-set into concrete runs.
    RSET_FILE=$(mktemp "${TMPDIR:-/tmp}/tsdb-rg-rset.XXXXXX")
    "$JEPSEN_BIN" --release-set > "$RSET_FILE"
    if ! python3 -I - "$RSET_FILE" "$RELEASE_SET" "$RELEASE_GEOMS" "$RELEASE_WORKLOADS" "${RUN_SECONDS:-}" "$IS_SUBSET" "$MODE_STATUS" >> "$PLAN_FILE" <<'PY'
import re
import sys

rset_path, rel_set_raw, rel_geoms_raw, rel_wl_raw, sec_override, is_subset_str, mode_status_str = sys.argv[1:8]
is_subset = is_subset_str == "1"
mode_status = mode_status_str == "1"

def split_list(raw):
    if not raw.strip():
        return []
    return [t for t in re.split(r"[\s,]+", raw.strip()) if t]

want_nems = split_list(rel_set_raw)
want_geoms = split_list(rel_geoms_raw)

def parse_workloads_filter(raw):
    if not raw.strip():
        return []
    out = []
    for tok in raw.strip().split():
        parts = [p for p in tok.split(",") if p]
        rep_kinds = [p for p in parts if p in ("kv-local", "kv", "kv-via", "classes")]
        if ("kv-local" in parts and any(p in parts for p in ("kv", "kv-via", "classes"))) or len(rep_kinds) > 1:
            for p in parts:
                out.append([p])
        else:
            out.append(parts)
    return out

want_wl_specs = parse_workloads_filter(rel_wl_raw)

R9_NEMS = {"out", "back", "two", "mfail", "m1", "slowloss", "hold", "stripeset", "full"}
R13_NEMS = {"hddeio", "nvmestuck", "diskback", "nvmefill"}
CRASHFS_NEMS = {"power"}
OUTAGEFS_NEMS = {"slow", "slowloss", "hddeio", "nvmestuck", "diskback"}
CLOCKJUMP_NEMS = {"clockjump"}

CONVERT_SPECS = {
    "replicas=3": "replicas=3:4+2",
    "4+2": "4+2:4+3",
    "8+2": "8+2:8+3",
    "8+4": "8+4:8+2",
    "16+4": "16+4:16+2",
}

def expand_row_workloads(wl_col, geom):
    tokens = [w for w in wl_col.split(",") if w]
    has_meta = "meta" in tokens
    data = [w for w in tokens if w != "meta"]
    if not want_wl_specs:
        if not data and has_meta:
            return ["meta"]
        res = []
        for w in data:
            if w == "users" and geom != "replicas=3":
                # EC geometries require a replicated volume workload (want_rep) alongside users.
                res.append("meta,kv,users" if has_meta else "kv,users")
            else:
                res.append(f"meta,{w}" if has_meta else w)
        return res
    res = []
    for spec in want_wl_specs:
        if not all(p in tokens for p in spec):
            continue
        if geom != "replicas=3" and "users" in spec and not any(p in spec for p in ("kv", "kv-via", "classes")):
            spec = spec + ["kv"]
        w_str = ",".join(spec)
        if w_str not in res:
            res.append(w_str)
    return res

def build_args(nem, geom, wl, sec, variant=""):
    args = []
    if nem == "convert":
        conv = CONVERT_SPECS[geom]
        args.extend(["--convert", conv, "--nemesis", "kill", "--workload", wl, "--seconds", str(sec)])
        return args

    if nem in R9_NEMS:
        g_flag = "r3" if geom == "replicas=3" else geom
        args.extend(["--geometry", g_flag])
    elif geom == "replicas=3":
        args.extend(["--nodes", "5"])
    else:
        args.extend(["--ec", geom])

    if nem in R13_NEMS or (nem == "diskloss" and geom == "replicas=3"):
        args.extend(["--disks", "nvme,nvme,hdd,hdd"])

    # backup also runs with kill, pause and partition: a failover during a volume copy (nem_backup), which `backup`
    # alone never has. That is a run of its own (variant "faults") beside the plain one, whose floor is two complete
    # incremental backups (a faulted backup may abort)
    nem_arg = "backup,kill,pause,partition" if variant == "faults" else nem
    args.extend(["--nemesis", nem_arg, "--workload", wl, "--seconds", str(sec)])
    if nem in CRASHFS_NEMS:
        args.append("@CRASHFS@")
    if nem in OUTAGEFS_NEMS or (nem == "diskloss" and geom == "replicas=3"):
        args.append("@OUTAGEFS@")
    if nem in CLOCKJUMP_NEMS:
        args.append("@CLOCKJUMP@")
    if nem == "rdma-qperr":
        # forced QP errors on live verbs links: a host with no RDMA device fails the run ("saw 0 RDMA links"), never skips it
        args.extend(["--peer-rdma", "on", "--peer-rdma-pool-mb", "64"])
    return args

with open(rset_path, "r", encoding="utf-8") as rfh:
    rows = [ln.rstrip("\n") for ln in rfh if ln.strip()]
emitted = 0
missing_selected = []

for ln in rows:
    parts = ln.split("\t")
    if len(parts) != 6:
        sys.stderr.write(f"release-gates: unexpected --release-set line: {ln!r}\n")
        sys.exit(2)
    nem, geoms_col, wl_col, sec_col, step, status = parts
    if want_nems and nem not in want_nems:
        continue
    row_geoms = [g for g in geoms_col.split(",") if g]
    for geom in row_geoms:
        if want_geoms and geom not in want_geoms:
            continue
        wls = expand_row_workloads(wl_col, geom)
        if not wls:
            continue
        if status != "built":
            missing_selected.append((nem, geom, step, status))
            continue
        sec = int(sec_override) if sec_override else int(sec_col)
        for wl in wls:
            for variant in ("", "faults") if nem == "backup" else ("",):
                run_id = f"jc:{nem}:{geom}:{wl}" if not variant else f"jc:{nem}-{variant}:{geom}:{wl}"
                args = build_args(nem, geom, wl, sec, variant)
                args_str = " ".join(args)
                print(f"{run_id}\tjepsen\t{args_str}\t{nem}\t{geom}\t{wl}\t{sec}\t{status}\t{int(sec_col)}")
                emitted += 1

if missing_selected and not mode_status:
    for nem, geom, step, status in missing_selected:
        sys.stderr.write(f"release-gates: FAIL: selected release-set entry {nem} ({geom}, step {step}) is {status}\n")
    sys.exit(1)

if is_subset and emitted == 0:
    sys.stderr.write(
        f"release-gates: FAIL: filters RELEASE_SET={rel_set_raw!r} RELEASE_GEOMS={rel_geoms_raw!r} "
        f"RELEASE_WORKLOADS={rel_wl_raw!r} matched 0 planned runs\n"
    )
    sys.exit(2)
PY
    then
        exit 1
    fi
fi

# Compute status summary and per-run seed/skip plan from manifest.tsv.
#
# What counts (a run is one plan entry; its attempts are the manifest rows of its run_id):
#   - A jepsen or soak attempt that exited 1 is a violation or a failed coverage check of the run: AGENTS.md says a
#     violation is never repeated. It stays a failure of the run for this commit however a later attempt ends, and the
#     run is never started again (VIOLATION), until a person waives that attempt (--waive).
#   - Exit 2 and every other non-zero code (a harness error, an interrupted lane) is run again with the next seed, at
#     most 3 attempts (GIVEUP: failed, not run again), as tests/jepsen/rerun.sh does.
#   - A pass needs exit 0, at least the planned --seconds (the run id has no duration, a short smoke run must not
#     satisfy the 300 s entry) and no TSDBD/TSDB_CLI override recorded in the args. Other exit-0 attempts say nothing.
summarize_manifest() {
    python3 -I - "$PLAN_FILE" "$MANIFEST_FILE" "$BASE_SEED" "$FULL_COMMIT" "$TREE_HASH" <<'PY'
import os
import re
import sys

plan_path, manifest_path, base_seed_str, full_commit, tree_hash = sys.argv[1:6]
base_seed = int(base_seed_str)
MAX_HARNESS_ATTEMPTS = 3

planned = []
with open(plan_path, "r", encoding="utf-8") as fh:
    for ln in fh:
        ln = ln.rstrip("\n")
        if not ln:
            continue
        cols = ln.split("\t")
        planned.append(cols)

attempts = {}   # run_id -> [dict(seed, rc, args, log, secs, override)]
waived = {}     # run_id -> {seed: reason}
if os.path.isfile(manifest_path):
    with open(manifest_path, "r", encoding="utf-8") as fh:
        for lno, ln in enumerate(fh, 1):
            if not ln.strip() or ln.startswith("#"):
                continue
            cols = ln.rstrip("\n").split("\t")
            if len(cols) < 9:
                sys.stderr.write(
                    f"release-gates: FAIL: malformed manifest line {lno} in {manifest_path}: expected 9 fields, got {len(cols)}\n"
                )
                sys.exit(1)
            c, t, rid, seed_s, args, _mach, rc_s, _wall, logp = cols[:9]
            if c != full_commit or t != tree_hash:
                sys.stderr.write(
                    f"release-gates: FAIL: manifest entry for {rid} has commit {c} / tree {t} "
                    f"(expected {full_commit} / {tree_hash})\n"
                )
                sys.exit(1)
            try:
                seed_v = int(seed_s)
                rc_v = 0 if rc_s == "waive" else int(rc_s)
            except ValueError as exc:
                sys.stderr.write(f"release-gates: FAIL: invalid integer in manifest line {lno}: {exc}\n")
                sys.exit(1)
            if rc_s == "waive":
                waived.setdefault(rid, {})[seed_v] = re.sub(r"^waive: ?", "", args)
                continue
            m = re.search(r"--seconds (\d+)", args)
            attempts.setdefault(rid, []).append({
                "seed": seed_v, "rc": rc_v, "args": args, "log": logp,
                "secs": int(m.group(1)) if m else None,
                "override": "env:TSDBD=" in args or "env:TSDB_CLI=" in args,
            })

passed = failed = remaining = 0
short_runs = 0
ignored = 0     # exit-0 attempts that do not count (too short, or with a binary override)
earlier = 0     # failed attempts of runs that passed since
failed_details = []
items = []
for cols in planned:
    rid, kind = cols[0], cols[1]
    strict = kind in ("jepsen", "soak")
    planned_sec = int(cols[6]) if kind == "jepsen" else 0
    rel_sec = int(cols[8]) if kind == "jepsen" and len(cols) > 8 else planned_sec
    if planned_sec < rel_sec:
        short_runs += 1
    att = attempts.get(rid, [])
    wv = waived.get(rid, {})

    def valid_pass(a):
        if a["rc"] != 0 or a["override"]:
            return False
        return kind != "jepsen" or (a["secs"] is not None and a["secs"] >= planned_sec)

    # exit-0 attempts that are no pass (short or overridden) are no evidence either way
    eff = [a for a in att if a["rc"] != 0 or valid_pass(a)]
    ignored += len(att) - len(eff)
    bad = [a for a in att if strict and a["rc"] == 1 and a["seed"] not in wv]
    max_seed = max((a["seed"] for a in att), default=base_seed - 1)
    if bad:
        state, action, note = "failed", "VIOLATION", "exit 1: not run again, waive it or fix and start a new commit"
        first = bad[0]
        failed_details.append((rid, first["seed"], first["rc"], first["log"], note))
        failed += 1
    elif eff and valid_pass(eff[-1]):
        passed += 1
        action = "SKIP"
        earlier += sum(1 for a in eff if a["rc"] != 0)
    elif eff:
        last = eff[-1]
        nfail = sum(1 for a in eff if a["rc"] != 0 and a["seed"] not in wv)
        failed += 1
        if strict and nfail >= MAX_HARNESS_ATTEMPTS:
            action = "GIVEUP"
            note = f"failed {nfail} attempts, not run again"
        else:
            action = "RERUN"
            note = f"exit {last['rc']}"
        failed_details.append((rid, last["seed"], last["rc"], last["log"], note))
    else:
        remaining += 1
        action = "RERUN" if att else "RUN"
    next_seed = max_seed + 1 if att else base_seed
    items.append("ITEM\t" + action + "\t" + str(next_seed) + "\t" + "\t".join(cols))

# An exit 1 of a jepsen or soak run that is no entry of this plan (recorded under a subset filter, whose run ids differ from
# the full matrix's, or by --soak when this is the matrix and the other way round) is as much a failure of this commit:
# the manifest is the commit's, not the plan's.
planned_ids = {c[0] for c in planned}
for rid in sorted(attempts):
    if rid in planned_ids or not rid.startswith(("jc:", "soak:")):
        continue
    wv = waived.get(rid, {})
    bad = [a for a in attempts[rid] if a["rc"] == 1 and a["seed"] not in wv]
    if bad:
        failed += 1
        failed_details.append((rid, bad[0]["seed"], 1, bad[0]["log"],
                               "exit 1 under another plan (a subset filter or --soak): waive it or fix and start a new commit"))

print(f"SUMMARY\t{passed}\t{failed}\t{remaining}\t{len(planned)}")
print(f"SHORT\t{short_runs}")
print(f"IGNORED\t{ignored}")
print(f"EARLIER\t{earlier}")
for rid, lseed, lrc, llog, note in failed_details:
    print(f"FAILED_ITEM\t{rid}\t{lseed}\t{lrc}\t{llog}\t{note}")
for rid in sorted(waived):
    for seed_v in sorted(waived[rid]):
        print(f"WAIVER\t{rid}\t{seed_v}\t{waived[rid][seed_v]}")
for it in items:
    print(it)
PY
}

SUMMARY_OUT=$(summarize_manifest) || exit 1
PASSED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $2; exit }')
FAILED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $3; exit }')
REMAINING_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $4; exit }')
TOTAL_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $5; exit }')
SHORT_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SHORT" { print $2; exit }')
IGNORED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "IGNORED" { print $2; exit }')
EARLIER_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "EARLIER" { print $2; exit }')

print_status_line() {
    echo "release-gates: status for $FULL_COMMIT (tree $TREE_HASH): $PASSED_CNT passed, $FAILED_CNT failed, $REMAINING_CNT remaining (total $TOTAL_CNT)"
    printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "FAILED_ITEM" {
        printf "  failed: %s (seed %s, exit %s, log %s): %s\n", $2, $3, $4, $5, $6
    }'
    printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "WAIVER" {
        printf "  waived: %s seed %s: %s\n", $2, $3, $4
    }'
    if [ "${EARLIER_CNT:-0}" -gt 0 ]; then
        echo "  note: $EARLIER_CNT earlier failed attempt(s) of runs that passed since are in the manifest"
    fi
    if [ "${IGNORED_CNT:-0}" -gt 0 ]; then
        echo "  note: $IGNORED_CNT exit-0 attempt(s) not counted (shorter than planned, or with a TSDBD/TSDB_CLI override)"
    fi
    if [ "${SHORT_CNT:-0}" -gt 0 ]; then
        echo "  NOT A SIGN-OFF: $SHORT_CNT planned run(s) are shorter than the release set's (--seconds/SECONDS/JEPSEN_SECONDS)"
    fi
}

# jepsen_cluster dies with exit 2 when an outagefs control socket path does not fit sun_path (108 bytes with the NUL):
# the longest planned one, with a 2-digit node number, must fit, so a long --dir fails now and not 20 runs in.
SOCK_MAX=107
SOCK_LONGEST=0
while IFS=$'\t' read -r _tag _action _seed _rid _kind _args _rest; do
    case "$_args" in *@OUTAGEFS@*) ;; *) continue ;; esac
    _sock="$RUNS_DIR/$(safe_id_name "$_rid").seed${_seed}/run.XXXXXX/n21.octl"
    [ "${#_sock}" -le "$SOCK_LONGEST" ] || SOCK_LONGEST=${#_sock}
done < <(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "ITEM"')
if [ "$MODE_STATUS" -eq 0 ] && [ "$SOCK_LONGEST" -gt "$SOCK_MAX" ]; then
    die "the outagefs control sockets would be up to $SOCK_LONGEST bytes long under $RUNS_DIR (limit $SOCK_MAX): use a shorter --dir"
fi

if [ "$MODE_STATUS" -eq 1 ]; then
    print_status_line
    if [ "$FAILED_CNT" -gt 0 ]; then
        exit 1
    fi
    exit 0
fi

if [ "$MODE_DRY_RUN" -eq 1 ]; then
    echo "release-gates: dry-run for $FULL_COMMIT (tree $TREE_HASH)"
    echo "  src:      $SRC_DIR"
    echo "  gate dir: $GATE_DIR"
    echo "  runs dir: $RUNS_DIR"
    echo "  longest outagefs socket path: $SOCK_LONGEST (limit $SOCK_MAX)"
    echo "  machine:  $GATE_MACHINE (lanes=$LANES, uring_lanes=$URING_LANES)"
    printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "ITEM" {
        printf "  %-5s %-36s seed=%s  %s\n", $2, $4, $3, $6
    }'
    exit 0
fi

# The release set holds runs on live verbs links (rdma-qperr: --peer-rdma on). A machine without an ACTIVE InfiniBand/RoCE port
# cannot run them: tsdbd refuses to start (a harness error, three of which lock the run) or the run sees "0 RDMA links" (exit 1,
# a VIOLATION that is never rerun). Refuse before anything is started, with the reason (exit 2), instead of burning the run.
# GATE_RDMA_STATE_GLOB is the test hook for the sysfs path.
if printf '%s\n' "$SUMMARY_OUT" | grep -q 'rdma-qperr'; then
    rdma_ok=0
    for p in ${GATE_RDMA_STATE_GLOB:-/sys/class/infiniband/*/ports/*/state}; do
        [ -e "$p" ] && grep -q ACTIVE "$p" 2> /dev/null && rdma_ok=1
    done
    [ "$rdma_ok" -eq 1 ] || { echo "release-gates: FAIL: the release set holds rdma-qperr runs (--peer-rdma on), which need a host with an ACTIVE InfiniBand/RoCE port (a Soft-RoCE rxe device counts: tools/setup-rxe.sh); $(hostname) has none: run the gate on such a host (docs/release.md, RDMA)" >&2; exit 2; }
fi

# Initialize gate directory securely (private mode 0700, refuse symlinks or foreign ownership) and bind commit metadata.
my_uid=$(id -u)
check_gate_dirs() { # checks those that exist; with "all" each must
    local _gd _gd_uid
    for _gd in "$GATE_DIR" "$LOGS_DIR" ${RUNS_PARENT:+"$RUNS_PARENT"} "$RUNS_DIR"; do
        [ "${1:-}" = all ] || [ -e "$_gd" ] || [ -L "$_gd" ] || continue
        [ -d "$_gd" ] && [ ! -L "$_gd" ] || die "gate directory $_gd must be a real directory (not a symlink)"
        _gd_uid=$(stat -c %u "$_gd" 2>/dev/null || stat -f %u "$_gd" 2>/dev/null || echo "")
        [ "$_gd_uid" = "$my_uid" ] || die "gate directory $_gd is owned by uid '${_gd_uid}', expected uid $my_uid"
    done
}
check_gate_dirs # before anything is made in one of them
(
    umask 077
    mkdir -p "$GATE_DIR" "$LOGS_DIR" "$RUNS_DIR"
)
check_gate_dirs all
for _gf in "$META_FILE" "$MANIFEST_FILE" "$MANIFEST_LOCK"; do
    [ ! -L "$_gf" ] || die "gate state file $_gf must not be a symlink"
done
if [ ! -f "$META_FILE" ]; then
    tmp_meta="$META_FILE.tmp.$$"
    {
        printf 'COMMIT=%s\n' "$FULL_COMMIT"
        printf 'TREE=%s\n' "$TREE_HASH"
    } > "$tmp_meta"
    mv "$tmp_meta" "$META_FILE"
fi
if [ ! -f "$MANIFEST_FILE" ]; then
    printf '# commit\ttree\trun_id\tseed\targs\tmachine\texit_code\twall_s\tlog_path\n' > "$MANIFEST_FILE"
fi

append_manifest() {
    local run_id=$1
    local seed=$2
    local args_disp=$3
    local rc=$4
    local wall_s=$5
    local log_path=$6
    local safe_args
    safe_args=$(printf '%s' "$args_disp" | tr '\t\r\n' '   ')
    local row
    row=$(printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s' \
        "$FULL_COMMIT" "$TREE_HASH" "$run_id" "$seed" "$safe_args" "$GATE_MACHINE" "$rc" "$wall_s" "$log_path")
    run_with_lock "$MANIFEST_LOCK" append_manifest_locked "$row"
}

# A VIOLATION or GIVEUP run is never started, resumed or not.
EXEC_LIST=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' -v resume="$MODE_RESUME" '
    $1 == "ITEM" {
        action = $2
        if (action == "VIOLATION" || action == "GIVEUP") next
        if (resume == 1 && action == "SKIP") next
        print $0
    }
')

while IFS=$'\t' read -r _tag action _seed rid _rest; do
    case "$action" in
        VIOLATION) echo "release-gates: not running again: $rid (an attempt exited 1; --status names it, --waive clears a coverage failure)" >&2 ;;
        GIVEUP) echo "release-gates: not running again: $rid (3 failed attempts; after repairing the cause: --waive $rid:SEED \"why\")" >&2 ;;
    esac
done < <(printf '%s\n' "$SUMMARY_OUT")

if [ "$MODE_RESUME" -eq 1 ]; then
    while IFS=$'\t' read -r _tag action _seed rid _rest; do
        [ "$action" = "SKIP" ] || continue
        echo "release-gates: skip (already passed): $rid"
    done < <(printf '%s\n' "$SUMMARY_OUT")
fi

# A suite gate's make, for a background job (it execs). The targets take the server, the CLI and the length of their jepsen
# runs from the environment, and the manifest records a suite gate as a pass of the commit without any of them: they run
# on the binaries they build and at their own length, whatever this runner was given for its jepsen runs.
suite_make() { # TARGET [MAKE_ARGS...]
    local v
    for v in $(compgen -e); do
        case "$v" in
            JEPSEN_DIR|JEPSEN_CLUSTER_DIR) ;; # where they write
            TSDBD|TSDBD_L2|TSDB_CLI|SECONDS|RELEASE_SECONDS|JEPSEN_*|ORACLE_*) unset "$v" ;;
        esac
    done
    exec make -C "$SRC_DIR" B="$MAKE_B" "$@"
}

# Run suite gates and soak sequentially first; queue jepsen runs in parallel lanes.
SUITE_FAILED=0
LANE_FAILED=0
JEPSEN_QUEUE=()

while IFS=$'\t' read -r _tag action run_seed run_id kind args_disp nem geom wl sec status rel_sec; do
    [ -n "${run_id:-}" ] || continue
    safe_id=$(safe_id_name "$run_id")
    log_path="$LOGS_DIR/${safe_id}.seed${run_seed}.log"

    if [ "$kind" = "gate" ]; then
        echo "release-gates: running $run_id ($args_disp)"
        t0=$(date +%s)
        rc=0
        case "$run_id" in
            gate:check-release-ops)
                bash "$SRC_DIR/tools/check-release-ops.sh" --root "$SRC_DIR" >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-test)
                suite_make test >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-upgrade-test)
                if [ "$NO_ARCHIVE" != "1" ]; then
                    # $SRC_DIR is already an exact git archive of $FULL_COMMIT: build the base from it directly.
                    suite_make UPGRADE_ARCHIVE=0 upgrade-test >"$log_path" 2>&1 &
                else
                    suite_make upgrade-test >"$log_path" 2>&1 &
                fi
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-runbook-test)
                suite_make runbook-test >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-alert-test)
                # the PromQL unit tests must run (promtool or the local Prometheus image): never a skipped pass
                REQUIRE_PROMETHEUS=1 suite_make alert-test >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            *)
                die "unknown suite gate: $run_id"
                ;;
        esac
        t1=$(date +%s)
        wall_s=$((t1 - t0))
        append_manifest "$run_id" "$run_seed" "$args_disp" "$rc" "$wall_s" "$log_path"
        if [ "$rc" -ne 0 ]; then
            echo "release-gates: FAIL: $run_id exited $rc (log $log_path)" >&2
            SUITE_FAILED=1
            break
        fi
        echo "release-gates: ok: $run_id (${wall_s}s)"
    elif [ "$kind" = "soak" ]; then
        echo "release-gates: running $run_id (seed $run_seed)"
        t0=$(date +%s)
        rc=0
        SOAK_DIR="$RUNS_DIR/${safe_id}.seed${run_seed}"
        mkdir -p "$SOAK_DIR"
        env B="$BUILD_BIN_DIR" TSDBD="$TSDBD_BIN" TSDB_CLI="$TSDB_CLI_BIN" \
            SOAK_DIR="$SOAK_DIR" SOAK_SEED="$run_seed" \
            bash "$SRC_DIR/tests/cluster/soak.sh" --dir "$SOAK_DIR" --bin "$JEPSEN_BIN" >"$log_path" 2>&1 &
        SEQ_CHILD_PID=$!
        wait "$SEQ_CHILD_PID" || rc=$?
        SEQ_CHILD_PID=""
        t1=$(date +%s)
        wall_s=$((t1 - t0))
        [ "$rc" -eq 0 ] && rm -rf "$SOAK_DIR"
        append_manifest "$run_id" "$run_seed" "$args_disp${OVERRIDE_NOTE:+ $OVERRIDE_NOTE}" "$rc" "$wall_s" "$log_path"
        if [ "$rc" -ne 0 ]; then
            echo "release-gates: FAIL: $run_id exited $rc (log $log_path)" >&2
            SUITE_FAILED=1
        else
            echo "release-gates: ok: $run_id (${wall_s}s)"
        fi
    elif [ "$kind" = "jepsen" ]; then
        JEPSEN_QUEUE+=("$run_id	$run_seed	$args_disp	$log_path	$safe_id")
    fi
done < <(printf '%s\n' "$EXEC_LIST")

run_jepsen_lane() {
    local run_id=$1
    local run_seed=$2
    local args_disp=$3
    local log_path=$4
    local safe_id=$5
    local io_mode=$6

    local run_scratch="$RUNS_DIR/${safe_id}.seed${run_seed}"
    rm -rf "$run_scratch"
    mkdir -p "$run_scratch"

    local cmd=("$JEPSEN_BIN" --dir "$run_scratch" --seed "$run_seed")
    local disp_args=""
    local tok
    for tok in $args_disp; do
        case "$tok" in
            @CRASHFS@)
                cmd+=(--crashfs "$CRASHFS_SO")
                disp_args="${disp_args:+$disp_args }--crashfs $CRASHFS_SO"
                ;;
            @OUTAGEFS@)
                cmd+=(--outagefs "$OUTAGEFS_SO")
                disp_args="${disp_args:+$disp_args }--outagefs $OUTAGEFS_SO"
                ;;
            @CLOCKJUMP@)
                cmd+=(--clockjump "$CLOCKJUMP_SO")
                disp_args="${disp_args:+$disp_args }--clockjump $CLOCKJUMP_SO"
                ;;
            *)
                cmd+=("$tok")
                disp_args="${disp_args:+$disp_args }$tok"
                ;;
        esac
    done

    local disp_with_io="$disp_args --seed $run_seed --io $io_mode${OVERRIDE_NOTE:+ $OVERRIDE_NOTE}"
    local jc_pid=""
    lane_term() {
        if [ -n "$jc_pid" ]; then
            stop_pid_bounded "$jc_pid"
            jc_pid=""
        fi
        exit 143
    }
    trap lane_term INT TERM

    local t0 t1 rc=0 wall_s
    t0=$(date +%s)
    cd "$SRC_DIR"
    env TSDBD="$TSDBD_BIN" TSDB_CLI="$TSDB_CLI_BIN" TSDBD_IO="$io_mode" \
        "${cmd[@]}" >"$log_path" 2>&1 &
    jc_pid=$!
    wait "$jc_pid" || rc=$?
    jc_pid=""
    trap - INT TERM
    t1=$(date +%s)
    wall_s=$((t1 - t0))

    if [ "$rc" -eq 0 ]; then
        rm -rf "$run_scratch"
    fi
    append_manifest "$run_id" "$run_seed" "$disp_with_io" "$rc" "$wall_s" "$log_path"
    if [ "$rc" -eq 0 ]; then
        echo "release-gates: ok: $run_id (seed=$run_seed io=$io_mode ${wall_s}s)"
    else
        echo "release-gates: FAIL: $run_id (seed=$run_seed io=$io_mode exit=$rc ${wall_s}s log=$log_path)" >&2
    fi
    return "$rc"
}

reap_finished_slots() {
    local s=0
    while [ "$s" -lt "$LANES" ]; do
        local pid=${SLOT_PID[$s]:-}
        if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
            local rc=0
            wait "$pid" || rc=$?
            [ "$rc" -ne 0 ] && LANE_FAILED=1
            SLOT_PID[$s]=""
            SLOT_IS_URING[$s]=0
            SLOT_RUN_ID[$s]=""
        fi
        s=$((s + 1))
    done
}

FREE_SLOT=""
acquire_free_slot() {
    FREE_SLOT=""
    while :; do
        reap_finished_slots
        local s=0
        while [ "$s" -lt "$LANES" ]; do
            if [ -z "${SLOT_PID[$s]:-}" ]; then
                FREE_SLOT=$s
                return 0
            fi
            s=$((s + 1))
        done
        sleep 0.1
    done
}

count_active_uring() {
    local s=0 cnt=0
    while [ "$s" -lt "$LANES" ]; do
        if [ -n "${SLOT_PID[$s]:-}" ] && [ "${SLOT_IS_URING[$s]:-0}" -eq 1 ]; then
            cnt=$((cnt + 1))
        fi
        s=$((s + 1))
    done
    echo "$cnt"
}

if [ "$SUITE_FAILED" -eq 0 ] && [ ${#JEPSEN_QUEUE[@]} -gt 0 ]; then
    for item in "${JEPSEN_QUEUE[@]}"; do
        IFS=$'\t' read -r run_id run_seed args_disp log_path safe_id <<< "$item"
        acquire_free_slot
        slot=$FREE_SLOT
        uring_now=$(count_active_uring)
        if [ -n "${TSDBD_IO:-}" ]; then
            io_mode=$TSDBD_IO
            if [ "$io_mode" = "epoll" ]; then
                SLOT_IS_URING[$slot]=0
            else
                SLOT_IS_URING[$slot]=1
            fi
        elif [ "$uring_now" -lt "$URING_LANES" ]; then
            io_mode=auto
            SLOT_IS_URING[$slot]=1
        else
            io_mode=epoll
            SLOT_IS_URING[$slot]=0
        fi
        echo "release-gates: start $run_id (seed=$run_seed io=$io_mode lane=$slot)"
        run_jepsen_lane "$run_id" "$run_seed" "$args_disp" "$log_path" "$safe_id" "$io_mode" &
        SLOT_PID[$slot]=$!
        SLOT_RUN_ID[$slot]=$run_id
    done

    # Wait for all remaining active lanes and propagate failures.
    s=0
    while [ "$s" -lt "$LANES" ]; do
        pid=${SLOT_PID[$s]:-}
        if [ -n "$pid" ]; then
            rc=0
            wait "$pid" || rc=$?
            [ "$rc" -ne 0 ] && LANE_FAILED=1
            SLOT_PID[$s]=""
            SLOT_IS_URING[$s]=0
            SLOT_RUN_ID[$s]=""
        fi
        s=$((s + 1))
    done
fi

# Recompute final status from manifest.
SUMMARY_OUT=$(summarize_manifest) || exit 1
PASSED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $2; exit }')
FAILED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $3; exit }')
REMAINING_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $4; exit }')
TOTAL_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $5; exit }')
SHORT_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SHORT" { print $2; exit }')
IGNORED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "IGNORED" { print $2; exit }')
EARLIER_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "EARLIER" { print $2; exit }')

print_status_line

if [ "$SUITE_FAILED" -ne 0 ] || [ "$LANE_FAILED" -ne 0 ] || [ "$FAILED_CNT" -gt 0 ] || [ "$REMAINING_CNT" -gt 0 ]; then
    exit 1
fi
# A full matrix at shortened durations is complete but no release sign-off; filtered runs are targeted checks.
if [ "$IS_SUBSET" -eq 0 ] && [ "${SHORT_CNT:-0}" -gt 0 ]; then
    echo "release-gates: FAIL: the full matrix ran with shortened durations, not a sign-off" >&2
    exit 1
fi
exit 0

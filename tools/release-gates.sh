#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# v0.11.0 P6 release gate runner and single-commit manifest tracker.
#
# Usage:
#   tools/release-gates.sh COMMIT [options]
#
# Options:
#   --dir DIR            Manifest, logs, and scratch directory
#   --status             Show passed/failed/remaining counts for COMMIT
#   --resume             Rerun only failed/missing runs with seed = max_seed + 1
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
#   SEED / JEPSEN_SEED   Base seed (default: 1)
#   BUILD_JOBS           Parallelism for make build (default: nproc or 4)
#
# Manifest columns (tab-separated):
#   commit  tree  run_id  seed  args  machine  exit_code  wall_s  log_path

# Read caller's SECONDS from the environment (never bash's auto-incrementing $SECONDS).
_RG_ENV_SECONDS=$(printenv SECONDS 2>/dev/null || true)

set -eu

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)

usage() {
    sed -n '3,36p' "$0" | sed 's/^# \{0,1\}//'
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
    if [ -n "$(git -C "$REPO_ROOT" status --porcelain 2>/dev/null)" ]; then
        TREE_HASH="${TREE_HASH}-dirty"
    fi
fi

if [ -z "$GATE_DIR" ]; then
    GATE_DIR="$REPO_ROOT/build-release/gates-$SHORT_COMMIT"
fi
case "$GATE_DIR" in
    /*) ;;
    *) GATE_DIR="$(pwd)/$GATE_DIR" ;;
esac

META_FILE="$GATE_DIR/meta.env"
MANIFEST_FILE="$GATE_DIR/manifest.tsv"
LOGS_DIR="$GATE_DIR/logs"
RUNS_DIR="$GATE_DIR/runs"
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

build_bins_locked() {
    local bins=("$@")
    local missing=()
    local f
    for f in "${bins[@]}"; do
        if [ ! -e "$BUILD_BIN_DIR/$f" ]; then
            missing+=("$MAKE_B/$f")
        fi
    done
    if [ ${#missing[@]} -gt 0 ]; then
        echo "release-gates: building ${missing[*]} in $SRC_DIR"
        make -C "$SRC_DIR" -j"$BUILD_JOBS" B="$MAKE_B" "${missing[@]}" >/dev/null
    fi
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

if [ "$MODE_SOAK" -eq 0 ]; then
    mkdir -p "$(dirname "$BUILD_LOCK")"
    _rg_bins=(tsdbd tsdb jepsen_cluster libcrashfs.so liboutagefs.so)
    if [ -f "$SRC_DIR/tests/jepsen/clockjump.c" ]; then
        _rg_bins+=(libclockjump.so)
    fi
    run_with_lock "$BUILD_LOCK" build_bins_locked "${_rg_bins[@]}"
fi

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
        run_with_lock "$BUILD_LOCK" build_bins_locked tsdbd tsdb
    fi
    printf 'soak:72h\tsoak\tbash %s\tsoak\tall\tall\t259200\tbuilt\n' "$SOAK_SCRIPT" > "$PLAN_FILE"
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
        {
            printf 'gate:check-release-ops\tgate\ttools/check-release-ops.sh --root %s\tgate\tall\tall\t0\tbuilt\n' "$SRC_DIR"
            printf 'gate:make-test\tgate\tmake test\tgate\tall\tall\t0\tbuilt\n'
            printf 'gate:make-upgrade-test\tgate\tmake upgrade-test\tgate\tall\tall\t0\tbuilt\n'
            printf 'gate:make-runbook-test\tgate\tmake runbook-test\tgate\tall\tall\t0\tbuilt\n'
            printf 'gate:make-alert-test\tgate\tmake alert-test\tgate\tall\tall\t0\tbuilt\n'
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
                print(f"{run_id}\tjepsen\t{args_str}\t{nem}\t{geom}\t{wl}\t{sec}\t{status}")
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
summarize_manifest() {
    python3 -I - "$PLAN_FILE" "$MANIFEST_FILE" "$BASE_SEED" "$FULL_COMMIT" "$TREE_HASH" <<'PY'
import os
import sys

plan_path, manifest_path, base_seed_str, full_commit, tree_hash = sys.argv[1:6]
base_seed = int(base_seed_str)

planned = []
with open(plan_path, "r", encoding="utf-8") as fh:
    for ln in fh:
        ln = ln.rstrip("\n")
        if not ln:
            continue
        cols = ln.split("\t")
        planned.append(cols)

records = {}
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
            c, t, rid, seed_s, _args, _mach, rc_s, _wall, logp = cols[:9]
            if c != full_commit or t != tree_hash:
                sys.stderr.write(
                    f"release-gates: FAIL: manifest entry for {rid} has commit {c} / tree {t} "
                    f"(expected {full_commit} / {tree_hash})\n"
                )
                sys.exit(1)
            try:
                seed_v = int(seed_s)
                rc_v = int(rc_s)
            except ValueError as exc:
                sys.stderr.write(f"release-gates: FAIL: invalid integer in manifest line {lno}: {exc}\n")
                sys.exit(1)
            rec = records.get(rid)
            if rec is None:
                rec = {"passed": False, "max_seed": seed_v, "last_seed": seed_v, "last_rc": rc_v, "last_log": logp}
                records[rid] = rec
            else:
                if seed_v > rec["max_seed"]:
                    rec["max_seed"] = seed_v
                rec["last_seed"] = seed_v
                rec["last_rc"] = rc_v
                rec["last_log"] = logp
            # Latest attempt determines current passed/failed state.
            rec["passed"] = (rc_v == 0)

passed = 0
failed = 0
remaining = 0
failed_details = []
for cols in planned:
    rid = cols[0]
    rec = records.get(rid)
    if rec is None:
        remaining += 1
    elif rec["passed"]:
        passed += 1
    else:
        failed += 1
        failed_details.append((rid, rec["last_seed"], rec["last_rc"], rec["last_log"]))

print(f"SUMMARY\t{passed}\t{failed}\t{remaining}\t{len(planned)}")
for rid, lseed, lrc, llog in failed_details:
    print(f"FAILED_ITEM\t{rid}\t{lseed}\t{lrc}\t{llog}")
for cols in planned:
    rid = cols[0]
    rec = records.get(rid)
    if rec is not None and rec["passed"]:
        action = "SKIP"
        next_seed = rec["max_seed"] + 1
    elif rec is not None:
        action = "RERUN"
        next_seed = rec["max_seed"] + 1
    else:
        action = "RUN"
        next_seed = base_seed
    print("ITEM\t" + action + "\t" + str(next_seed) + "\t" + "\t".join(cols))
PY
}

SUMMARY_OUT=$(summarize_manifest) || exit 1
PASSED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $2; exit }')
FAILED_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $3; exit }')
REMAINING_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $4; exit }')
TOTAL_CNT=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "SUMMARY" { print $5; exit }')

print_status_line() {
    echo "release-gates: status for $FULL_COMMIT (tree $TREE_HASH): $PASSED_CNT passed, $FAILED_CNT failed, $REMAINING_CNT remaining (total $TOTAL_CNT)"
    printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "FAILED_ITEM" {
        printf "  failed: %s (seed %s, exit %s, log %s)\n", $2, $3, $4, $5
    }'
}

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
    echo "  machine:  $GATE_MACHINE (lanes=$LANES, uring_lanes=$URING_LANES)"
    printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' '$1 == "ITEM" {
        printf "  %-5s %-36s seed=%s  %s\n", $2, $4, $3, $6
    }'
    exit 0
fi

# Initialize gate directory securely (private mode 0700, refuse symlinks or foreign ownership) and bind commit metadata.
(
    umask 077
    mkdir -p "$GATE_DIR" "$LOGS_DIR" "$RUNS_DIR"
)
my_uid=$(id -u)
for _gd in "$GATE_DIR" "$LOGS_DIR" "$RUNS_DIR"; do
    [ -d "$_gd" ] && [ ! -L "$_gd" ] || die "gate directory $_gd must be a real directory (not a symlink)"
    _gd_uid=$(stat -c %u "$_gd" 2>/dev/null || stat -f %u "$_gd" 2>/dev/null || echo "")
    [ "$_gd_uid" = "$my_uid" ] || die "gate directory $_gd is owned by uid '${_gd_uid}', expected uid $my_uid"
done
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

append_manifest_locked() {
    local row="$1"
    printf '%s\n' "$row" >> "$MANIFEST_FILE"
}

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

safe_id_name() {
    printf '%s' "$1" | tr '/:=,+' '_____'
}

EXEC_LIST=$(printf '%s\n' "$SUMMARY_OUT" | awk -F'\t' -v resume="$MODE_RESUME" '
    $1 == "ITEM" {
        action = $2
        if (resume == 1 && action == "SKIP") next
        print $0
    }
')

if [ "$MODE_RESUME" -eq 1 ]; then
    while IFS=$'\t' read -r _tag action _seed rid _rest; do
        [ "$action" = "SKIP" ] || continue
        echo "release-gates: skip (already passed): $rid"
    done < <(printf '%s\n' "$SUMMARY_OUT")
fi

# Run suite gates and soak sequentially first; queue jepsen runs in parallel lanes.
SUITE_FAILED=0
LANE_FAILED=0
JEPSEN_QUEUE=()

while IFS=$'\t' read -r _tag action run_seed run_id kind args_disp nem geom wl sec status; do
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
                make -C "$SRC_DIR" B="$MAKE_B" test >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-upgrade-test)
                make -C "$SRC_DIR" B="$MAKE_B" upgrade-test >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-runbook-test)
                make -C "$SRC_DIR" B="$MAKE_B" runbook-test >"$log_path" 2>&1 &
                SEQ_CHILD_PID=$!
                wait "$SEQ_CHILD_PID" || rc=$?
                SEQ_CHILD_PID=""
                ;;
            gate:make-alert-test)
                make -C "$SRC_DIR" B="$MAKE_B" alert-test >"$log_path" 2>&1 &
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
            bash "$SRC_DIR/tests/cluster/soak.sh" >"$log_path" 2>&1 &
        SEQ_CHILD_PID=$!
        wait "$SEQ_CHILD_PID" || rc=$?
        SEQ_CHILD_PID=""
        t1=$(date +%s)
        wall_s=$((t1 - t0))
        [ "$rc" -eq 0 ] && rm -rf "$SOAK_DIR"
        append_manifest "$run_id" "$run_seed" "$args_disp" "$rc" "$wall_s" "$log_path"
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

    local disp_with_io="$disp_args --seed $run_seed --io $io_mode"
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

print_status_line

if [ "$SUITE_FAILED" -ne 0 ] || [ "$LANE_FAILED" -ne 0 ] || [ "$FAILED_CNT" -gt 0 ] || [ "$REMAINING_CNT" -gt 0 ]; then
    exit 1
fi
exit 0

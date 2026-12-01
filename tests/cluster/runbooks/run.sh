#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Executable runbook harness for docs/cluster-operations.md.
#
# Usage:
#   tests/cluster/runbooks/run.sh [--doc PATH] [--runbooks a,b]
#   RUNBOOKS=install tests/cluster/runbooks/run.sh
set -u

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/../../.." && pwd)
cd "$REPO_ROOT" || exit 2

B=${B:-build}
case "$B" in
    /*) ;;
    *) B="$REPO_ROOT/$B" ;;
esac
DOC=${DOC:-docs/cluster-operations.md}
RUNBOOKS_FILTER=${RUNBOOKS:-}

while [ $# -gt 0 ]; do
    case "$1" in
        --doc)
            [ $# -ge 2 ] || { echo "run.sh: --doc requires a path" >&2; exit 2; }
            DOC="$2"
            shift 2
            ;;
        --runbooks)
            [ $# -ge 2 ] || { echo "run.sh: --runbooks requires a list" >&2; exit 2; }
            RUNBOOKS_FILTER="$2"
            shift 2
            ;;
        -h | --help)
            echo "usage: $0 [--doc PATH] [--runbooks a,b]"
            exit 0
            ;;
        *)
            echo "run.sh: unknown option '$1'" >&2
            exit 2
            ;;
    esac
done

[ -f "$DOC" ] || { echo "run.sh: FAIL: doc not found: $DOC" >&2; exit 1; }

WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-rb-harness.XXXXXX") || exit 1
CURRENT_SCRATCH=""
CHILD_PID=""

cleanup_harness() {
    local rc=$?
    case "$CHILD_PID" in
        '' | *[!0-9]* | 0* | 1) ;;
        *)
            if kill -0 "$CHILD_PID" 2>/dev/null; then
                kill -TERM "$CHILD_PID" 2>/dev/null || true
            fi
            wait "$CHILD_PID" 2>/dev/null || true
            CHILD_PID=""
            ;;
    esac
    if [ -n "$CURRENT_SCRATCH" ] && [ -d "$CURRENT_SCRATCH" ]; then
        if [ -d "$CURRENT_SCRATCH/cluster" ]; then
            local pf pid
            for pf in "$CURRENT_SCRATCH"/cluster/n*/pid "$CURRENT_SCRATCH"/cluster/new/n*/pid; do
                [ -f "$pf" ] || continue
                pid=$(cat "$pf" 2>/dev/null || true)
                case "$pid" in '' | *[!0-9]* | 0* | 1) continue ;; esac
                if kill -0 "$pid" 2>/dev/null; then
                    kill -9 "$pid" 2>/dev/null || true
                fi
            done
        fi
        rm -rf "$CURRENT_SCRATCH"
    fi
    rm -rf "$WORK_DIR"
    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup_harness EXIT

# 1. Extract all <!-- runbook NAME --> fenced shell blocks from $DOC.
mkdir -p "$WORK_DIR/blocks"
DOC_NAMES_FILE="$WORK_DIR/doc_names.txt"
if ! python3 -I - "$DOC" "$WORK_DIR/blocks" "$DOC_NAMES_FILE" <<'PY'
import os, re, sys

doc_path, blocks_dir, names_path = sys.argv[1:4]
with open(doc_path, "r", encoding="utf-8") as f:
    lines = f.readlines()

marker_re = re.compile(r"^\s*<!--\s*runbook\b(.*?)-->\s*$")
fence_open_re = re.compile(r"^\s*```(sh|bash)\s*$")
fence_close_re = re.compile(r"^\s*```\s*$")

seen = set()
ordered = []
i = 0
n = len(lines)
while i < n:
    m = marker_re.match(lines[i])
    if not m:
        i += 1
        continue
    raw_name = m.group(1).strip()
    if not raw_name or not re.match(r"^[a-zA-Z0-9_-]+$", raw_name):
        sys.stderr.write(f"run.sh: FAIL: invalid runbook marker at {doc_path}:{i + 1}: {lines[i].strip()}\n")
        sys.exit(1)
    if raw_name in ("run", "lib"):
        sys.stderr.write(f"run.sh: FAIL: reserved runbook name '{raw_name}' at {doc_path}:{i + 1}\n")
        sys.exit(1)
    if raw_name in seen:
        sys.stderr.write(f"run.sh: FAIL: duplicate runbook marker '{raw_name}' in {doc_path}\n")
        sys.exit(1)
    seen.add(raw_name)
    ordered.append(raw_name)
    j = i + 1
    while j < n and lines[j].strip() == "":
        j += 1
    if j >= n or not fence_open_re.match(lines[j]):
        sys.stderr.write(
            f"run.sh: FAIL: marker '<!-- runbook {raw_name} -->' at {doc_path}:{i + 1} "
            "must be followed immediately by a ```sh or ```bash fenced block\n"
        )
        sys.exit(1)
    j += 1
    block_lines = []
    closed = False
    while j < n:
        if fence_close_re.match(lines[j]):
            closed = True
            break
        block_lines.append(lines[j])
        j += 1
    if not closed:
        sys.stderr.write(f"run.sh: FAIL: unclosed fenced block for runbook '{raw_name}' in {doc_path}\n")
        sys.exit(1)
    if not any(ln.strip() for ln in block_lines):
        sys.stderr.write(f"run.sh: FAIL: empty fenced block for runbook '{raw_name}' in {doc_path}\n")
        sys.exit(1)
    with open(os.path.join(blocks_dir, f"{raw_name}.orig"), "w", encoding="utf-8") as bf:
        bf.writelines(block_lines)
    i = j + 1

if not ordered:
    sys.stderr.write(f"run.sh: FAIL: no <!-- runbook NAME --> blocks found in {doc_path}\n")
    sys.exit(1)

with open(names_path, "w", encoding="utf-8") as nf:
    for name in ordered:
        nf.write(name + "\n")
PY
then
    exit 1
fi

mapfile -t DOC_RUNBOOKS < "$DOC_NAMES_FILE"

# 2. Enforce 1-to-1 correspondence between doc markers and tests/cluster/runbooks/*.sh.
SCRIPT_RUNBOOKS=()
for f in "$SCRIPT_DIR"/*.sh; do
    [ -f "$f" ] || continue
    base=$(basename "$f" .sh)
    case "$base" in
        run | lib) continue ;;
    esac
    SCRIPT_RUNBOOKS+=("$base")
done

for name in "${DOC_RUNBOOKS[@]}"; do
    found=0
    for sname in "${SCRIPT_RUNBOOKS[@]}"; do
        if [ "$sname" = "$name" ]; then
            found=1
            break
        fi
    done
    if [ "$found" -eq 0 ]; then
        echo "run.sh: FAIL: runbook '$name' in $DOC has no matching script $SCRIPT_DIR/$name.sh" >&2
        exit 1
    fi
done

for name in "${SCRIPT_RUNBOOKS[@]}"; do
    found=0
    for dname in "${DOC_RUNBOOKS[@]}"; do
        if [ "$dname" = "$name" ]; then
            found=1
            break
        fi
    done
    if [ "$found" -eq 0 ]; then
        echo "run.sh: FAIL: script $SCRIPT_DIR/$name.sh has no <!-- runbook $name --> block in $DOC" >&2
        exit 1
    fi
done

# 3. Reject any hardcoded port in runbook blocks, lib.sh, or runbook scripts.
check_no_hardcoded_ports() {
    local file="$1" label="$2" is_script="$3"
    python3 -I - "$file" "$label" "$is_script" <<'PY'
import re, sys

path, label, is_script = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
patterns = [
    (
        re.compile(r"(?:^|\s)(?:--(?:peer-|metrics-)?port(?:=|\s+)|-(?:p|y|M)(?:=|\s*))['\"]?0*[1-9][0-9]*['\"]?(?:\s|$|['\";])"),
        "fixed port flag number",
    ),
    (
        re.compile(r"(?:^|[\s\"'(=])(?:\[::1\]|127\.0\.0\.1|localhost|0\.0\.0\.0)['\"]?:['\"]?[0-9]+"),
        "hardcoded host:port",
    ),
    (
        re.compile(r"(?:^|\s)['\"]?(?:127\.0\.0\.1|localhost|0\.0\.0\.0|::1)['\"]?\s+['\"]?0*[1-9][0-9]{2,}['\"]?(?:\s|$|['\";])"),
        "hardcoded loopback port argument",
    ),
]

with open(path, "r", encoding="utf-8") as f:
    for lineno, line in enumerate(f, 1):
        check = line
        if is_script:
            # Ignore full-line comments in shell scripts; lines with trailing comments are still scanned.
            if re.match(r"^\s*#", check):
                continue
        for rx, desc in patterns:
            if rx.search(check):
                sys.stderr.write(
                    f"run.sh: REFUSED: {label}:{lineno} uses a hardcoded port ({desc}): {line.strip()}\n"
                )
                sys.exit(1)
PY
}

check_no_hardcoded_ports "$SCRIPT_DIR/lib.sh" "$SCRIPT_DIR/lib.sh" 1 || exit 1
for name in "${DOC_RUNBOOKS[@]}"; do
    check_no_hardcoded_ports "$SCRIPT_DIR/$name.sh" "$SCRIPT_DIR/$name.sh" 1 || exit 1
    check_no_hardcoded_ports "$WORK_DIR/blocks/$name.orig" "$DOC [runbook:$name]" 0 || exit 1
done

# 4. Determine runbooks to execute.
SELECTED=()
if [ -n "$RUNBOOKS_FILTER" ]; then
    IFS=',' read -r -a reqs <<< "$RUNBOOKS_FILTER"
    for req in "${reqs[@]}"; do
        [ -n "$req" ] || continue
        matched=0
        for sname in "${SCRIPT_RUNBOOKS[@]}"; do
            if [ "$sname" = "$req" ]; then
                matched=1
                break
            fi
        done
        if [ "$matched" -eq 0 ]; then
            echo "run.sh: FAIL: unknown runbook '$req' in RUNBOOKS='$RUNBOOKS_FILTER'" >&2
            exit 1
        fi
        SELECTED+=("$req")
    done
    [ ${#SELECTED[@]} -gt 0 ] || { echo "run.sh: FAIL: RUNBOOKS='$RUNBOOKS_FILTER' selected nothing" >&2; exit 1; }
else
    SELECTED=("${DOC_RUNBOOKS[@]}")
fi

for bin in tsdb tsdbd client-example tsdb-bench tsdbc-bench; do
    if [ ! -x "$B/$bin" ]; then
        echo "run.sh: FAIL: missing executable $B/$bin (build it first with make)" >&2
        exit 1
    fi
done

if command -v timeout >/dev/null 2>&1; then
    LIMIT=(timeout 300)
elif command -v gtimeout >/dev/null 2>&1; then
    LIMIT=(gtimeout 300)
else
    LIMIT=(perl -e 'alarm 300; exec @ARGV' --)
fi

rewrite_block() {
    local orig="$1" dest="$2"
    python3 -I - "$orig" "$dest" "${TSDBD_IO:-}" <<'PY'
import re, sys

orig, dest, io_backend = sys.argv[1:4]
with open(orig, "r", encoding="utf-8") as f:
    text = f.read()

# 1. Scratch directory substitution.
text = re.sub(r'^D=/tmp/tsdb-[a-zA-Z0-9_-]+\s*$', 'D="$RUNBOOK_CLUSTER_DIR"', text, flags=re.MULTILINE)
text = re.sub(r'/tmp/tsdb-[a-zA-Z0-9_-]+', '$RUNBOOK_CLUSTER_DIR', text)

# 2. Build directory substitution.
text = re.sub(r'(^|[\s"\'(=<:])build/', r'\1$B/', text, flags=re.MULTILINE)

# 3. Inject --exit-with-parent (and optional --io) onto non-comment tsdbd command invocations
#    (ignoring --to $B/tsdbd arguments passed to `tsdb cluster upgrade check` / `node prepare`).
cmd_rx = re.compile(r'((?:^|&&|\|\||[;|&(`]|\b(?:do|then|else)\b)\s*(?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+)*["\']?\$B/tsdbd(?:"|\')?)(?=\s|$)')
extra = '--exit-with-parent="$RUNBOOK_PARENT_PID"'
if io_backend:
    extra += f' --io "{io_backend}"'

lines = text.splitlines(True)
out = []
for ln in lines:
    if not re.match(r"^\s*#", ln) and cmd_rx.search(ln) and "--exit-with-parent" not in ln:
        ln = cmd_rx.sub(r'\1 ' + extra, ln, count=0)
    out.append(ln)

rewritten = "".join(out)
if "/tmp/tsdb-" in rewritten:
    sys.stderr.write("run.sh: FAIL: block still references /tmp/tsdb- after rewrite\n")
    sys.exit(1)

for i, ln in enumerate(out, 1):
    if not re.match(r"^\s*#", ln) and cmd_rx.search(ln):
        if "--exit-with-parent" not in ln:
            sys.stderr.write(f"run.sh: FAIL: rewritten tsdbd line {i} missing --exit-with-parent\n")
            sys.exit(1)

with open(dest, "w", encoding="utf-8") as f:
    f.write(rewritten)
PY
}

# 5. Execute each runbook: setup -> fault -> extracted block -> check -> cleanup.
for name in "${SELECTED[@]}"; do
    echo "=== runbook: $name ==="
    CURRENT_SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-rb.XXXXXX") || exit 1
    mkdir -p "$CURRENT_SCRATCH/cluster" "$CURRENT_SCRATCH/oracle"
    rewrite_block "$WORK_DIR/blocks/$name.orig" "$CURRENT_SCRATCH/block.sh" || exit 1

    # Verify every non-comment tsdbd command uses dynamic port 0, --port-file, and --exit-with-parent.
    python3 -I - "$CURRENT_SCRATCH/block.sh" <<'PY' || exit 1
import re, sys
cmd_rx = re.compile(r'(?:^|&&|\|\||[;|&(`]|\b(?:do|then|else)\b)\s*(?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+)*["\']?\$B/tsdbd(?:"|\')?(?=\s|$)')
with open(sys.argv[1], "r", encoding="utf-8") as f:
    non_comment = [ln for ln in f if not re.match(r"^\s*#", ln)]
joined = re.sub(r"\\\n", " ", "".join(non_comment))
for ln in joined.splitlines():
    if cmd_rx.search(ln):
        has_pport0 = re.search(r"--peer-port(?:=|\s+)['\"]?0(?:\s|$|['\"])", ln) is not None
        has_port0 = re.search(r"--port(?:=|\s+)['\"]?0(?:\s|$|['\"])", ln) is not None
        has_pf = re.search(r"--port-file(?:=|\s+)", ln) is not None
        has_ewp = re.search(r"--exit-with-parent(?:=|\s+)", ln) is not None
        is_witness = re.search(r"(?:^|\s)--witness(?:\s|$)", ln) is not None
        ok = has_pport0 and has_pf and has_ewp and (is_witness or has_port0)
        if not ok:
            sys.stderr.write(
                f"run.sh: REFUSED: tsdbd invocation must use --port 0 --peer-port 0 --port-file and --exit-with-parent: {ln.strip()}\n"
            )
            sys.exit(1)
PY

    "${LIMIT[@]}" env \
        B="$B" \
        RUNBOOK_NAME="$name" \
        RUNBOOK_SCRATCH="$CURRENT_SCRATCH" \
        RUNBOOK_CLUSTER_DIR="$CURRENT_SCRATCH/cluster" \
        RUNBOOK_ORACLE_DIR="$CURRENT_SCRATCH/oracle" \
        RUNBOOK_BLOCK_OUT="$CURRENT_SCRATCH/block.out" \
        RUNBOOK_SCRIPT="$SCRIPT_DIR/$name.sh" \
        RUNBOOK_LIB="$SCRIPT_DIR/lib.sh" \
        bash -c '
            set -euo pipefail
            RUNBOOK_PARENT_PID=$BASHPID
            export RUNBOOK_PARENT_PID
            source "$RUNBOOK_LIB"
            trap "exit 130" INT
            trap "exit 143" TERM
            trap rb_cleanup EXIT
            source "$RUNBOOK_SCRIPT"
            runbook_setup
            if declare -F runbook_fault >/dev/null 2>&1; then
                runbook_fault
            fi
            source "$RUNBOOK_SCRATCH/block.sh" >"$RUNBOOK_BLOCK_OUT" 2>&1
            runbook_check
            RB_CHECK_DONE=1
        ' &
    CHILD_PID=$!
    rc=0
    wait "$CHILD_PID" || rc=$?
    CHILD_PID=""
    if [ "$rc" -ne 0 ]; then
        echo "run.sh: FAIL: runbook '$name' failed" >&2
        exit 1
    fi
    rm -rf "$CURRENT_SCRATCH"
    CURRENT_SCRATCH=""
done

echo "runbook harness: ok (${#SELECTED[@]} runbook(s) passed)"

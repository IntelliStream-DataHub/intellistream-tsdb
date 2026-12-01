#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Verify v0.11.0 release operations readiness:
#   1. All §14.4 + §15.4 alert rules exist and pass `tools/check-alerts.sh --release` (p4-rules).
#   2. All §14.5 + E54 production runbooks exist in docs/cluster-operations.md with
#      matching executable scripts in tests/cluster/runbooks/<name>.sh, naming the
#      owning step for each missing runbook (p5-rbh, p5-guide1, p5-guide2, p1-prepare,
#      p2-window, p3-orch).
#
# Usage: tools/check-release-ops.sh [--root DIR] [--no-promtool]
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
NO_PROMTOOL=0

usage() {
    cat <<'EOF'
Usage: tools/check-release-ops.sh [--root DIR] [--no-promtool]
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --root)
            [ $# -ge 2 ] || { echo "check-release-ops: --root requires a directory" >&2; exit 2; }
            ROOT="$2"
            shift 2
            ;;
        --no-promtool)
            NO_PROMTOOL=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "check-release-ops: unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

[ -d "$ROOT" ] || { echo "check-release-ops: FAIL: root directory not found: $ROOT" >&2; exit 1; }
ROOT=$(cd "$ROOT" && pwd)

fail=0

# 1. §14.4 + §15.4 alert rules (p4-rules)
CHECK_ALERTS="$ROOT/tools/check-alerts.sh"
CLUSTER_RULES="$ROOT/dist/alerts/tsdb-cluster.rules.yml"
TIER_RULES="$ROOT/dist/alerts/tsdb.rules.yml"
OPS_DOC="$ROOT/docs/cluster-operations.md"

if [ ! -f "$CHECK_ALERTS" ]; then
    echo "check-release-ops: FAIL: missing $CHECK_ALERTS (owed by p4-rules)" >&2
    fail=1
elif [ ! -f "$CLUSTER_RULES" ]; then
    echo "check-release-ops: FAIL: missing $CLUSTER_RULES (owed by p4-rules)" >&2
    fail=1
else
    # Run from $ROOT with relative paths so promtool Podman bind mounts resolve inside $ROOT.
    alert_cmd=(bash tools/check-alerts.sh --release
        --rules dist/alerts/tsdb-cluster.rules.yml
        --metrics docs/metrics.md
        --ops docs/cluster-operations.md
        --tests-dir tests/alerts)
    [ "$NO_PROMTOOL" -eq 1 ] && alert_cmd+=(--no-promtool)
    alert_out=""
    if ! alert_out=$(cd "$ROOT" && "${alert_cmd[@]}" 2>&1); then
        echo "check-release-ops: FAIL: §14.4/§15.4 alert rules check failed (owed by p4-rules):" >&2
        printf '%s\n' "$alert_out" | sed 's/^/  /' >&2
        fail=1
    fi
fi

if [ ! -f "$TIER_RULES" ]; then
    echo "check-release-ops: FAIL: missing single-server tier alert rules $TIER_RULES (R15)" >&2
    fail=1
fi

# 2. §14.5 + E54 production runbooks (p5-rbh, p5-guide1, p5-guide2, p1-prepare, p2-window, p3-orch)
RUNBOOK_DIR="$ROOT/tests/cluster/runbooks"
if [ ! -f "$OPS_DOC" ]; then
    echo "check-release-ops: FAIL: missing $OPS_DOC (owed by p5-rbh)" >&2
    fail=1
fi
if [ ! -f "$RUNBOOK_DIR/run.sh" ] || [ ! -f "$RUNBOOK_DIR/lib.sh" ]; then
    echo "check-release-ops: FAIL: missing runbook harness in $RUNBOOK_DIR/{run,lib}.sh (owed by p5-rbh)" >&2
    fail=1
fi

if [ -f "$OPS_DOC" ]; then
    if ! python3 -I - "$OPS_DOC" "$RUNBOOK_DIR" <<'PY'
import os
import re
import sys

ops_path, rb_dir = sys.argv[1:3]

REQUIRED_RUNBOOKS = [
    ("install",          "p5-rbh",     "§14.5 Install"),
    ("add-node",         "p5-guide1",  "§14.5 Adding and removing nodes"),
    ("move-replica",     "p5-guide1",  "§14.5 Volumes / replica move"),
    ("transfer-leader",  "p5-guide1",  "§14.5 Volumes / leader transfer"),
    ("reset-replica",    "p5-guide1",  "§14.5 Replica reset"),
    ("diverged",         "p5-guide1",  "§14.5 Diverged volume recovery"),
    ("dead-disk",        "p5-guide2",  "§14.5/E54 Dead disk (HDD, NVMe, --adopt)"),
    ("dead-node",        "p5-guide2",  "§14.5 Dead node (DOWN, hold, OUT, rebuild, node replace, node destroyed)"),
    ("two-or-more-down", "p5-guide2",  "§14.5 Two or more down (unavailable vs lost)"),
    ("salvage",          "p5-guide2",  "§14.5/E54 Volume salvage"),
    ("rolling-upgrade",  "p1-prepare", "§14.5 Rolling upgrades (node prepare)"),
    ("format-change",    "p2-window",  "§14.5/§14.2 Format change window"),
    ("backup-restore",   "p3-orch",    "§14.5 Backup and restore"),
]

with open(ops_path, "r", encoding="utf-8") as fh:
    lines = fh.readlines()

marker_re = re.compile(r"^\s*<!--\s*runbook\b(.*?)-->\s*$")
fence_open_re = re.compile(r"^\s*```(sh|bash)\s*$")
fence_close_re = re.compile(r"^\s*```\s*$")

errors = []
doc_runbooks = set()
i = 0
n = len(lines)
while i < n:
    m = marker_re.match(lines[i])
    if not m:
        i += 1
        continue
    raw_name = m.group(1).strip()
    if not raw_name or not re.match(r"^[a-zA-Z0-9_-]+$", raw_name):
        errors.append(f"invalid runbook marker at {ops_path}:{i + 1}: {lines[i].strip()}")
        i += 1
        continue
    if raw_name in ("run", "lib"):
        errors.append(f"reserved runbook name '{raw_name}' at {ops_path}:{i + 1}")
        i += 1
        continue
    if raw_name in doc_runbooks:
        errors.append(f"duplicate runbook marker '{raw_name}' in {ops_path}")
        i += 1
        continue
    j = i + 1
    while j < n and lines[j].strip() == "":
        j += 1
    if j >= n or not fence_open_re.match(lines[j]):
        errors.append(f"runbook '{raw_name}' at {ops_path}:{i + 1} has no following ```sh/```bash block")
        i += 1
        continue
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
        errors.append(f"unclosed fenced block for runbook '{raw_name}' in {ops_path}")
        break
    if not any(ln.strip() for ln in block_lines):
        errors.append(f"empty fenced block for runbook '{raw_name}' in {ops_path}")
        i = j + 1
        continue
    doc_runbooks.add(raw_name)
    i = j + 1

for name, owner, desc in REQUIRED_RUNBOOKS:
    if name not in doc_runbooks:
        errors.append(f"missing runbook '<!-- runbook {name} -->' ({desc}) in {ops_path} (owed by {owner})")
    script_path = os.path.join(rb_dir, f"{name}.sh")
    if not os.path.isfile(script_path):
        errors.append(f"missing runbook script {script_path} ({desc}) (owed by {owner})")
    elif not os.access(script_path, os.X_OK):
        errors.append(f"runbook script {script_path} is not executable (owed by {owner})")

if os.path.isdir(rb_dir):
    script_runbooks = set()
    for fname in sorted(os.listdir(rb_dir)):
        if not fname.endswith(".sh"):
            continue
        base = fname[:-3]
        if base in ("run", "lib"):
            continue
        script_runbooks.add(base)
        script_path = os.path.join(rb_dir, fname)
        if not os.access(script_path, os.X_OK):
            if all(req_name != base for req_name, _, _ in REQUIRED_RUNBOOKS):
                errors.append(f"runbook script {script_path} is not executable")
        if base not in doc_runbooks:
            errors.append(f"runbook script {script_path} has no <!-- runbook {base} --> block in {ops_path}")
    for name in sorted(doc_runbooks - script_runbooks):
        if all(req_name != name for req_name, _, _ in REQUIRED_RUNBOOKS):
            errors.append(f"runbook '{name}' in {ops_path} has no matching script {os.path.join(rb_dir, name + '.sh')}")

if errors:
    for e in errors:
        sys.stderr.write(f"check-release-ops: FAIL: {e}\n")
    sys.exit(1)
PY
    then
        fail=1
    fi
fi

if [ "$fail" -ne 0 ]; then
    exit 1
fi

echo "check-release-ops: ok (§14.4/§15.4 alert rules and §14.5/E54 runbooks verified in $ROOT)"
exit 0

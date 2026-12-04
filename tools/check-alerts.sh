#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Validates dist/alerts/tsdb-cluster.rules.yml and tests/alerts/*.test.yml:
#   - YAML syntax and required fields (severity, summary, description, runbook)
#   - Runbook anchors against docs/cluster-operations.md (or canonical anchor list if absent)
#   - Referenced tsdb_* metrics against docs/metrics.md
#   - Unit test coverage in tests/alerts/*.test.yml
#   - With --release: requires every §14.4 / §15.4 alert (including pending P1/P3/p4-clock rules)
#   - With promtool (native or local Podman image, never pulling): `promtool check rules` and `promtool test rules`
#   - With --selftest: verifies missing-runbook, unknown-metric, --release, pure-Python parser, and promtool mutants
set -euo pipefail

cd "$(dirname "$0")/.."

RULES="dist/alerts/tsdb-cluster.rules.yml"
METRICS="docs/metrics.md"
OPS="docs/cluster-operations.md"
TESTS_DIR="tests/alerts"
IMAGE_FILE="tests/alerts/image.txt"
RELEASE=0
SELFTEST=0
NO_PROMTOOL=0

usage() {
    cat <<'EOF'
Usage: tools/check-alerts.sh [--release] [--selftest] [--no-promtool]
                             [--rules FILE] [--metrics FILE] [--ops FILE] [--tests-dir DIR]
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --release) RELEASE=1; shift ;;
        --selftest) SELFTEST=1; shift ;;
        --no-promtool) NO_PROMTOOL=1; shift ;;
        --rules) RULES="$2"; shift 2 ;;
        --metrics) METRICS="$2"; shift 2 ;;
        --ops) OPS="$2"; shift 2 ;;
        --tests-dir) TESTS_DIR="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "check-alerts: unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done

validate_structural() {
    local rules_file="$1"
    local metrics_file="$2"
    local ops_file="$3"
    local tests_dir="$4"
    local release_flag="$5"
    local force_pure="${6:-0}"

    TSDB_CHECK_ALERTS_NO_PYYAML="$force_pure" python3 - "$rules_file" "$metrics_file" "$ops_file" "$tests_dir" "$release_flag" <<'PY'
import os
import re
import sys

rules_path, metrics_path, ops_path, tests_dir, release_str = sys.argv[1:6]
release_mode = release_str == "1"

CANONICAL_ANCHORS = {
    "docs/cluster-operations.md#alert-young-margin-zero",
    "docs/cluster-operations.md#alert-settled-margin-zero",
    "docs/cluster-operations.md#alert-margin-below-m",
    "docs/cluster-operations.md#alert-volume-unavailable",
    "docs/cluster-operations.md#alert-volume-diverged",
    "docs/cluster-operations.md#alert-volume-lost",
    "docs/cluster-operations.md#alert-member-down",
    "docs/cluster-operations.md#alert-server-not-scraped",
    "docs/cluster-operations.md#alert-volume-local-fault",
    "docs/cluster-operations.md#alert-metadata-quorum-lost",
    "docs/cluster-operations.md#alert-young-tier-filling",
    "docs/cluster-operations.md#alert-snapshot-stalled",
    "docs/cluster-operations.md#alert-rebuild-stalled",
    "docs/cluster-operations.md#alert-settle-backlog",
    "docs/cluster-operations.md#alert-scrub-overdue",
    "docs/cluster-operations.md#alert-disk-down",
    "docs/cluster-operations.md#alert-disk-filling",
    "docs/cluster-operations.md#alert-clock-offset",
    "docs/cluster-operations.md#alert-clock-unsynchronized",
    "docs/cluster-operations.md#alert-versions-mixed",
    "docs/cluster-operations.md#alert-backup-overdue",
}

RELEASE_REQUIRED_ALERTS = [
    "TsdbClusterQuorumLost",
    "TsdbServerNotScraped",
    "TsdbVolumeYoungMarginZero",
    "TsdbVolumeSettledMarginZero",
    "TsdbVolumeYoungMarginDegraded",
    "TsdbVolumeSettledMarginDegraded",
    "TsdbVolumeUnavailable",
    "TsdbVolumeLost",
    "TsdbVolumeDiverged",
    "TsdbVolumeLocalFault",
    "TsdbInsertsRefusedFull",
    "TsdbNoRoomToRebuild",
    "TsdbOutGuardPassed",
    "TsdbDamageHealBlocked",
    "TsdbDamagedReplicaMinIsrHeld",
    "TsdbChunkRepairUnrecoverable",
    "TsdbMemberDown",
    "TsdbDiskDown",
    "TsdbChunkStoreDown",
    "TsdbFastDiskFilling",
    "TsdbChunkStoresFull7d",
    "TsdbRebuildStalled",
    "TsdbSnapshotStalled",
    "TsdbSettleBacklogOverdue",
    "TsdbScrubOverdue",
    "TsdbChunkScrubOverdue",
    "TsdbClockOffset",
    "TsdbClockUnsynchronized",
    "TsdbVersionsMixed",
    "TsdbBackupOverdue",
]


def _strip_comment(line):
    in_sq = False
    in_dq = False
    i = 0
    while i < len(line):
        ch = line[i]
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq:
            if i == 0 or line[i - 1] != "\\":
                in_dq = not in_dq
        elif ch == "#" and not in_sq and not in_dq:
            if i == 0 or line[i - 1].isspace():
                return line[:i]
        i += 1
    return line


def _split_flow(s, sep=","):
    parts = []
    cur = []
    in_sq = False
    in_dq = False
    depth = 0
    for i, ch in enumerate(s):
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq and (i == 0 or s[i - 1] != "\\"):
            in_dq = not in_dq
        elif not in_sq and not in_dq:
            if ch in "[{":
                depth += 1
            elif ch in "]}":
                depth -= 1
            elif ch == sep and depth == 0:
                parts.append("".join(cur).strip())
                cur = []
                continue
        cur.append(ch)
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_scalar(val):
    val = val.strip()
    if val == "[]":
        return []
    if val == "{}":
        return {}
    if val.startswith("[") and val.endswith("]"):
        inner = val[1:-1].strip()
        return [_parse_scalar(p) for p in _split_flow(inner)] if inner else []
    if val.startswith("{") and val.endswith("}"):
        inner = val[1:-1].strip()
        out = {}
        if inner:
            for item in _split_flow(inner):
                k, v = item.split(":", 1)
                out[_parse_scalar(k)] = _parse_scalar(v)
        return out
    if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
        inner = val[1:-1]
        return bytes(inner, "utf-8").decode("unicode_escape")
    if len(val) >= 2 and val[0] == "'" and val[-1] == "'":
        return val[1:-1].replace("''", "'")
    if val in ("true", "True", "TRUE"):
        return True
    if val in ("false", "False", "FALSE"):
        return False
    if val in ("null", "~", ""):
        return None
    if re.fullmatch(r"-?[0-9]+", val):
        return int(val)
    return val


def _find_colon(s):
    in_sq = False
    in_dq = False
    for i, ch in enumerate(s):
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq and (i == 0 or s[i - 1] != "\\"):
            in_dq = not in_dq
        elif ch == ":" and not in_sq and not in_dq:
            if i + 1 == len(s) or s[i + 1].isspace():
                return i
    return -1


def parse_yaml_pure(text):
    """Minimal pure-Python YAML parser for Prometheus rule and test files."""
    raw_lines = text.splitlines()
    tokens = []
    idx = 0
    while idx < len(raw_lines):
        raw = raw_lines[idx]
        idx += 1
        if "\t" in raw[: len(raw) - len(raw.lstrip(" \t"))]:
            raise ValueError(f"tab indentation at line {idx}")
        stripped = _strip_comment(raw).rstrip()
        if not stripped.strip():
            continue
        indent = len(stripped) - len(stripped.lstrip(" "))
        content = stripped[indent:]
        tokens.append((indent, content, idx))

    def read_block(pos, parent_indent, style):
        lines = []
        block_indent = None
        # Re-read raw lines from line_no of token[pos-1]
        start_line = tokens[pos - 1][2]
        j = start_line
        while j < len(raw_lines):
            r = raw_lines[j]
            if not r.strip():
                lines.append("")
                j += 1
                continue
            ind = len(r) - len(r.lstrip(" "))
            if ind <= parent_indent:
                break
            if block_indent is None:
                block_indent = ind
            lines.append(r[block_indent:] if len(r) >= block_indent else r.lstrip(" "))
            j += 1
        while pos < len(tokens) and tokens[pos][2] <= j:
            pos += 1
        while lines and lines[-1] == "":
            lines.pop()
        if style.startswith(">"):
            out = []
            for ln in lines:
                if ln == "":
                    out.append("\n")
                elif out and out[-1] != "\n":
                    out.append(" " + ln)
                else:
                    out.append(ln)
            res = "".join(out)
        else:
            res = "\n".join(lines)
        if not style.endswith("-"):
            res += "\n"
        return res, pos

    def parse_node(pos, expected_indent):
        if pos >= len(tokens):
            return None, pos
        ind, content, _ = tokens[pos]
        if ind < expected_indent:
            return None, pos
        if content == "-" or content.startswith("- "):
            return parse_seq(pos, ind)
        if _find_colon(content) >= 0:
            return parse_map(pos, ind)
        return _parse_scalar(content), pos + 1

    def parse_seq(pos, seq_indent):
        items = []
        while pos < len(tokens):
            ind, content, ln = tokens[pos]
            if ind < seq_indent:
                break
            if ind != seq_indent or not (content == "-" or content.startswith("- ")):
                break
            rest = content[1:].lstrip(" ")
            pos += 1
            if not rest:
                if pos < len(tokens) and tokens[pos][0] > seq_indent:
                    val, pos = parse_node(pos, tokens[pos][0])
                else:
                    val = None
                items.append(val)
                continue
            cpos = _find_colon(rest)
            if cpos >= 0:
                key = _parse_scalar(rest[:cpos])
                vpart = rest[cpos + 1 :].strip()
                item_indent = seq_indent + 2
                d = {}
                if vpart in ("|", "|-", ">", ">-"):
                    d[key], pos = read_block(pos, seq_indent + 1, vpart)
                elif vpart:
                    d[key] = _parse_scalar(vpart)
                elif pos < len(tokens) and tokens[pos][0] > item_indent:
                    d[key], pos = parse_node(pos, tokens[pos][0])
                else:
                    d[key] = None
                while pos < len(tokens) and tokens[pos][0] == item_indent:
                    k2, v2, pos = parse_kv(pos, item_indent)
                    d[k2] = v2
                items.append(d)
            elif rest in ("|", "|-", ">", ">-"):
                val, pos = read_block(pos, seq_indent, rest)
                items.append(val)
            else:
                items.append(_parse_scalar(rest))
        return items, pos

    def parse_kv(pos, map_indent):
        ind, content, ln = tokens[pos]
        cpos = _find_colon(content)
        if cpos < 0:
            raise ValueError(f"expected mapping key:value at line {ln}: {content!r}")
        key = _parse_scalar(content[:cpos])
        vpart = content[cpos + 1 :].strip()
        pos += 1
        if vpart in ("|", "|-", ">", ">-"):
            val, pos = read_block(pos, map_indent, vpart)
        elif vpart:
            val = _parse_scalar(vpart)
        elif pos < len(tokens) and tokens[pos][0] > map_indent:
            val, pos = parse_node(pos, tokens[pos][0])
        elif pos < len(tokens) and tokens[pos][0] == map_indent and (
            tokens[pos][1] == "-" or tokens[pos][1].startswith("- ")
        ):
            val, pos = parse_seq(pos, map_indent)
        else:
            val = None
        return key, val, pos

    def parse_map(pos, map_indent):
        d = {}
        while pos < len(tokens):
            ind, content, _ = tokens[pos]
            if ind < map_indent:
                break
            if ind != map_indent or content == "-" or content.startswith("- "):
                break
            k, v, pos = parse_kv(pos, map_indent)
            d[k] = v
        return d, pos

    if not tokens:
        return {}
    doc, pos = parse_node(0, tokens[0][0])
    if pos != len(tokens):
        raise ValueError(f"unexpected trailing content at line {tokens[pos][2]}")
    return doc


def load_yaml(path):
    with open(path, "r", encoding="utf-8") as fh:
        text = fh.read()
    use_pyyaml = os.environ.get("TSDB_CHECK_ALERTS_NO_PYYAML", "0") != "1"
    if use_pyyaml:
        try:
            import yaml  # type: ignore

            return yaml.safe_load(text)
        except ImportError:
            pass
    return parse_yaml_pure(text)


errors = []


def err(msg):
    errors.append(msg)


try:
    doc = load_yaml(rules_path)
except Exception as exc:
    print(f"check-alerts: FAIL: invalid YAML in {rules_path}: {exc}", file=sys.stderr)
    sys.exit(1)

if not isinstance(doc, dict) or not isinstance(doc.get("groups"), list) or not doc["groups"]:
    err(f"{rules_path}: top-level 'groups' must be a non-empty list")
    doc = {"groups": []}

with open(metrics_path, "r", encoding="utf-8") as fh:
    metrics_text = fh.read()

documented_metrics = set(re.findall(r"`(tsdb_[a-z0-9_]+)(?:\{[^`]*\})?`", metrics_text))
if not documented_metrics:
    err(f"{metrics_path}: no documented tsdb_* metrics found")

ops_anchors = None
if os.path.isfile(ops_path):
    with open(ops_path, "r", encoding="utf-8") as fh:
        ops_text = fh.read()
    ops_anchors = set()
    for m in re.finditer(r"<a\s+(?:id|name)=[\"']([^\"']+)[\"']", ops_text):
        ops_anchors.add(m.group(1))
    for m in re.finditer(r"\{#([A-Za-z0-9_-]+)\}", ops_text):
        ops_anchors.add(m.group(1))
    for m in re.finditer(r"^#{1,6}\s+(.+?)\s*$", ops_text, re.MULTILINE):
        slug = re.sub(r"[^a-z0-9 -]", "", m.group(1).lower()).strip().replace(" ", "-")
        slug = re.sub(r"-+", "-", slug)
        if slug:
            ops_anchors.add(slug)

seen_alerts = {}
for gi, grp in enumerate(doc.get("groups") or []):
    if not isinstance(grp, dict) or not isinstance(grp.get("name"), str) or not grp["name"]:
        err(f"{rules_path}: group[{gi}] missing non-empty 'name'")
        continue
    rules = grp.get("rules")
    if not isinstance(rules, list) or not rules:
        err(f"{rules_path}: group {grp['name']!r} has empty or invalid 'rules'")
        continue
    for ri, rule in enumerate(rules):
        if not isinstance(rule, dict):
            err(f"{rules_path}: group {grp['name']!r} rule[{ri}] is not a mapping")
            continue
        aname = rule.get("alert")
        if not isinstance(aname, str) or not aname:
            err(f"{rules_path}: group {grp['name']!r} rule[{ri}] missing 'alert'")
            continue
        if aname in seen_alerts:
            err(f"{rules_path}: duplicate alert name {aname!r}")
        seen_alerts[aname] = rule

        expr = rule.get("expr")
        if not isinstance(expr, str) or not expr.strip():
            err(f"{rules_path}: alert {aname}: missing non-empty 'expr'")
        else:
            stripped_expr = re.sub(r'"[^"\\]*(?:\\.[^"\\]*)*"|\'[^\']*\'', " ", expr)
            for mname in sorted(set(re.findall(r"\btsdb_[a-z0-9_]+\b", stripped_expr))):
                if mname not in documented_metrics:
                    err(f"{rules_path}: alert {aname}: metric {mname!r} is not documented in {metrics_path}")

        for_val = rule.get("for")
        if for_val is not None and not (isinstance(for_val, str) and re.fullmatch(r"[0-9]+(?:ms|[smhdwy])", for_val)):
            err(f"{rules_path}: alert {aname}: invalid 'for' duration {for_val!r}")

        labels = rule.get("labels")
        if not isinstance(labels, dict) or labels.get("severity") not in ("page", "ticket"):
            err(f"{rules_path}: alert {aname}: labels.severity must be 'page' or 'ticket'")

        ann = rule.get("annotations")
        if not isinstance(ann, dict):
            err(f"{rules_path}: alert {aname}: missing 'annotations' mapping")
            continue
        for req_key in ("summary", "description", "runbook"):
            val = ann.get(req_key)
            if not isinstance(val, str) or not val.strip():
                err(f"{rules_path}: alert {aname}: missing non-empty annotation {req_key!r}")

        runbook = ann.get("runbook")
        if isinstance(runbook, str) and runbook.strip():
            if runbook not in CANONICAL_ANCHORS:
                err(f"{rules_path}: alert {aname}: runbook {runbook!r} not in canonical anchor list")
            elif ops_anchors is not None:
                frag = runbook.split("#", 1)[1] if "#" in runbook else ""
                if frag not in ops_anchors:
                    err(f"{rules_path}: alert {aname}: anchor #{frag} missing from {ops_path}")

if release_mode:
    missing = [name for name in RELEASE_REQUIRED_ALERTS if name not in seen_alerts]
    if missing:
        err(f"{rules_path}: --release missing required §14.4/§15.4 alerts: {', '.join(missing)}")

# Validate tests/alerts/*.test.yml coverage and structure
test_files = sorted(
    os.path.join(tests_dir, f) for f in os.listdir(tests_dir) if f.endswith(".test.yml")
) if os.path.isdir(tests_dir) else []

if not test_files:
    err(f"{tests_dir}: no *.test.yml files found")

fired_counts = {a: 0 for a in seen_alerts}
quiet_counts = {a: 0 for a in seen_alerts}

for tf in test_files:
    try:
        tdoc = load_yaml(tf)
    except Exception as exc:
        err(f"{tf}: invalid YAML: {exc}")
        continue
    if not isinstance(tdoc, dict):
        err(f"{tf}: root must be a mapping")
        continue
    if not isinstance(tdoc.get("rule_files"), list) or not tdoc["rule_files"]:
        err(f"{tf}: missing 'rule_files'")
    if not isinstance(tdoc.get("tests"), list) or not tdoc["tests"]:
        err(f"{tf}: missing 'tests' list")
        continue
    for ti, tcase in enumerate(tdoc["tests"]):
        if not isinstance(tcase, dict):
            err(f"{tf}: tests[{ti}] must be a mapping")
            continue
        if not isinstance(tcase.get("input_series"), list) or not tcase["input_series"]:
            err(f"{tf}: tests[{ti}] missing 'input_series'")
        art = tcase.get("alert_rule_test")
        if not isinstance(art, list) or not art:
            err(f"{tf}: tests[{ti}] missing 'alert_rule_test'")
            continue
        for ai, assert_item in enumerate(art):
            aname = assert_item.get("alertname") if isinstance(assert_item, dict) else None
            if not isinstance(aname, str) or aname not in seen_alerts:
                err(f"{tf}: tests[{ti}].alert_rule_test[{ai}] references unknown alert {aname!r}")
                continue
            exp = assert_item.get("exp_alerts")
            if not isinstance(exp, list):
                err(f"{tf}: {aname}: exp_alerts must be a list")
                continue
            if len(exp) > 0:
                fired_counts[aname] += 1
            else:
                quiet_counts[aname] += 1

for aname, rule in seen_alerts.items():
    if fired_counts[aname] < 1:
        err(f"{tests_dir}: alert {aname} has no test asserting it fires (non-empty exp_alerts)")
    for_val = rule.get("for", "0m")
    if for_val not in ("0m", "0s"):
        if quiet_counts[aname] < 2:
            err(f"{tests_dir}: alert {aname} (for: {for_val}) needs >= 2 quiet assertions (below threshold and before for:)")
    elif quiet_counts[aname] < 1:
        err(f"{tests_dir}: alert {aname} needs >= 1 quiet assertion (below threshold)")

if errors:
    for e in errors:
        print(f"check-alerts: FAIL: {e}", file=sys.stderr)
    sys.exit(1)

ops_note = "verified against docs/cluster-operations.md" if ops_anchors is not None else "verified against canonical anchor list (docs/cluster-operations.md absent)"
print(f"check-alerts: ok ({len(seen_alerts)} rules, {len(test_files)} test files, {ops_note})")
PY
}

find_promtool_runner() {
    if [ "$NO_PROMTOOL" = "1" ]; then
        return 1
    fi
    if command -v promtool >/dev/null 2>&1; then
        echo "native"
        return 0
    fi
    if command -v podman >/dev/null 2>&1 && podman info >/dev/null 2>&1; then
        local img=""
        if [ -f "$IMAGE_FILE" ]; then
            img=$(grep -vE '^\s*(#|$)' "$IMAGE_FILE" | head -n 1 || true)
        fi
        for cand in $img quay.io/prometheus/prometheus:latest docker.io/prom/prometheus:latest prom/prometheus:latest; do
            [ -n "$cand" ] || continue
            if podman image exists "$cand" >/dev/null 2>&1; then
                echo "podman:$cand"
                return 0
            fi
        done
    fi
    return 1
}

run_promtool() {
    local runner="$1"
    local rules_file="$2"
    shift 2
    local test_files=("$@")
    if [ "$runner" = "native" ]; then
        promtool check rules "$rules_file"
        promtool test rules "${test_files[@]}"
    else
        local img="${runner#podman:}"
        local root
        root=$(pwd)
        podman run --rm --network=none -v "$root:/work:ro" -w /work --entrypoint promtool "$img" \
            check rules "$rules_file"
        podman run --rm --network=none -v "$root:/work:ro" -w /work --entrypoint promtool "$img" \
            test rules "${test_files[@]}"
    fi
}

_selftest_tmp=""
cleanup_selftest() {
    if [ -n "${_selftest_tmp:-}" ]; then
        rm -rf "$_selftest_tmp"
    fi
}

run_selftest() {
    _selftest_tmp=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-alert-selftest-XXXXXX")
    local tmp="$_selftest_tmp"
    trap cleanup_selftest EXIT

    echo "check-alerts: selftest: baseline validation (PyYAML if present + pure-Python parser, --release)"
    validate_structural "$RULES" "$METRICS" "$OPS" "$TESTS_DIR" "1" "0" >/dev/null
    validate_structural "$RULES" "$METRICS" "$OPS" "$TESTS_DIR" "1" "1" >/dev/null

    echo "check-alerts: selftest (a): missing runbook annotation must fail"
    python3 - "$RULES" "$tmp/missing_runbook.yml" <<'PY'
import sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    lines = fh.readlines()
out = []
removed = False
for ln in lines:
    if not removed and ln.lstrip().startswith("runbook:"):
        removed = True
        continue
    out.append(ln)
assert removed, "failed to remove a runbook line"
with open(sys.argv[2], "w", encoding="utf-8") as fh:
    fh.writelines(out)
PY
    if validate_structural "$tmp/missing_runbook.yml" "$METRICS" "$OPS" "$TESTS_DIR" "0" "1" >/dev/null 2>&1; then
        echo "check-alerts: selftest FAIL: missing runbook was not caught" >&2
        exit 1
    fi

    echo "check-alerts: selftest (b): unknown tsdb_* metric must fail"
    sed 's/tsdb_cluster_raft_quorum == 0/tsdb_nonexistent_mutant_metric == 0/' "$RULES" > "$tmp/unknown_metric.yml"
    if validate_structural "$tmp/unknown_metric.yml" "$METRICS" "$OPS" "$TESTS_DIR" "0" "1" >/dev/null 2>&1; then
        echo "check-alerts: selftest FAIL: unknown tsdb_* metric was not caught" >&2
        exit 1
    fi

    echo "check-alerts: selftest (c): --release must catch missing pending §14.4 alerts"
    python3 - "$RULES" "$tmp/pending_rules.yml" <<'PY'
import sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    lines = fh.readlines()
out = []
commenting = False
for ln in lines:
    if ln.lstrip().startswith("- alert: TsdbVersionsMixed") or ln.lstrip().startswith("- alert: TsdbBackupOverdue"):
        commenting = True
    elif commenting and ln.lstrip().startswith("- alert:"):
        commenting = False
    if commenting:
        out.append("# PENDING: " + ln)
    else:
        out.append(ln)
with open(sys.argv[2], "w", encoding="utf-8") as fh:
    fh.writelines(out)
PY
    local rel_err=""
    if rel_err=$(validate_structural "$tmp/pending_rules.yml" "$METRICS" "$OPS" "$TESTS_DIR" "1" "1" 2>&1); then
        echo "check-alerts: selftest FAIL: --release unexpectedly passed with pending alerts commented out" >&2
        exit 1
    fi
    case "$rel_err" in
        *"--release missing required"*TsdbVersionsMixed*TsdbBackupOverdue*) ;;
        *)
            echo "check-alerts: selftest FAIL: --release error did not name missing pending rules: $rel_err" >&2
            exit 1
            ;;
    esac

    local runner=""
    if runner=$(find_promtool_runner); then
        echo "check-alerts: selftest (d): promtool threshold & for: mutants ($runner)"
        mkdir -p "$tmp/dist/alerts" "$tmp/tests/alerts"
        cp "$TESTS_DIR"/*.test.yml "$tmp/tests/alerts/"

        # Threshold mutant: 7200 -> 720000 in TsdbSettleBacklogOverdue
        sed 's/tsdb_settle_backlog_oldest_seconds > 7200/tsdb_settle_backlog_oldest_seconds > 720000/' "$RULES" \
            > "$tmp/dist/alerts/tsdb-cluster.rules.yml"
        if (cd "$tmp" && run_promtool "$runner" "dist/alerts/tsdb-cluster.rules.yml" tests/alerts/jobs_scrub.test.yml >/dev/null 2>&1); then
            echo "check-alerts: selftest FAIL: promtool threshold mutant survived" >&2
            exit 1
        fi

        # Duration (for:) mutant: TsdbMemberDown for: 5m -> 30m
        python3 - "$RULES" "$tmp/dist/alerts/tsdb-cluster.rules.yml" <<'PY'
import sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    text = fh.read()
old = "      - alert: TsdbMemberDown\n        expr: (tsdb_cluster_member_state == 1 or tsdb_cluster_member_state == 3) and ignoring(node) (tsdb_cluster_raft_leader == 1)\n        for: 5m"
new = "      - alert: TsdbMemberDown\n        expr: (tsdb_cluster_member_state == 1 or tsdb_cluster_member_state == 3) and ignoring(node) (tsdb_cluster_raft_leader == 1)\n        for: 30m"
assert old in text
with open(sys.argv[2], "w", encoding="utf-8") as fh:
    fh.write(text.replace(old, new, 1))
PY
        if (cd "$tmp" && run_promtool "$runner" "dist/alerts/tsdb-cluster.rules.yml" tests/alerts/quorum_members.test.yml >/dev/null 2>&1); then
            echo "check-alerts: selftest FAIL: promtool for: duration mutant survived" >&2
            exit 1
        fi
        echo "check-alerts: selftest ok (structural + promtool mutants caught)"
    else
        if [ "$NO_PROMTOOL" != "1" ] && [ "${REQUIRE_PROMETHEUS:-0}" = "1" ]; then
            echo "check-alerts: selftest FAIL: no promtool and no local Prometheus image, REQUIRE_PROMETHEUS=1" >&2
            exit 1
        fi
        echo "check-alerts: promtool/podman prometheus image unavailable, skipping promtool mutant selftests (structural selftests ok)"
    fi

    echo "check-alerts: selftest (e): --release without promtool or podman must fail, --no-promtool must pass"
    local stub="$tmp/nopromtool-bin" tool
    mkdir -p "$stub"
    for tool in bash sh python3 env grep sed awk find sort head tail cat dirname mktemp rm cp mkdir tr cut wc ls basename \
        uniq xargs date sleep; do
        if command -v "$tool" >/dev/null 2>&1; then ln -sf "$(command -v "$tool")" "$stub/$tool"; fi
    done
    local rel_out rel_rc=0
    rel_out=$(env PATH="$stub" REQUIRE_PROMETHEUS= bash "$(pwd)/tools/check-alerts.sh" --release --rules "$RULES" --metrics "$METRICS" --ops "$OPS" \
        --tests-dir "$TESTS_DIR" 2>&1) || rel_rc=$?
    if [ "$rel_rc" = 0 ]; then
        echo "check-alerts: selftest FAIL: --release passed without promtool and without podman: $rel_out" >&2
        exit 1
    fi
    case "$rel_out" in
        *"PromQL unit tests did not run"*) ;;
        *)
            echo "check-alerts: selftest FAIL: --release without promtool failed for another reason: $rel_out" >&2
            exit 1
            ;;
    esac
    if ! rel_out=$(env PATH="$stub" bash "$(pwd)/tools/check-alerts.sh" --release --no-promtool --rules "$RULES" --metrics "$METRICS" --ops "$OPS" \
        --tests-dir "$TESTS_DIR" 2>&1); then
        echo "check-alerts: selftest FAIL: --release --no-promtool did not pass: $rel_out" >&2
        exit 1
    fi
}

if [ "$SELFTEST" = "1" ]; then
    run_selftest
    exit 0
fi

validate_structural "$RULES" "$METRICS" "$OPS" "$TESTS_DIR" "$RELEASE" "0"

mapfile -t test_files < <(find "$TESTS_DIR" -maxdepth 1 -name '*.test.yml' | sort)
if [ ${#test_files[@]} -eq 0 ]; then
    echo "check-alerts: FAIL: no *.test.yml files in $TESTS_DIR" >&2
    exit 1
fi

if runner=$(find_promtool_runner); then
    run_promtool "$runner" "$RULES" "${test_files[@]}"
    echo "check-alerts: promtool check/test ok ($runner)"
else
    # --release (the release gates) and REQUIRE_PROMETHEUS=1 want the PromQL unit tests to have run: a rule with an
    # expression error or wrong vector matching passes every structural check. --no-promtool is the deliberate opt-out.
    if [ "$NO_PROMTOOL" != "1" ] && { [ "$RELEASE" = "1" ] || [ "${REQUIRE_PROMETHEUS:-0}" = "1" ]; }; then
        echo "check-alerts: FAIL: no promtool and no local Prometheus image (see $IMAGE_FILE; podman pull it once), so the" \
            "PromQL unit tests did not run; --no-promtool skips them on purpose" >&2
        exit 1
    fi
    echo "check-alerts: promtool/podman prometheus image unavailable, skipping promtool check/test (structural checks ok)"
fi

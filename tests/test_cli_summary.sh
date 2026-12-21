#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# CLI tests for age-based summaries (`summarize set|get|rule add|drop|list`,
# `query --approximate`, summary notices, and `export`/`import` round-trip),
# both offline (DIR) and online (--server).
set -eu

B=${B:-build}
TSDB=$B/tsdb
TSDBD=$B/tsdbd
SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-cli-sum.XXXXXX")
SRV_PID=
cleanup() {
    if [ -n "$SRV_PID" ]; then
        kill "$SRV_PID" 2>/dev/null || true
        wait "$SRV_PID" 2>/dev/null || true
    fi
    rm -rf "$SCRATCH"
}
trap cleanup EXIT

fail() { echo "test_cli_summary: FAIL: $*" >&2; exit 1; }

DB=$SCRATCH/db
DST=$SCRATCH/dst
DUMP=$SCRATCH/sum.dump

# 1. Offline DIR: create, insert old rows (2024-01-01, well past 3d horizon), summarize set/get
"$TSDB" "$DB" create sum.temp --type float64 >/dev/null
"$TSDB" "$DB" insert sum.temp <<'EOF'
2024-01-01T00:00:00Z,10
2024-01-01T00:01:00Z,11
2024-01-01T00:02:00Z,12
2024-01-01T00:03:00Z,13
2024-01-01T00:04:00Z,14
2024-01-01T00:05:00Z,20
2024-01-01T00:06:00Z,21
2024-01-01T00:07:00Z,22
2024-01-01T00:08:00Z,23
2024-01-01T00:09:00Z,24
EOF

out=$("$TSDB" "$DB" summarize get sum.temp)
echo "$out" | grep -q "off" || fail "expected off initially, got: $out"

"$TSDB" "$DB" summarize set sum.temp --after 3d --interval 5m >/dev/null
out=$("$TSDB" "$DB" summarize get sum.temp)
echo "$out" | grep -q "after=259200000ms" || fail "expected after=259200000ms, got: $out"
echo "$out" | grep -q "interval=300000ms" || fail "expected interval=300000ms, got: $out"

# 2. Aligned query succeeds and prints summary notice on stderr
qout=$("$TSDB" "$DB" query sum.temp 2024-01-01T00:00:00Z 2024-01-01T00:10:00Z count 5m 2>"$SCRATCH/err1")
echo "$qout" | wc -l | tr -d ' ' | grep -q '^2$' || fail "expected 2 aligned buckets, got: $qout"
grep -q "rows answered from summaries: 10" "$SCRATCH/err1" || fail "missing summary notice: $(cat "$SCRATCH/err1")"

# 3. Finer unaligned query refused without --approximate
if "$TSDB" "$DB" query sum.temp 2024-01-01T00:00:00Z 2024-01-01T00:10:00Z count 1m >/dev/null 2>"$SCRATCH/err2"; then
    fail "expected unaligned query without --approximate to fail"
fi

# 4. Finer unaligned query succeeds WITH --approximate and notes (approximate)
"$TSDB" "$DB" query sum.temp 2024-01-01T00:00:00Z 2024-01-01T00:10:00Z count 1m --approximate >/dev/null 2>"$SCRATCH/err3"
grep -q "rows answered from summaries: 10 (approximate)" "$SCRATCH/err3" || fail "missing approximate notice: $(cat "$SCRATCH/err3")"

# 5. Offline rules: add, list, drop
rout=$("$TSDB" "$DB" summarize rule add --prefix "auto." --after 3d --interval 5m --volume 0)
rid=$(echo "$rout" | awk '{print $1}')
[ -n "$rid" ] || fail "missing rule id: $rout"
"$TSDB" "$DB" summarize rule list --volume 0 | grep -q "prefix:auto." || fail "rule missing in list"
"$TSDB" "$DB" summarize rule drop "$rid" --volume 0 >/dev/null
if "$TSDB" "$DB" summarize rule list --volume 0 | grep -q "prefix:auto."; then
    fail "dropped rule still listed"
fi

# 6. Export/import round-trip preserves summary policy and summarized data
"$TSDB" "$DB" export -o "$DUMP" >/dev/null
"$TSDB" "$DST" import "$DUMP" >/dev/null
out=$("$TSDB" "$DST" summarize get sum.temp)
echo "$out" | grep -q "interval=300000ms" || fail "imported series lost summary policy: $out"
qout=$("$TSDB" "$DST" query sum.temp 2024-01-01T00:00:00Z 2024-01-01T00:10:00Z count 5m 2>"$SCRATCH/err4")
echo "$qout" | wc -l | tr -d ' ' | grep -q '^2$' || fail "expected 2 imported buckets, got: $qout"
grep -q "rows answered from summaries: 10" "$SCRATCH/err4" || fail "imported query missing summary notice: $(cat "$SCRATCH/err4")"

# 7. Online (--server): summarize get/set/off/rule add/list/drop + query --approximate
"$TSDBD" --dir "$DB" --no-auth --port 0 --port-file "$SCRATCH/port" --exit-with-parent=$$ >/dev/null 2>"$SCRATCH/srv.err" &
SRV_PID=$!
for _ in $(seq 1 100); do
    [ -s "$SCRATCH/port" ] && break
    sleep 0.05
done
PORT=$(awk '{print $1}' "$SCRATCH/port")
PORT_PID=$(awk '{print $2}' "$SCRATCH/port")
[ -n "$PORT" ] || fail "tsdbd did not write port file"
[ "$PORT_PID" = "$SRV_PID" ] || fail "port-file pid ($PORT_PID) does not match tsdbd pid ($SRV_PID)"

out=$("$TSDB" summarize --server "127.0.0.1:$PORT" get sum.temp)
echo "$out" | grep -q "interval=300000ms" || fail "online get mismatch: $out"

if "$TSDB" query --server "127.0.0.1:$PORT" sum.temp 2024-01-01T00:00:00Z 2024-01-01T00:10:00Z count 1m >/dev/null 2>/dev/null; then
    fail "online unaligned query without --approximate should fail"
fi
"$TSDB" query --server "127.0.0.1:$PORT" sum.temp 2024-01-01T00:00:00Z 2024-01-01T00:10:00Z count 1m --approximate >/dev/null 2>"$SCRATCH/err5"
grep -q "(approximate)" "$SCRATCH/err5" || fail "online query missing (approximate) notice: $(cat "$SCRATCH/err5")"

rout=$("$TSDB" summarize --server "127.0.0.1:$PORT" rule add --glob "net.*" --after 3d --interval 5m --volume 0)
rid=$(echo "$rout" | awk '{print $1}')
[ -n "$rid" ] || fail "online rule add missing id: $rout"
lout=$("$TSDB" summarize --server "127.0.0.1:$PORT" rule list --volume 0)
echo "$lout" | grep -q "net\." || fail "online rule missing in list: $lout"
"$TSDB" summarize --server "127.0.0.1:$PORT" rule drop "$rid" --volume 0 >/dev/null

"$TSDB" summarize --server "127.0.0.1:$PORT" set sum.temp off >/dev/null
out=$("$TSDB" summarize --server "127.0.0.1:$PORT" get sum.temp)
echo "$out" | grep -q "off" || fail "expected off after disable, got: $out"

echo "test_cli_summary: ok"

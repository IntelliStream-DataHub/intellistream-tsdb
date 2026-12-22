#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The CLI's first, last, delta, ohlc and resample modes and --min, --max, --equals: known values, the same output from a
# database directory and from a tsdbd (--server), and arguments that make no sense refused with a message.
#
#   B=build tests/test_cli_qfeatures.sh      (make test runs it)
set -u
cd "$(dirname "$0")/.."
B=${B:-build}
dir=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-cli-qf.XXXXXX")
trap 'rm -rf "$dir"' EXIT
fail() { echo "test_cli_qfeatures: FAIL: $*" >&2; exit 1; }
. tests/cli_refuse.sh
T=1700000000000

ins() { "$B/tsdb" "$dir/db" insert "$1" >/dev/null 2>&1 || fail "insert $1"; }
"$B/tsdb" "$dir/db" create f --type float64 >/dev/null || fail "create f"
printf '%s\n' "$((T + 1000)),5" "$((T + 2000)),9" "$((T + 3000)),1" "$((T + 4000)),7" "$((T + 14000)),2" "$((T + 16000)),4" | ins f
"$B/tsdb" "$dir/db" create i --type int64 >/dev/null || fail "create i"
# a difference that needs 65 bits, and ends that a double does not hold
printf '%s\n' "$T,-9223372036854775807" "$((T + 1000)),9223372036854775807" | ins i
"$B/tsdb" "$dir/db" create s --type state >/dev/null || fail "create s"
printf '%s\n' "$T,idle" "$((T + 1000)),run" "$((T + 2000)),run" "$((T + 3000)),stop" | ins s
"$B/tsdb" "$dir/db" create b --type bool >/dev/null || fail "create b"
printf '%s\n' "$T,true" "$((T + 1000)),false" "$((T + 2000)),true" | ins b

server=
q() { # the values of a query, without the times
    if [ -n "$server" ]; then "$B/tsdb" query --server "$server" "$@" 2>/dev/null; else "$B/tsdb" "$dir/db" query "$@" 2>/dev/null; fi |
        cut -f2- | paste -sd' '
}
is() { # is WANT ARGS...
    local want=$1 got
    shift
    got=$(q "$@")
    [ "$got" = "$want" ] || fail "${server:+server: }query $*: \"$got\", not \"$want\""
}
all_checks() {
    is "5 2" f min max first 10s
    is "7 4" f min max last 10s
    is "2 2" f min max delta 10s
    is "open	high	low	close 5	9	1	7 2	4	2	4" f min max ohlc 10s
    is "-1" f min max delta
    is "18446744073709551614" i min max delta
    is "-9223372036854775807" i min max first
    is "idle" s min max first
    is "stop" s min max last
    is "5 7" f min max raw --min 4.5 --max 8
    is "7 5" f min max raw --min 4.5 --max 8 --desc
    is "9" f min max raw --min 8
    is "3" f min max count --max 4
    is "4 7" f min max last 10s --min 3 --max 9 --desc --limit 2
    is "9" f min max raw --equals 9
    is "9223372036854775807" i min max raw --min 9223372036854775807
    is "run run" s min max raw --equals run
    is "" s min max raw --equals nosuchstate
    is "2" b min max count --equals true
    is "" f min max raw --min 8 --max 4
    is "\\N 5 9 1 7 7" f $T $((T + 6000)) resample 1s
    is "9 5 1 4 7" f $((T + 2000)) $((T + 4001)) resample 500ms --linear
    is "7 \\N \\N" f $((T + 4000)) $((T + 7000)) resample 1s --method linear --max-gap 5s
    is "idle run run stop stop" s $T $((T + 5000)) resample 1s
}
all_checks
for m in previous nearest linear pchip akima; do
    q f $T $((T + 20000)) resample 250ms --method $m >"$dir/$m"
    [ -s "$dir/$m" ] || fail "resample --method $m printed nothing"
done

"$B/tsdbd" --dir "$dir/db" --no-auth --port 0 --port-file "$dir/port" --exit-with-parent=$$ >/dev/null 2>"$dir/srv.err" &
srv=$!
for _ in $(seq 1 600); do
    [ -s "$dir/port" ] && break
    sleep 0.05
done
read -r port pid _ <"$dir/port" || fail "tsdbd did not start: $(cat "$dir/srv.err")"
[ "$pid" = "$srv" ] || fail "the port file is of pid $pid, not $srv"
server=127.0.0.1:$port
all_checks
for m in previous nearest linear pchip akima; do
    [ "$(q f $T $((T + 20000)) resample 250ms --method $m)" = "$(cat "$dir/$m")" ] || fail "resample --method $m differs on the server"
done
kill "$srv"
wait "$srv" || fail "tsdbd ended with status $?"
server=

no() { # refused with a message, not a crash and not an answer
    "$B/tsdb" "$dir/db" query "$@" >"$dir/out" 2>"$dir/stderr"
    local rc=$?
    [ "$rc" -ne 0 ] || fail "query $* accepted"
    cli_refusal_ok "$rc" "$dir/stderr" "tsdb" || fail "query $*: status $rc, stderr '$(head -c 200 "$dir/stderr")'"
}
no f min max raw --min x
no f min max raw --min nan
no i min max raw --min 1.5
no f min max raw --equals 1 --min 0
no s min max raw --min idle
no b min max raw --equals 2
no f min max twa 10s --min 1
no f min max resample 1s --min 1
no f min max resample
no f min max resample 0s
no f min max resample 1s --method cubic
no f min max raw --method linear
no s min max delta
no s min max ohlc
no s $T $((T + 5000)) resample 1s --linear
echo "test_cli_qfeatures: ok"

#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# A part file cut short under a running tsdbd's mapping (a bad sector, a file on NFS that went away under it): the
# query that reads it gets TSDB_ERR_IO, and tsdbd lives on: the part's other days, the other volume and a later
# request on the same connection answer, the log names the part, and SIGTERM ends it with status 0 (src/busguard.c).
# Without the guard the first read of the cut pages raises SIGBUS and the whole server dies.
#
#   B=build TSDBD_IO=epoll tests/test_busguard_server.sh [SCRATCH]      (make test-net runs it per IO backend)
set -u
cd "$(dirname "$0")/.."
B=${B:-build}
TSDBD=${TSDBD:-$B/tsdbd}
IO=${TSDBD_IO:-epoll}
dir=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-busguard-srv.XXXXXX")
errors=0
pid=
fail() { echo "test_busguard_server ($IO): FAIL: $*" >&2; errors=$((errors + 1)); }
cleanup() {
    [ -n "$pid" ] && [ "$pid" -gt 1 ] && kill "$pid" 2>/dev/null
    [ "$errors" = 0 ] && rm -rf "$dir"
}
trap cleanup EXIT
t() { "$B/tsdb" "$dir/db" "$@"; }
db=$dir/db
vol=$dir/vol
DAY=86400000
T1=$((100 * DAY))
T2=$((101 * DAY))
N=20000
rows() { seq 0 $((N - 1)) | awk -v t0="$1" '{print t0 + $1 * 1000 "," ($1 % 977) * 0.25}'; }

mkdir "$vol" || exit 1
t create a >/dev/null || { fail "create a"; exit 1; }
t volume add "$vol" >/dev/null || { fail "volume add"; exit 1; }
t create b "$vol" >/dev/null || { fail "create b in the volume"; exit 1; }
rows $T1 | t insert a >/dev/null 2>>"$dir/ins.log" || { fail "insert a, day 1"; exit 1; }
day1=$(cd "$db" && ls p*.part 2>/dev/null)
[ "$(echo "$day1" | grep -c .)" = 1 ] || { fail "want one part of day 1 in the root, have: $(ls "$db")"; exit 1; }
rows $T2 | t insert a >/dev/null 2>>"$dir/ins.log" || { fail "insert a, day 2"; exit 1; }
rows $T1 | t insert b >/dev/null 2>>"$dir/ins.log" || { fail "insert b"; exit 1; }
ls "$vol"/p*.part >/dev/null 2>&1 || { fail "no part in the volume: $(ls "$vol")"; exit 1; }
size=$(wc -c <"$db/$day1" | tr -d ' ')
[ "$size" -gt 16384 ] || { fail "the day-1 part is only $size bytes"; exit 1; }

# under AddressSanitizer (make asan) its own SIGBUS handler would take the fault before tsdbd's guard sees it
export ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}handle_sigbus=0"
me=${BASHPID:-$$} # this line runs in the main shell, where $$ is the same pid (bash 3.2 has no BASHPID)
"$TSDBD" --dir "$db" --no-auth --io "$IO" --port 0 --port-file "$dir/port" --exit-with-parent=$me \
    >"$dir/d.log" 2>&1 &
pid=$!
for _ in $(seq 100); do [ -s "$dir/port" ] && break; kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
[ -s "$dir/port" ] || { fail "tsdbd did not start: $(tail -3 "$dir/d.log")"; exit 1; }
read -r PORT FPID _ <"$dir/port"
[ "$FPID" = "$pid" ] || { fail "the port file names pid $FPID, not the tsdbd we started ($pid)"; exit 1; }
q() { "$B/busguard-client" 127.0.0.1 "$PORT" "$@" 2>>"$dir/c.log"; }

# all of it answers before the cut (and the parts are mapped)
[ "$(q a $T1 $T2)" = "0 $N" ] || fail "day 1 before the cut: $(q a $T1 $T2)"

# cut to its first page (dd truncates at the seek offset; GNU truncate is not on macOS)
dd if=/dev/null of="$db/$day1" bs=4096 seek=1 2>/dev/null || { fail "truncate"; exit 1; }
[ "$(wc -c <"$db/$day1" | tr -d ' ')" = 4096 ] || { fail "the part was not cut to 4096 bytes"; exit 1; }
out=$(q a $T1 $T2)
rc=$?
[ $rc = 0 ] || fail "the query of the cut part got no answer (status $rc): $(tail -2 "$dir/c.log")"
[ "${out%% *}" = -1 ] || fail "the query of the cut part: '$out', want TSDB_ERR_IO (-1)"
kill -0 "$pid" 2>/dev/null || fail "tsdbd died: $(tail -3 "$dir/d.log")"
[ "$(q a $T2 $((T2 + DAY)))" = "0 $N" ] || fail "day 2 of the same series after the fault"
[ "$(q b $T1 $T2)" = "0 $N" ] || fail "the other volume after the fault"
out=$(q a $T1 $T2)
[ "${out%% *}" = -1 ] || fail "the second query of the cut part: '$out', want TSDB_ERR_IO again"
grep -q "$day1" "$dir/d.log" || fail "the log does not name the part $day1: $(tail -3 "$dir/d.log")"
kill -0 "$pid" 2>/dev/null || fail "tsdbd died after the fault: $(tail -3 "$dir/d.log")"

kill -TERM "$pid" 2>/dev/null
wait "$pid"
st=$?
pid=
[ "$st" = 0 ] || fail "tsdbd exit status $st after SIGTERM, want 0: $(tail -3 "$dir/d.log")"

[ "$errors" = 0 ] && echo "test_busguard_server ($IO): ok"
exit $((errors != 0))

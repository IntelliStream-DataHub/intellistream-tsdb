#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# tsdbd's client RDMA path (RDMA_UPGRADE, rdma_activate, rdma_step), which no other test runs: build/tsdbd-rdmafake
# serves on the fake fabric of tests/plr_fake.h and a client thread of the same process (tests/tsdbd_rdmafake.h)
# opens connections that end in ways a server must survive. Each mode runs on the event loop of TSDBD_IO (epoll and
# io_uring: they free a connection at different moments) and must end with the server alive, answering, exiting 0 on
# SIGTERM and printing no sanitizer report (the run under `make asan` is what finds a connection freed twice or used
# after its free: without a sanitizer a double free aborts, a use after free usually goes unnoticed).
#
#   upgradebytes  bytes pipelined behind RDMA_UPGRADE: the connection cannot switch to RDMA and is closed, once
#   badframe      a frame of 0xffffffff bytes after RDMA_READY: the connection ends inside the RDMA step
#   unread        140 KB of replies unread for 5 s with --send-timeout 2: no more than a socket buffer's worth, kept as over TCP
#   unreadbig     520 KB of replies unread: more than that, still closed by the send window
#
#   B=build TSDBD_IO=epoll tests/test_rdma_server.sh [scratch dir]      (make test runs it through test-net)
set -u
cd "$(dirname "$0")/.."
B=${B:-build}
BIN=${TSDBD_RDMAFAKE:-$B/tsdbd-rdmafake}
IOS=${TSDBD_IO:-"uring epoll"}
CONNS=${RDMAFAKE_CONNS:-60}
if [ ! -x "$BIN" ]; then
    echo "test_rdma_server: skipped ($BIN is not built: needs TSDB_TEST_HOOKS and the verbs transport)"
    exit 0
fi
dir=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-rdmasrv.XXXXXX") || exit 1
me=$BASHPID
errors=0
fail() { echo "test_rdma_server: FAIL: $*" >&2; errors=$((errors + 1)); }
alive() {
    local st
    st=$(ps -o stat= -p "$1" 2>/dev/null)
    [ -n "$st" ] && [ "${st#Z}" = "$st" ]
}
cleanup() {
    [[ "${pid:-}" =~ ^[0-9]+$ ]] && [ "$pid" -gt 1 ] && alive "$pid" && kill -9 "$pid" 2>/dev/null
    rm -rf "$dir"
}
trap cleanup EXIT

for io in $IOS; do
    for mode in upgradebytes badframe concurrent concurrent0 tcpbusy unread unreadbig; do
        name="$io/$mode"
        d="$dir/$io-$mode"
        mkdir -p "$d"
        n=$CONNS
        rmode=$mode
        poll_us=50
        case $mode in
            unread*) n=1 ;; # these wait for the send window, seconds each
            concurrent) n=8 ;;
            concurrent0) n=8; rmode=concurrent; poll_us=0 ;; # pure CQ-arm interrupt path + worker-direct TX
            tcpbusy) n=4 ;; # RDMA clients pausing/resuming while 4 streaming TCP clients saturate the event loop
        esac
        TSDB_RDMAFAKE="$rmode:$n" "$BIN" --no-config --dir "$d/db" --no-auth --io "$io" --port 0 \
            --port-file "$d/port" --exit-with-parent="$me" --client-rdma on --client-rdma-pool-mb 4 \
            --client-rdma-poll-us "$poll_us" --send-timeout 2 > "$d/log" 2>&1 &
        pid=$!
        done_line=""
        for ((i = 0; i < 1200; i++)); do
            done_line=$(grep -a 'rdmafake: peer done' "$d/log" 2>/dev/null)
            [ -n "$done_line" ] && break
            alive "$pid" || break
            sleep 0.1
        done
        if ! alive "$pid"; then
            wait "$pid" 2>/dev/null
            fail "$name: tsdbd ended before the client thread was through (exit $?): $(grep -a -m3 'ERROR\|Sanitizer\|double\|free()\|rdmafake' "$d/log" | tr '\n' '|')"
            continue
        fi
        [ -n "$done_line" ] || fail "$name: the client thread did not finish in 120 s: $(tail -3 "$d/log" | tr '\n' '|')"
        case "$done_line" in
        *"ok=$n of $n"*) ;;
        *) [ -z "$done_line" ] || fail "$name: $done_line (want every connection to end as the mode says)" ;;
        esac
        kill "$pid" 2>/dev/null
        for ((i = 0; i < 100; i++)); do alive "$pid" || break; sleep 0.1; done
        if alive "$pid"; then
            fail "$name: tsdbd did not stop on SIGTERM"
            kill -9 "$pid" 2>/dev/null
        fi
        wait "$pid" 2>/dev/null
        rc=$?
        [ $rc = 0 ] || fail "$name: tsdbd exit status $rc after SIGTERM"
        if grep -aEq '(ERROR|WARNING|SUMMARY): [A-Za-z]+Sanitizer|runtime error:' "$d/log"; then
            fail "$name: sanitizer report: $(grep -aE -m2 '(ERROR|WARNING|SUMMARY): [A-Za-z]+Sanitizer|runtime error:' "$d/log" | tr '\n' '|')"
        fi
        echo "  $name: $done_line"
    done
done
if [ $errors -gt 0 ]; then
    echo "test_rdma_server: $errors failure(s); logs in $dir" >&2
    trap - EXIT
    exit 1
fi
echo "test_rdma_server: ok"

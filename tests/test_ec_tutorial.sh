#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Runs the erasure-coded cluster tutorial's command block (docs/cluster-ec-tutorial.md) word for word
# and verifies settling, 2-node crash survival + parity verify, recovery, and 7th-node expansion.
#
#   B=build IO=epoll tests/test_ec_tutorial.sh [scratch dir]
set -u
cd "$(dirname "$0")/.."
B=${B:-build}
DOC=${DOC:-docs/cluster-ec-tutorial.md}

# Needs a tsdbd with the erasure codec: the Makefile skips this test without one (NO_EC=1, other CPUs than x86-64).

scratch=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-ect.XXXXXX") || exit 1
D=$scratch/c
cleanup() {
    for n in 1 2 3 4 5 6 7; do
        if [ -s "$D/n$n/pid" ]; then
            pid=$(cat "$D/n$n/pid")
            case $pid in ''|*[!0-9]*|0|1) pid= ;; esac
            if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
                kill "$pid" 2>/dev/null || true
                for _ in $(seq 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
                if kill -0 "$pid" 2>/dev/null; then kill -9 "$pid" 2>/dev/null || true; fi
            fi
        fi
    done
    rm -rf "$scratch"
}
trap cleanup EXIT

fail() {
    echo "test_ec_tutorial: FAIL: $*" >&2
    echo "--- last output ---" >&2
    tail -n 50 "$scratch/out" >&2
    for n in 1 2 3 4 5 6 7; do
        if [ -f "$D/n$n/log" ]; then echo "--- n$n/log ---" >&2; tail -n 10 "$D/n$n/log" >&2; fi
    done
    exit 1
}

awk '/^<!-- ec-tutorial:/ { want = 1; next }
     want && /^```sh$/ { inblock = 1; next }
     inblock && /^```$/ { exit }
     inblock { print }' "$DOC" > "$scratch/block.orig"
[ -s "$scratch/block.orig" ] || { echo "test_ec_tutorial: FAIL: no tutorial block in $DOC" >&2; exit 1; }

for pat in 'D=/tmp/tsdb-ec-tutorial' '--port $(port $1)' '--peer-port $(pport $1)' \
           'port() { echo 1718$1; }' 'pport() { echo 1719$1; }'; do
    grep -qF -- "$pat" "$scratch/block.orig" || { echo "test_ec_tutorial: FAIL: block missing: $pat" >&2; exit 1; }
done

stray=$(grep -E '171[89][0-9]' "$scratch/block.orig" | grep -v '# ports' || true)
[ -z "$stray" ] || { echo "test_ec_tutorial: FAIL: port written outside '# ports': $stray" >&2; exit 1; }

io_rewrite='s#^    io=""; \[ "\$1" -gt 2 \] && io="--io epoll"$#    io=""; [ "$1" -gt 2 ] \&\& io="--io epoll"#'
if [ "${IO:-}" = "epoll" ]; then
    io_rewrite='s#^    io=""; \[ "\$1" -gt 2 \] && io="--io epoll"$#    io="--io epoll"#'
fi

sed -e 's#^make$#: already built#' \
    -e "s#^D=/tmp/tsdb-ec-tutorial\$#D=$D#" \
    -e 's#--port \$(port \$1)#--port 0#' \
    -e 's#--peer-port \$(pport \$1)#--peer-port 0 --port-file $D/n$1/port --exit-with-parent=$$#' \
    -e 's#^pport() { echo 1719\$1; }#pport() { cut -d" " -f4 $D/n$1/port 2>/dev/null; }#' \
    -e 's#^port() { echo 1718\$1; }#port() { cut -d" " -f1 $D/n$1/port; }#' \
    -e "$io_rewrite" \
    -e 's#^build/tsdbc-bench load .*$#&; : > $D/n$leads/nvme/v1/tmp_0_0.ec#' \
    -e "s#^\\(build/\\)#$B/#" \
    -e "s#\\([ <(]\\)build/#\\1$B/#g" "$scratch/block.orig" > "$scratch/block.sh"

# The line above leaves a settle's temporary file in the leader's directory: the block's wait must not take it for a part.
grep -qF 'nvme/v1/tmp_0_0.ec' "$scratch/block.sh" || fail "block has no line to plant the temporary .ec file after"

! grep -q '1718\$1\|1719\$1\|/tmp/tsdb-ec-tutorial' "$scratch/block.sh" \
    || fail "block still names a fixed port or /tmp/tsdb-ec-tutorial after rewrite"

if command -v timeout >/dev/null 2>&1; then limit=(timeout 300)
elif command -v gtimeout >/dev/null 2>&1; then limit=(gtimeout 300)
else limit=(perl -e 'alarm 300; exec @ARGV' --); fi

if ! "${limit[@]}" bash -e "$scratch/block.sh" > "$scratch/out" 2>&1; then
    fail "the EC tutorial block stopped with an error"
fi

out=$(cat "$scratch/out")
for want in \
    "plan: create cluster (dry run" \
    "6 nodes, ec=4+2" \
    "created volume archive (number 1, ec=4+2)" \
    "state: ONLINE" \
    "killing two EC stripe nodes:" \
    "state: DEGRADED" \
    "2 node(s) down" \
    "7/7" \
    "21/21" \
    "rebuild_mb_s 300->400" \
    "hold released"; do
    case $out in *"$want"*) ;; *) fail "tutorial output missing expected '$want'" ;; esac
done

# a settled part's file, not the tutorial's own words about .ec parts
printf '%s\n' "$out" | grep -Eq '/v1/p[0-9_]+\.ec$' || fail "no .ec part was listed on the leader"

echo "test_ec_tutorial: ok"

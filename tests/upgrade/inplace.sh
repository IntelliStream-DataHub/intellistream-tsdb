#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# In-place maintenance window of a peer-protocol-only change (docs/cluster-operations.md "Format change" step 3, first
# bullet; docs/design-cluster-data.md 14.2): the same state directories and peer ports, every server stopped and started
# again on the build that moved the compat triple, then `tsdb cluster upgrade finish`.
#
#   1. Three witnesses form a cluster on the base build; all are stopped and started on the bump build (kind `peer`,
#      or `levelpeer`, which raises META_LEVEL as well: the entry of finish then carries both ops). Node 3 is started
#      last, after finish was tried.
#   2. Before finish: the members run the new triple, the cluster still records the old one. `upgrade check` against
#      the old build must not say "rolling upgrade possible" (the running peers would refuse that build at HELLO), and
#      `node prepare` must not be held for a build of the recorded triple (the CLI says so before it asks the server:
#      the server's own refusal of the same is a second line of defence that this script does not reach).
#   3. `upgrade finish` while node 3 has not reported the new triple exits 1 naming node 3 and records nothing (a
#      member that is not heard must not let the record move); `--without 3` is not tried. Once node 3 runs the new
#      build, finish exits 0 and records the new triple; a second finish has nothing to do.
#   4. `upgrade check --to` the running build exits 0, `node prepare --to` the running build is accepted (and
#      cancelled), `upgrade check --to` the old build exits 3 (a maintenance window).
#
# Usage: tests/upgrade/inplace.sh [SCRATCH_DIR] [BASE_DIR] [UPGRADE_DIR] [KIND]   (KIND: peer, the default, or levelpeer)
set -u
cd "$(dirname "$0")/../.."

SCRATCH_ROOT=${1:-${TMPDIR:-/tmp}}
BASE_DIR=${2:-build-upgrade-base}
UPGRADE_DIR=${3:-build-upgrade}
KIND=${4:-peer}
NEW=$UPGRADE_DIR/$KIND
S=$(mktemp -d "$SCRATCH_ROOT/upgrade-inplace.XXXXXX")
me=${BASHPID:-$(exec sh -c 'echo $PPID')}
declare -a P PP
fails=0
LIVE='1 2 3' # the members leader_cmd asks

cleanup() {
    for i in 1 2 3; do [ -n "${P[$i]:-}" ] && kill "${P[$i]}" 2>/dev/null; done
    wait 2>/dev/null
    rm -rf "${S:?}"
}
trap cleanup EXIT

fail() { echo "inplace: FAIL: $*" >&2; fails=$((fails + 1)); }

for b in "$BASE_DIR/tsdbd" "$BASE_DIR/tsdb" "$NEW/tsdbd" "$NEW/tsdb"; do
    [ -x "$b" ] || { echo "inplace: missing $b (make upgrade-base upgrade-build-peer upgrade-build-levelpeer)" >&2; exit 2; }
done
"$BASE_DIR/tsdb" cluster secret "$S/sec" >/dev/null || { echo "inplace: cannot make a secret" >&2; exit 2; }

start() { # binary index peer-port
    mkdir -p "$S/n$2/state"
    rm -f "$S/n$2/port"
    "$1" --cluster --witness --no-auth --io epoll --state-dir "$S/n$2/state" --cluster-secret-file "$S/sec" \
        --listen 127.0.0.1 --port 0 --peer-port "$3" --port-file "$S/n$2/port" --exit-with-parent=$me \
        >>"$S/n$2.log" 2>&1 &
    P[$2]=$!
    local k
    for k in $(seq 200); do
        [ -s "$S/n$2/port" ] && break
        kill -0 "${P[$2]}" 2>/dev/null || { echo "inplace: n$2 exited: $(tail -n 3 "$S/n$2.log")" >&2; exit 2; }
        sleep 0.1
    done
    [ -s "$S/n$2/port" ] || { echo "inplace: n$2 wrote no port file" >&2; exit 2; }
    read -r a b c d <"$S/n$2/port"
    PP[$2]=${d:-$a}
}

# run a leader-only command (`GROUP SUB ARGS...`, the peer goes after SUB) against each member until one is the Raft leader; sets rc and out
leader_cmd() {
    local i k
    for k in $(seq 100); do # a condition wait: a restarted group needs a moment to elect its leader
        for i in $LIVE; do
            out=$("$NEW/tsdb" cluster "$1" "$2" "127.0.0.1:${PP[$i]}" "${@:3}" --secret-file "$S/sec" 2>&1)
            rc=$?
            printf '%s' "$out" | grep -q "not the Raft leader" || return 0
        done
        sleep 0.3
    done
}

triple_of() { "$1" --compat | awk '{ print $2 " " $3 " " $4 }'; }

# wait (bounded) until $2 members of `upgrade status` are UP and report triple $3 ("" = any)
await_members() { # cli count triple
    local k out n
    for k in $(seq 300); do
        out=$("$1" cluster upgrade status "$A" --secret-file "$S/sec" 2>/dev/null)
        n=$(printf '%s\n' "$out" | awk -v want=" $3 " -v any="${3:-}" '$1 ~ /^[0-9]+$/ && tolower($2) == "up" && (any == "" || index($0, want)) { c++ } END { print c + 0 }')
        [ "$n" -ge "$2" ] && return 0
        sleep 0.2
    done
    return 1
}

for i in 1 2 3; do start "$BASE_DIR/tsdbd" $i 0; done
A=127.0.0.1:${PP[1]}
"$BASE_DIR/tsdb" cluster init "$A" --secret-file "$S/sec" --node-timeout-ms 2000 --heartbeat-ms 200 >/dev/null 2>&1 \
    || { echo "inplace: cluster init failed" >&2; exit 2; }
for i in 2 3; do
    "$BASE_DIR/tsdb" cluster node add "$A" 127.0.0.1:${PP[$i]} --secret-file "$S/sec" >/dev/null 2>&1 \
        || { echo "inplace: node add $i failed" >&2; exit 2; }
done
await_members "$BASE_DIR/tsdb" 3 "" || { echo "inplace: the base cluster did not form" >&2; exit 2; }

old_t=$(triple_of "$BASE_DIR/tsdbd")
new_t=$(triple_of "$NEW/tsdbd")
[ "$old_t" != "$new_t" ] || { echo "inplace: the bump build has the base triple ($new_t)" >&2; exit 2; }

echo "== window: stop all, start all on $new_t (was $old_t)"
for i in 1 2 3; do kill "${P[$i]}"; done
for i in 1 2 3; do wait "${P[$i]}"; done
LIVE='1 2'
for i in 1 2; do start "$NEW/tsdbd" $i "${PP[$i]}"; done
await_members "$NEW/tsdb" 2 "$new_t" || { echo "inplace: the members did not report $new_t" >&2; exit 2; }

# 2. members run the new triple, the record is still the old one
out=$("$NEW/tsdb" cluster upgrade check "$A" --to "$BASE_DIR/tsdbd" --secret-file "$S/sec" 2>&1)
rc=$?
[ $rc -ne 0 ] || fail "before finish, upgrade check --to the old build exited 0: $out"
printf '%s' "$out" | grep -q "rolling upgrade possible" && fail "before finish, upgrade check --to the old build says rolling upgrade possible"
printf '%s' "$out" | grep -q "upgrade finish" || fail "before finish, upgrade check does not point at upgrade finish: $out"

# node prepare for a build of the recorded triple is held back with the pointer to finish
leader_cmd node prepare 2 --to "$BASE_DIR/tsdbd" --for 1m
[ $rc -ne 0 ] || fail "before finish, node prepare --to the old build exited 0: $out"
printf '%s' "$out" | grep -q "upgrade finish" || fail "before finish, node prepare does not point at upgrade finish: $out"

# 3. finish refuses while node 3 has not reported the new triple, then records it
leader_cmd upgrade finish
[ $rc -eq 1 ] || fail "upgrade finish with node 3 not started exited $rc, expected 1: $out"
printf '%s' "$out" | grep -q "node 3 has not reported" || fail "upgrade finish does not name node 3: $out"
out=$("$NEW/tsdb" cluster upgrade status "$A" --secret-file "$S/sec" 2>&1)
printf '%s\n' "$out" | grep -q "^cluster compat: *$old_t\$" || fail "the refused finish moved the record: $out"
LIVE='1 2 3'
start "$NEW/tsdbd" 3 "${PP[3]}"
await_members "$NEW/tsdb" 3 "$new_t" || { echo "inplace: node 3 did not report $new_t" >&2; exit 2; }
leader_cmd upgrade finish
[ $rc -eq 0 ] || fail "upgrade finish exited $rc: $out"
out=$("$NEW/tsdb" cluster upgrade status "$A" --secret-file "$S/sec" 2>&1)
printf '%s\n' "$out" | grep -q "^cluster compat: *$new_t\$" || fail "the cluster does not record $new_t after finish: $out"
leader_cmd upgrade finish
[ $rc -eq 0 ] || fail "a second upgrade finish exited $rc: $out"

# 4. rolling upgrades work again, and only for builds of the new triple
out=$("$NEW/tsdb" cluster upgrade check "$A" --to "$NEW/tsdbd" --secret-file "$S/sec" 2>&1)
rc=$?
[ $rc -eq 0 ] || fail "after finish, upgrade check --to the running build exited $rc: $out"
leader_cmd node prepare 2 --to "$NEW/tsdbd" --for 1m
if [ $rc -ne 0 ]; then
    fail "after finish, node prepare --to the running build exited $rc: $out"
else
    { leader_cmd node prepare 2 --cancel; [ $rc -eq 0 ]; } || fail "node prepare --cancel failed"
fi
out=$("$NEW/tsdb" cluster upgrade check "$A" --to "$BASE_DIR/tsdbd" --secret-file "$S/sec" 2>&1)
rc=$?
[ $rc -eq 3 ] || fail "after finish, upgrade check --to the old build exited $rc, expected 3: $out"

if [ $fails -ne 0 ]; then
    echo "inplace: $fails check(s) failed; logs under $S" >&2
    trap - EXIT
    for i in 1 2 3; do kill "${P[$i]}" 2>/dev/null; done
    wait 2>/dev/null
    exit 1
fi
echo "inplace: ok ($KIND window: finish records $new_t, check/prepare follow it)"

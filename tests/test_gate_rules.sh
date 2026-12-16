#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The judging rules of the weekly gate and the cluster gate, against stub results (the way tests/test_release_gates_rules.sh
# tests release-gates): which exit code of a cell is rerun (INCONCLUSIVE only, twice), what makes a summary red (a failed cell,
# a lane that never finished or never started, a SKIPPED cell or step), that reruns are counted, and that a batch of mutant
# targets fails when one target fails. A summary that says green while a suite failed is the one failure a gate must not have.
#
#   tests/test_gate_rules.sh [scratch dir]
set -u
# the gate scripts are bash 4.3+ (associative arrays, wait -n) and GNU tools: a developer Mac runs neither them nor this test
[ "$(uname -s)" = Darwin ] && { echo "test_gate_rules: skipped on macOS (the gates run on Linux)"; exit 0; }
cd "$(dirname "$0")/.." || exit 2
ROOT=$PWD
T=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-gate-rules.XXXXXX") || exit 2
trap 'command rm -rf "${T:?}"' EXIT
fails=0
bad() { echo "test_gate_rules: FAIL: $*" >&2; fails=$((fails + 1)); }
CG=$ROOT/tools/cluster-gate.sh
WG=$ROOT/tools/weekly-gate.sh

# 1. which exit code is rerun: 3 (INCONCLUSIVE) at attempt 0 and 1, never at 2, never 1 (VIOLATION) or 2 (harness failure) or 0
for case in "3 0 rerun" "3 1 rerun" "3 2 final" "1 0 final" "1 1 final" "2 0 final" "2 1 final" "0 0 final"; do
    set -- $case
    got=$("$CG" --judge "$1" "$2")
    [ "$got" = "$3" ] || bad "cluster-gate --judge $1 $2: want $3, got $got"
done

# stub results of a cluster gate: dir/PFX-LANE/{out,rc}
mkcg() { # result dir, then lane specs "lane:line;line;..."
    local d=$1; shift; rm -rf "$d"; mkdir -p "$d"
    local l
    for l in "$@"; do
        local name=${l%%:*} lines=${l#*:}
        mkdir -p "$d/p-$name"; printf '%s\n' "$lines" | tr ';' '\n' > "$d/p-$name/out"; echo 0 > "$d/p-$name/rc"
    done
}
cg_sum() { CG_RESULTS=$1 "$CG" --summary p "${@:2}" 2>&1; }
OKC='CELL a rc=0 t=1s seed=1 io=epoll :: ;LANE 1 done: pass=1 fail=0 skip=0 reruns=0 seed_base=1'
mkcg "$T/c1" "1:$OKC" "2:$OKC"
out=$(cg_sum "$T/c1") || bad "cluster summary: two clean lanes are not green: $out"
mkcg "$T/c2" "1:$OKC" "2:CELL b rc=1 t=1s seed=1 io=epoll :: VIOLATION x;LANE 2 done: pass=0 fail=1 skip=0"
out=$(cg_sum "$T/c2") && bad "cluster summary: a failed cell is green"
case $out in *"FAIL (p-2)"*) ;; *) bad "cluster summary: the failed cell is not named: $out";; esac
# a failure's own diagnostic may say " rc=0 " or " SKIP ": only what stands before " :: " judges the cell
mkcg "$T/c8" "1:$OKC" "2:CELL g rc=1 t=1s seed=1 io=epoll :: FAIL: mutant survived rc=0 expected 1 SKIP;LANE 2 done: pass=0 fail=1 skip=0"
out=$(cg_sum "$T/c8") && bad "cluster summary: a failed cell whose text says rc=0 is green: $out"
case $out in *"failed=1"*) ;; *) bad "cluster summary: a failed cell whose text says rc=0 is not counted failed: $out";; esac
mkcg "$T/c3" "1:$OKC" "2:CELL c rc=0 t=1s seed=1 io=epoll :: ;CELL d SKIP no erasure codec in this build;LANE 2 done: pass=1 fail=0 skip=1"
out=$(cg_sum "$T/c3") && bad "cluster summary: a SKIPPED cell is green"
case $out in *"SKIPPED (p-2) CELL d"*) ;; *) bad "cluster summary: the skipped cell is not listed: $out";; esac
out=$(cg_sum "$T/c3" --allow-skip) || bad "cluster summary: --allow-skip does not accept a skip: $out"
out=$(CG_ALLOW_SKIP=1 cg_sum "$T/c3") || bad "cluster summary: CG_ALLOW_SKIP=1 does not accept a skip: $out"
mkcg "$T/c4" "1:$OKC" "2:CELL e rc=0 t=1s seed=1 io=epoll :: "   # no LANE done line: the lane died
out=$(cg_sum "$T/c4") && bad "cluster summary: a lane that never finished is green"
mkcg "$T/c5" "1:$OKC"; echo "1 2" > "$T/c5/p.expected"
out=$(cg_sum "$T/c5") && bad "cluster summary: a lane that never started is green"
case $out in *"NEVER STARTED: lane 2"*) ;; *) bad "cluster summary: the missing lane is not named: $out";; esac
mkcg "$T/c6" "1:ATTEMPT f rc=3 t=1s seed=1 io=epoll :: INCONCLUSIVE;ATTEMPT f rc=3 t=1s seed=1001 io=epoll :: INCONCLUSIVE;CELL f rc=0 t=1s seed=2001 io=epoll :: ;LANE 1 done: pass=1 fail=0 skip=0 reruns=2"
out=$(cg_sum "$T/c6") || bad "cluster summary: a cell that passed after reruns is not green: $out"
case $out in *"reruns=2"*) ;; *) bad "cluster summary: the reruns are not counted: $out";; esac
mkdir -p "$T/c7"; out=$(cg_sum "$T/c7") && bad "cluster summary: no lane at all is green"

# 2. the weekly gate's summary over stub steps: dir/PFX-s-NAME/{out,rc}
mkwg() { local d=$1; shift; rm -rf "$d"; mkdir -p "$d"; local s
    for s in "$@"; do local name=${s%%:*} rest=${s#*:}; local rc=${rest%%:*} lines=${rest#*:}
        mkdir -p "$d/p-s-$name"; printf '%s\n' "$lines" | tr ';' '\n' > "$d/p-s-$name/out"; echo "$rc" > "$d/p-s-$name/rc"; done; }
wg_sum() { WG_RESULTS=$1 "$WG" --summary p "${@:2}" 2>&1; }
mkwg "$T/w1" "a:0:STEP a rc=0 t=1s" "b:0:STEP b rc=0 t=2s"
out=$(wg_sum "$T/w1") || bad "weekly summary: two passed steps are not green: $out"
mkwg "$T/w2" "a:0:STEP a rc=0 t=1s" "b:0:STEP b rc=1 t=2s;MUTANTS x FAILED"
out=$(wg_sum "$T/w2") && bad "weekly summary: a failed step is green"
case $out in *"FAIL b"*) ;; *) bad "weekly summary: the failed step is not named: $out";; esac
mkwg "$T/w3" "a:0:STEP a rc=0 t=1s" "b:0:SKIPPED test-pulsar: no mvn or java;STEP b rc=0 t=2s"
out=$(wg_sum "$T/w3") && bad "weekly summary: a SKIPPED step is green"
case $out in *"SKIPPED b: SKIPPED test-pulsar"*) ;; *) bad "weekly summary: the skipped step is not listed: $out";; esac
out=$(wg_sum "$T/w3" --allow-skip) || bad "weekly summary: --allow-skip does not accept a skip: $out"
mkwg "$T/w4" "a:0:STEP a rc=0 t=1s" "b:0:STEP b rc=0 t=2s"; echo "a b c" > "$T/w4/p.steps"
out=$(wg_sum "$T/w4") && bad "weekly summary: a step that never started is green"
case $out in *"NEVER STARTED c"*) ;; *) bad "weekly summary: the missing step is not named: $out";; esac
mkwg "$T/w5" "a:0:STEP a rc=0 t=1s"; mkdir -p "$T/w5/p-s-b"   # a job with no rc: running or dead
out=$(wg_sum "$T/w5") && bad "weekly summary: a step with no result is green"
mkwg "$T/w6" "a:1:STEP a rc=0 t=1s"
out=$(wg_sum "$T/w6") && bad "weekly summary: a job that exited non-zero is green"
# the cluster lanes were started (p-cluster.expected) and none left a directory: that is not green (NEVER STARTED, exit 1)
mkwg "$T/w7" "a:0:STEP a rc=0 t=1s"; echo "0 1 selftest upgrade" > "$T/w7/p-cluster.expected"
out=$(CG_RESULTS=$T/w7 wg_sum "$T/w7") && bad "weekly summary: cluster lanes that never started are green: $out"
case $out in *"NEVER STARTED"*) ;; *) bad "weekly summary: the missing cluster lanes are not named: $out";; esac

# 4. the manifest never depends on the environment of the shell that asks, and --help prints the whole header
m0=$("$WG" --manifest | wc -l)
m1=$(CG_IO=epoll "$WG" --manifest | wc -l)
[ "$m0" = "$m1" ] || bad "manifest: CG_IO=epoll changes it ($m0 lines against $m1)"
for g in "$WG" "$CG"; do
    "$g" --help | grep -q 'CG_ALLOW_SKIP\|WG_ALLOW_SKIP' || bad "$(basename "$g") --help is cut before its environment variables"
done

# 3. a batch of mutant targets: one failing target fails the batch, the others still run, the failure is named
batch=$("$WG" --manifest | grep '^step|mutants-1|' | cut -d'|' -f4-)
[ -n "$batch" ] || bad "no mutants-1 step in the manifest"
mkdir -p "$T/stub" "$T/run"
cat > "$T/stub/make" <<'MEOF'
#!/bin/sh
echo "$1" >> "$STUB_LOG"
[ "$1" = "$STUB_FAIL" ] && { echo "stub: $1 failed"; exit 1; }
exit 0
MEOF
chmod +x "$T/stub/make"
t1=$(echo "$batch" | grep -o 'for t in [^;]*' | awk '{print $4}')
t2=$(echo "$batch" | grep -o 'for t in [^;]*' | awk '{print $5}')
: > "$T/log"; out=$(cd "$T/run" && PATH="$T/stub:$PATH" STUB_LOG="$T/log" STUB_FAIL= bash -c "$batch" 2>&1) || bad "mutant batch: all targets pass but the batch fails: $out"
: > "$T/log"; out=$(cd "$T/run" && PATH="$T/stub:$PATH" STUB_LOG="$T/log" STUB_FAIL="$t1" bash -c "$batch" 2>&1) && bad "mutant batch: the first target fails and the batch is green"
case $out in *"MUTANTS $t1 FAILED"*) ;; *) bad "mutant batch: the failed target is not named: $out";; esac
grep -qx "$t2" "$T/log" || bad "mutant batch: the target after a failure did not run"

[ $fails -eq 0 ] && echo "test_gate_rules: ok"
exit $((fails != 0))

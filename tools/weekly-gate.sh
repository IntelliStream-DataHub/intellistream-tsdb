#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The whole weekly gate in one place (Saturdays, on main; .claude/skills/tsdb-tracks/SKILL.md): make test, make test
# IO=epoll, the groups of make test under AddressSanitizer and ThreadSanitizer, make jepsen with rotated seeds, the cluster
# gate (tools/cluster-gate.sh: every lane of make jepsen-cluster, the selftests, upgrade, RDMA on a host tagged ib), EVERY
# *-mutants target and mutant script, the placement, metadata and replication soaks, make test-rdma with
# TSDB_RDMA_REQUIRED=1 on an ib host, short fuzz and fuzz-frames, the integration tests and the Pulsar tests.
#
#   tools/weekly-gate.sh [--rev REV] [--seed BASE] [--local] [--only REGEX] [--name PREFIX] [--wait]   start it
#   tools/weekly-gate.sh --list | --dry-run [...]        the steps (name, host tag, command) / what would start; runs nothing
#   tools/weekly-gate.sh --summary PREFIX                the result of a started gate (exit 1 unless every step passed)
#   tools/weekly-gate.sh --step NAME [--rev REV]         one step in a fresh `git archive REV` tree (what a job runs)
#   tools/weekly-gate.sh --list-covered | --list-excluded   what the gate runs / what is left out and why
#                                                        (tests/test_gate_lists.sh requires every mutant target, mutant script,
#                                                        jepsen nemesis and workload to be in one of the two)
#
# Each step is one detached bgrun.sh job on the build fleet (BGRUN_TAG=ib for the RDMA step), or a background process
# here with --local. The base seed rotates per run (the clock; --seed fixes it) and is printed. A step prints
# `STEP name rc=N t=Ns`; the summary lists every failed step and every job that died without a result.
# Environment: WG_JEPSEN_SECONDS (default 120, the length of every jepsen run), WG_FUZZ_SECONDS (300), WG_STARTS
# (jobs started at once, 8), WG_NO_CLUSTER=1 (leave the cluster gate out), CG_* of tools/cluster-gate.sh.
set -u
ROOT=$(cd "$(dirname "$(readlink -f "$0")")/.." && pwd)
WORK=/var/tmp/tsdb-weekly-gate-$(id -u)
SE=$ROOT/.claude/skills/subagent-economy/scripts

# ---- what the gate covers -------------------------------------------------------------------------------------------
# every *-mutants target of the Makefile, run in sequential batches (a failing target is reported, the batch goes on);
# integration-mutants (about 40 minutes) is a step of its own
MUTANT_TARGETS="adopt-mutants arena-mutants auth-mutants backup-mutants balance-mutants bkcut-mutants bkexport-mutants
 bkstore-mutants chunkpeer-mutants chunkscrub-mutants clock-mutants cluster-mutants copy-mutants cvolfs-mutants
 degsettle-mutants diskfault-mutants diskfill-mutants disk-mutants diskout-mutants disks-mutants ecgc-mutants
 ecunsettle-mutants fwd-mutants hb-mutants heal-mutants lease-mutants lmove-mutants margin-mutants meta-mutants
 move-mutants netimp-mutants ops-mutants pace-mutants placeclass-mutants place-mutants place-plan-mutants pout-mutants
 prepare-mutants progress-mutants reconcile-mutants redund-mutants reencode-mutants repair-mutants repld-mutants
 report-mutants restoreec-mutants restore-mutants retain-mutants return-mutants rewind-mutants rset-mutants
 salvage-backup-mutants salvage-mutants scrub-mutants se-fleet-mutants settings-mutants settle-policy-mutants
 sfill-mutants sim-place-class-mutants sim-repl-mutants stagepool-mutants statever-mutants tierctl-mutants
 tiersalv-mutants tierscrub-mutants tiers-mutants transfer-mutants unsettle-mutants upgrade-mutants
 upgrade-window-mutants whole-mutants"
MUTANT_BATCHES=8
# targets that are not weekly-gate steps of the mutants batches, with the reason
EXCLUDED_TARGETS="integration-mutants|a step of its own (integration-mutants, about 40 minutes), not in a batch"
# the mutant scripts and the target (a mutants target above, or one that make test runs) whose recipe runs each
COVERED_SCRIPTS="tests/auth_mutants.sh tests/copy_mutants.sh tests/fwd_mutants.sh tests/lease_mutants.sh tests/margin_mutants.sh
 tests/meta_mutants.sh tests/move_mutants.sh tests/oracle_mutants.sh tests/repld_mutants.sh tests/rewind_mutants.sh
 tests/rset_mutants.sh tests/transfer_mutants.sh tests/jepsen/mutant-crash.sh tests/jepsen/mutant-latest.sh
 tests/jepsen/mutant-loss.sh tests/jepsen/mutant-settle.sh tests/jepsen/mutant-slowprobe.sh tests/jepsen/mutant-tier.sh"
# jepsen.c's nemeses and workloads: what `make jepsen-run` (a step) runs
JEPSEN_NEMESES_COVERED="kill power pause eio misdirect rot outage settle-steps store-eio store-stuck store-lost salvage fill single-copy"
JEPSEN_WORKLOADS_COVERED="kv classes"
# left out of the weekly gate on purpose (name|reason); the test requires a reason for every one
EXCLUDED_LIST="
nemesis:none|jepsen.c's none is the control run without faults, used inside the selftests
script:tests/test_mutants_helper.sh|the helper's own test: make test runs it (test-mutants-helper)
target:test-crash-block|needs root, dmsetup and loop devices: run by hand on a prepared host (sudo make test-crash-block)
target:test-crash-vm|needs /dev/kvm and qemu: run by hand on a prepared host
target:jepsen-cluster-r13-diskback-long|a 35 minute run per backend: release gate only (tools/release-gates.sh)
target:soak|the 72 hour soak: release gate only, never a weekly one (tools/release-gates.sh --soak)
target:dist-test|when portability changed (docs/release.md), not weekly"

# ---- steps ----------------------------------------------------------------------------------------------------------
mode=run; REV=HEAD; SEED=; LOCAL=0; ONLY=; PREFIX=; WAIT=0; STEP=; SUMP=
while [ $# -gt 0 ]; do
    case $1 in
    --list) mode=list;;
    --dry-run) mode=dry;;
    --summary) mode=summary; SUMP=${2:?prefix}; shift;;
    --step) mode=step; STEP=${2:?step}; shift;;
    --list-covered) mode=covered;;
    --list-excluded) mode=excluded;;
    --rev) REV=${2:?rev}; shift;;
    --seed) SEED=${2:?seed}; shift;;
    --local) LOCAL=1;;
    --only) ONLY=${2:?regex}; shift;;
    --name) PREFIX=${2:?name}; shift;;
    --wait) WAIT=1;;
    --jepsen-seconds) WG_JEPSEN_SECONDS=${2:?seconds}; shift;; # what a fleet job gets: the environment does not cross ssh
    --fuzz-seconds) WG_FUZZ_SECONDS=${2:?seconds}; shift;;
    -h|--help) sed -n 2,21p "$0" | sed 's/^# \{0,1\}//'; exit 0;;
    *) echo "weekly-gate: unknown option $1" >&2; exit 2;;
    esac
    shift
done
[ -n "$SEED" ] || SEED=$(( $(date +%s) % 100000 * 10 ))
JSEC=${WG_JEPSEN_SECONDS:-120}; FSEC=${WG_FUZZ_SECONDS:-300}

STEPS=()
step() { STEPS+=("$1|$2|$3"); } # name | host tag | command (run in the tree, by bash -c)
gen_steps() {
    local g n b io="\$(.github/scripts/pick-io.sh)"
    step test - 'make test'
    step test-epoll - 'make test IO=epoll'
    local groups; groups=$(env -u MAKEFLAGS -u MFLAGS -u MAKEOVERRIDES -u TEST_GROUPS make -s -C "$ROOT" print-var VAR=TEST_GROUPS 2>/dev/null)
    [ -n "$groups" ] || groups="test-units-c test-units-d test-units-e test-units-f test-units-g test-units-h1 test-units-h2 test-units-h3 test-units-h4 test-units-h5 test-units-i test-units-b test-units-b2 test-units-b3 test-units-b4 test-units-b5 test-units-b6 test-units-b7 test-units-b8 test-units-b9 test-meta-1 test-meta-2 test-cluster-1 test-cluster-2 test-cluster-3 test-cluster-4 test-links test-meta-mutants-1 test-meta-mutants-2 test-net"
    # as .github/workflows/ci.yml: `make test TEST_GROUPS=` (the units) and each group, under each sanitizer
    for n in asan tsan; do
        step $n-units - "ulimit -n 65536; make $n TEST_TARGET=test TEST_GROUPS= IO=\"$io\""
        for g in $groups; do
            step $n-$g - "ulimit -n 65536; make $n TEST_TARGET=$g TEST_GROUPS= IO=\"$io\""
        done
    done
    # make jepsen: the selftests, then the runs, per event loop, with seeds rotated each week
    step jepsen-selftest - 'make jepsen-selftest'
    local s=$SEED
    for io in uring epoll; do
        step jepsen-run-$io - "make jepsen-run IO=$io JEPSEN_SECONDS=$JSEC JEPSEN_SEEDS='$((s % 1000 + 1)) $((s % 1000 + 2)) $((s % 1000 + 3))' JEPSEN_TIER_SEEDS='$((s % 1000 + 11)) $((s % 1000 + 12))' JEPSEN_OUTAGE_SEEDS='$((s % 1000 + 21)) $((s % 1000 + 22)) $((s % 1000 + 23)) $((s % 1000 + 24)) $((s % 1000 + 25)) $((s % 1000 + 26))'"
    done
    # every *-mutants target but integration-mutants, in MUTANT_BATCHES batches
    local i=0 t; local -a bt
    for t in $MUTANT_TARGETS; do bt[$((i % MUTANT_BATCHES))]+=" $t"; i=$((i + 1)); done
    for b in $(seq 0 $((MUTANT_BATCHES - 1))); do
        step mutants-$((b + 1)) - "rc=0; for t in ${bt[$b]}; do make \$t > \$t.log 2>&1 && echo \"MUTANTS \$t ok\" || { echo \"MUTANTS \$t FAILED\"; tail -n 25 \$t.log; rc=1; }; done; exit \$rc"
    done
    step integration-mutants - 'make integration-mutants'
    step integration-tests - 'make integration-tests'
    # the simulators
    step place-soak - "make place-soak PLACE_SEEDS=3000 && make place-mutants && make sim-place-class-mutants && make sim-place-soak-classes PLACE_CLASS_SEEDS=300"
    step meta-soak - 'make meta-soak'
    step sim-repl-soak - 'make sim-repl-soak'
    # RDMA with a real verbs device or Soft-RoCE
    step rdma ib 'TSDB_RDMA_REQUIRED=1 make test-rdma'
    step fuzz - "make fuzz FUZZ_SECONDS=$FSEC"
    step fuzz-frames - "make fuzz-frames FUZZ_SECONDS=$FSEC"
    step clients - 'if command -v cargo > /dev/null && command -v mvn > /dev/null && command -v python3 > /dev/null; then make test-clients; else echo "SKIPPED: cargo, mvn and python3 are all needed"; fi'
    step pulsar - 'if command -v mvn > /dev/null && command -v java > /dev/null; then make test-pulsar && { if command -v podman > /dev/null; then make test-pulsar-faults; else echo "SKIPPED test-pulsar-faults: no podman"; fi; }; else echo "SKIPPED test-pulsar: no mvn or java"; fi'
}
gen_steps
selected() { [ -z "$ONLY" ] || [[ $1 =~ $ONLY ]]; }

case $mode in
covered)
    for t in $MUTANT_TARGETS integration-mutants; do echo "target:$t"; done
    for s in $COVERED_SCRIPTS; do echo "script:$s"; done
    for n in 1 2 3 4 5; do echo "target:jepsen-selftest-$n"; done # the parts that make jepsen-selftest runs
    for n in $JEPSEN_NEMESES_COVERED; do echo "nemesis:$n"; done
    for w in $JEPSEN_WORKLOADS_COVERED; do echo "workload:$w"; done
    for g in $(env -u MAKEFLAGS -u MFLAGS -u MAKEOVERRIDES -u TEST_GROUPS make -s -C "$ROOT" print-var VAR=TEST_GROUPS 2>/dev/null); do echo "target:$g"; done
    for c in "${STEPS[@]}"; do IFS='|' read -r n tag cmd <<< "$c"
        echo "$cmd" | grep -o 'make [^;&|]*' | sed 's/^make //' | tr ' ' '\n' | grep -E '^[a-z][a-z0-9_-]*$' | sed 's/^/target:/'; done | sort -u
    "$ROOT/tools/cluster-gate.sh" --list-nemeses | sed 's/^/cluster-nemesis:/'
    "$ROOT/tools/cluster-gate.sh" --list-workloads | sed 's/^/cluster-workload:/'
    exit 0;;
excluded)
    printf '%s\n' "$EXCLUDED_TARGETS" | sed 's/^/target:/'
    printf '%s\n' "$EXCLUDED_LIST" | grep -v '^$'; exit 0;;
list)
    for c in "${STEPS[@]}"; do IFS='|' read -r n tag cmd <<< "$c"; selected "$n" && printf '%-28s %-4s %s\n' "$n" "$tag" "$cmd"; done
    [ "${WG_NO_CLUSTER:-0}" = 1 ] || echo "cluster-gate (tools/cluster-gate.sh: every lane of make jepsen-cluster, selftests, upgrade, rdma lane on ib)"
    exit 0;;
esac

# ---- summary ----------------------------------------------------------------------------------------------------------
if [ $mode = summary ]; then
    . "$SE/se-env.sh"
    D=${WG_RESULTS:-$RUNS}; n=0; ok=0; bad=0
    for d in "$D"/$SUMP-s-*; do
        [ -d "$d" ] || continue; n=$((n + 1)); nm=${d##*/$SUMP-s-}
        if [ ! -e "$d/rc" ]; then echo "RUNNING/DIED $nm"; bad=$((bad + 1)); continue; fi
        r=$(grep -m1 '^STEP .* rc=' "$d/out" 2>/dev/null); rc=$(cat "$d/rc")
        if [ "$rc" = 0 ] && echo "$r" | grep -q ' rc=0 '; then ok=$((ok + 1)); else bad=$((bad + 1)); echo "FAIL $nm (job rc $rc) ${r:-no STEP line}"; grep -E '^MUTANTS .* FAILED|FAIL|VIOLATION' "$d/out" 2>/dev/null | head -n 5; fi
    done
    echo "== weekly-gate $SUMP: steps passed=$ok failed=$bad (of $n)"
    cr=0; cseen=0; if ls "${CG_RESULTS:-$D}"/$SUMP-cluster-* > /dev/null 2>&1; then cseen=1; CG_RESULTS="${CG_RESULTS:-$D}" "$ROOT/tools/cluster-gate.sh" --summary "$SUMP-cluster" || cr=1; fi
    [ $((n + cseen)) -gt 0 ] && [ $bad -eq 0 ] && [ $cr -eq 0 ] && exit 0
    exit 1
fi

# ---- one step -----------------------------------------------------------------------------------------------------------
tree_for() { # a fresh source tree of REV for this step: prints its path
    local label
    if [ -e "$ROOT/.git" ] && git -C "$ROOT" rev-parse --verify -q "$REV^{commit}" > /dev/null; then label=$(git -C "$ROOT" rev-parse --short=12 "$REV^{commit}")
    elif [ -e "$ROOT/.git" ]; then echo "weekly-gate: revision $REV does not resolve in $ROOT" >&2; return 1
    else label=tree-$(date +%Y%m%d); fi
    local t=$WORK/$label/$1; rm -rf "$t"; mkdir -p "$t/src" "$t/t" || return 1
    if [[ $label = tree-* ]]; then tar -C "$ROOT" --exclude='./build*' --exclude=./.git -cf - . | tar -x -C "$t/src" || return 1
    else git -C "$ROOT" archive --format=tar "$REV" | tar -x -C "$t/src" || return 1; fi
    # a one-commit repository of the tree: jepsen-selftest, rewind-mutants and upgrade-base run `git archive HEAD` of their own tree
    ( cd "$t/src" && git init -q && git add -A && git -c user.name=weekly-gate -c user.email=weekly-gate@localhost -c commit.gpgsign=false \
          -c core.hooksPath=/dev/null commit -q -m "weekly gate tree" ) > /dev/null 2>&1 || return 1
    echo "$t"
}
if [ $mode = step ]; then
    cmd=; tag=
    for c in "${STEPS[@]}"; do IFS='|' read -r n tg cm <<< "$c"; [ "$n" = "$STEP" ] && { cmd=$cm; tag=$tg; }; done
    [ -n "$cmd" ] || { echo "weekly-gate: no step $STEP (--list)" >&2; exit 2; }
    t=$(tree_for "$STEP") || { echo "STEP $STEP rc=2 t=0s :: source tree failed"; exit 2; }
    echo "== weekly-gate step $STEP rev $REV host $(hostname) nproc $(nproc) load $(cut -d' ' -f1 /proc/loadavg) $(date '+%F %T') seed_base=$SEED"
    echo "== $cmd"
    t0=$(date +%s)
    # a short TMPDIR: unix socket paths (outagefs control sockets of the release-gates rules test) are limited to 107 bytes
    stmp=$(mktemp -d /var/tmp/wg.XXXXXX) || { echo "STEP $STEP rc=2 t=0s :: no tmp dir"; exit 2; }
    ( cd "$t/src" && TMPDIR=$stmp bash -c "$cmd" ) < /dev/null; rc=$?
    rm -rf "$stmp"
    echo "STEP $STEP rc=$rc t=$(( $(date +%s) - t0 ))s"
    [ $rc -eq 0 ] && rm -rf "$t"
    exit $rc
fi

# ---- coordinator -------------------------------------------------------------------------------------------------------
if [ -e "$ROOT/.git" ] && git -C "$ROOT" rev-parse --verify -q "$REV^{commit}" > /dev/null; then SHA=$(git -C "$ROOT" rev-parse "$REV^{commit}")
elif [ -e "$ROOT/.git" ]; then echo "weekly-gate: revision $REV does not resolve in $ROOT" >&2; exit 2
else SHA=$REV; fi
[ -n "$PREFIX" ] || PREFIX=wg-$(date +%m%d-%H%M)
use_bg=0; [ $LOCAL = 0 ] && [ -x "$SE/bgrun.sh" ] && { . "$SE/se-env.sh"; se_remote_on && use_bg=1; }
echo "== weekly-gate: rev ${SHA:0:12}, seed base $SEED, jepsen seconds $JSEC, prefix $PREFIX, $([ $use_bg = 1 ] && echo 'fleet jobs' || echo 'local processes')"
n=0; pids=()
for c in "${STEPS[@]}"; do
    IFS='|' read -r name tag cmd <<< "$c"; selected "$name" || continue
    job="$ROOT/tools/weekly-gate.sh --step $name --rev $SHA --seed $SEED --jepsen-seconds $JSEC --fuzz-seconds $FSEC"
    if [ $mode = dry ]; then echo "step $name$([ "$tag" != - ] && echo " (BGRUN_TAG=$tag)"): $job  ::  $cmd"; continue; fi
    n=$((n + 1))
    if [ $use_bg = 1 ]; then
        ( cd "$ROOT" && BGRUN_TAG=$( [ "$tag" = - ] && echo || echo "$tag") "$SE/bgrun.sh" "$PREFIX-s-$name" $job > /dev/null ) &
        pids+=($!)
        [ $(( n % ${WG_STARTS:-8} )) -eq 0 ] && { wait "${pids[@]}"; pids=(); }
    else
        mkdir -p "$WORK/local/$PREFIX-s-$name"
        ( $job > "$WORK/local/$PREFIX-s-$name/out" 2>&1; echo $? > "$WORK/local/$PREFIX-s-$name/rc" ) &
        pids+=($!)
    fi
done
if [ "${WG_NO_CLUSTER:-0}" != 1 ] && { [ -z "$ONLY" ] || [[ cluster =~ $ONLY ]]; }; then
    cg="$ROOT/tools/cluster-gate.sh --rev $SHA --seed $SEED --seconds $JSEC --name $PREFIX-cluster$([ $LOCAL = 1 ] && echo ' --local')"
    if [ $mode = dry ]; then echo "cluster gate: $cg"; "$ROOT/tools/cluster-gate.sh" --dry-run --rev "$SHA" --seed "$SEED" --name "$PREFIX-cluster" | grep -c '^lane' | sed 's/^/  lanes: /'
    else $cg; fi
fi
[ $mode = dry ] && exit 0
if [ $use_bg = 0 ]; then wait "${pids[@]}"; WG_RESULTS=$WORK/local CG_RESULTS=/var/tmp/tsdb-cg-$(id -u)/local exec "$0" --summary "$PREFIX"; fi
wait "${pids[@]}"
echo "started $n steps as $PREFIX-s-*$([ "${WG_NO_CLUSTER:-0}" = 1 ] || echo " and the cluster gate as $PREFIX-cluster-*"); result: tools/weekly-gate.sh --summary $PREFIX"
if [ $WAIT = 1 ]; then
    while :; do
        open=0; for d in "$RUNS"/$PREFIX-s-* "$RUNS"/$PREFIX-cluster-*; do [ -d "$d" ] || continue; [ -e "$d/rc" ] || open=$((open + 1)); done
        [ $open = 0 ] && break; sleep 120
    done
    exec "$0" --summary "$PREFIX"
fi

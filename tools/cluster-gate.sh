#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The weekly cluster gate: EVERY lane of `make jepsen-cluster` (base workloads incl. kv-via and users, fwdstall, R4,
# R12 rotyoung, ec, r9, r13, r10, backup) plus clockjump, `make jepsen-cluster-selftest` and `make jepsen-backup-selftest`,
# the rolling upgrade (`upgrade`) and an RDMA lane that runs only on a fleet host tagged `ib`, spread over parallel lanes.
#
#   tools/cluster-gate.sh [--rev REV] [--seconds S] [--lanes N] [--io "uring,epoll"] [--seed BASE] [--local] [--wait]
#                         [--only REGEX] [--name PREFIX]           start the gate (lanes are bgrun.sh jobs on the fleet;
#                                                                  --local: background processes on this machine)
#   tools/cluster-gate.sh --list | --dry-run [same options]       the cells and their lanes / the lane commands, run nothing
#   tools/cluster-gate.sh --summary PREFIX [--allow-skip]          the result of a started gate (exit 1 unless all passed: a cell
#                                                                  that failed, a lane that did not finish or never started, and a
#                                                                  SKIPPED cell (no erasure codec in that build) all fail it;
#                                                                  --allow-skip or CG_ALLOW_SKIP=1 accepts skips; reruns are counted)
#   tools/cluster-gate.sh --manifest | --judge RC TRY              every cell with its arguments (tests/data/gate-manifest.txt pins it)
#                                                                  / `rerun` or `final`: what a cell's exit code RC at attempt TRY does
#   tools/cluster-gate.sh --list-nemeses | --list-workloads       what the cells cover (tests/test_gate_lists.sh checks it)
#   tools/cluster-gate.sh --lane K ...                             one lane (what a job runs; K is a number, rdma, selftest, upgrade)
#
# Every cell is one jepsen_cluster run, per io backend, with the seconds of max(its nominal length, --seconds (default 120)).
# The base seed is printed and rotates per run (derived from the clock; --seed fixes it); a cell's seed is base + its
# index. Exit codes of jepsen_cluster: 0 valid, 1 VIOLATION (never repeated), 2 harness failure (a failure of the cell too: a
# tsdbd that does not start may be a regression, a rerun would hide it) and 3 INCONCLUSIVE (rerun with seed + 1000, twice at
# most, every rerun printed and counted by --summary), so only a wrong answer of tsdb or a harness failure fails at once. A failing cell
# keeps its directory and log under /var/tmp/tsdb-cg-UID/. io_uring cells share one host-wide lock (the 8 MB
# memlock of the rings: one io_uring cluster at a time per machine). The source tree is `git archive REV` (REV defaults
# to HEAD; a tree without .git is copied as it is), built in a lane by itself under /var/tmp, never in the checkout.
# The fleet comes from the subagent-economy config (SE_REMOTES, tags); no host name is written here.
# Environment: CG_LOCAL_JOBS (lanes at once with --local, 2), CG_ALLOW_SKIP, CG_IO (default "uring epoll"), CG_NO_RDMA=1 (leave the rdma lane out), TSDB_RDMA_DEV (DEV[:PORT] to pin; --rdma-dev).
set -u
ROOT=$(cd "$(dirname "$(readlink -f "$0")")/.." && pwd)
UID_=$(id -u)
WORK=${CG_WORK:-/var/tmp/tsdb-cg-$UID_}
SE=$ROOT/.claude/skills/subagent-economy/scripts

mode=run; REV=HEAD; SECS=120; NLANES=12; IOS=${CG_IO:-uring epoll}; SEED=; LOCAL=0; WAIT=0; ONLY=; PREFIX=; LANE=; SUMP=; ALLOW_SKIP=${CG_ALLOW_SKIP:-0}; JRC=; JTRY=
while [ $# -gt 0 ]; do
    case $1 in
    --list) mode=list;;
    --dry-run) mode=dry;;
    --summary) mode=summary; SUMP=${2:?prefix}; shift;;
    --manifest) mode=manifest;;
    --judge) mode=judge; JRC=${2:?rc}; JTRY=${3:?try}; shift 2;;
    --allow-skip) ALLOW_SKIP=1;;
    --list-nemeses) mode=nemeses;;
    --list-workloads) mode=workloads;;
    --lane) mode=lane; LANE=${2:?lane}; shift;;
    --rev) REV=${2:?rev}; shift;;
    --seconds) SECS=${2:?seconds}; shift;;
    --lanes) NLANES=${2:?n}; shift;;
    --io) IOS=${2//,/ }; shift;;
    --seed) SEED=${2:?seed}; shift;;
    --local) LOCAL=1;;
    --wait) WAIT=1;;
    --only) ONLY=${2:?regex}; shift;;
    --only-b64) ONLY=$(printf %s "${2:?b64}" | base64 -d); shift;; # what the coordinator hands the lanes: a regex survives no shell twice
    --name) PREFIX=${2:?name}; shift;;
    --rdma-dev) TSDB_RDMA_DEV=${2:?DEV[:PORT]}; shift;; # what a fleet lane gets: the environment does not cross ssh
    -h|--help) sed -n '2,/^[^#]/{/^#/p;}' "$0" | sed 's/^# \{0,1\}//'; exit 0;;
    *) echo "cluster-gate: unknown option $1" >&2; exit 2;;
    esac
    shift
done
[ $mode = manifest ] && IOS="uring epoll" # the manifest names both backends, whatever CG_IO or --io say
[ -n "$SEED" ] || SEED=$(( $(date +%s) % 100000 * 10 ))

# ---- the cells ------------------------------------------------------------------------------------------------------
# cell NAME IO NODES NOMINAL_S NEEDS ARGS...   (NEEDS: - | ec | rdma; NODES - when the geometry sets it). ARGS may hold
# @CRASHFS@ @OUTAGEFS@ @CLOCKJUMP@, which the lane replaces by the option and the shim of its tree.
SELFTEST_CMD="make jepsen-cluster-selftest && make jepsen-backup-selftest"; UPGRADE_CMD="make UPGRADE_ARCHIVE=0 upgrade-test"
EXTRA_LANES=(selftest upgrade) # the lanes that are not cells (below: --lane selftest, --lane upgrade)
CELLS=()
cell() { local name=$1 io=$2 nodes=$3 nom=$4 needs=$5; shift 5; CELLS+=("$name|$io|$nodes|$nom|$needs|$*"); }

gen_cells() {
    local io wl nem g
    for io in $IOS; do
        # make jepsen-cluster: JEPSEN_CLUSTER_WORKLOADS x JEPSEN_NEMESES, crashfs
        for wl in meta,kv-local meta,kv meta,kv-via meta,classes meta,users; do for nem in kill partition pause midcommit power; do
            cell "$io/base/$wl/$nem" $io 5 30 - --nemesis $nem --workload $wl @CRASHFS@
        done; done
        # --auth with the other workloads: every tsdbd requires a login (the users workload implies it), kill and power;
        # JEPSEN_SETUP_MOVE=1: the kv setup follows a leader that moved (an @ENV:NAME=VALUE argument is an environment variable)
        for wl in meta,kv meta,classes; do for nem in kill power; do
            cell "$io/auth/$wl/$nem" $io 5 30 - --auth --nemesis $nem --workload $wl @CRASHFS@
        done; done
        cell "$io/setup-move/meta,kv/kill" $io 5 30 - @ENV:JEPSEN_SETUP_MOVE=1 --nemesis kill --workload meta,kv @CRASHFS@
        cell "$io/via/meta,kv-via/fwdstall" $io 5 30 - --nemesis fwdstall --workload meta,kv-via @CRASHFS@
        # R4 nemeses on kv and classes
        for wl in meta,kv meta,classes; do for nem in kill2 slow longdown rebuild churn; do
            cell "$io/r4/$wl/$nem" $io 5 30 - --nemesis $nem --workload $wl @CRASHFS@ @OUTAGEFS@
        done; done
        # R12 young-part rot
        cell "$io/r12/meta,kv/rotyoung" $io 5 30 - --nemesis rotyoung --workload meta,kv @CRASHFS@
        # Lossy compression replicated workload
        for nem in kill partition; do
            cell "$io/lossy/meta,lossy/$nem" $io 5 30 - --nemesis $nem --workload meta,lossy @CRASHFS@
        done
        # --ec (jepsen-cluster-ec)
        for nem in kill partition partial pause diskloss rot midcommit power rotparity rotcold rotthenm; do
            cell "$io/ec/meta,kv/$nem" $io 7 30 ec --nodes 7 --ec 4+2 --nemesis $nem --workload meta,kv @CRASHFS@
        done
        # R9: replicas=3 and 4+2 on both backends
        for nem in out back two slowloss hold full; do
            cell "$io/r9/r3/$nem" $io - 30 - --geometry r3 --nemesis $nem --workload meta,kv @CRASHFS@ @OUTAGEFS@
        done
        for nem in out back two mfail m1 slowloss hold stripeset full; do
            cell "$io/r9/4+2/$nem" $io - 30 ec --geometry 4+2 --nemesis $nem --workload meta,kv @CRASHFS@ @OUTAGEFS@
        done
        # R13 disks (ec on x86-64 with the codec: 7 nodes; else 5)
        for nem in hddeio nvmestuck diskloss diskback nvmefill; do
            cell "$io/r13/$nem" $io - 30 - --disks nvme,nvme,hdd,hdd --nemesis $nem --workload meta,kv @OUTAGEFS@ @R13EC@
        done
        # R10 conversions (need the codec)
        for g in replicas=3:4+2 4+2:4+3 4+2:replicas=3; do for nem in kill partition; do
            cell "$io/r10/$g/$nem" $io - 60 ec --convert $g --nemesis $nem --workload meta,kv
        done; done
        # P3 backup and restore-data
        cell "$io/backup/r3/backup" $io 5 30 - --nodes 5 --nemesis backup --workload meta,kv
        cell "$io/backup/r3/backup-faults" $io 5 90 - --nodes 5 --nemesis backup,kill,pause,partition --workload meta,kv
        cell "$io/backup/ec/backup" $io 7 45 ec --nodes 7 --ec 4+2 --nemesis backup --workload meta,kv
        cell "$io/backup/ec/backup-faults" $io 7 90 ec --nodes 7 --ec 4+2 --nemesis backup,kill,pause,partition --workload meta,kv
        # P6 clock jumps
        cell "$io/clockjump/r3" $io 5 25 - --nodes 5 --workload meta,kv --nemesis clockjump @CLOCKJUMP@
        cell "$io/clockjump/ec" $io 7 30 ec --nodes 7 --ec 4+2 --workload meta,kv --nemesis clockjump @CLOCKJUMP@
    done
    # large geometries: epoll only (the io_uring memlock)
    for g in 8+2 8+4 16+4; do for nem in out back mfail m1 stripeset; do
        cell "epoll/r9/$g/$nem" epoll - 30 ec --geometry $g --nemesis $nem --workload meta,kv @CRASHFS@ @OUTAGEFS@
    done; done
    # RDMA (a verbs device, TSDB_RDMA_REQUIRED=1; the rdma lane only, on a host tagged ib)
    local r="--workload meta,kv @CRASHFS@"
    cell "epoll/rdma/on/kill" epoll 5 60 rdma --nodes 5 --peer-rdma on --nemesis kill $r
    cell "epoll/rdma/on/partition" epoll 5 60 rdma --nodes 5 --peer-rdma on --nemesis partition $r
    cell "epoll/rdma/on/rdma-qperr/pool1" epoll 5 120 rdma --nodes 5 --peer-rdma on --peer-rdma-pool-mb 1 --nemesis rdma-qperr $r
    cell "epoll/rdma/on/rdma-qperr/pool64" epoll 5 120 rdma --nodes 5 --peer-rdma on --peer-rdma-pool-mb 64 --nemesis rdma-qperr $r
    cell "epoll/rdma/auto/rdma-qperr" epoll 5 120 rdma --nodes 5 --peer-rdma auto --nemesis rdma-qperr $r
    cell "epoll/rdma/on/rdma-qperr,longdown" epoll 5 120 rdma --nodes 5 --peer-rdma on --peer-rdma-pool-mb 64 --nemesis rdma-qperr,longdown $r
    cell "epoll/rdma/on/ec/rdma-qperr" epoll 7 120 rdma --nodes 7 --ec 4+2 --peer-rdma on --nemesis rdma-qperr $r
}
gen_cells

# lane of a cell: rdma cells -> rdma; the others spread by LPT over NLANES (cost = seconds x nodes); deterministic, so
# the coordinator and every lane agree. Prints "index lane" per cell.
cell_secs() { local n=$1; [ "$n" -ge "$SECS" ] && echo "$n" || echo "$SECS"; }
assign() {
    local i=0 c
    for c in "${CELLS[@]}"; do
        IFS='|' read -r name io nodes nom needs args <<< "$c"
        local nd=$nodes; [ "$nd" = - ] && nd=7
        echo "$i $(( $(cell_secs "$nom") * nd )) $needs"
        i=$((i + 1))
    done | awk -v n="$NLANES" '
        $3 == "rdma" { print $1, "rdma"; next }
        { idx[++m] = $1; cost[m] = $2 }
        END {
            for (i = 1; i <= m; i++) { best = i; for (j = i + 1; j <= m; j++) if (cost[j] > cost[best]) best = j
                t = idx[i]; idx[i] = idx[best]; idx[best] = t; t = cost[i]; cost[i] = cost[best]; cost[best] = t }
            for (l = 0; l < n; l++) load[l] = 0
            for (i = 1; i <= m; i++) { b = 0; for (l = 1; l < n; l++) if (load[l] < load[b]) b = l
                load[b] += cost[i]; print idx[i], b }
        }' | sort -n
}
# what the exit code RC of a cell's attempt TRY (0, 1, 2) does: only an INCONCLUSIVE run (3: a liveness or coverage check of the
# run itself failed, it says nothing about tsdb) is repeated, twice at most; a VIOLATION (1) and a harness failure (2) end the cell
judge_rc() { if [ "$1" -eq 3 ] && [ "$2" -lt 2 ]; then echo rerun; else echo final; fi; }
selected() { # does cell name match --only
    [ -z "$ONLY" ] || [[ $1 =~ $ONLY ]]
}

case $mode in
judge) judge_rc "$JRC" "$JTRY"; exit 0;;
manifest) # the raw cells (placeholders unexpanded: the same on every machine) and the lanes that are not cells
    for c in "${CELLS[@]}"; do echo "cell|$c"; done
    for l in "${EXTRA_LANES[@]}"; do echo "lane|$l"; done
    echo "lane-selftest|$SELFTEST_CMD"
    echo "lane-upgrade|$UPGRADE_CMD"
    exit 0;;
nemeses) # every --nemesis token of every cell, and the specials
    for c in "${CELLS[@]}"; do
        a=${c#*|*|*|*|*|}; set -- $a
        while [ $# -gt 0 ]; do [ "$1" = --nemesis ] && echo "${2//,/ }" | tr ' ' '\n'; shift; done
    done | sort -u; echo upgrade; exit 0;;
workloads)
    for c in "${CELLS[@]}"; do
        a=${c#*|*|*|*|*|}; set -- $a
        while [ $# -gt 0 ]; do [ "$1" = --workload ] && echo "${2//,/ }" | tr ' ' '\n'; shift; done
    done | sort -u; exit 0;;
list)
    declare -A LANEOF
    while read -r idx lane; do LANEOF[$idx]=$lane; done < <(assign)
    i=0; for c in "${CELLS[@]}"; do
        IFS='|' read -r name io nodes nom needs args <<< "$c"
        selected "$name" && printf '%-4s %-8s %-48s nodes=%-2s secs=%-4s needs=%s\n' "${LANEOF[$i]}" "$io" "$name" "$nodes" "$(cell_secs $nom)" "$needs"
        i=$((i + 1))
    done
    echo "selftest   $SELFTEST_CMD"
    echo "upgrade    $UPGRADE_CMD (the rolling upgrade nemesis)"
    exit 0;;
esac

# ---- summary --------------------------------------------------------------------------------------------------------
if [ $mode = summary ]; then
    . "$SE/se-env.sh"
    D=${CG_RESULTS:-$RUNS}
    n=0; pass=0; fail=0; skip=0; dead=0; reruns=0; missing=0
    if [ -r "$D/$SUMP.expected" ]; then # the lanes the coordinator started: one that left no directory never ran
        for l in $(cat "$D/$SUMP.expected"); do
            [ -d "$D/$SUMP-$l" ] || { missing=$((missing + 1)); echo "NEVER STARTED: lane $l (no $D/$SUMP-$l)"; }
        done
    fi
    for d in "$D"/$SUMP-*; do
        [ -d "$d" ] || continue
        n=$((n + 1)); o=$d/out
        # judge a CELL line by what stands before its " :: " diagnostic: a failure text may itself say " rc=0 " or " SKIP "
        cells=$(grep -a '^CELL ' "$o" 2>/dev/null | sed 's/ :: .*//')
        p=$(printf '%s\n' "$cells" | grep -c ' rc=0\( \|$\)'); s=$(printf '%s\n' "$cells" | grep -c ' SKIP\( \|$\)')
        f=$(printf '%s\n' "$cells" | grep -v '^$' | grep -vc ' rc=0\( \|$\)\| SKIP\( \|$\)'); r=$(grep -ac '^ATTEMPT ' "$o" 2>/dev/null)
        pass=$((pass + p)); skip=$((skip + s)); fail=$((fail + f)); reruns=$((reruns + r))
        grep -a '^CELL ' "$o" 2>/dev/null | awk '{ h = $0; sub(/ :: .*/, "", h); if (h !~ / rc=0( |$)/ && h !~ / SKIP( |$)/) print }' |
            sed "s|^|FAIL ($(basename "$d")) |"
        grep -a '^CELL ' "$o" 2>/dev/null | awk '{ h = $0; sub(/ :: .*/, "", h); if (h ~ / SKIP( |$)/) print }' |
            sed "s|^|SKIPPED ($(basename "$d")) |"
        grep -a '^ATTEMPT ' "$o" 2>/dev/null | sed "s|^|RERAN ($(basename "$d")) |"
        if ! grep -aq '^LANE .* done' "$o" 2>/dev/null; then
            dead=$((dead + 1)); echo "NOT FINISHED: $(basename "$d") (rc $(cat "$d/rc" 2>/dev/null || echo running))"; tail -n 3 "$o" 2>/dev/null
        elif [ -z "$cells" ]; then dead=$((dead + 1)); echo "NOT FINISHED: $(basename "$d") (no cell ran, it tested nothing)"
        fi
    done
    echo "== cluster-gate $SUMP: lanes=$n cells passed=$pass failed=$fail skipped=$skip reruns=$reruns lanes not finished=$dead lanes never started=$missing"
    [ $skip -gt 0 ] && [ "$ALLOW_SKIP" != 1 ] && echo "== cluster-gate: $skip cell(s) SKIPPED count as a failure (--allow-skip or CG_ALLOW_SKIP=1 accepts them)"
    [ $n -gt 0 ] && [ $fail -eq 0 ] && [ $dead -eq 0 ] && [ $missing -eq 0 ] && { [ $skip -eq 0 ] || [ "$ALLOW_SKIP" = 1 ]; } && exit 0
    exit 1
fi

# ---- one lane ---------------------------------------------------------------------------------------------------------
tree_prepare() { # prints the source dir; builds it once per rev under a lock
    mkdir -p "$WORK"; local label dst
    if [ -e "$ROOT/.git" ] && git -C "$ROOT" rev-parse --verify -q "$REV^{commit}" > /dev/null; then
        label=$(git -C "$ROOT" rev-parse --short=12 "$REV^{commit}")
    elif [ -e "$ROOT/.git" ]; then
        echo "cluster-gate: revision $REV does not resolve in $ROOT" >&2; return 1
    else
        label=tree-$(date +%Y%m%d); TREE_LABEL=$label
    fi
    dst=$WORK/$label
    exec 9> "$WORK/$label.lock"; flock 9
    if [ ! -e "$dst/src/build/.cg-built" ]; then
        rm -rf "$dst"; mkdir -p "$dst/src" "$dst/t"
        if [ "$label" != "${TREE_LABEL:-}" ]; then # a tree without .git is copied as it is (one date, read once: a lane started at midnight)
            git -C "$ROOT" archive --format=tar "$REV" | tar -x -C "$dst/src" || { echo "cluster-gate: git archive $REV failed" >&2; return 1; }
        else
            tar -C "$ROOT" --exclude='./build*' --exclude=./.git -cf - . | tar -x -C "$dst/src" || return 1
        fi
        # a one-commit repository of the tree: the selftests and upgrade-base run `git archive HEAD` of their own tree
        ( cd "$dst/src" && git init -q && git add -A && git -c user.name=cluster-gate -c user.email=cluster-gate@localhost \
              -c commit.gpgsign=false -c core.hooksPath=/dev/null commit -q -m "cluster gate tree" ) > "$dst/build.log" 2>&1 \
            || { echo "cluster-gate: git init of the tree failed, see $dst/build.log" >&2; return 1; }
        ( cd "$dst/src" && make -j"$(nproc)" build/jepsen_cluster build/tsdbd build/tsdb build/libcrashfs.so \
              build/liboutagefs.so build/libclockjump.so ) >> "$dst/build.log" 2>&1 \
            || { echo "cluster-gate: build failed, see $dst/build.log" >&2; tail -n 20 "$dst/build.log" >&2; return 1; }
        # without this mark the next lane would delete the tree and build again, under the feet of the lanes that run in it
        touch "$dst/src/build/.cg-built" || { echo "cluster-gate: cannot mark the tree $dst as built" >&2; return 1; }
    fi
    flock -u 9
    echo "$dst"
}

cell_cmd() { # prints the jepsen_cluster command line of cell index $1 with seed $2, dir $3
    local c=${CELLS[$1]} name io nodes nom needs args
    IFS='|' read -r name io nodes nom needs args <<< "$c"
    args=${args//@CRASHFS@/--crashfs build/libcrashfs.so}
    args=${args//@OUTAGEFS@/--outagefs build/liboutagefs.so}
    args=${args//@CLOCKJUMP@/--clockjump build/libclockjump.so}
    args=${args//@R13EC@/$R13EC}
    local nd=; [ "$nodes" != - ] && [ "${args#*--nodes }" = "$args" ] && nd="--nodes $nodes"
    local env="TSDBD=./build/tsdbd TSDB_CLI=./build/tsdb TSDBD_IO=$io" e
    for e in $args; do case $e in @ENV:*) env="$env ${e#@ENV:}";; esac; done
    args=$(printf '%s' "$args" | sed 's/@ENV:[^ ]*//g')
    [ "$needs" = rdma ] && env="$env TSDB_RDMA_REQUIRED=1"
    [ -n "${TSDB_RDMA_DEV:-}" ] && [ "$needs" = rdma ] && args="$args --peer-rdma-device $TSDB_RDMA_DEV"
    echo "env $env ./build/jepsen_cluster --dir $3 $nd $args --seconds $(cell_secs $nom) --seed $2"
}
R13EC=
if [ "$(uname -m)" = x86_64 ] && [ "$(make -s -C "$ROOT" print-ec 2>/dev/null)" = ec ]; then R13EC="--ec 4+2 --nodes 7"; else R13EC="--nodes 5"; fi

run_cells() { # the cells of this lane, in the tree $1
    local src=$1 w; w=$(dirname "$src")
    local noec=0; [ "$(make -s -C "$src" print-ec 2>/dev/null)" = noec ] && noec=1
    local pass=0 fail=0 skip=0 reruns=0 i=0 c name io nodes nom needs args rc t0 seed try dir cmd first
    while read -r idx lane; do
        [ "$lane" = "$LANE" ] || continue
        c=${CELLS[$idx]}; IFS='|' read -r name io nodes nom needs args <<< "$c"
        selected "$name" || continue
        if [ $noec = 1 ] && [ "$needs" = ec ]; then echo "CELL $name SKIP no erasure codec in this build"; skip=$((skip + 1)); continue; fi
        seed=$((SEED + idx)); try=0
        while :; do
            dir=$w/runs/$(echo "$name" | tr '/,+:=' '_____')-s$seed; mkdir -p "$w/runs"; rm -rf "$dir"
            cmd=$(cell_cmd $idx $seed "$dir")
            t0=$(date +%s)
            if [ "$io" = uring ]; then
                ( cd "$src" && TMPDIR=$w/t flock "$WORK/uring.lock" $cmd ) < /dev/null > "$dir.log" 2>&1
            else
                ( cd "$src" && TMPDIR=$w/t $cmd ) < /dev/null > "$dir.log" 2>&1
            fi
            rc=$?
            first=$(grep -m1 -E 'FAIL|INCONCLUSIVE|VIOLATION' "$dir.log" | cut -c1-170)
            if [ "$(judge_rc $rc $try)" = rerun ]; then
                # a retried attempt is no CELL line: --summary judges the last attempt of a cell only, and counts the ATTEMPT lines
                echo "ATTEMPT $name rc=$rc t=$(( $(date +%s) - t0 ))s seed=$seed io=$io :: $first"
                try=$((try + 1)); reruns=$((reruns + 1)); seed=$((seed + 1000))
                echo "RERUN $name rc=$rc: next seed $seed (try $try of 2; log kept $dir.log)"; continue
            fi
            echo "CELL $name rc=$rc t=$(( $(date +%s) - t0 ))s seed=$seed io=$io :: $first"
            if [ $rc -eq 0 ]; then rm -rf "$dir" "$dir.log"; pass=$((pass + 1)); break; fi
            fail=$((fail + 1)); echo "KEPT $dir $dir.log"; break
        done
    done < <(assign)
    # a lane is started only when it has cells: one that ran none tested nothing, and must not look like one that passed
    [ $((pass + fail + skip)) -gt 0 ] || { echo "CELL lane-$LANE rc=2 t=0s seed=- io=- :: FAIL: no cell of this lane ran"; fail=1; }
    echo "LANE $LANE done: pass=$pass fail=$fail skip=$skip reruns=$reruns seed_base=$SEED"
    [ $fail -eq 0 ]
}

if [ $mode = lane ]; then
    echo "== cluster-gate lane $LANE rev $REV host $(hostname) nproc $(nproc) load $(cut -d' ' -f1 /proc/loadavg) $(date '+%F %T') seed_base=$SEED seconds>=$SECS io=$IOS"
    src=$(tree_prepare) || exit 2
    src=$src/src
    case $LANE in
    selftest)
        ( cd "$src" && flock "$WORK/uring.lock" sh -c "$SELFTEST_CMD" ) > "$(dirname "$src")/selftest.log" 2>&1
        rc=$?; tail -n 5 "$(dirname "$src")/selftest.log"
        echo "CELL selftest rc=$rc t=0s seed=- io=- :: $(grep -m1 -E 'FAIL' "$(dirname "$src")/selftest.log" | cut -c1-170)"
        echo "LANE selftest done: rc=$rc"; exit $rc;;
    upgrade)
        ( cd "$src" && flock "$WORK/uring.lock" sh -c "$UPGRADE_CMD" ) > "$(dirname "$src")/upgrade.log" 2>&1
        rc=$?; tail -n 5 "$(dirname "$src")/upgrade.log"
        echo "CELL upgrade rc=$rc t=0s seed=- io=- :: $(grep -m1 -E 'FAIL' "$(dirname "$src")/upgrade.log" | cut -c1-170)"
        echo "LANE upgrade done: rc=$rc"; exit $rc;;
    rdma)
        ok=0; for p in /sys/class/infiniband/*/ports/*/state; do [ -e "$p" ] && grep -q ACTIVE "$p" && ok=1; done
        if [ $ok = 0 ]; then echo "CELL rdma preflight rc=1 t=0s seed=- io=- :: FAIL no ACTIVE InfiniBand/RoCE port (the rdma lane needs a host tagged ib)"; echo "LANE rdma done: fail=1"; exit 1; fi;;
    esac
    run_cells "$src"; exit $?
fi

# ---- coordinator --------------------------------------------------------------------------------------------------------
if [ -e "$ROOT/.git" ] && git -C "$ROOT" rev-parse --verify -q "$REV^{commit}" > /dev/null; then
    SHA=$(git -C "$ROOT" rev-parse "$REV^{commit}")
elif [ -e "$ROOT/.git" ]; then echo "cluster-gate: revision $REV does not resolve in $ROOT" >&2; exit 2
else SHA=$REV; fi
[ -n "$PREFIX" ] || PREFIX=cg-$(date +%m%d-%H%M)
declare -A LANES_USED
while read -r idx lane; do
    c=${CELLS[$idx]}; IFS='|' read -r name _ <<< "$c"; selected "$name" || continue
    [ "${CG_NO_RDMA:-0}" = 1 ] && [ "$lane" = rdma ] && continue
    LANES_USED[$lane]=$(( ${LANES_USED[$lane]:-0} + 1 ))
done < <(assign)
lanes=("${!LANES_USED[@]}")
for l in "${EXTRA_LANES[@]}"; do if [ -z "$ONLY" ] || [[ $l =~ $ONLY ]]; then lanes+=("$l"); fi; done
echo "== cluster-gate: rev ${SHA:0:12}, seed base $SEED (printed: a failing cell is reproduced with --seed $SEED --only REGEX), seconds >= $SECS, io: $IOS, prefix $PREFIX, ${#lanes[@]} lanes"

use_bg=0; [ $LOCAL = 0 ] && [ -x "$SE/bgrun.sh" ] && { . "$SE/se-env.sh"; se_remote_on && use_bg=1; }
common="--rev $SHA --seconds $SECS --lanes $NLANES --io ${IOS// /,} --seed $SEED"
[ -n "${TSDB_RDMA_DEV:-}" ] && common="$common --rdma-dev $TSDB_RDMA_DEV"
[ -n "$ONLY" ] && common="$common --only-b64 $(printf %s "$ONLY" | base64 -w0)"
pids=(); started=(); failed_start=0
if [ $mode != dry ]; then # what --summary expects to find
    RES=$WORK/local; [ $use_bg = 1 ] && RES=$RUNS
    [ -e "$RES/$PREFIX.expected" ] && { echo "cluster-gate: not started: there are results of an earlier run named $PREFIX in $RES, and they would count for this one: take another --name" >&2; exit 3; }
    mkdir -p "$RES" && echo "${lanes[*]}" > "$RES/$PREFIX.expected"
fi
for l in "${lanes[@]}"; do
    cmd="$ROOT/tools/cluster-gate.sh --lane $l $common"
    tag=; [ "$l" = rdma ] && tag=ib
    if [ $mode = dry ]; then
        echo "lane $l${tag:+ (BGRUN_TAG=$tag)}: $cmd"
        if [ "$l" != selftest ] && [ "$l" != upgrade ]; then
            assign | while read -r idx ln; do [ "$ln" = "$l" ] || continue; c=${CELLS[$idx]}; IFS='|' read -r name _ <<< "$c"; selected "$name" || continue
                echo "    $name: $(cell_cmd $idx $((SEED + idx)) DIR)"; done
        fi
        continue
    fi
    if [ $use_bg = 1 ]; then
        if ( cd "$ROOT" && BGRUN_TAG=$tag "$SE/bgrun.sh" "$PREFIX-$l" $cmd ); then started+=("$l"); else echo "cluster-gate: could not start lane $l" >&2; failed_start=1; fi
    else
        mkdir -p "$WORK/local/$PREFIX-$l"; ( eval "$cmd" > "$WORK/local/$PREFIX-$l/out" 2>&1; echo $? > "$WORK/local/$PREFIX-$l/rc" ) &
        pids+=($!); echo $! > "$WORK/local/$PREFIX-$l/pid"
        # one machine runs a few lanes at once, never all of them: a load-induced failure is no result (AGENTS.md)
        while [ "$(jobs -rp | wc -l)" -ge "${CG_LOCAL_JOBS:-2}" ]; do wait -n; done
    fi
done
[ $mode = dry ] && exit 0
if [ $use_bg = 1 ]; then
    echo "started ${#started[@]} of ${#lanes[@]} lanes as $PREFIX-*; result: tools/cluster-gate.sh --summary $PREFIX"
    if [ $WAIT = 1 ]; then
        while :; do n=0; for l in "${started[@]}"; do [ -e "$RUNS/$PREFIX-$l/rc" ] || n=$((n + 1)); done; [ $n = 0 ] && break; sleep 60; done
        exec "$0" --summary "$PREFIX"
    fi
    exit $failed_start
fi
wait "${pids[@]}"
CG_RESULTS=$WORK/local exec "$0" --summary "$PREFIX"

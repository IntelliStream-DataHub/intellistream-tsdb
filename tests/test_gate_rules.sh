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
mkcg "$T/c9" "1:$OKC" "2:LANE 2 done: pass=0 fail=0 skip=0 reruns=0 seed_base=1"
out=$(cg_sum "$T/c9") && bad "cluster summary: a lane that ran no cell is green: $out"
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

# 5. gate-report.py: every job that did not pass is listed, with its own line and never as harmless; what a planted bug or an
# honest test prints is no failure; a run that goes on is not judged
GR=$ROOT/tools/gate-report.py
rep() { "$GR" p --results "$1" "${@:2}" 2>&1; }
has() { case $out in *"$1"*) ;; *) bad "gate-report ($2): no \"$1\" in: $out";; esac; }
hasnt() { case $out in *"$1"*) bad "gate-report ($2): \"$1\" in: $out";; esac; }
mkwg "$T/r1" "a:0:STEP a rc=0 t=1s" "b:0:STEP b rc=0 t=2s"
out=$(rep "$T/r1") || bad "gate-report: a green run is not green: $out"
has "ENDED, GREEN" green
# the failure is in the middle of the log; a caught planted bug, the end of an honest test and a warning of the compiler are none
mkwg "$T/r2" "a:0:STEP a rc=0 t=1s" "b:2:x: mutant m1: caught (1 s): FAIL: planted one;test_q [slow]: FAIL: no answer within 30 s, the machine was busy (load 90);  4 transfers done, 2 failed;tsdbd: volume 1 failed;t.c:5:1: warning: FAILED unused;make: *** [Makefile:1: test-q] Error 1;STEP b rc=2 t=2s"
out=$(rep "$T/r2"); [ $? = 1 ] || bad "gate-report: a failed step is not red"
has "[1] FAIL: b" middle; has "FAIL: no answer within 30 s" middle; has "next: debug-test-failure" middle
hasnt "planted one" middle; hasnt "2 failed" middle; hasnt "volume 1 failed" middle; hasnt "warning" middle; hasnt "[2]" middle
# the forms in which tests say that a check failed, each alone in its log; none may be taken for the talk of an honest test
form() { mkwg "$T/f" "b:2:a line before;$1;a line after;another;a third;a fourth;a fifth;make: *** [Makefile:1: test-q] Error 1;STEP b rc=2 t=2s"
    out=$(rep "$T/f"); has "${2:-$1}" "form: $1"; hasnt "a fifth" "form: $1"; }
form "tests/test_users.c:595: CHECK failed: ms < 300"
form "t.c:7: check failed: rows == 7"
form "test_cluster [reencodesum]: FAIL: query on node 0 failed: error -11"
form "FAIL t.c:9: the write must fail"
form "test_cluster [x]: FAIL: a planted message reached the core"
form "test_x: FAIL: it stops as expected, but late"
form "sim_place: coverage floor failed over 75 seeds"
form "AssertionError: the follower lost 3 rows"
form "thread 'main' panicked at tests/a.rs:3:5:;assertion failed: rows after restart" "rows after restart"
form "==12== ERROR: libFuzzer: deadly signal" "CRASH: b"
# what an honest log says too is not shown for the failure, whatever its words
quiet() { mkwg "$T/f" "b:2:$1;test_q: FAIL: the one;make: *** [Makefile:1: test-q] Error 1;STEP b rc=2 t=2s"; out=$(rep "$T/f"); has "[1] FAIL: b" "quiet: $1"; hasnt "${2:-$1}" "quiet: $1"; }
quiet "tsdbd: FAILED to sync volume 1"; quiet "n0| tsdb: SIGSEGV is what this says"; quiet "test_seam: busguard: skipped (no SIGBUS guard in this build)"
quiet "check_site: node not found, the scripts are not syntax-checked"; quiet "the planted bug dropdir makes it FAIL"; quiet "ok: a bad file is refused (FAILED)"
# each kind goes to its own next step, and one step that failed twice is two failures
mkwg "$T/r3" "b:1:MUTANTS x-mutants FAILED;test_x [lost]: FAIL: 7 rows are gone;x: mutant keepold: SURVIVED (3 s): exit status 0;MUTANTS y-mutants ok;MUTANTS z-mutants FAILED;z: mutant nosync: SURVIVED (1 s): not caught by its own line;STEP b rc=1 t=2s" \
    "t:66:WARNING: ThreadSanitizer: data race (pid=1);STEP t rc=66 t=1s" "h:2:FAIL test_q: watchdog: still running after 60 s, it is hung (exit 124);STEP h rc=2 t=1s" \
    "j:2:valid;  key 7: 3 acknowledged rows are gone;tier: 6 stores;FAILED: 1 violations;STEP j rc=2 t=1s" \
    "l:66:test_q [s]: FAIL: want 3;SUMMARY: ThreadSanitizer: thread leak in pthread_create;STEP l rc=66 t=1s" \
    "s:0:SKIPPED test-pulsar: no mvn or java;STEP s rc=0 t=2s" "e:0:cc x.c" "q:7:nothing here says why;STEP q rc=7 t=1s"
out=$(rep "$T/r3"); [ $? = 1 ] || bad "gate-report: a red run is not red"
has "SURVIVOR: b: x-mutants" kinds; has "SURVIVOR: b: z-mutants" kinds; hasnt "y-mutants" kinds; has "SANITIZER: t" kinds;
hasnt "7 rows are gone" kinds   # (what a planted bug printed that was caught, beside the one that was not)
has "9 did not pass" kinds; has "HANG: h" kinds
has "VIOLATION: j" kinds; has "3 acknowledged rows are gone" kinds; has "FAIL: l" kinds; has "SKIPPED: s" kinds; has "DIED: e" kinds
has "FAIL: q" kinds; has "nothing here says why" kinds
[ "$(wc -l < "$T/r3/p.failures.tsv")" = 10 ] || bad "gate-report: the table does not hold the 9 failures: $(cat "$T/r3/p.failures.tsv")"
# a survivor beside another test's failure in one log hides neither; every recipe that failed is there; what is not shown is counted
mkwg "$T/r6" "u:2:WARNING: ThreadSanitizer: data race (pid=1);  Write of size 8 at 0x1 by thread T2 (mutexes: write M0):;    #0 good a.c:1;  Previous read of size 8 at 0x1 by thread T1:;    #0 guilty a.c:99;SUMMARY: ThreadSanitizer: data race a.c:1 in good;test_b [k]: FAIL: 3 rows are gone;test_c: 1 of 5 mutants SURVIVED: m1;make[1]: *** [Makefile:9: test-c] Error 1;make[1]: *** [Makefile:3: test-a] Error 1;make: *** [Makefile:1: all] Error 2;STEP u rc=2 t=1s"
out=$(rep "$T/r6"); has "SANITIZER: u" mixed; has "3 rows are gone" mixed; has "1 of 5 mutants SURVIVED" mixed; has "guilty a.c:99" mixed
has "test-c]" mixed; has "test-a]" mixed; hasnt "all]" mixed
mkwg "$T/r7" "u:2:$(for i in 1 2 3 4 5 6 7 8 9 10 11 12; do printf 'test_b [k%s]: FAIL: row %s;' $i $i; done)STEP u rc=2 t=1s"
out=$(rep "$T/r7"); has "row 1" many; has "row 12" many; has "more like these in the log: 5 FAIL" many
# the exit code of a job and its own last line must both say 0
mkwg "$T/r8" "a:1:STEP a rc=0 t=1s" "b:0:STEP b rc=1 t=1s"; out=$(rep "$T/r8"); [ $? = 1 ] || bad "gate-report: a job that ended with 1 is green"
has "2 did not pass" codes; has "FAIL: a, rc 1" codes; has "FAIL: b" codes
# a job that died keeps what its log already says, and says that it died
mkdir -p "$T/r9/p-s-j" "$T/r9/p-s-m" "$T/r9/p-cluster-1"; echo 99999999 | tee "$T/r9/p-s-j/pid" "$T/r9/p-s-m/pid" > "$T/r9/p-cluster-1/pid"
printf '%s\n' "FAILED: 1 violations" one two three four five > "$T/r9/p-s-j/out"
printf '%s\n' "MUTANTS a-mutants FAILED" "a: mutant nosync: SURVIVED (1 s)" "MUTANTS b-mutants ok" > "$T/r9/p-s-m/out"
printf '%s\n' "CELL a rc=1 t=1s seed=5 io=epoll :: FAIL: 3 rows are gone" "CELL b rc=0 t=1s seed=6 io=epoll :: " > "$T/r9/p-cluster-1/out"
out=$(rep "$T/r9"); has "VIOLATION: j" died; has "DIED: j" died; has "SURVIVOR: m: a-mutants" died; has "DIED: m" died; has "3 rows are gone" died; has "DIED: lane-1" died
# neither the environment nor an old switch accepts a skip here
out=$(WG_ALLOW_SKIP=1 CG_ALLOW_SKIP=1 rep "$T/r3"); has "SKIPPED: s" skips
# cells of the cluster gate: a violation, a cell ended from outside, a skipped one, a lane that stopped, one that never began
mkcg "$T/r4" "1:CELL a rc=1 t=1s seed=5 io=epoll :: FAIL: lost row, rc=0 SKIP;KEPT /d /d.log;CELL b rc=143 t=9s seed=6 io=epoll :: ;CELL c SKIP no erasure codec;CELL d rc=0 t=1s seed=7 io=epoll :: ;LANE 1 done: pass=1 fail=2" "2:CELL e rc=0 t=1s seed=8 io=epoll :: "
for l in 1 2; do mv "$T/r4/p-$l" "$T/r4/p-cluster-$l"; done; echo "1 2 3" > "$T/r4/p-cluster.expected"
out=$(rep "$T/r4"); [ $? = 1 ] || bad "gate-report: red lanes are not red"
has "VIOLATION: lane-1: a, rc 1, seed 5" lanes; has "KILLED: lane-1: b" lanes; has "SKIPPED: lane-1: c" lanes; has "DIED: lane-2" lanes
has "NEVER STARTED: lane-3" lanes; has "2 cluster cells passed" lanes; hasnt "lane-1: d" lanes
# exit codes mean a jepsen run's only where there was one; a crash is none from outside; a lane that ran nothing, or whose own
# exit code is bad, did not pass; a cell that passed at a second try is said
mkcg "$T/ra" "rdma:CELL rdma preflight rc=1 t=0s seed=- io=- :: FAIL no ACTIVE InfiniBand port;LANE rdma done: pass=0 fail=1" \
    "4:CELL s rc=139 t=1s seed=5 io=epoll :: ;CELL i rc=3 t=1s seed=6 io=epoll :: ;LANE 4 done: pass=0 fail=2" "5:LANE 5 done: pass=0 fail=0" \
    "6:CELL ok6 rc=0 t=1s seed=1 io=epoll :: ;LANE 6 done: pass=1" \
    "7:ATTEMPT f rc=3 t=1s seed=1 io=epoll :: INCONCLUSIVE;CELL f rc=0 t=1s seed=1001 io=epoll :: ;LANE 7 done: pass=1"
for l in rdma 4 5 6 7; do mv "$T/ra/p-$l" "$T/ra/p-cluster-$l"; done; echo 1 > "$T/ra/p-cluster-6/rc"
out=$(rep "$T/ra"); hasnt "VIOLATION" codes2; has "FAIL: lane-rdma: rdma" codes2; has "CRASH: lane-4: s" codes2; has "INCONCLUSIVE: lane-4: i" codes2
has "lane-5 (no cell ran" codes2; has "FAIL: lane-6" codes2; has "1 of them only when an INCONCLUSIVE run was repeated" codes2; hasnt "lane-7" codes2
# what only the gate's own summary calls failed is listed
printf '#!/bin/sh\necho "FAIL odd (job rc 0) no STEP line"; echo "SKIPPED (p-cluster-9) CELL z SKIP"; exit 1\n' > "$T/summary"; chmod +x "$T/summary"
mkdir -p "$T/gr/tools"; cp "$GR" "$T/gr/tools/"; cp "$T/summary" "$T/gr/tools/weekly-gate.sh"
out=$("$T/gr/tools/gate-report.py" p --results "$T/r1"); [ $? = 1 ] || bad "gate-report: green although the gate's summary is red"
has "FAIL: odd" overlooked; has "FAIL: lane-9" overlooked
printf '#!/bin/sh\necho "== all is lost"; exit 1\n' > "$T/gr/tools/weekly-gate.sh"
out=$("$T/gr/tools/gate-report.py" p --results "$T/r1"); [ $? = 1 ] || bad "gate-report: green although the gate's summary is red without a name"
has "all is lost" overlooked
# a run that goes on: the starter is alive, a job runs, one waits, one failed already. No verdict, exit 10. Its end: both are failures
mkwg "$T/r5" "a:0:STEP a rc=0 t=1s" "b:1:x: FAIL: early;STEP b rc=1 t=1s"; mkdir -p "$T/r5/p-s-c"; echo "a b c d" > "$T/r5/p.steps"
sleep 300 & sp=$!
echo $sp > "$T/r5/p-s-c/pid"; printf 'rev=abc\nseed=1\ncluster=1\npid=%s\n' $sp > "$T/r5/p.info"
printf '%s\n' "MUTANTS a-mutants FAILED" "a: mutant nosync: SURVIVED (1 s)" "MUTANTS b-mutants ok" > "$T/r5/p-s-c/out"   # it knows of one already
out=$(rep "$T/r5" --wait 1); rc=$?; [ $rc = 10 ] || bad "gate-report: a run that goes on gives exit $rc, not 10: $out"
has "STILL RUNNING" running; has "1 running, 2 waiting" running; has "so far: FAIL: b" running; hasnt "ENDED" running
has "so far: SURVIVOR: c: a-mutants (the job itself goes on)" running
out=$(WG_RESULTS=$T/r5 "$GR" --running) || bad "gate-report --running: the live run is not found: $out"
# (the refusal to start a second one reads just that)
out=$(XDG_RUNTIME_DIR=$T WG_RESULTS=$T/r5 WG_WORK=$T/work "$WG" --detach --local --only '^integration-tests$' --name second 2>&1); rc=$?
[ $rc = 3 ] && [[ $out = *"another full run is alive: p:"* ]] || bad "weekly-gate --detach: a second full run is not refused (exit $rc): $out"
kill $sp; wait $sp 2> /dev/null
out=$(rep "$T/r5"); [ $? = 1 ] || bad "gate-report: a run whose starter is gone is not red"
has "DIED: c" ended; has "NEVER STARTED: d" ended; has "NEVER STARTED: the whole cluster gate" ended
WG_RESULTS=$T/r5 "$GR" --running > /dev/null && bad "gate-report --running: finds a run that has ended"
# a starter that lives on after the last job holds no verdict up; one that is a zombie is not alive
mkwg "$T/rb" "a:0:STEP a rc=0 t=1s"; echo "a" > "$T/rb/p.steps"; printf 'cluster=0\npid=%s\n' $$ > "$T/rb/p.info"
out=$(rep "$T/rb") || bad "gate-report: a run whose jobs have all ended is not judged: $out"
python3 -c 'import os,sys,time
p = os.fork()
if p == 0: os._exit(0)
open(sys.argv[1], "w").write("cluster=0\npid=%d\n" % p); time.sleep(60)' "$T/rb/z" & zp=$!
for _ in $(seq 100); do [ -s "$T/rb/z" ] && break; sleep 0.1; done; mv "$T/rb/z" "$T/rb/p.info"; echo "a b" > "$T/rb/p.steps"
out=$(rep "$T/rb"); [ $? = 1 ] || bad "gate-report: a run whose starter is a zombie is taken for a live one: $out"
has "NEVER STARTED: b" zombie; kill $zp; wait $zp 2> /dev/null
# --wait comes back when the last job ends, not when its time is up
mkwg "$T/rc" "a:0:STEP a rc=0 t=1s"; mv "$T/rc/p-s-a/rc" "$T/rc/late"; sleep 300 & sp=$!; echo $sp > "$T/rc/p-s-a/pid"
( sleep 2; mv "$T/rc/late" "$T/rc/p-s-a/rc"; kill $sp ) & t0=$SECONDS
out=$(rep "$T/rc" --wait 100) || bad "gate-report --wait: the run that ended meanwhile is not green: $out"
[ $((SECONDS - t0)) -lt 60 ] || bad "gate-report --wait: it waited $((SECONDS - t0)) s for a run that ended after 2 s"
wait $sp 2> /dev/null
# results from before this run began are those of an earlier run with its name
mkwg "$T/rd" "a:0:STEP a rc=0 t=1s"; echo a > "$T/rd/p.steps"; touch -d '1 hour ago' "$T/rd/p-s-a/rc"; printf 'cluster=0\npid=99999999\nstart=%s\n' "$(date +%s)" > "$T/rd/p.info"
out=$(rep "$T/rd"); [ $? = 1 ] || bad "gate-report: the results of an earlier run count for this one"
has "NEVER STARTED: a (its result is from an earlier run)" stale
# one log: its kind, its lines, the command above them; an honest one is no failure
out=$("$GR" --explain "$T/r3/p-s-j/out"); has "VIOLATION" explain; has "3 acknowledged rows are gone" explain
printf '%s\n' "./build/test_q /tmp/x --only slow" "test_q [slow]: FAIL: late" "make: *** [Makefile:1: q] Error 1" > "$T/one"; out=$("$GR" --explain "$T/one"); has "1: ./build/test_q" explain
out=$("$GR" --explain "$T/r1/p-s-a/out"); has "nothing in this log looks like a failure" explain
# a log of many MB: the same lines, with their numbers
python3 -c 'import sys
f = open(sys.argv[1], "w")
for i in range(400000): f.write("tsdb: WAL segment %d: cutting a torn tail of 17 bytes FAILED\n" % i)
f.write("the line above\ntest_q: FAIL: the one\n")
for i in range(1000): f.write("fuzz: %d execs\n" % i)
f.write("why it stopped\nmake: *** [Makefile:1: fuzz] Error 1\n")
for i in range(9): f.write("fuzz: another one, ok\n")
f.write("STEP f rc=2 t=1s\n")' "$T/big"
mkwg "$T/re" "f:2:x"; mv "$T/big" "$T/re/p-s-f/out"; out=$(rep "$T/re"); has "400002: test_q: FAIL: the one" big; has "401004: make: ***" big; hasnt "torn tail" big
sed -i 's/^test_q: FAIL: the one$/fuzz: started/' "$T/re/p-s-f/out"; out=$(rep "$T/re"); has "401003: why it stopped" "big, without a named failure"
"$GR" nosuch --results "$T/r5" > /dev/null 2>&1; [ $? = 2 ] || bad "gate-report: an unknown run is not exit 2"
# a pid that another process got later is no live job
sleep 300 & sp=$!
echo $sp > "$T/r5/p-s-c/pid"; touch -d '1 hour ago' "$T/r5/p-s-c/pid"
out=$(rep "$T/r5"); has "DIED: c" "a pid used again"
kill $sp; wait $sp 2> /dev/null

# 6. --detach: a real start, on a small tree of its own (two steps whose make is a stub), this machine's room made up
S=$T/tree; mkdir -p "$S/tools" "$S/.claude/skills/subagent-economy" "$T/bin" "$T/se"
cp "$WG" "$CG" "$GR" "$S/tools/"; cp -r "$ROOT/.claude/skills/subagent-economy/scripts" "$S/.claude/skills/subagent-economy/"
# (the gate asks the Makefile for its groups: that question goes to the real one)
printf '#!/bin/sh\ncase "$*" in *print-var*) exec %s -s -C "%s" print-var "$5";; esac\necho "stub make $*"; mkdir -p build; while [ -e "%s/hold" ]; do sleep 0.2; done\n' \
    "$(command -v make)" "$ROOT" "$T" > "$T/bin/make"
printf '#!/bin/sh\necho 10000\n' > "$T/bin/nproc"
# (a clock that is another one at each look, when asked for: the start in the background must not read it again)
printf '#!/bin/sh\n[ -n "$STUB_CLOCK" ] && [ "$*" = +%%s ] || exec %s "$@"\necho x >> "$STUB_CLOCK"; echo $(($(%s +%%s) - 9000 + 30 * $(wc -l < "$STUB_CLOCK")))\n' "$(command -v date)" "$(command -v date)" > "$T/bin/date"
printf '#!/bin/sh\necho "Filesystem 1024-blocks Used Available Capacity Mounted"; echo "x 1 1 ${STUB_DISK:-99999999} 1%% /"\n' > "$T/bin/df"; chmod +x "$T"/bin/*
echo "MemAvailable: 99999999 kB" > "$T/mem"; echo "MemAvailable: 9999999 kB" > "$T/lowmem"
two='^(integration-tests|selftests-integration)$'
start() { ( cd "$T" && env PATH="$T/bin:$PATH" SE_HOME="$T/se" WG_WORK="$T/w" CG_WORK="$T/cw" WG_PLACES="$T/places" WG_NO_CLUSTER="${NOCL:-1}" WG_MEMINFO="${MEM:-$T/mem}" \
    XDG_RUNTIME_DIR="$T" BGRUN_LOCAL=1 bash "$S/tools/weekly-gate.sh" --detach --local "$@" 2>&1 ); }
gr() { env PATH="$T/bin:$PATH" SE_HOME="$T/se" WG_PLACES="$T/places" WG_WORK= CG_WORK= "$S/tools/gate-report.py" "$@" 2>&1; }  # it finds WG_WORK by itself
no3() { local want=$1; shift; out=$(start "$@"); local rc=$?; [ $rc = 3 ] && [[ $out = *"$want"* ]] || bad "weekly-gate --detach $*: want exit 3 with \"$want\", got $rc: $out"; }
MEM=$T/lowmem no3 "need 12 GB of memory" --only "$two" --name low
STUB_DISK=999 no3 "needs 40 GB of disk" --only "$two" --name low
NOCL=0 MEM=$T/lowmem no3 "need 12 GB of memory" --only '^cluster$' --name low   # the cluster gate alone is something to start
out=$(start --only '^nosuchstep$'); [ $? = 2 ] || bad "weekly-gate --detach: --only that matches nothing is started: $out"
out=$(start --only "$two" --name ../up); [ $? = 2 ] || bad "weekly-gate --detach: a name with a slash is taken: $out"
: > "$T/hold"
out=$(start --only "$two" --name one --seed 7) || bad "weekly-gate --detach: a start fails: $out"
has "started one (rev" detach
for d in integration-tests selftests-integration; do   # both steps begin right after the start came back
    for _ in $(seq 100); do [ -s "$T/w/local/one-s-$d/pid" ] && break; sleep 0.1; done
    kill -0 "$(cat "$T/w/local/one-s-$d/pid")" || bad "weekly-gate: no pid of the running step $d"
done
gr --running | grep -q '^one: 0 of 2 jobs ended, 2 running, 0 waiting' || bad "gate-report --running: the run that was just started is not there: $(gr --running)"
out=$(gr one); [ $? = 10 ] || bad "gate-report: the run that was just started does not run: $out"
no3 "another full run is alive: one:" --only "$two" --name two
command rm "$T/hold"
out=$(gr one --wait 60) || bad "gate-report: the small run is not green: $out"
has "ENDED, GREEN. 2 of 2 jobs ended, 2 of them passed whole" detach; has "seed 7" detach
grep -q "stub make integration-tests" "$T/w/local/one-s-integration-tests/out" || bad "weekly-gate --detach: the step did not run its command"
no3 "results of an earlier run named one" --only "$two" --name one
# three at once: one starts, whoever comes in between is told so
for i in 1 2 3; do start --only "$two" --name "at$i" > "$T/at$i" & done; wait
[ "$(grep -l '^started at' "$T"/at[123] | wc -l)" = 1 ] || bad "weekly-gate --detach: of three starts at once not exactly one ran: $(cat "$T"/at[123])"
for i in 1 2 3; do grep -q '^started at' "$T/at$i" && { out=$(gr "at$i" --wait 60) || bad "gate-report: the one of three is not green: $out"; }; done
out=$(STUB_CLOCK=$T/clock start --only '^integration-tests$' --name noseed) || bad "weekly-gate --detach: a start without a seed fails: $out"
seed=$(echo "$out" | grep -o ', seed [0-9][0-9]*'); out=$(gr noseed --wait 60) || bad "gate-report: the run without a seed is not green: $out"
[ -n "$seed" ] && has "$seed:" "the seed that the start named" || bad "weekly-gate --detach: no seed named"
# with the cluster gate: its jepsen runs cannot be there in this tree, so every cell fails, and every one of them is listed
start_cg() { ( cd "$T" && env -u WG_NO_CLUSTER PATH="$T/bin:$PATH" SE_HOME="$T/se" WG_WORK="$T/w" CG_WORK="$T/cw" WG_PLACES="$T/places" WG_MEMINFO="$T/mem" CG_LOCAL_JOBS=8 \
    XDG_RUNTIME_DIR="$T" bash "$S/tools/weekly-gate.sh" --detach --local --only '^(integration-tests|cluster)$' --name cl 2>&1 ); }
t0=$SECONDS; out=$(start_cg) || bad "weekly-gate --detach: a start with the cluster gate fails: $out"
out=$(gr cl --wait 60); [ $? = 1 ] || bad "gate-report: a cluster gate without its programs is not red: $(echo "$out" | head -1)"
want=$(cat "$T"/cw/local/cl-cluster-*/out | grep '^CELL ' | grep -vc ' rc=0 ')
[ "$want" -gt 100 ] && [[ $out = *"; $want did not pass"* ]] && [ "$(echo "$out" | grep -c '^\[')" = "$want" ] ||
    bad "gate-report: $want cells failed, and it lists $(echo "$out" | grep -c '^\['): $(echo "$out" | head -1)"
for l in 0 1; do [ -s "$T/cw/local/cl-cluster-$l/pid" ] || bad "cluster-gate: no pid of lane $l was written down"; done
grep -L '^CELL ' "$T"/cw/local/cl-cluster-*/out | grep . && bad "cluster-gate: a lane without a cell"
cg() { ( cd "$T" && env PATH="$T/bin:$PATH" SE_HOME="$T/se" CG_WORK="$T/cw" bash "$S/tools/cluster-gate.sh" --local --only '^nosuchcell$' "$@" 2>&1 ); }
out=$(cg --name cl-cluster); [ $? = 3 ] && has "earlier run named cl-cluster" "cluster-gate, a name used again" || bad "cluster-gate: the name of an earlier run is taken: $out"
out=$(cg --lane 0); [ $? != 0 ] && has "FAIL: no cell of this lane ran" "a lane that runs nothing" || bad "cluster-gate: a lane that ran nothing passes: $out"

[ $fails -eq 0 ] && echo "test_gate_rules: ok"
exit $((fails != 0))

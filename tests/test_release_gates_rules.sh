#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The rules of tools/release-gates.sh on a stub repository (a copy of the runner, a Makefile that "builds" shell stubs, a
# stub jepsen_cluster and soak.sh), in seconds and with no build: what counts as a pass, an exit 1 never rerun and never
# cleared by a later pass or hidden by a subset filter, waivers, three harness errors, paths, stale binaries, the soak,
# the make targets of the gate, and tools/check-alerts.sh --release without promtool. `make test` runs it;
# tests/test_release_gates.sh is the same runner with real cluster runs (minutes, by hand).
set -eu
# run from `make test` / `make tsan`: the stub repositories' own make and tools/release-gates.sh must not inherit the
# parent make's jobserver, command-line variables, or binary/duration overrides (e.g. `make tsan` sets TSDBD=build-tsan/tsdbd,
# which release-gates.sh records as an uncounted override and ignores exit-0 runs).
unset MAKEFLAGS MFLAGS MAKEOVERRIDES MAKELEVEL \
      TSDBD TSDB_CLI B SECONDS RELEASE_SECONDS JEPSEN_SECONDS JEPSEN_SEED SEED NO_ARCHIVE \
      RELEASE_SET RELEASE_GEOMS RELEASE_WORKLOADS RELEASE_BUILD_DIR RELEASE_RUNS_ROOT LANES URING_LANES GATE_MACHINE \
      TSDBD_L2 ARCH CFLAGS LDFLAGS TEST_TARGET TEST_GROUPS IO

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)

BASE_TMP=${1:-${TMPDIR:-/tmp}}
mkdir -p "$BASE_TMP"
WORK_DIR=$(mktemp -d "$BASE_TMP/rg.XXXXXX") # short: the shim's socket paths below it fit in 107 bytes
RUNS5=""

cleanup() {
    local rc=$?
    # the default run scratch of (e5) is /var/tmp/tsdb-rg-<uid>/<hash>: a failed check must not leave it behind
    case "$RUNS5" in /var/tmp/tsdb-rg-*/?*) rm -rf "$RUNS5"; rmdir "$(dirname "$RUNS5")" 2>/dev/null || true ;; esac
    rm -rf "$WORK_DIR"
    exit "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap cleanup EXIT

fail() {
    echo "test_release_gates_rules: FAIL: $*" >&2
    exit 1
}

echo "=== (e) a stub repository: what counts as a pass, never rerunning an exit 1, paths, stale binaries ==="
# A scratch git repository holds a copy of the runner, a Makefile that "builds" shell stubs and a stub jepsen_cluster
# that exits with the code the test names (STUB_RC="nemesis=rc,..."), checks the length of the outagefs socket path
# like the real one (exit 2) and logs every run it starts (STUB_LOG): the rules of the runner run for real, in seconds.
STUB_RELEASE_SET=$'kill\treplicas=3\tmeta\t300\tp1\tbuilt\nslow\treplicas=3\tmeta\t300\tp1\tbuilt\npartition\treplicas=3\tmeta\t300\tp1\tbuilt'
# neither a signing key nor a hook of the user's git configuration takes part
GITC=(-c user.name=t -c user.email=t@t -c commit.gpgsign=false -c core.hooksPath=/dev/null)
make_stub_repo() { # dir
    local d=$1
    mkdir -p "$d/tools" "$d/stub"
    cp "$REPO_ROOT/tools/release-gates.sh" "$d/tools/"
    cp "$REPO_ROOT/.gitignore" "$d/.gitignore"
    cat > "$d/Makefile" <<'MK'
B ?= build
$(B)/tsdbd $(B)/tsdb $(B)/libcrashfs.so $(B)/liboutagefs.so: stub/plain.sh
	@mkdir -p $(B) && ! grep -q '#error' $< && cp $< $@ && chmod +x $@
$(B)/jepsen_cluster: stub/jepsen.sh
	@mkdir -p $(B) && cp $< $@ && chmod +x $@
# a suite gate is recorded as a pass of the commit: no binary, length or subset of the caller's environment reaches it
test runbook-test:
	@! env | grep -E '^(TSDBD|TSDB_CLI|SECONDS|JEPSEN_SECONDS|JEPSEN_SEEDS)='
upgrade-test:
	@! env | grep -E '^(TSDBD|TSDB_CLI|SECONDS|JEPSEN_SECONDS|JEPSEN_SEEDS)='
	@echo "UPGRADE_ARCHIVE=$(UPGRADE_ARCHIVE)"
# the release gate needs the PromQL unit tests to have run: the runner must say so
alert-test:
	@test "$$REQUIRE_PROMETHEUS" = 1
.PHONY: test upgrade-test runbook-test alert-test
MK
    mkdir -p "$d/tests/cluster"
    printf '#!/bin/sh\nexit 0\n' > "$d/tools/check-release-ops.sh"
    # like the real soak.sh: its workload is the tree's build/jepsen_cluster (--bin), its data goes where --dir says
    cat > "$d/tests/cluster/soak.sh" <<'SK'
#!/bin/bash
R=$(cd "$(dirname "$0")/../.." && pwd)
dir="" bin=""
while [ $# -gt 0 ]; do
    case "$1" in
        --dir) dir=$2; shift 2 ;;
        --bin) bin=$2; shift 2 ;;
        *) shift ;;
    esac
done
[ -n "$dir" ] && [ -n "$bin" ] || { echo "soak.sh: no --dir or --bin (the environment is not read)" >&2; exit 2; }
[ -x "$bin" ] || { echo "soak.sh: no binary $bin" >&2; exit 2; }
cmp -s "$bin" "$R/stub/jepsen.sh" || { echo "soak.sh: $bin is not the one of this tree" >&2; exit 2; }
echo "soak $dir" >> "$STUB_SOAK_LOG"
exit "${STUB_SOAK_RC:-0}"
SK
    printf '#!/bin/sh\nexit 0\n' > "$d/stub/plain.sh"
    {
        printf '#!/bin/bash\n'
        printf 'case " $* " in *" --release-set "*)\n'
        printf '    case " $* " in *" --check-built "*|*" --check "*) exit 0 ;; esac\n'
        printf '    printf "%%s\\n" %q; exit 0 ;;\n' "$STUB_RELEASE_SET"
        printf 'esac\n'
        cat <<'JS'
dir="" nem="" outage=0
while [ $# -gt 0 ]; do
    case "$1" in
        --dir) dir=$2; shift 2 ;;
        --nemesis) nem=$2; shift 2 ;;
        --outagefs) outage=1; shift 2 ;;
        *) shift ;;
    esac
done
echo "run $nem" >> "$STUB_LOG"
if [ "$outage" = 1 ] && [ ${#dir} -ge 90 ]; then
    sock="$dir/run.XXXXXX/n0.octl"
    [ ${#sock} -lt 108 ] || { echo "the outagefs control socket path $sock is too long" >&2; exit 2; }
fi
rc=0
for kv in ${STUB_RC//,/ }; do [ "${kv%%=*}" != "$nem" ] || rc=${kv#*=}; done
exit "$rc"
JS
    } > "$d/stub/jepsen.sh"
    (cd "$d" && git init -q . && git add -A && git "${GITC[@]}" commit -q -m stub)
}
STUB=$WORK_DIR/stub
make_stub_repo "$STUB"
export STUB_LOG=$WORK_DIR/stub.log STUB_SOAK_LOG=$WORK_DIR/soak.log
: > "$STUB_LOG"; : > "$STUB_SOAK_LOG"
stub_rg() { # extra args of the runner; the stub repo's copy of it, gate dir $SG, SECONDS from STUB_SECONDS
    (cd "$STUB" && env ${STUB_SECONDS:+SECONDS=$STUB_SECONDS} LANES=1 GATE_MACHINE=stub \
        RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" bash "$STUB/tools/release-gates.sh" HEAD --dir "$SG" "$@")
}
nrows() { grep -cvE '^(#|[[:space:]]*$)' "$1" || true; }
nruns() { wc -l < "$STUB_LOG" | tr -d ' '; }
want_rc() { # NAME WANT_NONZERO(0|1) RC
    if [ "$2" = 1 ] && [ "$3" -eq 0 ]; then fail "(e) $1: exit 0, wanted non-zero"; fi
    if [ "$2" = 0 ] && [ "$3" -ne 0 ]; then fail "(e) $1: exit $3, wanted 0"; fi
    return 0
}

# (e1) an exit 1 is never run again and no later attempt clears it
SG=$WORK_DIR/sg-e1
set +e
STUB_RC=partition=1 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --seconds 300 >"$WORK_DIR/e1.out" 2>&1
want_rc "e1 first run" 1 $?
RUNS_BEFORE=$(nruns)
STUB_RC= RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e1.out" 2>&1
want_rc "e1 --resume of an exit 1" 1 $?
[ "$(nruns)" -eq "$RUNS_BEFORE" ] || fail "(e1) --resume started a run that had exited 1"
grep -q "not running again: jc:partition:replicas=3:meta" "$WORK_DIR/e1.out" || fail "(e1) no 'not running again' line: $(cat "$WORK_DIR/e1.out")"
# a plain run (without --resume) does not start it either
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --seconds 300 >"$WORK_DIR/e1.out" 2>&1
want_rc "e1 plain run of an exit 1" 1 $?
[ "$(nruns)" -eq "$RUNS_BEFORE" ] || fail "(e1) a plain run started a run that had exited 1"
# a later passing row (what an old --resume produced) does not clear it
printf '%s\t%s\t%s\t2\t--seconds 300 --seed 2 --io auto\tstub\t0\t5\t-\n' \
    "$(git -C "$STUB" rev-parse HEAD)" "$(git -C "$STUB" rev-parse 'HEAD^{tree}')" jc:partition:replicas=3:meta >> "$SG/manifest.tsv"
OUT=$(RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --status 2>&1)
want_rc "e1 --status after a later pass" 1 $?
printf '%s\n' "$OUT" | grep -q "0 passed, 1 failed, 0 remaining" || fail "(e1) status: $OUT"
printf '%s\n' "$OUT" | grep -q "seed 1, exit 1" || fail "(e1) status does not name the seed of the exit 1: $OUT"
set -e
echo "test_release_gates_rules: (e1) ok"

# (e2) harness errors (exit 2) are rerun with the next seed, three attempts at most
SG=$WORK_DIR/sg-e2
: > "$STUB_LOG"
set +e
STUB_RC=partition=2 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --seconds 300 >"$WORK_DIR/e2.out" 2>&1
want_rc "e2 attempt 1" 1 $?
for n in 2 3; do
    STUB_RC=partition=2 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e2.out" 2>&1
    want_rc "e2 attempt $n" 1 $?
done
[ "$(nruns)" -eq 3 ] || fail "(e2) expected 3 attempts, got $(nruns)"
STUB_RC= RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e2.out" 2>&1
want_rc "e2 attempt 4" 1 $?
[ "$(nruns)" -eq 3 ] || fail "(e2) a fourth attempt was started after three harness errors"
grep -q "3 failed attempts\|failed 3 attempts" "$WORK_DIR/e2.out" || fail "(e2) no give-up line: $(cat "$WORK_DIR/e2.out")"
python3 -I - "$SG/manifest.tsv" <<'PY'
import sys
rows = [ln.rstrip("\n").split("\t") for ln in open(sys.argv[1], encoding="utf-8") if ln.strip() and not ln.startswith("#")]
assert [int(r[3]) for r in rows] == [1, 2, 3] and all(r[6] == "2" for r in rows), rows
PY
# two harness errors and then a pass: green, with a note of the earlier failures
SG=$WORK_DIR/sg-e2b
STUB_RC=partition=2 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --seconds 300 >/dev/null 2>&1
STUB_RC=partition=2 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >/dev/null 2>&1
STUB_RC= RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e2.out" 2>&1
want_rc "e2 pass after two harness errors" 0 $?
grep -q "1 passed, 0 failed, 0 remaining" "$WORK_DIR/e2.out" || fail "(e2) final status: $(cat "$WORK_DIR/e2.out")"
grep -q "2 earlier failed attempt" "$WORK_DIR/e2.out" || fail "(e2) no note of the earlier failures: $(cat "$WORK_DIR/e2.out")"
set -e
echo "test_release_gates_rules: (e2) ok"

# (e3) a short run does not satisfy the full duration; a binary override does not count; shortened full matrix is no sign-off
SG=$WORK_DIR/sg-e3
set +e
RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --seconds 8 >"$WORK_DIR/e3.out" 2>&1
want_rc "e3 subset smoke run" 0 $?
grep -q "1 passed, 0 failed, 0 remaining" "$WORK_DIR/e3.out" || fail "(e3) smoke run status: $(cat "$WORK_DIR/e3.out")"
grep -q "NOT A SIGN-OFF" "$WORK_DIR/e3.out" || fail "(e3) a duration override is not marked as no sign-off: $(cat "$WORK_DIR/e3.out")"
OUT=$(stub_rg --status --no-suite-gates 2>&1)
printf '%s\n' "$OUT" | grep -q "0 passed, 0 failed, 3 remaining" || fail "(e3) the 8 s run satisfied the 300 s entry: $OUT"
OUT=$(stub_rg --resume --dry-run --no-suite-gates 2>&1)
printf '%s\n' "$OUT" | grep -E "jc:kill:replicas=3:meta" | grep -q "^  RERUN" || fail "(e3) --resume would skip the 8 s run: $OUT"
# the same 3 entries at SECONDS=8, unfiltered: runs, but is no sign-off
SG=$WORK_DIR/sg-e3b
STUB_SECONDS=8 stub_rg --no-suite-gates >"$WORK_DIR/e3.out" 2>&1
want_rc "e3 full matrix at 8 s" 1 $?
grep -q "NOT A SIGN-OFF" "$WORK_DIR/e3.out" || fail "(e3) full 8 s matrix: no NOT A SIGN-OFF: $(cat "$WORK_DIR/e3.out")"
# a binary named in the environment: recorded, not counted
SG=$WORK_DIR/sg-e3c
TSDBD=/bin/true RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --seconds 300 >"$WORK_DIR/e3.out" 2>&1
grep -q "env:TSDBD=/bin/true" "$SG/manifest.tsv" || fail "(e3) the TSDBD override is not in the manifest"
grep -q "0 passed, 0 failed, 1 remaining" "$WORK_DIR/e3.out" || fail "(e3) a run with a TSDBD override counted: $(cat "$WORK_DIR/e3.out")"
RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e3.out" 2>&1
want_rc "e3 resume with the real binary" 0 $?
grep -q "1 passed, 0 failed, 0 remaining" "$WORK_DIR/e3.out" || fail "(e3) status after the real run: $(cat "$WORK_DIR/e3.out")"
set -e
echo "test_release_gates_rules: (e3) ok"

# (e4) --no-archive: make is always asked, so a binary of an older commit is not taken for this one
SG=$WORK_DIR/sg-e4
STUB4=$WORK_DIR/stub4
make_stub_repo "$STUB4"
set +e
(cd "$STUB4" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$SG" --dry-run >/dev/null 2>&1)
want_rc "e4 build at the first commit" 0 $?
printf '#!/bin/sh\n#error this commit does not compile\n' > "$STUB4/stub/plain.sh"
(cd "$STUB4" && git add -A && git "${GITC[@]}" commit -q -m broken)
(cd "$STUB4" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e4b" --dry-run >"$WORK_DIR/e4.out" 2>&1)
want_rc "e4 a commit that does not compile, with old binaries in build/" 1 $?
set -e
echo "test_release_gates_rules: (e4) ok"

# (e5) the default gate directory: ignored by git, a --no-archive manifest still usable, sockets short enough
# (the rules of .gitignore are tried in a repository of their own: a source tree copied or unpacked without .git runs this too)
git init -q "$WORK_DIR/ign"
cp "$REPO_ROOT/.gitignore" "$WORK_DIR/ign/.gitignore"
git -C "$WORK_DIR/ign" check-ignore -q build-release/x || fail "(e5) build-release/ is not in .gitignore"
LONGROOT=$WORK_DIR/$(printf 'r%.0s' $(seq 1 45))
mkdir -p "$LONGROOT"
STUB5=$LONGROOT/tsdb
make_stub_repo "$STUB5"
stub5() { (cd "$STUB5" && LANES=1 GATE_MACHINE=stub RELEASE_BUILD_DIR="$WORK_DIR/build-release" \
    RELEASE_SET=slow RELEASE_WORKLOADS=meta SECONDS=300 bash tools/release-gates.sh HEAD "$@"); }
set +e
OUT=$(stub5 --dry-run 2>&1)
want_rc "e5 dry run without --dir" 0 $?
LONGEST=$(printf '%s\n' "$OUT" | sed -n 's/^  longest outagefs socket path: \([0-9]*\) .*/\1/p')
[ -n "$LONGEST" ] && [ "$LONGEST" -le 107 ] || fail "(e5) the default run scratch makes outagefs sockets of '$LONGEST' bytes: $OUT"
RUNS5=$(printf '%s\n' "$OUT" | sed -n 's/^  runs dir: //p')
case "$RUNS5" in "$STUB5"*) fail "(e5) the run scratch is inside the long checkout: $RUNS5" ;; esac
# the real thing: an outagefs entry without --dir runs (the stub exits 2 on a socket path that is too long)
: > "$STUB_LOG"
stub5 >"$WORK_DIR/e5.out" 2>&1
want_rc "e5 outagefs entry with the default directories" 0 $?
grep -q "1 passed, 0 failed, 0 remaining" "$WORK_DIR/e5.out" || fail "(e5) status: $(cat "$WORK_DIR/e5.out")"
# a --dir that is too long for the sockets is refused before the first run
LONGDIR=$WORK_DIR/$(printf 'd%.0s' $(seq 1 100))
: > "$STUB_LOG"
(cd "$STUB5" && RELEASE_BUILD_DIR="$WORK_DIR/build-release" RELEASE_SET=slow RELEASE_WORKLOADS=meta \
    bash tools/release-gates.sh HEAD --dir "$LONGDIR" >"$WORK_DIR/e5.out" 2>&1)
want_rc "e5 a --dir too long for the sockets" 1 $?
grep -q -- "--dir" "$WORK_DIR/e5.out" || fail "(e5) the refusal does not name --dir: $(cat "$WORK_DIR/e5.out")"
[ "$(nruns)" -eq 0 ] || fail "(e5) a run started under a --dir that is too long"
# --no-archive on a clean tree: the first run must not make the tree dirty (its manifest is then refused)
STUB6=$WORK_DIR/stub6
make_stub_repo "$STUB6"
stub6() { (cd "$STUB6" && NO_ARCHIVE=1 LANES=1 GATE_MACHINE=stub RELEASE_SET=kill RELEASE_WORKLOADS=meta \
    RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" bash tools/release-gates.sh HEAD --seconds 300 "$@"); }
stub6 --no-suite-gates >"$WORK_DIR/e6.out" 2>&1
want_rc "e5 no-archive run, default directory" 0 $?
[ -z "$(git -C "$STUB6" status --porcelain)" ] || fail "(e5) the gate run left the tree dirty: $(git -C "$STUB6" status --porcelain)"
OUT=$(stub6 --status 2>&1)
want_rc "e5 no-archive --status on its own manifest" 0 $?
printf '%s\n' "$OUT" | grep -q "1 passed, 0 failed, 0 remaining" || fail "(e5) no-archive status: $OUT"
set -e
echo "test_release_gates_rules: (e5) ok"

# The id of an entry under a filter has the filtered workloads, the full plan's has all of them: stub with two workloads
STUB_RELEASE_SET2=$'kill\treplicas=3\tmeta,kv\t300\tp1\tbuilt\nslow\treplicas=3\tmeta,kv\t300\tp1\tbuilt\npartition\treplicas=3\tmeta,kv\t300\tp1\tbuilt'
FULLID=jc:kill:replicas=3:meta,kv
SUBID=jc:kill:replicas=3:meta
nsoak() { wc -l < "$STUB_SOAK_LOG" | tr -d ' '; }

# (e6) an exit 1 recorded under a subset filter fails the full matrix of the same commit, whose run ids differ
STUB_SAVE=$STUB
STUB=$WORK_DIR/stub7
STUB_RELEASE_SET=$STUB_RELEASE_SET2 make_stub_repo "$STUB"
SG=$WORK_DIR/sg-e6
: > "$STUB_LOG"
set +e
STUB_RC=kill=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --seconds 300 --no-suite-gates >"$WORK_DIR/e6.out" 2>&1
want_rc "e6 subset run with an exit 1" 1 $?
OUT=$(stub_rg --seconds 300 --no-suite-gates --status 2>&1)
want_rc "e6 --status of the full plan" 1 $?
printf '%s\n' "$OUT" | grep -q "1 failed" || fail "(e6) the full plan's status does not count the exit 1 of the subset run: $OUT"
printf '%s\n' "$OUT" | grep -q "$SUBID (seed 1, exit 1" || fail "(e6) the full plan's status does not name the subset run: $OUT"
stub_rg --seconds 300 --no-suite-gates --resume >"$WORK_DIR/e6.out" 2>&1
want_rc "e6 full --resume beside an exit 1 of a subset run" 1 $?
grep -q "$SUBID" "$WORK_DIR/e6.out" || fail "(e6) the full --resume does not name the subset run: $(cat "$WORK_DIR/e6.out")"
OUT=$(stub_rg --seconds 300 --no-suite-gates --status 2>&1)
want_rc "e6 --status after every planned run passed" 1 $?
printf '%s\n' "$OUT" | grep -q "3 passed, 1 failed, 0 remaining" || fail "(e6) status after the full resume: $OUT"
# a waiver clears it, by run id and seed, whatever plan it was made under
stub_rg --waive "$SUBID:1" "the subset run was a coverage check" >/dev/null 2>&1
want_rc "e6 --waive" 0 $?
OUT=$(stub_rg --seconds 300 --no-suite-gates --status 2>&1)
want_rc "e6 --status after the waiver" 0 $?
printf '%s\n' "$OUT" | grep -q "3 passed, 0 failed, 0 remaining" || fail "(e6) status after the waiver: $OUT"
set -e
STUB=$STUB_SAVE
echo "test_release_gates_rules: (e6) ok"

# (e7) the soak: an exit 1 is never rerun and shows in the matrix's --status (and the matrix's in --soak --status);
#      a fresh archive builds what soak.sh runs (jepsen_cluster); the soak is told its directory and binary
SG=$WORK_DIR/sg-e7
: > "$STUB_SOAK_LOG"
set +e
STUB_SOAK_RC=1 stub_rg --soak >"$WORK_DIR/e7.out" 2>&1
want_rc "e7 soak with an exit 1" 1 $?
[ "$(nsoak)" -eq 1 ] || fail "(e7) the soak did not run once (a fresh archive has no jepsen_cluster until the runner builds it): $(cat "$WORK_DIR/e7.out")"
grep -q "^soak $SG/runs/" "$STUB_SOAK_LOG" || fail "(e7) the soak was not given a directory under the run scratch: $(cat "$STUB_SOAK_LOG")"
STUB_SOAK_RC=0 stub_rg --soak --resume >"$WORK_DIR/e7.out" 2>&1
want_rc "e7 soak --resume after an exit 1" 1 $?
[ "$(nsoak)" -eq 1 ] || fail "(e7) --soak --resume ran a soak that had exited 1"
grep -q "not running again: soak:72h" "$WORK_DIR/e7.out" || fail "(e7) no 'not running again' line: $(cat "$WORK_DIR/e7.out")"
OUT=$(RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --seconds 300 --no-suite-gates --status 2>&1)
want_rc "e7 matrix --status beside an exit 1 of the soak" 1 $?
printf '%s\n' "$OUT" | grep -q "soak:72h (seed 1, exit 1" || fail "(e7) the matrix status does not name the soak: $OUT"
# the other way round: a matrix violation in --soak --status
SG=$WORK_DIR/sg-e7b
STUB_RC=kill=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --seconds 300 --no-suite-gates >/dev/null 2>&1
OUT=$(stub_rg --soak --status 2>&1)
want_rc "e7 --soak --status beside an exit 1 of the matrix" 1 $?
printf '%s\n' "$OUT" | grep -q "jc:kill:replicas=3:meta" || fail "(e7) the soak status does not name the matrix run: $OUT"
# a passing soak is a pass
SG=$WORK_DIR/sg-e7c
STUB_SOAK_RC=0 stub_rg --soak >"$WORK_DIR/e7.out" 2>&1
want_rc "e7 passing soak" 0 $?
grep -q "1 passed, 0 failed, 0 remaining" "$WORK_DIR/e7.out" || fail "(e7) passing soak status: $(cat "$WORK_DIR/e7.out")"
# --no-archive: the soak's binary is made from the tree, not left from an older commit
STUB8=$WORK_DIR/stub8
make_stub_repo "$STUB8"
(cd "$STUB8" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e7d" --dry-run >/dev/null 2>&1)
want_rc "e7 build at the first commit" 0 $?
printf '# the next commit\n' >> "$STUB8/stub/jepsen.sh"
(cd "$STUB8" && git add -A && git "${GITC[@]}" commit -q -m next)
(cd "$STUB8" && NO_ARCHIVE=1 LANES=1 RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e7e" --soak \
    >"$WORK_DIR/e7.out" 2>&1)
want_rc "e7 --no-archive soak after a commit that changed jepsen_cluster" 0 $?
set -e
echo "test_release_gates_rules: (e7) ok"

# (e8) three harness errors lock a run; --waive of one of them (the cause is repaired) opens it again
SG=$WORK_DIR/sg-e8
: > "$STUB_LOG"
set +e
STUB_RC=partition=2 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --seconds 300 >/dev/null 2>&1
for n in 2 3; do
    STUB_RC=partition=2 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >/dev/null 2>&1
done
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e8.out" 2>&1
want_rc "e8 --resume after three harness errors" 1 $?
[ "$(nruns)" -eq 3 ] || fail "(e8) a run was started after three harness errors without a waiver"
grep -q -- "--waive" "$WORK_DIR/e8.out" || fail "(e8) the give-up line does not name --waive: $(cat "$WORK_DIR/e8.out")"
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --waive "jc:partition:replicas=3:meta:3" "machine was out of memlock" >/dev/null 2>&1
want_rc "e8 --waive of a harness error" 0 $?
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e8.out" 2>&1
want_rc "e8 --resume after the waiver" 0 $?
[ "$(nruns)" -eq 4 ] || fail "(e8) the waived run was not started again (runs: $(nruns))"
grep -q "1 passed, 0 failed, 0 remaining" "$WORK_DIR/e8.out" || fail "(e8) status after the waiver and the pass: $(cat "$WORK_DIR/e8.out")"
# an attempt that passed cannot be waived
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --waive "jc:partition:replicas=3:meta:4" "it passed" >/dev/null 2>&1
want_rc "e8 --waive of a pass" 1 $?
set -e
echo "test_release_gates_rules: (e8) ok"

# (e9) a waiver clears one attempt, never a later exit 1 of the same run, and is no pass by itself
SG=$WORK_DIR/sg-e9
: > "$STUB_LOG"
set +e
STUB_RC=partition=1 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --seconds 300 >/dev/null 2>&1
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --waive "jc:partition:replicas=3:meta:1" "a coverage check" >/dev/null 2>&1
want_rc "e9 --waive" 0 $?
OUT=$(RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --status --seconds 300 2>&1)
printf '%s\n' "$OUT" | grep -q "0 passed" || fail "(e9) a waiver counted as a pass: $OUT"
STUB_RC=partition=1 RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e9.out" 2>&1
want_rc "e9 the waived run exits 1 again" 1 $?
[ "$(nruns)" -eq 2 ] || fail "(e9) the waived run was not started once"
RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --resume --seconds 300 >"$WORK_DIR/e9.out" 2>&1
want_rc "e9 --resume after the second exit 1" 1 $?
[ "$(nruns)" -eq 2 ] || fail "(e9) a waiver cleared a later exit 1 of the same run"
OUT=$(RELEASE_SET=partition RELEASE_WORKLOADS=meta stub_rg --status --seconds 300 2>&1)
printf '%s\n' "$OUT" | grep -q "seed 2, exit 1" || fail "(e9) status does not name the second exit 1: $OUT"
set -e
echo "test_release_gates_rules: (e9) ok"

# (e10) a TSDB_CLI override is recorded and not counted, like TSDBD
SG=$WORK_DIR/sg-e10
set +e
TSDB_CLI=/bin/true RELEASE_SET=kill RELEASE_WORKLOADS=meta stub_rg --seconds 300 >"$WORK_DIR/e10.out" 2>&1
grep -q "env:TSDB_CLI=/bin/true" "$SG/manifest.tsv" || fail "(e10) the TSDB_CLI override is not in the manifest"
grep -q "0 passed, 0 failed, 1 remaining" "$WORK_DIR/e10.out" || fail "(e10) a run with a TSDB_CLI override counted: $(cat "$WORK_DIR/e10.out")"
set -e
echo "test_release_gates_rules: (e10) ok"

# (e11) a --no-archive manifest is not an archive run's: own default directory, refused in a shared --dir
set +e
OUT=$(stub6 --status 2>&1)
printf '%s\n' "$OUT" | grep -q "1 passed" || fail "(e11) no-archive status lost its manifest: $OUT"
(cd "$STUB6" && LANES=1 GATE_MACHINE=stub RELEASE_SET=kill RELEASE_WORKLOADS=meta RELEASE_BUILD_DIR="$WORK_DIR/build-release6" \
    RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" bash tools/release-gates.sh HEAD --seconds 300 --status >"$WORK_DIR/e11.out" 2>&1)
grep -q "0 passed, 0 failed, 1 remaining" "$WORK_DIR/e11.out" || fail "(e11) an archive status took the no-archive manifest: $(cat "$WORK_DIR/e11.out")"
SG=$WORK_DIR/sg-e11
(cd "$STUB6" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" \
    bash tools/release-gates.sh HEAD --seconds 300 --no-suite-gates --dir "$SG" >/dev/null 2>&1)
want_rc "e11 no-archive run in a directory" 0 $?
(cd "$STUB6" && RELEASE_BUILD_DIR="$WORK_DIR/build-release6" RELEASE_SET=kill RELEASE_WORKLOADS=meta RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" \
    bash tools/release-gates.sh HEAD --seconds 300 --status --dir "$SG" >"$WORK_DIR/e11.out" 2>&1)
want_rc "e11 archive --status in a no-archive directory" 1 $?
grep -q "noarchive" "$WORK_DIR/e11.out" || fail "(e11) the refusal does not name the no-archive tree: $(cat "$WORK_DIR/e11.out")"
set -e
echo "test_release_gates_rules: (e11) ok"

# (e12) the gate's make targets: alert-test runs with REQUIRE_PROMETHEUS=1 (the stub fails without it); every gate is run
SG=$WORK_DIR/sg-e12
set +e
stub_rg --seconds 300 >"$WORK_DIR/e12.out" 2>&1
want_rc "e12 full matrix with suite gates" 0 $?
for g in check-release-ops make-test make-upgrade-test make-runbook-test make-alert-test; do
    awk -F'\t' -v g="gate:$g" '$3 == g && $7 == 0 { f = 1 } END { exit !f }' "$SG/manifest.tsv" || fail "(e12) gate:$g did not pass: $(cat "$WORK_DIR/e12.out")"
done
grep -q "^UPGRADE_ARCHIVE=0$" "$SG"/logs/gate*make-upgrade-test*.log || fail "(e12) archive gate:make-upgrade-test did not pass UPGRADE_ARCHIVE=0"
# --no-archive runs against the live checkout and must NOT force UPGRADE_ARCHIVE=0
SG=$WORK_DIR/sg-e12c
(cd "$STUB" && NO_ARCHIVE=1 LANES=1 GATE_MACHINE=stub RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs" \
    bash tools/release-gates.sh HEAD --seconds 300 --dir "$SG" >"$WORK_DIR/e12c.out" 2>&1)
want_rc "e12c --no-archive full matrix with suite gates" 0 $?
awk -F'\t' '$3 == "gate:make-upgrade-test" && $7 == 0 { f = 1 } END { exit !f }' "$SG/manifest.tsv" || fail "(e12c) gate:make-upgrade-test did not pass"
grep -q "^UPGRADE_ARCHIVE=$" "$SG"/logs/gate*make-upgrade-test*.log || fail "(e12c) --no-archive gate:make-upgrade-test unexpectedly set UPGRADE_ARCHIVE"
# the same with a server, a CLI and a length in the environment: the suite gates do not see them
SG=$WORK_DIR/sg-e12b
TSDBD=/bin/true TSDB_CLI=/bin/true JEPSEN_SECONDS=5 JEPSEN_SEEDS=1 stub_rg >"$WORK_DIR/e12.out" 2>&1
for g in make-test make-upgrade-test make-runbook-test; do
    awk -F'\t' -v g="gate:$g" '$3 == g && $7 == 0 { f = 1 } END { exit !f }' "$SG/manifest.tsv" ||
        fail "(e12) gate:$g saw the caller's TSDBD, TSDB_CLI or JEPSEN_*: $(cat "$WORK_DIR/e12.out" "$SG"/logs/gate*make-test*.log)"
done
set -e
echo "test_release_gates_rules: (e12) ok"

# (e13) the run scratch: a symlinked parent is refused; two checkouts of one commit never share a scratch
mkdir -p "$WORK_DIR/real-runs"
ln -s "$WORK_DIR/real-runs" "$WORK_DIR/link-runs"
set +e
(cd "$STUB" && LANES=1 GATE_MACHINE=stub RELEASE_SET=kill RELEASE_WORKLOADS=meta RELEASE_BUILD_DIR="$WORK_DIR/build-release13" \
    RELEASE_RUNS_ROOT="$WORK_DIR/link-runs" bash tools/release-gates.sh HEAD --seconds 300 >"$WORK_DIR/e13.out" 2>&1)
want_rc "e13 a run scratch parent that is a symlink" 1 $?
grep -q "symlink" "$WORK_DIR/e13.out" || fail "(e13) the refusal does not say symlink: $(cat "$WORK_DIR/e13.out")"
(cd "$STUB" && LANES=1 GATE_MACHINE=stub RELEASE_SET=kill RELEASE_WORKLOADS=meta RELEASE_BUILD_DIR="$WORK_DIR/build-release13" \
    RELEASE_RUNS_ROOT="$WORK_DIR/link-runs/" bash tools/release-gates.sh HEAD --seconds 300 >"$WORK_DIR/e13.out" 2>&1)
want_rc "e13 the same with a trailing slash" 1 $?
[ -z "$(ls -A "$WORK_DIR/real-runs")" ] || fail "(e13) a refused run scratch was made behind the symlink: $(ls -A "$WORK_DIR/real-runs")"
git clone -q "$STUB" "$WORK_DIR/stub-clone"
runs_of() { (cd "$1" && RELEASE_BUILD_DIR="$WORK_DIR/build-release13" RELEASE_RUNS_ROOT="$WORK_DIR/real-runs" RELEASE_SET=kill RELEASE_WORKLOADS=meta \
    bash tools/release-gates.sh HEAD --seconds 300 --dry-run 2>&1 | sed -n 's/^  runs dir: //p'); }
[ "$(git -C "$STUB" rev-parse HEAD)" = "$(git -C "$WORK_DIR/stub-clone" rev-parse HEAD)" ] || fail "(e13) the clone is another commit"
A13=$(runs_of "$STUB"); B13=$(runs_of "$WORK_DIR/stub-clone")
[ -n "$A13" ] && [ -n "$B13" ] && [ "$A13" != "$B13" ] || fail "(e13) two checkouts of one commit share a run scratch: '$A13' '$B13'"
C13=$(NO_ARCHIVE=1 runs_of "$STUB")
[ -n "$C13" ] && [ "$C13" != "$A13" ] || fail "(e13) an archive and a --no-archive run of one commit share a run scratch: '$A13' '$C13'"
set -e
echo "test_release_gates_rules: (e13) ok"

# (e14) tools/check-alerts.sh --release without promtool and podman fails naming the skipped tests; --no-promtool passes
NOPROM=$WORK_DIR/nopromtool-bin
mkdir -p "$NOPROM"
for tool in bash sh python3 env grep sed awk find sort head tail cat dirname mktemp rm cp mkdir tr cut wc ls basename uniq xargs date sleep; do
    if command -v "$tool" >/dev/null 2>&1; then ln -sf "$(command -v "$tool")" "$NOPROM/$tool"; fi
done
set +e
OUT=$(cd "$REPO_ROOT" && env PATH="$NOPROM" REQUIRE_PROMETHEUS= bash tools/check-alerts.sh --release 2>&1)
want_rc "e14 check-alerts --release without promtool" 1 $?
printf '%s\n' "$OUT" | grep -q "PromQL unit tests did not run" || fail "(e14) --release without promtool failed for another reason: $OUT"
OUT=$(cd "$REPO_ROOT" && env PATH="$NOPROM" REQUIRE_PROMETHEUS=1 bash tools/check-alerts.sh 2>&1)
want_rc "e14 check-alerts with REQUIRE_PROMETHEUS=1 and no promtool" 1 $?
OUT=$(cd "$REPO_ROOT" && env PATH="$NOPROM" bash tools/check-alerts.sh --release --no-promtool 2>&1)
want_rc "e14 check-alerts --release --no-promtool" 0 $?
set -e
echo "test_release_gates_rules: (e14) ok"

# (e15) --status may run beside a running matrix: it never rebuilds a binary that exists (a lane may be running it)
STUB9=$WORK_DIR/stub9
make_stub_repo "$STUB9"
set +e
(cd "$STUB9" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e15a" --dry-run >/dev/null 2>&1)
want_rc "e15 build" 0 $?
cp "$STUB9/build/jepsen_cluster" "$WORK_DIR/jepsen.before"
printf '# edited after the build\n' >> "$STUB9/stub/jepsen.sh"
(cd "$STUB9" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e15b" --status >"$WORK_DIR/e15.out" 2>&1)
want_rc "e15 --status after an edit" 0 $?
cmp -s "$STUB9/build/jepsen_cluster" "$WORK_DIR/jepsen.before" || fail "(e15) --status rebuilt jepsen_cluster"
(cd "$STUB9" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e15c" --dry-run >/dev/null 2>&1)
cmp -s "$STUB9/build/jepsen_cluster" "$WORK_DIR/jepsen.before" && fail "(e15) a dry run did not ask make for the edited jepsen_cluster"
# a tree that does not compile still has a --status
printf '#!/bin/sh\n#error broken\n' > "$STUB9/stub/plain.sh"
(cd "$STUB9" && NO_ARCHIVE=1 RELEASE_SET=kill RELEASE_WORKLOADS=meta bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e15b" --status >"$WORK_DIR/e15.out" 2>&1)
want_rc "e15 --status of a tree that does not compile" 0 $?
set -e
echo "test_release_gates_rules: (e15) ok"

# (e16) an rdma-qperr entry (--peer-rdma on) needs an ACTIVE InfiniBand/RoCE port: a host without one is refused before anything
# starts (exit 2, the reason named), never a run that ends as a harness error or an unrepeatable VIOLATION
STUB16=$WORK_DIR/stub16
STUB_RELEASE_SET=$'rdma-qperr\treplicas=3\tmeta\t300\tp1\tbuilt' make_stub_repo "$STUB16"
set +e
(cd "$STUB16" && GATE_RDMA_STATE_GLOB="$WORK_DIR/no-such-port/*/state" NO_ARCHIVE=1 RELEASE_SET=rdma-qperr RELEASE_WORKLOADS=meta \
    bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e16a" > "$WORK_DIR/e16a.out" 2>&1)
rc16=$?
[ "$rc16" -eq 2 ] || fail "(e16) a host without an ACTIVE RDMA port: exit $rc16, wanted 2: $(tail -n 3 "$WORK_DIR/e16a.out")"
grep -q 'ACTIVE InfiniBand/RoCE port' "$WORK_DIR/e16a.out" || fail "(e16) the refusal does not name the missing port: $(cat "$WORK_DIR/e16a.out")"
[ -e "$WORK_DIR/sg-e16a/manifest.tsv" ] && fail "(e16) the refused run left a manifest"
mkdir -p "$WORK_DIR/fake-port/rxe0"; echo "4: ACTIVE" > "$WORK_DIR/fake-port/rxe0/state"
# not --dry-run: a dry run exits before the port check, so it could not tell a broken check from a good one
: > "$STUB_LOG"
(cd "$STUB16" && GATE_RDMA_STATE_GLOB="$WORK_DIR/fake-port/*/state" LANES=1 GATE_MACHINE=stub RELEASE_RUNS_ROOT="$WORK_DIR/stub-runs16" \
    NO_ARCHIVE=1 RELEASE_SET=rdma-qperr RELEASE_WORKLOADS=meta \
    bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e16b" --seconds 300 --no-suite-gates > "$WORK_DIR/e16b.out" 2>&1)
want_rc "e16 a host with an ACTIVE port" 0 $?
grep -q '^run rdma-qperr$' "$STUB_LOG" || fail "(e16) a host with an ACTIVE port started no rdma-qperr run: $(tail -n 5 "$WORK_DIR/e16b.out")"
# a port that is not ACTIVE is as good as none
echo "1: DOWN" > "$WORK_DIR/fake-port/rxe0/state"
(cd "$STUB16" && GATE_RDMA_STATE_GLOB="$WORK_DIR/fake-port/*/state" NO_ARCHIVE=1 RELEASE_SET=rdma-qperr RELEASE_WORKLOADS=meta \
    bash tools/release-gates.sh HEAD --dir "$WORK_DIR/sg-e16c" > "$WORK_DIR/e16c.out" 2>&1)
[ $? -eq 2 ] || fail "(e16) a DOWN port was accepted: $(tail -n 3 "$WORK_DIR/e16c.out")"
set -e
echo "test_release_gates_rules: (e16) ok"

echo "test_release_gates_rules: ALL PASSED"

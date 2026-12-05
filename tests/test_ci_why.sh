#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# .github/scripts/ci-why.sh, the annotations of a failed CI step: a failing line and make's error line as before, and
# each of the first two sanitizer reports as one line that names the function that raced or faulted (its SUMMARY), the
# two accesses and the top frames of each stack, without the runner's paths, addresses or build ids. CI units 2f
# (2026-12-05) showed only "WARNING: ThreadSanitizer: data race" for a race in test_tier: the stack was in the log only.
# Runs with every awk on the machine (the CI runner's is mawk). Seconds, no build.
set -u
here=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/test_ci_why.XXXXXX") || exit 1
trap 'rm -rf "$tmp"' EXIT
fail() { echo "test_ci_why: FAIL: $*"; exit 1; }

cat > "$tmp/make-tsan.log" <<'EOF'
./build-tsan/test_tier /tmp
==================
WARNING: ThreadSanitizer: data race (pid=24052)
  Write of size 4 at 0x555555558014 by thread T3:
    #0 tier_writer /build/w/src/tier.c:40 (test_tier+0x1286) (BuildId: 8ccd218ecd9d17997f757e4ef6c065a44010bfe0)
    #1 worker_main /build/w/src/tierctl.c:77 (test_tier+0x1300) (BuildId: 8ccd218ecd9d17997f757e4ef6c065a44010bfe0)
    #2 inner /build/w/src/tierctl.c:90 (test_tier+0x1310) (BuildId: 8ccd218ecd9d17997f757e4ef6c065a44010bfe0)
    #3 deep_frame_not_kept /build/w/src/tierctl.c:99 (test_tier+0x1320) (BuildId: 8ccd218ecd9d17997f757e4ef6c065a44010bfe0)

  Previous read of size 4 at 0x555555558014 by main thread:
    #0 tier_reader /build/w/src/tier.c:52 (test_tier+0x12e7) (BuildId: 8ccd218ecd9d17997f757e4ef6c065a44010bfe0)

  Location is heap block of size 64 at 0x7b0c00000000 allocated by main thread:
    #0 malloc ../../../../src/libsanitizer/tsan/tsan_interceptors_posix.cpp:666 (libtsan.so.2+0x5cb02)

  Thread T3 (tid=3070006, running) created by main thread at:
    #0 pthread_create ../../../../src/libsanitizer/tsan/tsan_interceptors_posix.cpp:1078 (libtsan.so.2+0x5cb02)
    #1 tierctl_start /build/w/src/tierctl.c:20 (test_tier+0x12db) (BuildId: 8ccd218ecd9d17997f757e4ef6c065a44010bfe0)

SUMMARY: ThreadSanitizer: data race /build/w/src/tier.c:40 in tier_writer
==================
==================
WARNING: ThreadSanitizer: data race (pid=24052)
  Read of size 8 at 0x1 by thread T1:
    #0 second_report /build/w/src/b.c:1 (test_tier+0x1)
SUMMARY: ThreadSanitizer: data race /build/w/src/b.c:1 in second_report
==================
==================
WARNING: ThreadSanitizer: data race (pid=24052)
  Read of size 8 at 0x2 by thread T2:
    #0 third_report /build/w/src/c.c:1 (test_tier+0x2)
SUMMARY: ThreadSanitizer: data race /build/w/src/c.c:1 in third_report
==================
make[1]: *** [Makefile:713: test-units-b6] Error 66
EOF

cat > "$tmp/make-asan.log" <<'EOF'
=================================================================
==3128444==ERROR: AddressSanitizer: heap-use-after-free on address 0x7506573e0010 at pc 0x611fc7bdd226 bp 0x7ffc59b166a0 sp 0x7ffc59b16690
READ of size 4 at 0x7506573e0010 thread T0
    #0 0x611fc7bdd225 in eng_read /build/w/src/db.c:2
    #1 0x78e65802a600 in __libc_start_call_main ../sysdeps/nptl/libc_start_call_main.h:59

0x7506573e0010 is located 0 bytes inside of 4-byte region [0x7506573e0010,0x7506573e0014)
freed by thread T1 here:
    #0 0x78e65852a3ff in free ../../../../src/libsanitizer/asan/asan_malloc_linux.cpp:51
    #1 0x611fc7bdd1ee in eng_close /build/w/src/db.c:9

SUMMARY: AddressSanitizer: heap-use-after-free /build/w/src/db.c:2 in eng_read
Shadow bytes around the buggy address:
  0x7506573dfd80: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
EOF

printf 'test_x: FAIL: a plain failure\nmake: *** [Makefile:1: test] Error 1\n' > "$tmp/make-test.log"

# test_cluster's copy of a server's report: two spaces in, its first 12 lines, no SUMMARY (tests/test_cluster.c, die);
# then another server's report that is only an indented SUMMARY
cat > "$tmp/make-cluster.log" <<'EOF'
test_cluster [jointpause]: FAIL: something timed out
  -- server 1's log has a sanitizer report (/build/w/scratch/n1.log):
  WARNING: ThreadSanitizer: data race (pid=777)
    Write of size 8 at 0x7b0400000010 by thread T4:
      #0 repl_tick /build/w/server/repld.c:2000 (tsdbd+0x10)
      #1 vol_main /build/w/server/repld.c:3600 (tsdbd+0x20)
      #2 frame_two /build/w/server/repld.c:3700 (tsdbd+0x30)
      #3 frame_three /build/w/server/repld.c:3800 (tsdbd+0x40)

    Previous read of size 8 at 0x7b0400000010 by thread T2:
      #0 cluster_main /build/w/server/cluster.c:11900 (tsdbd+0x50)
      #1 start_thread nptl/pthread_create.c:447 (libc.so.6+0x60)
  -- server 2's log has a sanitizer report (/build/w/scratch/n2.log):
  WARNING: ThreadSanitizer: thread leak (pid=778)
    SUMMARY: ThreadSanitizer: thread leak /build/w/server/tsdbd.c:10 in main
EOF
# a report that never ends, then a long log
{
    echo '  WARNING: ThreadSanitizer: data race (pid=1)'
    i=0
    while [ $i -lt 50000 ]; do
        echo "  plain output line $i of a log that goes on"
        i=$((i + 1))
    done
} > "$tmp/make-long.log"

awks=$(for a in mawk gawk busybox-awk awk; do command -v "$a" 2>/dev/null; done | sort -u)
[ -n "$awks" ] || fail "no awk"
n=0
for a in $awks; do
    mkdir -p "$tmp/bin"
    ln -sf "$a" "$tmp/bin/awk"
    out=$(PATH="$tmp/bin:$PATH" sh "$here/.github/scripts/ci-why.sh" "$tmp/make-tsan.log" "$tmp/make-asan.log" "$tmp/make-test.log")
    san=$(printf '%s\n' "$out" | grep 'sanitizer report::')
    t=$(printf '%s\n' "$san" | grep '^::error title=make-tsan.log sanitizer report::')
    [ "$(printf '%s\n' "$t" | grep -c .)" = 2 ] || fail "$a: not the first two TSan reports, one line each: $t"
    first=$(printf '%s\n' "$t" | head -n 1)
    case "$first" in
    "::error title=make-tsan.log sanitizer report::SUMMARY: ThreadSanitizer: data race src/tier.c:40 in tier_writer || "*) ;;
    *) fail "$a: the summary does not come first: $first" ;;
    esac
    for want in 'Write of size 4 at 0x555555558014 by thread T3: | #0 tier_writer src/tier.c:40 | #1 worker_main src/tierctl.c:77 | #2 inner src/tierctl.c:90 ||' \
        'Previous read of size 4 at 0x555555558014 by main thread: | #0 tier_reader src/tier.c:52 ||' \
        'Thread T3 (tid=3070006, running) created by main thread at:' '#1 tierctl_start src/tierctl.c:20'; do
        case "$first" in *"$want"*) ;; *) fail "$a: the report lacks '$want': $first" ;; esac
    done
    case "$first" in *deep_frame_not_kept* | */build/* | *BuildId* | *+0x*) fail "$a: a fourth frame, a runner path, a build id or an offset: $first" ;; esac
    printf '%s\n' "$t" | grep -q 'second_report' || fail "$a: the second report is missing"
    printf '%s\n' "$san" | grep -q 'third_report' && fail "$a: a third report was annotated"
    asan=$(printf '%s\n' "$san" | grep '^::error title=make-asan.log sanitizer report::')
    case "$asan" in
    *'SUMMARY: AddressSanitizer: heap-use-after-free src/db.c:2 in eng_read || '*'READ of size 4 at 0x7506573e0010 thread T0 | #0 eng_read src/db.c:2'*'freed by thread T1 here: | #0 free '*'#1 eng_close src/db.c:9'*) ;;
    *) fail "$a: the ASan report: $asan" ;;
    esac
    case "$asan" in *'Shadow bytes'* | *' 0x611fc7bdd225 '*) fail "$a: shadow bytes or a pc in the ASan report: $asan" ;; esac
    printf '%s\n' "$san" | grep -q 'make-test.log' && fail "$a: a sanitizer annotation for a log without a report"
    printf '%s\n' "$out" | grep -qF '::error title=make-test.log::test_x: FAIL: a plain failure' || fail "$a: the plain failure line is gone"
    printf '%s\n' "$out" | grep -qF '::error title=make-tsan.log::make[1]: *** [Makefile:713: test-units-b6] Error 66' ||
        fail "$a: make's error line is gone"
    c=$(PATH="$tmp/bin:$PATH" sh "$here/.github/scripts/ci-why.sh" "$tmp/make-cluster.log" | grep 'sanitizer report::')
    case "$c" in
    *"-- server "*) fail "$a: the copy's own lines (-- server N's log) in a report: $c" ;;
    "::error title=make-cluster.log sanitizer report::WARNING: ThreadSanitizer: data race (pid=777) || Write of size 8 at 0x7b0400000010 by thread T4: | #0 repl_tick server/repld.c:2000 | #1 vol_main server/repld.c:3600 | #2 frame_two server/repld.c:3700 || Previous read of size 8 at 0x7b0400000010 by thread T2: | #0 cluster_main server/cluster.c:11900"*) ;;
    *) fail "$a: an indented report cut short (test_cluster's copy): $c" ;;
    esac
    case "$c" in *frame_three*) fail "$a: a fourth frame of the indented report: $c" ;; esac
    printf '%s\n' "$c" | grep -qF '::SUMMARY: ThreadSanitizer: thread leak server/tsdbd.c:10 in main || WARNING: ThreadSanitizer: thread leak (pid=778)' ||
        fail "$a: the indented SUMMARY of the second report: $c"
    t0=$(date +%s)
    l=$(PATH="$tmp/bin:$PATH" sh "$here/.github/scripts/ci-why.sh" "$tmp/make-long.log" | grep 'sanitizer report::')
    t1=$(date +%s)
    [ $((t1 - t0)) -le 10 ] || fail "$a: a report with no end before 50,000 lines took $((t1 - t0)) s"
    [ "$(printf '%s' "$l" | wc -c)" -lt 3300 ] || fail "$a: the line of a report with no end is not capped"
    case "$l" in
    *'::WARNING: ThreadSanitizer: data race (pid=1) || plain output line 0 of a log that goes on || '*) ;;
    *) fail "$a: a report with no end: $(printf '%s' "$l" | cut -c1-200)" ;;
    esac
    n=$((n + 1))
done
echo "test_ci_why: ok ($n awk: $(echo $awks | tr '\n' ' '))"

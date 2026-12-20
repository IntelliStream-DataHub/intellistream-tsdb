#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# The test suite of a dist tarball, run where the binaries are going to run.
#
#   tests/run-tests.sh [scratch-dir]     (from the unpacked tarball; default /tmp)
#
# test_levels compares every CPU level and kernel this CPU has, test_rs the erasure codec's kernels (and that no level
# runs an instruction above it), and test_quant runs the full 2^32 float32 sweep once at the default level; test_tsdb,
# test_types, test_quant --quick and test_group then run once per level (TSDB_CPU), the way the
# same binary runs on an older CPU. A level the CPU lacks is skipped.
set -u
here=$(cd "$(dirname "$0")" && pwd)
top=$(cd "$here/.." && pwd)
scratch=${1:-/tmp}
export TSDBD="$top/bin/tsdbd"
export TSDB_CLI="$top/bin/tsdb"
# The tarball ships the CLI (bin/) and the crashfs shim (tests/): the cases that need them must run, never skip, here
# and in the container gate (dist-check-almalinux10), which does not get the Makefile's export.
export TSDB_REQUIRE_CRASHFS=${TSDB_REQUIRE_CRASHFS:-1}
fail=0
run() {
    echo "=== $*"
    "$@" || { echo "=== FAILED: $*"; fail=1; }
}
echo "glibc: $(getconf GNU_LIBC_VERSION 2>/dev/null); kernel: $(uname -r)"
grep -m1 "model name" /proc/cpuinfo 2>/dev/null
run "$here/test_levels" "$scratch"
run "$here/test_rs" "$scratch"
run "$here/test_quant"
for level in v2 v3 v4 zen4 zen5; do
    TSDB_CPU=$level run "$here/test_quant" --quick
    for t in test_tsdb test_types test_group; do
        TSDB_CPU=$level run "$here/$t" "$scratch"
    done
done
run "$here/test_follow" "$scratch"
run "$here/test_volumes" "$scratch"
run "$here/test_server" "$scratch"
run "$here/test_stability" "$scratch"
if [ $fail -ne 0 ]; then
    echo "run-tests: FAILURES"
    exit 1
fi
echo "run-tests: all passed"

#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The metadata simulator (tests/test_meta.c) over many seeds, several processes at once.
#   tests/meta_soak.sh SEEDS SECONDS FIRST [JOBS] [SCRATCH]
# SEEDS seeds of SECONDS virtual seconds from FIRST on, in pieces of 25 handed to JOBS processes (nproc) as they come free:
# a seed knows nothing of another one, so the pieces test what one process would (5000 seeds of 30 virtual seconds are
# about 3 hours of CPU, and were as long a wait). A process needs 15 MB. A failed piece prints its whole output, which names
# the seed, and fails the soak. The seeds that the pieces report are added up: a piece that never ran fails it too.
# B= the build directory (build); TEST_META= the program (tests/test_meta_soak.sh puts a fake one there).
set -u
[ $# -ge 3 ] || { echo "usage: tests/meta_soak.sh SEEDS SECONDS FIRST [JOBS] [SCRATCH]" >&2; exit 2; }
seeds=$1 secs=$2 first=$3 jobs=${4:-$(nproc)} scratch=${5:-${TMPDIR:-/tmp}}
export META_BIN=${TEST_META:-./${B:-build}/test_meta} META_SECS=$secs META_DIR
META_DIR=$(mktemp -d "$scratch/meta_soak.XXXXXX") || exit 1
trap 'rm -rf "$META_DIR"' EXIT

piece() { # piece FIRST COUNT: one process; its output is kept in a file, since the pieces would mix theirs
    local d=$META_DIR/$1 rc; mkdir -p "$d/t"
    "$META_BIN" "$d/t" --seeds "$2" --seconds "$META_SECS" --first "$1" > "$d/out" 2>&1; rc=$?
    rm -rf "$d/t"; echo "$rc" > "$d/rc"
    [ $rc = 0 ] || { echo "meta-soak: the seeds from $1 on ($2 of them) FAILED, exit $rc:"; cat "$d/out"; } >&2
    return 0
}
export -f piece

echo "meta-soak: $seeds seeds of $secs virtual seconds from $first on, $jobs processes at once"
for ((s = 0; s < seeds; s += 25)); do echo "$((first + s)) $((seeds - s < 25 ? seeds - s : 25))"; done |
    xargs -P "$jobs" -L 1 bash -c 'piece "$1" "$2"' piece
bad=$(cat "$META_DIR"/*/rc 2>/dev/null | grep -cvx 0)
ran=$(cat "$META_DIR"/*/out 2>/dev/null | sed -n 's/^test_meta: ok (\([0-9]*\) seeds of .*/\1/p' | awk '{ n += $1 } END { print n + 0 }')
if [ "$bad" != 0 ] || [ "$ran" != "$seeds" ]; then
    echo "meta-soak: FAILED: $bad pieces failed, $ran of $seeds seeds passed"; exit 1
fi
echo "meta-soak: ok ($ran seeds of $secs virtual seconds, from seed $first)"

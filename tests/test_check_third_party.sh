#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Tests tools/check-third-party.sh with scratch archives: BLAKE3 code in the library and notices that do not name it
# fail, notices that name it pass, a library without it passes, and a symbol the archive only asks for (undefined) is
# no reason to ask for a notice. make test runs it.
#
#   tests/test_check_third_party.sh [scratch-dir]
set -u
top=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-check-3p.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
fail=0
bad() { echo "FAIL: $*"; fail=1; }
cc=${CC:-cc}
printf 'int blake3_hasher_init(void) { return 1; }\n' > "$scratch/with.c"
printf 'int plain(void) { return 1; }\n' > "$scratch/without.c"
printf 'extern int blake3_hasher_init(void);\nint plain2(void) { return blake3_hasher_init(); }\n' > "$scratch/asks.c"
for n in with without asks; do
    "$cc" -c -o "$scratch/$n.o" "$scratch/$n.c" && ar rcs "$scratch/$n.a" "$scratch/$n.o" || { echo "cannot build $n.a"; exit 2; }
done
printf 'zstd and liburing only\n' > "$scratch/old-notices"
printf 'BLAKE3 CC0-1.0\n' > "$scratch/new-notices"
chk() { "$top/tools/check-third-party.sh" "$1" "$2" > /dev/null 2>&1; }
chk "$scratch/with.a" "$scratch/old-notices" && bad "BLAKE3 in the archive and not in the notices passed"
chk "$scratch/with.a" "$scratch/new-notices" || bad "BLAKE3 in the archive and in the notices failed"
chk "$scratch/without.a" "$scratch/old-notices" || bad "an archive without BLAKE3 failed"
chk "$scratch/asks.a" "$scratch/old-notices" || bad "an undefined blake3 symbol asked for a notice"
# the real tree: the archive of this build and the notices that ship
if [ -f "${B:-build}/libtsdb.a" ]; then
    chk "${B:-build}/libtsdb.a" "$top/dist/THIRD-PARTY-NOTICES" || bad "${B:-build}/libtsdb.a: its third-party code is not named in dist/THIRD-PARTY-NOTICES"
fi
[ $fail = 0 ] && echo "ok: check-third-party finds what it must"
exit $fail

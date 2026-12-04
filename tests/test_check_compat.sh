#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Tests tools/check-compat.sh:
#   1. Passing state on the live repository.
#   2. Failing when RW_VERSION changes alone (must name peer / PL_CL_VERSION).
#   3. Passing when both RW_VERSION and PL_CL_VERSION bump.
#   4. Failing when CHUNK_VERSION changes alone (must name disk / FORMAT_VERSION), passing when FORMAT_VERSION also bumps.
#   5. Failing when SEG_VERSION changes alone (must name meta / META_SNAP_VERSION), passing when META_SNAP_VERSION also bumps.
#   5b. The same for NODE_FILE_VERSION, DISKS_FILE_VERSION and the raw-disk format versions (startup refusals).
set -eu

repo=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-check-compat.XXXXXX")
cleanup() { rm -rf "${tmp:?}"; }
trap cleanup EXIT

fail() { echo "test_check_compat: FAIL: $*" >&2; exit 1; }
sed_inplace() { sed "$1" "$2" > "$2.tmp" && mv "$2.tmp" "$2"; }

# 1. Passing state on the real repository
"$repo/tools/check-compat.sh" --root "$repo" >/dev/null \
    || fail "check-compat.sh failed on clean repo"

# Build a lightweight copy containing tests/data/compat.txt and every file it references
copy_tree() {
    local dst=$1
    mkdir -p "$dst/tests/data"
    cp "$repo/tests/data/compat.txt" "$dst/tests/data/compat.txt"
    awk '
        { sub(/#.*$/, "") }
        $1 == "triple" || $1 == "comp" { print $3 }
    ' "$repo/tests/data/compat.txt" | sort -u | while IFS= read -r rel; do
        mkdir -p "$dst/$(dirname "$rel")"
        cp "$repo/$rel" "$dst/$rel"
    done
}

# 2. RW_VERSION changes alone -> must fail and name peer / PL_CL_VERSION
t2="$tmp/rw-alone"
copy_tree "$t2"
sed_inplace 's/^#define RW_VERSION 3/#define RW_VERSION 4/' "$t2/server/replwire.h"
out=$("$repo/tools/check-compat.sh" --root "$t2" 2>&1) && fail "RW_VERSION alone unexpectedly passed: $out"
echo "$out" | grep -q "RW_VERSION" || fail "RW_VERSION alone output lacked RW_VERSION: $out"
echo "$out" | grep -q "peer" || fail "RW_VERSION alone output lacked 'peer': $out"
echo "$out" | grep -q "PL_CL_VERSION" || fail "RW_VERSION alone output lacked 'PL_CL_VERSION': $out"

# 3. Both RW_VERSION and PL_CL_VERSION bump -> must pass
cur_peer=$(awk '/^#define PL_CL_VERSION /{print $3; exit}' "$t2/server/peerlink.h")
next_peer=$((cur_peer + 1))
sed_inplace "s/^#define PL_CL_VERSION ${cur_peer}/#define PL_CL_VERSION ${next_peer}/" "$t2/server/peerlink.h"
"$repo/tools/check-compat.sh" --root "$t2" >/dev/null \
    || fail "RW_VERSION + PL_CL_VERSION bump unexpectedly failed"

# 4. CHUNK_VERSION changes alone -> must fail naming disk / FORMAT_VERSION; with FORMAT_VERSION bump -> must pass
t4="$tmp/disk-alone"
copy_tree "$t4"
sed_inplace 's/^#define CHUNK_VERSION 1u/#define CHUNK_VERSION 2u/' "$t4/src/chunk.h"
out=$("$repo/tools/check-compat.sh" --root "$t4" 2>&1) && fail "CHUNK_VERSION alone unexpectedly passed: $out"
echo "$out" | grep -q "disk" || fail "CHUNK_VERSION alone output lacked 'disk': $out"
echo "$out" | grep -q "FORMAT_VERSION" || fail "CHUNK_VERSION alone output lacked 'FORMAT_VERSION': $out"
cur_disk=$(awk '/^#define FORMAT_VERSION /{print $3; exit}' "$t4/src/internal.h")
sed_inplace "s/^#define FORMAT_VERSION ${cur_disk}/#define FORMAT_VERSION $((cur_disk + 1))/" "$t4/src/internal.h"
"$repo/tools/check-compat.sh" --root "$t4" >/dev/null \
    || fail "CHUNK_VERSION + FORMAT_VERSION bump unexpectedly failed"

# 5b. The per-server state-file versions of the rolling-upgrade preflight (a startup refusal when they change): each
#    alone must fail naming its triple member, and pass once that member bumps.
for spec in "server/cluster.c NODE_FILE_VERSION meta META_SNAP_VERSION server/meta.h" \
            "server/disks.c DISKS_FILE_VERSION disk FORMAT_VERSION src/internal.h" \
            "src/rawcs/chunkstore/cs_format.h CS_FORMAT_VERSION disk FORMAT_VERSION src/internal.h" \
            "src/rawcs/chunkstore/cs_format.h CS_SUBTAB_VERSION disk FORMAT_VERSION src/internal.h" \
            "src/rawcs/chunkstore/cs_format.h CS_DEFECT_VERSION disk FORMAT_VERSION src/internal.h" \
            "src/rawcs/vdev/vdev_format.h VDEV_FORMAT_VERSION disk FORMAT_VERSION src/internal.h"; do
    set -- $spec
    file=$1 macro=$2 member=$3 tmacro=$4 tfile=$5
    t6="$tmp/state-$macro"
    copy_tree "$t6"
    cur=$(awk -v m="$macro" '$1 == "#define" && $2 == m { print $3; exit }' "$t6/$file")
    [ -n "$cur" ] || fail "$macro not found in $file"
    num=${cur%u}
    suffix=${cur#"$num"}
    sed_inplace "s/^#define $macro $cur/#define $macro $((num + 1))$suffix/" "$t6/$file"
    out=$("$repo/tools/check-compat.sh" --root "$t6" 2>&1) && fail "$macro alone unexpectedly passed: $out"
    echo "$out" | grep -q "$macro" || fail "$macro alone output lacked $macro: $out"
    echo "$out" | grep -q "$tmacro" || fail "$macro alone output lacked '$tmacro': $out"
    tcur=$(awk -v m="$tmacro" '$1 == "#define" && $2 == m { print $3; exit }' "$t6/$tfile")
    sed_inplace "s/^#define $tmacro $tcur/#define $tmacro $((tcur + 1))/" "$t6/$tfile"
    "$repo/tools/check-compat.sh" --root "$t6" >/dev/null || fail "$macro + $tmacro bump unexpectedly failed"
done

# 5. SEG_VERSION changes alone -> must fail naming meta / META_SNAP_VERSION; with META_SNAP_VERSION bump -> must pass
t5="$tmp/meta-alone"
copy_tree "$t5"
sed_inplace 's/^#define SEG_VERSION 2/#define SEG_VERSION 3/' "$t5/src/raft/raft_log.c"
out=$("$repo/tools/check-compat.sh" --root "$t5" 2>&1) && fail "SEG_VERSION alone unexpectedly passed: $out"
echo "$out" | grep -q "meta" || fail "SEG_VERSION alone output lacked 'meta': $out"
echo "$out" | grep -q "META_SNAP_VERSION" || fail "SEG_VERSION alone output lacked 'META_SNAP_VERSION': $out"
cur_meta=$(awk '/^#define META_SNAP_VERSION /{print $3; exit}' "$t5/server/meta.h")
sed_inplace "s/^#define META_SNAP_VERSION ${cur_meta}/#define META_SNAP_VERSION $((cur_meta + 1))/" "$t5/server/meta.h"
"$repo/tools/check-compat.sh" --root "$t5" >/dev/null \
    || fail "SEG_VERSION + META_SNAP_VERSION bump unexpectedly failed"

echo "test_check_compat: OK"

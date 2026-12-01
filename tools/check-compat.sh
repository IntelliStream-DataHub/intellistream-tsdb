#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Checks that every tracked component version in tests/data/compat.txt matches its recorded baseline,
# or else its corresponding compat triple member (disk = FORMAT_VERSION, meta = META_SNAP_VERSION,
# peer = PL_CL_VERSION) was bumped as required by docs/design-cluster-data.md (E37, E41, §14.1).
# Compatible with Bash 3.2 (macOS) and Linux Bash (no associative arrays).
#
#   tools/check-compat.sh [--root DIR] [--bin-dir BUILD_DIR]
set -u

root=$(cd "$(dirname "$0")/.." && pwd)
bin_dir=""
while [ $# -gt 0 ]; do
    case "$1" in
    --root)
        [ $# -ge 2 ] || { echo "check-compat: --root needs a directory" >&2; exit 2; }
        root=$2
        shift 2
        ;;
    --bin-dir)
        [ $# -ge 2 ] || { echo "check-compat: --bin-dir needs a directory" >&2; exit 2; }
        bin_dir=$2
        shift 2
        ;;
    *)
        echo "usage: tools/check-compat.sh [--root DIR] [--bin-dir BUILD_DIR]" >&2
        exit 2
        ;;
    esac
done

ledger="$root/tests/data/compat.txt"
if [ ! -f "$ledger" ]; then
    echo "check-compat: missing $ledger" >&2
    exit 1
fi

extract_macro() {
    local file=$1 macro=$2
    if [ ! -f "$root/$file" ]; then
        return 1
    fi
    awk -v m="$macro" '
        /^[[:space:]]*#[[:space:]]*define[[:space:]]+/ {
            line = $0
            sub(/^[[:space:]]*#[[:space:]]*define[[:space:]]+/, "", line)
            if (index(line, m) == 1) {
                rest = substr(line, length(m) + 1)
                if (rest ~ /^[[:space:]]+/) {
                    sub(/^[[:space:]]+/, "", rest)
                    sub(/[[:space:]]*\/\*.*$/, "", rest)
                    sub(/[[:space:]]*\/\/.*$/, "", rest)
                    sub(/[[:space:]]+$/, "", rest)
                    print rest
                    found = 1
                    exit 0
                }
            }
        }
        END { if (!found) exit 1 }
    ' "$root/$file"
}

t_file_disk=""; t_macro_disk=""; t_base_disk=""; t_cur_disk=""
t_file_meta=""; t_macro_meta=""; t_base_meta=""; t_cur_meta=""
t_file_peer=""; t_macro_peer=""; t_base_peer=""; t_cur_peer=""

set_triple() {
    case "$1" in
    disk) t_file_disk=$2; t_macro_disk=$3; t_base_disk=$4; t_cur_disk=$5 ;;
    meta) t_file_meta=$2; t_macro_meta=$3; t_base_meta=$4; t_cur_meta=$5 ;;
    peer) t_file_peer=$2; t_macro_peer=$3; t_base_peer=$4; t_cur_peer=$5 ;;
    *) return 1 ;;
    esac
}

get_triple() {
    case "$1" in
    disk) gt_file=$t_file_disk; gt_macro=$t_macro_disk; gt_base=$t_base_disk; gt_cur=$t_cur_disk ;;
    meta) gt_file=$t_file_meta; gt_macro=$t_macro_meta; gt_base=$t_base_meta; gt_cur=$t_cur_meta ;;
    peer) gt_file=$t_file_peer; gt_macro=$t_macro_peer; gt_base=$t_base_peer; gt_cur=$t_cur_peer ;;
    *) gt_file=""; gt_macro=""; gt_base=""; gt_cur=""; return 1 ;;
    esac
    [ -n "$gt_cur" ]
}

fail=0
ncomp=0

# Pass 1: read and verify all triple definitions
while IFS= read -r line; do
    line=${line%%#*}
    [ -z "${line//[[:space:]]/}" ] && continue
    read -r kind member file macro base extra <<< "$line"
    [ "$kind" = "triple" ] || continue
    if [ -n "${extra:-}" ] || [ -z "${base:-}" ]; then
        echo "check-compat: malformed triple line in $ledger: $line" >&2
        fail=1
        continue
    fi
    cur=$(extract_macro "$file" "$macro") || {
        echo "check-compat: $file: triple macro $macro not found" >&2
        fail=1
        continue
    }
    case "$cur" in
    ''|*[!0-9]*)
        echo "check-compat: $file: $macro has non-integer value '$cur'" >&2
        fail=1
        continue
        ;;
    esac
    if [ "$cur" -lt "$base" ]; then
        echo "check-compat: triple member '$member' ($macro in $file) decreased from $base to $cur" >&2
        fail=1
    fi
    if ! set_triple "$member" "$file" "$macro" "$base" "$cur"; then
        echo "check-compat: unknown triple member '$member' in $ledger" >&2
        fail=1
    fi
done < "$ledger"

for m in disk meta peer; do
    if ! get_triple "$m"; then
        echo "check-compat: ledger $ledger missing triple entry for '$m'" >&2
        fail=1
    fi
done

# Pass 2: check every tracked component against its triple member
while IFS= read -r line; do
    line=${line%%#*}
    [ -z "${line//[[:space:]]/}" ] && continue
    read -r kind member file macro base extra <<< "$line"
    [ "$kind" = "comp" ] || continue
    if [ -n "${extra:-}" ] || [ -z "${base:-}" ]; then
        echo "check-compat: malformed comp line in $ledger: $line" >&2
        fail=1
        continue
    fi
    if ! get_triple "$member"; then
        echo "check-compat: unknown triple member '$member' for $macro in $ledger" >&2
        fail=1
        continue
    fi
    cur=$(extract_macro "$file" "$macro") || {
        echo "check-compat: $file: component macro $macro not found" >&2
        fail=1
        continue
    }
    ncomp=$((ncomp + 1))
    if [ "$cur" != "$base" ]; then
        if [ "$gt_cur" -le "$gt_base" ]; then
            echo "check-compat: $file: $macro changed ($base -> $cur) without bumping triple member '$member' ($gt_macro in $gt_file is still $gt_cur)" >&2
            fail=1
        fi
    fi
done < "$ledger"

if [ "$ncomp" -eq 0 ]; then
    echo "check-compat: no component entries checked in $ledger" >&2
    fail=1
fi

# Pass 3 (optional): verify tsdbd --compat and tsdb --compat agree with current headers
if [ -n "$bin_dir" ] && [ "$fail" -eq 0 ]; then
    level=$(extract_macro "server/meta.h" "META_LEVEL") || {
        echo "check-compat: server/meta.h: META_LEVEL not found" >&2
        fail=1
        level=""
    }
    want_prefix="compat ${t_cur_disk} ${t_cur_meta} ${t_cur_peer} level ${level} build "
    for prog in tsdbd tsdb; do
        if [ ! -x "$bin_dir/$prog" ]; then
            echo "check-compat: missing executable $bin_dir/$prog" >&2
            fail=1
            continue
        fi
        out=$("$bin_dir/$prog" --compat) || {
            echo "check-compat: $bin_dir/$prog --compat failed" >&2
            fail=1
            continue
        }
        case "$out" in
        "$want_prefix"?*) ;;
        *)
            echo "check-compat: $prog --compat printed '$out', want prefix '$want_prefix<build>'" >&2
            fail=1
            ;;
        esac
    done
fi

if [ "$fail" -eq 0 ]; then
    echo "check-compat: ok (triple ${t_cur_disk} ${t_cur_meta} ${t_cur_peer}, $ncomp components)"
fi
exit "$fail"

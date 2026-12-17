#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# A tsdbd wrapper for the jepsen self-test (docs/tasks/wal-sync-lane-teeth.md): rewrites `--wal-sync-ms N` to
# `N * 100` (a 100x too late periodic WAL sync) while the checker still judges against N. Both `--nemesis power` and
# `--nemesis kill` must catch it with exit 1 (VIOLATION).
next=0
for a in "$@"; do
    if [ "$next" = 1 ]; then
        a=$((a * 100))
        next=0
    elif [ "$a" = "--wal-sync-ms" ]; then
        next=1
    fi
    set -- "$@" "$a"
    shift
done
exec "${REAL_TSDBD:-./build/tsdbd}" "$@"

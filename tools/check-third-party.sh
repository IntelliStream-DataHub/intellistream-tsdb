#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Third-party code that is compiled into libtsdb must be named in the notices that ship with the tarball
# (dist/THIRD-PARTY-NOTICES): a library that holds BLAKE3 code while the notices say nothing of it is a false
# statement in a shipped document. The check reads the archive's symbols, so a new vendored library that nobody
# listed shows up here when its name is added to the table below.
#
#   tools/check-third-party.sh LIBTSDB.a THIRD-PARTY-NOTICES
set -u
lib=${1:?usage: $0 libtsdb.a THIRD-PARTY-NOTICES}
notices=${2:?usage: $0 libtsdb.a THIRD-PARTY-NOTICES}
[ -f "$lib" ] || { echo "check-third-party: no $lib" >&2; exit 2; }
[ -f "$notices" ] || { echo "check-third-party: no $notices" >&2; exit 2; }
syms=$(nm "$lib" 2> /dev/null) || { echo "check-third-party: cannot read the symbols of $lib" >&2; exit 2; }
fail=0
# symbol prefix : name the notices must contain
for row in "blake3_:BLAKE3" "ZSTD_:zstd" "XXH:xxHash"; do
    prefix=${row%%:*}
    name=${row#*:}
    # only symbols this archive defines (T, t, D, d, R, r, B, b; S, s in Mach-O), never the ones it asks for (U); C names
    # have a leading underscore in Mach-O
    if printf '%s\n' "$syms" | grep -Eq " [TtDdRrBbSs] _?${prefix}"; then
        grep -qi "$name" "$notices" || { echo "check-third-party: $lib defines ${prefix}* code but $notices does not name $name" >&2; fail=1; }
    fi
done
[ $fail = 0 ] && echo "check-third-party: ok"
exit $fail

#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# ci-why.sh LOG...: after a failed step, its failing lines (at most 8), its first two sanitizer reports in short and the
# state of the disk as annotations of the job, so that the summary page says what failed without the log being read.
set -u
esc() { printf '%s' "$1" | cut -c1-"${2:-600}" | sed 's/%/%25/g' | tr -d '\r\n'; }
# what a test or tool of this tree prints when it fails; a planted bug that was caught is no failure
fails() {
    grep -aE '(^|[^A-Za-z_])(FAIL|FAILED|SURVIVED|VIOLATION)([^A-Za-z_]|$)|CHECK failed|(ERROR|WARNING): [A-Za-z]+Sanitizer|runtime error:' "$1" |
        grep -avE ': caught \(|^make|^ *ok '
}
# the first two sanitizer reports, one line each: the summary first (the function and line that raced), then the
# report's sections (the two accesses, the location, the threads) with the top three frames of each stack. The WARNING
# line alone named no program and no function (CI units 2f, 2026-12-05: a data race in test_tier, stack only in the log).
# A report may be indented and cut short (test_cluster copies a server's first 12 lines, two spaces in, no SUMMARY): it
# ends at the next report, after 400 lines or at the end of the log, and its line stops growing at 9000 characters, before
# paths and build ids are cut (esc keeps 3000 of what is left): an unended report had mawk append the rest of a long log
# to it, seconds to minutes.
sanreports() {
    awk '
        function trim(x) { sub(/^ +/, "", x); return x }
        function flush() { if (on) { print (sum != "" ? sum " || " : "") line; n++; on = 0 } }
        function add(x) { if (length(line) < 9000) line = line x }
        /(WARNING|ERROR): [A-Za-z]+Sanitizer/ { flush(); if (n >= 2) exit; on = 1; line = trim($0); sum = ""; k = 0; m = 0; next }
        !on { next }
        { m++ }
        /^ *SUMMARY: [A-Za-z]+Sanitizer/ { sum = trim($0); flush(); next }
        m > 400 { flush(); next }
        /^ *#[0-9]+ / { if (k < 3) add(" | " trim($0)); k++; next }
        /^ *[A-Za-z0-9]/ { add(" || " trim($0)); k = 0; next }
        END { flush() }
    ' "$1" | sed -E 's/ \(BuildId: [0-9a-f]+\)//g; s/ \([^ ()]+\+0x[0-9a-f]+\)//g; s/#([0-9]+) 0x[0-9a-f]+ in /#\1 /g;
        s#[^ |]*/(src|server|tests|tools|client|include)/#\1/#g'
}
for f in "$@"; do
    [ -f "$f" ] || continue
    # no temporary file: the disk may be full, which is then what there is to say
    { fails "$f" | head -n 5; grep -aE '^make(\[[0-9]+\])?: \*\*\* .*Error' "$f" | head -n 3; } | while IFS= read -r line; do
        printf '::error title=%s::%s\n' "$(basename "$f")" "$(esc "$line")"
    done
    sanreports "$f" | while IFS= read -r line; do
        printf '::error title=%s sanitizer report::%s\n' "$(basename "$f")" "$(esc "$line" 3000)"
    done
done
df -hP . "${TMPDIR:-/tmp}" |
    awk 'NR > 1 && !seen[$6]++ { printf "::notice title=disk::%s: %s of %s used (%s), %s free\n", $6, $3, $2, $5, $4 }'
exit 0

#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# ci-why.sh LOG...: after a failed step, its failing lines (at most 8) and the state of the disk as annotations of the job, so
# that the summary page says what failed without the log being read.
set -u
esc() { printf '%s' "$1" | cut -c1-600 | sed 's/%/%25/g' | tr -d '\r\n'; }
# what a test or tool of this tree prints when it fails; a planted bug that was caught is no failure
fails() {
    grep -aE '(^|[^A-Za-z_])(FAIL|FAILED|SURVIVED|VIOLATION)([^A-Za-z_]|$)|CHECK failed|(ERROR|WARNING): [A-Za-z]+Sanitizer|runtime error:' "$1" |
        grep -avE ': caught \(|^make|^ *ok '
}
for f in "$@"; do
    [ -f "$f" ] || continue
    # no temporary file: the disk may be full, which is then what there is to say
    { fails "$f" | head -n 5; grep -aE '^make(\[[0-9]+\])?: \*\*\* .*Error' "$f" | head -n 3; } | while IFS= read -r line; do
        printf '::error title=%s::%s\n' "$(basename "$f")" "$(esc "$line")"
    done
done
df -hP . "${TMPDIR:-/tmp}" |
    awk 'NR > 1 && !seen[$6]++ { printf "::notice title=disk::%s: %s of %s used (%s), %s free\n", $6, $3, $2, $5, $4 }'
exit 0

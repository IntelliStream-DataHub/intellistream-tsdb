#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# tests/meta_soak.sh on a fake simulator: every seed runs exactly once whatever the counts, and a failed seed, a piece that is
# killed and one that ends well without having run its seeds each fail the soak.
set -u
cd "$(dirname "$0")/.." || exit 1
t=$(mktemp -d "${TMPDIR:-/tmp}/test_meta_soak.XXXXXX") || exit 1
trap 'rm -rf "$t"' EXIT
cat > "$t/fake" <<'F'
#!/bin/bash
# DIR --seeds N --seconds S --first F, as test_meta takes them
[ -d "$1" ] || exit 9
n=$3 f=$7
for ((i = f; i < f + n; i++)); do
    echo "$i" >> "$FAKE_LOG"
    [ "$i" = "${FAKE_BAD:-}" ] && { echo "seed $i: a planted failure"; exit 1; }
    [ "$i" = "${FAKE_KILL:-}" ] && kill -KILL $$
    [ "$i" = "${FAKE_SHORT:-}" ] && exit 0
done
echo "test_meta: ok ($n seeds of $5 virtual seconds, from seed $f)"
F
chmod +x "$t/fake"
export FAKE_LOG=$t/log
fail() { echo "test_meta_soak: $*"; exit 1; }
soak() { : > "$FAKE_LOG"; TEST_META=$t/fake bash tests/meta_soak.sh "$1" 30 "$2" "$3" "$t" > "$t/out" 2>&1; }

for c in "1 1 1" "24 7 3" "25 1000 4" "26 1000 4" "130 5 8" "50 1 1"; do
    read -r n f j <<< "$c"
    soak "$n" "$f" "$j" || { cat "$t/out"; fail "$n seeds from $f on $j processes failed"; }
    diff <(sort -n "$FAKE_LOG") <(seq "$f" $((f + n - 1))) > /dev/null || fail "$n seeds from $f on $j processes: not each seed once"
done
FAKE_BAD=1077 soak 130 1000 4 && fail "a failed seed passed"
grep -q 'seed 1077: a planted failure' "$t/out" || fail "the failed seed is not named"
[ "$(sort -n "$FAKE_LOG" | tail -n 1)" = 1129 ] || fail "the pieces after a failed one did not run"
FAKE_KILL=1003 soak 50 1000 2 && fail "a killed piece passed"
FAKE_SHORT=1030 soak 50 1000 2 && fail "a piece that ended early passed"
TEST_META=$t/nothing bash tests/meta_soak.sh 10 30 1 2 "$t" > /dev/null 2>&1 && fail "a simulator that is not there passed"
[ -z "$(ls -d "$t"/meta_soak.* 2>/dev/null)" ] || fail "scratch left behind"
echo "test_meta_soak: ok"

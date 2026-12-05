#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# tools/check-cargo-locks.sh: every Cargo.lock in the repository is complete for its Cargo.toml. A crate that reaches
# another by path (tests/integration/rust and client/python-common reach client/rust) has a lock of its own, which a
# new dependency of client/rust leaves stale: `cargo build --locked` then stops before it compiles anything (integ-rust,
# Error 101 on CI after the rustls dependencies of 2026-12-05). `cargo metadata --locked` resolves without building and
# fails where the lock would have to change. Needs cargo, and the network once to fill its registry cache.
set -u
cd "$(dirname "$0")/.." || exit 2
command -v cargo >/dev/null || { echo "check-cargo-locks: cargo not found" >&2; exit 2; }
# git only at the top of the repository: a copy inside an ignored directory of another one (release-gates.sh makes
# such copies) would list nothing, and nothing listed must never pass
if [ "$(git rev-parse --show-toplevel 2>/dev/null)" = "$(pwd -P)" ]; then
    locks=$(git ls-files '*Cargo.lock')
else
    locks=$(find . -name Cargo.lock -not -path '*/target/*' -not -path './build*' -not -path './.git/*' | sed 's|^\./||' | sort)
fi
[ -n "$locks" ] || { echo "check-cargo-locks: no Cargo.lock found" >&2; exit 2; }
bad=0
for lock in $locks; do
    dir=$(dirname "$lock")
    if ! out=$(cd "$dir" && cargo metadata --locked --format-version 1 2>&1 >/dev/null); then
        echo "check-cargo-locks: $lock is stale (run: cd $dir && cargo update --workspace)" >&2
        printf '%s\n' "$out" | tail -n 3 >&2
        bad=1
    fi
done
[ $bad = 0 ] && echo "check-cargo-locks: every Cargo.lock is complete"
exit $bad

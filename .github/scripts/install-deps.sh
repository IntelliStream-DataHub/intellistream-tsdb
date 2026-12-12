#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# Installs what the Makefile and the tests need on an ubuntu-24.04 runner (apt only).
#
#   .github/scripts/install-deps.sh [clients]
#
# Always: the C build (gcc, make, binutils for objdump in `make dist`), libzstd (the dev package also has the static
# libzstd.a that `make dist` links), liburing (liburing.a for `make dist` too), pkg-config and python3 (the
# integration harness and several helpers), curl and jq (the release workflow's API calls and their test in
# `make test`; the runner has both, this only says so), libibverbs-dev and librdmacm-dev (rdma-core's headers: tsdbd's
# verbs and rdma_cm transports are built against them and load libibverbs/librdmacm with dlopen, nothing is linked;
# `make dist` refuses without them).
# With "clients": what `make test-clients` and `make integration-tests` use on top: a venv for maturin and pytest,
# and the Python headers PyO3 looks for. Rust, Java and Maven come from their own steps in the workflow
# (rust-toolchain, setup-java; Maven is preinstalled on the runner).
set -eu
pkgs="build-essential binutils libzstd-dev liburing-dev libibverbs-dev librdmacm-dev libssl-dev pkg-config python3 curl jq"
for g in "$@"; do
    case $g in
    clients) pkgs="$pkgs python3-venv python3-dev python3-pip" ;;
    *) echo "install-deps: unknown group '$g'" >&2; exit 2 ;;
    esac
done
# GitHub's ubuntu-24.04 runners pre-install third-party Microsoft apt repositories that we do not use and that
# intermittently fail `apt-get update` with HTTP 403 Forbidden. Remove them before updating apt indexes.
sudo rm -f /etc/apt/sources.list.d/microsoft*.list /etc/apt/sources.list.d/microsoft*.sources

retry() {
    attempt=1
    while :; do
        if "$@"; then
            return 0
        fi
        if [ "$attempt" -ge 3 ]; then
            return 1
        fi
        echo "install-deps: attempt $attempt failed, retrying in 5s: $*" >&2
        attempt=$((attempt + 1))
        sleep 5
    done
}

retry sudo apt-get update -q
# shellcheck disable=SC2086
retry sudo apt-get install -y -q --no-install-recommends $pkgs

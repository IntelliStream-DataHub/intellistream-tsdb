#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# Packs a `make dist` build into tsdb-VERSION-x86_64-linux.tar.gz (README.dist
# describes the contents and the requirements). VERSION is the release (the file
# VERSION, e.g. 0.9.0); BUILD_ID (default: git describe) goes into BUILDINFO.
#
#   tools/mkdist.sh build-dir [version]
set -eu
b=$1
version=${2:-$(cat "$(dirname "$0")/../VERSION")}
build_id=${BUILD_ID:-$(git describe --always --dirty 2>/dev/null || echo dev)}
name=tsdb-$version-x86_64-linux
stage=$b/$name
# One tarball per build dir: `make dist-test` and dist-check-almalinux10 find it by tsdb-*.
rm -rf "$b"/tsdb-*-x86_64-linux "$b"/tsdb-*-x86_64-linux.tar.gz
mkdir -p "$stage/bin" "$stage/bench" "$stage/lib" "$stage/include" "$stage/tests" "$stage/systemd" "$stage/chrony" "$stage/alerts"
cp "$b/tsdbd" "$b/tsdb" "$stage/bin/"
for f in codec-bench type-bench tsdb-bench insert-bench tsdbc-bench scale-bench; do cp "$b/$f" "$stage/bench/"; done
cp "$b/libtsdb.a" "$b/libtsdbclient.a" "$stage/lib/"
if [ -f "$b/libtsdbclient.so" ]; then
    cp "$b/libtsdbclient.so" "$stage/lib/"
fi
cp include/tsdb.h include/tsdb_protocol.h include/tsdb_wire.h include/tsdb_calendar.h client/tsdb_client.h client/tsdb_filter.h client/tsdb_spool.h "$stage/include/"
for t in test_tsdb test_types test_quant test_levels test_rs test_group test_follow test_volumes test_server test_stability test_ports; do
    cp "$b/$t" "$stage/tests/"
done
cp "$b/libcrashfs.so" "$stage/tests/" # the power-loss and EIO shim test_server preloads
cp dist/run-tests.sh "$stage/tests/"
cp tests/data/levels-golden.txt "$stage/tests/" # test_levels compares every level with these digests (found next to it)
cp dist/tsdbd.service dist/tsdbd.properties dist/tsdbd-cluster@.service dist/cluster.properties "$stage/systemd/"
cp dist/chrony/tsdb.conf "$stage/chrony/"
cp dist/alerts/*.yml "$stage/alerts/"
cp dist/README.dist "$stage/README.dist"
# The binaries contain zstd and liburing (linked statically): their licenses require that their notices
# travel with them (dist/THIRD-PARTY-NOTICES). The AGPL LICENSE, NOTICE and LICENSING.md travel with every copy, and so
# does the Apache-2.0 text (LICENSES/): the client library and the headers in this tarball are under it, and the
# calendar code in libtsdb.a too.
cp LICENSE NOTICE LICENSING.md dist/THIRD-PARTY-NOTICES "$stage/"
mkdir -p "$stage/LICENSES"
cp LICENSES/Apache-2.0.txt "$stage/LICENSES/"
# AGPL section 6: whoever passes the tarball on must offer the Corresponding Source, which includes the libraries
# linked statically (zstd, liburing). BUILDINFO names the repository, the build id (a tag, or the commit after it) and
# the versions of both libraries; README.dist says where to get them.
zstd_ver=$(pkg-config --modversion libzstd 2>/dev/null || true)
uring_ver=$(pkg-config --modversion liburing 2>/dev/null || true)
[ -n "$zstd_ver" ] && [ -n "$uring_ver" ] || { echo "mkdist: cannot find the versions of libzstd and liburing (pkg-config)" >&2; exit 1; }
{
    echo "version  $version"
    echo "build    $build_id"
    echo "source   https://github.com/IntelliStream-DataHub/intellistream-tsdb (the build id: a tag, or TAG-N-gCOMMIT)"
    echo "zstd     $zstd_ver (linked statically; https://github.com/facebook/zstd, tag v$zstd_ver)"
    echo "liburing $uring_ver (linked statically; https://github.com/axboe/liburing, tag liburing-$uring_ver)"
    echo "built    $(date -u +%Y-%m-%dT%H:%MZ) on $(uname -sr)"
    echo "compiler $(${CC:-cc} --version | head -n 1)"
    echo "glibc    built against $(getconf GNU_LIBC_VERSION | cut -d' ' -f2); needs at most $(objdump -T "$b/tsdbd" | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -uV | tail -n 1)"
} >"$stage/BUILDINFO"
for w in "^source   https://github.com/" "^zstd     [0-9]" "^liburing [0-9]"; do
    grep -q "$w" "$stage/BUILDINFO" || { echo "mkdist: BUILDINFO has no line matching $w" >&2; exit 1; }
done
grep -q "github.com/IntelliStream-DataHub/intellistream-tsdb" "$stage/README.dist" \
    || { echo "mkdist: README.dist does not say where the source is" >&2; exit 1; }
"$(dirname "$0")/check-release-hooks.sh" "$b/tsdbd" "$b/tsdb" "$b/libtsdb.a" "$b/libtsdbclient.a"
"$(dirname "$0")/check-third-party.sh" "$b/libtsdb.a" "$stage/THIRD-PARTY-NOTICES"
if [ -f "$b/libtsdb.so" ]; then
    "$(dirname "$0")/check-release-hooks.sh" "$b/libtsdb.so"
fi
if [ -f "$b/libtsdbclient.so" ]; then
    "$(dirname "$0")/check-release-hooks.sh" "$b/libtsdbclient.so"
fi
tar -C "$b" -czf "$b/$name.tar.gz" "$name"
echo "$b/$name.tar.gz"

# tsdb-client-native: Java 22+ Panama FFM client for tsdbd

`NativeTsdbClient` is the high-performance Java 22+ network client for `tsdbd`, backed by the Apache-2.0 native C
library `libtsdbclient.so` through `java.lang.foreign` (Panama FFM).

It shares all public value types (`Points`, `Column`, `Bucket`, `Group`, `Latest`, `ValuePoints`, `TsdbException`,
`Status`) with the pure-Java 17 `tsdb-client` (`client/java`), while adding:

- InfiniBand / RoCE **RDMA verbs** transport (`NativeConnectOptions.RdmaMode.OFF`, `AUTO`, `ON`) alongside plaintext TCP
- Native C wire framing, delta-varint packing, and ZSTD compression with reusable per-connection off-heap `Scratch`
- Zero-allocation `queryLatest(long)` and `ping()` hot paths, plus thread- and re-entrancy-safe deferred `close()`

**Licence: Apache-2.0** (both `tsdb-client-native` and `libtsdbclient.so`). Neither contains the AGPL storage engine.

> **TLS note:** The Java FFM binding (`tsdb-client-native`) currently exposes plaintext TCP and RDMA verbs only
> (passing a non-null `TlsOptions` to `NativeConnectOptions.tls(...)` fails `connect` with `Status.ERR_INVALID`
> rather than silently downgrading to cleartext). Use the pure-Java `tsdb-client` (`client/java`) when TLS 1.2/1.3
> is required from Java.

## Install locally from source

The tsdb client packages are **not yet published to Maven Central**. Install `tsdb-client` and `tsdb-client-native`
into your local Maven repository (`~/.m2`) from a checkout:

```sh
# Fast local build for this CPU (links system libzstd.so.1):
make build/libtsdbclient.so
mvn -f client/java/pom.xml install -DskipTests
mvn -f client/java-native/pom.xml install -DskipTests
```

For a **portable Linux x86-64 release JAR** (bundles `build-dist/libtsdbclient.so` compiled for x86-64-v2, glibc >= 2.34,
with `libzstd` statically linked and zero `libibverbs`/`liburing` link dependencies):

```sh
make dist-java-native
mvn -f client/java/pom.xml install -DskipTests
mvn -f client/java-native/pom.xml -Pdist install -DskipTests
```

Then add the dependency to your `pom.xml` (`tsdb-client` is pulled transitively):

```xml
<dependency>
  <groupId>ai.intellistream</groupId>
  <artifactId>tsdb-client-native</artifactId>
  <version>1.0.0</version>
</dependency>
```

## Quick start

Run the bundled example (`src/main/java/ai/intellistream/tsdb/ffm/example/NativeExample.java`) with Java 22+ and
`--enable-native-access=ALL-UNNAMED`:

```sh
java --enable-native-access=ALL-UNNAMED \
  -cp client/java-native/target/tsdb-client-native-1.0.0.jar \
  ai.intellistream.tsdb.ffm.example.NativeExample 127.0.0.1 7070 admin /tmp/tsdb-demo/password
```

- Classpath: `--enable-native-access=ALL-UNNAMED`
- Module path: `--enable-native-access=ai.intellistream.tsdb.ffm`
- Executable JAR (`java -jar app.jar`): add `Enable-Native-Access: ALL-UNNAMED` to your application JAR manifest

## Native library loading and `libzstd`

`NativeClientLib` resolves `libtsdbclient` in priority order (first match wins):

1. Explicit path via `-Dtsdb.client.library=/path/to/libtsdbclient.so` or environment variable `TSDB_CLIENT_LIBRARY`
2. Bundled platform resource `ai/intellistream/tsdb/ffm/native/<platform>/libtsdbclient.<so|dylib>` inside the JAR
   (extracted to a temporary directory in `java.io.tmpdir`, loaded, and deleted immediately; if `/tmp` is mounted
   `noexec`, point `-Djava.io.tmpdir` elsewhere or pass `-Dtsdb.client.library=...`)
3. `java.library.path`
4. Dynamic linker default search path (`LD_LIBRARY_PATH` / `ld.so` cache)

Runtime dependencies:

- **Portable `-Pdist` JAR (`make dist-java-native`):** `libzstd` is statically linked into the bundled
  `libtsdbclient.so`; only `libc.so.6` (glibc >= 2.34) is required.
- **Local `make` build (`build/libtsdbclient.so`):** dynamically links system `libzstd.so.1`
  (`apt install libzstd1`, `dnf install libzstd`).
- **RDMA verbs (optional):** `libibverbs.so.1` is loaded dynamically via `dlopen` only when RDMA is requested, so the
  same JAR runs on hosts without RDMA hardware (`NativeClientLib.isRdmaAvailable()` probes safely;
  `NativeConnectOptions.rdmaAuto()` falls back cleanly to TCP).

## Tests and head-to-head benchmark

```sh
make test-java-native
```

To benchmark `NativeTsdbClient` against pure-Java `TsdbClient` on your own machine, run
`ai.intellistream.tsdb.ffm.bench.NativeVsJavaBench` from `src/test/java`.

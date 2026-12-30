# tsdb

[![CI](https://github.com/IntelliStream-DataHub/intellistream-tsdb/actions/workflows/ci.yml/badge.svg)](https://github.com/IntelliStream-DataHub/intellistream-tsdb/actions/workflows/ci.yml)

A small, fast, MergeTree-style time series database written in C11.
**[Documentation](https://intellistream-datahub.github.io/intellistream-tsdb/)** · **[Why tsdb](VALUE_PROPOSITION.md)** · **[Benchmarks](BENCHMARKS.md)** · **[Changelog](CHANGELOG.md)**

At [IntelliStream](https://intellistream.ai) we work heavily with industrial sensor data — pumps, tanks, pipelines, and machines reporting every millisecond to every minute, for years. We built tsdb from scratch around ClickHouse's MergeTree storage design and ALP-style numeric compression to:

- **Store data for a fraction of the disk**: **0.80 B/reading** median lossless across 31 sensor datasets — more than **2.5× smaller** than ClickHouse ZSTD(22) and **10–20× smaller** than InfluxDB.
- **Cost less to run**: one native C binary (`tsdbd`) and CLI (`tsdb`) with predictable memory (~2 GB peak RSS under 32 concurrent clients) — or link `libtsdb` directly into your program with no server at all.
- **Answer time series queries in milliseconds**: hourly buckets across 100 M rows take **3.7 ms** (52× faster than ClickHouse); time-weighted averages take **23.5 ms** (45× faster).

**Version 1.0.0 (`v1.0.0-rc.1`)** freezes disk format **13**, wire protocol **19** (floor **19**), compat triple **`13 15 16`**, and embedded C ABI **10** ([docs/compatibility.md](docs/compatibility.md)).

## Features

- **Data model:** named **series** of millisecond `(timestamp, value)` points typed as `float32` (default), `float64`, `int64`, `bool`, `state` (dictionary-coded text labels), or `counter`, all supporting nulls. Duplicate timestamps are preserved by default (opt into `UNIQUE_TS` for last-write-wins).
- **Queries & analytics:** raw points (asc/desc with early-stopping limits), fixed and calendar timezone buckets (`count`, `sum`, `min`, `max`, `avg`, `range`, `variance`, `stddev`, `first`, `last`, `ohlc`), step & linear time-weighted averages (TWA with `max_gap_ms`), LTTB downsampling, regular-grid resampling (`previous`, `nearest`, `linear`, `pchip`, `akima`), value-range filters with granule pruning, `QUERY_LATEST`, and atomic multi-series parallel queries (`QUERY_MULTI`).
- **Storage & lifecycle:** lossless ALP/Gorilla/Chimp/ZSTD compression by default, plus strictly opt-in per-series error-bounded lossy quantization, client deadband/swinging-door filters, and age-based summary granules ([docs/lossy-compression.md](docs/lossy-compression.md)). Range deletes, atomic range replaces, per-series retention, and single-server local erasure-coded tiers ([docs/tier.md](docs/tier.md)).
- **Change Data Capture (CDC) & streaming:** real-time change feed with durable slots across single-node, NFS followers, and replicated/EC clusters, plus Apache Pulsar 5 `TsdbSink` and `TsdbSource` connectors ([docs/feed.md](docs/feed.md), [CDC & Debezium guide](https://intellistream-datahub.github.io/intellistream-tsdb/docs/cdc.html), [connectors/pulsar](connectors/pulsar/README.md)).
- **Clients, SQL & AI:** embedded C library (`libtsdb`) and `tsdbd` server with native C, Rust, Python, and Java clients (network and embedded), a PostgreSQL-compatible SQL server (`tsdb-sql` via DataFusion/pgwire, [sql](sql/README.md)), and an MCP server for AI assistants (`tsdb-mcp`, [mcp](mcp/README.md)).
- **Durability, security & HA:** fsync-before-ack writes tested under power loss, SCRAM-SHA-256 / `SCRAM-SHA-256-PLUS` with per-prefix/glob/name grants, end-to-end TLS 1.2/1.3 & mTLS across client, peer, and `/metrics`+UI ports, read-only NFS followers, and built-in clustering (3-way replication, Reed-Solomon erasure coding `4+2`/`8+2`/`8+4`/`16+4`, or `--mode shared` NFS HA) with optional InfiniBand/RoCE RDMA.

## How it compares

Measured on one machine (AMD Ryzen 9 7950X, 64 GB RAM, NVMe, 48 GB memory cap, 5 repetitions per query, answers verified against tsdb): **tsdb 0.11.0** against eleven databases (0.9.0 baselines). Full methodology, tables, and 16/32-client breakdowns live in [BENCHMARKS.md](BENCHMARKS.md), [VALUE_PROPOSITION.md](VALUE_PROPOSITION.md), and [bench/dbcmp/results/0.11.0.md](bench/dbcmp/results/0.11.0.md).

**Servers: 100 million readings** (100 sensors × 1 M readings, `tsdbd` over TCP with `fsync` on):

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/bench-servers-dark.svg">
  <img src="docs/img/bench-servers-light.svg" width="830" alt="Servers, 100 million readings: tsdb 0.11.0 needs 0.80 bytes per reading (ClickHouse 2.51), ingests 89.9 million rows/s (ClickHouse 1.9 times slower, the others 2.7 to 67 times), reads 1,511 million rows/s (the others 5.7 to 677 times slower), runs time-weighted averages in 23.5 ms (45 to 3,754 times slower) and LTTB in 378 ms (ClickHouse 1.4 times slower), and held at most 2.0 GB of memory over the runs that finished (Prometheus 1.1 GB, the others 5.9 to 47.9 GB); at 32 clients ClickHouse, QuestDB and IoTDB refused questions, InfluxDB 3 and TimescaleDB ran out of memory and TDengine failed.">
</picture>

- **Size:** median bytes/reading over 31 datasets (8 generated sensor profiles + 23 real UCI hydraulic sensors). \*QuestDB OSS does not compress native partitions; manual Parquet ZSTD conversion reaches 1.02 B/row (28 min for 100 M rows).
- **Ingest:** tsdb syncs every write to disk before acknowledging; ClickHouse, VictoriaMetrics, and QuestDB do not.
- **Max memory:** peak RSS excluding OS page cache (red tags mark systems that failed or OOM'd at 32 concurrent clients).

**Embedded: 100 million readings** (in-process library, no network):

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/bench-embedded-dark.svg">
  <img src="docs/img/bench-embedded-light.svg" width="830" alt="Embedded, 100 million readings: tsdb 0.11.0 takes 116 MB on disk (chDB 219 MB, DuckDB 306 MB), ingests 179.3 million rows/s (chDB 2.9 and DuckDB 6.5 times slower), reads 2,465 million rows/s (both 103 times slower), runs time-weighted averages in 21.1 ms (50 and 86 times slower) and LTTB in 340 ms (chDB 1.3 times slower).">
</picture>

**100 billion readings: tsdb vs ClickHouse** (10,000 sensors × 10 M readings, 8 load streams):

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/bench-100b-dark.svg">
  <img src="docs/img/bench-100b-light.svg" width="830" alt="100 billion readings: tsdb takes 137.8 GB on disk (ClickHouse 212.1 GB), ingests 109.4 million rows/s (ClickHouse 2.1 times slower), reads 1,910 million rows/s (ClickHouse 2.2 times slower) and used 1.1 GB of memory (ClickHouse 5.9 GB).">
</picture>

**Cluster ingest:** on a 4-node all-NVMe cluster (`replication=3`, `fsync` on), tsdb sustains **372.0 M net replicated rows/s** (~1.12 B physical replica writes/s) over 56 Gbps InfiniBand RDMA (**357.6 M rows/s** ZSTD-compressed; **351.9–364.8 M rows/s** over 40 GbE TCP).

## How the compression works

Readings are grouped into sorted blocks (granules) of up to 8,192 rows per series and packed independently:

- **Timestamps:** delta-of-delta / grid encoding. Steady intervals cost ~0 bits per reading; slight clock jitter costs a few bits.
- **Values:** our ALP-inspired decimal/binary-step integer encoder (with side-channel exceptions and 1,024-value bit-packed runs), automatically competing per block against Gorilla/Chimp XOR, ALP_rd bit-splitting, and merge-time dictionaries — followed by ZSTD only where it shrinks further. A 12-byte raw reading averages ~0.8–1.2 bytes on disk.
- **Granule summaries:** each granule stores exact count, sum, min, max, spread, and TWA statistics. Buckets covering whole granules answer directly from the index without decompressing payloads.

Details: [docs/design.md](docs/design.md).

## Getting started

Requires a C11 compiler, `make`, `libzstd`, `liburing` (server only; omit with `make NO_URING=1`), and Python 3 for tests.

Debian / Ubuntu:

```sh
sudo apt install build-essential libzstd-dev liburing-dev python3
```

Fedora / RHEL / AlmaLinux (enable CRB for `liburing-devel`, or build with `make NO_URING=1` for epoll):

```sh
sudo dnf install gcc make libzstd-devel liburing-devel python3
```

macOS (developer builds only): install `zstd` via Homebrew and run `make` ([docs/macos.md](docs/macos.md)). Language clients require `cargo`, `python3`, or `mvn`.

### Quick start (5 minutes, one machine)

Run from the repository root (writes only under `/tmp/tsdb-qs`, needs no root):

<!-- quickstart: tests/test_quickstart.sh runs this block word for word -->
```sh
# 1. Build. Everything lands in build/.
make

# 2. One day of sample data: one reading a minute from the sensor "pump7.flow".
#    A line is: series name, time in milliseconds since 1970, value.
#    LC_ALL=C makes awk write 50.04, not 50,04, whatever language your system speaks.
rm -rf /tmp/tsdb-qs && mkdir -p /tmp/tsdb-qs
LC_ALL=C awk 'BEGIN {
  for (i = 0; i < 1440; i++)
    printf "pump7.flow,%d000,%.2f\n", 1717200000 + i * 60, 50 + 10 * sin(i / 229)
}' > /tmp/tsdb-qs/rows.csv

# 3. Put it in a database. A database is just a directory; tsdb creates it.
build/tsdb /tmp/tsdb-qs/db import < /tmp/tsdb-qs/rows.csv

# 4. Ask for it: the first 3 rows, the average of every hour, and a summary of every day in Oslo.
build/tsdb /tmp/tsdb-qs/db query pump7.flow 2024-06-01 2024-06-02 raw --limit 3
build/tsdb /tmp/tsdb-qs/db query pump7.flow 2024-06-01 2024-06-02 avg 1h
build/tsdb /tmp/tsdb-qs/db query pump7.flow 2024-06-01 2024-06-03 all 1d --tz Europe/Oslo

# 5. The same from a C program, with no server: it writes a day and reads it back.
build/embedded-example /tmp/tsdb-qs/lib

# 6. The server lets in only clients that log in, and it does not start without a user who may do
#    everything (a "superuser"). Add one called admin. Its password goes in a file only you can read:
#    tsdb never takes a password from the command line, where other users could see it.
#    Then start the server in the background. It saves its process id, so we can stop exactly this one.
(umask 077 && echo 'try-out-password-17' > /tmp/tsdb-qs/password)
build/tsdb /tmp/tsdb-qs/server user add admin --superuser --password-file /tmp/tsdb-qs/password
build/tsdbd --dir /tmp/tsdb-qs/server --port 17070 > /tmp/tsdb-qs/tsdbd.log 2>&1 &
echo $! > /tmp/tsdb-qs/tsdbd.pid
for i in $(seq 100); do grep -q serving /tmp/tsdb-qs/tsdbd.log && break; sleep 0.1; done

# 7. A client logs in as admin, writes a day to the server and reads it back over the network.
build/client-example 127.0.0.1 17070 admin /tmp/tsdb-qs/password

# 8. Stop the server, wait until it has gone (it finishes its writes first), then look at what it stored.
kill $(cat /tmp/tsdb-qs/tsdbd.pid)
while kill -0 $(cat /tmp/tsdb-qs/tsdbd.pid) 2>/dev/null; do sleep 0.1; done
build/tsdb /tmp/tsdb-qs/server stats
```

Expected output (shortened; steps 3–4, then 5 & 7, then 6):

<!-- quickstart-output -->
```
inserted 1440 rows in 0.00 s (563951 rows/s)

2024-06-01 00:00:00.000    50
2024-06-01 00:01:00.000    50.0400009
2024-06-01 00:02:00.000    50.0900002
3 rows in set. Elapsed: 0.000052 sec. ...

2024-06-01 00:00:00.000    51.2811666
2024-06-01 01:00:00.000    53.799
...                                        (24 lines, one per hour)
24 buckets in set. Elapsed: 0.000065 sec. ...

time                     count  sum                 min  max  avg         range  stddev_pop  stddev_samp
2024-05-31 22:00:00.000  1320   66304.249984741211  40   60   50.2304924  20     7.32618041  7.32895705
2024-06-01 22:00:00.000  120    5696.0299949645996  45.040000915527344  50.009998321533203  47.4669166  ...
2 buckets in set. Elapsed: 0.000028 sec. ...
```

<!-- quickstart-output -->
```
wrote 1440 rows
read 1440 rows, the first: 1717200000000 50.00
24 hours, the first average: 51.28
Oslo day 1: 1320 rows, average 50.23
Oslo day 2: 120 rows, average 47.47
```

<!-- quickstart-output -->
```
admin	uid 1	superuser
```

```
tsdbd: serving /tmp/tsdb-qs/server on 127.0.0.1:17070, 32 workers, up to 10000 connections,
       login required, simd avx512, io io_uring
```

See [`examples/embedded.c`](examples/embedded.c) and [`examples/client.c`](examples/client.c) for the complete C programs. When finished, `rm -rf /tmp/tsdb-qs`.

### Which value type to choose

| Data | Type | Notes |
|---|---|---|
| Temperatures, pressures, flows, levels (PLC `REAL`, OPC UA) | **float32** (default) | Smallest & fastest; ~7 significant digits (do not widen float32 sensors to float64) |
| High-precision gauges, running float totalizers | **float64** | ~15 significant digits |
| Exact counts, fixed-unit amounts (liters, Wh, events) | **int64** | Exact sums/variance; ~1 bit/reading for monotonic totalizers |
| Monotonic rate/delta counters | **counter** | Reset-aware monotonic counter semantics |
| On/off, open/closed | **bool** | 1-bit packed |
| Modes & status labels (`"running"`, `"fault"`) | **state** | Small integer codes with shared string dictionary |

### On another machine

`make` builds for the local CPU. To deploy to another x86-64 Linux host (glibc ≥ 2.34, x86-64-v2+ with runtime AVX2/AVX-512 dispatch):

```sh
make dist       # build-dist/tsdb-VERSION-x86_64-linux.tar.gz
```

`make dist-check-almalinux10` verifies the tarball inside an AlmaLinux 10 Podman container.

### From the command line

```sh
build/tsdb /data/sensors import < rows.csv
build/tsdb /data/sensors query pump7.flow 2024-01-01 2024-01-02 avg 5m
build/tsdb /data/sensors query pump7.flow now-1h now raw --desc --limit 10
build/tsdb /data/sensors query pump7.flow 2024-01-01 2025-01-01 lttb 1000
build/tsdb /data/sensors query pump7.flow 2024-01-01 2024-01-02 resample 10s --method linear --max-gap 5m
build/tsdb /data/sensors query pump7.flow 2024-01-01 2024-01-02 ohlc 1h
build/tsdb /data/sensors query pump7.temp 2024-01-01 2024-02-01 twa 1d --linear --max-gap 10m --min 80
build/tsdb /data/sensors latest pump7.flow pump7.temp
```

Run `build/tsdb` with no arguments for all commands.

### As a library in C

Include [`include/tsdb.h`](include/tsdb.h) (and `tsdb_calendar.h` for time zones) and link `build/libtsdb.a -lzstd -lpthread -lm`:

```c
tsdb *db;
tsdb_open("/data/sensors", NULL, &db);
tsdb_sid flow;
tsdb_series(db, "pump7.flow", &flow);
tsdb_insert_series(db, flow, times, values, n);

tsdb_bucket *b; size_t nb;
tsdb_group day = {TSDB_DAY, 1, "Europe/Oslo"};
tsdb_query_group_local(db, flow, start, end, &day, NULL, &b, &nb);
printf("first day's average: %f\n", tsdb_bucket_avg(&b[0]));
free(b);
tsdb_close(db);
```

### As a server

```sh
build/tsdbd --dir /data/sensors --port 7070
build/tsdbd --dir /mnt/sensors --port 7070 --follow    # a read-only copy that follows the writer
```

- **Configuration:** every flag maps to `/etc/tsdb/tsdbd.properties` (`--config FILE`, `--check-config`; [docs/config.md](docs/config.md)). Use `--port 0 --port-file FILE` for automated ephemeral ports.
- **Integrity & observability:** enable `--verify-checksums` (plus `--pin-index` when RAM allows) on ext4/XFS; expose Prometheus metrics and the built-in monitoring UI via `--metrics-port N --metrics-ui` ([docs/metrics.md](docs/metrics.md)).
- **I/O & threads:** `--io auto` selects `io_uring` or falls back to `epoll`; tune concurrency with `--query-threads` / `--request-threads`.

| Client / Connector | Licence | Guide |
|---|---|---|
| C (`libtsdbclient`) | Apache-2.0 | [`client/tsdb_client.h`](client/tsdb_client.h), [`examples/client.c`](examples/client.c) |
| Rust (`intellistream-tsdb-client`) | Apache-2.0 | [client/rust](client/rust/README.md) |
| Python (`intellistream-tsdb-client`) | Apache-2.0 | [client/python](client/python/README.md) |
| Java 17+ (`tsdb-client`) | Apache-2.0 | [client/java](client/java/README.md) |
| Rust / Python / Java 22+ Embedded | AGPL-3.0-only | [rust-embedded](client/rust-embedded/README.md), [python-embedded](client/python-embedded/README.md), [java-embedded](client/java-embedded/README.md) |
| Apache Pulsar 5 Sink & Source | Apache-2.0 | [connectors/pulsar](connectors/pulsar/README.md) |
| PostgreSQL SQL (`tsdb-sql`) & AI (`tsdb-mcp`) | AGPL-3.0-only | [sql](sql/README.md), [mcp](mcp/README.md) |

### Users and logins

`tsdbd` requires login by default via **SCRAM-SHA-256** (and **`SCRAM-SHA-256-PLUS`** channel binding when TLS is enabled). Enable TLS 1.2/1.3 and optional/required mTLS on the client port (`--tls-cert`/`--tls-key`/`--tls-ca`), metrics/UI port (`--metrics-tls-*`), and cluster peer port (`--peer-tls-*`) — supported by the `tsdb` CLI and the C, Rust, Python, and pure-Java clients ([SECURITY.md](SECURITY.md), [docs/auth.md](docs/auth.md)). Create a superuser before starting `tsdbd`:

```sh
build/tsdb /data/sensors user add admin --superuser    # asks for the password (or --password-file FILE)
```

Without a superuser, `tsdbd` refuses to start:

```
tsdbd: no superuser: run 'tsdb /data/sensors user add NAME --superuser', or start with --no-auth
```

Grant scoped rights (`read`, `insert`, `delete`, `write`, `create`, `retention`, `admin`) over `all`, `prefix:<p>`, `name:<n>`, or `glob:<pattern>`. Changes to `USERS` take effect within a second, and unauthorized series look identical to non-existent ones:

```sh
build/tsdb /data/sensors user add acme/ingest --password-file /etc/tsdb/acme-ingest.password
build/tsdb /data/sensors user grant acme/ingest insert,create prefix:acme/
build/tsdb /data/sensors user list
```

Tenant admins manage users under their prefix remotely over the network:

```sh
build/tsdb /data/sensors user add acme/admin --password-file /etc/tsdb/acme-admin.password
build/tsdb /data/sensors user grant acme/admin admin prefix:acme/
# from any machine that reaches tsdbd, as acme/admin (it asks for acme/admin's password, then the new one):
build/tsdb user add acme/dashboard --server db1:7070 --login acme/admin
build/tsdb user grant acme/dashboard read prefix:acme/ --server db1:7070 --login acme/admin
```

Run `tsdb <dir>` as the database owner (running as root automatically drops to the directory owner and refuses symlinked/hardlinked `USERS`). Use `--no-auth` only for local tests.

### Cluster

`tsdbd --cluster` forms a Raft metadata cluster supporting three HA modes: 3-way replication (`replicas=3`), Reed-Solomon erasure coding (`ec=K+M` with `tsdb disk init` / `--disk PATH[:CLASS]`), and shared NFS HA (`--mode shared`, [docs/design-ha-modes.md](docs/design-ha-modes.md)). Clients connect to any seed node with automatic forwarding/routing, cluster-wide auth, optional RDMA peer links ([docs/design-rdma.md](docs/design-rdma.md)), physical incremental backups, and rolling upgrades within the `13 15 16` compat triple.

| Mode | Servers (min / rec) | Fault tolerance | Settled disk (100 M mix, vs 12 B raw) | Overhead vs `replicas=3` |
|---|---|---|---|---|
| `replicas=3` | 3 / 4 | 2 losses | **4.22 B/row** (2.84×) | 1.00× |
| `ec=4+2` | 6 / 7 | 2 losses | **2.14 B/row** (5.60×) | 0.51× |
| `ec=8+2` | 10 / 11 | 2 losses | **1.79 B/row** (6.70×) | 0.42× |
| `ec=8+4` | 12 / 13–14 | 4 losses | **2.16 B/row** (5.55×) | 0.51× |
| `ec=16+4` | 20 / 21–22 | 4 losses | **1.81 B/row** (6.62×) | 0.43× |

Guides: [cluster-quickstart.md](docs/cluster-quickstart.md) · [cluster-ec-tutorial.md](docs/cluster-ec-tutorial.md) · [cluster-operations.md](docs/cluster-operations.md) · [sizing.md](docs/sizing.md) · [benchmarks-cluster.md](docs/benchmarks-cluster.md).

### Backup and moving to a new version

`export` / `import` writes a checksummed portable dump (safe while `tsdbd` is running) for backups, host migration, or cross-format upgrades ([docs/export-format.md](docs/export-format.md), [docs/compatibility.md](docs/compatibility.md)):

```sh
build/tsdb /data/sensors export -o sensors.tsdbdump      # with the OLD tsdb; also while tsdbd is running
build/tsdb /data/sensors-new import sensors.tsdbdump     # with the NEW tsdb, into a new directory
build/tsdb /data/sensors export --series 'pump7.*' --from 2024-01-01 --to 2024-02-01 | ssh other \
    tsdb /data/sensors import                             # some series and one month, straight to another host
```

Imports into a new directory stage atomically in `DIR.importing-*` and validate checksums before writing (`--check` verifies only; `--skip-existing`, `--merge`, or `--replace` handle existing series). When migrating a database with external volumes, remap them with `--volume` or `--volume-root`:

```sh
# old database /data/sensors with volumes /mnt/nfs1/tsdb/sensors and /mnt/nfs2/tsdb/sensors
build/tsdb /data/sensors export -o /backup/sensors.tsdbdump                 # with the OLD tsdb
build/tsdb /data/sensors-new import /backup/sensors.tsdbdump --create-volumes \
    --volume /mnt/nfs1/tsdb/sensors=/mnt/nfs1/tsdb/sensors-new \
    --volume /mnt/nfs2/tsdb/sensors=/mnt/nfs2/tsdb/sensors-new                # with the NEW tsdb
# or, when all volumes live under one directory, one rule for all of them:
build/tsdb /data/sensors-new import /backup/sensors.tsdbdump --create-volumes \
    --volume-root /mnt/tsdb/sensors=/mnt/tsdb/sensors-new
```

## Tests

```sh
make test               # unit, crash-recovery, and server tests
make asan               # AddressSanitizer + UBSan
make tsan               # ThreadSanitizer
make jepsen             # fault injection (kill -9, power loss, pauses, EIO)
make jepsen-cluster     # multi-node cluster fault injection (replicated, EC, R9/R10/R12/R13)
make test-clients       # Rust, Python, and Java clients (needs cargo, python3, mvn)
make integration-tests  # tsdbd, CLI, and all four clients end to end (uring + epoll)
```

We verify durability and distributed correctness with **Jepsen-style** fault injection ([Jepsen](https://jepsen.io)), kernel block-layer (`dm-log-writes`/`dm-flakey`) and QEMU/KVM power-cut tests, libFuzzer suites, and TLA+ model checking with **[Specular](https://github.com/specular-org/Specular)**.

## License, contributing, and security

Dual-licensed so applications talking to `tsdbd` are never pulled under AGPL:

- **Server, engine, CLI, SQL/MCP servers, and embedded bindings:** [GNU AGPL v3 only](LICENSE) (commercial licences available from IntelliStream AS).
- **Network client libraries (C, Rust, Python, Java) and Apache Pulsar connector:** [Apache License 2.0](LICENSES/Apache-2.0.txt).

See [LICENSING.md](LICENSING.md), [NOTICE](NOTICE), [docs/licenses.md](docs/licenses.md), [CONTRIBUTING.md](CONTRIBUTING.md), and [SECURITY.md](SECURITY.md) (deployment guidance, TLS/mTLS setup, and vulnerability reporting).

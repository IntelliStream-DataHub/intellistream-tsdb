# Why tsdb

An engineering and decision-maker summary of what tsdb delivers, where its measured
advantages come from, and where its limits lie. Every performance number below comes from
published, reproducible benchmark runs ([bench/dbcmp/results/0.11.0.md](bench/dbcmp/results/0.11.0.md)
and [bench/dbcmp/results/0.9.0.md](bench/dbcmp/results/0.9.0.md)) — confirm them on your own
data in a pilot before committing to a rollout.

## The short version

Industrial historians, SCADA systems, fleet telemetry, and high-rate instrumentation write
billions of readings per day and query months of history across hundreds or thousands of
sensors. General-purpose time-series databases carry heavy storage overhead (3–20× larger on
disk) and require large clusters to keep up with durable writes and wide-range rollups.

**tsdb 1.0** is a C11 MergeTree-style time-series engine (`libtsdb`) and server (`tsdbd`)
with native C, Rust, Python, and Java clients, embedded bindings, an Apache Pulsar connector
(sink and source), and built-in clustering (replicated, erasure-coded, or shared-NFS HA):

- **Smallest on disk across all 31 benchmarked datasets:** **0.80 bytes/reading** median
  lossless (15.1× compression vs 12 B raw) — **10× smaller than InfluxDB 3**, **20× smaller
  than InfluxDB 2**, **3.9× smaller than compressed TimescaleDB**, **2.6× smaller than
  ClickHouse ZSTD(22)**, and **2.0× smaller than VictoriaMetrics**
  ([0.11.0 results](bench/dbcmp/results/0.11.0.md#size-on-disk-31-datasets)).
- **Durable high-rate ingest with `fsync` on before acknowledgement:** **89.9 M rows/s**
  mean (**96.5 M rows/s** median) on a single `tsdbd` server over TCP (`io_uring`),
  **179.3 M rows/s** embedded (`libtsdb`), and **357.6–372.0 M net replicated rows/s**
  (**1.07–1.12 billion physical replica writes/s**) on a 4-node all-NVMe `replication=3`
  cluster over 56 Gbps InfiniBand RDMA (**351.9–364.8 M rows/s** over 40 GbE TCP) with
  zero errors ([0.11.0 results](bench/dbcmp/results/0.11.0.md#multi-node-cluster-ingestion-v0110)).
- **Millisecond analytical rollups and industrial aggregates:** across 100 million rows in
  one request, hourly buckets take **3.7 ms** (52× faster than ClickHouse), step
  time-weighted averages take **23.5 ms** (45× faster), linear time-weighted averages take
  **25.5 ms** (69× faster), and 32 concurrent clients reach **357,327 point-lookup req/s**
  and **111,009 one-day rollup req/s** at **1.9–2.0 GB** peak RSS
  ([0.11.0 results](bench/dbcmp/results/0.11.0.md#100-million-rows-server-tsdbd-tcp-io_uring-fsync-on)).
- **Predictable operations and small footprint:** one native binary (`tsdbd`), one CLI
  (`tsdb`), built-in Prometheus `/metrics` and monitoring UI (`--metrics-ui`), physical
  incremental cluster backups and disaster-recovery restore, rolling upgrades within a
  compat triple, and end-to-end TLS 1.2/1.3 + mTLS + `SCRAM-SHA-256-PLUS` authentication.

## Storage cost comparison

All 12 systems were loaded with the same 31 sensor datasets (8 generated industrial sensor
profiles at 1 M readings each + 23 real sensors from the UCI hydraulic test rig) and
measured as bytes per reading on disk after compaction/optimization:

| System | Median size vs tsdb | Range across 31 datasets | Notes |
|---|---:|---:|---|
| **tsdb (0.11.0 bench; format 13 frozen in 1.0)** | **1.0× (0.80 B/row)** | **1.0× – 1.0×** | Lossless default; hour-cut granules enabled |
| QuestDB (Parquet ZSTD) | 1.2× | 1.0× – 7.4× | Manual Parquet conversion (28 min for 100 M rows) |
| IoTDB (CHIMP + ZSTD) | 1.9× | 1.2× – 3.9× | Non-default codec |
| VictoriaMetrics | 2.0× | 1.1× – 2.6× | Default settings |
| TDengine (ZSTD) | 2.4× | 1.1× – 5.5× | Non-default compression |
| ClickHouse (ZSTD 22, OPTIMIZE FINAL) | 2.6× | 1.2× – 4.4× | Highest compression setting |
| Prometheus (backfilled) | 3.6× | 1.4× – 6.6× | TSDB blocks |
| TimescaleDB (compressed) | 3.9× | 1.9× – 293× | Native columnar compression |
| DuckDB | 4.4× | 1.2× – 9.1× | Embedded column store |
| **InfluxDB 3** | **10.0×** | **4.4× – 977×** | Parquet segments |
| **InfluxDB 2** | **20.1×** | **5.1× – 386×** | TSM engine |
| QuestDB (native default) | 56× | 19× – 589× | Uncompressed native partitions |

Where opt-in precision bounds or retention-age downsampling are acceptable, tsdb also offers
strictly opt-in per-series error-bounded quantization (`step10`, `step2`, `mantissa`,
`bound`), client-side deadband / swinging-door filters (`max_gap_ms`), and age-based
summary granules (`GT_SUMMARY`). Default series remain 100% lossless.

## Server count and hardware efficiency

Measured on a single AMD Ryzen 9 7950X (16 cores, 64 GB RAM, NVMe, `fsync` on) and a
4-node dual-socket Intel Xeon Gold 6148 all-NVMe cluster:

| Workload | tsdb measured result | Comparison reference |
|---|---|---|
| Single-server durable load (100 M rows, `fsync` on) | **1.11 s mean / 1.04 s median** (89.9 / 96.5 M rows/s) | ClickHouse: 47.5 M rows/s (without `fsync`) |
| Embedded durable load (100 M rows, 4 threads, `fsync` on) | **0.56 s** (179.3 M rows/s) | chDB: 62.5 M/s; DuckDB: 27.5 M/s |
| Whole-table hourly buckets (100 M rows, 100 series) | **3.7 ms** | ClickHouse: 191 ms (52× slower) |
| Whole-table hourly TWA (step / linear) | **23.5 ms / 25.5 ms** | ClickHouse: 1,063 ms / 1,747 ms (45–69× slower) |
| 100-series 1-week batch (32 concurrent clients) | **31.1 ms** | ClickHouse: 3,712 ms (119× slower) |
| 100-series 1-week TWA batch (32 concurrent clients) | **249 ms** | ClickHouse: refused (43.2 GB RAM) |
| Peak server RSS across full 1/16/32-client suite | **1.86 GB anon / 1.99 GB VmHWM** | Fits comfortably alongside other services |
| 4-node NVMe cluster (`replication=3`, 56 Gbps IB RDMA) | **357.6 M rows/s** (ZSTD) / **372.0 M rows/s** (raw) | 1.07–1.12 B physical replica writes/s, 0 errors |
| 4-node NVMe cluster (`replication=3`, 40 GbE TCP) | **351.9 M rows/s** (ZSTD) / **364.8 M rows/s** (raw) | 1.06–1.09 B physical replica writes/s, 0 errors |

Fewer bytes per reading and granule-statistics pruning directly reduce NVMe/HDD capacity,
network replication bandwidth, backup volume, and server count. On mixed NVMe + HDD
clusters, erasure coding (`ec=K+M`, e.g. `4+2`, `8+2`, `16+4`) keeps recent writes on
fast NVMe replicas while settling older partitions into erasure-coded chunks on high-density
HDDs (1.25×–1.5× storage overhead instead of 3×).

## What tsdb 1.0 includes

- **Storage & query engine:** `float32`, `float64`, `int64`, `bool`, `state` (dictionary
  codes), and `counter` series with nulls, 64-bit volume-addressed series IDs, fixed and
  calendar-timezone buckets, spread (`min`/`max`/`range`/variance/stddev), `first`/`last`/
  `delta`/`ohlc`, step and linear time-weighted averages (`max_gap_ms`), LTTB downsampling,
  regular-grid resampling (`previous`, `nearest`, `linear`, `pchip`, `akima`), value-range
  filters with granule skipping, multi-series parallel queries (`QUERY_MULTI`), latest-value
  table (`QUERY_LATEST`), range deletes and atomic range replaces, per-series/default
  retention, and opt-in lossy compression and age-based summary policies.
- **High availability & clustering:**
  - **Replicated & erasure-coded clusters (`--mode replicated`):** Raft metadata group,
    synchronous ISR replication, automatic failover, leadership transfers, copy moves,
    snapshot rebuilds, erasure-coded cold tier (`ec=K+M`), raw block / HM-SMR / ZNS disk
    support, online redundancy conversion, physical incremental backups & DR restore,
    rolling upgrades within a compat triple, and optional InfiniBand/RoCE RDMA transport.
  - **Shared NFS HA mode (`--mode shared`):** single-writer-per-volume ownership over
    shared NFSv4 exports using `F_OFD_SETLK` storage locks, epoch-fenced ledgers and
    manifests, M16 read barriers, planned handoff, automatic lease failover, and quorumless
    reserved-epoch (`E+1`) owner restart.
  - **Single-server reliability:** storage-domain health monitoring with NFS mountinfo
    auto-discovery, read-only NFS followers, and local multi-store erasure-coded tiering
    (`tsdb_tier_set` / `tsdb_tier_status`).
- **Change Data Capture (Change Feed):** durable, resumable per-volume change streams over
  the wire and embedded API, durable server-side slots (with retention pinning), read-only
  NFS follower feed reading, replicated/EC cluster feed mode, and Apache Pulsar `TsdbSource`
  + `TsdbSink` connectors (including mirror mode).
- **Security & clients:** mandatory `SCRAM-SHA-256` / `SCRAM-SHA-256-PLUS` authentication
  with per-series/prefix/glob RBAC (`read`, `insert`, `create`, `delete`, `retention`,
  `admin`) and tenant admins; full TLS 1.2/1.3 and mTLS across the client port, cluster peer
  port, and HTTP metrics/UI port; C, Rust, Python, and Java (pure Java + Java 22+ FFM
  native/RDMA + embedded) clients with opt-in ZSTD-compressed offline disk spooling.

## Honest limits and scope

tsdb is deliberately focused. Evaluate these boundaries before adopting it:

1. **Time-series storage engine, not an asset/SQL platform:** tsdb stores named typed time
   series (`(series, timestamp, value)`). Asset hierarchies, unit conversions, relational
   joins, alerting workflows, and event frames belong in the application or platform layer
   above tsdb (such as IntelliStream DataHub).
2. **Shared NFS mode (`--mode shared`) requires hardware validation first (N0):** shared-mode
   safety depends on the target NFSv4.1/4.2 server revoking stale OFD locks (`NFS_LOCK_LOST`
   / `EIO`) when a fenced owner is partitioned or paused. Run the N0 hardware probe
   ([docs/design-ha-modes.md](docs/design-ha-modes.md)) against your actual NFS appliance
   and kernel version before using `--mode shared` in production; if your NFS server does
   not enforce server-side lock fencing, use `--mode replicated` instead.
3. **Synchronous durability matches the slowest member in an ISR:** as shown in the 5-node
   mixed-storage benchmark (132.6 M/s vs 351.9 M/s on all-NVMe), placing a SATA SSD replica
   in the same ISR as NVMe nodes caps that volume at SATA `fsync` latency. Match young-tier
   disk classes across quorum members and use HDDs for the erasure-coded settled tier.
4. **No cross-triple rolling upgrades from 0.14.0 to 1.0.0:** `1.0.0` freezes the wire
   protocol at `19` (floor `19`) and peer protocol at `16` (compat triple `13 15 16`).
   Single-node `0.14.0` databases (disk format `13`) open directly, while `0.14.0` clusters
   (`13 15 15`) migrate to `1.0.0` via a backup/export/import maintenance window. Within
   `1.x`, format and protocol compatibility is promised per [docs/compatibility.md](docs/compatibility.md).
5. **Licensing:** the engine, `tsdbd` server, CLI, and embedded bindings are **AGPL-3.0-only**;
   the network client SDKs (`client/`, `include/tsdb*.h`) and Apache Pulsar connectors
   (`connectors/pulsar/`) are **Apache-2.0**.

## Recommended pilot checklist

Before deploying into production, validate tsdb on a representative slice of your own data:

1. **Measure compression on your real signals:** load 24–72 hours of production series into
   a single-node `tsdbd`, run `tsdb DIR optimize`, and check actual bytes/reading via
   `tsdb DIR stats` (synthetic benchmarks never substitute for your sensor noise floor and
   timestamp jitter).
2. **Replay your actual query mix:** benchmark your dashboard windows, historian exports,
   TWA/resampling queries, and concurrent client count using the C, Rust, Python, or Java
   client you plan to deploy.
3. **Test failure modes on target hardware:** run `tsdb cluster backup` / `backup verify` /
   `restore-data`, simulate a node `SIGKILL` and disk failure on your target drives/network,
   and (if evaluating `--mode shared`) verify NFSv4 OFD lock revocation on your actual NFS
   filer.
4. **Confirm operational integration:** wire `/metrics` into Prometheus, verify RBAC grants
   and TLS/mTLS certificates, and test offline client spooling (`tsdbc_spool` / `Spool` /
   `TsdbSpool`) across a simulated WAN disconnect.

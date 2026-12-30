# Documentation Site Examples

Short, copyable CLI and client examples mirrored into the GitHub Pages documentation (`site/docs/*.html`)
by `python3 tests/check_site.py`.

## Build and test

```sh
make                         # build for this CPU (-march=native) into build/
make test                    # run unit, crash-recovery, and server tests
make PORTABLE=1              # build without -march=native
make clean && make NO_URING=1  # epoll-only build (no liburing required)
```

## CLI common commands

```sh
# Inspect database size, per-series stats, and tenant totals
tsdb /data/sensors stats
tsdb /data/sensors stats series acme/pump1.flow acme/pump2.flow
tsdb /data/sensors stats tenants acme/ globex/

# Latest value of several series in one call
tsdb /data/sensors latest acme/pump1.flow acme/pump2.flow

# Set retention: single series, explicit list, or persistent default for all series
tsdb /data/sensors retention acme/pump1.flow 30d
tsdb /data/sensors retention --list 90d acme/pump1.flow acme/pump2.flow
tsdb /data/sensors retention --all 365d
```

## CLI query options

```sh
# Newest 20 raw rows (early stop)
tsdb /data/sensors query pump7.flow min max raw --desc --limit 20

# Hourly sample standard deviation, newest 24 hours first
tsdb /data/sensors query pump7.flow min max stddev_samp 1h --desc --limit 24

# Linear time-weighted average per hour, ignoring gaps over 10 minutes
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 twa 1h --linear --max-gap 10m

# Downsample a full day to 500 points for charting (LTTB)
tsdb /data/sensors query pump7.vibration 2024-06-01 2024-06-02 lttb 500
```

## CLI times and groups

```sh
# Relative time ranges ("now-6h" to "now") in 15-minute buckets
tsdb /data/sensors query pump7.flow now-6h now all 15m

# Exact ISO timestamps in milliseconds
tsdb /data/sensors query pump7.flow 2024-06-01T08:00:00Z 2024-06-01T12:00:00Z avg 10m

# Calendar days and months in a local time zone (DST-aware)
tsdb /data/sensors query pump7.flow 2024-03-01 2024-04-01 all 1d --tz Europe/Oslo
tsdb /data/sensors query pump7.flow 2024-01-01 2025-01-01 sum 1mo --tz Europe/Oslo
```

## Server startup variants

```sh
# Basic standalone server (127.0.0.1:7070, login required)
tsdbd --dir /data/sensors

# With TLS 1.3 on the client port and Prometheus metrics on loopback
tsdbd --dir /data/sensors --listen 0.0.0.0 --port 7070 \
    --tls-cert /etc/tsdb/server.crt --tls-key /etc/tsdb/server.key \
    --tls-min-version 1.3 --metrics-port 9170 --metrics-bind 127.0.0.1

# Cluster gateway + storage node with RDMA auto-negotiation and monitoring UI
tsdbd --dir /data/tsdb --cluster --role compute,storage \
    --peer-rdma auto --client-rdma auto \
    --metrics-port 9090 --metrics-bind 127.0.0.1 --metrics-ui
```

## Server thread budgeting

```sh
# 16 worker threads, 16 query threads, cap any single large query at 4 threads
tsdbd --dir /data/sensors --workers 16 --query-threads 16 --request-threads 4
```

## Client timeouts

```c
/* C (libtsdbclient): 5 s connect timeout + 30 s per-request timeout */
tsdbc *c = NULL;
tsdbc_connect_timeout("127.0.0.1", 7070, 5000, &c);
tsdbc_set_timeout(c, 30000);
```

```rust
// Rust (intellistream-tsdb-client): 30 s connect + per-request timeout
let opts = ConnectOptions::new()
    .user("admin")
    .password_file("/etc/tsdb/admin.pw")
    .timeout(Some(Duration::from_secs(30)));
let mut client = Client::connect_opts("127.0.0.1:7070", &opts)?;
```

```python
# Python (intellistream-tsdb-client): 30 s per-request timeout (seconds; None = no limit)
client.set_timeout(30.0)
```

```java
// Java (tsdb-client): 30 s per-request timeout (Duration.ZERO = no limit)
client.setRequestTimeout(Duration.ofSeconds(30));
```

## Volumes

```sh
# Add a second disk/mount as a volume (works while tsdbd runs) and create a series in it
tsdb /data/sensors volume add /mnt/nvme2/sensors
tsdb /data/sensors volume list
tsdb /data/sensors create acme/pump7.flow /mnt/nvme2/sensors --type float32
```

```c
/* C: create a series in a specific volume (path in standalone, volume name in cluster) */
tsdb_sid flow;
tsdbc_series_at(c, "acme/pump7.flow", "/mnt/nvme2/sensors", &flow);
```

```rust
// Rust: create a series in a specific volume
let flow = client.series_at("acme/pump7.flow", "/mnt/nvme2/sensors")?;
```

```python
# Python: create a series in a specific volume
flow = client.series_at("acme/pump7.flow", "/mnt/nvme2/sensors")
```

```java
// Java: create a series in a specific volume
long flow = client.seriesAt("acme/pump7.flow", "/mnt/nvme2/sensors");
```

## Checksums and verification

```sh
# On ext4 or XFS, verify data checksums on read and pin verified granule indexes in RAM
tsdbd --dir /data/sensors --verify-checksums --pin-index

# Inspect active parts and merge fragmentation offline
tsdb /data/sensors parts
tsdb /data/sensors optimize
```

## Inspecting metrics and iostat

```sh
# Scrape Prometheus metrics directly from loopback
curl -s http://127.0.0.1:9170/metrics | grep -E '^tsdb_(rows|disk_bytes|failed|inserted_rows_total)'

# Stream per-disk cluster I/O latency & throughput every 2 seconds (zpool iostat style)
tsdb cluster iostat 192.0.2.10:7071 -v -l --secret-file /etc/tsdb/cluster.secret 2 5
```

## Inspecting compression and wire level

```sh
# Measure your own database's compression ratio and per-part breakdown
tsdb /data/sensors stats
tsdb /data/sensors optimize && tsdb /data/sensors stats

# Run the built-in float32 and typed codec benchmarks on your CPU
build/codec-bench
build/type-bench
```

```c
/* C: tune wire ZSTD level (-1 = fast default, 0 = off, 3 = smaller) */
tsdbc_set_compression(c, -1);
```

```rust
// Rust: tune wire ZSTD level (-1 = fast default, 0 = off, 3 = smaller)
client.set_compression(-1)?;
```

```python
# Python: tune wire ZSTD level (-1 = fast default, 0 = off, 3 = smaller)
client.set_compression(-1)
```

```java
// Java: tune wire ZSTD level (-1 = fast default, 0 = off, 3 = smaller)
client.setCompression(-1);
```

## Monitoring JSON and iostat CLI

```sh
# Query the dashboard's lock-free JSON snapshot directly (RDMA status + peer latencies)
curl -s http://127.0.0.1:9090/api/cluster | jq '{quorum: .quorum, rdma: .peer_rdma, peers: .latency.peers}'
```

```sh
# Live per-disk bandwidth, IOPS, and wait latency across every cluster node
tsdb cluster iostat 192.0.2.10:7071 -v -l --secret-file /etc/tsdb/cluster.secret 2
tsdb cluster iostat 192.0.2.10:7071 --json --secret-file /etc/tsdb/cluster.secret 1 3
```

## Running benchmarks locally

```sh
# Quick end-to-end benchmark summary with mean and spread
tools/bench-tsdb.sh --quick

# Individual microbenchmarks (codec throughput, typed codecs, storage engine, client ingest)
build/codec-bench
build/type-bench
build/tsdb-bench
```

## SQL server startup

```sh
# Build the release binary (placed at sql/target/release/tsdb-sql)
cd sql && cargo build --release

# Start against a standalone tsdbd or comma-separated cluster seed list (PG auth passthrough)
./target/release/tsdb-sql --tsdb 127.0.0.1:7070 --listen 127.0.0.1:5432

# Static credentials with password file (loopback --trust-local optional)
./target/release/tsdb-sql --tsdb node1:7070,node2:7070,node3:7070 \
    --listen 127.0.0.1:5432 --user reader --password-file /etc/tsdb/reader.pw
```

## SQL psql queries

```sh
# Connect with psql (prompts for password when tsdbd requires login)
psql -h 127.0.0.1 -p 5432 -U alice -d tsdb
```

```sql
-- Inspect tables (tsdb.series, tsdb.points, and every visible series as a table)
\dt

-- List visible series with their type, volume, and retention policy
SELECT name, type, volume, retention_ms
FROM tsdb.series
ORDER BY name;

-- Unified points table with series + timestamp predicate pushdown
SELECT series, time_bucket('15 minutes', ts) AS bucket,
       AVG(value) AS avg_val, MAX(value) AS max_val, COUNT(*) AS n
FROM tsdb.points
WHERE series IN ('cpu.host1', 'cpu.host2')
  AND ts >= '2026-01-01T00:00:00Z' AND ts < '2026-01-02T00:00:00Z'
GROUP BY 1, 2
ORDER BY 1, 2;

-- Dynamic per-series table with typed value column and time_bucket
SELECT time_bucket('5 minutes', ts) AS bucket, AVG(value), COUNT(*)
FROM "cpu.host1"
WHERE ts BETWEEN '2026-01-01T00:00:00Z' AND '2026-01-01T06:00:00Z'
GROUP BY 1
ORDER BY 1;

-- Sum a persistent counter series by hour
SELECT time_bucket('1 hour', ts) AS hour, SUM(value) AS requests
FROM "api.requests"
WHERE ts >= '2026-01-01T00:00:00Z' AND ts < '2026-01-02T00:00:00Z'
GROUP BY 1
ORDER BY 1;
```

## MCP server startup

```sh
# Build the release binary (placed at mcp/target/release/tsdb-mcp)
cd mcp && cargo build --release

# Run over stdio (default, read-only) with password file
./target/release/tsdb-mcp --addr 127.0.0.1:7070 \
    --user reader --password-file /etc/tsdb/reader.pw

# Serve over HTTP/SSE on loopback (Streamable HTTP /mcp + legacy /sse + /health)
./target/release/tsdb-mcp --addr node1:7070,node2:7070,node3:7070 \
    --http 127.0.0.1:8080 --user reader --password-file /etc/tsdb/reader.pw

# Explicitly opt into mutating tools (create_series, insert_points, increment_counter, set_retention)
TSDB_PASSWORD_FILE=/etc/tsdb/writer.pw ./target/release/tsdb-mcp \
    --addr 127.0.0.1:7070 --user writer --allow-write
```

## Local client install: C

```sh
# Build static and shared C libraries from a checkout into build/
make

# Link network client (Apache-2.0; -ldl is for optional runtime RDMA verbs):
cc -O2 -Iinclude -Iclient app.c build/libtsdbclient.a -lzstd -lpthread -lm -ldl -o app

# Or link the embedded engine (AGPL-3.0-only):
cc -O2 -Iinclude app.c build/libtsdb.a -lzstd -lpthread -lm -o app
```

## Local client install: Rust

```toml
[dependencies]
# Network client (Apache-2.0; import `tsdb_client`) from a local checkout:
intellistream-tsdb-client = { path = "../tsdb/client/rust" }
# Or directly from GitHub:
# intellistream-tsdb-client = { git = "https://github.com/IntelliStream-DataHub/intellistream-tsdb", tag = "v1.0.0-rc.1" }

# Optional embedded engine (AGPL-3.0-only; import `tsdb_embedded`):
# intellistream-tsdb-embedded = { path = "../tsdb/client/rust-embedded" }
```

## Local client install: Python

```sh
# Requires Rust (cargo) and Python 3.9+
python3 -m venv /tmp/tsdb-venv
/tmp/tsdb-venv/bin/pip install maturin

# Network client (Apache-2.0; import tsdb_client):
(cd client/python && VIRTUAL_ENV=/tmp/tsdb-venv /tmp/tsdb-venv/bin/maturin develop --release)

# Optional embedded engine (AGPL-3.0-only; import tsdb_embedded; requires tsdb_client too):
(cd client/python-embedded && VIRTUAL_ENV=/tmp/tsdb-venv /tmp/tsdb-venv/bin/maturin develop --release)
```

## Local client install: Java

```sh
# 1. Pure-Java 17+ network client (Apache-2.0; TCP + TLS 1.2/1.3) -> installs into ~/.m2
mvn -f client/java/pom.xml install -DskipTests

# 2. Java 22+ native FFM network client (Apache-2.0; TCP + RDMA verbs over libtsdbclient.so)
make build/libtsdbclient.so
mvn -f client/java-native/pom.xml install -DskipTests
# Or portable Linux x86-64 JAR (x86-64-v2, glibc >= 2.34, static libzstd):
# make dist-java-native && mvn -f client/java-native/pom.xml -Pdist install -DskipTests

# 3. Java 22+ embedded engine (AGPL-3.0-only; in-process over libtsdb.so)
make build/libtsdb.so
mvn -f client/java-embedded/pom.xml install -DskipTests
```

## Linux huge pages

```sh
# Inspect current Transparent Huge Pages (THP) settings
cat /sys/kernel/mm/transparent_hugepage/enabled
cat /sys/kernel/mm/transparent_hugepage/defrag

# Enable selective THP (madvise) and non-blocking background compaction (defer)
echo madvise | sudo tee /sys/kernel/mm/transparent_hugepage/enabled
echo defer | sudo tee /sys/kernel/mm/transparent_hugepage/defrag

# Persist across reboots with systemd-tmpfiles
sudo tee /etc/tmpfiles.d/tsdb-hugepages.conf <<'EOF'
w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise
w /sys/kernel/mm/transparent_hugepage/defrag  - - - - defer
EOF
sudo systemd-tmpfiles --create /etc/tmpfiles.d/tsdb-hugepages.conf
```

```sh
# Optional (single-socket RDMA hosts): reserve static 2 MiB HugeTLB pages for MAP_HUGETLB
# Example: 128 MiB peer pool + 256 MiB client pool = 384 MiB -> 192 pages of 2 MiB (+ headroom = 224)
# (On dual-socket hosts, reserve per-node below instead of setting global vm.nr_hugepages.)
sudo tee /etc/sysctl.d/99-tsdb-hugepages.conf <<'EOF'
vm.nr_hugepages = 224
EOF
sudo sysctl --system

# Ensure the tsdbd systemd unit allows locking the RDMA pool + QP buffers + io_uring rings:
#   LimitMEMLOCK=infinity   (already set in dist/tsdbd-cluster@.service)
```

```sh
# Verify huge pages are active on a running tsdbd process
PID=$(pgrep -n tsdbd)
grep -E '^(Rss|AnonHugePages):' "/proc/$PID/smaps_rollup"
grep -E '^(HugePages_Total|HugePages_Free|Hugepagesize|AnonHugePages):' /proc/meminfo
```

## Dual-socket RDMA NUMA affinity

```sh
# 1. Check which NUMA node owns the InfiniBand/RoCE HCA (-1 means unreported -> default to 0)
HCA=mlx4_0
HCA_NODE=$(cat "/sys/class/infiniband/$HCA/device/numa_node")
[ "$HCA_NODE" -lt 0 ] && HCA_NODE=0
echo "HCA $HCA is on NUMA node $HCA_NODE"

# 2. Persist THP (madvise + defer) and per-node 2 MiB static huge pages (replaces vm.nr_hugepages)
sudo tee /etc/tmpfiles.d/tsdb-hugepages.conf <<EOF
w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise
w /sys/kernel/mm/transparent_hugepage/defrag  - - - - defer
w /sys/devices/system/node/node$HCA_NODE/hugepages/hugepages-2048kB/nr_hugepages - - - - 224
EOF
sudo systemd-tmpfiles --create /etc/tmpfiles.d/tsdb-hugepages.conf

# 3. Prefer $HCA_NODE for tsdbd via systemd drop-in (allows remote RAM spill, avoids OOM):
sudo mkdir -p /etc/systemd/system/tsdbd-cluster@node1.service.d
sudo tee /etc/systemd/system/tsdbd-cluster@node1.service.d/override.conf <<EOF
[Service]
ReadWritePaths=/srv/tsdb/nvme0
LimitNOFILE=1048576
LimitMEMLOCK=infinity
NUMAPolicy=preferred
NUMAMask=$HCA_NODE
EOF
sudo systemctl daemon-reload && sudo systemctl restart tsdbd-cluster@node1
```

## Production EC and huge-pages deployment

```sh
# 1. Initialize NVMe (WAL + young parts + .ec indexes) and capacity HDDs (settled EC chunks)
runuser -u tsdb -- tsdb disk init /srv/tsdb/nvme0:nvme \
  /dev/disk/by-id/ata-HDD-SLOT0:hdd \
  /dev/disk/by-id/ata-HDD-SLOT1:hdd

# 2. Tune live scrub and rebuild pacing (defaults: scrub_mb_s=50, rebuild_mb_s=200)
tsdb cluster settings set 192.0.2.11:7071 \
  scrub_mb_s=100 rebuild_mb_s=300 \
  --secret-file /etc/tsdb/cluster.secret

# 3. Persist selective THP (madvise) and non-blocking background compaction (defer)
sudo tee /etc/tmpfiles.d/tsdb-hugepages.conf <<'EOF'
w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise
w /sys/kernel/mm/transparent_hugepage/defrag  - - - - defer
EOF
sudo systemd-tmpfiles --create /etc/tmpfiles.d/tsdb-hugepages.conf

# Optional (single-socket RDMA): static 2 MiB pages = (peer_pool_mb + client_pool_mb) / 2 + headroom
# (On dual-socket hosts, skip this file and use the per-node NUMA reservation below instead.)
sudo tee /etc/sysctl.d/99-tsdb-hugepages.conf <<'EOF'
vm.nr_hugepages = 224
EOF
sudo sysctl --system
```

## Opt-in lossy compression

```sh
# Standard series are always 100% lossless
tsdb /data/sensors create pump1.raw --type float64

# Opt in to ±0.05 error-bounded compression on a noisy float sensor
tsdb /data/sensors create pump1.temp --type float32 --lossy bound:0.05

# Inspect the setting and its history, or switch back to exact lossless from now on
tsdb /data/sensors lossy pump1.temp
tsdb /data/sensors lossy pump1.temp none

# Queries automatically show the error bound on stderr when lossy ranges are read
tsdb /data/sensors query pump1.temp now-1h now avg 5m
```

```c
/* C (libtsdbclient): create a series with a ±0.05 bound (default create stays 100% lossless) */
tsdb_lossy cfg = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
tsdb_sid temp = 0;
tsdbc_series_create_lossy(c, "pump1.temp", TSDB_FLOAT32, NULL, 0, &cfg, &temp);

/* Check the guaranteed error bound over a time range */
double max_abs = 0, max_rel = 0;
uint32_t flags = 0;
tsdbc_series_lossy_bound(c, temp, t0, t1, &max_abs, &max_rel, &flags); /* max_abs <= 0.05 */

/* Switch back to exact lossless for future timestamps */
tsdb_lossy exact = {.mode = TSDB_LOSSY_NONE, .from_ts = TSDB_LOSSY_TS_NOW};
int64_t eff_ts = 0;
tsdbc_series_set_lossy(c, temp, &exact, &eff_ts);
```

```rust
// Rust (intellistream-tsdb-client): opt-in ±0.05 bound (series_create stays 100% lossless)
let cfg = LossyConfig::bound(0.05);
let temp = client.create_lossy_series("pump1.temp", ValueType::Float32, None, 0, &cfg)?;

// Inspect the guaranteed error bound for a time window
let bound = client.series_lossy_bound(temp, t0..t1)?; // bound.max_abs_error <= 0.05

// Switch back to exact lossless for future readings
let effective_from = client.set_lossy(temp, &LossyConfig::lossless())?;
```

```python
# Python (intellistream-tsdb-client): opt-in ±0.05 bound (series_create stays 100% lossless)
from tsdb_client import LossyConfig

temp = client.create_lossy_series("pump1.temp", "float32", LossyConfig.bound(0.05))

# Inspect the guaranteed error bound for a time window
bound = client.series_lossy_bound(temp, t0, t1)  # bound.max_abs_error <= 0.05

# Switch back to exact lossless for future readings
effective_from = client.set_lossy(temp, LossyConfig.lossless())
```

```java
// Java (tsdb-client): opt-in ±0.05 bound (seriesCreate stays 100% lossless)
long temp = client.createLossySeries("pump1.temp", ValueType.FLOAT32, null, 0, LossyConfig.bound(0.05));

// Inspect the guaranteed error bound for a time window
LossyBound bound = client.seriesLossyBound(temp, t0, t1); // bound.maxAbsError() <= 0.05

// Switch back to exact lossless for future readings
long effectiveFrom = client.setLossy(temp, LossyConfig.lossless());
```

## CLI lossy compression

```sh
# Local database: create with ±0.05 bound, inspect, or switch to lossless
tsdb /data/sensors create pump1.temp --type float32 --lossy bound:0.05
tsdb /data/sensors lossy pump1.temp
tsdb /data/sensors lossy pump1.temp none

# Against a running server (Protocol 17)
tsdb create pump1.pressure --type float64 --lossy step10:2 --server 127.0.0.1:7070 --login admin
tsdb lossy pump1.pressure --server 127.0.0.1:7070 --login admin

# Repair a past range locally from an exact export without re-rounding it
# (--replace deletes the exported range first and sets retention from the stream)
tsdb /data/sensors import raw-backup.tsdbdump --replace --exact
```

## Rule-based lossy defaults

```sh
# Apply a ±0.05 bound to all future series under sensors/temp/ automatically
# (every other series stays 100% lossless; default --volume all)
tsdb /data/sensors lossy rule add prefix:sensors/temp/ bound:0.05

# Use glob: for wildcards, name: for one series, or all; add --existing to update existing series too
# (runs against a running server with --server HOST:PORT --login USER)
tsdb /data/sensors lossy rule add 'glob:sensors/*/raw_temp' bound:0.05 --volume 0 --existing

# List active rules (opens read-only locally) and drop a rule by id on volume 0
tsdb /data/sensors lossy rule list
tsdb /data/sensors lossy rule drop 1 --volume 0
```

```c
/* C (libtsdbclient): automatically apply ±0.05 to future sensors/temp/ series on volume 0
 * (use TSDB_LOSSY_RULE_ALL_VOLUMES to apply to every volume; add TSDB_LOSSY_RULE_EXISTING
 * to update already-existing matching float series too). Unmatched series stay 100% lossless. */
tsdb_lossy cfg = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
uint64_t rule_id = 0;
tsdbc_lossy_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "sensors/temp/", &cfg, 0, &rule_id);

/* List active rules on volume 0 (or TSDB_LOSSY_RULE_ALL_VOLUMES for all volumes) */
size_t count = 0;
tsdbc_lossy_rule_list(c, 0, NULL, 0, &count);
tsdb_lossy_rule *rules = count ? malloc(count * sizeof *rules) : NULL;
if (rules) {
    size_t got = count;
    tsdbc_lossy_rule_list(c, 0, rules, count, &got);
    free(rules);
}

/* Drop the rule so future series no longer match it */
tsdbc_lossy_rule_drop(c, 0, rule_id);
```

```rust
// Rust (intellistream-tsdb-client): automatically apply ±0.05 to future sensors/temp/* series
// (pass LOSSY_RULE_ALL_VOLUMES for every volume; pass LOSSY_RULE_EXISTING to include existing series)
let sel = LossySelector::Prefix("sensors/temp/".into());
let cfg = LossyConfig::bound(0.05);
let rule_id = client.lossy_rule_add(0, &sel, &cfg, 0)?;

// List active rules (or LOSSY_RULE_ALL_VOLUMES for all volumes) and drop by id
let rules = client.lossy_rule_list(0)?;
for r in &rules {
    println!("rule {} vol={} {:?} {:?}", r.id, r.volume, r.selector, r.config);
}
client.lossy_rule_drop(0, rule_id)?;
```

```python
# Python (intellistream-tsdb-client): automatically apply ±0.05 to future sensors/temp/* series
# (omit volume= to target all volumes; pass existing=True to update existing matching series too)
from tsdb_client import LossyConfig

rule_id = client.lossy_rule_add("prefix:sensors/temp/", LossyConfig.bound(0.05), volume=0)

# List active rules and drop a rule by id
for rule in client.lossy_rule_list(volume=0):
    print(rule.id, rule.volume, rule.selector, rule.config.mode, rule.existing)
client.lossy_rule_drop(rule_id, volume=0)
```

```java
// Java (tsdb-client): automatically apply ±0.05 to future sensors/temp/* series on volume 0
// (pass LossyRule.ALL_VOLUMES for every volume; pass LossyRule.FLAG_EXISTING to include existing series)
long ruleId = client.lossyRuleAdd(
        0, LossyRule.SEL_PREFIX, "sensors/temp/", LossyConfig.bound(0.05), 0);

// List active rules and drop a rule by id
for (LossyRule r : client.lossyRuleList(0)) {
    System.out.printf("rule %d vol=%d %s existing=%s%n",
            r.id(), r.volume(), r.selector(), r.existing());
}
client.lossyRuleDrop(0, ruleId);
```

## Offline requantization

```sh
# Stop tsdbd first — requantize runs offline with an exclusive writer lock.
# 1. Always preview first with --dry-run (checks bytes saved and the >10% range safety guard)
tsdb /data/sensors requantize --all --dry-run

# 2. Shrink all float series that already have an active lossy setting (lossless series are untouched)
tsdb /data/sensors requantize --all

# Or shrink one specific series using an explicit setting (add --force to override the >10% guard)
tsdb /data/sensors requantize pump1.temp --spec bound:0.05 --dry-run
tsdb /data/sensors requantize pump1.temp --spec bound:0.05
```

```c
/* C (embedded libtsdb): stop tsdbd first, then preview with TSDB_REQUANT_DRY_RUN */
tsdb_requant_stats st = {0};
int rc = tsdb_requantize("/data/sensors", NULL, NULL,
                         TSDB_REQUANT_ALL | TSDB_REQUANT_DRY_RUN, NULL, NULL, &st);
if (rc == 0) {
    printf("would rewrite %" PRIu64 " series (%" PRIu64 " -> %" PRIu64 " bytes)\n",
           st.series_rewritten, st.bytes_before, st.bytes_after);
}

/* Apply offline using each series' active lossy setting (lossless series stay untouched) */
rc = tsdb_requantize("/data/sensors", NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st);
```

## Client-side filters

```sh
# Declare store-on-change (deadband:0 with a 60 s heartbeat) on a new float series
# (tsdbd never drops rows itself — clients filter before sending and declare the mode)
tsdb /data/sensors create valve.pos --type float64 --lossy deadband:0:60s

# Or declare ±0.5 deadband or ±0.2 swinging door (on create, lossy, or lossy rule add)
tsdb /data/sensors create pump1.temp --type float64 --lossy deadband:0.5:5m
tsdb /data/sensors create boiler.temp --type float64 --lossy swingdoor:0.2:5m

# Queries on filtered series automatically warn on stderr — use TWA for unbiased means
tsdb /data/sensors query pump1.temp now-1h now twa 5m
tsdb /data/sensors query boiler.temp now-1h now twa 5m --linear
```

```c
/* C (libtsdbclient + tsdb_filter.h + tsdb_spool.h):
 * filter redundant rows on the client and declare the filter on the server */
tsdb_filter_cfg fcfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .max_gap_ms = 60000};
tsdb_filter f;
tsdb_filter_init(&f, &fcfg);

tsdb_sid temp = 0;
tsdbc_series_create_filtered(c, "pump1.temp", TSDB_FLOAT64, NULL, 0, &fcfg, &temp);

tsdb_values vals = {.type = TSDB_FLOAT64, .values = v};
tsdbc_insert_series_filtered(c, temp, &f, ts, &vals, n, false); /* rolls back f on error */

/* Or attach directly to an offline store-and-forward spool */
tsdbc_spool_set_filter(spool, "pump1.temp", &fcfg);

/* Print a plain warning when query stats span a filtered series */
char warn[256];
if (tsdb_filter_query_warning(&st, warn, sizeof warn))
    fprintf(stderr, "%s\n", warn);
```

```rust
// Rust (intellistream-tsdb-client): filter before sending and declare on the server
// (also: FilterConfig::store_on_change(60_000)?, FilterConfig::swing_door(0.2, 300_000)?)
let cfg = FilterConfig::deadband(0.5, 60_000)?;
let mut filter = SeriesFilter::new(cfg);

let temp = client.create_series_filtered("pump1.temp", ValueType::Float64, None, 0, &cfg)?;
client.insert_series_filtered(temp, &mut filter, &ts, &values[..], false)?;

// Or attach to an offline store-and-forward spool (None clears & flushes pending point)
spool.set_filter("pump1.temp", Some(cfg))?;

// Warn when query stats cover a filtered series (advises TWA)
if let Some(w) = stats.lossy_warning() {
    eprintln!("{w}");
}
```

```python
# Python (intellistream-tsdb-client): filter before sending and declare on the server
# (also: SeriesFilter.store_on_change(60_000), SeriesFilter.swing_door(0.2, 300_000))
from tsdb_client import LossyConfig, SeriesFilter

cfg = LossyConfig.deadband(0.5, max_gap_ms=60_000)
flt = SeriesFilter.deadband(0.5, max_gap_ms=60_000)

temp = client.create_series_filtered("pump1.temp", "float64", cfg)
client.insert_series_filtered(temp, flt, ts, values, flush=False)

# Or attach to an offline store-and-forward spool
spool.set_filter("pump1.temp", cfg)

# Warn when query stats cover a filtered series (advises TWA)
if (w := stats.lossy_warning()):
    print(w)
```

```java
// Java (tsdb-client / tsdb-client-native): filter before sending and declare on the server
// (also: SeriesFilter.storeOnChange(60_000L), SeriesFilter.swingDoor(0.2, 300_000L))
LossyConfig cfg = LossyConfig.deadband(0.5, 60_000L);
SeriesFilter filter = SeriesFilter.deadband(0.5, 60_000L);

long temp = client.createSeriesFiltered("pump1.temp", ValueType.FLOAT64, null, 0, cfg);
client.insertSeriesFiltered(temp, filter, ts, Column.ofDoubles(values), false);

// Or attach to an offline store-and-forward spool
spool.setFilter("pump1.temp", cfg);

// Warn when query stats cover a filtered series (advises TWA)
String w = stats.lossyWarning();
if (w != null) System.err.println(w);
```

```json
{
  "filterMode": "swingdoor",
  "filterBand": 0.2,
  "filterMaxGapMs": 300000
}
```

## Age-based downsampling

```sh
# Summarize pump1.temp readings older than 30 days into 1-hour summary granules
# (default series stay 100% lossless with no downsampling; works online with --server)
tsdb /data/sensors summarize set pump1.temp --after 30d --interval 1h
tsdb /data/sensors summarize get pump1.temp

# Apply the same policy automatically to future (and existing) sensors/temp/ series
tsdb /data/sensors summarize rule add --prefix sensors/temp/ --after 30d --interval 1h --volume 0 --existing
tsdb /data/sensors summarize rule list
tsdb /data/sensors summarize rule drop 1 --volume 0

# Aligned buckets (1h, 1d) combine summaries directly; finer/unaligned buckets (e.g. 15m)
# are refused unless you opt in with --approximate (counts each summary interval whole)
tsdb /data/sensors query pump1.temp now-60d now avg 1h
tsdb /data/sensors query pump1.temp now-60d now avg 15m --approximate
```

```c
/* C (libtsdbclient): summarize readings older than 30 days into 1-hour summary granules
 * (minimum horizon is TSDB_SUMMARY_MIN_HORIZON_MS = 3 days; interval 1m..1d must divide
 * 1 day UTC and the volume's partition_ms). Unconfigured series stay 100% lossless. */
tsdb_summary_policy pol = {
    .summarize_after_ms = TSDB_DAYS(30),
    .interval_ms = TSDB_HOURS(1),
};
tsdbc_series_set_summary(c, temp, &pol);

/* Add a rule for future (and existing) sensors/temp/ series on volume 0
 * (use TSDB_LOSSY_RULE_ALL_VOLUMES to apply to every volume) */
uint64_t rule_id = 0;
tsdbc_summary_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "sensors/temp/",
                       &pol, TSDB_LOSSY_RULE_EXISTING, &rule_id);

/* Finer/unaligned queries over summarized ranges are refused unless TSDB_QOPT_APPROXIMATE is set */
tsdb_query_opts opts = {.order = TSDB_ASC, .limit = 0, .flags = TSDB_QOPT_APPROXIMATE};
tsdb_bucket *buckets = NULL;
size_t nb = 0;
tsdbc_query_agg_ex(c, temp, start, end, TSDB_MINUTES(15), &opts, &buckets, &nb);
free(buckets);
```

```rust
// Rust (intellistream-tsdb-client): summarize readings older than 30 days into 1-hour summaries
let pol = SummaryPolicy::new(30 * 86_400_000, 3_600_000);
client.series_set_summary(temp, &pol)?;

// Add a rule for future (and existing) sensors/temp/ series on volume 0
// (pass LOSSY_RULE_ALL_VOLUMES for every volume)
let sel = LossySelector::Prefix("sensors/temp/".into());
let rule_id = client.summary_rule_add(0, &sel, &pol, LOSSY_RULE_EXISTING)?;

// Opt in to approximate whole-interval answers when querying finer/unaligned buckets
let opts = QueryOpts::asc().approximate(true);
let buckets = client.query_agg_ex(temp, start..end, 900_000, opts)?;
let _ = (rule_id, buckets);
```

```python
# Python (intellistream-tsdb-client): summarize readings older than 30 days into 1-hour summaries
from tsdb_client import SummaryPolicy

pol = SummaryPolicy(summarize_after_ms=30 * 86_400_000, interval_ms=3_600_000)
client.series_set_summary(temp, pol)

# Add a rule for future (and existing) sensors/temp/ series on volume 0
# (omit volume= to target all volumes)
rule_id = client.summary_rule_add("prefix:sensors/temp/", pol, volume=0, existing=True)

# Opt in to approximate whole-interval answers for finer/unaligned buckets
buckets = client.query_agg(temp, start, end, 900_000, approximate=True)
```

```java
// Java (tsdb-client): summarize readings older than 30 days into 1-hour summary granules
SummaryPolicy pol = new SummaryPolicy(30L * 86_400_000L, 3_600_000L);
client.seriesSetSummary(temp, pol);

// Add a rule for future (and existing) sensors/temp/ series on volume 0
// (pass SummaryRule.ALL_VOLUMES for every volume)
long ruleId = client.summaryRuleAdd(
        0, SummaryRule.SEL_PREFIX, "sensors/temp/", pol, SummaryRule.FLAG_EXISTING);

// Opt in to approximate whole-interval answers for finer/unaligned buckets
List<Bucket> buckets = client.queryAgg(
        temp, start, end, 900_000L, QueryOptions.defaults().allowApproximate());
```

## Upgrading from 0.14.0 to 1.0.0

```sh
# Single-node (disk format stays 13; opens 0.14.0 directories directly; protocol floor is 19):
# 1. Stop tsdbd (and any read-only followers), install 1.0.0
# 2. Start the 1.0.0 tsdbd on /data/sensors and upgrade clients to 1.0.0 (protocol 19)
# 3. Restart any read-only followers on 1.0.0
tsdbd --dir /data/sensors
```

```sh
# Cluster maintenance window (rolling upgrades across 13 15 15 -> 13 15 16 are refused):
# 1. Take an online backup while serving with 0.14.0
tsdb-0.14 cluster backup 192.0.2.11:7071 --to /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret

# 2. Stop every writer, take the final backup, and verify it
#    (rows acknowledged after this final backup's position P are not carried over)
tsdb-0.14 cluster backup 192.0.2.11:7071 --to /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret
tsdb-0.14 cluster backup verify /mnt/backup/tsdb

# 3. Stop all tsdbd nodes, then export the final backup using 0.14.0's tsdb
tsdb-0.14 cluster backup export /mnt/backup/tsdb --id FINAL_BACKUP_ID -o cluster-014.tsdbdump

# 4. Install 1.0.0, start tsdbd on new empty directories, initialize the cluster/volumes/logins
#    (tsdb cluster init, node add, volume add, user add, grant), then import and finish:
tsdb import --server 192.0.2.11:7070 --login admin --password-file /etc/tsdb/admin.pw \
    cluster-014.tsdbdump --volume sensors=sensors
tsdb cluster upgrade finish 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
```

## Upgrading from 0.13.0 to 0.14.0

```sh
# Single-node (disk format stays 13; opens 0.13.0 directories directly):
# 1. Stop tsdbd (and any read-only followers), install 0.14.0
# 2. Start the 0.14.0 tsdbd on /data/sensors
#    (if the change feed was enabled on 0.13.0, META is upgraded from requires=feed to
#    requires=feed,feedlog and existing feed cursors receive FEED_RESET once)
# 3. Restart any read-only followers on 0.14.0
tsdbd --dir /data/sensors
```

```sh
# Cluster maintenance window (rolling upgrades across 13 14 14 -> 13 15 15 are refused):
# 1. Take an online backup while serving with 0.13.0
tsdb-0.13 cluster backup 192.0.2.11:7071 --to /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret

# 2. Stop every writer, take the final backup, and verify it
#    (rows acknowledged after this final backup's position P are not carried over)
tsdb-0.13 cluster backup 192.0.2.11:7071 --to /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret
tsdb-0.13 cluster backup verify /mnt/backup/tsdb

# 3. Stop all tsdbd nodes, then export the final backup using 0.13.0's tsdb
tsdb-0.13 cluster backup export /mnt/backup/tsdb --id FINAL_BACKUP_ID -o cluster-013.tsdbdump

# 4. Install 0.14.0, start tsdbd on new empty directories, initialize the cluster/volumes/logins
#    (tsdb cluster init, node add, volume add, user add, grant), then import and finish:
tsdb import --server 192.0.2.11:7070 --login admin --password-file /etc/tsdb/admin.pw \
    cluster-013.tsdbdump --volume sensors=sensors
tsdb cluster upgrade finish 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
```

## Upgrading from 0.12.x to 0.13.0

```sh
# Single-node (0.12.x disk format 11 -> 0.13.0 disk format 13, compat triple 13 14 14):
# 1. With the 0.12.x binary, export the database (also works while tsdbd runs)
tsdb-0.12 /data/sensors export -o sensors-012.tsdbdump

# 2. Stop tsdbd, install 0.13.0, and import into a new directory
tsdb /data/sensors-013 import sensors-012.tsdbdump

# 3. Point tsdbd at /data/sensors-013, verify your queries, then retire /data/sensors
```

```sh
# Cluster maintenance window (rolling upgrades across 11 14 13 -> 13 14 14 are refused):
# 1. Take an online backup while serving with 0.12.x
tsdb-0.12 cluster backup 192.0.2.11:7071 --to /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret

# 2. Stop every writer, take the final backup, and verify it
#    (rows acknowledged after this final backup's position P are not carried over)
tsdb-0.12 cluster backup 192.0.2.11:7071 --to /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret
tsdb-0.12 cluster backup verify /mnt/backup/tsdb

# 3. Stop all tsdbd nodes, then export the final backup using 0.12.x's tsdb
tsdb-0.12 cluster backup export /mnt/backup/tsdb --id FINAL_BACKUP_ID -o cluster-012.tsdbdump

# 4. Install 0.13.0, start tsdbd on new empty directories, initialize the cluster/volumes/logins
#    (tsdb cluster init, node add, volume add, user add, grant), then import and finish:
tsdb import --server 192.0.2.11:7070 --login admin --password-file /etc/tsdb/admin.pw \
    cluster-012.tsdbdump --volume sensors=sensors
tsdb cluster upgrade finish 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
```

## Running the test suites

```sh
# Unit, integration, server, cluster, and corpus-replay tests (io_uring and epoll)
make test

# Multi-language clients (C, Rust, Python, Java), SQL/MCP, end-to-end integration, RDMA, and Pulsar faults
make test-clients integration-tests
make test-rdma
make test-pulsar-faults

# Fault injection: single-node/tier Jepsen, cluster Jepsen, and their selftests
make jepsen
make jepsen-cluster
make jepsen-selftest jepsen-cluster-selftest

# Deterministic simulators and mutation testing
make meta-soak place-soak
make move-mutants place-mutants lossy-mutants

# Kernel block-layer (dm-log-writes / dm-flakey) and KVM hard power-cut suites
make crash-tools
sudo make test-crash-block
make test-crash-vm

# On-disk format fuzzers and wire-frame fuzzer (build-fuzz/ and build-fuzz-frames/, under ASan + UBSan)
make fuzz FUZZ_SECONDS=600
make fuzz-frames FUZZ_SECONDS=600

# Sanitizers: make asan rebuilds build/ with ASan + UBSan (run `make clean && make` before
# returning to non-ASan targets); make tsan builds into its own build-tsan/ directory
make asan
make clean && make
make tsan
```

## CDC enable and durable slots

```sh
# 1. Stop tsdbd, turn on the change feed with retention/byte/free-space caps, and inspect
tsdb /data/sensors feed enable --retention 24h --max-bytes 64G --min-free-pct 10
tsdb /data/sensors feed info

# 2a. Least-privilege reader (subscribes and advances slots pre-created by an operator)
tsdb /data/sensors user add cdc-reader --password-file /etc/tsdb/cdc-reader.pw
tsdb /data/sensors user grant cdc-reader read prefix:plant1/
tsdb /data/sensors feed slot add plant1/cdc --owner cdc-reader --max-age 24h --max-bytes 32G

# 2b. Optional tenant admin for consumers that create or reset slots under prefix plant1/
#     (such as TsdbSource with createSlot=true / onGone=resync or self-managed bridges)
tsdb /data/sensors user add plant1/cdc-admin --password-file /etc/tsdb/cdc-admin.pw
tsdb /data/sensors user grant plant1/cdc-admin admin prefix:plant1/

tsdb /data/sensors feed slot list

# 3. Start tsdbd (feed streams and slot advances run over Protocol 19)
tsdbd --dir /data/sensors --port 7070
```

## CDC durable slot streaming

```python
# Python (intellistream-tsdb-client): stream pre-created slot "plant1/cdc" and advance on a second connection
import tsdb_client

# Use a second connection to advance the slot while the stream connection blocks in feed()
# (Creating/resetting slots online via ack.feed_slot_create() requires a superuser or prefix admin.)
with (
    tsdb_client.Client("127.0.0.1", port=7070, user="cdc-reader", password_file="/etc/tsdb/cdc-reader.pw") as stream,
    tsdb_client.Client("127.0.0.1", port=7070, user="cdc-reader", password_file="/etc/tsdb/cdc-reader.pw") as ack,
):
    def on_event(ev):
        if ev.kind == "rows":
            unique_ts = bool(ev.series_flags & tsdb_client.SERIES_UNIQUE_TS)
            print(ev.name, len(ev.ts), "rows", f"unique_ts={unique_ts}")
            # ... write to downstream system here ...
        elif ev.kind == "delete":
            print(ev.name, "delete", ev.start, ev.end)
        elif ev.kind == "end":
            print("volume", ev.cursor.volume, "ended:", ev.status)
            return True
        ack.feed_advance("plant1/cdc", [ev.cursor])
        return True

    stream.feed(on_event, select=["prefix:plant1/"], slot="plant1/cdc")
```

```rust
// Rust (intellistream-tsdb-client): stream pre-created slot "plant1/cdc" and advance on a second connection
use std::ops::ControlFlow;
use tsdb_client::{Client, ConnectOptions, FeedChange, FeedOpts, Selector};

let opts = ConnectOptions::new()
    .user("cdc-reader")
    .password_file("/etc/tsdb/cdc-reader.pw");
let mut stream = Client::connect_opts("127.0.0.1:7070", &opts)?;
let mut ack = Client::connect_opts("127.0.0.1:7070", &opts)?;

// Creating/resetting slots online via ack.feed_slot_create(&spec, FEED_SLOT_ALL_VOLUMES)
// requires a superuser or an admin on the slot's prefix (e.g. admin prefix:plant1/).
let sel = [Selector::Prefix("plant1/".into())];
let fopts = FeedOpts { selectors: Some(&sel), ..Default::default() };
let mut adv_err = Ok(());
stream.feed_slot("plant1/cdc", &fopts, |ev| {
    match ev.change {
        FeedChange::Rows { ts, values, .. } => {
            println!("{} {} rows (type={:?})", ev.name, ts.len(), values.value_type());
        }
        FeedChange::Delete { start, end, .. } => println!("{} delete [{start}, {end})", ev.name),
        FeedChange::End(status) => {
            eprintln!("volume {} ended: {status:?}", ev.cursor.volume);
            return ControlFlow::Continue(());
        }
        _ => {}
    }
    if let Err(e) = ack.feed_advance("plant1/cdc", &[ev.cursor], 0) {
        adv_err = Err(e);
        return ControlFlow::Break(());
    }
    ControlFlow::Continue(())
})?;
adv_err?;
```

```java
// Java (tsdb-client): stream pre-created slot "plant1/cdc" and advance after downstream commit
ConnectOptions login = ConnectOptions.defaults()
        .user("cdc-reader")
        .passwordFile(Path.of("/etc/tsdb/cdc-reader.pw"));
try (TsdbClient stream = TsdbClient.connect("127.0.0.1", 7070, login);
     TsdbClient ack = TsdbClient.connect("127.0.0.1", 7070, login)) {
    // Creating/resetting slots online via ack.feedSlotCreate(...) requires a superuser or prefix admin.
    FeedOptions fopts = FeedOptions.defaults().select(Selector.prefix("plant1/"));
    stream.feedSlot("plant1/cdc", fopts, ev -> {
        if (ev.kind() == FeedEvent.Kind.ROWS) {
            System.out.printf("%s %d rows (unique=%b)%n",
                    ev.name(), ev.timestamps().length, ev.uniqueTimestamps());
        } else if (ev.kind() == FeedEvent.Kind.DELETE) {
            System.out.printf("%s delete [%d, %d)%n", ev.name(), ev.start(), ev.end());
        } else if (ev.kind() == FeedEvent.Kind.END) {
            return true;
        }
        ack.feedAdvance("plant1/cdc", List.of(ev.cursor()), 0);
        return true;
    });
}
```

```c
/* C (libtsdbclient): stream pre-created slot "plant1/cdc" on `stream` and advance on `ack` */
typedef struct { tsdbc *ack; const char *slot; } cdc_ctx;

static int on_event(void *arg, const tsdb_feed_event *ev) {
    cdc_ctx *ctx = arg;
    if (ev->kind == TSDB_FEED_ROWS)
        printf("%s %zu rows\n", ev->name, ev->n);
    else if (ev->kind == TSDB_FEED_DELETE)
        printf("%s delete [%" PRId64 ", %" PRId64 ")\n", ev->name, ev->start, ev->end);
    else if (ev->kind == TSDB_FEED_END)
        return 0;
    tsdb_feed_cursor cur = {ev->feed_id, ev->event, ev->check, ev->volume};
    if (tsdbc_feed_advance(ctx->ack, ctx->slot, &cur, 1, 0) != 0)
        return 1; /* stop on advance error */
    return 0; /* non-zero stops the feed */
}

/* Creating/resetting slots online via tsdbc_feed_slot_create(...) requires a superuser or prefix admin. */
tsdb_feed_selector sel = {TSDB_FEED_SEL_PREFIX, "plant1/"};
tsdb_feed_opts fopts = {.selectors = &sel, .nselectors = 1};
cdc_ctx ctx = {.ack = ack, .slot = "plant1/cdc"};
tsdbc_feed_slot(stream, "plant1/cdc", &fopts, on_event, &ctx);
```

## CDC with Apache Pulsar (TsdbSource and mirror TsdbSink)

```sh
# 1. Build the Pulsar connector NAR (registers both TsdbSource and TsdbSink)
(cd client/java && mvn -q install -DskipTests)
(cd connectors/pulsar && mvn -q package)   # target/tsdb-pulsar-sink-1.0.0.nar

# 2. Create scalable Pulsar 5 topics for the change stream and mirror DLQ
bin/pulsar-admin scalable-topics create -s 4 public/default/tsdb-changes
bin/pulsar-admin scalable-topics create public/default/tsdb-mirror-dlq

# 3. Stream changes out of primary tsdbd A into Pulsar (Avro Event.avsc + durable slot)
#    plant1/cdc-admin holds `admin prefix:plant1/` so createSlot=true and onGone=resync are authorized
bin/pulsar-admin sources create --archive connectors/pulsar/target/tsdb-pulsar-sink-1.0.0.nar \
    --tenant public --namespace default --name tsdb-cdc-src \
    --destination-topic-name topic://public/default/tsdb-changes \
    --source-config '{
      "hosts": "tsdb-a1:7070,tsdb-a2:7070,tsdb-a3:7070",
      "user": "plant1/cdc-admin",
      "passwordFile": "/etc/pulsar/cdc-admin.pw",
      "topic": "topic://public/default/tsdb-changes",
      "slot": "plant1/pulsar-mirror",
      "createSlot": true,
      "replicaOk": true,
      "seriesPrefixes": ["plant1/"],
      "format": "avro",
      "onGone": "resync"
    }'

# 4. Mirror into standby tsdbd B (applies rows, deletes, atomic replaces, and retention)
bin/pulsar-admin sinks create --archive connectors/pulsar/target/tsdb-pulsar-sink-1.0.0.nar \
    --tenant public --namespace default --name tsdb-cdc-mirror \
    --inputs topic://public/default/tsdb-changes --subs-name tsdb-mirror --retain-key-ordering \
    --sink-config '{
      "hosts": "tsdb-b1:7070,tsdb-b2:7070,tsdb-b3:7070",
      "connections": 4,
      "user": "mirror-writer",
      "passwordFile": "/etc/pulsar/mirror-writer.pw",
      "deadLetterTopic": "topic://public/default/tsdb-mirror-dlq"
    }'
```

## Debezium into tsdb via Apache Pulsar

```toml
# Debezium Server (conf/application.properties): capture PostgreSQL public.sensor_readings
# and publish unwrapped JSON records keyed by tag_name into Apache Pulsar for TsdbSink
debezium.sink.type = pulsar
debezium.sink.pulsar.client.serviceUrl = pulsar://127.0.0.1:6650

debezium.source.connector.class = io.debezium.connector.postgresql.PostgresConnector
debezium.source.plugin.name = pgoutput
debezium.source.topic.prefix = historian
debezium.source.database.hostname = 192.0.2.20
debezium.source.database.port = 5432
debezium.source.database.user = debezium
debezium.source.database.password = ${PG_DEBEZIUM_PASSWORD}
debezium.source.database.dbname = scada
debezium.source.table.include.list = public.sensor_readings
debezium.source.offset.storage.file.filename = /var/lib/debezium/offsets.dat

# 1. Unwrap Debezium envelopes into flat rows (tag_name, recorded_at_ms, reading_value, value_type)
# 2. Re-key composite PKs like (tag_name, recorded_at_ms) to tag_name so Pulsar key-ordered delivery
#    keeps every update of one series in order across TsdbSink connections
debezium.transforms = unwrap,keyFromTag,extractKey
debezium.transforms.unwrap.type = io.debezium.transforms.ExtractNewRecordState
debezium.transforms.unwrap.drop.tombstones = true
debezium.transforms.unwrap.delete.handling.mode = drop
debezium.transforms.keyFromTag.type = org.apache.kafka.connect.transforms.ValueToKey
debezium.transforms.keyFromTag.fields = tag_name
debezium.transforms.extractKey.type = org.apache.kafka.connect.transforms.ExtractField$Key
debezium.transforms.extractKey.field = tag_name

debezium.format.key = json
debezium.format.key.schemas.enable = false
debezium.format.value = json
debezium.format.value.schemas.enable = false
```

```sh
# Point TsdbSink at Debezium's Pulsar topic and map the PostgreSQL column names directly
bin/pulsar-admin sinks create --archive connectors/pulsar/target/tsdb-pulsar-sink-1.0.0.nar \
    --tenant public --namespace default --name debezium-pg-to-tsdb \
    --inputs persistent://public/default/historian.public.sensor_readings \
    --subs-name tsdb-pg-cdc --retain-key-ordering \
    --sink-config '{
      "hosts": "192.0.2.11:7070,192.0.2.12:7070,192.0.2.13:7070",
      "connections": 4,
      "user": "pg-ingest",
      "passwordFile": "/etc/pulsar/pg-ingest.pw",
      "seriesField": "tag_name",
      "timestampField": "recorded_at_ms",
      "valueField": "reading_value",
      "typeField": "value_type",
      "defaultType": "float64",
      "deadLetterTopic": "persistent://public/default/historian-dlq"
    }'
```

## tsdb Change Feed to Kafka in Debezium envelope format

```python
# Python: bridge a durable tsdb Change Feed slot into Apache Kafka using Debezium-shaped envelopes
import json
import math
from confluent_kafka import Producer
import tsdb_client

producer = Producer({"bootstrap.servers": "192.0.2.30:9092", "enable.idempotence": True})
topic = "tsdb.plant1.readings"
slot_name = "plant1/kafka-bridge"  # plant1/cdc-admin holds `admin prefix:plant1/`

with (
    tsdb_client.Client("127.0.0.1", port=7070, user="plant1/cdc-admin", password_file="/etc/tsdb/cdc-admin.pw") as stream,
    tsdb_client.Client("127.0.0.1", port=7070, user="plant1/cdc-admin", password_file="/etc/tsdb/cdc-admin.pw") as ack,
):
    # Idempotent when slot already exists with matching spec
    ack.feed_slot_create(slot_name, max_age_s=86_400, max_bytes=32 << 30)

    def on_event(ev):
        if ev.kind == "end":
            return True
        src = {
            "connector": "tsdb",
            "volume": ev.cursor.volume,
            "feed_id": ev.cursor.feed_id,
            "event": ev.cursor.event,
            "ts_ms": ev.commit_ms,
        }
        if ev.kind == "rows":
            # Note: state series emit integer dictionary codes (resolve labels via ack.state_name if needed)
            for t, v in zip(ev.ts, ev.values):
                if isinstance(v, float) and not math.isfinite(v):
                    v = None
                env = {
                    "payload": {
                        "before": None,
                        "after": {"series": ev.name, "ts": int(t), "value": v},
                        "source": src,
                        "op": "c",
                        "ts_ms": ev.commit_ms,
                    }
                }
                payload = json.dumps(env, allow_nan=False).encode("utf-8")
                producer.produce(topic, key=ev.name.encode("utf-8"), value=payload)
        elif ev.kind == "delete":
            env = {
                "payload": {
                    "before": {"series": ev.name, "start": ev.start, "end": ev.end},
                    "after": None,
                    "source": src,
                    "op": "d",
                    "ts_ms": ev.commit_ms,
                }
            }
            payload = json.dumps(env, allow_nan=False).encode("utf-8")
            producer.produce(topic, key=ev.name.encode("utf-8"), value=payload)

        # Flush Kafka acks before advancing the durable tsdb slot (at-least-once, zero loss)
        producer.flush()
        ack.feed_advance(slot_name, [ev.cursor])
        return True

    stream.feed(on_event, select=["prefix:plant1/"], slot=slot_name, numpy=False)
```

```java
// Java: publish durable tsdb Change Feed events to Kafka as Debezium-shaped JSON envelopes
String slotName = "plant1/kafka-bridge"; // plant1/cdc-admin holds `admin prefix:plant1/`
ConnectOptions login = ConnectOptions.defaults()
        .user("plant1/cdc-admin")
        .passwordFile(Path.of("/etc/tsdb/cdc-admin.pw"));
try (TsdbClient stream = TsdbClient.connect("127.0.0.1", 7070, login);
     TsdbClient ack = TsdbClient.connect("127.0.0.1", 7070, login);
     KafkaProducer<String, String> producer = new KafkaProducer<>(kafkaProps)) {

    // Idempotent when slot already exists with matching spec
    ack.feedSlotCreate(new FeedSlotSpec(slotName, null, null, 86_400L, 32L << 30),
            FeedSlotSpec.ALL_VOLUMES);

    FeedOptions opts = FeedOptions.defaults().select(Selector.prefix("plant1/"));
    stream.feedSlot(slotName, opts, ev -> {
        if (ev.kind() == FeedEvent.Kind.END) {
            return true;
        }
        String qSeries = jsonString(ev.name()); // escapes quotes, backslashes, and control chars
        String src = String.format(
                "{\"connector\":\"tsdb\",\"volume\":%d,\"feed_id\":%d,\"event\":%d,\"ts_ms\":%d}",
                ev.cursor().volume(), ev.cursor().feedId(), ev.cursor().event(), ev.commitMs());
        if (ev.kind() == FeedEvent.Kind.ROWS) {
            long[] ts = ev.timestamps();
            Column col = ev.values();
            for (int i = 0; i < ts.length; i++) {
                String val = jsonValue(col, i); // handles all ValueTypes and maps non-finite floats to null
                String json = String.format(
                        "{\"payload\":{\"before\":null,\"after\":{\"series\":%s,\"ts\":%d,\"value\":%s},"
                        + "\"source\":%s,\"op\":\"c\",\"ts_ms\":%d}}",
                        qSeries, ts[i], val, src, ev.commitMs());
                producer.send(new ProducerRecord<>("tsdb.plant1.readings", ev.name(), json));
            }
        } else if (ev.kind() == FeedEvent.Kind.DELETE) {
            String json = String.format(
                    "{\"payload\":{\"before\":{\"series\":%s,\"start\":%d,\"end\":%d},"
                    + "\"after\":null,\"source\":%s,\"op\":\"d\",\"ts_ms\":%d}}",
                    qSeries, ev.start(), ev.end(), src, ev.commitMs());
            producer.send(new ProducerRecord<>("tsdb.plant1.readings", ev.name(), json));
        }
        // Flush broker acks before advancing the durable tsdb slot
        producer.flush();
        ack.feedAdvance(slotName, List.of(ev.cursor()), 0);
        return true;
    });
}

// Helper for typed Column -> JSON literal (state series emit integer dictionary codes)
static String jsonValue(Column col, int i) {
    if (col.isNull(i)) return "null";
    return switch (col.type()) {
        case FLOAT32, FLOAT64 -> {
            double d = col.getDouble(i);
            yield Double.isFinite(d) ? Double.toString(d) : "null";
        }
        case INT64 -> Long.toString(col.longs()[i]);
        case COUNTER -> Long.toString(col.counters()[i]);
        case BOOL -> Boolean.toString(col.bools()[i]);
        case STATE -> Integer.toString(col.states()[i]);
    };
}

static String jsonString(String s) {
    StringBuilder sb = new StringBuilder(s.length() + 2).append('"');
    for (int i = 0; i < s.length(); i++) {
        char ch = s.charAt(i);
        if (ch == '"' || ch == '\\') sb.append('\\').append(ch);
        else if (ch < 0x20) sb.append(String.format("\\u%04x", (int) ch));
        else sb.append(ch);
    }
    return sb.append('"').toString();
}
```

## CDC recovery and resync

```sh
# After restoring a database backup from disk, mint a fresh feed_id before starting tsdbd
# so downstream consumers receive FEED_RESET instead of reading mismatched event numbers
tsdb /data/sensors feed new-id

# Reset a fallen-behind slot into RESYNCING state after FEED_GONE / cap invalidation
tsdb /data/sensors feed slot reset plant1/cdc

# Monitor per-volume feed lag, retained WAL bytes, and slot states via CLI and Prometheus
tsdb /data/sensors feed info
tsdb /data/sensors feed slot list
curl -s http://127.0.0.1:9170/metrics | grep '^tsdb_feed_'
```

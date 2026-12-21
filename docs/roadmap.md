# Roadmap

What tsdb still needs, decided on 2026-10-24. Before 1.0 the on-disk
format and the wire protocol may still change, so features that touch them are
cheapest now.

tsdb stores and queries time series. The industrial context around them (assets
and their hierarchy, units and other metadata, events, data quality, live
subscriptions) belongs to the IntelliStream DataHub platform, which uses a time
series store underneath; tsdb does not duplicate it.

## Done

- 0.13.0 (2026-12-21, CHANGELOG.md): opt-in per-series error-bounded lossy compression (disk format `13`, wire protocol
  `17`, floor `16`, compat triple `13 14 14`, C ABI `9`), keeping default series 100% lossless: Phase 1/2
  `BLK_QUANT_STEP` codec, `QUANT_STEP10`/`QUANT_STEP2`/`QUANT_MANTISSA`/`QUANT_BOUND` quantizers, `LOSSY` catalog and
  WAL replication, rule-based lossy defaults (`lossy rule add|drop|list`), offline crash-safe `tsdb DIR requantize`,
  Jepsen lossy workloads and mutants; Phase E declared client-side store-on-change, deadband, and swinging-door filters
  (`max_gap_ms`) across C, Rust, Python, Java, and the Pulsar sink; Phase D age-based downsampling via `GT_SUMMARY`
  summary granules (`summarize set|get|rule`, `TSDB_QOPT_APPROXIMATE` / `--approximate`, `TSDB_ERR_SUMMARIZED` horizon
  guards, non-optional `REC_SUMMARY` export/import, Protocol 17 ops 64–68). Also: per-partition non-EC part-count cap
  (`TSDB_WHY_TOO_MANY_PARTS`), format-8 part-header reader and `tsdb DIR upgrade` removed, retention clock failover
  (F4) / backup-restore (F5) / read-only exact floor + `CLOCK` persistence, `SIGBUS` read-error guards, thread FP
  rounding-mode isolation, snapshot install & `CL_HEALTH_RECOVERING` follow-ups, `STRIPE_WHOLE` holdback, cluster users
  `users_enforced_applied()`, 56G FDR RDMA transport optimizations, and client spool fsync checks / fail-stop.
- 0.11.0 (2026-12-10, CHANGELOG.md): statistics over the wire (protocol 15: `STATS_SERIES`, `STATS_TENANTS`,
  `tsdbd --tenants`, `tsdb stats ... --server`, in all four clients and the embedded bindings; docs/design-stats.md step 5),
  replicated cluster volumes with data replication, failover, leadership transfers, copy moves, and snapshot rebuilds
  (R1–R4, docs/design-cluster.md), erasure-coded cluster volumes (`--redundancy ec=K+M`, `tsdb disk init`,
  `tsdbd --disk PATH[:CLASS]`, settled-part EC, online redundancy conversion, raw block devices & HM-SMR/ZNS zoned
  drives, single-server local tiering, R5–R15, docs/design-cluster-data.md), composable multi-role cluster nodes
  (`compute`, `storage`, `coordinator`), built-in `--metrics-ui` monitoring dashboard with interactive SVG topology &
  per-disk `iostat` telemetry (`tsdb cluster iostat`), dedicated `create` & `retention` RBAC roles with all-series and
  batch-list retention, peer and client RDMA verbs transport (`server/plrdma.c`, `client/tsdb_rdma.c`, `dlopen` of
  libibverbs, `--peer-rdma`, `--client-rdma`, docs/design-rdma.md), Java 22+ FFM native RDMA client
  (`client/java-native`) and Java/C/EC transport optimizations, client-port TLS 1.2/1.3, mTLS, SNI &
  `SCRAM-SHA-256-PLUS` (`server/tls.c`, Rust/Python/Java clients), opt-in compressed offline write spool across all
  four clients, cluster-aware `ClusterClient` routing & auto-reconnect (Rust/Python/Java), embeddable `libtsdbd_core.a`
  extension hooks (`server/tsdbd_hooks.h`), rolling upgrades (`compat 10 14 12`), physical incremental backups &
  disaster-recovery restore, 30 cluster alert rules & 14 live runbooks (P1–P6, docs/cluster-operations.md), and
  `zpool`-style cluster/disk CLI + EC cluster tutorial (docs/cluster-ec-tutorial.md).
- 0.10.1 (2026-11-17, CHANGELOG.md): patch release fixing refused-write recovery, flusher backpressure, dropped-user
  connection handling, and C client `UNAVAILABLE` handling in raw/values queries.
- 0.10.0 (2026-11-08), a minor release that changes the disk format (9: a log number in every WAL record, a 48-byte
  part header, an `FNO` file per volume, `META requires=`; `tsdb DIR upgrade` carries a 0.9.x database over, or export
  and import) and the wire protocol (13: the HA reply bodies, 14: `QUERY_LATEST`; floor 12) and the C ABI (7). New:
  the latest value of every series (`tsdb_latest`, `QUERY_LATEST`, all four clients, the CLI), statistics of what is
  stored and of what queries did, with tenants, hot series and residency in the embedded API and the CLI, the disk side
  of the change feed (step F1, **off by default**: `tsdb DIR feed enable` keeps WAL segments, nothing reads them yet),
  and the metadata group of the cluster (steps 0 and 1 of docs/design-ha-modes.md, **a preview**: `tsdbd --cluster`,
  `tsdb cluster ...`; no replication and no failover). A damaged part is now a merge barrier, and the minor findings of
  the 0.9.1 security review are fixed (CHANGELOG.md).
- 0.9.1 (2026-11-07), a patch release (CHANGELOG.md): two data fixes (a dropped partition that came back after a
  crash while a merge of it ran; inserts that waited for ever on a partition with a damaged part), the first step of
  storage outage handling on NFS (`--health-domain`, `TSDB_ERR_UNAVAILABLE`, in-place recovery of a volume,
  docs/tasks/nfs-outage.md), macOS as a developer platform (docs/macos.md), the embedded `tsdb_latest` and
  `--lttb-max-threshold`. No format or protocol change.
- 64-bit series ids, from the failover design (docs/ha.md §5): `(volume + 1) << 32 | local`, so an id names its
  volume and routing needs no table; `CATALOG` is gone (disk format 8, protocol 11 and then 12, all four clients, the
  embedded bindings and the Pulsar sink). It changed the protocol and the on-disk layout before the formats
  freeze, so failover can follow in 1.1 without a break. The design is docs/design-series64.md.
- Many series in one request (protocol 10, QUERY_MULTI and CANCEL): values, buckets (fixed, calendar in any
  zone, bounds), spread, TWA and LTTB for up to 65,536 series, answered in order from one snapshot, the series
  spread over the server's threads; in the library (`tsdb_query_multi`), tsdbd, the C, Rust, Python and Java
  clients and the embedded bindings. One query scheduler per database (`--query-threads`, `--request-threads`)
  and threads per query that follow the rows it decodes.
- Time-weighted averages (step and linear, staleness limit), LTTB downsampling, canonical NaN results, in the
  library, tsdbd and the C client and CLI.
- Logins and access control (protocol 12, docs/design-auth.md): SCRAM-SHA-256 login (the password never crosses
  the network), rights `read`, `insert`, `delete` and `admin` per user on all series, a name prefix (a tenant), one
  series or a glob, tenant admins, the `USERS` file and `tsdb <dir> user ...` (also through the server), login in
  all four clients and the Pulsar sink, `--no-auth` for tests, a measured cost (BENCHMARKS.md). Client-port TLS
  1.2/1.3 (with mTLS, SNI, and `SCRAM-SHA-256-PLUS`) is implemented in `tsdbd` and the Rust, Python, and Java
  clients; the C client, peer port, and metrics port remain plaintext.
- Edge buffering: the Apache Pulsar 5 sink (connectors/pulsar), with login, the choice of series (names, prefixes,
  a pattern or all; the rest are acknowledged and counted), a volume per name, and only the processing guarantee
  ATLEAST_ONCE (nothing is taken off Pulsar before tsdb has it on disk).
- Parts that inserts write without zstd (`insert_zstd_level`, merges re-encode them) and granules cut at hour
  edges for series of one row every 1.2 s or faster, so hourly buckets and the days of whole-hour zones come from
  granule statistics (CHANGELOG.md).
- Fixes found by `make jepsen` and review before the release (CHANGELOG.md, "Fixed"): last write wins in real
  time, damage at rest never taken for a torn tail, followers that catch up after a writer restart.
- A first SIMD bit-unpacking kernel: AVX2 shuffles for widths 1-25 at the v3 level (src/bitpack.h; unpack 5.5-8.5
  times faster on an i9-10850K, docs/tasks/intel-10850k-results.md). See the table below for what is left.
- Limits: raw, bucketed, bounds, calendar, time-weighted, spread and LTTB queries take an order and a limit;
  bucketed queries with a limit stop early (protocol 9, C client and CLI).
- Embedded bindings: Rust (`tsdb_embedded::Db`, until 0.10.0 `tsdb_client::Db`), Python (`tsdb_embedded.Db`, until 0.10.0 `tsdb_client.Db`) and Java 22+ (FFM, client/java-embedded).
- The Rust, Python and Java clients and the embedded bindings at protocol 9: the spread, LTTB and TWA with
  order and limit, range delete, replace and retention; embedded and TCP answers compared in the tests.
- Delete or replace a time range of one series: atomic replace (delete plus
  insert), in the library, tsdbd (protocol 7), the C, Rust, Python and Java
  clients and the CLI.
- Retention per series: values older than the series' limit disappear from
  queries at once and are removed by merges.
- Standard deviation and range in aggregates: range, population and sample
  variance and standard deviation (`tsdb_query_spread` and friends), exact
  for integers, numerically stable for floats, from granule statistics; in
  tsdbd (protocol 8), the C client and the CLI.
- Prometheus metrics: tsdbd serves `/metrics` in Prometheus text format on a
  separate port (`--metrics-port`, docs/metrics.md).

## Releases 0.9.0 and 1.0

Decided on 2026-10-24 and 2026-10-25: the first release is 0.9.0 (cut on 2026-11-05). The disk format and the wire
protocol freeze at 1.0, not before: a 0.9.x release may still change them, with a way to carry data over
(export and import, or a migration) and a database of another format refused with a clear message. 1.0 is one
writing server per database (read-only followers on other hosts over NFS); failover comes after it. What 0.9.0
and 1.0 needed (the format and protocol changes may land in a 0.9.x, but before 1.0); done in 0.9.0 unless it says
otherwise:

- Input safety: client-chosen volume paths, query memory that follows rows, crafted files, network frames,
  client and CLI parsing; fuzzing of decoders, file loaders and frames.
- Logins and per-series rights (see Done); the security policy is SECURITY.md.
- SIMD kernels for float64, int64 and bool, the spread, time-weighted averages and LTTB, at every CPU level
  (AVX-512, AVX2, x86-64-v2), with identical results on every CPU (done in 0.9.0).
- Release mechanics: version and tag, release notes, the compatibility promise (which formats and protocol
  versions 1.x reads), the portable tarball checked on AlmaLinux 10; export and import for 0.9.x format changes
  (docs/release.md, docs/compatibility.md).
- The release benchmarks: the full comparison (bench/dbcmp) and the internal numbers on a quiet machine (done: bench/dbcmp/results/0.9.0.md, README).
- Not done: VALUE_PROPOSITION.md for decision makers, written from the full comparison: storage cost compared to the most
  popular systems (InfluxDB first, per the DB-Engines ranking), servers needed, and the honest limits (one writer
  per database until failover; results to confirm with a pilot on the customer's data). A skeleton is on the branch
  `release-docs`, not on main.

## Next

What remains on the road to 1.0. The format and the protocol freeze at 1.0, so what changes them goes before it:

1. The change feed's reader (docs/design-cdc.md, step F2 and on): a wire op (protocol 16) and the clients, on top of the
   segments that F1 keeps. Until then the feed is off by default and has no consumer.
2. Shared mode (`--mode shared`, docs/ha.md, docs/design-ha-modes.md steps N0, N2–N8) and what 0.9.1 left of NFS
   outage handling (docs/ha.md section 15): discovery of domains from mounts, parked requests with a deadline, a bounded
   queue per volume, and SIGTERM while a call is stuck.
3. Device classes / storage tiers (`storage.disks`, `storage.tiers`, R14, docs/design-cluster-data.md §15)
   and the remaining cluster/RDMA ops (`node drain`/`out`, `restore`, `adopt`, `rd-cm`, `rd-rxe`, `rd-hw`).
4. Remaining TLS coverage: C client (`libtsdbclient` / `tsdb` CLI), metrics port, and peer port (client-port TLS
   1.2/1.3, mTLS, SNI, and `SCRAM-SHA-256-PLUS` are implemented in `tsdbd` and the Rust, Python, and Java clients).
5. The comparison of the CPU unpack kernels on the machines the user measures on (Zen 4 and Zen 5 at v4, with the
   AVX2 kernel switched on by `-DTSDB_UNPACK_AVX2` and `build/decode-bench`; VBMI and BMI2 variants, see the tasks in
   docs/tasks): it waits for those measurements, and it needs no format change.
6. Before 1.0: ~~the format-8 part headers that an upgraded database keeps until merges rewrite them are refused~~
   (done in `0.13.0`: `tsdb_upgrade()` and the 24-byte format-8 reader were removed), anything from field use that
   changes the format or the protocol, and the VALUE_PROPOSITION.md above.

After 1.0: the rows of the next table.

## After the first release

| feature | notes |
|---|---|
| Shared-storage failover with one writer per volume | designed in docs/ha.md (NFS outage handling: first step done in 0.9.1; shared mode is Next above; replicated-volume failover is in 0.11.0) |
| TLS | client-port TLS 1.2/1.3, mTLS, SNI, and `SCRAM-SHA-256-PLUS` channel binding are implemented in `tsdbd` and the Rust, Python, and Java clients; C client, peer port, and metrics port TLS remain to do |
| Client-side offline write queue (disk spool) | implemented on 2026-12-06. Opt-in store-and-forward buffered writer (`tsdbc_spool` in C `client/tsdb_spool.{c,h}`, `tsdb_client::Spool` in Rust, `tsdb_client.Spool` in Python, `TsdbSpool` in Java): writes append without blocking to a bounded in-memory ring and spill in FIFO order to a shared, interoperable CRC32C-framed, ZSTD-compressed local disk spool directory (delta-of-delta timestamps + XOR/delta byte-plane values + ZSTD on both single-series and multi-series ring spill batches; `spool_dir`, `max_bytes`, configurable `DropOldest` or `Block` policy, advisory `spool.lock`, atomic `cursor.spool`, corrupt-tail truncation on recovery), then coalesce and drain in order on reconnect (safe under tsdb's last-write-wins semantics, clearing and re-resolving series names on every fresh connection without relying on stale session state). Purely client-side: no on-disk engine format or wire protocol change |
| Store on change (opt-in, per series) | implemented in `0.13.0` (Phase E, `docs/design-lossy.md`): declared `deadband` (with `band = 0` for store-on-change) and `swingdoor` filters with `max_gap_ms` across C, Rust, Python, Java, and the Pulsar sink; server stores filter declarations in `LOSSY` (`requires=lossyfilter`), evaluates A3 time-span bounds, and warns on TWA |
| Interpolation at query time (resampling to a finer or regular grid) | decided on 2026-10-26, replacing the earlier "not planned". A query names a range, an output step and a method, and gets one value per step: previous value (step, last observation carried forward), nearest, linear, monotone cubic (PCHIP, never overshoots the readings) and Akima (smooth, little ripple). All five are local (two readings on each side at most), so they run one granule run at a time like the TWA code, whose rules they reuse: the reading before the range is carried in, nulls and gaps longer than `max_gap_ms` give null instead of a made-up value, deleted and expired readings do not exist. bool and state allow previous and nearest only. One timestamp gives the value at a time. A cap on output points like the bucket limits; written without FMA so every CPU level gives the same values. A new operation in the protocol, in all four clients and the embedded bindings in one change. Pairs with store on change: previous value rebuilds the regular series from changes only |
| First and last value per bucket (`first`, `last` aggregates) | decided on 2026-10-29, after comparing with RedisTimeSeries. Per bucket the earliest and the latest reading (OHLC candles, the use of a counter like `flow_total` as `last - first`, end-of-hour state), which count/sum/min/max/spread cannot give. Today only a limited raw query per bucket does it. Answering whole granules from statistics needs the first and last value (and their timestamps, for a merge of buckets) as new granule fields (`GF_` field, `field_value` in gindex.c, `GW_` group in `gx_load`, cases in `tests/test_gindex.c`, written by the part writer so merges re-encode them), which is a format change: land it in a 0.9.x, before the 1.0 freeze. The alternative without a format change, decoding only the first and last granule of each bucket, is slower on large buckets. Also a field in `tsdb_bucket`, a protocol bump, and all four clients, the CLI and the embedded bindings in one change. Rules to settle: nulls are skipped like in other aggregates; `state` and `bool` allowed; ties impossible (one value per timestamp) |
| Value filter (keep only rows whose value is in a range) | decided on 2026-10-29, after comparing with RedisTimeSeries (`FILTER_BY_VALUE`). Applied before raw output and before aggregates: "readings per hour above 80", "average without the -999 dropouts", "the last 100 rows over a limit", state `== fault`, bool `true`. Uses the granule min/max that exist already, so no format change: a granule whose range misses the filter is skipped undecoded, one whose range lies inside it is answered from its statistics, only granules straddling a bound are decoded (the same three-way split as tombstones and the snapshot windows). Rules to settle: nulls and NaN never match; bool and state take equality only; time-weighted averages either refuse a filter or leave it out (a filter changes what the previous reading is); a granule touched by a tombstone is decoded as always. A field in `tsdb_query_opts`, a protocol bump, and all four clients, the CLI and the embedded bindings in one change; the result must equal filtering the raw rows (test against that) |
| SIMD bit unpacking in the codecs | decided on 2026-11-01. Partly done: the AVX2 shuffle unpacker for widths 1-25 runs at the v3 level (and on CPUs without AVX-512BW) and gave 5.5-8.5x on the unpack (docs/tasks/intel-10850k-results.md); v4 keeps the portable loops until the kernels are measured on AVX-512 hardware (branch `unpack-compare` puts main's kernel and the simd-unpack branch's AVX2 and AVX-512 kernels side by side; docs/tasks/unpack-kernels.md there measures them per width on the Ryzen 9 9950X and the Intel i9-10850K test machines, then the faster kernel is kept per width; `build/decode-bench`). The original plan follows. Decoding a bit-packed block (decimal_bp, the integer and bool/state codecs) is unpack, then the zigzag running sum, then the conversion to values. The compiler vectorizes only the conversion (AVX2 at v3, AVX-512 at v4); the running sum is hand-written SSE2, 4 lanes; the unpack (`unpack_W` in src/bitpack.h) stays scalar, one value per iteration at every level (checked in the -O3 assembly of codec.c), and it is the bottleneck. Write AVX2 and AVX-512 unpackers for the current LSB-first layout (shuffles and variable shifts: no format change), and widen the running sum to 8 and 16 lanes; both live in the per-level files (levels.h). Every level must give identical values (tests/test_levels.c, every width 0-32 and the tails of a 1024-value vector); measure with build/codec-bench and build/type-bench on a quiet machine, decode speed per codec, mean of several runs. A FastLanes-style interleaved layout could be faster still but changes the format, so it would have to come before the 1.0 freeze; decide on the numbers of the layout-preserving version first. VBMI's VPMULTISHIFTQB (row below) is a further step on CPUs that have it |
| Codec-compressed inserts for slow links | decided on 2026-11-02, for later. The clients send about 6 bytes per reading today (packed deltas, then zstd, which shrinks float values little); tsdb stores about 1.2. A new insert frame with columns per series, timestamps as bit-packed delta-of-delta and values with a decimal scale and bit-packed deltas (falling back to XOR or raw), would make the wire about 5 times smaller. The server decodes it into rows and encodes for storage as now, so it trusts nothing from the client and its work stays about the same; the client encoders need only be lossless, not bit-identical to the engine's. It pays where the link is the limit: on 1 Gb/s the wire caps ingest at about 20 M readings/s today and about 100 M with the codecs, and on WAN, cellular or metered links from edge sites; on 10 Gb/s and faster the server is the limit. A client picks codecs or plain zstd per connection (codec choice costs more client CPU than zstd level 1). A protocol change: all four clients |
| A timestamp encoder for jittered clocks | found on 2026-11-02 profiling small buckets (branch minute-buckets): zstd decompression is 43-51% of a 1-thread query on 60-sample buckets, mostly timestamp blocks of jittered clocks that zstd barely shrinks (the 1/8 keep rule, branch ts-zstd-rule, stores half of tank_bar's and tank_psi's timestamp blocks raw for +0.5% bytes overall). An encoder made for a clock with jitter (deltas around a period: bit-packed residuals, or a small entropy coder on them) instead of zstd on top of DoubleDelta would make those blocks both smaller and fast to decode, and would let bucket edges be found arithmetically. Measure on the 8 generated clocks and the hydraulic sets, every CPU level byte-identical |
| tsdbd: fewer wakes per request | after branch tsdbd-multi-perf (2026-11-02: workers send their own replies; the 10,000-series aggregate over TCP 83 -> 26 ms, embedded 10.7 ms) the event loop is still about 96% busy: about 41% of it is one futex wake to start a worker per request, about 34% re-arming the io_uring receive. Next: one batched wake per loop pass, multishot receive, or several event loops; measured with build/scale-bench query --port on 10,000 series |
| Interleaved (FastLanes-style) bit layout: not adopted | tried on 2026-11-02 (branch simd-unpack, bench-only `make bench-lanes`): decoding is plain shifts and masks at every level, but neighbouring deltas no longer share bytes, so zstd shrinks the blocks less (flow totalizer +33%, tank pressure +2%). If it is ever adopted it needs a per-block mark (codec kind or block flag, not per vector), a zero check of the padding, and a FORMAT_VERSION bump with the export/import path; decide on codec-bench numbers against the layout-preserving SIMD unpack |
| Site replication (remote sites with thin links to a central site) | planned on 2026-12-16 in docs/design-site-replication.md, not built: asynchronous, resumable shipping over a link of little capacity and long outages (a live lane of latest values and a bulk lane of compressed history), exactly once at the central site, a bandwidth cap, an optional one-way data-diode mode; owner decisions listed there |
| Lossy compression (opt-in, per series) | implemented in `0.13.0` (`docs/design-lossy.md`): Phases 1/2 error-bounded quantization (`step10`, `step2`, `mantissa`, `bound`), rule-based defaults, and offline crash-safe `tsdb DIR requantize`; Phase E declared client-side store-on-change, deadband, and swinging-door filters (`max_gap_ms`); Phase D age-based downsampling via `GT_SUMMARY` summary granules. Strictly opt-in; default series stay 100% lossless |

## When hardware is available

New CPU features to use once there is hardware to test on (decided on 2026-10-26). Every
kernel keeps the rule of identical results on every CPU level. The Zen 5 work has a task file of its own for the test machine:
[docs/tasks/ryzen-9950x.md](tasks/ryzen-9950x.md); tuning for Intel's AVX2 cores (v3) has one for an
i9-10850K: [docs/tasks/intel-10850k.md](tasks/intel-10850k.md).

| feature | where | what tsdb gains |
|---|---|---|
| AVX-512 VBMI/VBMI2, GFNI, BITALG, VPOPCNTDQ (beyond x86-64-v4) | Intel Ice Lake and later, AMD Zen 4 and later (testable on today's machine) | faster bit unpacking in the decimal and integer codecs (VPMULTISHIFTQB, byte permutes) |
| AVX10.2 | Intel Nova Lake (late 2026), Diamond Rapids | AVX-512 on every core, desktops and laptops included; IEEE 754-2019 min/max for the min/max kernels; saturating float-to-integer conversions for the decimal and ALP codecs |
| APX | Intel Nova Lake, Diamond Rapids | 32 general registers and conditional loads/stores for the bit-serial decoders (Gorilla, Chimp, DoubleDelta); a CPU level of its own in the portable build |
| AVX2 float64 fixed point (x86-64-v3) | Intel AVX2 cores without AVX-512 (the i9-10850K task) | float64 decimal encode and decode at more than v2 speed on v3 CPUs; not written yet |
| Intel hybrid CPUs (P-cores with Hyper-Threading plus E-cores: Alder Lake to Arrow Lake; Lunar Lake and Arrow Lake dropped Hyper-Threading on P-cores) | desktops and laptops since 2021; many servers stay uniform (Xeon, EPYC) | check that the query scheduler's work claiming keeps every core busy when cores differ in speed (no equal split that waits for the slowest E-core), and what the right default thread count is; v3 level (no AVX-512) |
| NUMA on dual-socket servers | dual-socket servers are a common deployment, and a test machine (2x Xeon Platinum 6162, 2026-11-02) shows the cost: pinned to one socket, group commit ran 17.5% faster, the server's single-connection round trip 7% and 60-sample buckets 9.5%. tsdb has no NUMA handling today: parts are mmap'd (MAP_SHARED) so their page-cache pages land on the node of whichever thread touched them first, and neither the query scheduler's helpers (src/sched.c) nor tsdbd's loop and workers are pinned, so a decode-heavy query (hours, minutes, local days) reads the other socket's memory. Measure first on a dual-socket machine (tools/bench-tsdb.sh, scale-bench at a size above one node's memory): default, `numactl --interleave=all`, and one tsdbd per socket (`numactl --cpunodebind=N --membind=N`, separate volumes). Then, by the numbers: a scheduler per node (helpers pinned per node, a query's items run on the node holding its parts' pages), partitions or volumes placed on a node (first touch or mbind of their mappings), tsdbd workers per node; document the numactl setups meanwhile (docs/operations). Answers from granule statistics read too little to care; the gain is in scans |
| tsdbd: several event loops | found on 2026-11-02: tsdbd has one event-loop thread for every connection's network I/O, and profiling (branch tsdbd-multi-perf) found it 96-100% busy on many-series requests, so it caps the server's request rate however many cores the machine has; a many-core, lower-clocked server reaches that cap sooner: on a test machine (2x Xeon Platinum 6162, 96 threads, 2026-11-02) tsdbd answered 59,442 raw-window queries/s on 32 connections where the embedded engine did 556,810 on 96 threads, and one connection 5,847 q/s against 25,802 embedded. Run N loops (one per NUMA node, or per group of cores), connections spread over them (SO_REUSEPORT or the accepting loop handing them out), each with its workers, metrics summed; keep request order per connection and the reader limits per loop. Measure first: tsdbc-bench query --conns 1..72 and bench/cpu-compare/ht-sweep.sh --server on the Xeon (does throughput stop growing while CPUs idle?), with and without mitigations; pairs with the NUMA row |
| Thread counts calibrated per machine | `query_threads_for` (src/query.c) splits a query step over threads by the rows it decodes, with constants measured on the 7950X (`QUERY_ROWS_PER_THREAD`, `TWA_ROW_WEIGHT`, build/threads-bench). On slower cores (a Xeon Platinum 6162 test machine runs about half the 7950X's speed per core in every tsdb-bench class, 2026-11-02) splitting earlier should pay, so small and medium queries likely use too few threads there. Measure with threads-bench on the Xeon; then either per-CPU constants or a short calibration at open (a fixed decode-and-fold probe, the result cached), keeping answers bit-identical at every thread count (tests/test_threads.c) |
| aarch64 (AWS Graviton, NEON/SVE2) | rentable now | instances about 29% cheaper than comparable x86 ones; needs an aarch64 build and kernels with the same results as x86 |

## Not planned

Series metadata, quality codes, totals, M4 chart points, event frames, rollups,
subscriptions, annotations, asset hierarchy and calculations (lossy compression moved to a plan, above):
DataHub covers what is needed of these, or they are not needed.

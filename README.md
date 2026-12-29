# tsdb

[![CI](https://github.com/IntelliStream-DataHub/intellistream-tsdb/actions/workflows/ci.yml/badge.svg)](https://github.com/IntelliStream-DataHub/intellistream-tsdb/actions/workflows/ci.yml)

A small, fast time series database written in C.

At [IntelliStream](https://intellistream.ai) we work a lot with industrial
data: sensors on pumps, tanks, pipelines and machines that report a value every
second or every minute, for years. Our DataHub platform first stored this data in
ClickHouse, because of everything we tried it had the best balance between
compression and speed. But ClickHouse is a general analytics database, and time
series are only one of the many things it has to be good at. With a coding model
as capable as Claude Opus 5.5, we asked a simple question: what if we wrote a
database that does nothing but time series, from scratch, keeping the best ideas
of ClickHouse's storage design and adding ALP-style compression for the sensor
values? tsdb is the result. We built it to:

- **store that data for less money**: tsdb shrinks it to about a tenth of its
  raw size, and needs less than half the disk ClickHouse needs for the same
  data (the median over 31 data sets we test with);
- **cost less to run** than a ClickHouse cluster: one small program that works
  well with its defaults, and no cluster to look after;
- **answer time series questions faster**: "the 5-minute averages of this
  sensor yesterday" takes 0.08 ms, 39 times faster than ClickHouse.

We compared it with ClickHouse, InfluxDB, VictoriaMetrics, QuestDB, TimescaleDB
and others on the same machine and the same data; the numbers are below.

tsdb uses the same storage design as ClickHouse (MergeTree), but keeps only
what time series need. There is no SQL and there are no tables: you store
**series** (one per sensor) of **(time, value)** points, and you read them back
by time range, either as raw points or as summaries (count, sum, min, max,
average). You can link tsdb into your program as a library, or run its server,
`tsdbd`, and talk to it from C, Rust, Python or Java.

tsdb is still at an early stage. We are adding more functionality, and more
performance optimizations for different CPU architectures.

## Features

- Values can be float32, float64, int64, bool or a state (a text label from a
  small set, like "running" or "stopped"). Any value may be missing (null).
  Times are in milliseconds.
- Writing a value for a time that already exists replaces it. You never get
  duplicates back.
- Read raw points (oldest or newest first, with a limit), or summaries per
  time bucket: fixed buckets (every 5 minutes) or calendar ones (day, week,
  month, quarter, year). The server works in UTC; the clients turn your local
  time zone into UTC for you. A limit stops early: "the last 10 hours" of a
  year of data reads about 10 hours of it.
- Downsample a series to N points that keep its shape, for charts: the peaks
  and dips stay (LTTB), and every point returned is a real stored point.
- Get a value at regular times from readings that came at irregular ones
  (resampling): the previous reading, the nearest, or a line or smooth curve
  between them. Where there is nothing to go on, the answer is "no value".
- Get the first and last value of each bucket: candles for charts, or how much
  a meter counted in each hour.
- Keep only the readings in a range of values ("above 80", "without the -999
  dropouts"), for raw points and for summaries.
- Follow every write as it happens with the change feed, to keep a copy
  elsewhere or to react to new readings ([docs/feed.md](docs/feed.md)).
- Besides count, sum, min, max and average, each bucket tells how much the
  values spread: the range (max - min) and the standard deviation and
  variance. They stay exact for a sensor with a large offset and a small
  spread (air pressure: 101325 Pa, +- 5), and are exact for int64 values.
- Time-weighted averages for sensors that report irregularly or only on
  change: each value counts for as long as it held, stepwise or on a straight
  line between readings, and not across an outage longer than you allow. Wide
  buckets (days of minute readings) come mostly from stored summaries.
- Sums of int64 values are exact. Sums of float values can differ in the last
  digits from one run to the next, as in ClickHouse, because the order of the
  additions changes. If exact sums matter, store the value as an int64 in fixed
  point: 21.3 °C as 21300 milli-degrees.
- Delete the values of one series in a time range, or replace them with new
  ones in one step (readers see the old values or the new ones, never a mix).
  Give a series a retention period, and values older than that disappear on
  their own. They work over the wire in tsdbd and the C,
  Rust, Python and Java clients of this release (the CLI has `delete` and
  `retention`).
- Ask about many series in one request: the last hour of 200 sensors, or a
  day of every pump by hour. The server works on the series in parallel and
  sends the answers back in your order, all read at the same instant, so a
  write to several series shows up in all of them or in none. Over the wire
  this works in tsdbd and the clients of this release.
- Safe writes: data is on disk when a write returns. We test this by killing
  the server and by simulating power loss.
- One writer and any number of read-only followers can share a directory,
  also over NFS.
- The clients compress the data before they send it, so an insert uses about
  6 bytes per point on the network instead of 16.
- An Apache Pulsar 5 sink ([connectors/pulsar](connectors/pulsar/README.md))
  writes points from Pulsar into tsdb. Pulsar holds them while tsdb is down,
  and a point is taken off Pulsar only once it is safely on disk in tsdb
  (in tsdbd's default sync mode).

## How it compares

We ran **tsdb 0.11.0** (re-measured on disk format 9) against the eleven other databases (0.9.0 release baselines) on one machine (AMD Ryzen 9 7950X, 64 GB RAM, NVMe disk), one at a
time, on the same data, with the same memory limit of 48 GB (InfluxDB 2: 24 GB; it used at most 7.9). Every answer was checked against tsdb's before it was
timed. Every timing was repeated 5 times. "slower" says how many times longer the other database took than tsdb.

**Servers: 100 million readings** (100 sensors, 1 million readings each). tsdb ran as a server, over TCP.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/bench-servers-dark.svg">
  <img src="docs/img/bench-servers-light.svg" width="830" alt="Servers, 100 million readings: tsdb 0.11.0 needs 0.80 bytes per reading (ClickHouse 2.51), ingests 89.9 million rows/s (ClickHouse 1.9 times slower, the others 2.7 to 67 times), reads 1,511 million rows/s (the others 5.7 to 677 times slower), runs time-weighted averages in 23.5 ms (45 to 3,754 times slower) and LTTB in 378 ms (ClickHouse 1.4 times slower), and held at most 2.0 GB of memory over the runs that finished (Prometheus 1.1 GB, the others 5.9 to 47.9 GB); at 32 clients ClickHouse, QuestDB and IoTDB refused questions, InfluxDB 3 and TimescaleDB ran out of memory and TDengine failed.">
</picture>

- **Size:** bytes on disk per reading, the median over 31 data sets (8 made-up sensor kinds, 23 real sensors).
- **Ingest:** 100 million rows divided by the load time. tsdb syncs every write to disk before it answers;
  ClickHouse, VictoriaMetrics and QuestDB do not.
- **Read:** all 100 sensors, the whole history, in buckets of 60 readings, in one request. Every row is read.
- **TWA:** time-weighted averages of all 100 sensors in hourly buckets. **LTTB:** all 100 sensors downsampled to
  1,000 points each, one request per sensor for tsdb.
- **Max memory:** the most the server held, without the file cache, over the runs that finished, the 16-client
  runs included. A red tag marks a system that failed with 32 clients asking about many sensors at once (refused
  the question, ran out of the 48 GB limit, or failed). BENCHMARKS.md has the details and the 16-client timings.
- InfluxDB is the most popular time series database: number 1 in the
  [DB-Engines ranking](https://db-engines.com/en/ranking/time+series+dbms) (November 2026).
- \* QuestDB open source, in its default format, which does not compress. The open source version compresses only
  partitions you convert to Parquet by hand: with ZSTD it needs 1.02 bytes per reading, but converting the 100
  million readings took 28 minutes. Converting partitions automatically as they age ([storage policies](https://questdb.com/docs/concepts/storage-policy/)) is a feature of QuestDB's paid
  Enterprise edition.

**Embedded: a library inside your program**, the same 100 million readings in one process, with no network. chDB
is ClickHouse as a library.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/bench-embedded-dark.svg">
  <img src="docs/img/bench-embedded-light.svg" width="830" alt="Embedded, 100 million readings: tsdb 0.11.0 takes 116 MB on disk (chDB 219 MB, DuckDB 306 MB), ingests 179.3 million rows/s (chDB 2.9 and DuckDB 6.5 times slower), reads 2,465 million rows/s (both 103 times slower), runs time-weighted averages in 21.1 ms (50 and 86 times slower) and LTTB in 340 ms (chDB 1.3 times slower).">
</picture>

- **Size:** after each library's final merge. **Read:** random days of one sensor in 5-minute buckets, one call
  at a time; tsdb uses one thread per call, chDB and DuckDB 32. Memory was not measured here. DuckDB got its
  readings sorted beforehand (not counted).

**100 billion readings: tsdb and ClickHouse** (0.9.0 baseline; 10,000 sensors, 10 million readings each, loaded by 8 streams).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/bench-100b-dark.svg">
  <img src="docs/img/bench-100b-light.svg" width="830" alt="100 billion readings: tsdb takes 137.8 GB on disk (ClickHouse 212.1 GB), ingests 109.4 million rows/s (ClickHouse 2.1 times slower), reads 1,910 million rows/s (ClickHouse 2.2 times slower) and used 1.1 GB of memory (ClickHouse 5.9 GB).">
</picture>

- **Read:** the whole table in hourly buckets. Time-weighted averages and LTTB were not measured at this size.

**Cluster ingestion (v0.11.0):** on a 4-node all-NVMe cluster (`replication = 3`, durable `fsync` on), tsdb 0.11.0
sustains **372.0 M net replicated rows/s** (~1.12 billion physical replica writes/s) uncompressed over 56 Gbps
InfiniBand RDMA (**357.6 M rows/s** with ZSTD wire compression; **351.9–364.8 M rows/s** over 40 GbE TCP). On a
5-node mixed-storage cluster at `replication = 1` (earlier 0.11.0 build `1171dfff`), it sustained **388.5 M rows/s**
compressed (**352.6 M rows/s** raw at 32.3 Gbps).

Exact numbers: [BENCHMARKS.md](BENCHMARKS.md).

We left out the questions that tsdb answers from the summaries it stores, such as a count over all the data: they
measure a lookup, not reading data. The test data behaves like real sensors: slow temperatures, spikes, tanks that
fill and drain, a fast vibration sensor, flows with shutdowns, and clocks that are a few milliseconds off.

More in [BENCHMARKS.md](BENCHMARKS.md): every database question by question, time-weighted averages in batches,
failures and their reasons, memory, v0.11.0 codec throughput across three CPUs, multi-node cluster ingestion, and how
to run the benchmarks yourself. The v0.11.0 record is [bench/dbcmp/results/0.11.0.md](bench/dbcmp/results/0.11.0.md);
the full 0.9.0 comparison record is [bench/dbcmp/results/0.9.0.md](bench/dbcmp/results/0.9.0.md) and
[bench/dbcmp/results/0.9.0-tables.md](bench/dbcmp/results/0.9.0-tables.md).

## How the compression works

Sensor data has patterns, and tsdb stores the pattern instead of the numbers.
The data is cut into blocks of 8192 readings of one sensor, and each block is
packed on its own.

**Times.** Sensors report at a steady pace: 10:00:00, 10:00:10, 10:00:20, …
tsdb stores the first time and the step (10 seconds). After that it only
stores how much each step differs from the one before. That is almost always
0, which costs almost nothing. A clock that wobbles a little costs a few bits.

**Values.** A sensor measures in fixed steps: a pressure gauge in steps of
0.001 bar, a thermometer in steps of 0.1 °C. So the readings 1.204, 1.205,
1.205, 1.207 are really the whole numbers 1204, 1205, 1205, 1207. tsdb stores
the first one and then the changes: +1, 0, +2. Small changes need only a few
bits each, instead of the 32 bits of a float.

This part is our own implementation, built on ideas from ALP (Afroozeh, Kuffó
and Boncz, SIGMOD 2024), the method DuckDB also uses for decimals:

- tsdb looks at a small sample of each block to find the step size, instead of
  trying every possibility on every reading;
- the odd reading that does not fit the step (a glitch, a missing value) is
  stored on the side as an exception, so it does not spoil the whole block;
- the changes are packed in groups of 1,024 at a fixed number of bits each, so
  unpacking them is a quick, simple loop.

What we added for sensor data: steps that are powers of two as well as of ten
(a 16-bit sensor's raw counts), storing the changes between neighbouring
readings rather than the readings themselves, and choosing per block.

**Everything else.** When values do not follow fixed steps, tsdb tries other
methods: comparing each value's bits with the previous value's and storing only
the bits that changed (the Gorilla and Chimp methods), or ALP's second method,
which splits each value into its first bits, which repeat a lot and go into a
small dictionary, and its last bits, which are stored as they are. Each block
tries the methods and keeps the smallest result. Then a general-purpose
compressor (zstd) goes over it, but only where that still makes it smaller.

The result: a reading that takes 12 bytes raw takes about 1.2 bytes on disk.
A slow temperature sensor needs less than 2 bits per value.

**Why this also makes it fast.** Each block also keeps a short summary: how
many readings it has, and their sum, smallest and largest value. For a
question like "the average per day", most blocks fall wholly inside one day,
so tsdb reads their summaries and never unpacks them. The readings of one
sensor are stored together, so finding them is quick, and the blocks that do
have to be unpacked are unpacked in parallel.

More detail: [docs/design.md](docs/design.md).

**Version 1.0.0 (`v1.0.0-rc.1`)** ([CHANGELOG.md](CHANGELOG.md), [VALUE_PROPOSITION.md](VALUE_PROPOSITION.md)) freezes wire protocol **19** (floor **19**) and disk format **13** (compat triple `13 15 16`, embedded C ABI 10; single-node 0.13.0/0.14.0 databases open directly, while 0.14.0 clusters migrate from `13 15 15` via a maintenance window and earlier disk formats carry over by export/import; see [docs/compatibility.md](docs/compatibility.md)). It completes end-to-end TLS 1.2/1.3 & mTLS across every server port and primary client SDK (client port, cluster peer port, HTTP `/metrics` & UI, C/`tsdb` CLI, Rust, Python, and pure-Java `tsdb-client`), the full change-feed stack (durable slots, read-only NFS follower feed reading, replicated/EC cluster feed mode, Jepsen `feed` workload, and Apache Pulsar `TsdbSource` + mirror `TsdbSink`), `TOPOLOGY` per-volume redundancy margins, single-server local tiering C API (`tsdb_tier_set`/`tsdb_tier_status`), N1 NFS storage domain auto-discovery & metrics, and shared NFS HA mode (`--mode shared`, [docs/design-ha-modes.md](docs/design-ha-modes.md)) — building on opt-in lossy compression, regular-grid resampling & value filters, replicated and erasure-coded cluster volumes ([docs/cluster-preview.md](docs/cluster-preview.md), [docs/design-cluster-data.md](docs/design-cluster-data.md)), RDMA peer links ([docs/design-rdma.md](docs/design-rdma.md)), and per-series/per-tenant wire statistics ([docs/design-stats.md](docs/design-stats.md)). `tsdbd --version` and `tsdb --version` print the version.

## Getting started

You need a C compiler (C11), `make`, libzstd, and liburing for the server (not with `make NO_URING=1`).
Python 3 is used by some of the tests.

On Debian or Ubuntu:

```sh
sudo apt install build-essential libzstd-dev liburing-dev python3
```

On Fedora, RHEL or AlmaLinux:

```sh
sudo dnf install gcc make libzstd-devel liburing-devel python3
```

On RHEL or AlmaLinux, if `liburing-devel` is not found, enable the CRB repository
(`sudo dnf config-manager --set-enabled crb`), or leave liburing out and build with `make NO_URING=1`: io_uring is
disabled by default there anyway, and tsdbd then uses epoll.

On macOS (Apple silicon or Intel; a developer instance, not for production data) install `zstd` with Homebrew and run
`make`; see [docs/macos.md](docs/macos.md) for what differs.

The Rust, Python and Java clients need their own tools on top (`cargo`, `python3`, `mvn`); their READMEs say which.

### Quick start (5 minutes, one machine)

This works from a fresh checkout. It only writes under `/tmp/tsdb-qs`, needs no root,
and, besides the build requirements above, needs no tools other than `make`, `awk` and a shell. Paste the whole block into a
terminal, in the top directory of the checkout.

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

What you should see (shortened). Steps 3 and 4. The test checks every line here against a real run,
except the lines with `...` and the timings:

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

The times are in UTC. Oslo is two hours ahead in summer, so midnight in Oslo is 22:00 UTC the evening before.
Our day of data lies in two Oslo days, so you get two lines.

Steps 5 and 7 print the same lines, one from the library and one from the server:

<!-- quickstart-output -->
```
wrote 1440 rows
read 1440 rows, the first: 1717200000000 50.00
24 hours, the first average: 51.28
Oslo day 1: 1320 rows, average 50.23
Oslo day 2: 120 rows, average 47.47
```

Step 6 prints the new user and its number:

<!-- quickstart-output -->
```
admin	uid 1	superuser
```

and writes a single line like this to `/tmp/tsdb-qs/tsdbd.log` (wrapped here for readability; the details differ on your machine):

```
tsdbd: serving /tmp/tsdb-qs/server on 127.0.0.1:17070, 32 workers, up to 10000 connections,
       login required, simd avx512, io io_uring
```

Step 8 prints a table with `rows 1440`: what the client wrote is on disk in the server's directory.

If the server cannot start because the port is taken (the log then says "cannot listen"), something else uses 17070.
Pick another number in steps 6 and 7. If the log says "no superuser", the `user add` line of step 6 did not run;
if the client says "login failed", the user name or the password file in step 7 is not the one of step 6.
If the server is still running after a mistake, stop it
with `kill $(cat /tmp/tsdb-qs/tsdbd.pid)`. Do not use `pkill` or `killall`: they stop
every process with that name, also ones that are not yours. When you are done, `rm -rf /tmp/tsdb-qs`.

The two programs are short and worth reading. Each is a complete program that `make` builds:

- [`examples/embedded.c`](examples/embedded.c): tsdb as a library, inside your own program.
- [`examples/client.c`](examples/client.c): a program that talks to `tsdbd`.

The Rust, Python and Java clients have their own quick starts (see "As a server" below).

### Which value type to choose

A series gets its type when you create it, and keeps it. Series created without a type are float32.

| your values | type | why |
|---|---|---|
| most sensors: temperatures, pressures, flows, levels (a PLC's REAL, most OPC UA values) | **float32** (the default) | smallest and fastest; about 7 significant digits, more than a sensor delivers |
| values that need more than 7 significant digits: a totalizer at 12,345,678.9 m³, energy counters, long running sums | **float64** | about 15 significant digits |
| counters and amounts in a fixed unit: liters, Wh, events | **int64** | exact, sums included; a totalizer in whole liters takes under 1 bit per reading (0.93 bits in 0.11.0) |
| on/off, open/closed | **bool** | |
| modes and status: "running", "stopped", "fault" | **state** | stored as small codes, with the names kept once |

Store a value in the type it comes in. A float32 reading stored as float64 does not get more precise: 35.1
becomes 35.0999999…, which takes up to 2.6 times the space of the same readings as float32, and is slower to
read.

### On another machine

`make` builds for this machine's CPU. To run tsdb on another one, AlmaLinux 10
for example, build a portable tarball and copy it over:

```sh
make dist       # build-dist/tsdb-VERSION-x86_64-linux.tar.gz
```

It runs on any x86-64 Linux with glibc 2.34 or newer and an x86-64-v2 CPU
(Intel Nehalem, Sandy Bridge and later; AMD Bulldozer and later), so on both the default and the x86-64-v2 builds of
AlmaLinux 10, and it picks faster code at startup on CPUs with AVX2 or AVX-512.
Unpack it there, run `tests/run-tests.sh` once if you like, and start
`bin/tsdbd`; the tarball's README.dist has the details and a systemd unit.
`make dist-check-almalinux10` runs its tests in an AlmaLinux 10 container (Podman).

### From the command line

The quick start used these. Use a directory you can write to instead of `/data/sensors`.

```sh
build/tsdb /data/sensors import < rows.csv          # lines of: series,time,value
build/tsdb /data/sensors query pump7.flow 2024-01-01 2024-01-02 avg 5m
build/tsdb /data/sensors query pump7.flow now-1h now raw --desc --limit 10
build/tsdb /data/sensors query pump7.flow 2024-01-01 2025-01-01 avg 1h --desc --limit 10   # the last 10 hours
build/tsdb /data/sensors query pump7.flow 2024-01-01 2025-01-01 lttb 1000   # 1000 points for a chart
build/tsdb /data/sensors query pump7.flow 2024-01-01 2024-01-02 resample 10s --method linear --max-gap 5m   # a value every 10 s
build/tsdb /data/sensors query pump7.flow 2024-01-01 2024-01-02 ohlc 1h      # first, highest, lowest and last per hour
build/tsdb /data/sensors query pump7.temp 2024-01-01 2024-02-01 count 1d --min 80   # readings of 80 and more per day
build/tsdb /data/sensors query pump7.flow 2024-01-01 2025-01-01 all 1mo --tz Europe/Oslo
build/tsdb /data/sensors query pump7.temp 2024-01-01 2024-02-01 twa 1d --linear --max-gap 10m
build/tsdb /data/sensors latest pump7.flow pump7.temp          # the newest row of each series
```

Run `build/tsdb` without arguments for all commands, time formats and groups.

### As a library in C

See [`include/tsdb.h`](include/tsdb.h) and the complete program
[`examples/embedded.c`](examples/embedded.c). The key lines:

```c
tsdb *db;
tsdb_open("/data/sensors", NULL, &db);

tsdb_sid flow;                                        /* 64-bit; look it up by name, never count ids */
tsdb_series(db, "pump7.flow", &flow);                 /* find or create a series */
tsdb_insert_series(db, flow, times, values, n);       /* on disk when it returns */

tsdb_bucket *b; size_t nb;
tsdb_group day = {TSDB_DAY, 1, "Europe/Oslo"};
tsdb_query_group_local(db, flow, start, end, &day, NULL, &b, &nb);   /* one summary per day */
printf("first day's average: %f\n", tsdb_bucket_avg(&b[0]));
free(b);
tsdb_close(db);
```

`times` (milliseconds since 1970) and `values` are arrays of `n` rows, and `start` and `end` are
times too; the example program fills them in. Include `tsdb.h`, and `tsdb_calendar.h` for time zones,
and link with `build/libtsdb.a -lzstd -lpthread -lm`.

### As a server

```sh
build/tsdbd --dir /data/sensors --port 7070
build/tsdbd --dir /mnt/sensors --port 7070 --follow    # a read-only copy that follows the writer
```

`--port 0` binds a free port the kernel chooses, and `--port-file FILE` writes `PORT PID` to FILE (through a temporary
file and a rename, once the server serves) and the start-up line names the port: a script or test that starts a server
reads the port from there instead of guessing a free one.

Every option can also be a line in a `.properties` file: `tsdbd --config /etc/tsdb/tsdbd.properties` (that path is
read by itself when it exists). Keys are dotted groups, lists are comma-separated, the command line wins over the file,
and a mistake (an unknown key, a bad value) stops the server with the file and the line.

```properties
storage.dir = /var/lib/tsdb
storage.verify.checksums = true
server.port = 7070
metrics.port = 9100
health.domains = /mnt/nfs1, /mnt/nfs2
```

`tsdbd --config FILE --check-config` checks a file and prints every setting with where it came from;
[docs/config.md](docs/config.md) has every key. The `tsdb` tool reads its connection settings
(`client.server`, `client.login`) from `~/.config/tsdb/tsdb.properties`.

On AlmaLinux and RHEL 10, where io_uring is disabled by default, tsdbd runs on epoll by itself
(`--io auto`, the default; `--io epoll` skips the attempt) and says so when it starts;
`make NO_URING=1` builds it without io_uring, so liburing need not be installed there.

On ext4 or XFS, start tsdbd with `--verify-checksums`: those file systems keep no checksums of your data, so
without it a damaged disk block can come back as wrong values instead of an error. tsdbd reminds you at startup.
ZFS checks its data itself and needs no option.

`--verify-checksums` checks the data each query reads. Each part's index (which rows are where, and the sums,
minimums and maximums queries answer from) is checked when the part is opened and then read from the file as it
is. If the disk damages it after that, answers can be wrong until the next restart refuses the part.
`--pin-index` keeps a copy of every index in memory, as it was checked, so that cannot happen. The copy costs
about 51 bytes of RAM per granule (a block of up to 8192 rows of one series), in the server and in every
follower: about 4 MB per billion rows of busy series, but at least one granule per series and partition, so
with many slow series it adds up (a billion series take about 51 GB per partition). The metric
`tsdb_pinned_index_bytes` shows it. Turn it on where you use `--verify-checksums` and the RAM is there.

`--metrics-port N` serves Prometheus metrics (`GET /metrics`) on a second port of its own: rows and
bytes on disk, parts, merges, WAL, request and error counters, a query latency histogram, connections,
fail-stop and follower refresh age. See [docs/metrics.md](docs/metrics.md).

Queries run on `--query-threads` threads (default one per CPU). One request uses at most `--request-threads` of
them (default all), so that a few large requests leave room for the others. A small query runs on one thread; a
large one, or a request for many series, spreads over more.

| client | quick start |
|---|---|
| C | [`client/tsdb_client.h`](client/tsdb_client.h), [`examples/client.c`](examples/client.c) |
| Rust (package `intellistream-tsdb-client`, `use tsdb_client::...`) | [client/rust](client/rust/README.md) |
| Python (package `intellistream-tsdb-client`, `import tsdb_client`) | [client/python](client/python/README.md) |
| Java 17+ | [client/java](client/java/README.md) |
| Rust, embedded (no server; AGPL-3.0, package `intellistream-tsdb-embedded`, `use tsdb_embedded::Db`) | [client/rust-embedded](client/rust-embedded/README.md) |
| Python, embedded (no server; AGPL-3.0, package `intellistream-tsdb-embedded`, `import tsdb_embedded`) | [client/python-embedded](client/python-embedded/README.md) |
| Java 22+, embedded (no server; AGPL-3.0) | [client/java-embedded](client/java-embedded/README.md) |

The key lines of the C client (link with `build/libtsdbclient.a -lzstd -lpthread -lm`):

```c
tsdbc *c;
tsdbc_connect_auth("127.0.0.1", 7070, "acme/ingest", password, &c);  /* log in (see "Users and logins") */
tsdb_sid id;                                         /* 64-bit; look it up by name, never count ids */
tsdbc_series(c, "acme/pump7.flow", 1, &id);          /* 1: create it if it is missing */
tsdbc_insert_series(c, id, times, values, n);
tsdbc_close(c);

/* acme/ingest may only create and insert; acme/dashboard (read prefix:acme/) reads: */
tsdbc_connect_auth("127.0.0.1", 7070, "acme/dashboard", password2, &c);
tsdbc_series(c, "acme/pump7.flow", 0, &id);
tsdbc_query_agg(c, id, start, end, 60000, &b, &nb);    /* one summary per minute */
tsdbc_close(c);
```

All four clients give up on a connect after 10 seconds and turn TCP keepalive
on (a server that vanished without a word is noticed about a minute later).
A request waits as long as the server takes unless you set a timeout
(`tsdbc_set_timeout`); after a timeout or any connection error the client
refuses further calls on that connection, so close it and connect again.

### Users and logins

tsdbd lets in only clients that log in with a user name and a password. The password never crosses the network:
client and server prove to each other that they know it (SCRAM-SHA-256, the method PostgreSQL uses). The server
keeps only a value made from the password, not the password. That value is not enough to log in, but it is
together with one recorded login, so keep the file `USERS` that holds it as secret as the data. Enable TLS 1.2/1.3
(with optional mTLS, SNI, and `SCRAM-SHA-256-PLUS` channel binding) on the client port via `--tls-cert` and
`--tls-key` (supported by the Rust, Python, and Java clients; plaintext remains the default, and the peer port,
metrics port, and C client/CLI remain plaintext — see [SECURITY.md](SECURITY.md)). tsdbd does not start until the
database has at least one superuser, a user who may do everything:

```sh
build/tsdb /data/sensors user add admin --superuser    # asks for the password (or --password-file FILE)
```

Without one, tsdbd stops at once and says what to do:

```
tsdbd: no superuser: run 'tsdb /data/sensors user add NAME --superuser', or start with --no-auth
```

Every other user gets rights on some series. A right is `read`, `insert`, `delete`, `create`, `retention` or `admin`
(`write` means insert and delete). It applies to `all` series, to the series whose name starts with a prefix (`prefix:acme/`),
to one series (`name:pump7.flow`), or to the names a pattern matches (`glob:acme/*/temp?`: `*` is any text, `?` is
one byte, such as one ASCII letter or digit). A collector that should only create series and add data, never read or delete it:

```sh
build/tsdb /data/sensors user add acme/ingest --password-file /etc/tsdb/acme-ingest.password
build/tsdb /data/sensors user grant acme/ingest insert,create prefix:acme/
build/tsdb /data/sensors user list
```

These commands change the file `USERS` in the database directory and work while tsdbd runs: it sees the change
within a second. A series a user may not touch answers like a series that does not exist.

Run `tsdb` as the owner of the database directory (the user tsdbd runs as), or as root. As root, every `tsdb <dir>`
command first becomes the directory's owner and group for good, and says so:
`tsdb: running as uid 990 (tsdb), gid 990, the owner of /data/sensors, not as root`. Whoever owns the directory can
put links in it, and root would follow them to files anywhere on the machine; as the owner, `tsdb` can do only what
the owner can, and the files it makes belong to the owner. Files named on the command line (`--password-file`,
`export -o`, `import FILE`) are then read and written as the owner too: give the owner access to them, or use
`TSDB_PASSWORD`, `<` and `>` instead. A directory that does not exist yet counts as its parent's; a directory that
belongs to root keeps the command root, as long as no directory above it belongs to another user (then the command
becomes that user, as the owner of that parent could swap the directory). `USERS` itself is never opened through a link: a `USERS` that is a symbolic
link, or has a second name (a hard link), is refused.

A user with `admin` on a prefix manages the users whose names start with it. It does that over the network, so it
needs no access to the server's files:

```sh
build/tsdb /data/sensors user add acme/admin --password-file /etc/tsdb/acme-admin.password
build/tsdb /data/sensors user grant acme/admin admin prefix:acme/
# from any machine that reaches tsdbd, as acme/admin (it asks for acme/admin's password, then the new one):
build/tsdb user add acme/dashboard --server db1:7070 --login acme/admin
build/tsdb user grant acme/dashboard read prefix:acme/ --server db1:7070 --login acme/admin
```

`--no-auth` turns logins off, so that anyone who reaches the port may do everything: use it only
for tests and try-outs on your own machine. `tsdb <dir> user` on its own lists every command, and
[SECURITY.md](SECURITY.md) says what logins protect and what they do not.

### Cluster (preview)

`tsdbd --cluster` joins servers into a Raft metadata group that manages replicated (`--replicas N`) and erasure-coded
(`--redundancy ec=K+M` with `tsdb disk init` and `tsdbd --disk PATH[:CLASS]`) cluster volumes with failover, leadership
transfers, copy moves, snapshot rebuilds, and optional RDMA peer links ([docs/design-rdma.md](docs/design-rdma.md)).
Clients route through any server (`--forward on`, the default) and log in with cluster-wide users.
The metadata snapshot format and peer protocol may still change before 1.0 (clusters made on an earlier 0.x build
must be re-initialised; see [docs/compatibility.md](docs/compatibility.md)).
[docs/cluster-quickstart.md](docs/cluster-quickstart.md) is a multi-host setup and EC scaling quick-start,
[docs/cluster-ec-tutorial.md](docs/cluster-ec-tutorial.md) is a hands-on erasure-coded (`ec=4+2`) cluster tutorial on one machine and across servers,
[docs/cluster-preview.md](docs/cluster-preview.md) is a ten-minute replicated cluster tutorial on one machine,
[docs/cluster-operations.md](docs/cluster-operations.md) covers production operations and runbooks, and `tsdb cluster`
prints the commands.

#### Redundancy modes and sizing

Cluster volumes choose between 3-way replication (`replicas=3`) and Reed-Solomon erasure coding (`ec=4+2`, `ec=8+2`,
`ec=8+4`, `ec=16+4`). `tsdb cluster init` sets only the default replication (3); an erasure-coded volume is asked for
per volume with `tsdb cluster volume add PEER NAME --redundancy ec=K+M` (`ec=4+2` is recommended from 7 storage-capable
servers). Settled steady-state disk usage on the 100M-row mixed 7-sensor cluster benchmark (`1.407 B/row` single-copy
compressed `.part`, vs `12 B/row` raw):

- **`replicas=3`** (min 3 / recommended 4 servers, survives 2 losses): **4.22 B/row** (**1.00x** of `replicas=3`, **2.84x** vs 12 B raw).
- **`ec=4+2`** (min 6 / recommended 7 servers, survives 2 losses): **2.14 B/row** (**0.51x** of `replicas=3`, **5.60x** vs 12 B raw).
- **`ec=8+2`** (min 10 / recommended 11 servers, survives 2 losses): **1.79 B/row** (**0.42x** of `replicas=3`, **6.70x** vs 12 B raw).
- **`ec=8+4`** (min 12 / recommended 13–14 servers, survives 4 losses): **2.16 B/row** (**0.51x** of `replicas=3`, **5.55x** vs 12 B raw).
- **`ec=16+4`** (min 20 / recommended 21–22 servers, survives 4 losses): **1.81 B/row** (**0.43x** of `replicas=3`, **6.62x** vs 12 B raw).

On **one machine** (all 5–21 `tsdbd` processes on Zen 4, statistics lookups excluded), bulk loading runs at
**16.59–23.78 M rows/s** across all five modes, durable single-row synchronous inserts add **0.1–0.4 ms** `p50` latency
for `m = 4` (5 log replicas) over `m = 2` (3 log replicas) on Raptor Lake / Skylake-SP / Broadwell (`10,000`-row sync
batches reach **6.84–7.01 M rows/s** for `m = 2` and **6.14–6.34 M rows/s** for `m = 4` on Zen 4), 32-connection raw
3,600-sample queries sustain **215.8 K–231.9 K q/s** across warm, cold, and degraded (`1-down`/`m-down`) EC runs (`0`
errors, vs **197.7 K–226.3 K q/s** for `replicas=3`), and single-connection cold/degraded reads trade extra RPC hops
(`4,530–8,827 q/s` cold EC vs `23,076 q/s` `replicas=3`, and `1,001–3,617 q/s` with `m` nodes down).

**Losing a server:** Leadership fails over automatically and queries keep reading via on-the-fly shard reconstruction
while rebuilding onto spare capacity at a margin-paced rate (`200 MB/s` base after a `30`-minute wait, boosting `4x` to
`800 MB/s` at margin 1 and line rate at margin 0), so clusters above **20–30 TB per node** (where `m = 2` rebuild
exposure reaches roughly a day) should step up to **`m = 4`** (`ec=8+4` or `ec=16+4`).

Full hardware sizing formulas, NVMe vs HDD footprints, Markov loss modeling, and 4-CPU cluster/tier benchmarks live in
[docs/sizing.md](docs/sizing.md) and [docs/benchmarks-cluster.md](docs/benchmarks-cluster.md).

### Backup and moving to a new version

`export` writes the whole database (or some series) into one file; `import` reads it into another database.
Use it for backups, to move a database to another disk or machine, and when a new tsdb version cannot open
the files of an older one (before 1.0 that can happen in a 0.x release; the release notes say so):

```sh
build/tsdb /data/sensors export -o sensors.tsdbdump      # with the OLD tsdb; also while tsdbd is running
build/tsdb /data/sensors-new import sensors.tsdbdump     # with the NEW tsdb, into a new directory
build/tsdb /data/sensors export --series 'pump7.*' --from 2024-01-01 --to 2024-02-01 | ssh other \
    tsdb /data/sensors import                             # some series and one month, straight to another host
```

The file has what your queries see (deleted rows are gone), with each series' type, retention and state names,
every value exactly as stored, and a checksum on every piece. Every later tsdb can import it. `import` checks
the whole file before it writes anything, so a damaged file changes nothing; `import --check FILE` only checks.
Series that already exist are refused unless you pass `--skip-existing`, `--merge` or `--replace`. Import into
a new or empty directory, or into an existing database: a directory with other files in it is refused, and
nothing is written there. Stop tsdbd before importing into its directory. [docs/export-format.md](docs/export-format.md) describes the file.

**If an import stops halfway.** Into a new database (a directory that is missing or empty), `import` builds
the database in a directory beside it, `DIR.importing-<number>`, without waiting for the disk, makes it safe
on disk once at the end, and only then gives it its name. So an interrupted import (a crash, a power loss, a
kill, an error) leaves no database under that name. After an error it removes the files it wrote itself, in the
volumes too, and nothing else: your other files, and a volume directory that was there before, stay. After a
crash or a kill it may leave the `.importing` directory and tsdb files in the volumes it added; the next import
into the same directory names them. Delete them and run the import again.
Into an existing database, `import` writes as carefully as tsdbd does: if it stops halfway, run it again with
`--merge`, which writes the same rows again.

**Upgrading a database with volumes.** Series in volumes (other directories, such as NFS mounts) keep their
volume path in the file. The volume directories of the old database belong to it, so the new database needs
volume directories of its own, and you need room for two copies of the data until you delete the old one.
Tell `import` where each old volume goes: `--volume OLD=NEW` for one volume, or `--volume-root OLD=NEW` for
every volume under the directory OLD, and `--create-volumes` to add the new ones to the new database:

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

Then point tsdbd at the new directory, check your queries, and only then delete the old database and its
volume directories. To keep the old paths instead: export, then move the old directories aside (`mv /data/sensors
/data/sensors-old`, the same for each volume directory), then import into `/data/sensors` with `--create-volumes`
and no `--volume`: the volumes are created again at their old paths.
`--volume OLD=` (nothing after `=`) puts that volume's series into the database directory itself.

## Tests

```sh
make test          # all unit, crash-recovery and server tests
make asan          # the same, checking for memory errors
make tsan          # the same, checking threads for data races
make jepsen        # crash tests: kill -9, power loss, pauses, disk errors
make test-clients  # the Rust, Python and Java clients (needs cargo, python3, mvn)
make integration-tests  # tsdbd, the CLI and all four clients end to end, both server backends (same tools)
```

Two more tools look for the bugs that ordinary tests miss:

- **Jepsen-style tests**, modelled on [Jepsen](https://jepsen.io): they crash real servers, cut the power and the
  network, and then check that every write tsdb confirmed is still there and correct.
- **[Specular](https://github.com/specular-org/Specular)**: it builds a TLA+ model of our cluster code and searches
  that model for a rare order of events that would break it.

## License

tsdb has two licences, chosen so that your own program is never pulled under the AGPL just because it talks to a
tsdbd:

- **The server and the engine** (`tsdbd`, `libtsdb`, the `tsdb` tool, and the embedded Rust, Python and Java
  libraries that contain the engine) are under the [GNU AGPL, version 3 only](LICENSE). A commercial licence is
  available from IntelliStream AS if the AGPL does not fit you.
- **The client libraries** (C, Rust, Python and Java, over the network, and the Pulsar connector) are under the
  [Apache License 2.0](LICENSES/Apache-2.0.txt). Use them in any program.

[LICENSING.md](LICENSING.md) lists every directory and says what links to what. Releases 0.9.0, 0.9.1, 0.10.0 and 0.10.1 were
published under the Apache License 2.0 and stay so. Copyright 2026 IntelliStream AS; see [NOTICE](NOTICE). The
libraries tsdb builds on, and their licenses, are listed in [docs/licenses.md](docs/licenses.md).

## Contributing and security

Want to help? [CONTRIBUTING.md](CONTRIBUTING.md) tells you how to build, test and send a change.
tsdb is made for a trusted network (logins, but no encryption yet): please read [SECURITY.md](SECURITY.md) before you
run it anywhere else, and to report a vulnerability.

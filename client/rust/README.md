# intellistream-tsdb-client (Rust)

A Rust library for talking to `tsdbd`, the tsdb database server. You use it
to store numbers with a timestamp (a "time series") and to read them back,
raw or summed up per hour, day or month.

The client waits for each answer (it is blocking, not async). Its only
dependency is `zstd`, for compressing inserts.

The package is called `intellistream-tsdb-client`; the library inside it is
still `tsdb_client`, so your code says `use tsdb_client::Client;` as in the
examples below.

## Quick start

1. Build and start a server. In the root of the tsdb repository:

   ```sh
   make
   mkdir -p /tmp/tsdb-demo
   (umask 077 && echo 'try-out-password-17' > /tmp/tsdb-demo/password)
   ./build/tsdb /tmp/tsdb-demo/db user add admin --superuser --password-file /tmp/tsdb-demo/password
   ./build/tsdbd --dir /tmp/tsdb-demo/db
   ```

   The server lets in only clients that log in, so first add a user,
   `admin`, who may do everything (a "superuser"). Its password goes in a
   file only you can read. It listens on port 7070. Leave it running and
   open a second terminal.

2. Run the example program in `examples/quickstart.rs`:

   ```sh
   cd client/rust
   cargo run --example quickstart
   ```

   It logs in as `admin` with the password in `/tmp/tsdb-demo/password`. To use another server or user, give the
   address, the user and its password file: `cargo run --example quickstart -- 10.0.0.5:7070 alice /home/alice/tsdb.pw`.

This is the program. It stores one value per minute for a day, then reads
them back in three ways:

```rust
use std::time::Duration;
use tsdb_client::{Client, ConnectOptions, Group};

fn main() -> Result<(), tsdb_client::Error> {
    // Connect to tsdbd and log in. The arguments, all optional: the address, the user and its password file.
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:7070".to_string());
    let user = args.next().unwrap_or_else(|| "admin".to_string());
    let password_file = args.next().unwrap_or_else(|| "/tmp/tsdb-demo/password".to_string());
    let login = ConnectOptions::new().user(user).password_file(password_file);
    let mut client = Client::connect_opts(addr.as_str(), &login)?;

    // Get the id of a series (it is created the first time).
    let id = client.series("pump7.flow")?;

    // Insert one value per minute for a day. Times are ms since 1970-01-01 UTC.
    let t0: i64 = 1_699_999_200_000; // 2023-11-14 22:00 UTC
    let ts: Vec<i64> = (0..1440).map(|i| t0 + i * 60_000).collect();
    let values: Vec<f32> = (0..1440).map(|i| (i % 60) as f32).collect();
    client.insert_series(id, &ts, &values)?;

    // Read the newest three values.
    for (t, v) in client.points(id).all_time().newest_first().limit(3).execute()?.iter() {
        println!("raw  {t} {v}");
    }

    // Count, average, min and max per hour, for the first six hours.
    for b in client
        .aggregate(id)
        .between_ms(t0, t0 + 6 * 3_600_000)
        .every(Duration::from_secs(3600))
        .execute()?
    {
        println!("hour {} count {} avg {:.2} min {} max {}", b.start, b.sample_count(), b.average(), b.min, b.max);
    }

    // Sum per day, where days begin at midnight in Oslo.
    let days = Group::days().in_time_zone("Europe/Oslo");
    for b in client.aggregate(id).all_time().by_calendar(days).execute()? {
        println!("day  {} count {} sum {}", b.start, b.sample_count(), b.sum);
    }

    client.close()
}
```

It prints:

```text
raw  1700085540000 59
raw  1700085480000 58
raw  1700085420000 57
hour 1699999200000 count 60 avg 29.50 min 0 max 59
...
day  1699916400000 count 60 sum 1770
day  1700002800000 count 1380 sum 40710
```

To use the library in your own project, add it to your `Cargo.toml`:

```toml
[dependencies]
intellistream-tsdb-client = { path = "path/to/tsdb/client/rust" }
```

## Connect

`Client::connect_opts("127.0.0.1:7070", &ConnectOptions::new().user("admin").password_file(path))` opens one
connection and logs in. Methods take
`&mut self`, so give each thread its own client. `close()` waits for
unfinished inserts and closes the connection; dropping the client closes it too.

Every method returns a `Result`. If the server says no, you get
`Error::Server(status)`, for example `Status::NotFound`. After a network
error the client stops working: connect again.

`Client::connect` gives up on each address after 10 s (`CONNECT_TIMEOUT`).
By default a call waits as long as the server takes, so a server that hangs
(a stalled disk, a dead peer) hangs the caller. `Client::connect_with(addr,
Some(Duration::from_secs(30)))` bounds the connect and every later wait for
the server (the longest silence it puts up with, not a deadline for the whole
call), and `set_timeout` changes it on a live client. A call that times
out returns `Error::Io` of kind `TimedOut` and the client refuses further
calls (`is_broken()`), so close it and connect again. TCP keepalive is on:
after 30 s of silence the client probes every 10 s and drops the connection
after 3 unanswered probes, which `set_keepalive` changes or turns off.

## Log in

tsdbd lets in only clients that log in with a user name and a password. The password never crosses the network:
client and server prove to each other that they know it (SCRAM-SHA-256). `ConnectOptions` says how to log in:

- `.user("acme/ingest")`: the user name.
- `.password_file("/etc/tsdb/acme-ingest.password")`: read the password from the first line of this file. Keep the
  file readable only by you. Or `.password(p)` with the password itself, from wherever your program keeps secrets.
- `.timeout(Some(Duration::from_secs(30)))`: as `connect_with` above.
- `.require_auth(true)`: refuse a server that asks for no login (one started with `--no-auth`). Without it, such a
  server is used without a login.

A wrong user name and a wrong password give the same error, `Error::Auth` ("login failed"). `Client::connect`
without options logs in as nobody, which only a server started with `--no-auth` accepts. `Pool::connect_opts(addr,
n, opts)` logs every connection of a pool in. A client keeps what it worked out from the password, so connecting
again as the same user is quick.

## Users and rights

A superuser may do everything. Every other user has rights (`Rights::READ`, `INSERT`, `DELETE`, `CREATE`, `RETENTION`,
`ADMIN`; `WRITE` is insert and delete) on the series a selector matches: `Selector::All`, `Selector::Prefix("acme/".into())` (the
names that start with it), `Selector::Name("pump7.flow".into())` or `Selector::Glob("acme/*/temp".into())` (`*` is
any text, `?` one byte). `"prefix:acme/".parse()` makes a selector from the text the CLI uses. A series a user may not
touch answers `permission denied`, whether it exists or not, so nobody learns the names of other users' series.

A superuser, or a user with `admin` on a prefix, adds and changes users over the connection. This is
`examples/users.rs`; run it after the quick start with `cargo run --example users`:

```rust
use tsdb_client::{Client, ConnectOptions, Rights, Selector};

fn main() -> Result<(), tsdb_client::Error> {
    // Log in as the superuser of the quick start: the address, the user and its password file.
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:7070".to_string());
    let user = args.next().unwrap_or_else(|| "admin".to_string());
    let password_file = args.next().unwrap_or_else(|| "/tmp/tsdb-demo/password".to_string());
    let opts = ConnectOptions::new().user(user).password_file(password_file);
    let mut admin = Client::connect_opts(addr.as_str(), &opts)?;

    // A user for a collector of the tenant "acme": it may create series and add rows whose names start with
    // "acme/", and do nothing else.
    admin.user_create("acme/ingest", "collector-password-5", false, None)?;
    admin.grant("acme/ingest", &Selector::Prefix("acme/".into()), Rights::INSERT | Rights::CREATE)?;
    for u in admin.user_list()? {
        let grants: Vec<String> = u.grants.iter().map(|g| format!("{} on {}", g.rights, g.selector)).collect();
        println!("{}: {}", u.name, if u.superuser { "superuser".to_string() } else { grants.join(", ") });
    }

    // The collector logs in with its own password and writes a row.
    let login = ConnectOptions::new().user("acme/ingest").password("collector-password-5");
    let mut collector = Client::connect_opts(addr.as_str(), &login)?;
    let pump = collector.series("acme/pump1")?;
    collector.insert_series(pump, &[1_700_000_000_000], &[1.5])?;

    // It may not read the row back, nor see a series of another tenant.
    if let Err(e) = collector.points(pump).all_time().execute() {
        println!("read acme/pump1: {e}");
    }
    if let Err(e) = collector.series("globex/pump1") {
        println!("globex/pump1: {e}");
    }
    collector.close()?;

    // Drop the user again, so that the example can run once more.
    admin.user_drop("acme/ingest")?;
    admin.close()
}
```

It prints:

```text
admin: superuser
acme/ingest: insert,create on prefix:acme/
read acme/pump1: server error -16: permission denied
globex/pump1: server error -16: permission denied
```

The other calls: `whoami()` (who this connection is, with its grants), `user_password(name, password, None)`,
`user_alter(name, superuser)` (superusers only) and `revoke(name, &selector, rights)`. The password does not
travel here either: the client sends only a value made from it. On the server's own machine an operator does the
same with `tsdb DIR user ...` (see the main README, "Users and logins"); a server started with `--no-auth` has no
users and refuses these calls.

## Create a series

A series has a name and a number (its id, a `u64`, also called `SeriesId`). You use the id in every
other call. Ids are handed out by the database: do not count on them being 0, 1, 2 and so on.

```rust
let id = client.series("pump7.flow")?;           // creates it if it does not exist
let id = client.series_lookup("pump7.flow")?;    // only finds it
```

## Insert rows

A row is a timestamp and a value. Timestamps are milliseconds since
1970-01-01 UTC, as `i64`. You pass two slices of the same length:

```rust
client.insert_series(id, &[1_700_000_000_000, 1_700_000_060_000], &[4.2, 4.3])?;
```

If you write the same timestamp twice, the series keeps both rows. In a series made with `series_create_unique` the
last value wins. The call returns when the server has stored the rows.

For many small inserts, `insert_series_async` is much faster: it does not
wait for the answer. Call `wait()` at the end to get any error.

## Read raw rows

```rust
let all = client.points(id).all_time().execute()?;
let newest = client.points(id).all_time().newest_first().limit(10).execute()?;
let some = client.points(id).between_ms(t0, t1).execute()?; // t0 <= ts < t1 (or .between(start, end) with SystemTime)
for (ts, value) in newest.iter() {
    println!("{ts} {value}");
}
```

Use `.between(start, end)` with `SystemTime`, `.between_ms(t0, t1)` with epoch milliseconds (`t0 <= ts < t1`), or `.all_time()` for the full history. The lower-level `query_points` method remains available too.

## Aggregate

`aggregate` splits a range into buckets of a fixed length and returns, for each
bucket, how many values it has (`sample_count()`) and their `sum`, `min`,
`max` and `average()`:

```rust
for b in client.aggregate(id).between_ms(t0, t1).every(Duration::from_secs(3600)).execute()? {
    println!("{} {} {}", b.start, b.sample_count(), b.average());
}
let total = client.aggregate(id).all_time().single_bucket().execute()?;
```

## Group by day in a time zone

A day in Oslo starts at 23:00 or 22:00 UTC, depending on daylight saving
time. `by_calendar` with `Group` takes care of that:

```rust
let days = Group::days().in_time_zone("Europe/Oslo");
for b in client.aggregate(id).all_time().by_calendar(days).execute()? {
    println!("{} {}", b.start, b.sum);   // b.start is the UTC time the local day begins
}
```

Units are `Second`, `Minute`, `Hour`, `Day`, `Week`, `Month`, `Quarter`
and `Year`; `.count(15)` with `Unit::Minute` gives quarter hours. A time zone
is a name such as `"Europe/Oslo"` (read from `/usr/share/zoneinfo`), an
offset such as `"+02:00"`, or `"UTC"`.

The server only knows UTC. The client works out when each local day begins
and sends those times (`calendar_bounds` and `query_bounds` let you do the
two steps yourself).

## Value types and nulls

`series()` makes series of 32-bit floats. For other types, use
`series_create` with a `ValueType`: `Float32`, `Float64`, `Int64`, `Bool` or
`State` (a small number that stands for a name, such as "on" or "off").

A null is a missing value. Use `Column::from_options` to insert values with
nulls, and `query_rows` to read any type back:

```rust
let starts = client.series_create("pump7.starts", ValueType::Int64, None)?;
client.insert_series_values(starts, &[t0, t0 + 1000], &Column::from_options([Some(3i64), None]))?;
let rows = client.query_rows(starts, .., QueryOpts::asc())?;
println!("{:?}", rows.values.to_options::<i64>());   // Some([Some(3), None])
```

Aggregates skip nulls. For int64 and bool series, `isum`, `imin` and `imax`
in a bucket are exact (the float fields may round).

## Delete, replace and retention

```rust
client.delete_range(starts, t0..t0 + 3_600_000)?;   // one hour, its end excluded
client.replace_range(starts, t0..t0 + 2000, &[t0], &[7i64])?;
client.set_retention(starts, 30 * 86_400_000)?;     // keep 30 days; 0 keeps everything
assert_eq!(client.retention(starts)?, 30 * 86_400_000);
```

A delete returns once it is durable; queries stop seeing the rows at once.
A replace is atomic: readers see the old rows or the new ones, never a mix.
Rows older than a series' retention limit disappear from queries at once and
from disk as merges get to them.

## Time-weighted averages, spread and charts

A sensor that reports only when its value changes needs a time-weighted
average (`query_twa`): each value counts for as long as it held, not once per
reading. `query_spread` adds the range, variance and standard deviation to
each bucket, and `query_lttb` picks a few points that keep the shape of a long
line, for a chart. This is `examples/analytics.rs`:

```rust
use std::time::Duration;
use tsdb_client::{Client, ConnectOptions, ValueType};

fn main() -> Result<(), tsdb_client::Error> {
    // As in the quick start: the address, the user and its password file.
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:7070".to_string());
    let user = args.next().unwrap_or_else(|| "admin".to_string());
    let password_file = args.next().unwrap_or_else(|| "/tmp/tsdb-demo/password".to_string());
    let login = ConnectOptions::new().user(user).password_file(password_file);
    let mut client = Client::connect_opts(addr.as_str(), &login)?;
    let t0: i64 = 1_699_999_200_000; // 2023-11-14 22:00 UTC
    let hour = Duration::from_secs(3600);
    let hour_ms = 3_600_000;

    // A tank level, sent only when it changes: 10 until 22:45, then 70, then 40 at midnight.
    let tank = client.series_create("tank3.level", ValueType::Float64, None)?;
    let at = [t0, t0 + 45 * 60_000, t0 + hour_ms, t0 + 2 * hour_ms];
    client.insert_series_values(tank, &at, &[10.0f64, 70.0, 70.0, 40.0])?;

    // The plain average counts each reading once; the time-weighted one counts how long each value held.
    let plain = client.aggregate(tank).between_ms(t0, t0 + 2 * hour_ms).every(hour).execute()?;
    let twa = client
        .time_weighted_average(tank)
        .between_ms(t0, t0 + 2 * hour_ms)
        .every(hour)
        .step_forward()
        .execute()?;
    for (p, w) in plain.iter().zip(&twa) {
        println!("hour {} avg {:.1} twa {:.1}", p.start, p.average(), w.average());
    }

    // How far the readings spread: range and standard deviation of the whole series.
    let s = &client.spread(tank).all_time().single_bucket().execute()?[0];
    println!("spread range {} stddev {:.2}", s.range, s.sample_std_dev());

    // 10,000 vibration readings cut to 100 points that keep the shape of the line, for a chart.
    let vib = client.series("pump7.vibration")?;
    let ts: Vec<i64> = (0..10_000).map(|i| t0 + i * 1000).collect();
    let values: Vec<f32> = (0..10_000).map(|i| (i as f32 / 300.0).sin()).collect();
    client.insert_series(vib, &ts, &values)?;
    let chart = client.downsample(vib).all_time().max_points(100).execute()?;
    println!("chart {} of {} points", chart.len(), ts.len());

    client.close()
}
```

It prints:

```text
hour 1699999200000 avg 40.0 twa 25.0
hour 1700002800000 avg 70.0 twa 70.0
spread range 60 stddev 28.72
chart 100 of 10000 points
```

`TwaOpts::linear()` draws straight lines between readings instead of steps,
`.max_gap(ms)` treats a longer silence as unknown, and `.desc()` and
`.limit(n)` order and cut the buckets. The `_group` and `_bounds` forms take
calendar groups and bucket starts as `query_group` and `query_bounds` do, and
`query_agg_ex` is `query_agg` with an order and a limit. The
embedded `Db` (crate `intellistream-tsdb-embedded`) has all of them, with the same answers.

### A regular grid, first and last, and a filter on the value

These need a server newer than 0.13.0 (protocol 18).

```rust
use tsdb_client::{Column, QueryOpts, ResampleMethod, ResampleOpts, ValueFilter};

// One value every 10 seconds, made from readings that came whenever they came. Null where a reading is
// missing: before the first one, after the last one, or in a gap of over 5 minutes.
let opts = ResampleOpts::new(ResampleMethod::Linear).max_gap(300_000);
let grid = client.query_resample(tank, t0..t1, 10_000, opts)?;

// The first and last value of every hour: candles, or what a meter counted.
for b in client.query_first_last(tank, t0..t1, 3_600_000, QueryOpts::default())? {
    println!("{} {} {} {} {}", b.bucket.start, b.first, b.bucket.max, b.bucket.min, b.last);
}

// Only the readings from 80 up.
let hot = QueryOpts::default().filter(ValueFilter::at_least(80.0));
let buckets = client.query_agg_ex(tank, t0..t1, 3_600_000, hot)?;
```

`ResampleMethod` is `Previous` (each reading holds until the next one), `Nearest`, `Linear`, `Pchip` (a smooth
curve that stays between the readings) or `Akima` (a smooth curve that may overshoot a little).

### Follow every write

`Client::feed` calls a closure with every write as it happens. The operator turns the feed on:
[docs/feed.md](https://github.com/IntelliStream-DataHub/intellistream-tsdb/blob/main/docs/feed.md).

```rust
use std::ops::ControlFlow;
use tsdb_client::{FeedChange, FeedCursor, FeedOpts, Selector};

let select = [Selector::Prefix("tank3.".into())];
let saved: Vec<FeedCursor> = load_all(); // one per volume, none the first time
let opts = FeedOpts { selectors: Some(&select), cursors: &saved, ..FeedOpts::default() };
client.feed(&opts, |ev| {
    if let FeedChange::Rows { ts, values, .. } = ev.change {
        println!("{} {} rows from {}", ev.name, values.len(), ts[0]);
    }
    if !matches!(ev.change, FeedChange::End(_)) {
        save(ev.cursor.volume, ev.cursor.to_bytes()); // keep the last one of every volume
    }
    ControlFlow::Continue(())
})?;
```

The position (`ev.cursor`) says where to go on after a restart. There is one per volume, and the feed also sends
events that carry nothing but a position (`FeedChange::Position`): first one for every volume, then about once a
second. Save those too, or a volume in which nothing happened for a long time has none. `FeedChange::End` says why a
volume cannot be followed any more; it has no new position to save.

After a restart, the last events before the stop can come a second time. What that means depends on the series:

- A series with unique timestamps (`ev.series_flags & SERIES_UNIQUE_TS != 0`): a row replaces the one with the same
  time, so writing it twice changes nothing.
- Any other series can hold several rows with the same time, and the rows of a counter add up. A row must not be
  written twice there: save the position in the same transaction as the rows.

## Compression

Inserts are compressed with zstd before they are sent (level -1). This makes
them smaller on the network and usually faster. To change it:

```rust
client.set_compression(0)?;   // off: send plain arrays
client.set_compression(3)?;   // smaller, but uses more CPU
```

## Insert benchmark

`examples/insert_bench.rs` measures how fast inserts go. Make a test file
with `tsdb-bench`, then load it over 4 connections:

```sh
../../build/tsdb-bench --export /tmp/x.rb --series 10 --points 100000
cargo run --release --example insert_bench -- /tmp/x.rb --addr 127.0.0.1:7070 --conns 4 --compression -1
```

It prints rows per second and bytes sent per row. Try `--compression 0` to compare.

`examples/query_bench.rs` runs the random query windows of `tsdbc-bench query` from this client
(`--conns N` threads, `--seconds S`); `../../bench/clients/run.sh` runs it next to the other clients and the
embedded library.

## Embedded

The database inside your own process (no tsdbd, no network) is a separate crate, `intellistream-tsdb-embedded`
(`client/rust-embedded`), because it contains the engine, which is under the AGPL-3.0. This crate stays Apache-2.0:
a program that only talks to tsdbd is never pulled under the AGPL. See [LICENSING.md](../../LICENSING.md).

## Many queries at once

`query_points_many`, `query_agg_many` and `insert_many` take a whole list
of queries (or inserts) and run them in parallel: `Db` on every CPU,
`Pool` on its connections to tsdbd. The answers come back in the order of
the queries; if one fails, the call returns the error of the first that
failed. This is what the Python client builds on, but a Rust program that
wants many answers at once gets them the same way:

```rust
use tsdb_client::{AggQuery, ConnectOptions, Pool};

fn main() -> tsdb_client::Result<()> {
    let login = ConnectOptions::new().user("admin").password_file("/tmp/tsdb-demo/password");
    let pool = Pool::connect_opts("127.0.0.1:7070", 16, login)?; // 16 connections, one thread each
    let day = 86_400_000;
    let queries: Vec<AggQuery> = (0..100).map(|s| AggQuery::new(s, 0, day, 3_600_000)).collect();
    let hourly = pool.query_agg_many(&queries)?; // hourly[i]: the buckets of queries[i]
    println!("{} buckets for series 0", hourly[0].len());
    Ok(())
}
```

A connection of the pool that breaks is replaced before its next query.
`Pool::with_connector` takes your own function to open connections (to
set a timeout, say), and `Pool::map` runs any calls of your own spread
over the connections.

## Many series in one request

The `_multi` calls ask one question of a whole list of series in a single
request (protocol version 10): `query_rows_multi`, `query_lttb_multi`,
`query_buckets_multi`, `query_spread_multi` and `query_twa_multi`, on
`Client`, `Pool` and the embedded `Db` (its own crate). The server works on the series in
parallel, sends the answers back in the order of the list, and reads every
series at the same instant. Each series has its own result: an unknown or
bad one does not spoil the others.

```rust
use tsdb_client::{Buckets, Client, ConnectOptions, MultiOpts, QueryOpts};

fn main() -> tsdb_client::Result<()> {
    let login = ConnectOptions::new().user("admin").password_file("/tmp/tsdb-demo/password");
    let mut c = Client::connect_opts("127.0.0.1:7070", &login)?;
    let pumps: Vec<u64> = (0..200).map(|i| c.series(&format!("pump{i}.flow"))).collect::<Result<_, _>>()?;
    let day = 86_400_000;
    // every pump by hour over one day: hourly[i] is pumps[i]'s answer
    let hourly = c.query_buckets_multi(&pumps, 0..day, Buckets::Every(3_600_000), QueryOpts::default(),
                                       MultiOpts::default())?;
    for (id, r) in pumps.iter().zip(&hourly) {
        match r {
            Ok(b) => println!("pump {id}: {} hours", b.len()),
            Err(e) => println!("pump {id}: {e}"),
        }
    }
    Ok(())
}
```

`Buckets` says how to cut each range: `One` bucket, `Every(ms)`, per-series
`Intervals`, calendar periods of a `Group` in any time zone, or explicit
`Bounds`. `MultiOpts` can give each series its own `starts` and `ends`, cap
the `threads` the request uses, and cap `max_rows`, the rows or buckets of
all series together. A list longer than 65,536 series is split into several
requests for you. `query_chunks_multi` streams raw rows to a closure as
they arrive; returning `ControlFlow::Break` stops the request on the server
too.

## The newest value of many series

`Client::latest(&ids, &LatestOpts::default())` and `latest_by_name(&names, &opts)` answer the newest row of every
series in one request (protocol 14; `Db` and `Pool` have the same). Each answer is a `Latest { status, kind, ts, value }`;
`point()` gives `Some((ts, LatestValue))` for a row that is not null. `LatestOpts::default().with_nulls()` asks for
the newest row whether null or not, `.end(t)` for rows before `t`, `.ends(&[..])` for one bound per series.

```rust
let ans = c.latest_by_name(&["pump0.flow", "pump1.flow"], &LatestOpts::default())?;
for l in &ans {
    match (l.status, l.point()) {
        (Some(st), _) => println!("not answered: {st:?}"), // NotFound; Denied looks the same for a missing series
        (None, Some((ts, v))) => println!("{ts} {v:?}"),
        (None, None) => println!("no row"),
    }
}
```

## High availability & clusters

`Client::connect_nodes` accepts a comma-separated list of `"host:port"` addresses, shuffles them once, and connects
to the first node that answers (keeping the list for retries). When a server answers `UNAVAILABLE` (storage down or
recovering) or `MOVED` (another node leads the volume), `Client` waits `retry_after` or follows the `MOVED` target
within a retry budget of 30 seconds by default (`set_retry(Some(budget))`, or `None` to disable retries). On failure,
`last_error()` holds the body of the latest HA reply. `topology()` returns the cluster's nodes and volume replicas
(protocol 13), and `server_status()` returns the server's `key=value` status lines (superuser, protocol 13).

```rust
use std::time::Duration;
use tsdb_client::{Client, ConnectOptions};

let opts = ConnectOptions::new().user("admin").password_file("/tmp/tsdb-demo/password");
let mut c = Client::connect_nodes("127.0.0.1:7070,127.0.0.1:7071", &opts)?;
c.set_retry(Some(Duration::from_secs(10)));
let topo = c.topology()?;
println!("generation {}, {} volumes", topo.generation, topo.volumes.len());
```

## Series and tenant statistics

`series_stats` returns storage numbers (`rows`, `ts_bytes`, `value_bytes`, `index_bytes`, `parts`, `granules`,
timestamps, and optional page-cache `resident_bytes` when `resident` is `true`) computed from the granule index and
memtables (protocol 15). `tenant_stats` returns per-tenant storage and activity totals (`TenantOpts::default()`,
`.volumes()`, `.hot(k)`, `.caller()`).

```rust
use tsdb_client::TenantOpts;

let stats = c.series_stats(&[pump0], false)?;
println!("rows={}, bytes={}", stats[0].rows, stats[0].ts_bytes + stats[0].value_bytes);

let tenants = c.tenant_stats(&[], &TenantOpts::default().volumes().hot(5).caller())?;
for row in &tenants.rows {
    println!("tenant {:?}: {} rows", row.prefix, row.numbers.rows);
}
```

## API documentation

```sh
cargo doc --no-deps --open
```

## Build and test

```sh
make                 # in the repository root: builds build/tsdbd
cd client/rust
cargo test           # starts ../../build/tsdbd on free ports
cargo fmt --check && cargo clippy --all-targets -- -D warnings
```

The tests use `$TSDBD` instead of `../../build/tsdbd` if it is set, and put
their data under `$TSDB_TEST_DIR` or the system temp directory.
`tests/fixtures/gen_calendar_fixtures.sh` regenerates the time zone test
data from the C client.

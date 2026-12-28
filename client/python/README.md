# intellistream-tsdb-client (Python)

A Python library for talking to `tsdbd`, the tsdb database server. You use it
to store numbers with a timestamp (a "time series") and to read them back,
raw or summed up per hour, day or month.

The package is called `intellistream-tsdb-client` (its name on PyPI); the
module you import is still `tsdb_client`, so your code says
`from tsdb_client import Client`.

It is written in Rust (it uses the Rust client in `../rust`) and works with
plain lists. If numpy is installed, queries return numpy arrays.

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

2. Build and install the library into a virtual environment. You need Rust
   (`cargo`) and Python 3.9 or newer:

   ```sh
   cd client/python
   python3 -m venv /tmp/tsdb-venv
   /tmp/tsdb-venv/bin/pip install maturin
   VIRTUAL_ENV=/tmp/tsdb-venv /tmp/tsdb-venv/bin/maturin develop --release
   ```

3. Save this program as `quickstart.py` and run it with `/tmp/tsdb-venv/bin/python quickstart.py`:

```python
from datetime import timedelta
from tsdb_client import Client

# Connect and log in as admin, with the password from the file of step 1.
# The connection closes at the end of the with block.
with Client("127.0.0.1", port=7070, user="admin", password_file="/tmp/tsdb-demo/password") as client:
    # Get the id of a series (it is created the first time).
    series = client.series("pump7.flow")

    # Insert one value per minute for a day. Times are ms since 1970-01-01 UTC.
    t0 = 1_699_999_200_000  # 2023-11-14 22:00 UTC
    ts = [t0 + i * 60_000 for i in range(1440)]
    values = [float(i % 60) for i in range(1440)]
    client.insert_series(series, ts, values)

    # Read the newest three values.
    newest_ts, newest_values = client.points(series, newest_first=True, limit=3)
    for t, v in zip(newest_ts, newest_values):
        print("raw ", int(t), float(v))

    # Count, average, min and max per hour, for the first six hours.
    for b in client.aggregate(series, start=t0, end=t0 + 6 * 3_600_000, every=timedelta(hours=1)):
        print("hour", b.start, b.sample_count, round(b.average, 2), b.min, b.max)

    # Sum per day, where days begin at midnight in Oslo.
    for b in client.aggregate(series, unit="day", timezone="Europe/Oslo"):
        print("day ", b.start, b.sample_count, b.sum)
```

It prints:

```text
raw  1700085540000 59.0
raw  1700085480000 58.0
raw  1700085420000 57.0
hour 1699999200000 60 29.5 0.0 59.0
...
day  1699916400000 60 1770.0
day  1700002800000 1380 40710.0
```

## Connect

`Client(host, port=7070, timeout=None, user=..., password_file=...)` opens
one connection and logs in (see "Log in" below). Use it in a
`with` block, or call `client.close()` when you are done. Threads can share
a client (they take turns) or open one each. `timeout` is in seconds.

The connect gives up after 10 seconds even without a `timeout`.
Without a `timeout` a call waits as long as the server takes, so a server that
hangs (a stalled disk, a dead peer) hangs your program. With one, the connect
and every later wait for the server is bounded: the longest silence it puts
up with, not a deadline for the whole call (`client.set_timeout(30)` changes
it later). A call that times out raises `TsdbError` with
`tsdb_client.ERR_IO` and closes the client; connect again. TCP keepalive is on:
after 30 s of silence the client probes every 10 s and drops the connection
after 3 unanswered probes (`keepalive=False` turns it off).

Errors are raised as `TsdbError`. Its `code` tells what went wrong, for
example `tsdb_client.ERR_NOTFOUND`.

## Log in

tsdbd lets in only clients that log in with a user name and a password. The
password never crosses the network: client and server prove to each other
that they know it (SCRAM-SHA-256). `Client` takes the login as arguments:

- `user="acme/ingest"`: the user name.
- `password_file="/etc/tsdb/acme-ingest.password"`: read the password from
  the first line of this file. Keep the file readable only by you. Or
  `password=p` with the password itself, from wherever your program keeps
  secrets.
- `require_auth=True`: refuse a server that asks for no login (one started
  with `--no-auth`). Without it, such a server is used without a login.

A wrong user name and a wrong password raise the same error, `TsdbError` with
`tsdb_client.ERR_AUTH`. `tsdb_client.Pool` takes the same arguments and logs
every connection in. A client keeps what it worked out from the password, so
connecting again as the same user is quick.

## Users and rights

A superuser may do everything. Every other user has rights (`read`,
`insert`, `delete`, `create`, `retention`, `admin`; `write` is insert and delete) on the series a
selector matches: `all`, `prefix:acme/` (the names that start with it),
`name:pump7.flow` or `glob:acme/*/temp` (`*` is any text, `?` one byte). A
series a user may not touch raises `ERR_DENIED`, whether it exists or not,
so nobody learns the names of other users' series.

A superuser, or a user with `admin` on a prefix, adds and changes users over
the connection. After the quick start, this program adds a user for a
collector that may only add rows under `acme/`:

```python
from tsdb_client import Client, TsdbError

# Log in as the superuser of the quick start.
with Client("127.0.0.1", port=7070, user="admin", password_file="/tmp/tsdb-demo/password") as admin:
    # A user for a collector of the tenant "acme": it may create series and add
    # rows whose names start with "acme/", and do nothing else.
    admin.user_create("acme/ingest", "collector-password-5")
    admin.grant("acme/ingest", "prefix:acme/", "insert,create")
    for u in admin.user_list():
        print(f"{u.name}:", "superuser" if u.superuser else u.grants)

    # The collector logs in with its own password and writes a row.
    with Client("127.0.0.1", port=7070, user="acme/ingest", password="collector-password-5") as collector:
        pump = collector.series("acme/pump1")
        collector.insert_series(pump, [1_700_000_000_000], [1.5])

        # It may not read the row back, nor see a series of another tenant.
        try:
            collector.points(pump)
        except TsdbError as e:
            print("read acme/pump1:", e)
        try:
            collector.series("globex/pump1")
        except TsdbError as e:
            print("globex/pump1:", e)

    # Drop the user again, so that the program can run once more.
    admin.user_drop("acme/ingest")
```

It prints:

```text
admin: superuser
acme/ingest: [('prefix:acme/', 'insert,create')]
read acme/pump1: server error -16: permission denied
globex/pump1: server error -16: permission denied
```

The other calls: `whoami()` (who this connection is, with its grants),
`user_password(name, password)`, `user_alter(name, superuser=True)`
(superusers only) and `revoke(name, selector, rights)`. The password does
not travel here either: the client sends only a value made from it. On the
server's own machine an operator does the same with `tsdb DIR user ...` (see
the main README, "Users and logins"); a server started with `--no-auth` has
no users and refuses these calls.

## Create a series

A series has a name and a number (its id, a 64-bit int). You use the id in every other call. Ids are handed out
by the database and name the series' volume: look them up by name, and do not count on them being 0, 1, 2 and so on.

```python
series = client.series("pump7.flow")                # creates it if it does not exist
series = client.series("pump7.flow", create=False)  # only finds it
```

## Insert rows

A row is a timestamp and a value. Timestamps are int milliseconds since
1970-01-01 UTC. You pass two lists (or numpy arrays) of the same length:

```python
client.insert_series(series, [1_700_000_000_000, 1_700_000_060_000], [4.2, 4.3])
```

If you write the same timestamp twice, the series keeps both rows. In a series made with
`series_create(name, unique_ts=True)` the last value wins. The call returns when the server has stored the rows.

For many small inserts, `insert_series_async` is much faster: it does not
wait for the answer. Call `client.wait()` at the end to get any error.

## Read raw rows

```python
ts, values = client.points(series)                              # everything, oldest first
ts, values = client.points(series, newest_first=True, limit=10) # the newest ten
ts, values = client.points(series, start=t0, end=t1)            # t0 <= time < t1 (datetime or epoch ms)
ts, values = client.points(series, numpy=False)                 # lists, even with numpy installed
```

`start` and `end` accept timezone-aware `datetime` objects or epoch milliseconds;
`None` means no limit. The end time itself is not included. The lower-level
`query_raw` and `query_values` methods remain available too.

## Aggregate

`aggregate` splits a time range into buckets of a fixed length. Each
`Bucket` has `window_start` (`start`), `sample_count` (`count`), `sum`, `min`,
`max` and `average` (`avg`):

```python
for b in client.aggregate(series, start=t0, end=t1, every=timedelta(hours=1)):
    print(b.window_start, b.sample_count, b.average)
(total,) = client.aggregate(series)                             # one bucket for everything
```

The result also has a numpy array per field, which is faster than a loop
when there are many buckets: `b = client.aggregate(...)`, then
`b.sample_counts.sum()` or `b.max.max()`.

## Group by day in a time zone

A day in Oslo starts at 23:00 or 22:00 UTC, depending on daylight saving
time. Pass `unit` and `timezone` to `aggregate`:

```python
for b in client.aggregate(series, unit="day", timezone="Europe/Oslo"):
    print(b.window_start, b.sum)  # b.start is the UTC time the local day begins
```

`unit` is `"second"`, `"minute"`, `"hour"`, `"day"`, `"week"`, `"month"`,
`"quarter"` or `"year"`; `count=15` with `unit="minute"` gives quarter hours.
`timezone` is a name such as `"Europe/Oslo"`, an offset such as `"+02:00"`,
`"UTC"`, or a `zoneinfo.ZoneInfo`.

The server only knows UTC. The client works out when each local day begins
and sends those times (`tsdb_client.calendar_bounds` and `query_bounds` let
you do the two steps yourself).

## Spread, time-weighted averages and charts

```python
from datetime import timedelta
from tsdb_client import Client

with Client("127.0.0.1", port=7070, user="admin", password_file="/tmp/tsdb-demo/password") as db:
    s = db.series_create("tank1.level", "float64")
    db.insert_series_values(s, [0, 1000, 3000, 4000], [10.0, 20.0, 30.0, 40.0])

    (b,) = db.spread(s)                                          # count, sum, min, max and spread
    print("spread", b.range, b.population_variance, b.population_std_dev)

    (w,) = db.time_weighted_average(s, start=0, end=5000)        # each value weighted by how long it held
    print("twa", w.average, int(w.covered_duration.total_seconds() * 1000))

    ts, values = db.downsample(s, max_points=3, numpy=False)     # at most 3 points that keep the shape
    print("chart", ts)

    last = db.aggregate(s, every=timedelta(seconds=1), newest_first=True, limit=1)
    print("last", last[0].start, last[0].sum)
```

`query_spread` gives what `query_agg` gives plus `range` (max - min), the
population and sample variance (`var_pop`, `var_samp`) and standard deviation
(`stddev_pop`, `stddev_samp`); `query_spread_group` and `query_spread_bounds`
do the same by calendar periods and between given times. With numpy each is
also a column: `db.query_spread(s, 0, t1, 60_000).stddev_pop.max()`.

`query_twa` (and `query_twa_group`, `query_twa_bounds`) weighs each reading by
how long it held, which suits readings sent only when the value changes.
`method="linear"` draws straight lines between readings instead of steps;
`max_gap_ms` makes a longer silence count as unknown. The result is a
`TwaBuckets` with `start`, `twa`, `area` (value x ms), `covered_ms` and `counts`.

`query_lttb` thins a series out for a chart: at most the number of points you
ask for, chosen so the line keeps its shape.

### A regular grid, first and last, and a filter on the value

These need a server newer than 0.13.0 (protocol 18).

```python
# One value every 10 seconds, made from readings that came whenever they came. None where a
# reading is missing: before the first one, after the last one, or in a gap of over 5 minutes.
ts, values = db.resample(s, every=timedelta(seconds=10), start=t0, end=t1,
                         method="linear", max_gap=timedelta(minutes=5), numpy=False)

# The first and last value of every hour: candles, or what a meter counted.
for b in db.first_last(s, every=timedelta(hours=1)):
    print(b.start, b.first, b.max, b.min, b.last, b.delta)

# Only the readings from 80 up; (None, 5.0) is "at most 5", a single number is "equal to".
hot = db.aggregate(s, every=timedelta(hours=1), filter=(80, None))
```

A filter that no value fits gives no rows; a minimum above the maximum is an error.

`method` is "previous" (each reading holds until the next one), "nearest", "linear", "pchip" (a
smooth curve that stays between the readings) or "akima" (a smooth curve that may overshoot a little).

### Follow every write

`feed()` calls a function with every write as it happens. The feed is turned on by the operator:
[docs/feed.md](https://github.com/IntelliStream-DataHub/intellistream-tsdb/blob/main/docs/feed.md).

```python
from tsdb_client import FeedCursor

def on_event(ev):
    if ev.kind == "rows":
        print(ev.name, ev.ts, ev.values)
    if ev.kind != "end":
        save(ev.cursor.volume, bytes(ev.cursor))    # keep the last one of every volume
    return True                                     # False stops

saved = [FeedCursor.from_bytes(b) for b in load_all()]      # none the first time
db.feed(on_event, select=["prefix:tank1."], cursors=saved)
```

The position (`ev.cursor`) says where to go on after a restart. There is one per volume, and the feed also sends
events that carry nothing but a position (`ev.kind == "position"`): first one for every volume, then about once a
second. Save those too, or a volume in which nothing happened for a long time has none. An `"end"` event says why a
volume cannot be followed any more (`ev.status`); it has no new position to save.

After a restart, the last events before the stop can come a second time. What that means depends on the series:

- A series with unique timestamps (`ev.series_flags & SERIES_UNIQUE_TS`): a row replaces the one with the same time,
  so writing it twice changes nothing.
- Any other series can hold several rows with the same time, and the rows of a counter add up. A row must not be
  written twice there: save the position in the same transaction as the rows.

A `Client` that follows the feed does nothing else: use a second one for queries.

Every query of one series takes `order="desc"` (newest first) and `limit`:
`query_raw`, `query_values`, `query_points`, `query_agg`, `query_group`,
`query_bounds`, the `query_spread*` and `query_twa*` calls and `query_lttb`.
Of the batch calls, `query_raw_many` takes them too; `query_agg_many` does
not. To run spread or time-weighted average queries over many series in one
request, use `query_spread_multi` and `query_twa_multi` under
[Many series in one request](#many-series-in-one-request).

## Value types and nulls

`series()` makes series of 32-bit floats. For other types, use
`series_create` with `"float64"`, `"int64"`, `"bool"` or `"state"` (a small
number that stands for a name, such as "on" or "off").

A null is a missing value: write it as `None`. Use `insert_series_values` and
`query_values` for typed series:

```python
starts = client.series_create("pump7.starts", "int64")
client.insert_series_values(starts, [t0, t0 + 1000, t0 + 2000], [3, None, 5])
ts, values = client.query_values(starts, numpy=False)  # values == [3, None, 5]

mode = client.series_create("pump7.mode", "state")
client.insert_series_values(mode, [t0], [client.state(mode, "on")])
ts, codes = client.query_values(mode)
print(client.state_names(mode, codes))  # ['on']
```

With numpy, `query_values` returns a masked array: nulls are masked.
Aggregates skip nulls. For int64 and bool series, `isum`, `imin` and `imax`
in a bucket are exact (the float fields may round).

## Delete, replace and retention

```python
client.delete_range(starts, t0, t0 + 3_600_000)  # one hour, its end excluded; None leaves a side open
client.replace_range(starts, t0, t0 + 2000, [t0], [7])
client.set_retention(starts, 30 * 86_400_000)    # keep 30 days; 0 keeps everything
assert client.retention(starts) == 30 * 86_400_000
```

A delete returns once it is durable; queries stop seeing the rows at once.
A replace is atomic: readers see the old rows or the new ones, never a mix.
Rows older than a series' retention limit disappear from queries at once and
from disk as merges get to them.

## Compression

Inserts are compressed with zstd before they are sent (level -1). This makes
them smaller on the network and usually faster. To change it:

```python
client.set_compression(0)  # off: send plain arrays
client.set_compression(3)  # smaller, but uses more CPU
```

## Insert benchmark

`bench_insert.py` measures how fast inserts go. Make a test file with
`tsdb-bench`, then load it over 4 connections (numpy makes it faster):

```sh
../../build/tsdb-bench --export /tmp/x.rb --series 10 --points 100000
/tmp/tsdb-venv/bin/python bench_insert.py /tmp/x.rb --addr 127.0.0.1:7070 --conns 4 --compression -1
```

It prints rows per second and bytes sent per row. Try `--compression 0` to compare.

`bench_query.py` runs the random query windows of `tsdbc-bench query` (`--conns N` threads, which share the GIL;
see the file). `../../bench/clients/run.sh` runs both next to the other clients and the embedded library (AGPL-3.0-only, with its own directory).
(The same benchmarks through the embedded `Db` are `bench_embedded.py` and `bench_embedded_suite.py` in
`../python-embedded`.)

## The embedded database moved

Up to 0.10.0 this package also held `Db`, the database inside your Python process. The engine is licensed
AGPL-3.0-only from 0.11.0 (this client stays Apache-2.0), so `Db` lives in its own package,
`intellistream-tsdb-embedded` (module `tsdb_embedded`, in `client/python-embedded`). It has the methods of
`Client`, raises this package's `TsdbError`, and `from tsdb_client import Db` fails with a message that says so.
This package never imports it and never links the engine: a program that only talks to tsdbd stays Apache-2.0.

## Many series in one request

The `_multi` calls ask for many series at once: one request, one answer,
in the order of your list. The server reads the series in parallel and from one moment in time, so an
insert that wrote several series at once is seen whole or not at all.
Every server this client connects to (protocol version 12 or later) has them.

```python
import numpy as np
import tsdb_client

with tsdb_client.Client("127.0.0.1", port=7070, user="admin", password_file="/tmp/tsdb-demo/password") as db:
    t0 = 1_700_000_000_000
    ts = t0 + np.arange(1440, dtype=np.int64) * 60_000  # one row a minute for a day
    pumps = [db.series(f"pump{i}.flow") for i in range(3)]
    for i, s in enumerate(pumps):
        db.insert_series(s, ts, np.full(1440, i + 1.0, dtype=np.float32))

    # hourly buckets of every pump in one call; numpy over all of them at once
    r = db.query_buckets_multi(pumps, t0, t0 + 86_400_000, interval_ms=3_600_000)
    print(len(r), r.offsets.tolist(), r.sum.sum())
    print(len(r[1]), r[1].sum[0])  # pump 1 alone, as aggregate() gives it

    # the newest row of every pump
    last = db.query_values_multi(pumps, order="desc", limit=1)
    print(last.values.tolist())
```

There are five: `query_values_multi`, `query_buckets_multi`,
`query_spread_multi`, `query_twa_multi` and `query_lttb_multi`, on
`Client` and `Pool`. `series` is a list of ints or a numpy `uint64` (or `int64`) array; a
32-bit array cannot hold an id and raises `TypeError`.
`start`, `end` and `interval_ms` are one number for every series or one
per series. The bucket calls take `interval_ms`, or `unit`, `count` and
`timezone` (as `query_group`), or `bounds` (as `query_bounds`).

The answer `r` holds every series' rows (`r.ts`, `r.values`) or buckets
(`r.buckets`, and its columns such as `r.sum` straight from `r`) one after
the other; series `i` is at `r.offsets[i]:r.offsets[i + 1]`, and `r[i]` is
what the one-series call returns. Each series succeeds or fails on its own:
`r.status[i]` is 0 or the error code. By default (`errors="raise"`) a
failed series raises `TsdbError`, with `err.index` (which series) and
`err.result` (the whole answer); with `errors="status"` you get the answer
and check `r.status` yourself.

## The newest value of many series

`latest(series, end=None, *, with_nulls=False)` gives the newest row of every series in one request (protocol 14;
the server keeps a table for it, so 100,000 series answer in milliseconds). `latest_by_name(names, ...)` takes names
and remembers their ids. Both exist on `Client` and `Pool`.

```python
r = c.latest_by_name(["pump0.flow", "pump1.flow", "no.such.series"], errors="status")
print(r[0])         # (ts_ms, value), the newest row that is not null
print(r[2], r.status.tolist())   # None for a series with no row; status says NOTFOUND or DENIED
```

`r[i]` is `(ts, value)`, `(ts, None)` for a null row (only with `with_nulls=True`, which gives the newest row
whether null or not), `None` when the series has no row (before `end`, which is exclusive), and raises
`NotFoundError` or `DeniedError` for a missing or denied series; a user without `read` on a series cannot tell
whether it exists. `r.ts`, `r.values` and `r.kind` are numpy arrays over all of them.

## Many queries at once

Each call into the module costs a few microseconds of Python time, and
Python runs one thread at a time. With hundreds of thousands of small
queries a second, that becomes the limit. The `_many` calls take a whole
list of queries in one call and run them in parallel on every CPU, with
Python out of the way: one Python thread then does as much as many.

```python
import numpy as np
import tsdb_client

login = dict(user="admin", password_file="/tmp/tsdb-demo/password")  # as for Client
with (
    tsdb_client.Client("127.0.0.1", 7070, **login) as client,
    tsdb_client.Pool("127.0.0.1", 7070, connections=4, **login) as pool,
):
    t0 = 1_700_000_000_000
    ts = t0 + np.arange(1440, dtype=np.int64) * 60_000  # one row a minute for a day
    pumps = [client.series(f"pump{i}.flow") for i in range(3)]
    pool.insert_many([(s, ts, np.full(1440, i + 1.0, dtype=np.float32)) for i, s in enumerate(pumps)])

    # the first hour of every pump: one (timestamps, values) pair per query
    for i, (t, v) in enumerate(pool.query_raw_many(pumps, t0, t0 + 3_600_000)):
        print("raw  ", f"pump{i}", len(t), v.sum())

    # hourly buckets of every pump, then numpy over all of them at once
    hours = pool.query_agg_many(pumps, t0, t0 + 86_400_000, 3_600_000)
    print("hours", len(hours), len(hours[0]), hours.buckets.sum.sum())
```

`start`, `end` and `interval_ms` are one number for every query or a list
(or numpy array) with one per query. The answers come back in the order
of the queries. If queries fail, the call raises the error of the first
failing one, and `err.index` says which one it was (it is `None` for
errors of the one-query calls). Every entry before it has run; later
ones may have run too.

The call copies your arrays once, before it lets go of Python, so other
Python threads keep running while it works, and changing an array from
another thread during the call cannot hurt it. In `insert_many`, entries
for the same series are written in list order, so where two of them have
a row at the same time, the later entry counts as the newer one, as with separate inserts.

A `tsdb_client.Pool` has several connections to one server (by default one per CPU of this machine; the
example above opens 4) and runs the queries over all of them.

A connection that breaks is replaced on its next use. When the server
restarts, every connection is replaced: a query that failed because its
connection broke is sent once more on a new one, so queries keep working.
An insert is not sent again (the server may already have written it), so
the first insert after a restart can fail; send it again.

## High availability & clusters

`Client.connect_nodes("host1:7070,host2:7070", ...)` shuffles the node list and connects to the first node that
answers. When a server replies `ERR_UNAVAILABLE` or `ERR_MOVED`, `Client` waits (`retry_after`) or follows `MOVED`
within its retry budget (30 seconds by default; `set_retry(seconds)` changes it and `0` disables retries). When retries
are exhausted, `TsdbUnavailable` exposes `.entries`, `.retry_after`, and `.has_body`, while `TsdbMoved` exposes
`.moved`. `topology()`
returns the cluster's nodes and volume replicas (protocol 13), and `status()` returns the server's `key=value` status
text (superuser, protocol 13).

```python
import tsdb_client

with tsdb_client.Client.connect_nodes(
    "127.0.0.1:7070,127.0.0.1:7071", user="admin", password_file="/tmp/tsdb-demo/password"
) as c:
    c.set_retry(10.0)
    topo = c.topology()
    print(topo["generation"], len(topo["volumes"]))
```

## Series and tenant statistics

`series_stats(series, *, resident=False, ...)` returns per-series storage numbers from the granule index and memtables
(protocol 15; `resident=True` fills `resident_bytes`). `tenant_stats(prefixes=None, *, volumes=False, hot=0,
caller=False)` returns per-tenant storage and caller activity numbers (protocol 15).

```python
stats = c.series_stats([s], resident=False)
print(stats[0]["rows"], stats[0]["ts_bytes"] + stats[0]["value_bytes"])

tenants = c.tenant_stats(volumes=True, hot=5, caller=True)
for row in tenants["rows"]:
    print(row["prefix"], row["rows"])
```

## API documentation

Every class and method has a docstring, and `tsdb_client.pyi` gives editors
the same text with the types. Read them with Python's built-in `pydoc`:

```sh
/tmp/tsdb-venv/bin/python -m pydoc tsdb_client                       # in the terminal
/tmp/tsdb-venv/bin/python -m pydoc -w tsdb_client                    # writes tsdb_client.html
```

## Build and test

```sh
make                                                # in the repository root: builds build/tsdbd
cd client/python
/tmp/tsdb-venv/bin/pip install maturin pytest numpy # numpy is optional
VIRTUAL_ENV=/tmp/tsdb-venv /tmp/tsdb-venv/bin/maturin develop --release
/tmp/tsdb-venv/bin/python -m pytest tests
```

The tests start `../../build/tsdbd` (or `$TSDBD`) on free ports, with data
under `$TSDB_TEST_DIR` or the system temp directory. `maturin build
--release` makes a wheel.

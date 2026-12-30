# The change feed

The change feed lets a program follow every write of a database as it happens: to keep a copy somewhere else, to react
to new readings, or to forward them to another system. In tsdb 1.0 it works on embedded databases, standalone `tsdbd`,
read-only NFS followers (via durable `FEEDPOS` markers), and replicated or erasure-coded cluster volumes (including
optional `replica_ok` reads), with named server-side durable slots (`FEED_SLOT_CREATE` / `FEED_ADVANCE`, Protocol 19)
and the Apache Pulsar `TsdbSource` + mirror `TsdbSink` connector ([connectors/pulsar/README.md](../connectors/pulsar/README.md);
full design in [design-cdc.md](design-cdc.md)).

## Turn it on

The feed is off by default. Stop tsdbd, then:

```sh
tsdb /data/sensors feed enable --retention 24h --max-bytes 64G --min-free-pct 10
tsdb /data/sensors feed info
```

From then on tsdb keeps the log of the last writes instead of deleting it. The oldest part goes when it is older than
`--retention`, when a volume's log is larger than `--max-bytes`, or when the disk has less than `--min-free-pct` free.
Those are the defaults. The newest piece of the log always stays, and a volume that gets only large writes closes a piece
once a minute, so there a limit can be a minute late. `feed disable` turns the feed off and removes the kept log.

What it costs: the disk space of the kept log (large writes are kept as the files they were written to, and count in
`--max-bytes`), and one more `fdatasync` for each large insert, replace or delete. Small
writes cost nothing extra.

## Read it

A feed call blocks and calls your function for each event, so give it a connection of its own.

```python
import tsdb_client

# load() and save() are yours: one stored position per volume
def on_event(ev):
    if ev.kind == "rows":
        print(ev.name, ev.ts, ev.values)
    elif ev.kind == "delete":
        print(ev.name, "deleted", ev.start, ev.end)
    if ev.kind != "end":  # "end" brings no position
        save(ev.cursor.volume, bytes(ev.cursor))  # in the same transaction as what you did with the event
    return True                               # False stops the feed

with tsdb_client.Client("127.0.0.1", port=7070, user="reader", password_file="reader.pw") as c:
    stored = [tsdb_client.FeedCursor.from_bytes(b) for b in load()]  # of every volume; none at the first start
    c.feed(on_event, select=["prefix:plant1."], cursors=stored)
```

The same in the other languages: `tsdbc_feed` (C), `Client::feed` (Rust), `TsdbClient.feed` (Java), and `tsdb_feed_open`
/ `tsdb_feed_next` or the bindings' `feed` for an embedded database.

| event | meaning | what a copy does |
|---|---|---|
| rows | new rows of one series | write them, by the kind of series (below) |
| delete | [start, end) of a series was deleted | delete the range |
| retention | a series' limit changed (no series: the volume's default) | set the limit |
| drop | `tsdb_drop_before(end)` was called: old rows are gone | drop old rows too (below) |
| position | everything up to here was delivered; no change to the data | store the position |
| end | this volume's feed ended, with the reason | see below |

A replace is a delete followed by its rows. Rows that expire by retention are no events: apply the limit. Merges,
downsampling of old data and new series without rows are no events either.

How to write rows depends on the series. Each event says which kind it is:

| kind of series | how | the same event twice |
|---|---|---|
| unique timestamps (`series_flags` has `TSDB_SERIES_UNIQUE_TS`) | a row replaces the row with the same time | no harm |
| the default: a time may have several rows | add the rows, replace nothing | adds them twice: must not happen |
| counter (the value type) | add the rows; those of one time are summed | counts twice: must not happen |

After a drop, tsdb may still have rows before `end`: it drops whole partitions, and a partition is 1, 7, 28 or 364 days
long, depending on the series. A copy that must be equal has to query the time before `end` again.

## Positions

Every event has a position (a cursor, 24 bytes, the same in every language). **Each volume has its own**: store one per
volume, and pass all of them the next time. Then nothing is lost. A stream starts with a position of every volume, and
sends new ones about once a second, so you also have one for a volume that is quiet.

If your program dies between doing and storing, the same events come again with the same numbers. For series with unique
timestamps that does no harm. For the others, store the position in the same transaction as the rows, and skip an event
whose number is not above the stored one of its volume.

Where a volume without a position starts:

- You pass no position at all: at now, or with `from_oldest` at the oldest event still kept.
- You pass positions of other volumes: at its first event, since it was added while you were away. If its first events are no
  longer kept, it ends with `FEED_GONE`.

The feed of one volume can end while the others go on: the `end` event names the volume. Keep the position you stored of it
before, not the one in the `end` event. The call itself ends when the last one did.

| the feed ends with | why | what to do |
|---|---|---|
| `FEED_GONE` | the reader was away longer than the log is kept | copy that volume's data again, then follow it from the new position |
| `FEED_RESET` | the position is from another history: the feed was turned on again, a backup was restored, or the volume's storage was away and its log had to be written anew | the same |
| `INVALID` | the feed is off, the server is older than protocol 18, or a position is not one (such as that of an `end` event) | turn it on; upgrade; drop that position |
| `UNAVAILABLE`, an I/O error | the server stopped, or the connection was lost | connect again and go on from the stored position |
| `NOMEM` | the server already serves `--feed-streams` streams (64), or is out of memory | close one, or raise the limit |

To copy the data and then follow it without a gap:

1. Start the feed without a position, store the first position of each volume, and stop it.
2. Copy the series with ordinary queries.
3. Start the feed from the stored positions.

Rows written during step 2 can be both in the copy and in the feed. For series with unique timestamps that does no harm, and
once the events have caught up the copy equals the original. For the other series, stop the writers from step 1 until step
2 is done, or let the copy start empty: turn the feed on before the first row is written and read `from_oldest`.

**After restoring a backup** of the database directory, run `tsdb DIR feed new-id` before tsdbd starts, so that readers
that saw the lost writes start again instead of going on from a number that now means something else.

## Rights

A reader needs `read` on the series. Without any selection it gets every series it may read; the others are left out. The
rights are checked for each record, so a grant or a revoke takes effect on a running feed. A drop and a volume's default
retention concern every series and are sent to every reader.

## Watch it

`tsdb DIR feed info` shows for each volume the limits, the floor (events up to it are gone) and the size of the kept log
(from a running server it includes the files of large writes that only the feed still keeps).
`feed_info` of a client gives the same from a running server, and the newest event: a reader is behind when the event
it stored is lower. The metrics are in
[metrics.md](metrics.md) (`tsdb_feed_*`).

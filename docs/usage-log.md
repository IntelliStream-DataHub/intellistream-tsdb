# The usage log

`tsdbd --usage-log DIR` writes down what every tenant used: requests, network traffic, rows and bytes read, rows written,
what is stored, and who sent which request. It is a plain text file with one JSON object per line. It is off by default.

A *tenant* is a prefix of series names, such as `acme/` ([design-stats.md](design-stats.md), section 2.1, says where the list
of tenants comes from). Two rules decide what counts for whom:

- **Requests, traffic, scans and rows written count for the user's tenant.** A user belongs to a tenant when the user's
  *name* starts with the prefix **and** all the user's grants are under it: `acme/app` with grants on `prefix:acme/` is in
  `acme/`. A superuser, a user named `app`, or `acme/app` with one grant outside `acme/` is in none: what they do counts for
  `"(none)"`. Give every tenant users of its own, named with its prefix.
- **Storage counts for the series' tenant**: the one whose prefix the series name starts with, whoever wrote it.

## Turning it on

```sh
tsdbd --dir /var/lib/tsdb/data --usage-log /var/lib/tsdb/usage
```

| option | key | default | |
|---|---|---|---|
| `--usage-log DIR` | `usage.log.dir` | off | the directory; tsdbd makes it (its parent must exist) |
| `--usage-log-interval-s N` | `usage.log.interval` | 60 s | how often every tenant gets a line of counters |
| `--no-usage-log-events` | `usage.log.events = false` | events on | leave out the line per request |

- Every server needs a directory of its own. A second server on the same directory refuses to start, and so does a server
  that cannot write there.
- In a cluster, turn it on for **every** member: each one writes a part of the whole.
- The shipped systemd units only let tsdbd write under `/var/lib/tsdb`. For another place, add a `ReadWritePaths=` line.
- `--no-stats` and the usage log do not go together. With `--no-auth` nobody logs in, so every request counts for `"(none)"`.

## The files

`DIR/usage-YYYYMMDD.jsonl`, one per UTC day, readable by the owner only. tsdbd never deletes one: move or remove old days
yourself. It is safe to read a file while tsdbd writes it: take whole lines (up to the last newline) and go on from there
later. Lines that are in the file are never changed or taken back.

A line per request is about 300 bytes: 1,000 requests a second make about 27 GB a day. `--no-usage-log-events` leaves only the
lines per interval (about 1 KB per tenant and interval).

## A line per tenant and interval: `"kind":"interval"`

```json
{"schema":1,"kind":"interval","cluster_id":"a4e0...","node_id":0,"boot_id":"93c1f0a2b7d4e865","role":"writer","seq":17,
 "period_start_ms":1764950400000,"period_end_ms":1764950460000,"tenant":"acme/",
 "req":{"query":12,"insert":3,"delete":0,"admin":0,"other":2,"latest":4,"lttb":0,"twa":0,"multi":1,"multi_sub":100,
        "err_invalid":0,"err_notfound":0,"err_io":0,"err_other":0,"denied_req":0,"denied_series":0,"failed_logins":0},
 "net":{"rx_bytes":40211,"tx_bytes":1902231},
 "scan":{"rows_decoded":420000,"rows_stats":0,"rows_memtable":120,"bytes_read":610233,"result_rows":90112,"query_us":5120},
 "ingest":{"rows":30000,"bytes":40100,"replace_rows":0,"replace_bytes":0},
 "storage":{"authoritative":true,"series":40,"active_1h":38,"rows":9000000,"compressed_bytes":11000000,
            "raw_bytes":108000000,"resident_bytes":4000000},
 "conn":{"current":2,"peak":5}}
```

(It is one line in the file.)

**The counters are what happened in the period.** Add them up over all lines of a tenant, over all servers, and you have
the total: every request, byte and row is in exactly one line. A tenant that did nothing and stores nothing gets no line.

| field | |
|---|---|
| `cluster_id`, `node_id` | the cluster and the member; on a server of its own the database's id and 0 |
| `boot_id` | another one at every start of the server |
| `seq` | counts up within a `boot_id`. (`boot_id`, `tenant`, `seq`) names a line; it may skip numbers |
| `tenant` | the prefix, or `(none)`. A prefix that is not UTF-8 has its bad bytes replaced, and its exact bytes in `tenant_hex` |
| `req.query` ... `req.other` | the requests by kind. `latest`, `lttb`, `twa` and `multi` are part of `query`; `multi_sub` is the series that the `multi` requests named |
| `req.err_*`, `denied_*` | the requests (and series of a `multi`) that were answered with an error |
| `net` | the bytes of requests read and of replies given to the connection, frame heads included, not what TCP adds. A reply to a connection that has gone is not counted |
| `scan` | what the queries read. `rows_stats` were answered from the index without reading them, `bytes_read` are the compressed bytes that were. A request that was refused has read nothing |
| `query_us` | how long the queries took, waits for a slow client included. It is not CPU time |
| `ingest` | rows and request bytes of inserts; `replace_*` those of range replaces |
| `events_dropped` | only when there are some: requests whose event line was left out (below) |
| `conn` | connections of the tenant's users at the end of the period, and the most at one time |

### Storage

`storage` is not a difference but the state at the end of the period. `compressed_bytes` is what one copy takes on disk,
without replicas and without erasure coding's parity; `raw_bytes` is the same data uncompressed.

- Use only lines with `"authoritative":true`. It is false on a follower or a `--read-only` server (`"role":"reader"`, the data
  is another server's), while the server still counts after a start, and in a member's last lines before it stops. Keep
  the last authoritative value until the next one.
- **On a server of its own**, take the newest line.
- **In a cluster** a member reports the volumes it *leads*, so the newest lines of all members add up to the cluster. The line
  also lists them one by one:
  `"volumes":[{"volume":1,"epoch":4,"series":40,"active_1h":38,"rows":...,"compressed_bytes":...,...}]`.
  When a volume moves to another leader, both may name it for a period: take each volume from the line with the highest
  `epoch`.

## A line per request: `"kind":"event"`

```json
{"schema":1,"kind":"event","cluster_id":"a4e0...","node_id":0,"boot_id":"93c1f0a2b7d4e865","seq":90211,
 "ts_ms":1764950412345,"tenant":"acme/","user_id":"acme/app","op":"QUERY","status":0,"elapsed_us":812,
 "bytes_read":31022,"rows_decoded":8192,"result_rows":3600,"ingested_rows":0,"net_rx_bytes":33,"net_tx_bytes":43222}
```

- `op`: `QUERY`, `QUERY_LATEST`, `QUERY_LTTB`, `QUERY_TWA`, `QUERY_MULTI`, `INSERT`, `REPLACE`, `DELETE`, `RETENTION`, `ADMIN` or
  `OTHER`. Logins have no event (their bytes are in the interval, so its `net` is a little more than the events').
- `status`: 0, or the error as a negative `TSDB_ERR_*` number. -110 is a write whose outcome is unknown (the connection was closed);
  -8 a request whose client had gone before the answer.
- `elapsed_us`: from the start of the work to the answer, waits included. It is not CPU time.
- `seq` counts up within a `boot_id`, over all tenants.
- In a cluster the event is written by the member the client is connected to, also when another member did the work.

Events are best effort, the intervals are exact. A request never waits for the log. When events come faster than the disk
takes them (more than 131,072 waiting), or when less than 5% (at most 10 GB) of the file system is free, events are left out and counted in
`events_dropped` of their tenant. Use the intervals for totals and the events to look into them.

## What a failure can cost

| what happens | what is lost |
|---|---|
| a clean stop | nothing |
| a write fails, the disk is full | nothing: the counts wait and come in a later line with a longer period. Up to 131,072 events wait as well |
| `kill -9`, a crash, a power cut | the counts since the last interval (60 s by default). A half-written last line is cut off at the next start |
| the directory hangs (a network mount) | requests go on. A stop of the server waits 5 seconds and gives up what was not written |
| the clock is set back or forward | nothing: the periods keep their real length, their time of day jumps with the clock |

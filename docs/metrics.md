# Prometheus metrics

`tsdbd --metrics-port 9170` serves `GET /metrics` in the Prometheus text format (0.0.4) on a port of its own.
It is off by default and binds to `--listen` unless `--metrics-bind ADDR` says otherwise (or `127.0.0.1` when
`--metrics-ui` is enabled without `--metrics-bind`). Unlike the main port it
has no login, so Prometheus can scrape it as it is: bind it to a trusted interface. It shows counts for the whole
server and per volume, never user names, series names or values; the per-volume gauges name each volume's
directory (`path`), so with a volume per tenant whoever reaches the port sees each tenant's volume path, rows and
bytes on disk. `--metrics-port auto` takes a port the kernel
chooses, which `--port-file` reports as its third number (for tests that must not compute a port).

```yaml
scrape_configs:
  - job_name: tsdb
    static_configs: [{targets: ["db1:9170"]}]
```

The endpoint runs on one thread, apart from the event loop and the workers. A scrape reads atomic
counters and takes the part-list lock of each volume briefly; it never runs a query. A client that
sends a request slowly, or not at all, is dropped after 2 seconds; a request head over 4 KB gets 431;
only `GET` and `HEAD` of `/metrics` are answered (404, 405 and 400 otherwise); every connection closes
after one reply. On cluster gateway or coordinator nodes (`--cluster` with `compute` or `coordinator` in `--role`, or
`--witness`), adding `--metrics-ui` (`metrics.ui = true`) also serves a self-contained single-page cluster and disk
health monitoring dashboard at `/` (`/ui`, `/index.html`) backed by `GET /api/cluster` (read-only operational metadata
only, no secrets or series names; these requests do not increment `tsdb_metrics_scrapes_total` or
`tsdb_metrics_rejected_total`) and defaults `--metrics-bind` to `127.0.0.1` when unset. When 64 connections wait for their request, the oldest is closed to make room, so a crowd
of idle connections cannot keep a real scraper out. None of this touches the main port. Without `--metrics-port` the server's counting hooks return at once
(one predictable branch per call). A reply has one 1 s budget for header and body together. A bad
`--metrics-port` value, or a port that cannot be bound or a thread that cannot start, stops tsdbd at startup.
Every request op has a name in the `op` label; an op number the server does not know counts as `other`
(test_server fails when `tsdb_protocol.h` gains an op that `server/metrics.c` does not name).

Counters count from the start of the process. Per-volume metrics carry `volume` (0 is the root
directory) and `path`.

| metric | type | meaning |
|---|---|---|
| `tsdb_build_info{version,build,simd,cpu_level}` | gauge | always 1; `version` is the release (e.g. 0.11.0), `build` the git describe of the build; `cpu_level` is `native`, or the codec level of a portable build |
| `tsdb_io_backend_info{backend}` | gauge | `io_uring`, `epoll`, or `none` (on `--role storage` and `--role coordinator` nodes, which run no client event loop) |
| `tsdb_role_info{role}` | gauge | `writer`, `read-only`, `follower`, `storage` (cluster `--role storage` nodes), or `coordinator` (cluster `--role coordinator` / `--witness` nodes) |
| `tsdb_start_time_seconds` | gauge | Unix time of the start |
| `tsdb_clock_unsynchronized` | gauge | 1 when the local kernel clock reports unsynchronized (`adjtimex` `STA_UNSYNC` or `TIME_ERROR`), else 0 (exported on every Linux server; omitted where unavailable) |
| `tsdb_clock_max_error_seconds` | gauge | local kernel clock maximum error bound in seconds (`adjtimex` `maxerror`; exported on every Linux server; omitted where unavailable) |
| `tsdb_rows` | gauge | rows in parts on disk (merges drop overwritten ones later) |
| `tsdb_disk_bytes` | gauge | size of the part files |
| `tsdb_parts`, `tsdb_partitions`, `tsdb_granules` | gauge | parts, time partitions with parts, granules |
| `tsdb_memtable_rows` | gauge | rows in memtables, not yet in parts |
| `tsdb_merges_total`, `tsdb_merged_rows_total` | counter | merges finished, rows they wrote |
| `tsdb_merging_parts` | gauge | parts a running merge reads now (0: no merge running) |
| `tsdb_wal_bytes_total`, `tsdb_wal_syncs_total` | counter | WAL bytes written, WAL `fdatasync`s (0 with `--no-fsync`) |
| `tsdb_broken_parts` | gauge | parts found damaged: by a follower (left out of its view), or by a writer whose merge, retention drop or rate measurement found an index changed since its open (a barrier for merges, never merged or dropped itself; the next open refuses it), or whose merge could not decode a granule of the part (payload damaged: a barrier, kept in memory only) |
| `tsdb_pinned_index_bytes` | gauge | heap bytes the listed parts' index copies take with `--pin-index` (about 32 to 51 per granule; 0 without it). Parts already replaced by a merge but still read by a query keep their copy until that query ends, and are not counted |
| `tsdb_logical_bytes` | gauge | what the rows in parts would take uncompressed: rows x (8 + width of the series' type); with `tsdb_disk_bytes` it gives the compression ratio. All the statistics families below are 0 with `--no-stats` |
| `tsdb_ts_bytes`, `tsdb_value_bytes`, `tsdb_index_bytes`, `tsdb_other_bytes` | gauge | where the part bytes go: compressed timestamps, compressed values, granule index entries, and headers, footers, tombstones and the fixed part of each index |
| `tsdb_stats_parts_counted`, `tsdb_stats_parts_listed` | gauge | parts the statistics sweeper has counted, and parts listed: the five numbers above are exact once the two are equal (they differ for a moment after a flush or merge, or for a while after the open of a large database) |
| `tsdb_stats_ring_overflows_total`, `tsdb_stats_cpu_seconds_total` | counter | part events the sweeper's ring dropped (it then compared its records with the part list: still exact, just later), and the CPU time of the sweeper thread |
| `tsdb_failed` | gauge | 1 once the volume is fail-stopped: writes return IO errors; alert on it. A root failure, a failure on a volume outside `--health-domain` and not in a cluster, or an unreported failure exits tsdbd; volumes under `--health-domain` recover in place and cluster volumes are quiesced while tsdbd keeps serving other volumes |
| `tsdb_lossy_series` | gauge | number of series on this volume whose active (newest) compression setting is opt-in lossy (0 when every series is lossless) |
| `tsdb_volume_diverged` | gauge | 1 while the volume is DIVERGED (its DIVERGED file, written when a settled copy failed its digest or a cold apply met a part above Z, or an outage reopen that found acknowledged data gone): refused with UNAVAILABLE (DIVERGED), out of a cluster volume's ISR (`LOCAL_FAULT`), until an operator acts (`tsdb DIR volume diverged`; `--clear` is refused on cluster volumes — use `tsdb cluster replica reset` to rebuild the replica); alert on it |
| `tsdb_follow_errors_total`, `tsdb_follow_refresh_age_seconds` | counter, gauge | followers only: failed refreshes, and time since the last good one (the age of the follower's refresh, not of the writer's data: a stopped writer leaves it near 0) |
| `tsdb_queries_total` | counter | outermost queries the engine ran, all volumes (a QUERY_MULTI counts once). 0 with `--no-stats`; the `tsdb_query_*_total` families too |
| `tsdb_query_rows_total{source}` | counter | rows queries covered: `decoded` (granules decoded), `stats` (answered from granule statistics), `memtable` |
| `tsdb_query_granules_total{source}` | counter | granules queries covered: `decoded` or `stats` |
| `tsdb_query_bytes_read_total`, `tsdb_query_parts_total`, `tsdb_query_result_rows_total`, `tsdb_query_engine_seconds_total` | counter | compressed bytes decoded, parts touched, rows or buckets returned, wall time inside the engine's queries |
| `tsdb_major_faults_total` | counter | major page faults of the server process (`getrusage`): reads of mapped parts that went to storage |
| `tsdb_requests_total{op}` | counter | requests handled, by operation (`insert`, `query_raw`, `query_buckets`, ...) |
| `tsdb_inserted_rows_total` | counter | rows in successful insert requests |
| `tsdb_multi_series_total` | counter | series answered by many-series requests (QUERY_MULTI, `op="query_multi"` in the request counters) |
| `tsdb_multi_deferred_total` | counter | series of such requests too large to hold ahead of their turn, run again at it (streaming); a high rate next to `tsdb_multi_series_total` means the requests are mostly large series |
| `tsdb_feed_streams` | gauge | change feed streams (FEED_SUBSCRIBE) being served; one more than `--feed-streams` is refused |
| `tsdb_feed_events_total`, `tsdb_feed_rows_total` | counter | change feed events sent to subscribers, and the rows in them |
| `tsdb_latest_series_total{volume,path,how}` | counter | series QUERY_LATEST (and `tsdb_latest`) answered, per volume: `how="table"` from the latest table, `how="search"` by a search of the parts. A high `search` share means entries still unknown (see `tsdb_latest_unknown`), `WITH_NULLS` or as-of requests, or a volume the budget capped |
| `tsdb_latest_floor_reads_total{volume,path}` | counter | table entries read as unknown below a `tsdb_drop_before` floor (answered by a search) |
| `tsdb_latest_fills_total{volume,path,result}` | counter | the warmer's batches: `stored`, or `refused` (a write section ran after its cut; the next round tries again) |
| `tsdb_latest_unknown{volume,path}` | gauge | table entries still to fill; falls to 0 after a restart as the warmer works. Lookups of these ids are searches until then |
| `tsdb_latest_table_bytes{volume,path}` | gauge | memory the volume's latest table takes (16 bytes a series, in pages) |
| `tsdb_latest_budget_capped{volume,path}` | gauge | 1 when `--latest-cache` refused the volume a page: ids beyond it are answered by a search. Alert on it |
| `tsdb_request_errors_total{code}` | counter | replies with an error status: `io`, `invalid`, `notfound`, ...; `denied` is a request for series or operations the user holds no right on, `auth` a failed login or a request before login |
| `tsdb_logins_total{result}` | counter | login attempts: `ok`; `failed` (a wrong password, an unknown user or a malformed exchange: they are not told apart); `timeout` (not logged in within `--login-timeout`); `refused` (another request, or a message over 4 KiB, before login) |
| `tsdb_query_duration_seconds{op}` | histogram | time a worker spent on a query request (0.5 ms to 30 s), up to handing the reply to the kernel, so a slow client taking a large result adds to it |
| `tsdb_connections`, `tsdb_connections_max` | gauge | open connections on the main port, and the limit |
| `tsdb_connections_accepted_total`, `tsdb_connections_rejected_total` | counter | accepted, and closed at once for the limit |
| `tsdb_workers`, `tsdb_workers_busy` | gauge | worker threads (extras start for slow clients), and those running a request |
| `tsdb_request_memory_bytes`, `tsdb_request_memory_limit_bytes` | gauge | memory of requests received and not yet run (with large receive buffers and packed inserts being unpacked), and `--max-request-memory` |
| `tsdb_metrics_scrapes_total`, `tsdb_metrics_rejected_total` | counter | this endpoint: scrapes answered, requests refused or timed out |
| `tsdb_fwd_frames_total{peer}`, `tsdb_fwd_bytes_total{peer}` | counter | cluster only: requests this server forwarded to the member (`peer`, its node id) that leads their volume, and their bytes with the envelope (`--forward`) |
| `tsdb_snapshot_total{event}`, `tsdb_snapshot_bytes_total{dir}`, `tsdb_snapshot_last_seconds` | counter, counter, gauge | cluster only: snapshot transfers of replicated volumes (`event`: asked, sent, received, refused_space, failed, busy, installed, refused_stale: a copy not installed because its P is at or below the receiver's log end or its epoch below the receiver's fence), the bytes of their files sent and received, and the seconds of the last one received from request to last file (STATUS `snap.*`) |
| `tsdb_peer_links{kind,check}` | gauge | cluster only: the peer link connections of this server up now, by link kind (`log`, `bulk`, `fwd`, `fwdq`, `snap`, `chunk`, `chunkb`, `chunkr`) and the frame check they run (`none`, `header`, `full`: `--peer-check`, the stronger end's level; the metadata link keeps its HMAC); STATUS prints the same as `peer links KIND: none N header N full N tcp N rdma N` |
| `tsdb_peer_links_transport{kind,transport}` | gauge | cluster only: the peer link connections of this server up now, by link kind and transport (`tcp` or `rdma`) |
| `tsdb_peer_rdma_fallbacks_total{reason}` | counter | cluster only: RDMA peer link upgrade fallbacks and declines by reason (`not_built`, `off`, `kind`, `subnet`, `pool`, `qp`, `timeout`, `auth`, `qp_error`, `backoff`, `bad`) |
| `tsdb_peer_rdma_credit_stalls_total` | counter | cluster only: times an RDMA peer link write stalled waiting for a peer data credit |
| `tsdb_peer_rdma_rnr_retries_total` | counter | cluster only: RDMA peer link completions failed with receiver-not-ready retry exceeded |
| `tsdb_peer_rdma_qp_errors_total` | counter | cluster only: RDMA peer link queue pair completion or state-transition errors |
| `tsdb_volume_young_margin{volume}`, `tsdb_volume_settled_margin{volume}`, `tsdb_volume_settled_state{volume,state}` | gauge | cluster only, per cluster volume from the metadata copy (design-cluster-data.md E15, E24): the losses an acknowledged row survives now (in-sync replicas minus one; no row for a shared volume, whose candidates see one storage and hold no copies); for an erasure-coded volume the losses its settled objects survive (stripe positions present minus k; negative: settled reads short of positions) and 1 for the state of its settled tier (`state`: ok, unavailable: fewer than k positions present, corrupt: a settled read answered CORRUPT on this server since it started, lost: more than m positions on members declared destroyed). A position counts as present while its member is up in the metadata copy: the members, not their chunk stores, so a member whose store failed or came back empty still counts until the leader reports per-object positions (a later release). A member cut off from the metadata group reports its last copy: read the metadata leader's numbers (STATUS `cluster.applied` says how far each copy is). Alert on a margin of 0 and on any state but ok (STATUS `vol.<n>.young_margin`, `settled_margin`, `tier`). `tsdb_volume_margins_missing` 1: a scrape could not list them (out of memory) |
| `tsdb_snapshot_install_last_seconds` | gauge | cluster only: the last snapshot installed, seconds from the end of its transfer to the volume handed back to be opened (STATUS `snap.install_last_s`) |
| `tsdb_fwd_hop_seconds{peer,quantile}` | summary | cluster only: time from a forward's send to its reply, p50 and p99 of every forward since the server started (cumulative, not a window); STATUS shows the same per peer (`peer.<id>.fwd.*`) |
| `tsdb_chunk_reads_total{peer}`, `tsdb_chunk_read_hedges_total{peer}`, `tsdb_chunk_read_avoids_total{peer}`, `tsdb_chunk_decoded_cells_total{peer}`, `tsdb_chunk_read_avoid{peer}` | counter, counter, counter, counter, gauge | cluster only, per storage peer (design-cluster-data.md E31): chunk cell read requests sent, hedged reads launched when a peer exceeded its hedge timer (`2 * p99` clamped to `[20, 500]` ms, capped at 5% of reads per peer), cell reads decoded around a peer while it was in `read-avoid` (8 timeouts in 10 s -> 30 s avoid), cells decoded from other stripe positions in place of that peer, and 1 while that peer is in `read-avoid` |
| `tsdb_pace_rate_bytes_per_second{dir}`, `tsdb_pace_halved`, `tsdb_pace_bytes_total{dir,class}` | gauge, gauge, counter | cluster only (R9, design-cluster-data.md E13, design-cluster.md §8.4): current effective rebuild/balance pace rate in bytes/s by direction (`send`, `recv`; 0 when unlimited at margin 0), 1 while non-emergency pacing is halved because 1-minute query p99 or WAL sync p99 exceeds twice its 1-hour median, and total bytes paced by direction and margin class (`margin0`, `margin1`, `margin2plus`, `balance`) |

### Local tier metrics (single server, R15)

When a standalone server opens a database with a local settled tier (`TIERS`), `/metrics` also emits twelve tier families (omitted on standalone servers without a tier, and in cluster mode):

| metric | type | meaning |
|---|---|---|
| `tsdb_tier_bytes{store,use}` | gauge | filesystem bytes of each open local tier store (`store` is the 0-based store index; `use` is `used`, `free` (unprivileged available), or `total`; omitted for DOWN stores). Regular chunk puts stop when integer fill percent (floor of `used * 100 / total`) exceeds 95%; `dist/alerts/tsdb.rules.yml` (`TsdbTierFull7d`) alerts when the 1-day growth slope projects reaching 95% within 7 days |
| `tsdb_tier_settles_waiting` | gauge | number of tiered volumes currently waiting to settle because a tier store is down, above 95% full, or the tier is halted |
| `tsdb_tier_store_state{store}` | gauge | local tier store state (0-based store index): `0` up, `1` missing, `2` other_id, `3` damaged, `4` ioerr, `5` replacing, `6` stalled; `TsdbTierStoreDown` alerts on any DOWN state (`!= 0` and `!= 5`) |
| `tsdb_volume_full{volume}` | gauge | `1` while the tiered volume is FULL (volume filesystem integer fill percent `>= young_high_pct`, 90% default; clears below `young_high_pct - 2`), refusing inserts, appends, and non-empty replaces with `UNAVAILABLE` (`TSDB_WHY_FULL`) while deletes and drops pass; `TsdbInsertsRefusedFull` alerts on `== 1` |
| `tsdb_tier_salvaged_parts_total` | counter | lost erasure-coded `.ec` parts retired by local tier salvage past `m` `LOST` stores (E15, §15.7) |
| `tsdb_tier_salvaged_rows_total` | counter | upper-bound raw rows lost in erasure-coded parts retired by local tier salvage (sum of `rows` from the intact local `.ec` indices) |
| `tsdb_tier_scrub_chunks_checked_total{store}` | counter | total local tier chunks verified by background scrub per store (0-based store index; persisted across restarts in `<store>/SCRUB`) (E25, §15.7) |
| `tsdb_tier_scrub_damaged_total{store}` | counter | total damaged local tier chunks detected by background scrub per store (repaired, unrepairable, or failed) (E25, §15.7) |
| `tsdb_tier_scrub_repaired_total{store}` | counter | total damaged local tier chunks repaired from surviving positions by background scrub per store (E25, §15.7) |
| `tsdb_tier_scrub_unrepairable_total{store}` | counter | total damaged local tier chunks that could not be repaired (`--single-copy` report-only stores or objects past redundancy) per store (E25, §15.7) |
| `tsdb_tier_scrub_age_seconds{store}` | gauge | seconds since the start of the last completed scrub pass (or first pass start) for each local tier store (E25, §15.7) |
| `tsdb_tier_scrub_oldest_age_seconds` | gauge | maximum scrub pass age in seconds across all active UP local tier stores (oldest unscrubbed object/pass) (E25, §15.7) |

Alert rules for these metrics (`TsdbTierFull7d`, `TsdbTierStoreDown`, `TsdbInsertsRefusedFull`,
`TsdbTierScrubUnrepairable`, `TsdbTierScrubOverdue`) ship in `dist/alerts/tsdb.rules.yml`; see [tier.md](tier.md) for
setup and runbooks.

### Cluster metrics (R14, P4 alerts)

In cluster mode (`tsdbd --cluster`), `server/creport.[ch]` exposes cluster health, Raft, member, per-held-volume, and chunk-store metrics from immutable snapshots taken without holding cluster locks across rendering. Standalone servers (`!cluster_on`) omit all of these families.

Gauges for volumes this server does **not** hold (not listed in the volume's replica set) are **absent**, never emitted as 0.

| metric | type | meaning | useful expression / P4 alert |
|---|---|---|---|
| `tsdb_cluster_raft_term` | gauge | current metadata Raft term known to this server | `changes(tsdb_cluster_raft_term[15m]) > 2` (frequent elections) |
| `tsdb_cluster_raft_leader` | gauge | 1 while this server is the metadata Raft leader, else 0 | `sum(tsdb_cluster_raft_leader) != 1` (split or leaderless group) |
| `tsdb_cluster_raft_commit_lag` | gauge | metadata Raft entries committed ahead of this server's applied index | `tsdb_cluster_raft_commit_lag > 100` (slow metadata apply) |
| `tsdb_cluster_raft_quorum` | gauge | 1 while metadata Raft quorum holds from this server's view (leader holds check-quorum lease, or non-leader holds a valid read lease), else 0 | **P4 alert (`TsdbClusterQuorumLost`, page):** `tsdb_cluster_raft_quorum == 0` |
| `tsdb_cluster_member_state{node}` | gauge | cluster member state in the metadata copy: `0` up, `1` down, `2` draining, `3` out, `4` destroyed | `count(tsdb_cluster_member_state == 1 and on() tsdb_cluster_raft_leader == 1)` (members down) |
| `tsdb_cluster_peer_clock_offset_seconds{peer}` | gauge | estimated wall-clock offset of peer minus local clock in seconds from the minimum-RTT `HBS_CLOCK`/`HB_ACK` round-trip sample over the last 60 s (absent when stale or peer does not emit `HBS_CLOCK`; STATUS `peer.<id>.clock_offset_ms`) | **P4 alert (`TsdbClockOffset`, ticket):** `abs(tsdb_cluster_peer_clock_offset_seconds) > 1` |
| `tsdb_cluster_volume_role{volume}` | gauge | per held volume: this server's role: `1` owner (leader), `2` standby (in ISR), `3` follower (out of ISR or learner) | `sum by (volume) (tsdb_cluster_volume_role == 1) != 1` (missing or duplicate leader) |
| `tsdb_cluster_volume_epoch{volume}` | gauge | per held volume: current leadership epoch | `changes(tsdb_cluster_volume_epoch[15m]) > 1` (volume failovers) |
| `tsdb_cluster_volume_isr_size{volume}` | gauge | per held volume: current in-sync replica count | `tsdb_cluster_volume_isr_size < tsdb_cluster_volume_min_isr` (writes refused) |
| `tsdb_cluster_volume_min_isr{volume}` | gauge | per held volume: configured `min_isr` | `tsdb_cluster_volume_isr_size - tsdb_cluster_volume_min_isr` (ISR headroom) |
| `tsdb_cluster_volume_replicas{volume}` | gauge | per held volume: target log replica count (excluding learners and in-flight move replacements) | **P4 alert (`TsdbVolumeYoungMarginDegraded`, ticket):** `tsdb_cluster_volume_young_margin < tsdb_cluster_volume_replicas - 1` |
| `tsdb_cluster_volume_ec_m{volume}` | gauge | per held volume: minimum active erasure-coding parity count `m` across live/converting/mixed EC geometries (`0` when no EC geometry is active) | **P4 alert (`TsdbVolumeSettledMarginDegraded`, ticket):** `tsdb_cluster_volume_settled_margin < tsdb_cluster_volume_ec_m` |
| `tsdb_cluster_volume_young_margin{volume}` | gauge | per held volume: young-tier fault-tolerance margin (`isr_size - 1`; omitted for shared volumes) | **P4 alert (`TsdbVolumeYoungMarginZero`, page; `TsdbVolumeYoungMarginDegraded`, ticket):** `tsdb_cluster_volume_young_margin <= 0` |
| `tsdb_cluster_volume_settled_margin{volume}` | gauge | per held EC volume: settled-tier fault-tolerance margin (`present stripe positions - k`; omitted for non-EC volumes) | **P4 alert (`TsdbVolumeSettledMarginZero`, page; `TsdbVolumeSettledMarginDegraded`, ticket):** `tsdb_cluster_volume_settled_margin <= 0` |
| `tsdb_cluster_volume_health{volume}` | gauge | per held volume: local health: `0` ok, `1` local_fault (fail-stopped or diverged), `2` domain_fault, `3` damaged (young-part or `.ec` file damage found by scrub), `4` recovering (installing a snapshot or waiting for its post-install reopen) | **P4 alert (`TsdbVolumeLocalFault`, page):** `tsdb_cluster_volume_health >= 1 and tsdb_cluster_volume_health <= 3` |
| `tsdb_cluster_volume_diverged{volume}` | gauge | per held volume: 1 while the volume is DIVERGED, else 0 | **P4 alert (`TsdbVolumeDiverged`, page):** `tsdb_cluster_volume_diverged == 1` |
| `tsdb_cluster_volume_lag_positions{volume}` | gauge | per held volume: replication lag in log positions (leader: written minus commit; replica: max(commit, written) minus applied) | `topk(5, tsdb_cluster_volume_lag_positions)` (most lagging replicas) |
| `tsdb_cluster_volume_lag_ms{volume}` | gauge | per held volume: replication lag duration in milliseconds (leader: commit stall or unacked peer age while `lag_positions > 0`; replica: active missing-file fetch wait while `lag_positions > 0`; 0 when caught up) | `tsdb_cluster_volume_lag_ms > 500` (approaching `isr_lag_ms`) |
| `tsdb_cluster_volume_unavailable{volume,why}` | gauge | per held volume: 1 while unavailable, labelled by reason (`no_owner`, `diverged`, `recovering`, `unreachable`, `lost`, `stuck`, `nfs_down`, ...); absent while available | **P4 alert (`TsdbVolumeUnavailable` / `TsdbVolumeLost`, page):** `tsdb_cluster_volume_unavailable == 1` |
| `tsdb_chunk_store_state{store}` | gauge | per local chunk store (0-based index): `0` up, `1` missing, `2` other_id, `3` damaged, `4` ioerr, `5` replacing, `6` stalled | `tsdb_chunk_store_state != 0 and tsdb_chunk_store_state != 5` (chunk store down) |
| `tsdb_cluster_out_guard_passed_total` | counter | times automatic member OUT proceeded past the mass-OUT guard bound (R9 D4) | **P4 alert (`TsdbOutGuardPassed`, page):** `increase(tsdb_cluster_out_guard_passed_total[1h]) > 0` |
| `tsdb_cluster_transfers_total{event}` | counter | planned leadership transfer events since process start (`started`, `done`, `timed_out`, `cancelled`, `fallback`, `balance`, `drain_timed_out`, `blind`, `ready`, `cuts`) | `increase(tsdb_cluster_transfers_total{event=~"timed_out|fallback|blind"}[15m]) > 0` |
| `tsdb_cluster_moves_total{event}` | counter | replica move lifecycle events since process start on the Raft leader (`started`, `done`, `cancelled`) | `increase(tsdb_cluster_moves_total{event="started"}[1h])` (replica move rate) |
| `tsdb_cluster_settles_total{result}` | counter | EC part settle outcomes since process start (`done`, `failed`, `abandoned`) | `rate(tsdb_cluster_settles_total{result="failed"}[15m]) > 0` |
| `tsdb_young_scrub_bytes_total{volume}` | counter | per held volume: total bytes verified by young-part and `.ec` scrub since process start (R12) | `sum(rate(tsdb_young_scrub_bytes_total[5m]))` (young-scrub throughput B/s) |
| `tsdb_young_scrub_parts_total{volume}` | counter | per held volume: total young and `.ec` parts verified by scrub since process start (R12) | `sum by (volume) (rate(tsdb_young_scrub_parts_total[15m]))` (parts scrubbed/s) |
| `tsdb_young_scrub_damaged_total{volume}` | counter | per held volume: total damaged young or `.ec` parts detected by scrub since process start (R12) | `increase(tsdb_young_scrub_damaged_total[24h]) > 0` (young-part rot detected) |
| `tsdb_young_scrub_age_seconds{volume}` | gauge | per held volume: seconds since the start of the last completed young-part scrub pass, or the first pass start (R12) | **P4 alert (`TsdbScrubOverdue`, warning):** `tsdb_young_scrub_age_seconds > 28 * 86400` (`2 * scrub_days`) |
| `tsdb_young_scrub_min_isr_held{volume}` | gauge | per held volume: 1 while a damaged replica stays in the ISR because leaving would drop below `min_isr`, else 0 (R12) | **P4 alert (`TsdbDamagedReplicaMinIsrHeld`, page):** `tsdb_young_scrub_min_isr_held == 1` |
| `tsdb_cluster_rebuild_bytes_done{volume}` | gauge | per held (or stripe-filling) volume: bytes completed so far by an active snapshot transfer, snapshot install (restarting from 0 as files are verified), or stripe fill on this server (0 when idle) | `tsdb_cluster_rebuild_bytes_done / clamp_min(tsdb_cluster_rebuild_bytes_total, 1)` (rebuild progress ratio) |
| `tsdb_cluster_rebuild_bytes_total{volume}` | gauge | per held (or stripe-filling) volume: total bytes expected by the active snapshot transfer or snapshot install, or bytes discovered so far while a stripe fill's OBJLIST pages are streaming (0 when idle) | `tsdb_cluster_rebuild_bytes_total - tsdb_cluster_rebuild_bytes_done` (rebuild bytes remaining) |
| `tsdb_cluster_rebuild_stalled{volume}` | gauge | per held (or stripe-filling) volume: 1 while an active snapshot or stripe rebuild has made no progress for 15 minutes (design-cluster-data.md §14.4), else 0 | **P4 alert (`TsdbRebuildStalled`, warning):** `tsdb_cluster_rebuild_stalled == 1` |
| `tsdb_settle_backlog_keys{volume}` | gauge | per held volume: partition keys currently due to settle and waiting on this server (0 when caught up or non-leader) | `sum(tsdb_settle_backlog_keys)` (cluster-wide settle queue) |
| `tsdb_settle_backlog_oldest_seconds{volume}` | gauge | per held volume: how long in seconds the longest-waiting partition key has waited past settle eligibility on this server, counted from the first look that found it waiting and never more than the age of its partition past its end plus the grace (rows backfilled into an old day do not read as an old wait; a restart or a change of leader starts the count over) (0 when `tsdb_settle_backlog_keys == 0`) | **P4 alert (`TsdbSettleBacklogOverdue`, warning):** `tsdb_settle_backlog_oldest_seconds > 7200` (`settle_wait_max_s`) |
| `tsdb_cluster_node_full` | gauge | 1 while this server is in FULL backpressure state (`fill_pct >= young_high_pct` with 2-point hysteresis, or any local fast disk FULL), else 0 (R9 E30, R13) | **P4 alert (`TsdbInsertsRefusedFull`, page):** `tsdb_cluster_node_full == 1` |
| `tsdb_cluster_full_refusals_total{volume}` | counter | per held volume: write requests refused before WAL append with `UNAVAILABLE` (`TSDB_WHY_FULL`) since process start (R9 E30) | **P4 alert (`TsdbInsertsRefusedFull`, page):** `rate(tsdb_cluster_full_refusals_total[1m]) > 0` |
| `tsdb_cluster_auto_resets_total{why}` | counter | automatic damage-heal actions and blocking episodes on the Raft leader since process start (`damaged`, `failed`, `leader_transfer`, `no_candidate`, `below_min_isr`) (R12 D8) | `increase(tsdb_cluster_auto_resets_total{why="failed"}[1h]) > 0` |
| `tsdb_cluster_heal_blocked{volume,why}` | gauge | on the Raft leader: 1 while automatic damage healing for `volume` is blocked, labelled by reason (`no_candidate`, `below_min_isr`); absent when not blocked (R12 D8) | **P4 alert (`TsdbDamageHealBlocked`, page):** `tsdb_cluster_heal_blocked == 1` |
| `tsdb_chunk_scrub_bytes_total{store}` | counter | per local chunk store (0-based index): total chunk bytes verified by background scrub since process start (R12) | `sum(rate(tsdb_chunk_scrub_bytes_total[5m]))` (chunk scrub throughput B/s) |
| `tsdb_chunk_scrub_chunks_total{store}` | counter | per local chunk store (0-based index): total chunks verified by background scrub since process start (R12) | `sum by (store) (rate(tsdb_chunk_scrub_chunks_total[15m]))` |
| `tsdb_chunk_scrub_damaged_total{store}` | counter | per local chunk store (0-based index): total damaged chunks (bad cell, header, sums, footer, or EIO) detected by scrub since process start (R12) | `increase(tsdb_chunk_scrub_damaged_total[24h]) > 0` (compare against `scrub_out_count`) |
| `tsdb_chunk_scrub_age_seconds{store}` | gauge | per local chunk store (0-based index): seconds since the start of the last completed whole chunk scrub pass, or the store's first pass start (R12) | **P4 alert (`TsdbScrubOverdue`, warning):** `tsdb_chunk_scrub_age_seconds > 28 * 86400` (`2 * scrub_days`) |
| `tsdb_chunk_scrub_reports_received_total{volume}` | counter | per held EC volume led by this server: `CHUNK_DAMAGED` reports received from storage servers since process start (R12) | `increase(tsdb_chunk_scrub_reports_received_total[1h])` |
| `tsdb_chunk_repairs_total{result}` | counter | cluster EC volume leader chunk repair outcomes since process start (`repaired`, `unrecoverable`, `unavailable`, `not_live`, `fenced`, `failed`, `dropped`) (R12) | **P4 alert (`TsdbChunkRepairUnrecoverable`, page):** `increase(tsdb_chunk_repairs_total{result="unrecoverable"}[24h]) > 0` |
| `tsdb_chunk_repair_bytes_total` | counter | total chunk bytes written by volume leader chunk repairs since process start (R12) | `rate(tsdb_chunk_repair_bytes_total[5m])` (repair write rate B/s) |
| `tsdb_chunk_repair_queue_depth` | gauge | number of damaged chunks currently queued or actively being repaired on this volume leader (R12) | `tsdb_chunk_repair_queue_depth > 0` (active repair backlog) |
| `tsdb_sfill_objects_total{method}` | counter | cluster EC builds only: settled objects written by the stripe fill worker on this storage server since process start, by fill method (`copied`: 1x copy from the previous UP holder; `decoded`: RS-decoded from k surviving holders) (R9) | `sum by (method) (rate(tsdb_sfill_objects_total[5m]))` |
| `tsdb_ec_cache_reopens_total{why}` | counter | EC volume cache reopens (`eccache_reopen_vol`) on this server since process start, by reason (`map`: stripe map/fill-state/redundancy change; `link`: stripe member `PL_KIND_CHUNK` link connected or reconnected) | `sum by (why) (rate(tsdb_ec_cache_reopens_total[5m]))` |
| `tsdb_disk_class_mismatch` | gauge | number of local `--disk` entries whose runtime `/sys` block-device class detection disagreed with the authoritative class at start (R13) | `tsdb_disk_class_mismatch > 0` (check kernel/controller class report) |
| `tsdb_disk_shared_device` | gauge | 1 while this server is running with `--allow-shared-device` (`cluster.allow.shared.device`), else 0 (R13) | `tsdb_disk_shared_device == 1` (should be 0 in production) |
| `tsdb_disk_state{store,class}` | gauge | per local `--disk` (`store` is the 32-hex store id, `class` is `nvme`, `ssd`, or `hdd`): live disk state: `0` up, `1` down (missing, probe stalled/errors, or chunk store EIO/ENOSPC), `2` out, `3` destroyed (R13) | **P4 alert (`TsdbDiskDown`, warning):** `tsdb_disk_state != 0` |
| `tsdb_disk_bytes{store,class,use}` | gauge | per local `--disk` (`store` is the 32-hex store id, `class` is `nvme`, `ssd`, or `hdd`, `use` is `young`, `retained`, `retired`, `local`, `index`, or `chunks`): sampled bytes on disk by use (sampled every 10 s off engine locks; emitted contiguously under the single `tsdb_disk_bytes` family alongside per-volume part-file sizes) (R13) | **P4 alerts (`TsdbFastDiskFilling`, warning; `TsdbChunkStoresFull7d`, warning; `TsdbNoRoomToRebuild`, page):** `sum by (store, class) (tsdb_disk_bytes{store=~".+",class=~"nvme|ssd",use!="chunks"}) / (tsdb_disk_size_bytes{class=~"nvme|ssd"} - ignoring(use) group_left tsdb_disk_bytes{store=~".+",class=~"nvme|ssd",use="chunks"}) >= 0.75`; cluster totals by use: `sum by (use, class) (tsdb_disk_bytes{store=~".+"})`; 7-day chunk fill prediction: `predict_linear(sum by (class) (tsdb_disk_bytes{store=~".+",use="chunks"})[1d:], 7 * 86400)` |
| `tsdb_disk_size_bytes{store,class}` | gauge | per local `--disk` (`store` is the 32-hex store id, `class` is `nvme`, `ssd`, or `hdd`): total filesystem capacity in bytes (R13) | **P4 alert (`TsdbNoRoomToRebuild`, page):** `sum by (class) (tsdb_disk_size_bytes) - sum by (class) (tsdb_disk_bytes{store=~".+"})` (free bytes by class) |
| `tsdb_chunk_fill_mark_bytes{store,class}` | gauge | per local chunk-serving `--disk` (same labels as `tsdb_disk_size_bytes`; log-only disks have none): the number of chunk bytes at which regular chunk puts stop on that disk, the cluster fill mark of its size (95% less the share of the largest rack or server: 81% on seven equal servers, 63% with three racks) and, on a disk shared with young data, at most its size less the young reserve (E50). Rebuilds and repairs may go on to 95% | **P4 alert (`TsdbChunkStoresFull7d`, ticket):** `sum by (job, class) (tsdb_chunk_fill_mark_bytes)` is what the 7-day projection of `tsdb_disk_bytes{use="chunks"}` is compared with |
| `tsdb_chunk_store_full{store,class}` | gauge | per local chunk-serving `--disk`: `1` while the disk is at its fill mark and refuses regular chunk puts (settles wait, the store stays UP), else `0`; a store that is `out` or `destroyed` is no longer listed (here, in `tsdb_chunk_fill_mark_bytes` and in `tsdb_disk_bytes`), so a full disk the operator took out stops raising the alert | **P4 alert (`TsdbChunkStoresFull7d`, ticket):** `max by (job, class) (tsdb_chunk_store_full) == 1` |
| `tsdb_volume_full{volume}` | gauge | per held cluster volume: `1` while the volume is FULL (`>= young_high_pct` on any ISR replica's disk or locally on a full disk, refusing inserts with `UNAVAILABLE` `TSDB_WHY_FULL`; clears below `young_high_pct - 2`), else `0` (R13) | **P4 alert (`TsdbInsertsRefusedFull`, page):** `tsdb_volume_full == 1` |
| `tsdb_disk_drain_bytes_left{store,class}` | gauge | per draining local chunk store (`store` is the 32-hex store id, `class` is `nvme`, `ssd`, or `hdd`): remaining chunk bytes to move locally onto another store of this server (0 once drain finishes) (R13) | `tsdb_disk_drain_bytes_left > 0` (active local store drain) |
| `tsdb_disk_drain_chunks_moved_total{store,class}` | counter | per draining local chunk store: total chunks moved locally off this store since process start (R13) | `rate(tsdb_disk_drain_chunks_moved_total[5m])` (local drain chunk rate) |
| `tsdb_disk_drain_no_space` | gauge | 1 while any draining local chunk store is stopped because no target chunk store on this server has room below its fill mark, else 0 (R13) | **P4 alert (`TsdbNoRoomToRebuild`, page):** `tsdb_disk_drain_no_space == 1` |
| `tsdb_disk_read_ops_total{store,class}` | counter | cumulative timed disk read I/O operations completed on each local cluster disk (network chunk-store `chunk_rd_read` reads; paired 1:1 with `tsdb_disk_read_wait_seconds_total` so average read latency is never diluted by `mmap` page-cache hits; excludes background scrub/rebuild/local-drain I/O) | `sum by (store, class) (rate(tsdb_disk_read_ops_total[1m]))` (per-disk chunk read IOPS) |
| `tsdb_disk_write_ops_total{store,class}` | counter | cumulative write I/O operations completed on each local cluster disk (WAL writes, part flushes/staging, and network chunk-store cell writes; excludes background stripe-rebuild and local-drain writes) | `sum by (store, class) (rate(tsdb_disk_write_ops_total[1m]))` (per-disk write IOPS) |
| `tsdb_disk_sync_ops_total{store,class}` | counter | cumulative sync (`fdatasync`/commit) operations completed on each local cluster disk (WAL/part syncs and network chunk-store commits) | `sum by (store, class) (rate(tsdb_disk_sync_ops_total[1m]))` (per-disk sync IOPS) |
| `tsdb_disk_read_bytes_total{store,class}` | counter | cumulative bytes read from each local cluster disk (network chunk-store `chunk_rd_read` bytes plus young `mmap`-backed `.part` compressed granule bytes; settled `.ec` bytes are counted only at the chunk store; excludes background scrub/rebuild/local-drain reads) | `sum by (store, class) (rate(tsdb_disk_read_bytes_total[1m]))` (read bandwidth B/s) |
| `tsdb_disk_write_bytes_total{store,class}` | counter | cumulative bytes written to each local cluster disk | `sum by (store, class) (rate(tsdb_disk_write_bytes_total[1m]))` (write bandwidth B/s) |
| `tsdb_disk_read_wait_seconds_total{store,class}` | counter | cumulative time spent inside disk read calls (`chunk_rd_read`) on each local cluster disk, in seconds | `rate(tsdb_disk_read_wait_seconds_total[1m]) / rate(tsdb_disk_read_ops_total[1m])` (average chunk read wait latency) |
| `tsdb_disk_write_wait_seconds_total{store,class}` | counter | cumulative time spent waiting on write I/O on each local cluster disk, in seconds | `rate(tsdb_disk_write_wait_seconds_total[1m]) / rate(tsdb_disk_write_ops_total[1m])` (average write wait latency) |
| `tsdb_disk_sync_wait_seconds_total{store,class}` | counter | cumulative time spent waiting on sync I/O on each local cluster disk, in seconds | `rate(tsdb_disk_sync_wait_seconds_total[1m]) / rate(tsdb_disk_sync_ops_total[1m])` (average sync wait latency) |
| `tsdb_disk_io_active{store,class,op}` | gauge | instantaneous in-flight active I/O operations on each local cluster disk by `op` (`read`, `write`) | `sum by (store, class, op) (tsdb_disk_io_active)` |
| `tsdb_disk_io_queued{store,class,op}` | gauge | instantaneous queued I/O operations waiting for dispatch on each local cluster disk by `op` (`read`, `write`) | `sum by (store, class, op) (tsdb_disk_io_queued) > 0` |
| `tsdb_chunk_peerlink_bytes_total{dir}` | counter | cluster chunk peer-link payload bytes since process start, labelled by direction (`out`: sent requests/answers on `CHUNK`, `in`: received on `CHUNK`, `bulk`: sent/received bulk chunk payloads on `CHUNKB`) (R13) | `sum by (dir) (rate(tsdb_chunk_peerlink_bytes_total[5m]))` |
| `tsdb_chunk_srv_bytes_total{op}` | counter | cluster chunk-server payload bytes since process start, labelled by operation (`put`: network puts stored, `read`: network reads served) (R13) | `sum by (op) (rate(tsdb_chunk_srv_bytes_total[5m]))` |
| `tsdb_repl_peerlink_bytes_total{dir}` | counter | cluster replication peer-link bytes since process start, labelled by direction (`out`: sent driver frames on `LOG`/`BULK`/`SNAP`, `in`: received frames, `bulk`: sent bulk file payloads including COMMIT parts and snapshots) (R11) | `sum by (dir) (rate(tsdb_repl_peerlink_bytes_total[5m]))` |
| `tsdb_cluster_builds_mixed_seconds` | gauge | seconds UP cluster members have reported two or more distinct non-empty build strings via `HBS_BUILD` (0 when all UP members run the same build) (P1 E38) | **P4 alert (`TsdbVersionsMixed`, ticket):** `tsdb_cluster_builds_mixed_seconds > 86400` (mixed builds > 24 h) |
| `tsdb_cluster_backup_last_complete_seconds` | gauge | Unix timestamp in seconds of the last complete cluster backup (`0` if no backup has completed) (P3 E42) | **P4 alert (`TsdbBackupOverdue`, ticket):** `time() - tsdb_cluster_backup_last_complete_seconds > 26 * 3600` |
| `tsdb_cluster_backup_bytes_total` | counter | total physical backup bytes copied across completed volumes on the Raft leader since process start (P3 E42) | `rate(tsdb_cluster_backup_bytes_total[15m])` (backup throughput B/s) |
| `tsdb_cluster_backup_volumes_failed_total` | counter | volume backup attempts failed or timed out on the Raft leader since process start (P3 E42) | `increase(tsdb_cluster_backup_volumes_failed_total[24h]) > 0` |

**P4 alert coverage (design-cluster-data.md §14.4, E43, E53):** every cluster alert condition whose feature is built in R12–R14 maps directly to the families marked above — volume margins (`tsdb_cluster_volume_{young,settled}_margin`), volume unavailable/lost/diverged/fault (`tsdb_cluster_volume_{unavailable,diverged,health}`, `tsdb_failed`), metadata quorum (`tsdb_cluster_raft_quorum`), settle backlog (`tsdb_settle_backlog_oldest_seconds`), rebuild stalled 15 m (`tsdb_cluster_rebuild_stalled`), overdue scrub (`tsdb_young_scrub_age_seconds`, `tsdb_chunk_scrub_age_seconds`), blocked damage healing (`tsdb_cluster_heal_blocked`, `tsdb_young_scrub_min_isr_held`, `tsdb_chunk_repairs_total{result="unrecoverable"}`), and the four R13 disk alerts (`TsdbFastDiskFilling`, `TsdbInsertsRefusedFull`, `TsdbChunkStoresFull7d`, `TsdbNoRoomToRebuild` via `tsdb_disk_bytes{store,class,use}`, `tsdb_disk_size_bytes`, `tsdb_volume_full`, `tsdb_cluster_node_full`, `tsdb_cluster_full_refusals_total`, and `tsdb_disk_drain_no_space`). The shipped cluster rules file `dist/alerts/tsdb-cluster.rules.yml` and its rule tests belong to P4; clock offset and mixed-version alerts come from P1, and backup-age alerts from P3. (E53's `tsdb_use_bytes` is computed in PromQL as `sum by (use, class) (tsdb_disk_bytes{store=~".+"})` rather than emitted as a duplicate family.)

Note on overlapping families: `tsdb_volume_{young_margin,settled_margin,settled_state}` report every volume in this server's metadata copy (including volumes held elsewhere), and `tsdb_volume_diverged{volume,path}` covers local engine volumes (standalone and cluster); the `tsdb_cluster_volume_*`, `tsdb_cluster_rebuild_*`, `tsdb_settle_backlog_*`, and `tsdb_cluster_full_refusals_total` families above report only cluster volumes **held** by this server (plus active stripe fills on storage servers) and carry the fixed names used by P4's cluster alerts. Messages a replica dropped for another set version remain a rate-limited log line only (not a counter).

Not exported, although docs/design-latest.md 6.5 names them: the engine keeps no counters for why a lookup searched
(`tsdb_latest_search_total{why}`), for the time lookups waited for a write section (`wait_seconds_total`) or for the
series whose newest row lies more than an hour ahead of the clock (`future_series`). Requests themselves are the
generic `tsdb_requests_total{op="query_latest"}` and `tsdb_query_duration_seconds{op="query_latest"}`.

R8's chunk-server (`chunksrv_stats` in `server/chunksrv.h`: requests, malformed, puts_ok, puts_refused, put_bytes, reads,
read_bytes, fenced, unsure_refused, source_raises, answer_mismatch), kept-copy rot (`eckeep_copies_lost`,
`eckeep_copies_undigested` in `src/eckeep.h`), and EC GC counters (`ecgc_counters` in `src/ecgc.h`) are internal/test
counters only and are **not** exported on the metrics port yet (R14).

Useful expressions: `tsdb_logical_bytes / tsdb_disk_bytes{volume=~".+"}` is the compression ratio (note: in cluster mode `tsdb_disk_bytes` carries both per-volume `{volume,path}` and per-disk `{store,class,use}` series, so `sum(tsdb_disk_bytes)` without a label filter counts part bytes twice);
`sum(rate(tsdb_query_rows_total{source="stats"}[5m])) / sum(rate(tsdb_query_rows_total[5m]))` is the share of rows answered without decoding; `rate(tsdb_inserted_rows_total[1m])` is the insert rate;
`histogram_quantile(0.99, sum by (le, op) (rate(tsdb_query_duration_seconds_bucket[5m])))` the p99 query time;
`tsdb_failed == 1` pages someone; `tsdb_follow_refresh_age_seconds > 5` means the follower has stopped refreshing (it does not detect a dead writer);
`tsdb_memtable_rows` growing without bound means flushes are not keeping up;
`rate(tsdb_logins_total{result="failed"}[5m])` well above zero is a client with a wrong password, or someone
guessing (tsdbd's log names the user and the address, at most one line a second).

### Alerts

Cluster alert rules ship in [dist/alerts/tsdb-cluster.rules.yml](../dist/alerts/tsdb-cluster.rules.yml) in two groups (`tsdb-cluster-page` with `severity: page` and `tsdb-cluster-ticket` with `severity: ticket`), alongside single-server tier alerts in [dist/alerts/tsdb.rules.yml](../dist/alerts/tsdb.rules.yml). Validate them with `make alert-test` (`tools/check-alerts.sh`) and `make alert-selftest` (`tools/check-alerts.sh --selftest`).

| alert | severity | metric | runbook |
|---|---|---|---|
| `TsdbClusterQuorumLost` | page | `tsdb_cluster_raft_quorum` | `docs/cluster-operations.md#alert-metadata-quorum-lost` |
| `TsdbServerNotScraped` | page | `up` | `docs/cluster-operations.md#alert-server-not-scraped` |
| `TsdbVolumeYoungMarginZero` | page | `tsdb_cluster_volume_young_margin` | `docs/cluster-operations.md#alert-young-margin-zero` |
| `TsdbVolumeSettledMarginZero` | page | `tsdb_cluster_volume_settled_margin` | `docs/cluster-operations.md#alert-settled-margin-zero` |
| `TsdbVolumeUnavailable` | page | `tsdb_cluster_volume_unavailable` | `docs/cluster-operations.md#alert-volume-unavailable` |
| `TsdbVolumeLost` | page | `tsdb_cluster_volume_unavailable`, `tsdb_volume_settled_state` | `docs/cluster-operations.md#alert-volume-lost` |
| `TsdbVolumeDiverged` | page | `tsdb_cluster_volume_diverged` | `docs/cluster-operations.md#alert-volume-diverged` |
| `TsdbVolumeLocalFault` | page | `tsdb_cluster_volume_health` | `docs/cluster-operations.md#alert-volume-local-fault` |
| `TsdbInsertsRefusedFull` | page | `tsdb_volume_full` | `docs/cluster-operations.md#alert-young-tier-filling` |
| `TsdbNoRoomToRebuild` | page | `tsdb_disk_drain_no_space` | `docs/cluster-operations.md#alert-disk-filling` |
| `TsdbOutGuardPassed` | page | `tsdb_cluster_out_guard_passed_total` | `docs/cluster-operations.md#alert-member-down` |
| `TsdbDamageHealBlocked` | page | `tsdb_cluster_heal_blocked` | `docs/cluster-operations.md#alert-volume-local-fault` |
| `TsdbDamagedReplicaMinIsrHeld` | page | `tsdb_young_scrub_min_isr_held` | `docs/cluster-operations.md#alert-volume-local-fault` |
| `TsdbChunkRepairUnrecoverable` | page | `tsdb_chunk_repairs_total` | `docs/cluster-operations.md#alert-volume-lost` |
| `TsdbMemberDown` | ticket | `tsdb_cluster_member_state`, `tsdb_cluster_raft_leader` | `docs/cluster-operations.md#alert-member-down` |
| `TsdbDiskDown` | ticket | `tsdb_disk_state` | `docs/cluster-operations.md#alert-disk-down` |
| `TsdbChunkStoreDown` | ticket | `tsdb_chunk_store_state` | `docs/cluster-operations.md#alert-disk-down` |
| `TsdbFastDiskFilling` | ticket | `tsdb_disk_bytes`, `tsdb_disk_size_bytes` | `docs/cluster-operations.md#alert-young-tier-filling` |
| `TsdbChunkStoresFull7d` | ticket | `tsdb_disk_bytes`, `tsdb_chunk_fill_mark_bytes`, `tsdb_chunk_store_full` | `docs/cluster-operations.md#alert-disk-filling` |
| `TsdbRebuildStalled` | ticket | `tsdb_cluster_rebuild_stalled` | `docs/cluster-operations.md#alert-rebuild-stalled` |
| `TsdbSnapshotStalled` | ticket | `tsdb_snapshot_total` | `docs/cluster-operations.md#alert-snapshot-stalled` |
| `TsdbSettleBacklogOverdue` | ticket | `tsdb_settle_backlog_oldest_seconds` | `docs/cluster-operations.md#alert-settle-backlog` |
| `TsdbScrubOverdue` | ticket | `tsdb_young_scrub_age_seconds` | `docs/cluster-operations.md#alert-scrub-overdue` |
| `TsdbChunkScrubOverdue` | ticket | `tsdb_chunk_scrub_age_seconds` | `docs/cluster-operations.md#alert-scrub-overdue` |
| `TsdbVolumeYoungMarginDegraded` | ticket | `tsdb_cluster_volume_young_margin`, `tsdb_cluster_volume_replicas` | `docs/cluster-operations.md#alert-margin-below-m` |
| `TsdbVolumeSettledMarginDegraded` | ticket | `tsdb_cluster_volume_settled_margin`, `tsdb_cluster_volume_ec_m` | `docs/cluster-operations.md#alert-margin-below-m` |
| `TsdbClockOffset` | ticket | `tsdb_cluster_peer_clock_offset_seconds` | `docs/cluster-operations.md#alert-clock-offset` |
| `TsdbClockUnsynchronized` | ticket | `tsdb_clock_unsynchronized` | `docs/cluster-operations.md#alert-clock-unsynchronized` |
| `TsdbVersionsMixed` | ticket | `tsdb_cluster_builds_mixed_seconds` | `docs/cluster-operations.md#alert-versions-mixed` |
| `TsdbBackupOverdue` | ticket | `tsdb_cluster_backup_last_complete_seconds`, `tsdb_start_time_seconds`, `tsdb_cluster_raft_leader` | `docs/cluster-operations.md#alert-backup-overdue` |

## Cluster monitoring UI

Cluster gateway and coordinator nodes (`--cluster` with `compute` or `coordinator` in `--role`, or `--witness`) can opt in to an embedded single-page monitoring dashboard on the metrics port with `--metrics-ui` (`metrics.ui = true`, requires `--metrics-port`). It is refused on standalone servers and non-coordinator `--role storage` nodes.

```sh
# Gateway node with Prometheus metrics and the embedded monitoring UI (binds 127.0.0.1:9170 by default)
tsdbd --cluster --role compute,storage,coordinator \
    --dir /data/nvme0:nvme --state-dir /var/lib/tsdb/state \
    --cluster-secret-file /etc/tsdb/cluster.secret \
    --metrics-port 9170 --metrics-ui

# Coordinator-only (witness) node exposing the dashboard on an internal management address
tsdbd --cluster --witness --advertise 192.0.2.10 \
    --state-dir /var/lib/tsdb/state \
    --cluster-secret-file /etc/tsdb/cluster.secret \
    --metrics-port 9170 --metrics-bind 192.0.2.10 --metrics-ui
```

Or in `tsdbd.conf`:

```ini
metrics.port = 9170
metrics.bind = 127.0.0.1
metrics.ui = true
```

When `--metrics-ui` is enabled without `--metrics-bind`, `tsdbd` defaults the metrics listener to `127.0.0.1` so the dashboard is not exposed unintentionally on a public `--listen` address (forward it over SSH with `ssh -L 9170:127.0.0.1:9170 host` or bind it to a trusted management interface).

The UI is a single self-contained HTML page served at `GET /`, `/ui`, and `/index.html` with zero external CDN or font dependencies, polling `GET /api/cluster` every 2 seconds (pausable from the header):

- **Read-only & lock-free snapshots:** `/api/cluster` returns operational cluster metadata only (nodes, roles, racks, disks, `iostat` counters, volumes, ISR/EC stripe health, RDMA status, per-peer latency, and active alerts). It never exposes passwords, cluster secrets, usernames, or series/tenant names, takes no engine data locks, and does not increment `tsdb_metrics_scrapes_total` or `tsdb_metrics_rejected_total`.
- **Tabbed views & themes:** Overview (KPIs, active alerts with dismiss and interactive **Resolve** runbook modal), Topology Map (interactive SVG with role-colored nodes, Raft quorum edges, storage edge IOPS/latency labels, `By Role` / `By Rack` / `Ring` layouts, `Peers & Latency` / `Volume Map` modes, pan/zoom, and node inspector), RDMA & Latency (verbs / `rdma_cm` configuration, per-kind TCP/RDMA transport pills, toggleable 4-series rolling latency SVG chart, and per-peer RTT/forward/chunk latency), Disk I/O (`iostat` Bandwidth, IOPS, and Avg Wait Latency charts plus per-disk live activity bars), Nodes, and Volumes — in both Bright and Dark high-contrast themes.


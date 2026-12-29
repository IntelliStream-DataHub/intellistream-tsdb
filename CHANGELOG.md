# Changelog

All notable changes to tsdb are listed here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the versions follow
[Semantic Versioning](https://semver.org/), with the exception described in
[docs/compatibility.md](docs/compatibility.md): before 1.0, a 0.x release may still change the
disk format and the wire protocol.

## [1.0.0-rc.1] - 2026-12-29

First release candidate for **tsdb 1.0.0**, freezing **disk format 13**, **wire protocol 19 (floor 19)**, **metadata
snapshot 15**, **peer protocol 16**, **compat triple `13 15 16`**, and **embedded C ABI 10** for the 1.x release line.
Single-node `0.14.0` databases open directly; upgrade clients alongside `tsdbd` because the 1.0 wire protocol floor is
now **19** (`0.14.0` protocol-18 clients are refused at `HELLO` with `TSDB_ERR_INVALID`).

**Clusters need a maintenance window (`0.14.0` -> `1.0.0-rc.1`).** Peer protocol advances from `15` to `16`
(`PL_CL_VERSION` `15 -> 16` for forwarded protocol-19 client ops, durable feed slots, `TOPOLOGY` margins, and
shared-mode cluster RPCs), raising the compat triple from `13 15 15` to **`13 15 16`**, so rolling upgrades from
`0.14.0` are refused (`upgrade check`, `node prepare`, peer `HELLO`, and startup state-file checks name both triples).
Carry data over in a maintenance window ([docs/cluster-operations.md#format-change](docs/cluster-operations.md#format-change)):
take a full `tsdb cluster backup` while serving on `0.14.0` -> stop every writer -> take a final `tsdb cluster backup`
and `backup verify` -> stop every `tsdbd` -> export the final backup with `0.14.0`'s `tsdb`
(`tsdb cluster backup export DIR --id ID -o cluster-014.tsdbdump`) -> install `1.0.0-rc.1` and start `tsdbd` on new,
empty directories (`cluster init`, `node add`, `volume add`, recreate logins/grants) ->
`tsdb import --server ... cluster-014.tsdbdump --volume NAME=NAME` -> `tsdb cluster upgrade finish`. Rows acknowledged
after the final backup's `P` are not carried over. Within `1.0.x` (`13 15 16`), clusters support rolling upgrades one
server at a time.

### Added

- **Full end-to-end TLS 1.2/1.3 & mTLS coverage:**
  - HTTP `/metrics` & `--metrics-ui` TLS/mTLS (`--metrics-tls-cert`, `--metrics-tls-key`, `--metrics-tls-ca`,
    `--metrics-tls-client-auth`).
  - C client (`libtsdbclient`), `tsdbc_spool`, and `tsdb` CLI TLS 1.2/1.3, mTLS, and
    `SCRAM-SHA-256-PLUS` channel binding.
  - Cluster peer-port mTLS (`--peer-tls-cert`, `--peer-tls-key`, `--peer-tls-ca`, `--peer-tls-min-version` /
    `cluster.peer.tls.*`) across Raft, heartbeats, replication, forwarding, and `tsdb cluster` admin CLI commands.
- **Complete Change Feed (F4, F5, F8, F9, H2):**
  - **Durable server-side slots (F4, Protocol 19 ops 42–45):** `FEED_ADVANCE`, `FEED_SLOT_CREATE`, `FEED_SLOT_DROP`,
    `FEED_SLOT_LIST`, and `FEED_SUBSCRIBE` slot resume with server-side retention pinning (`FSLOTS`),
    `TSDB_FEED_SLOT_RESET`, and `TSDB_FEED_SLOT_FROM_OLDEST` across C, Rust, Python, and Java clients.
  - **Read-only NFS follower feed reading (F5):** durable `FEEDPOS` markers enable read-only NFS followers to stream
    committed change-feed events safely.
  - **Replicated & EC cluster feed mode (H2):** change feed streaming and slot coordination on replicated and
    erasure-coded cluster volumes.
  - **Apache Pulsar `TsdbSource` & mirror `TsdbSink` (F9):** Avro `Event.avsc` schema, resumable durable-slot
    `TsdbSource`, and mirror-mode `TsdbSink`.
  - **Jepsen `feed` workload (F8):** fault-injection testing of change-feed delivery, ordering, and slot durability.
- **R8-2 `TOPOLOGY` per-volume redundancy margins (Protocol 19):** `TOPOLOGY` replies carry `young_margin`,
  `settled_margin`, `settled_tier`, and `margin_flags` across C, Rust, Python, and Java clients.
- **R15 single-server tier C API:** `tsdb_tier_set` and `tsdb_tier_status` in `include/tsdb.h` / `libtsdb` for live
  single-server erasure-coded local tier configuration and status inspection.
- **N1 NFS storage domain polish & shared NFS HA mode (`--mode shared`, `docs/design-ha-modes.md`):**
  - Automatic NFS/NFSv4 mountpoint discovery from `/proc/self/mountinfo` (including octal space unescaping and nested
    longest-prefix matching), per-domain Prometheus metrics (`tsdb_storage_domain_*`), and bounded SIGTERM shutdown on
    hung storage domains.
  - `--mode shared` cluster mode (`src/shlock.[ch]`, `server/shvol.[ch]`): `F_OFD_SETLK` fencing across `<vol>/LOCK`
    and engine append-only fds (`SERIES`, `STATES`, `CLASSES`, `RETENTION`, `FNO`, `LOSSY`, `WAL`), dual alternating
    owner slots, dual 256 MiB sparse checksummed ledger regions, epoch-named `MANIFEST.<E>`, `CLAIM` back-channel,
    local `volumes.cache` (M4), G2 epoch refusal, rollback detection, M16 read barrier & F4 ack-gate continuity, M24
    clock gate fallback, planned handoff (`volume move`), automatic lease failover, `domain maint`/`rolled-back`,
    per-volume `volume ack-divergence`, `volume relocate`, `tsdb cluster adopt`, M17 cold reopen, and M18 quorumless
    reserved-epoch (`E+1`) self-claim.
- **Value proposition document:** [VALUE_PROPOSITION.md](VALUE_PROPOSITION.md) summarizing published benchmark results,
  storage/server efficiency, 1.0 capabilities, honest limits, and a customer pilot checklist.

### Changed

- **1.0.0 protocol floor freeze:** `TSDB_PROTOCOL_MIN` raised from `16` to `19` across `tsdbd`, C, Rust, Python, and
  Java clients. `1.x` releases will maintain backwards compatibility with protocol `19+` and disk format `13`.
- All package manifests, headers, lockfiles, and documentation updated to `1.0.0`.

### Fixed

- Hardened change-feed slot/stream edge cases, CI workflow checks, and shared-mode fencing/teardown lifecycles
  (halt-poison-then-unlock L1(a) ordering, off-Raft volume directory preparation, quorumless `QUERY_MULTI`/`QUERY_LATEST`
  read barriers, and M18 mutation gating).

### Known limitations

- **Shared NFS mode (`--mode shared`) requires N0 hardware validation** against the target NFSv4.1/4.2 server and
  kernel version before production use to confirm server-side OFD lock revocation (`NFS_LOCK_LOST` / `EIO`) under
  partitions and pauses (`docs/design-ha-modes.md`).
- **BMC fencing (`--failover bmc`)** and multi-site thin-link asynchronous replication (`docs/design-site-replication.md`)
  remain post-1.0 items.

## [0.14.0] - 2026-12-28

Wire protocol **18** (floor still 16) and embedded C ABI **10**. The disk format stays 13 and a 0.13.0 database opens as
it is. A 0.13.0 server refuses the new requests with `TSDB_ERR_INVALID`, and a 0.14.0 client does not send them to one.

**Clusters need a maintenance window.** Servers forward client requests to each other (`PL_CL_VERSION` 14 -> 15) and
the metadata format records the epoch of the last ISR shrink's commit point (`META_SNAP_VERSION` 14 -> 15, `TMEB` ->
`TMEC`), so the compat triple goes from `13 14 14` to **`13 15 15`**, and a rolling upgrade from 0.13.0 is refused
(`upgrade check`, `node prepare`, peer `HELLO`, and startup state-file checks name both versions). Because the metadata
format changed, carry data over by backup/export/import: take a full `tsdb cluster backup` while serving -> stop every
writer -> take a final `tsdb cluster backup` and `backup verify` -> stop every `tsdbd` -> export the final backup with
0.13.0's `tsdb` (`tsdb cluster backup export DIR --id ID -o cluster.tsdbdump`) -> install 0.14.0 and start
`tsdbd` on new, empty directories (`cluster init`, `node add`, `volume add`, recreate logins/grants) -> `tsdb import
--server ... cluster.tsdbdump --volume NAME=NAME` -> `tsdb cluster upgrade finish`. Rows acknowledged after the final
backup's `P` are not carried over (docs/cluster-operations.md, "Format change").

### Added

- **Values on a regular grid (resampling).** `tsdb_query_resample` (`QUERY_RESAMPLE`, op 69; `tsdb DIR query S A B
  resample 10s --method linear --max-gap 5m`) returns one value for each time start, start + step, ...: the previous
  reading, the nearest one, or a point on a straight line, a PCHIP or an Akima curve through the readings. It rebuilds a
  regular series from one stored on change (deadband, swinging door). A time without an answer is null, never made up:
  before the first reading (except for nearest), next to a null, or too far from a reading. `max_gap_ms` says how far: from
  the time to the reading for previous and nearest, between the two readings around it for the others.
- **First and last value per bucket.** `tsdb_query_first_last` (`_group`, `_bounds`; CLI aggregates `first`, `last`,
  `delta` and `ohlc`): candles, and the change of a meter as `last - first`, exact for int64 and counters. Whole granules
  are answered from their index entry.
- **Value filter.** `tsdb_query_opts.filter` (CLI `--min`, `--max`, `--equals`) keeps only the rows whose value is in a
  range, for raw queries, aggregates, spread, first and last, and LTTB. Granules whose minimum and maximum lie outside the
  range are skipped and those wholly inside are aggregated from their statistics, neither one decoded.
- **The change feed can be read** (docs/feed.md). `tsdb_feed_open` / `_next` / `_position` / `_close` in the engine,
  `FEED_SUBSCRIBE` (40) and `FEED_INFO` (41) on the wire, `feed()` and `feed_info()` in the clients: every insert, replace,
  delete, `drop_before` and retention change of the selected series, in the order that decides last-write-wins, once a
  crash can no longer take it back. A reader stores a 24-byte position per volume and goes on from it after a restart. An
  event says whether its series keeps one row per time or several, since a copy must apply them differently. Rights are
  checked for every record sent. `tsdbd --feed-streams` (64) bounds the streams; metrics `tsdb_feed_*` (docs/metrics.md).
- All of it in the C, Rust, Python and Java clients and the embedded Rust, Python and Java bindings, and for the three
  query features in `tsdb_query_multi` / `QUERY_MULTI` and through a cluster's entry node.

### Changed

- **The feed's log holds large writes too.** 0.13.0's feed kept only the WAL's rows, so large inserts, replaces,
  deletes, `drop_before` and retention changes were missing from it. They are logged now. A database with the feed on gets
  `requires=feedlog` in META at its first open by this version, which 0.13.0 then refuses to open, and its feed begins
  anew with a new `feed_id`. With the feed on, a large write costs one more `fdatasync`. With it off nothing changes.
- `tsdb_query_opts` and `tsdb_multi_query` grow (ABI 10): recompile what links libtsdb.
- Rust: `QueryOpts` has a new public field `filter`; build it with `QueryOpts::asc()`, `QueryOpts::desc()` or
  `..Default::default()`. Java: the record `QueryOptions` has a fourth component, `filter`.
- **Grouping by local day, week, month or year is faster**, about 3 to 7 times in our benchmark. Such a query first looks for the
  newest row of the series, and it used to decode a large block of rows for that; now it begins with a small one. Any query
  with a small limit that reads from the newest row backwards gains the same way. The answers are the same.

### Fixed

- **Slow memtable flushes could stretch the `wal_sync_ms > 0` periodic WAL sync window.** Periodic WAL commits ran on
  the same background thread as memtable flushes (`flusher_main`), so a slow flush could delay periodic `fdatasync`s
  past `wal_sync_ms` and enlarge the power-loss window for acknowledged writes. Periodic WAL syncs now run on their own
  dedicated thread (`tsdb-walsync`, started only when `wal_sync_ms > 0`).
- **Promoted cluster leaders retaining WAL segments delayed summary re-encodes and compaction** (clusters). When a
  promoted leader kept flushed WAL segments on disk for replica catch-up (`repl_retain_s`), `sum_series_open_locked`
  checked only `wal_removed_synced` and ignored segments already durable in `RSTATE.kept` and covered by the saved
  commit floor (`REPL.floor`), stalling summary compaction and Trigger 3 EC summary re-encodes until the retained
  segments expired. Promoted leaders now track the kept-and-floor-covered segment bound (`lead_kept_seq`) and push
  retained-WAL caps and floor immediately on promotion.
- **A committed large write (or delete/replace) could be missing on an old leader after a crash** (clusters, 0.11.0 to
  0.13.0). If a leader flushed a WAL segment while a large insert, delete, replace or settle whose marker lay in that
  segment was past its commit wait but had not yet finished listing its parts, `RSTATE.kept` advanced past that segment
  and the leader could even unlink it. On restart the old leader skipped replaying the segment, rejoined the ISR without
  the write, and after a later large write and restart could be promoted and serve 0 of those rows with no error. A
  leader now holds `RSTATE.kept` and segment removal behind any unpublished `COMMIT` or `COLD` marker until its publish
  records `done` (draining deferred segments in the same RSTATE save), and replica open refuses (`TSDB_ERR_CORRUPT`) any
  `RSTATE.kept` that skips an unapplied `COMMIT`/`COLD` marker (found in a review with Specular).
- **A leader whose flush failed after logging a `DROP` marker, or whose WAL sync failed on a `COMMIT`/`COLD` marker,
  returned a plain error instead of fail-stopping with an indeterminate outcome** (clusters, 0.11.0 to 0.13.0). When a
  `tsdb_drop_before` flush failed to write a `tmp_` part after its `DROP` marker was already appended and shipped, the
  leader returned `TSDB_ERR_IO` and stayed healthy without carrying out the drop while replicas dropped the rows; and
  when a leader's own WAL `fdatasync` failed on a `COMMIT` marker (large insert, delete or replace) whose bytes had
  already been sent to replicas, the server sent a `TSDB_ERR_IO` reply on an open connection instead of closing it as
  indeterminate (D12). Both paths now fail-stop the leader (unless already deposed) and return `TSDB_ERR_INDETERMINATE`
  so `tsdbd` closes the connection without a plain error reply (found in a review with Specular).
- **Cluster replication driver and promotion safety fixes.**
  - A member promoted while its WAL ended in an unstaged `COMMIT` or `COLD` marker (whose source leader died before
    shipping the part files) kept the undurable tail, stayed `M_PROMOTING` permanently, and spun asking itself for the
    missing file. `lead()` now truncates any undurable tail (`r->durable < r->written`) before writing the new `EPOCH`
    marker, `replica_epoch_begin()` refuses a log held by an unstaged marker, and `do_sync()` never fetches from itself
    and backs off in `M_PROMOTING`.
  - A failed `realloc` in `server/repld.c`'s WAL record index (`idx_push`) previously returned silently without
    recording the entry, merging two records in `idx_find` so a subsequent `cut()` could round down past an acknowledged
    record. `idx_push()` now propagates `TSDB_ERR_NOMEM` and fail-stops or refuses to open the volume.
  - A volume failing (e.g. fast disk probe DOWN) while its promotion's `tsdb_cvol_replace()` engine swap was in flight
    previously still entered `M_WRITER` with an undeposed, unquiesced writer whose background settles could hold the
    server's entire settle pool. Promotion now checks `rv->failed`/`rv->stop` around the swap and deposes and quiesces
    the newly installed writer.
  - A late `ACK` of an older epoch arriving on a stalled connection previously updated `rv->peer[]` before the core
    validated leadership, epoch, and replica instance, and `rv->peer[]` was not cleared at promotion, allowing premature
    WAL segment deletion. The driver now updates peer ACK state only when `repl_last_ack_accepted()` holds and resets
    per-epoch peer state on both promotion and demotion.
- **A cluster replica refused at open could install a snapshot older than what it had acknowledged under the same
  instance id.** When a volume failed to open because of a damaged part or `FNO`, it had no open driver, so its
  no-driver snapshot install skipped the log-end comparison while keeping the same `rid`. With a large `isr_lag_ms` and
  automatic damage heal blocked, a copy cut below the replica's acknowledged position could be installed while the
  leader still held the higher match claim, letting the leader acknowledge writes the rebuilt replica lacked or keeping
  it out of the ISR for the rest of the epoch. Unopened and refused-at-open copies now scan their on-disk `REPL`, `FNO`
  and WAL segments (`replica_disk_log_end`, `snapinst_disk_inspect`) and refuse any snapshot older than their log under
  the same `rid` (`test_cluster snaprefusedack`).
- **The Raft leader could commit an ISR shrink to a dead volume leader, leaving the volume without a leader.** When
  followers stalled past `isr_lag_ms` and resumed, and the volume leader died shortly after requesting a shrink to
  itself (either in the last second of `cut_move`'s 2 s hold or before the Raft leader's next duty tick), the Raft
  leader still acted on the shrink cached from the dead leader's last heartbeat and left only the dead leader in the
  ISR (`NO_OWNER` even with `min_isr` 2 and healthy followers). The Raft leader now checks that a remote leader
  requesting a shrink is connected and freshly heard, holds `cut_move` past its 2 s window until a post-hold heartbeat
  confirms the leader is still alive, and requires a confirming heartbeat before shrinking to one member when a dropped
  member is still heard (`test_cluster deadshrink`).
- **`tsdb cluster volume force-leader` compared the forced replica's log end with the last shrink's commit point by
  position alone, ignoring epoch.** A replica whose log ended in a longer uncommitted tail from an older epoch was
  logged as holding every write acknowledged before a newer epoch's shrink even though it lacked all of them.
  `META_OP_ISR_CHANGE` now records the commit point's epoch (`isr_commit_epoch`, metadata snapshot version 15),
  `force-leader` compares `(last_epoch, durable)` against `(isr_commit_epoch, isr_commit)` with `repl_log_as_new`, and
  promotion (`repl_meta_promote_to`) likewise compares `(last_epoch, durable)` (`test_cluster forcedepoch`).
- **A start could build on data that was only in memory, and a later power loss then took acknowledged data with it.**
  What a program writes stays readable in the machine's memory before it is on the disk. When `tsdbd` (or a program with
  tsdb inside) was killed between a write and its sync, or stopped because a sync had failed, the next start read that
  data and took it as saved. A new series, state name, class, volume, user, store or retention limit could be used that
  way: rows were written and acknowledged on top of it, and when the machine lost power before the system had written it
  out, a database could refuse to open because its log named a series that was gone, a user, a limit or a whole volume
  was missing, or an insert was there in part. A copy of a replicated volume could also report rows as saved that were
  not, a volume that had been stopped because its copies differ could serve again, and a cluster server could lose the
  end of its metadata log and refuse to start. After a failed sync the danger lasted until the machine was restarted:
  the system does not write such data again, and does not say so. Now a start that may write first brings each file it
  relies on to the disk and reads it back from there, and does the same with the directories that hold the files. If
  that fails, the open answers `TSDB_ERR_IO` and one line names the file. On a cluster server, a data disk that fails it
  at the start is reported as down, as a disk that is gone, and the server starts with its other disks. Read-only opens,
  followers and databases opened with `fsync = 0` do nothing more than before. Opening a database takes about 1 ms
  longer per volume (200 volumes: 1.0 s instead of 0.8 s, mean of 10 runs each); writes and queries cost the same. One
  small file could also be cut short without anybody noticing: `ID`, the number that ties the volumes to their database.
  A database whose very first start failed there went on with the number 0. It is now written again while there is no
  volume, and with volumes the open says that it is damaged and where a copy of it is. **The first start after the
  upgrade can show a loss that was there before:** if an earlier sync failed and the machine has not been restarted
  since, records that were never on the disk are gone at that start instead of at the next power loss.
- **A finished backup could be missing files after the backup target lost its power.** When a backup was interrupted, the
  next one used the files and directories that the first had left on the target without making sure that their names were
  on the target's disk. The same held for a target directory that the backup had to create. A power loss soon after a
  backup that `tsdb cluster backup` had reported as finished could then take some of its files away, or all of it. A
  backup now makes every name that it relies on durable before it reports success.

- **Over InfiniBand or RoCE, some servers of a larger cluster could not replicate to each other** (clusters with
  `--peer-rdma`, 0.11.0 to 0.13.0). Two servers have up to sixteen connections between them, and all of a server's RDMA
  connections share one memory pool (`--peer-rdma-pool-mb`, 64 MiB). The first ones took as much as they liked until it
  was empty, which could happen from 5 servers on (from 4 on with a pool of 256 MiB, whose pieces are larger). The
  connections that came last, those that carry the writes to the other copies among them, got nothing for as long as the
  others lived.
  With `--peer-rdma on` such volumes took no writes, and each server tried again 20 times a second with two lines in its
  log each time (148 MB in an hour and a half). With `auto` those connections stayed on TCP: everything worked, only slower,
  and only the metric `tsdb_peer_rdma_fallbacks_total{reason="pool"}` said so. Every connection now gets its share of the
  pool, and when servers are added the open connections give some of theirs back without being closed. The default pool
  is enough for 17 servers; a larger cluster gets one line in the log that names the size to set. In a cluster of up to 3
  servers nothing changes. A connection that cannot use RDMA is now tried again after a growing pause, up to two
  seconds, and says so once a minute.
- **A copy could stop with "Input/output error" right after its server started, on a healthy disk** (clusters with
  erasure-coded volumes, 0.11.0 to 0.13.0). When a copy opens, a background thread removes the temporary files of digest
  jobs that a crash left behind. If the copy applied a "settled" record of its log at that very moment, the thread could
  take the file that the apply was just writing. The log line is "the digest job digest_... was not written: No such file or
  directory"; the copy then took no more writes until the server was restarted or the copy rebuilt. Nothing was lost: the
  other copies went on. The clean-up is now over before such a file is written.
- **A volume could stay one copy short for ever after two servers died** (clusters, 0.11.0 to 0.13.0). When a server is
  gone for good, the cluster copies its volumes to others. If the server that received such a copy died too before the
  copy was complete, it was never given up, because a copy was on its way to it: that volume, and every other volume with a
  copy on that server, waited for it until an operator stepped in. The same happened to a copy that was being rebuilt
  after `replica reset`. Such a server is now given up after `rebuild_after_s` like any other, the unfinished copy is
  cancelled, and another server gets it (found in a review with Specular).
- **A volume could be left without a leader while the server that led it started again** (clusters, 0.11.0 to 0.13.0). A
  leader that was killed and came back within three seconds was never taken for down, and the cluster waited for it to
  say that it no longer led. It says so once it has opened the volume, which can take minutes on a slow disk or behind
  another volume's long recovery, and all that time the volume took no writes and answered no reads although its other
  copies were ready. The cluster now picks another leader when a server has been back for ten seconds without a word
  about a volume it should lead (found in a review with Specular).
- **After a change of leader, the old leader could be missing as a copy for half a minute** (clusters with erasure-coded
  storage, 0.11.0 to 0.13.0). It happened while a server that stores a part of the volume's settled data was dead or
  hung. A leader that is replaced closes the volume and opens it again as an ordinary copy, but first it waited for
  its background clean-up, which was asking the dead server for a list of files and gave it up to 30 seconds to answer.
  All that time the volume had one copy less, and with another copy away it took no writes. The clean-up, and a settle
  that is uploading, now stop waiting when the volume closes: in our test the old leader is back in a few
  milliseconds. The clean-up also no longer waits 30 seconds for each question to a server that is known to be gone.
- **While a server opened one volume, it refused to answer for the others** (clusters, 0.11.0 to 0.13.0). It happened
  when the server had just started again and held the only copy of the volume that it was opening. Nobody else could
  lead that volume, but the cluster went on asking, and for as long as it asked it did not allow the server to answer
  any reads: not for its other volumes either, although they were open, and no other server could take them over. Opening
  a volume can take minutes on a slow disk. The cluster now holds reads back only when another server is ready to take
  the volume (found in a review with Specular).
- **While a server opened one volume, its other volumes heard no news from the cluster** (clusters, 0.11.0 to 0.13.0). Opening
  a volume can take minutes (a slow disk, a long log to replay). For that time a volume that was open already did not
  hear that its server had been made its leader, so it had none, and a leader did not hear that a dead server had left
  its copies, so its writes waited. The news now goes to the open volumes at once (found in a review with
  Specular).
- **The server that leads the cluster's metadata did not check itself before it let itself answer reads** (clusters, 0.11.0 to
  0.13.0). It allows every server to answer reads for a few seconds at a time, and refuses one that has been replaced as
  a volume's leader and does not know it yet. It did not ask that about itself. Two things followed when its thread for
  a volume hung: a volume it had to hand over got no new leader for as long as the thread hung, and, if it had been
  replaced before it came to lead the metadata, it could answer reads without the newest rows. Both take several
  faults at once (found in a review with Specular).
- **A volume's only possible leader was elected about five times a second while it started** (clusters, 0.11.0 to 0.13.0). When
  the last server that holds all of a volume's rows comes back, it is chosen as its leader at once, but counts as down
  until it has opened its other volumes, which can take minutes. For that time the cluster chose it again and again,
  each time with writes to disk on several servers. It is now chosen once. The same happened when another server with
  all of the rows was up but still busy opening the volume, whether its copy was healthy or had been found damaged before;
  that one now takes over as soon as it is ready (found in a review with Specular).
- **An old leader could answer reads for up to two seconds after it was replaced** (clusters, 0.11.0 to 0.13.0). A server
  that the cluster had just given up, but that was heard once more at that very moment, got a new permission to answer
  reads (a lease, 2 s), and its volumes got new leaders without waiting for the end of it. If it was also stuck, so that it
  did not notice, reads on it lacked the newest rows. No write was lost (found in a review with Specular).
- **An old leader could answer reads beside the new one when the metadata was slow to be stored** (clusters, 0.11.0 to
  0.13.0). Before a volume gets another leader, the server that leads the cluster's metadata stops giving the old one
  permission to answer reads, until that one has confirmed that it stepped down. If it then took longer than five seconds
  to store the decision, because the disks of the metadata servers were slow, it forgot that a decision was under way and
  gave the old leader permission again. The decision was stored a moment later all the same. An old leader that could not
  hear about it went on answering reads for up to the time of one permission (two seconds), without the rows written
  meanwhile. The permission is now held back until the decision has taken effect, however long that takes. No write was
  lost (found in a review with Specular).
- **A server could answer reads of a volume that another server had taken over** (clusters, 0.11.0 to 0.13.0). The
  permission to answer reads is one for the whole server, and it was also used for a volume that the server had begun to
  lead after it was given. A server that was slow to open a volume as its new leader could be replaced before it was
  done, and then it answered reads for up to two seconds although the new leader was taking writes. The same happened
  with a server whose copy failed when it was made the leader, and that was restarted while the cluster was choosing
  another one. A server now answers for a volume only when the permission was given after it said that it leads this
  volume. A new leader says so at once, so the first read after a change of leader waits a few milliseconds for the
  answer, and writes do not wait at all. The same could happen when the server that leads the cluster's metadata changed
  just after a failed copy had been repaired: the next one had heard of the failure only, and now waits until permissions
  given before its time are over. And a replaced leader could answer "done" to a delete that found no rows on it, although
  the new leader had such rows (only for clients that send deletes without a session, which our own do not). No write was
  lost (found in a review with Specular).
- **A healthy leader could be replaced because of an old report** (clusters, 0.11.0 to 0.13.0). When a server reports that
  its copy of a volume has failed, another server leads the volume at once. A server that got the lead of the cluster
  back used such a report from its earlier time, although the copy had been repaired and led the volume again. It needed
  a broken connection between those two servers, or a newer report would have been there. The volume changed its leader for
  nothing, and for up to two seconds the old one could answer reads without the newest rows. No write was lost (found in a
  review with Specular).
- **After a conversion to fewer copies, a volume could refuse every write** (clusters, 0.11.0 to 0.13.0). `min_isr` says
  how many up-to-date copies a write needs, and `tsdb cluster volume redundancy` lowers it when the volume has fewer
  copies afterwards. Servers that had the volume open went on with the old number. A volume of three copies that needed
  all three (`min_isr` 3) and was converted to two answered every write with "unavailable" until its servers were
  restarted, and one converted from `ec=4+3` to `ec=4+2` did so as soon as one server was down. Reads went on and no
  data was lost. The new number now applies at once (found in a review with Specular).
- **Moving a copy to another server could wait for ever after it was cancelled** (clusters, 0.11.0 to 0.13.0). Only the
  server that leads the cluster's metadata knows that `tsdb cluster volume move` was cancelled. If it died before the
  cancel was done, the next one went on with the move, as documented, but the volume's leader still kept the new copy
  out of the up-to-date copies as it had been told. So the move never ended, and the cluster could not move or balance
  that volume again until an operator cancelled once more. The order is now taken back and the move finishes. The same
  happened when the server that was to keep its copy died while the move was being cancelled: the cancel waited for that
  copy. Once the server counts as lost, the cancel is now dropped and the move finishes (found in a review with Specular).
- **A new copy that broke while it was being made was never replaced** (clusters, 0.11.0 to 0.13.0). When the cluster copies
  a volume to another server and that new copy fails or turns out to be damaged before it is complete, nothing was done
  about it, because a copy was on its way: the volume stayed a copy short, and could not be moved or balanced, until an
  operator cancelled the move. A copy that has failed for a minute now ends the move, and the volume gets another one; a
  damaged one is thrown away and made again (found in a review with Specular).
- **A copy that failed again after `replica reset` was never replaced** (clusters, 0.11.0 to 0.13.0). `tsdb cluster replica
  reset` throws a server's copy away and lets the server make a new one. If the new one failed too, because the disk is
  bad for example, the cluster went on waiting for it as long as the server itself was up, and the volume stayed a copy
  short until somebody stepped in. After `failstop_out_s` (one minute) another server now gets the copy, as for
  any other copy that fails (found in a review with Specular).
- **The cluster could try to copy a volume to the same broken server for ever** (clusters, 0.11.0 to 0.13.0). When a
  volume needs a new copy, the cluster picks the server that suits best. If the copy failed there, because the disk is
  bad for example, it picked that server again, every few seconds, although others were free, and the volume stayed a
  copy short. It now remembers where a copy of a volume has failed and takes another server. If there is no other, it
  tries the same one again after a minute, then two, then four, up to an hour. `tsdb cluster status` shows such servers;
  `tsdb cluster volume move` still goes where you send it, and a restart of the server clears its record (found in a
  review with Specular).
- **`tsdb cluster node hold` did not cover a copy that failed** (clusters, 0.11.0 to 0.13.0). While an operator holds a
  server, for maintenance say, the cluster must not move its copies away. It did so all the same for a copy that had
  reported a failure for a minute. It now waits for the end of the hold.
- **Moving a copy could wait for ever for another copy that was lost** (clusters, 0.11.0 to 0.13.0). A move adds the new
  copy first, and removes the old one only when the volume has as many up-to-date copies without it as before. When the
  server of a third copy died for good just then, or that copy failed or was damaged, the move waited for it. But a lost
  copy is replaced, and a damaged one repaired, only when no move of the volume is running, so neither came to an end.
  The move now finishes without a copy that is lost for good, and that copy is replaced right after it; a damaged copy
  is repaired while the move waits. A server that is only down for a while is still waited for. Cancelling a move whose
  old copy has failed meanwhile no longer waits for ever either: the move finishes, and the new copy is kept (found in a
  review with Specular).
- **Moving a copy could wait for ever on a stale leave order, or bounce leadership through a leaving member** (clusters,
  0.11.0 to 0.13.0). Cancelling a move while the volume leader still held an earlier order to drop the other copy did
  not immediately clear that order, and a repeat `--cancel` was refused if the old copy temporarily left the ISR on an
  in-flight shrink. Automatic damage healing also handed leadership of a damaged leader to the first healthy replica in
  the record even when a move was actively taking that replica out, bouncing leadership through it unnecessarily. A
  cancel now clears the leader's leave order at once and accepts repeat cancels while cancelling, resetting a moving-in
  copy clears any prior leave order during catch-up, and damage healing avoids transferring leadership to the member a
  running move is removing whenever another healthy copy is in the ISR (found in a review with Specular).
- **Moving a copy could throw away the last good one** (clusters, 0.11.0 to 0.13.0). A move adds the new copy and then
  removes the old one once enough copies are up to date. It counted them, but did not ask whether they were healthy. If
  the new copy was found to be damaged just then (the background check found a bad block, say), the old one was removed
  all the same, and in a volume with no other good copy the damaged rows were gone. It could also make the damaged copy
  the volume's leader. Cancelling a move had the same fault the other way round. Now no good copy leaves the volume, and
  none gives the lead to a damaged one, before enough good copies are there without it. Until then the move waits, and
  `tsdb cluster status` says what for; the damaged copy is made again from the good one, and the move goes on. Where too
  few good copies are left for that, the move waits with the old copy in place until you repair a copy or cancel
  the move. All of this holds for the moves of `tsdb cluster node drain` too: the drained server serves the volume again
  until the damaged copy is made anew, and then the drain ends. If you marked a server with the last good copy
  `out`, the status line asks you to start that server again. Cancelling a move also no longer takes a good new copy
  away when the volume would then have too few copies to accept writes; the cancel waits, and the new
  `tsdb cluster volume move ... --cancel --force` ends it all the same (found in a review with Specular).
- **A server could fetch the same volume over and over and never use it** (clusters, 0.11.0 to 0.13.0). When the cluster
  begins to elect a new leader for a volume and gives up half way, one server may have promised already not to follow
  the old leader any more. If that server's copy then broke, it asked the old leader for a new one, had to refuse it
  because of its promise, and asked again at once: the whole volume went over the network each time, and the volume stayed
  one copy short. It now tells the leader, which steps down; the next leader's copy is taken (found in a review with
  Specular).
- **A removed copy could stay on the disk for ever** (clusters, 0.11.0 to 0.13.0). When a volume's copy is removed from a
  server, the server deletes its files. If that server was just then putting a freshly fetched copy of the volume in
  place, it forgot the volume first and finished the new copy after that: a whole copy that nobody used and nothing
  deleted, until the next restart of the server. The removal now waits until the new copy is in place and then deletes
  it. The same was left when a copy was removed, added again and removed once more while the server was busy opening or
  closing other volumes: the server had looked at the first removal too late, when the copy had been added again, and did
  not look at the second one. No data was wrong; it only took up space (found in a review with Specular).
- **A server that was cut off for a while could stop one of its volumes until it was restarted** (clusters, 0.11.0 to 0.13.0).
  It happened when it had led the volume, and the others elected a new leader and replaced one more copy of the volume while
  it was away. Coming back it heard of both at once and took that for damage. No data was lost, but the volume was one copy
  short until somebody restarted that server or, with a spare server, until the cluster made another copy. It now steps
  down and catches up by itself (found in a review with Specular).
- **A server could silently lack a delete, a replace or a large insert after it crashed as the leader** (clusters, 0.11.0
  to 0.13.0). When a volume's leader lost power or was killed in the instant between noting that it was about to publish such
  a write (a delete or a replace of any size) and naming the write's files, it could take another file for them when it came
  back as a follower: one it had just written itself while it recovered. It then reported the write as applied and did not
  have it, with no error. If it was made leader later, every answer missed the write (after a delete, the deleted rows were
  back), and a copy rebuilt from it missed it too. It now decides which it was before it writes any file. The crash has to
  fall into a few milliseconds while small writes wait to be stored, so this should be rare; a review with Specular found
  it, and a test that cuts the power at every step of such a write reproduces it.
  - **To check a volume that had such a crash:** only the leader answers reads, so make each copy the leader in turn
    (`tsdb cluster volume transfer`) and compare the answers for the time ranges that were deleted, replaced or loaded in
    bulk around the crash. Nothing on the disk says that a write is missing, and the upgrade does not bring it back.
  - **To repair a wrong copy:** make a good copy the leader, stop the wrong copy's server, wait until
    `tsdb cluster status volume V` no longer lists it under `isr`, run `tsdb cluster replica reset` for it, and start the
    server again: it gets a new copy from the leader. (The reset is refused while the copy leads or is in sync.)
- **Rows twice, or lost, after an outage and a power cut.** When a volume came back from a storage outage, `tsdbd
  --health-domain` (and `tsdb_volume_reopen`) wrote the rows it had in memory into a new WAL segment and then removed the old
  ones. A power cut or a kill in between left both: a counter then counted those rows twice, and a series that keeps several
  rows per time held them twice. Series with one row per time were not affected. A second attempt after a failed reopen
  truncated the new segment first, so a power cut there could lose rows that no other file held. The new files are now
  written beside the old ones and take their places all at one moment, so a row is in one file whenever the power goes. A
  flush that had failed after naming its parts is no longer replayed into them either.
- **Other ways that reopen did harm when it was cut short.** An idempotent write that a client sent again afterwards could be
  applied twice. When the reopen failed and the server or program then stopped cleanly, the rows it held in memory could be
  written a second time beside those that the failed attempt had already stored. Where the storage had torn
  more than one WAL segment, or had also lost entries of `SERIES`, the volume could be left so that it did not open again.
  `tsdb_volume_resume` now refuses a volume whose reopen failed (`TSDB_ERR_INVALID`): its log and its threads are gone, only
  a reopen or a restart brings it back.
- **Old data under the name of new data, after a restart.** The files of a database have numbers in their names, and a
  restart used to count on from the files it found. After retention or `drop_before` had removed the newest ones, new files
  got names that had been used before. Three things went wrong with that:
  - A follower (a read-only copy of tsdb that reads along in the same directory) kept answering with the rows that were dropped,
    and never showed the new ones that had taken their name.
  - When storage came back from an outage without one of its files, the loss could go unreported: the file written next had
    taken the lost one's name, so nothing seemed to be missing.
  - With erasure-coded storage, a power cut soon after a drop could bring the dropped rows back, or leave the volume so that it
    did not open.

  The numbers are now kept on the disk, so no name is used twice, and a file that an older release left behind is removed
  before it can be taken for a new one.
  0.13.0 can still open the database. **Restart followers once after the first start with this version** (and again after
  going back to 0.13.0 and forward): until then one may hold on to a file from before.
- **Acknowledged rows replaced after two power cuts in a container.** Temporary files are named after the process id, which
  is always the same in a container. If the power failed while data was being stored, and again soon after the restart, a file of
  the second run could take the place of one from the first. A restart now clears the leftovers for good before it writes
  anything, and never puts a file in the place of one that is there.
- **A server deleted its copy of a volume when it was made a voter while it ran** (clusters). A cluster has a few voters,
  which decide on its settings and on where the volumes are. When one is lost, another server can take its place without a
  restart. That server then reads the cluster's history again from the beginning, and until it was through it acted on what
  it read: at a point from before a volume was placed on it, it took the volume for one that was taken away and deleted its copy.
  The other copies were not touched, and the server then reported the volume as faulty (`tsdb cluster status`). After a
  minute the cluster made a new copy on another server if it had one to spare; else the volume had one copy too few until
  an operator ran `tsdb cluster replica reset`. The server's settings could also jump back for a moment. It now keeps
  what it knows until it has read up to there. A review with Specular found this too.
- **An acknowledged large write could be lost after two changes of leader** (clusters). Large inserts, deletes and replaces
  are sent to the other servers as files. Their names were made of the leader's process id and a number that starts at 0, so
  two leaders could name their files alike (in containers, where the process id is always the same, this is likely). When
  the second leader went away before its write was finished, a server that threw that unfinished write away could remove the
  file of the first leader's write with it, although it had confirmed that one. Mostly it then fetched the file again; if the
  server that had it was gone, the write was lost. The names now hold a random number, and a file that another write still
  needs is left alone.
- **A server that lagged behind could stop a volume after two settles of the same days** (clusters with erasure-coded storage).
  Rows that arrive late stay in a file of their own when their days are settled, and that file is sent along with the settle.
  When the days were settled or re-encoded again soon after, the same file was sent along again, and a server that had
  confirmed both but carried out neither put the file away with the first and then missed it for the second: it stopped its
  copy of the volume, or after a crash no longer held all it had confirmed. A file that arrived at the very moment an
  unfinished write was thrown away, or while another file of the same name was taking its place, could also be counted as
  there when it was not. And on the leader, when an old log file was removed at the very moment of the second settle, the
  file could go with it, and no server could be given a fresh copy of the volume until that part of the log was gone too.
- **An acknowledged write could be lost when a damaged copy was replaced too early** (clusters with erasure-coded storage).
  A server that finds its copy of a volume different from the others' stops using it and asks the leader for a fresh one.
  It got one at once, as the leader's confirmed data stood at that moment. If the server had just confirmed a write that
  was still on its way to the third server, the fresh copy did not hold that write, but the leader still counted the old
  confirmation. If the leader and the third server then both went away, the write was lost.
  A fresh copy is now taken only if it holds everything the server has confirmed. And when the leader changed while the
  server was waiting, every request to the new leader was turned away until the server was restarted; that is fixed too.
- **A volume with too few copies could stay read-only for good** (clusters). A volume can ask for a least number of
  up-to-date copies (`min_isr`). When it has fewer, it takes no new writes, and a write that was under way gets its answer
  only when enough copies are back. Such a waiting write also blocked the leader from making a fresh copy of the volume.
  If a server needed a fresh copy to come back, both waited for each other until the leader was restarted. Now only the
  answer waits, and the leader goes on with its work. The same server also gave up on a sender that had gone silent only
  if it was still running normally; now it always does, and asks again. And if a copy was added to the volume or removed
  from it while that server waited, every request it made was turned away until it was restarted. An insert sent a second
  time with the same session number is also no longer told "done" while there are too few copies, and neither is
  `tsdb cluster volume salvage`.
- **A write could be confirmed and then lost after `tsdb cluster volume force-leader`** (clusters with `min_isr` above 1).
  A leader without enough up-to-date copies holds back the answer to a write that was under way. If that leader was then
  cut off from the others, and you made another server the leader by force, the old leader could come back, see that the
  volume had enough copies again, and confirm the write. But those copies belonged to the new leader and did not hold it.
  The old leader now confirms nothing once it has been replaced: the client is told that the outcome is unknown. The
  same could happen a moment earlier, while the change was still under way: the server you chose is added to the volume's
  up-to-date copies just before it takes over, and the old leader, if it heard of that first, counted it as a copy that
  holds the write. A leader now confirms a write it held back only when every up-to-date copy really has it.
- **After a change of leader, a healthy copy could stay out of step** (clusters). A leader that had just been replaced could,
  for the blink of an eye, send its last write to the other servers as if it came from the new leader. A server that heard
  that before it heard of the change itself then listened to the wrong server until the next change of leader. No confirmed
  write was lost, but the volume had one good copy less all that time. A replaced leader now sends nothing more, and every
  server checks that what it receives comes from the leader of the volume.
- **A server could not be stopped while it salvaged a volume** (clusters with erasure-coded storage). When another copy of
  the volume did not answer, `tsdb cluster volume salvage` waited for it, and a normal stop of the server (SIGTERM) waited
  for the salvage, without an end. The stop now ends the wait, and the command reports that the outcome is unknown. The
  server's log has a line with the position of each drop, so you can look it up afterwards.
- **A server could hang when a whole cluster was stopped during a conversion** (`tsdb cluster volume redundancy`). A step of
  the conversion waits until the other copies of the volume have it. When the other servers were stopped at the same
  time, that never came, and the server ignored a normal stop (SIGTERM) until another server was started again. The stop
  now gives such a step one second. The conversion goes on by itself once the cluster is up again.
- **A copy that had been away for long could refuse to start for good** (clusters). A server that comes back asks the leader
  where its own log stops matching. If the leader had been rebuilt from a snapshot in the meantime, it no longer knew the
  time the returning server spoke of and answered as if the two had nothing in common. The returning copy of the volume
  then stopped, with "a cut below the applied end" in its log, and did so again at every restart. In a cluster with a
  spare server the volume was copied there after a minute; without one, the volume had one copy too few until an operator
  reset it. No data was lost. The returning copy now gets a new snapshot from the leader by itself.
- **A power cut at the wrong moment could keep a copy closed** (clusters). When a volume gets a new leader, each copy notes
  the new leader's term in a small file before the first write of that term is on disk. A power cut between the two left a
  note about a write that did not exist, and the copy then refused to open, at every start. The note is now ignored, and
  the copy opens with what it has.
- **After very many changes of leader, a returning copy could be turned away** (clusters). A copy remembered the last 247
  terms and forgot older ones, even when the log it kept for a server that was away still had them. The server that came
  back with such a term could not catch up from that log, and its copy could stop. All the terms of the log are now kept.
- **A server short of memory or file handles could part from its copies** (clusters). A leader first writes a change to
  the shared log, and once enough copies have it, every copy carries it out. When the leader then failed to do its own
  part, because it had no memory left or could not open a file, it sometimes just answered with an error and went on:
  - After a failed change of a retention limit, or of how a series is partitioned, the next such change stopped every copy
    of the volume ("its history is not the leader's").
  - After a failed `drop_before` the leader went on answering with rows that the copies had removed.
  - After a failed large insert, delete or replace on one volume, a copy of **another** volume on the same server could
    later skip acknowledged large writes without an error, once that server had been the leader and become a copy again.

  What can run short is now made ready before the change goes into the log, so that a failure changes nothing anywhere.
  If a step still fails afterwards, that copy of the volume stops and another server takes over, and the client's connection
  is closed: the outcome is unknown, where it used to be told that nothing was written. An embedded database or single
  server that cannot put a limit in force after storing it now stops as well (it said "failed", and applied the limit
  at the next start).
- **An insert that was half written was reported as not written** (clusters). One insert call can hold rows of several
  volumes, which are written one after the other. If a later volume refused, the answer was "not written, try again",
  although the first volumes had their rows: sent again, increments of a counter there counted twice. The connection is now
  closed (outcome unknown), as for any write whose result cannot be told. An insert with an idempotency key can be sent
  again safely, as before.
- **Copies kept for a day were deleted at a restart** (clusters with erasure-coded storage). A replica keeps the files that a
  settle replaced for a day (`settle_keep_s`), as a second copy to fall back on. After a restart it deleted at once those
  that it had already compared with the settled data, because it worked out their time before it had set its clock. No rows
  were lost by this.
- **Small settled files were left lying for an hour** (clusters with erasure-coded storage). Rows that arrive late for a day
  that is already settled make a further small settled file, and tsdb joins the small files of a day into one now and then.
  When that was refused once, because one server was away for a moment, it was tried again only an hour later. With many
  late rows the files piled up meanwhile, each with an open file and its pieces on every server: 205 for one day after 15
  minutes in a test. It is now tried again after 5 seconds, then after twice as long each time, up to 5 minutes.
- **The disk numbers called old log files "young data"** (clusters). `tsdb_disk_bytes` on the metrics port splits a disk's use
  by kind, and `retained` is the part of the log that is kept for the other servers. The numbers in the file names are
  hexadecimal; files with a letter in their number were not recognized and counted as `young` instead. Only the split was
  wrong: the marks at which a disk counts as filling or full use the total.
- **Python: asking a pool for its size could stop the whole program.** `pool.connections` and `repr(pool)`, called while another
  thread closed the pool and a third had a query running, kept every Python thread waiting until that query was done.
- **Pulsar sink, the README:** it said that a message delivered twice is always harmless. That is so for the series that the sink
  creates. A series made beforehand without unique timestamps counts such a point twice.
- **Much more memory than planned on RHEL and AlmaLinux** (0.10.0 to 0.13.0). A database keeps a small record in memory for each
  series that has rows not yet written to a file. The table of these records is mostly empty, and only the parts in use
  should take memory. Linux can hand out memory in pieces of 2 MiB ("transparent huge pages") instead of 4 KiB, and on RHEL
  and AlmaLinux it does so by default: 64 series spread over a large table took 122 MB there, now less than 1 MB. Each such
  piece was also cleared while every other write waited. Other systems, and servers set to `madvise` as
  docs/cluster-operations.md recommends, were not affected.
- **Built from source:** `make` in a directory that already held an older build could leave parts of `tsdbd` as they were, and
  the server then took good erasure-coded data for damaged. `make` now compiles those parts again when a header of the
  engine changes; for a `tsdbd` built that way before, run `make clean` once.
- Java client: `TsdbClient.queryRaw` with a consumer failed on a chunk larger than its first buffer, and a bounds request
  whose bounds filled the send buffer exactly failed with `BufferOverflowException`.

## [0.13.0] - 2026-12-21

**Compat triple & maintenance window:** `0.13.0` moves the compat triple (`FORMAT_VERSION`, `META_SNAP_VERSION`, `PL_CL_VERSION`) from `11 14 13` (0.12.x) to **`13 14 14`** (`level 1`): `FORMAT_VERSION` moved `11 -> 13` (12 for `BLK_QUANT_STEP`, 13 for `GT_SUMMARY` summary granules), `META_SNAP_VERSION` stays `14`, and `PL_CL_VERSION` moved `13 -> 14` (wire protocol **`17`**, floor **`16`**; embedded C ABI **`8 -> 9`**). Rolling upgrades across the triple mismatch are refused (`tsdb cluster upgrade check`, `tsdb cluster node prepare`, and peer `HELLO` name both triples, and startup state-file preflight refuses mismatched files). Carry data over in a maintenance window:

- **Single-node databases:** stop `tsdbd` (and any followers) cleanly on `0.12.x`, export with `0.12.x` (`tsdb DIR export -o dump.tsdb`), and import with `0.13.0` (`tsdb NEWDIR import dump.tsdb`).
- **Clusters:** run a full `tsdb cluster backup` while serving -> stop every writer -> run a final `tsdb cluster backup` and `tsdb cluster backup verify` -> stop all `tsdbd` -> export the final backup with **0.12.x's** `tsdb` (`tsdb cluster backup export DIR --id ID -o cluster.tsdbdump`) -> install `0.13.0` and start `tsdbd` on new, empty directories -> initialize the cluster, volumes, and logins/grants (`tsdb cluster init`, `node add`, `volume add`, `user add`, `grant`) -> import the stream (`tsdb import --server HOST:PORT --login USER --password-file F cluster.tsdbdump --volume NAME=NAME`) -> run `tsdb cluster upgrade finish`. **Rows acknowledged after the final backup's position `P` are not carried over**, so no writer may write after it; keep the old disks until the new cluster is verified. See the [Format change runbook](docs/cluster-operations.md#format-change).

See [docs/compatibility.md](docs/compatibility.md).

### Added

- **Opt-in per-series error-bounded lossy compression (disk format 13, protocol 17, ABI 9, `include/tsdb.h`, `include/tsdb_protocol.h`, `src/quant.[ch]`, `src/lossy.[ch]`, `src/codec.c`, `src/codec_typed.c`, `src/levels.h`, `server/tsdbd.c`, `tools/tsdb-cli.c`):**
  - Bumped `FORMAT_VERSION` from 11 to 13 (12 for `BLK_QUANT_STEP`, 13 for `GT_SUMMARY` summary granules and exact summary end-row/last-non-null index fields `GF_SFIRST..GF_SLNNVAL`), `TSDB_PROTOCOL_VERSION` from 16 to 17 (`TSDB_PROTOCOL_MIN` remains 16), `PL_CL_VERSION` from 13 to 14 (compat triple `13 14 14`), and `TSDB_ABI_VERSION` from 8 to 9 (`tsdb_query_stats` grows by 40 bytes, from 88 to 128: `max_abs_error`, `max_rel_error`, `lossy_flags`, `lossy_pad_`, `rows_from_summary`, `granules_from_summary`).
  - Added `BLK_QUANT_STEP` (block kind 21): a lossless arbitrary-step integer-grid / constant-slope-RLE block codec for float32 and float64 granules (zero-allocation decoder safe inside `bg_run` SIGBUS guards), and per-CPU-level error-bounded quantizers (`QUANT_STEP10`, `QUANT_STEP2`, `QUANT_MANTISSA`, and Option B `QUANT_BOUND` adaptive `arb-q` + integer-slope PLA) under `fp_nearest()` / `fp_restore()`, bit-identical across x86-64 `v2`/`v3`/`v4`/`zen4`/`zen5` (`tests/test_quant.c`, `make quant-mutants`, `tests/test_levels.c`, `tests/fuzz/fuzz_quant.c`, `tests/fuzz/fuzz_codec.c`).
  - Added strictly opt-in per-series lossy catalog (`LOSSY` file, `requires=lossy` in `META`, `MK_LOSSY` / `MK_LOSSY_CREATE` single-marker WAL replication with C1 WAL pin, W11 open-stuck WAL tail, W12 leader replay-floor guard, and W15 query/snapshot/bkcut view isolation) and additive C API (`tsdb_series_create_lossy`, `tsdb_series_create_lossy_history`, `tsdb_series_set_lossy`, `tsdb_series_set_lossy_multi`, `tsdb_series_lossy`, `tsdb_series_lossy_history`, `tsdb_series_lossy_bound`, `tsdb_insert_values_ex`, `tsdb_insert_series_values_ex`, `tsdb_replace_range_ex` with `TSDB_WRITE_EXACT` bypass). Every standard series creation API defaults to 100% lossless (`TSDB_LOSSY_NONE`).
  - Added Protocol 17 `tsdbd` ops 55–63 (`SERIES_LOSSY_SET`, `SERIES_LOSSY_SET_MULTI`, `SERIES_LOSSY_GET`, `SERIES_LOSSY_HISTORY`, `SERIES_CREATE_LOSSY`, `SERIES_LOSSY_BOUND`, `LOSSY_RULE_ADD`, `LOSSY_RULE_DROP`, `LOSSY_RULE_LIST`), `TSDB_EXACT` flag on `INSERT_VALUES`/`REPLACE_RANGE` (requiring `TSDB_RIGHT_RETENTION` in addition to write rights), 128-byte `LAST_STATS` replies for protocol-17 clients (88 bytes for protocol-16 clients; `QUERY_LATEST` now populates `LAST_STATS`), 136-byte `FWDR_TAIL` forwarding statistics, `tsdb_lossy_series` Prometheus gauge, and CLI `create --lossy SPEC`, `lossy <series> [SPEC [--from TS]]`, `lossy rule add|drop|list ... [--server ...]`, and approximate-answer notices after `query` and `latest` (`tests/test_lossy.c`, `tests/test_server.c`, `tests/test_auth_ops.c`, `tests/test_readonly.c`, `tests/test_replica.c`).
  - Added rule-based lossy defaults (`LOSSY_REC_RULE` / `LOSSY_REC_RULE_DROP` in `LOSSY`, `MK_LOSSY_RULE` / `MK_LOSSY_RULE_DROP` in `MK_LOSSY`, `tsdb_lossy_rule_add` / `tsdb_lossy_rule_drop` / `tsdb_lossy_rule_list`, `tsdbc_lossy_rule_*`, and Rust/Python/Java bindings) matching `all`, `prefix:...`, `name:...`, or `glob:...` selectors (`future-only` by default, or `--existing` / `TSDB_LOSSY_RULE_EXISTING` for existing + future float series; explicit `create_lossy*` overrides rules; plain creates stay 100% lossless when no rule matches).
  - Added offline, crash-safe historical requantization (`tsdb DIR requantize [SERIES | --all] [--spec SPEC] [--dry-run] [--force]` and embedded `tsdb_requantize()` in `include/tsdb.h`, `tests/test_requantize.c`): acquires exclusive writer lock, replays WAL, skips lossless series unless `--spec` is given, enforces the D19 >10% observed value range safety guard across all volumes before mutating any unless `--force` is passed, never double-rounds already-lossy rows, preserves `LOSSY` rules in causal order on atomic `LOSSY.tmp` replace, skips settled `.ec` parts cleanly, and commits parts atomically via `manifest_publish` + `fsync`.
  - Added Jepsen fault-injection coverage for lossy compression: single-node `jepsen --workload lossy` (`tests/jepsen/lossy_workload.h`), cluster `jepsen_cluster --workload meta,lossy` (`tests/jepsen/cluster_lossy.h`), and planted mutant harness `tests/jepsen/mutant-lossy.sh` (`quantafterwal`, `gennocheck`, `replicaquant`).
  - Added Phase E declared client-side filters (`TSDB_LOSSY_DEADBAND`, `TSDB_LOSSY_SWINGDOOR`, `max_gap_ms`, `TSDB_LOSSY_F_DEADBAND`, `TSDB_LOSSY_F_SWINGDOOR`): server never filters rows itself, stores filter declarations durably in 40-byte `LOSSY` records (`LOSSY_FILTER_REC_SIZE`, 32-byte `TSDB_LOSSY_WIRE_REC` on the wire) under `requires=lossyfilter` in `META`, replicates via `MK_LOSSY`, exports/imports via `REC_LOSSY` (X5 coverage), evaluates A3 time-span bounds including empty ranges after the last stored row (mutant `filterrowsonly` in `lossy-mutants`), and prints TWA warnings after `query`/`latest`.
  - Added Apache-2.0 client-side store-on-change (`deadband` with `band = 0`), deadband, and swinging-door filter writers with rollback-on-error and spool integration across C (`client/tsdb_filter.[ch]`, `client/tsdb_client.[ch]`, `client/tsdb_spool.c`), Rust (`client/rust/src/filter.rs`, `spool.rs`), Python (`client/python-common`, `client/python`), Java (`SeriesFilter`, `TsdbClient`, `TsdbClusterClient`, `TsdbSpool`, `NativeTsdbClient`), and the Pulsar sink (`connectors/pulsar`: `filterMode`, `filterBand`, `filterMaxGapMs`), verified bit-for-bit against shared canonical test vectors (`tests/data/lossy_filter_vectors.json`).
  - **Phase D — Age-based downsampling via engine summary granules (`FORMAT_VERSION` 13, Protocol 17 ops 64–68):**
    - Added `GT_SUMMARY` summary granules (zero-length row blocks, canonical summary stats, and the interval's 2 real end rows, D7) and bumped `FORMAT_VERSION` from 12 to 13 (default series stay 100% lossless with no downsampling).
    - Added durable summary policies & rules in `LOSSY` (`LOSSY_REC_SUMMARY`, `summarize_after_ms >= 3d`, `interval_ms` `1m..1d` dividing `86400000` and volume `partition_ms`, types `float32`/`float64`/`int64`/`counter`), canonical summary function shared by instant logical view and background physical age rewrite, aligned-vs-unaligned query rules (`TSDB_QOPT_APPROXIMATE`, `TSDB_LOSSY_F_SUMMARY`, `TSDB_LOSSY_F_SUMMARY_APPROX`, `rows_from_summary`, `granules_from_summary`), and D6 horizon guards (`TSDB_ERR_SUMMARIZED` refusing late writes/replaces/partial deletes below the horizon while allowing whole-interval deletes; Pulsar sink dead-letters with `"below_summary_horizon"` and `tsdb_dead_lettered_below_summary_horizon`).
    - Added leader-made summary replication (`MK_COLD` with `MK_COLD_SUMMARY`), `MK_DIGEST` and R10 re-encode coverage, non-optional `REC_SUMMARY` export/import (record kind 7, `REC_F_OPTIONAL == 0`), Protocol 17 ops 64–68 (`SERIES_SUMMARY_SET`, `SERIES_SUMMARY_GET`, `SUMMARY_RULE_ADD`, `SUMMARY_RULE_DROP`, `SUMMARY_RULE_LIST`), CLI `tsdb [DIR] summarize set|get|rule add|drop|list` + `query --approximate`, and C/Rust/Python/Java (network, embedded, FFM) client bindings.

- **Per-partition part-count cap (`src/db.c`, `src/delete.c`, `src/volumes.c`, `src/ecpart.c`, `src/ecswap.c`, `server/tsdbd.c`, `include/tsdb_protocol.h`, `client/`):**
  - Added a hard per-partition non-EC part-count cap (`PARTS_TO_THROW_INSERT = 3000`, `10x PARTS_TO_DELAY_INSERT`)
    checked before writing anything to the WAL, memtable, or part files across small inserts, large inserts,
    non-empty `replace_range`, and multi-volume batches (all-or-nothing across touched volumes).
  - Refused writes return `TSDB_ERR_UNAVAILABLE` (`-11`, definitely not applied) with wire reason
    `TSDB_WHY_TOO_MANY_PARTS` (`19`, `"too_many_parts"` in `tsdbd`, exported as `WHY_TOO_MANY_PARTS` in Rust, Python,
    and Java clients, retried like any `UNAVAILABLE` until merges reduce the partition). Pure deletes
    (`delete_range`), retention drops, queries, merges/`optimize`, and writes to other partitions continue unblocked;
    settled `.ec` parts are excluded from the count.
  - Covered by `test_part_count_cap` in `tests/test_damage.c`, `test_parts_cap` in `tests/test_server.c`,
    `tests/test_wire.c`, `client/rust/tests/ha.rs`, `client/python/tests/test_ha.py`, and
    `client/java/src/test/java/ai/intellistream/tsdb/HaTest.java`.

### Changed

- **Snapshot install follow-ups (`server/cvol.c`, `server/rsnap.c`, `server/repld.c`, `server/cluster.c`, `server/cluster.h`, `tools/cluster-cli.c`, `server/tsdbd.c`, `dist/alerts/tsdb-cluster.rules.yml`):**
  - **Refused volume no-driver requester:** a replica refused on corrupt engine files (`CL_FAULT_CORRUPT_OPEN` with
    intact `REPL` on an UP disk, already removed from the volume's ISR) now requests a snapshot from the volume leader
    via `repld_snap_request_refused()` without needing an open replication driver, installing through `cvol_install`'s
    no-engine path (which re-verifies the out-of-ISR guard). Covered by `test_cluster snaprefused` and mutant
    `noenginepath` in `tests/repld_mutants.sh`.
  - **Failed-demote recovery:** when `demote()` fails after freeing the old core (`demote_failed = 1`), the failed
    driver waits until removed from the ISR, requests a snapshot using `rv->rec.epoch`, and installs with `log_end = 0`
    (matching DIVERGED rebuilds; `snap_install` still enforces `P >= keep.floor` from `REPL`) instead of stalling on
    `REPLD_END_UNKNOWN` or a stale deposed epoch. Covered by `test_cluster snaprefused` Part 2.
  - **Install heartbeat health (`CL_HEALTH_RECOVERING`):** volumes in `MV_INSTALL`, `MV_REPREP`, or post-install
    `MV_WAIT` now report `CL_HEALTH_RECOVERING` (`4`, `recovering` in CLI STATUS/topology and
    `tsdb_cluster_volume_health`) instead of `CL_HEALTH_OK` with stale open generation, while preserving any active
    `local_fault_s` timer across recovery and excluding `4` from `TsdbVolumeLocalFault`. Covered by `test_cluster
    snapcatch`, mutant `installhbok`, and `tests/alerts/volume_health.test.yml`.

- **Retention clock (`src/retention.c`, `src/memtable.c`, `src/bkcut.c`, `src/bkstore.c`, `src/snapshot.c`, `server/restore.c`, `tools/bkexport.c`):**
  - **Cluster failover (F4):** a replicated leader with `eng_leader_clock` now emits `MK_NOW` carrying the bound
    `max(floor, raw + RET_CLOCK_FAILOVER_MARGIN_MS)` (2 s on wall clock, never on floor, so rapid failovers never
    drift ahead of wall time) and clamps `eng_now_ms()` to its last committed `MK_NOW` bound. A promoted replica takes
    its `CLK_F_LOG` `CLOCK` directly as the initial floor and bound, keeping cutoffs monotonic across failovers
    regardless of host clock skew (mutants `nofailoverclamp`, `failoverdrift`).
  - **Backup and restore (F5):** backup cuts now carry `CLOCK` (`BK_FILE_CLOCK = 10`); `server/restore.c` installs
    `max(backup CLOCK, existing target CLOCK)` atomically before `SNAPDONE` via `snap_install_ex()` (mutant
    `restorenoclock`, crashfs power sweep in `test_retclock`), and `tools/bkexport.c` materializes `CLOCK` so exported
    rows respect the source retention floor even if the export host's clock is behind. Pre-1.0 format note: older
    binaries refuse backups containing `BK_FILE_CLOCK` (unknown file kind 10).
  - **Read-only/follower exact floor:** `clk_slot` now also records the exact newest `now` (`CLK_F_EXACT` +
    `exact_hash`, backward-compatible with existing `TSDBCLK1` files); read-only opens and followers take
    `max(exact, floor - lead)` when `CLK_F_LEAD` is set (mutant `noexact`), closing the clock-step-back case while
    leaving the between-ticks crash window bounded by the tick cadence (~`lead / 2`).

- **Cluster users (`server/cluster.c`, `tests/test_cluster.c`, `tests/auth_mutants.sh`, `tests/jepsen/cluster_users.h`):**
  - Report `users_enforced_applied()` (`C.uw_at`, the applied index the users watch has actually taken) rather than
    `C.sm.applied` in heartbeats and `member_applied()`. Previously, a member whose users push failed (OOM) still
    reported `C.sm.applied` to the leader, letting `user_laggards()` acknowledge a grant/revoke/passwd/drop while
    that member still enforced the previous users copy. Covered by a deterministic regression test in
    `test_cluster userstale` and mutant `reportsmapplied` in `tests/auth_mutants.sh`.
  - Added `test_cluster userlease` Part 2 (`hold_term_file=1`) to verify `USER_SYNC` refuses with `UNAVAILABLE` on a
    newly elected leader before its first commit of the term (enforced by `raft_read_lease()` with `admin_user_sync`'s
    `raft_get_term_at` check as a defense-in-depth second guard), then answers `NOTFOUND` once committed; added
    transient `failpush_file` pulses (`ju_failpush`) and `snap_every=20` in `jepsen_cluster --workload users`, wiring
    `pushnoretry` and `barrierifempty` into `jepsen-cluster-selftest`.

- **Cluster promotion & placement (`server/cluster.c`, `server/place.c`):**
  - Excluded `META_OUT` candidates alongside `META_DOWN`, `META_DESTROYED`, and unheard members in `promo_step`
    whenever a routable (`META_UP` or `META_DRAINING`, `heard_fresh`) ISR member replied, matching
    `cluster_copy_vol_owner` and `no_owner` (mutant `promooutpick` in `tests/lease_mutants.sh`).
  - Held back `STRIPE_WHOLE` in `place_plan` while the new `FILLING` holder is not live (`META_UP`, heard fresh, and
    not in `pend_gone`), preventing a stale cached `HBS_FILL` report from retiring fallback to `prev` (mutant
    `wholenolive` in `server/place.c`).

- **56G FDR RDMA transport optimizations (`server/plrdma.c`, `server/plrdma_dl.c`, `server/peerlink.c`, `server/tsdbd.c`, `client/tsdb_rdma.[ch]`):**
  - Negotiated server `IBV_SEND_INLINE` (`256->128->0`), widened CQ batching (`PLR_WC_BATCH=64`, `CRD_WC_BATCH=32`),
    sized per-kind peer windows (`24+4+24` for `BULK`/`SNAP`/`CHUNKB`/`FWDQ` on `64<=pool_mb<256`), added adaptive
    client-RDMA busy-poll (`--client-rdma-poll-us`, default `50 us`; `TSDBC_RDMA_POLL_US`, default `25 us`; `0` disables) and
    worker-direct TX (`plr_conn_enable_mt`), added `128 KiB x (16+4+16)` / `64 KiB x (12+4+12)` client rings, and
    tightened multi-HCA IB filtering and RoCEv2 GID selection.

- **Client spool: no fsync result ignored, fail-stop on a failed one (`client/tsdb_spool.c`, `client/rust/src/spool.rs`,
  `client/python/src/spool.rs`, `client/java/.../TsdbSpool.java`).**
  - The directory fsync after the cursor rename and after a new segment, the fsync of the old segment at rotation, the
    cursor file's fsync and the spool directory's creation are now checked. A failed fsync (or segment write) stops the
    spool: every later write and flush fails, `stats.failed` (C `tsdbc_spool_stats.failed`, Rust/Python `failed`, Java
    `SpoolStats.failed()`) says so, and only a reopen recovers, from what is on disk (a retried fsync proves nothing).
    Java stops the spool on any failed segment write, ENOSPC included: the JDK gives no errno, only strerror's text in
    the locale's language, so EIO cannot be told apart (C and Rust fail just the call on ENOSPC).
  - `tsdbc_spool_close` now returns `int` (a caller that ignored the old `void` still compiles): `TSDB_ERR_IO` when a
    write or fsync failed before or during the close, so records may be lost. Rust's `close()` returns `Err` for it,
    Java's `close()` throws `TsdbException` (`ERR_IO`) after its cleanup.
  - **ABI break of the C client:** `tsdbc_spool_stats` grew from 104 to 112 bytes (`int failed`). A program built
    against an older `tsdb_spool.h` that calls `tsdbc_spool_stats_get` through this `libtsdbclient.so` has 8 bytes
    written past its struct: rebuild it. Java's `SpoolStats` record has a new component (`failed`), a source and
    binary change for code that constructs or deconstructs it.
  - `tsdbc_spool_flush` (and Rust's, Python's and Java's `flush`) returning 0 now also means the cursor is durable
    past the flushed records, so no later open sends them again, power loss included. Before, the cursor was written
    only when a segment was unlinked, the spool ran empty or every 64 acknowledged records: with writers appending
    while flush waited, up to 63 acknowledged records could be sent again after a crash. A flush that meets a close
    begun meanwhile answers STOPPED rather than 0 (the close writes the cursor after it).
  - Records acknowledged without a flush are still delivered at least once: one not yet behind a durable cursor is
    sent again after a crash. On a default series (duplicate timestamps kept) that is a second row; on a
    `TSDB_SERIES_UNIQUE_TS` series (last write wins) the replayed older value replaces a later write of another
    client to the same timestamp. Flush before another writer may write the same timestamps.
  - Tests: `test_spool --crash` (in `make test-net`) cuts power and injects EIO at every file operation of append,
    rotation, ring spill and cursor save under crashfs, with tsdbd as the drain target, and plants
    `fsyncignore curdirnosync segdirnosync rotatenosync currenamefirst mkdirnosync closehidesfail wfailok weioplain
    drainon nowake closenosync mkdirmid flushnocursor flushcloserace parentdenied mkdirkeep`; the child goes on writing after an error (no write may succeed
    once the spool reported failed), its last record is larger than `mem_bytes` and the spool lies three directories
    down. `test_flush_cursor_durable` (also with a close racing the flush), `test_fail_wakes_waiters`,
    `test_failed_spool_sends_nothing` and `test_open_under_unreadable_parent` check flush's cursor, the wake-up of
    `TSDBC_SPOOL_BLOCK` writers and flush waiters, that a failed spool sends nothing, and opens under a parent the
    process may not read (an existing spool opens; a new one fails and leaves no directory behind).
    The Rust and Java spools route every fsync after open through a test seam: `every_failed_fsync_stops_the_spool` /
    `everyFailedFsyncStopsTheSpool` fail each fsync of a workload of writes, rotations, flushes and a close in turn
    (fsync per write on and off) and require that call and every later one to fail; `flush_writes_the_cursor` /
    `flushWritesTheCursor` check flush's durable cursor and `failedWriteStopsTheSpoolInAnyLocale` a non-English EIO.
    Like C's `mkdir_p`, the Rust and Java spools remove a directory they made when its parent's fsync fails and sync
    the spool directory's parent on every open (an existing parent they may not open excepted):
    `open_under_unreadable_parent_keeps_no_directory` / `openUnderUnreadableParentKeepsNoDirectory`.

### Removed

- **Removed format-8 part-header reader and in-place `tsdb DIR upgrade` (`include/tsdb.h`, `src/part.c`, `src/db.c`, `src/volumes.c`, `src/merge.c`, `src/snapshot.c`, `src/bkstore.c`, `server/restore.c`, `tools/tsdb-cli.c`, `tools/bkexport.c`):**
  - Removed `tsdb_upgrade()`, the `tsdb DIR upgrade` CLI command, `parts_v8=1` tracking (`v8_parts_account`), `PART_HDR_V8`, `part->hdr_len` (part headers are now always 48 bytes), `tests/test_upgrade.c`, and `tests/data/v8-fixture.tar` (keeping `tests/data/v8-fixture.tsdbdump`).
  - Opening a database that still contains a part with a 24-byte format-8 header now fails with `TSDB_ERR_CORRUPT` like any damaged part, and prints the remedy: run 0.12.x (the last release that reads them) until no format-8 part remains, or run `tsdb DIR optimize` with it, or export with it and import here (`docs/compatibility.md`).
  - To carry a format-8 (0.9.x) database forward, use 0.12.x's `tsdb DIR upgrade` followed by `tsdb DIR optimize`, or export with 0.9.x and import here.

### Fixed

- Retention "now" no longer goes back across a restart. It was rebuilt at open from the newest part's mtime only (and
  from nothing with a test clock), so a wall clock set back across a restart lowered every cutoff and rows that
  queries had already stopped returning came back. Each volume directory now keeps the floor in a new file `CLOCK`
  (two checksummed slots, made at the first writable open); the flusher keeps it 10 s ahead of every "now" used and a
  clean close stores it exactly, so after a crash "now" may run up to 10 s ahead of the clock (rows expire up to 10 s
  early, and repeated crashes do not add to that). Migration: none; the first open makes the file. An older binary ignores it and keeps the old per-process
  floor. A `CLOCK` with both slots damaged fails the open (remove it only if the clock was never set back).
  Followers and read-only opens take the floor without the 10 s lead (their cutoffs match the writer's), and a
  floor stored under a `clock_ms` test clock is not taken by an open on the wall clock, nor the other way round.
  A writer never hands out a "now" that `CLOCK` does not hold yet: after a clock step forward or during a slow flusher
  round "now" waits for the next store (rows expire a little later), and a failed store of `CLOCK` (ENOSPC on a full
  copy-on-write pool) is logged and retried, never fail-stop. A clock once set far ahead keeps "now" there; to undo it,
  stop the server and remove `CLOCK` in every volume directory. (Cluster failover and backup/restore carry of `CLOCK`
  are covered under Changed above.)
- **A read error under a part's mapping fails one call, not the process (`src/busguard.[ch]`).** A bad sector, or a part file truncated or failing under the mapping (NFS), raised SIGBUS and ended tsdbd with every volume. Granule decodes, index searches, merge and settle copies and the statistics sweep now run under a thread-local guard: the fault fails that call with `TSDB_ERR_IO`, the part is marked damaged (out of merges and drops) and named in one log line, and other parts and volumes answer on. tsdbd installs the handler at start; embedded hosts opt in with the new `tsdb_sigbus_guard_install()` (chained to the handler that was there before; never installed by `tsdb_open`). A part's tombstones are copied out of the mapping at open, and a query reads one byte of each index page it will step through under the guard, so a page that cannot be read mid-index fails the query too. On a cluster volume the fault wakes the young-part scrubber, which verifies that part first: the replica is reported damaged and the automatic heal (leader transfer or replica reset) starts within seconds rather than at the next scrub pass. A second `tsdb_sigbus_guard_install()` returns `TSDB_ERR_INVALID` when another handler has since taken SIGBUS over.
- Answers and stored granule statistics no longer depend on the floating-point mode of the host's threads: bucket,
  spread, TWA and LTTB queries (and `tsdb_query_multi`), the part writer's granule statistics (the index's derived TWA
  areas and float32 forms, a merge's copied granule entries, the latest table's build and the partition-class
  decisions included) run at round-to-nearest with flush-to-zero and denormals-are-zero off and the x87 word at its
  default (on arm64: FPCR's rounding and flush-to-zero), and put the caller's mode back, raised exception flags kept.
  The engine's own threads also start at round-to-nearest, and a read error caught under a part's mapping (SIGBUS) puts the
  caller's whole state back (on arm64 FPCR, flush-to-zero included, where it restored only the rounding direction). Before, a host under `FE_UPWARD` (or built with `-ffast-math`) got sums that also depended on
  `query_threads`, and wrote parts whose statistics differed from those written at round-to-nearest.
- Zero-initialized `tsdb_twa_opts` and `tsdb_query_opts` via `memset()` in all five `static inline` helpers of
  `client/tsdb_client.h` so `opts.flags` never carries stack garbage into protocol-17 validation (regression test in
  `tests/test_client.c`).

### Known limitations

- Pre-1.0 releases may still change the disk format, metadata snapshot, peer protocol, wire protocol, and C ABI (`docs/compatibility.md`).
- Client-port TLS 1.2/1.3 (with mTLS, SNI, and `SCRAM-SHA-256-PLUS`) is supported in `tsdbd` and the Rust, Python, and Java clients; the cluster peer port, Prometheus metrics port, and C client (`libtsdbclient` / `tsdb` CLI) remain plaintext, so run cluster peer and metrics traffic on an isolated backend network.
- Asynchronous site replication (`docs/design-site-replication.md`) is planned, not yet implemented.
- Lossy quantization, client-side filters, and summary policies are strictly opt-in; offline `tsdb DIR requantize` skips settled `.ec` parts, `tsdb_summary_policy` requires `summarize_after_ms >= 3 days` and `interval_ms` between `1 minute` and `1 day` dividing both `86400000` and the volume's `partition_ms`, and `tsdb import --server` does not yet support importing streams containing `REC_SUMMARY` records (use offline directory `tsdb DIR import` for streams with summary policies or summary granules; moving from 0.12.x is unaffected because 0.12.x has no summaries).

## [0.12.1] - 2026-12-15

**Compat triple & upgrades:** `0.12.1` keeps the `0.12.0` compat triple (`FORMAT_VERSION`, `META_SNAP_VERSION`, `PL_CL_VERSION`) at **`11 14 13`** (`level 1`; wire protocol **`16`**, floor **`16`**; embedded C ABI **`8`**). Rolling binary upgrades from `0.12.0` are supported (`tsdb cluster upgrade check` / `node prepare` / `upgrade finish`); upgrades from `0.11.x` still require the maintenance window described under `0.12.0`.

- **Selective Linux 2 MiB huge pages (`src/compat.h`, `src/ltab.c`, `src/series.c`, `src/rawcs/common/bigbuf.c`, `server/plrdma.c`, `client/tsdb_rdma.c`).**
  - Aligns large (`>= 2 MiB`) anonymous working-set mappings (`ltab` entry slabs, `series_dict` name/hash tables, and raw-disk buffers) to 2 MiB (`tsdb_mmap_huge`) and advises `MADV_HUGEPAGE` only when `/sys/kernel/mm/transparent_hugepage/defrag` is `[defer]` or `[never]` (avoiding synchronous compaction stalls on stock RHEL/AlmaLinux `defrag=[madvise]` hosts). Sparse memtables stay on 4 KiB pages to avoid sparse RSS inflation. `tsdb_zap_slices_pg` aligns interior `MADV_DONTNEED` slices to 2 MiB boundaries so `tsdb_free_big` avoids splitting THP PMDs.
  - Raised `LT_PAGE_BITS` from `16` to `17` (`131,072` series per page: exact 2 MiB `e[]` slab + 16 KiB `unk[]` bitmap, 128 KiB page table). **Operator note:** each volume's first page now charges `2 MiB + 16 KiB` against `latest_cache` (up from `1 MiB + 8 KiB`); raise `latest.cache` (`--latest-cache`) on hosts with small budgets or many volumes so later volumes are not capped to the slow path.
  - Server RDMA buffer pools (`>= 2 MiB`, `server/plrdma.c`) try static `MAP_HUGETLB | MAP_HUGE_2MB` first (opt out via `TSDB_RDMA_HUGETLB=0`) and fall back automatically to 2 MiB-aligned `MADV_HUGEPAGE` anonymous memory both when no static huge pages are reserved and when `ibv_reg_mr` rejects HugeTLB; client RDMA pools (`client/tsdb_rdma.c`) default to 2 MiB-aligned `MADV_HUGEPAGE` with opt-in static HugeTLB via `TSDBC_RDMA_HUGETLB=1`.
  - Measured fleet improvements: `tsdb_latest` 16M series +13.4%/+12.4% (Broadwell), +9.1%/+10.3% (Skylake-SP), +4.1%/+3.5% with −49% `dTLB-load-misses` (Zen 4); concurrent 5M-series flush append p99 −18% to −35% and lookup p99 −11% to −49%; 56 Gbps `mlx4_0` RDMA pool open 2.1–2.3× faster and close 15–30× (THP) / 38–158× (`MAP_HUGETLB`) faster.
- **Production deployment docs (`docs/cluster-operations.md`, `site/docs/cluster.html`, `site/docs/server.html`, `site/docs/benchmarks.html`).**
  - Added an EC + huge-pages + RDMA production deployment guide covering NVMe+HDD tiering, live scrub/rebuild pacing, THP `madvise` + `defer`, static HugeTLB sizing, dual-socket RDMA NUMA affinity (`NUMAPolicy=preferred`), and fleet huge-page benchmarks.
- **Java 22+ FFM native client docs, local client install guides, and 120ch GitHub Pages layout (`client/java-native/`, `docs/site-examples.md`, `site/`).**
  - Added `client/java-native/README.md`, runnable `NativeExample.java` + `NativeExampleTest.java`, and full `tsdb-client-native` documentation on `site/docs/clients.html` (3-artifact comparison table, local install + `make dist-java-native`, `--enable-native-access`, native library lookup order, `libzstd`/`libibverbs` details, and RDMA modes & TLS guard).
  - Documented exact local-from-source install instructions for C, Rust, Python, and Java clients across `docs/site-examples.md`, `site/docs/clients.html`, and `site/docs/install.html`.
  - Widened the desktop docs layout (`site/assets/site.css`) to fit `<=120ch` code blocks without horizontal scrolling while keeping prose at `70ch`, wrapping all code blocks across `site/**/*.html` and their `data-src` sources to `<=120` characters.

## [0.12.0] - 2026-12-13

**Compat triple & maintenance window:** `0.12.0` sets the compat triple (`FORMAT_VERSION`, `META_SNAP_VERSION`,
`PL_CL_VERSION`) to **`11 14 13`** (`level 1`; wire protocol **`16`**, floor **`16`**; embedded C ABI **`8`**). Because
disk format (`10 -> 11`), wire protocol (`15 -> 16`, `TSDB_PROTOCOL_MIN = 16`), and peer protocol (`12 -> 13`) moved
since `0.11.x`, rolling upgrades from `0.11.x` are refused at `HELLO`, `upgrade check`, `node prepare`, and startup
state-file preflight (naming both triples/versions). Carry data over in a maintenance window: run a full
`tsdb cluster backup` while serving -> stop every writer -> a final `tsdb cluster backup` and `backup verify` -> stop
all `tsdbd` -> install `0.12.0` -> carry that final backup over (`tsdb cluster backup export --id ID` +
`tsdb import --server ... --volume NAME=NAME`; rows acknowledged after its position `P` are not carried over; pre-0.12
export streams preserve `TSDB_SERIES_UNIQUE_TS` last-write-wins semantics) -> start -> `tsdb cluster upgrade finish`.
See [docs/compatibility.md](docs/compatibility.md) and [docs/design-v012.md](docs/design-v012.md).

- **Duplicate-by-default timestamps and opt-in `TSDB_SERIES_UNIQUE_TS` (`src/`, `include/tsdb.h`, `tools/dump.c`, `tools/tsdb-cli.c`, `client/*`).**
  - Newly created series allow multiple rows at the same millisecond timestamp by default (ordered by write sequence, additive overlapping-part aggregates without tombstones). Series requiring v0.11 last-write-wins semantics opt in immutably at creation time via `tsdb_series_create_ex(..., TSDB_SERIES_UNIQUE_TS)` / `tsdb create --unique-ts` / `unique_ts=True` / `uniqueTimestamps=true` (stored in `SERIES` byte 7 and `MK_SERIES`; queried via `tsdb_series_flags` / `TSDB_OP_SERIES_FLAGS = 53`).
  - **Migration note:** callers that overwrite existing rows at the same timestamp must opt into `TSDB_SERIES_UNIQUE_TS` at series creation time; pre-v0.12 export streams and v8 in-place `SERIES` upgrades preserve `TSDB_SERIES_UNIQUE_TS` automatically.
- **Persistent `TSDB_COUNTER` value type (`include/tsdb.h`, `src/`, `server/`, `client/*`).**
  - Added `TSDB_COUNTER` (`ValueType::Counter` / `ValueType.COUNTER` / `"counter"`, code 5) storing signed `int64` deltas (`INT64_MIN` null sentinel) with saturating same-millisecond coalescing across memtables, flushes, large inserts, part merges, and WAL crash recovery, plus `tsdb_counter_{add,add_batch,total}` and `tsdbc_counter_*` helpers across C, Rust, Python, and Java clients.
- **Per-volume session-seq retry idempotency (`src/session.c`, `src/marker.[ch]`, `src/replica.c`, `src/snapshot.[ch]`, `server/fwdreq.[ch]`, `server/tsdbd.c`, `client/*`).**
  - Bounded per-volume LRU session table (4096 sessions x 64-seq sliding bitmap) persisted across WAL (`WAL_COL_SESSION`, `MK_SESSION`, `MKC_SESSION`), `txn_*.intent`, `SESSIONS`, `SNAP_SESSIONS`, and `FWD2` forwarding, paired with wire protocol 16 `HELLO` 16-byte session IDs and `TSDB_IDEMP` write/delete/replace headers.
- **Wire protocol 16, `SERIES_LIST`, and client updates (`include/tsdb_protocol.h`, `server/tsdbd.c`, `client/*`).**
  - Raised wire protocol and floor to 16 (`HELLO` 20-byte session, `SERIES_CREATE` flags byte, `SERIES_FLAGS` op 53, `SERIES_LIST` op 54 with prefix/limit/cursor and RBAC filtering, `TSDB_IDEMP`), updated C, Rust (`intellistream-tsdb-client`, `intellistream-tsdb-embedded`, `intellistream-tsdb-sys`), Python (`tsdb_client`, `tsdb_embedded`), and Java (`tsdb-client`, `tsdb-embedded`, `tsdb-client-native`) clients and Pulsar sink.
  - Fixed a concurrent spool ring-spill race across C (`client/tsdb_spool.c`), Rust (`client/rust/src/spool.rs`), and Java (`TsdbSpool.java`) where in-flight ring records could be folded into a `FLAG_BATCH` frame and re-sent after ack.
- **Standalone Rust MCP server (`mcp/`, `tsdb-mcp`) and PostgreSQL wire-protocol SQL server (`sql/`, `tsdb-sql`).**
  - Added `mcp/` (`tsdb-mcp`, AGPL-3.0-only): stdio and HTTP/SSE Model Context Protocol server exposing read-only-by-default time series discovery (`SERIES_LIST`), range/rollup/TWA/latest queries, counter totals, and opt-in write tools (`make test-mcp`).
  - Added `sql/` (`tsdb-sql`, AGPL-3.0-only): Apache DataFusion + `pgwire` PostgreSQL wire-protocol SQL server with `series`, `points`, and per-series tables, predicate/time pushdown, `time_bucket` UDF, SCRAM/password auth passthrough, and `psql`/`tokio-postgres` compatibility (`make test-sql`).

## [0.11.0] - 2026-12-10

**Compat triple & maintenance window:** `0.11.0` sets the compat triple (`FORMAT_VERSION`, `META_SNAP_VERSION`,
`PL_CL_VERSION`) to **`10 14 12`** (`level 1`; wire protocol `15`, floor `12`; embedded C ABI `7`). Because disk
format (`9 -> 10`), metadata snapshot (`14`), and peer protocol (`12`) moved since `0.10.x`, rolling upgrades from
`0.10.x` are refused at `HELLO`, `upgrade check`, `node prepare`, and startup state-file preflight (naming both
triples/versions). Carry data over in a maintenance window: export standalone databases with `0.10.x` (`tsdb DIR export
-o FILE`) and import with `0.11.0` (`tsdb NEWDIR import FILE`), or for clusters (a `0.10.x` cluster has no `tsdb cluster backup`: treat it as a development cluster to initialise again, or copy
its series out through a client) run a full `tsdb cluster backup` while serving -> stop every writer -> a final
`tsdb cluster backup` and `backup verify` -> stop all `tsdbd` -> install `0.11.0` -> carry that final backup over
(`tsdb cluster backup export --id ID` + `tsdb import --server ... --volume NAME=NAME`; rows acknowledged after its
position `P` are not carried over, so nothing may write after it; keep the old disks until the new cluster is checked)
-> start -> `tsdb cluster upgrade finish`. See [docs/compatibility.md](docs/compatibility.md).

- **Dedicated `retention` and `create` RBAC roles, persistent all-series / batch retention, and Users & Roles docs (`include/tsdb.h`, `include/tsdb_protocol.h`, `src/retention.c`, `src/volumes.c`, `server/users.[ch]`, `server/auth.c`, `server/tsdbd.c`, `tools/tsdb-cli.c`, `client/*`, `docs/auth.md`, `site/docs/users.html`).**
  - Added dedicated `retention` (`R_RETENTION = 16`, `TSDB_RIGHT_RETENTION = 16`) and `create` (`R_CREATE = 32`, `TSDB_RIGHT_CREATE = 32`) rights, isolated from `read`, `insert`, `delete`, and `write` (`insert,delete`) and held implicitly / grantable only by `admin` (on scope) and `superuser`. `SERIES_CREATE` and `SERIES(create=1)` now require `create`; `SET_RETENTION`, `SET_RETENTION_ALL`, and `SET_RETENTION_MULTI` require `retention`.
  - **Migration / compatibility note:** ingest/collector accounts that create new series on demand must be granted `insert,create` (rather than bare `insert`), and accounts that configure retention policies must be granted `retention` explicitly. Pre-`0.11.0` binaries only accept rights `0..15` (`R_EVERY = 15`) and reject any `USERS` file or cluster user record holding `retention` (16) or `create` (32) — grant those rights only once all nodes run `0.11.0+` (no downgrade to `0.10.x` afterwards).
  - Added persistent all-series default retention (`tsdb_set_retention_all`, `tsdb_get_retention_default`, `TSDB_OP_SET_RETENTION_ALL = 51`, `tsdb <dir> retention --all [<age>|off]`) covering all existing and future series in existing volumes (in a cluster, fans out to all existing volumes, may apply partially if a volume is unavailable and is idempotent to retry; re-run after adding new cluster volumes) and pre-validated batch-list retention (`tsdb_set_retention_multi`, `TSDB_OP_SET_RETENTION_MULTI = 52`, `tsdb <dir> retention --list <age>|off S1 ...`; validates all IDs before applying in order, not atomic on mid-way failure, idempotent to retry) across `tsdbd`, CLI, and all C/Rust/Python/Java network and embedded clients.
  - Added Users & Roles documentation on GitHub Pages (`site/docs/users.html`, `docs/auth.md`) linked across all docs pages.

- **Java 17/22 & C client transport optimizations and Java 22+ Panama FFM RDMA client (`client/java`, `client/java-native`, `client/tsdb_client.c`, `client/tsdb_rdma.c`, `Makefile`).**
  - Added `ai.intellistream:tsdb-client-native` (`client/java-native`, Apache-2.0, Java 22+ Panama FFM) sharing all public value types with `tsdb-client` while unlocking native InfiniBand/RoCE RDMA verbs (`RdmaMode.OFF`/`AUTO`/`ON`), reusable off-heap `Scratch`, thread- and re-entrancy-safe deferred `close()`, and portable `make dist-java-native` (`-Pdist`) packaging bundling `build-dist/libtsdbclient.so`.
  - Optimized pure-Java 17 `TsdbClient` and `TsdbClusterClient` with a native blocking `SocketChannel` fast path (when timeout is 0 and TLS is off, preserving `Thread.interrupt()` and dynamic timeout switching), zero-alloc `Selector` path, in-place single-flight retry retention, direct-to-output ZSTD compression, L1D `Pack.planes`, single-chunk `queryPointsDirect`, and lock-free `AtomicReferenceArray` `NodePool` + flat `volumePools[]` routing.
  - Optimized C `libtsdbclient` with negotiated RDMA `IBV_SEND_INLINE` (up to 256 B), CQ poll short-circuiting, aligned `rbuf+3` zero-copy reply decoding for status-0 frames, 256-row stack buffers in `tsdbc_query_raw_ex`, and an Apache-2.0 `libtsdbclient.so` shared library (`tools/libtsdbclient.map`, included in `make dist`).

- **ZFS-inspired per-disk `iostat` telemetry, `HBS_IOSTAT` heartbeat section, Prometheus `/metrics`, `/api/cluster` + dashboard charts, and `tsdb cluster iostat` CLI (`server/disks.[ch]`, `server/chunksrv.[ch]`, `server/chunksrv_cluster.c`, `server/cluster.[ch]`, `server/cluster_ui.c`, `server/cluster_ui.html`, `tools/cluster-cli.c`, `src/memtable.c`, `src/part.c`, `src/replica.c`, `server/tsdbd.c`).**
  - Lock-free cache-line-aligned per-disk atomic counters track cumulative `read_ops`, `write_ops`, `sync_ops`, `read_bytes`, `write_bytes`, `read_wait_ns`, `write_wait_ns`, `sync_wait_ns`, and instantaneous `active_reads`, `active_writes`, `queued_reads`, `queued_writes` across foreground network chunk-store I/O (`chunksrv` `chunk_rd_read`, cell writes, commits) and fast log disks (WAL writes/syncs, part flushes/staging, and `mmap`-backed young `.part` granule read bytes without diluting `read_ops`/`read_wait`; background scrub, stripe rebuild, and local drain I/O are excluded) with zero wire-format breaks (`HBS_IOSTAT = 15` via `creport_section`, skipped cleanly by older peers).
  - Exported on `/metrics` (`tsdb_disk_{read,write,sync}_{ops,wait_seconds}_total`, `tsdb_disk_{read,write}_bytes_total`, `tsdb_disk_io_{active,queued}`), on `/api/cluster` (`nodes[].disks[].iostat`), and visualized in the single-HTML `--metrics-ui` dashboard with live rolling SVG line charts (Bandwidth, IOPS, Avg Wait Latency), sortable per-disk activity bar charts, and per-disk live I/O columns.
  - Added `tsdb cluster iostat PEER [-v] [-l] [-q] [-p] [--json] [--node N] --secret-file F [INTERVAL [COUNT]]` (modeled after `zpool iostat`) supporting cumulative + interval-delta streaming, latency & queue columns, parsable output, and JSON/NDJSON.

- **Composable multi-role cluster nodes (`compute`, `storage`, `coordinator`), required `--role` in cluster mode, and localhost-by-default `--metrics-ui` (`server/tsdbd.c`, `server/tsdbd_keys.h`, `server/cluster.[ch]`, `server/metrics.c`, `server/cluster_ui.html`).**
  - Cluster mode (`--cluster`) now requires an explicit `--role` (`cluster.role`) or `--witness` (standalone single-node
    servers need no `--role`). `--role` accepts any `,`- or `+`-separated combination of `compute` (client gateway +
    young log replicas), `storage` (EC chunk stores), and `coordinator` (Raft metadata voting), plus legacy aliases
    `both` (`compute,storage,coordinator`) and `--witness` (`coordinator`).
  - Omitting `coordinator` from `--role` (e.g. `--role compute,storage`, `--role compute`, `--role storage`) clears
    `META_MF_VOTER_OK` so Raft never migrates onto data-plane nodes, and refuses `tsdb cluster init`. Raft voter
    selection strictly prefers dedicated `--role coordinator` nodes (`META_MF_VOLUMES_OK = 0`) when doing so preserves
    rack/power-feed fault-domain diversity, and gracefully swaps them in for mixed voters (including `raft_transfer` if
    the leader is the last mixed voter) without dropping below target quorum — with zero `server/meta.c` / wire format
    changes.
  - **Migration / upgrade note:** existing clusters passing `--cluster` without `--role` must add an explicit `--role`
    (e.g. `--role compute,storage,coordinator` or `--role both`) before restarting; existing nodes started with bare
    `--role compute` or `--role storage` now run with `META_MF_VOTER_OK = 0` (non-voting) — append `,coordinator` (e.g.
    `--role compute,coordinator`) if those nodes should remain Raft voters. If a node still in the Raft voter config
    restarts without `coordinator`, `tsdbd` logs a startup warning.
  - `--metrics-ui` is now supported on coordinator nodes (`--role coordinator`, `--witness`, `storage,coordinator`) in
    addition to compute gateways, and defaults `metrics.bind` to `127.0.0.1` unless `--metrics-bind` is explicitly set
    (logging a note when overriding a non-loopback `server.listen`).
- **EC high-throughput scaling: uncapped default chunk puts, concurrent settles, disk-class store workers, and verified-FD cache (`src/settle.[ch]`, `src/eccold.c`, `src/ecpolicy.c`, `server/chunksrv*.[ch]`, `server/disks.[ch]`, `server/tsdbd.c`).**
  - **Uncapped default `cluster.chunk.rate` (`--chunk-rate-mb-s`):** changed default from `256` MiB/s to `0`
    (`PL_RATE_UNLIMITED`) so NVMe and 56–400GbE clusters are not artificially capped on `PL_KIND_CHUNKB` puts; explicit
    positive `--chunk-rate-mb-s N` caps remain supported.
  - **Concurrent settles per node (`ec.settle.workers` / `--ec-settle-workers`, default `4`, range `1..32`):** refactored
    `src/settle.c` to run multiple concurrent settle workers per tier/node with per-engine active-worker draining on
    stop, atomic part pinning, eager budget reservation, and thread-safe degraded-wait tracking (`3.7x–4.6x` higher
    `ec=4+2` settle throughput on multi-partition NVMe runs).
  - **Disk-class-scaled `chunksrv` workers & LRU verified-FD cache:** scaled per-store workers and queue budgets by disk
    class (`:hdd` 2 / 2 MiB, `:ssd` 8 / 16 MiB, `:nvme` 16 / 16 MiB, legacy 4 / 4 MiB) and added a bounded refcounted
    LRU cache (`CS_RDCACHE_CAP = 256`) of verified filesystem `chunk_rd` handles for `CS_OP_READ` (full header/footer/sums
    check on miss per R6/E2; immediate generation-bumped invalidation on `DEL`/`DEL_REL`/`PUT` replace/store error/detach;
    up to `2.6x–3.0x` higher 16-connection uncached cold EC read throughput on `ec=4+2`).
- **Default wire compression switched from ZSTD `+1` to `-1` across all clients and the Pulsar sink.**
  - Updated `DEFAULT_COMPRESSION` / default client, cluster-client, spool, benchmark, and Pulsar sink compression
    levels from `1` to `-1` (`client/tsdb_client.c`, `client/tsdb_spool.c`, `client/rust`, `client/python`,
    `client/java`, `tools/tsdbc-bench.c`, `connectors/pulsar`). Zero wire-protocol change (existing servers already
    decode negative ZSTD levels; see the `ec=4+2` wire-ZSTD benchmark entry below).
- **Wire-ZSTD and erasure-coded (EC) cluster performance optimizations (`client/tsdb_pack.[ch]`, `server/tsdbd.c`,
  `server/peerlink.[ch]`, `server/fwd.c`, `server/chunksrv.c`, `server/chunkpeer.c`, `server/sfill.c`).**
  - **Wire & forwarding ZSTD:** added `PL_SEND_NOCOMP` to stop double-compressing already-`TSDB_PACKED` forwarded client
    inserts (`PL_KIND_FWD`) and incompressible EC chunk transfers (`PL_KIND_CHUNKR`, `PL_KIND_CHUNKB`, `CS_OP_READ`
    replies); switched peerlink ZSTD level from `+1` to `-1`; added AVX2 32-value byte-plane transpose and SWAR varint
    decode in `client/tsdb_pack.c` (preserving SSE2 fallback for `PORTABLE=1`; up to 2.50x faster reshape and 1.88x
    faster unshape), deferred value unshaping on forwarded many-series batches in `tsdbd.c:insert_packed()`, and made
    `inflate_acquire()`/`inflate_release()` lock-free on the uncontended fast path (+7.8% to +27.5% faster ZSTD ingest
    on 20M-row `ec=4+2` cluster benchmarks; ZSTD `-1` exceeds raw ingest throughput at 4.22x wire reduction).
  - **EC cluster hot paths:** enabled `PL_JOB_NO_RESUME` in `chunksrv_put_remote()` (unlocking 16-deep bulk pipelining
    without per-put resume RTT), added concurrent coalesced multi-peer reads (`try_remote_read_parallel()`, capped at
    512 KiB/peer) and zero-copy primary reads in `server/chunkpeer.c`, and batched `server/sfill.c` copy/decode RPCs up
    to 512 KiB with 64 KiB pacing slices (up to 2.01x faster 1-node EC rebuild and +10–21% higher cold/degraded read
    throughput on `ec=4+2`).
- **Gateway & coordinator cluster and disk health monitoring UI (`--metrics-ui` / `metrics.ui`).**
  - Cluster gateway and coordinator nodes (`--cluster` with `compute` or `coordinator` in `--role`, or `--witness`) can
    opt in to `--metrics-ui` (`metrics.ui = true`, default `false`, requires `--metrics-port`; refused on standalone
    servers and non-coordinator `--role storage` nodes) to serve a self-contained single-page vanilla-JS cluster and
    disk health dashboard on the metrics port (`GET /`, `/ui`, `/index.html`) backed by `GET /api/cluster`.
  - Serves read-only cluster, node, disk fill/probe, per-disk `iostat`, volume ISR/EC stripe, RDMA verbs/`rdma_cm`
    status, per-peer RTT/forwarding/chunk latency, and scrub/repair health strictly from lock-free / leaf-locked
    snapshots (no secrets, usernames, or series/tenant names) without affecting Prometheus scrape/reject counters.
  - Features Bright and Dark high-contrast themes, tabbed navigation, an interactive SVG cluster topology map
    (role-colored nodes, Raft quorum edges, storage edge IOPS/latency labels, `By Role` / `By Rack` / `Ring` layouts,
    `Peers & Latency` / `Volume Map` modes, pan/zoom, and node inspector), toggleable rolling SVG latency and disk
    `iostat` charts, dismissible alert banners with an interactive **Resolve** remediation modal, and a dedicated
    GitHub Pages guide with screenshots (`site/docs/monitoring.html`, `docs/metrics.md`).
- **Storage-only cluster nodes (`--role storage`, `--role storage,coordinator`) are internal-only (no client gateway).**
  - Only cluster nodes with `compute` in `--role` (e.g. `compute`, `compute,storage`, `compute,coordinator`,
    `compute,storage,coordinator` / `both`) act as client gateways (open the client port, run client workers/TLS/client-RDMA,
    maintain `FWD`/`FWDQ` forwarding links, and appear in client `TOPOLOGY` discovery).
  - Storage-only nodes (`--role storage`, `--role storage,coordinator`) serve internal peer and EC chunk traffic only:
    they bind no client listener (`--port` is ignored), advertise client address `HOST:0`, skip `io_uring`/client
    workers/forwarding links, refuse `--tls-cert` and `--client-rdma on`, and are excluded from client `TOPOLOGY`
    alongside dedicated coordinators (`--role coordinator` / `--witness`).
  - **Migration / rolling-upgrade note:** remove storage-only hosts from client seed lists (point clients at gateways
    with `compute` in `--role` only). Before demoting an existing compute+storage member to `--role storage`, evacuate
    any log replicas with `tsdb cluster volume move --log`; `tsdbd --role storage` refuses to start while the member
    still holds log replicas. During a rolling upgrade of mixed builds, upgrade gateways before switching storage nodes
    so clients are directed to gateway nodes only.
- **Failover under heartbeat-only cuts, bounded owner forward queue, and streaming restore manifests (`server/cluster.c`,
  `server/tsdbd.c`, `server/fwd.[ch]`, `src/bkstore.[ch]`, `server/restore.c`).**
  - When a replicated volume leader's heartbeats to the Raft leader are cut while its peer/data links remain up, its
    lease expires so it cannot serve traffic, yet it still answered `F_FENCE` with the highest durable position and was
    re-elected without a lease until the cut healed. `promo_step` now excludes the unheard old leader on
    `META_GR_UNHEARD` and prefers live (`heard_fresh`) ISR replies over unheard/DOWN followers (`test_cluster failoverhb`,
    mutant `unheardold`).
  - Bounded the owner's forwarded-request queue (`fq_head`, capped at 4,096 requests / 128 MiB) so a client flood
    against a stalled leader cannot exhaust RAM; excess requests are refused with a best-effort non-blocking
    `TSDB_ERR_UNAVAILABLE` reply from the forwarding dispatcher (`test_cluster fwdqcap`).
  - Streamed backup volume manifest decoding (`src/bkstore.c`) and staged `MANIFEST` checksum verification
    (`server/restore.c`) in fixed 64–256 KiB buffers, compacted `bks_file_entry`/`bks_obj_entry`, checked duplicates
    in-place, and freed the volume manifest before post-restore `SNAPMAN` install, eliminating the 64 MiB raw manifest
    copy and temporary name-index allocation during restore.
  - Fixed `--tls-sni` startup cleanup on OOM and early-exit paths, and hardened `tsdbd_hooks` option validation and
    external-principal admin-op refusal.
- **Client-side offline write queue / disk spool (`client/tsdb_spool.{c,h}`, `client/rust/src/spool.rs`,
  `client/python/src/spool.rs`, `client/java/.../TsdbSpool.java`).** Added an opt-in store-and-forward buffered writer
  (`tsdbc_spool`, `tsdb_client::Spool`, `tsdb_client.Spool`, `TsdbSpool`) across all four clients (Apache-2.0, no engine
  or wire protocol change): writes append without blocking on the network to a bounded in-memory ring and spill in FIFO
  order to a shared, interoperable CRC32C-framed local disk spool directory (`spool_dir`, `max_bytes`, configurable
  `DropOldest` or `Block` policy, cross-client POSIX/OFD advisory `spool.lock`, atomic `cursor.spool`, corrupt-tail
  truncation on recovery). On-disk frames and multi-series ring spills compress with a lossless time-series reshape
  (delta-of-delta zigzag varint timestamps + XOR/delta byte-plane values) and ZSTD (`compression` level, -1 by default;
  0 disables), then coalesce and drain in order on reconnect (clearing and re-resolving series names on every fresh
  connection without relying on stale session state). As with the database disk format, the on-disk spool format is not
  frozen before 1.0.
- **Client-port TLS 1.2/1.3, mTLS, SNI & `SCRAM-SHA-256-PLUS` (`server/tls.[ch]`, `server/auth.[ch]`, `server/tsdbd.c`,
  `tests/test_tls.sh`).** `tsdbd` now supports optional TLS 1.2/1.3 on the client port (`--tls-cert`, `--tls-key`,
  `--tls-ca`, `--tls-client-auth none|optional|require`, `--tls-sni HOST=CERT:KEY` exact and RFC 6125 wildcard,
  `--tls-min-version 1.2|1.3`) via lazily `dlopen`-loaded OpenSSL over memory BIOs (working identically on both
  `io_uring` and `epoll` with zero `NEEDED` OpenSSL libs and `NO_TLS=1` stub support; `make dist` refuses missing
  OpenSSL headers unless `NO_TLS=1` is passed). Over TLS, `tsdbd` advertises RFC 5929 `SCRAM-SHA-256-PLUS`
  (`tls-server-end-point` channel binding) and enforces RFC 5802 §6 downgrade protection (`y,,` refused when PLUS was
  offered, accepted on plaintext behind TLS-terminating proxies). Plaintext remains the default; the cluster peer port,
  Prometheus metrics port, and C client (`libtsdbclient` / `tsdb` CLI) remain plaintext.
- **Rust, Python, and Java clients: TLS/mTLS/SNI, cluster-aware smart routing, background topology refresh,
  automatic reconnect, and hot-path optimizations (`client/rust`, `client/python`, `client/java`).** Added pure-Rust
  `rustls` (Rust & Python) and pure-JDK `SSLEngine` (Java) TLS 1.2/1.3 + mTLS + SNI + `SCRAM-SHA-256-PLUS`,
  `ClusterClient` / `TsdbClusterClient` with per-node connection pools, direct volume-leader routing, multi-volume batch
  partitioning, periodic + reactive (`MOVED`/`UNAVAILABLE`/disconnect) background topology refresh, configurable
  exponential-backoff + jitter automatic reconnect (preserving sticky error reporting for any lost pipelined inserts),
  and hot-path serialization/packing optimizations (bulk LE `memcpy` and zero-fill-free `MaybeUninit` byte-plane
  transpose in Rust; reusable tile scratch buffers and fast-path varints in Java).
- **Raw block devices and HM-SMR / ZNS zoned drives for EC chunk stores (`src/chunkstore_raw.[ch]`, `src/rawcs/`,
  `src/disk.c`, `tools/tsdb-cli.c`).** EC chunk stores now run directly on raw block devices (`/dev/sdX`,
  `/dev/nvmeXn1`, `/dev/disk/by-id/...`) and host-managed SMR / ZNS zoned drives with direct I/O, BLAKE3 integrity,
  foreign-signature protection (`--force` to override), zone-aware sequential writes with `BLKRESETZONE` GC, raw group
  commit, zero-copy pooled I/O, parallel direct encode, and parallel degraded decode. A raw store keeps each volume's
  epoch fence as two records, both written at every raise (one missing, damaged or out of step opens the volume unsure
  and refuses puts and deletes until the metadata group's epoch is given, so a crash that loses the newest record never
  gives an older fence back, also after a clean close and a reopen: a log walk that dropped a record writes a store mark
  that every volume must be raised past; a store with the single-record fences of an earlier build is refused with a line naming
  both versions), writes fences past the put
  line so that a full store can still raise one before the delete that frees space, reports itself full where puts
  stop (a refused put leaves the disk UP), repairs damaged cells (replace-puts), and keeps the pieces of a chunk above
  64 MiB when a rewrite fails. A record that the store's own segment collector drops for failing its digest is reported
  to the scrub as damaged, so that it is repaired from parity (it used to vanish from the store's view and wait for a
  restart). The open reads no chunk header after a clean close (the saved catalog is kept in as many parts as it needs, also on a store that has
  reached its put line, and the headers it misses are read in disk order): a restart of a server with millions of chunks on an HDD no longer
  waits for one random read per chunk. One unreadable chunk header is one chunk to refill, not a store that refuses
  to open. A known raw disk that came back blank or with damaged superblocks is reported DOWN, and the server starts and
  serves (it refused to start); `tsdb disk init --raw --force` refuses an image that a process has open; a short
  shared lock of udevd on a device no longer fails the start with "open elsewhere". A raw disk that the open refuses (another
  store or database, another version, a damaged META) is not written to at all.

- **Client-to-server & peer RDMA verbs transport (`client/tsdb_rdma.[ch]`, `server/plrdma.[ch]`, `server/tsdbd.c`).**
  Adds optional InfiniBand / RoCE RDMA verbs transport for both peer replication (`--peer-rdma auto`, `--peer-rdma-pool-mb`,
  `--peer-rdma-poll-us`, `--peer-rdma-device`) and client ingest (`--client-rdma auto`, `--client-rdma-pool-mb`,
  `--client-rdma-device`, `tsdbc_options.rdma`), dynamically loading `libibverbs` via `dlopen` (no link-time dependency)
  and scaling replicated bulk cluster ingest past 1B rows/s.

- **`zpool`-style cluster & multi-disk CLI and EC cluster tutorial (`tools/cluster-cli.c`, `tools/tsdb-cli.c`,
  `docs/cluster-ec-tutorial.md`, `tests/test_ec_tutorial.sh`).** Adds multi-disk `tsdb disk init` (with pre-validation),
  multi-disk `tsdb disk show`, `tsdb disk list [-H]`, and `zpool`-style cluster verbs (`create` with `-n` dry-run,
  `-o KEY=VAL`, `--volume`, and `mirror`/`replicasN`/`raidz*`/`ecK+M` aliases; `add`; `list [-H|--json]`;
  `status --tree|-t`; `offline`/`online`; unified node/disk `replace`; `get`/`set`) while keeping all existing commands
  unchanged. Adds a runnable 6-to-7-node `ec=4+2` tutorial (`docs/cluster-ec-tutorial.md`, verified word-for-word by
  `tests/test_ec_tutorial.sh`).

- **Chunked memtable for large series (`src/memtable.c`, `src/ltab.c`, `src/stats.c`, `src/classes.c`).** Series above
  4,096 rows in an active memtable now grow in 96 KiB chunks (`MT_CHUNKED_LG`) instead of doubling a single contiguous
  allocation, cutting worst-case `mt_add` tail latency from 298.5 ms to 0.19 ms.

- **Embeddable server core & neutral extension hooks (`libtsdbd_core.a`, `server/tsdbd_hooks.h`, `server/tsdbd_main.c`).**
  `server/tsdbd.c` now exposes `tsdbd_run(argc, argv, const tsdbd_hooks *hooks)` in `libtsdbd_core.a`, with `tsdbd` as
  a thin wrapper passing `NULL`. Embedders can register extra CLI/config options, lifecycle
  callbacks, a request-completion observer, per-request admission/deadline hooks, connection hooks, and an optional
  external credential provider (`auth_ext_ops`).
- **A refused query no longer counts as the query before it.** `tsdbd` took the statistics of a query from the thread that
  ran it, also when the query was refused before it reached the engine (no rights, a bad request, a volume led elsewhere):
  the caller's numbers in `STATS_TENANTS`, and `LAST_STATS` on that connection, then held what another connection's query
  had done. They are zero now. `QUERY_LATEST` counts in the caller's scan numbers, which had left it out.
- **A replaced disk is measured at once.** After `tsdb cluster disk replace` the server kept looking for the old disk and did
  not measure how full the new one was until a restart: no `filling` or `move_needed` warning, and no refusal of writes at
  `young_high_pct`, so that a volume on it could run into a full disk, which stops its engine. A disk that was missing at the
  start of the server and came later was not measured either.
- **The chunk scrubber holds the store it reads.** A disk taken out, replaced or declared destroyed while its scrubber was
  reading had its store freed under it (a use after free). A replacement on the same raw device now waits for the scrubber to
  leave.
- **A stop beside a hung disk keeps the RDMA memory that is in use.** The chunk server's links are left running then, and their
  memory pool was freed under them (a use after free at the very end of the process).
- **A dead replica of an idle volume stays out of the ISR.** The leader dropped a replica it had not heard for `isr_lag_ms`, and
  took it back at once on its last known position while nothing was written, then dropped it again, several times a second. Each
  time writes could wait for the dead replica up to `isr_lag_ms`, and the ISR shown was wrong. It joins again once it answers.
- **Rolling upgrades, compat triple, and maintenance-window preflight (`P1`, `P2`; `src/compat_triple.h`,
  `server/statever.h`, `server/cupgrade.[ch]`, `server/cprepare.[ch]`, `tools/bkexport.[ch]`, `tools/dump.c`,
  `tools/check-compat.sh`).**
  - **Compat triple & cluster version (`p1-triple`, `p1-meta`, `p1-cli`):** folds all disk, metadata snapshot, and
    peer/client versions into `(FORMAT_VERSION, META_SNAP_VERSION, PL_CL_VERSION)` (`10 14 12`, enforced against
    component macros by `tools/check-compat.sh` + `tests/data/compat.txt`; printed by `tsdbd --compat` / `tsdb
    --compat`). `HELLO` v12 (`PL_CL_VERSION = 12`) carries the triple and build string, rejecting mismatches via
    `F_HELLO_REJECT` with rate-limited logs naming both triples, and heartbeats carry `HBS_BUILD` (section `13`).
    `INIT` records the triple and `META_LEVEL` (`1`) as the cluster version (`tsdb cluster upgrade check|status|finish`,
    `META_OP_CLUSTER_VERSION`), exporting `tsdb_cluster_builds_mixed_seconds`.
  - **Rolling node preparation & state-file preflight (`p1-prepare`, `p1-files`):** `tsdb cluster node prepare PEER N
    --to FILE [--for 30m] [--cancel]` runs as a resumable Raft-leader duty checking triple, margin `>= 1` in both
    tiers, the voter majority of the metadata group, and single-node exclusion, draining volume and Raft leaderships off `N`;
    `upgrade status` withdraws READY ("not safe") when a replica or voter dies after the prepare was accepted, and
    `upgrade finish` records the new compat triple after an in-place window (peer-protocol-only changes) so that
    `upgrade check` and later rolling upgrades work against it. Startup runs read-only version
    checks across `NODE` (`version=1`), Raft logs/snapshots, `DISK`, `REPL`, `FNO`, and chunk-store `META`/`EPOCH`,
    refusing mismatches naming both versions and the maintenance-window message (`STATEVER_WINDOW_MSG`). Adds golden
    metadata snapshots `tests/data/meta-snap-v13.bin` and `tests/data/meta-snap-v14.bin` verified by `test_meta`.
  - **Upgrade builds, window carry-over tools & Jepsen upgrade suites (`p2-bump`, `p2-netimp`, `p2-bkexp`, `p2-roll`,
    `p2-window`):** adds `make upgrade-builds-test` (`TSDB_TEST_BUMP` and `TSDB_TEST_BUMP_FORMAT=disk|meta|peer`),
    offline `tsdb cluster backup export DIR -o FILE`, `tsdb import --server HOST:PORT FILE --volume OLD=NAME`,
    rolling upgrade Jepsen nemesis + selftest, and maintenance-window refusal/carry-over verification.

- **Physical incremental backups, disaster-recovery restore, and backup salvage (`P3`; `src/bkcut.[ch]`,
  `src/bkstore.[ch]`, `src/bkrenc.[ch]`, `server/bkcopy.[ch]`, `server/cbackup.[ch]`, `server/restore.[ch]`,
  `server/csalvage.[ch]`).**
  - **Hard-linked cuts, EC pins, and content-keyed store (`p3-cut`, `p3-copy`, `p3-meta`):** `bk_cut()` captures commit
    point `P` under `flush_lock`/`publish_lock` and hard-links young `.part`/`.ec` files into `<vol_dir>.bk-<id>/` with
    checksummed `CUT`. `META_OP_BACKUP_PIN` (`CBACKUP_PIN_MAX_S` (86400 s)) and `ecgc_set_pinned_cb()` hold EC `MK_GC`
    and sweeps while pinned. `server/bkcopy.c` copies at `backup_max = 1` / `backup_mb_s = 100` into `<dir>/<cluster_uuid>/`
    (`TARGET`, `LOCK`, deduplicated `files/<xx>/<xxh64>-<size>`, decoded `objects/<oid>.part` verified against cell
    sums, `v<N>.<hash>.man`, `meta.<hash>.snap` (named by the xxh64 of their bytes, so a late worker cannot overwrite a committed one), and `MANIFEST` written last).
  - **Backup CLI, orchestrator, restore with EC re-encode, salvage & Jepsen (`p3-orch`, `p3-rvol`, `p3-renc`,
    `p3-salvage`, `p3-jc`):** adds `tsdb cluster backup`, `backup list`, `backup verify`, `backup delete`,
    `restore-data` (`META_OP_RESTORE_BEGIN`, `VOLUME_RESTORE`, `RESTORE_END`), and `volume salvage --from-backup DIR`
    preserving volume numbers and names under a new cluster UUID (`restored_from`), importing users (init superuser wins
    clashes), renewing feed ids, raising `FNO`, setting `gc_suspended = 1`, and re-encoding `objects/<oid>.part` into
    the target stripe geometry via `bkrenc_restore_vol()` before epoch-1 install, verified with Jepsen backup/restore
    oracle tests.

- **Cluster alerts, production operator guide, release gates, and R11 benchmarks (`P4`–`P6`, `R11`;
  `dist/alerts/tsdb-cluster.rules.yml`, `dist/tsdbd-cluster@.service`, `docs/cluster-operations.md`,
  `docs/benchmarks-cluster.md`, `docs/sizing.md`, `tools/check-alerts.sh`, `tools/release-gates.sh`).** Ships 30
  Prometheus cluster alert rules + clock metrics (`server/clockinfo.[ch]`, `HBS_CLOCK` section `14`,
  `tsdb_clock_unsynchronized`, `tsdb_clock_max_error_seconds`, `tsdb_cluster_peer_clock_offset_seconds`) and PromQL/e2e
  fault verification (`tests/alerts/`), systemd unit + `cluster.properties` + chrony drop-in + unit tests
  (`tests/distro/units.sh`), `docs/cluster-operations.md` with 14 live runbook scripts (`tests/cluster/runbooks/`),
  `tools/release-gates.sh` + 72-hour soak harness (`tests/cluster/soak.sh`) + `jepsen_cluster --release-set` across
  `4+2`, `8+2`, `8+4`, `16+4`, and `replicas=3`, and R11 cluster benchmarks and sizing tables (`docs/benchmarks-cluster.md`,
  `docs/sizing.md`).

- **Single-server local settled tier (`R15`, production in 0.11.0; `docs/tier.md`).** Single-server databases can now
  settle older partitions onto local erasure-coded chunk stores (or `--single-copy` `1+0` ZFS/RAID/NFS stores) while
  keeping recent partitions, WAL, and `.ec` granule indexes on fast storage. `requires=tier` is now production (no
  test variable required; `TSDB_TEST_TIER` with `TSDB_TEST_TIER_I_KNOW=1` remains a test-only timing/cache hook and
  refuses `dirs=`/`k=`/`m=` beside `TIERS`).
  - **Catalog, store binding, and CLI (`src/tiers.[ch]`, `src/volumes.c`, `tools/tsdb-cli.c`).** Adds append-only
    checksummed `<root>/TIERS` (under `VOLUMES`'s OFD lock) with `db_id=` in root `META` and `db=<hex>` in each store's
    `META`, `tsdb DIR tier add PATH[:CLASS] [--single-copy] [--allow-shared-device]`, `tier set`, `tier lost STORE
    (--replace PATH | --shrink)`, `tier salvage [--partition P] [--force]`, and `tier status [--json]`, plus C API
    `tsdb_tier_add`, `tsdb_tier_add_dir`, `tsdb_tier_lost`, `tsdb_tier_salvage`, and `tsdb_tier_set_cache_bytes`.
    `storage.tiers` (`--tier`) verifies active stores against `TIERS` at start (never adding a store);
    `storage.tier.cache` (`--tier-cache-mb`) sets the decoded granule cache budget (default 10% of RAM).
  - **Defaults, FULL backpressure, and alerts (`src/tier.c`, `src/ecpolicy.c`, `src/tierfill.[ch]`, `server/metrics.c`,
    `dist/alerts/tsdb.rules.yml`).** Default redundancy follows store count (`1+0` when all `--single-copy`, `1+1` at
    2 stores, `(n-1)+1` at 3–5, `4+2` at 6+), settling after `tier_after_s` (`7d`) or early above `tier_high_pct`
    (`80%`). Regular chunk puts stop above 95% store fill; volume filesystem fill `>= young_high_pct` (`90%`, clears
    below `88%`) refuses inserts/appends/non-empty replaces with `TSDB_ERR_UNAVAILABLE` (`TSDB_WHY_FULL`) while deletes
    and drops continue. Exports 12 `tsdb_tier_*` / `tsdb_volume_full` metric families and ships 5 Prometheus alert
    rules in `dist/alerts/tsdb.rules.yml`.
  - **Runtime store health, rebuild, shrink, salvage, scrub, followers, unsettle, and embedded bindings
    (`src/tier_health.c`, `src/tierctl.[ch]`, `src/tiersalv.[ch]`, `src/tierscrub.[ch]`, `src/ecunsettle.[ch]`).**
    Per-store `O_DIRECT` probes (`10s` stall bound) and `--health-domain` routing drive failing stores `DOWN` without
    quiescing volumes; returning stores heal via `chunk_be_attach`. A single nice-19 tier worker polls `TIERS` every
    second and drives paced replacement rebuilds (resumable via `REBUILDING`), `--shrink` re-encodes to `REMOVED`, and
    background chunk scrub (persisted in `<store>/SCRUB`, report-only on `--single-copy`). Salvage past `m` `LOST`
    stores restores intact `settled_*.part` copies or retires lost `.ec` parts via intent v5 `X` lines while
    invalidating the latest table. Read-only opens and `--follow` followers open `TIERS` read-only (`CHUNK_OPEN_RDONLY`)
    while the writer keeps retired chunks for `obsolete_part_lifetime_s`. `tsdb DIR volume diverged --clear` uses
    reverse intent (`eng_unsettle`, intent v5 `U` lines) to restore local `.part` files before clearing `DIVERGED`.
    Embedded Rust, Python, and Java bindings on x86-64 now compile `src/ec` with `TSDB_EC` so tiered databases open
    embedded (non-x86-64 and `NO_EC=1` builds refuse `requires=tier`).

- **Cluster failure handling, checked stripe rebuilds, backpressure, return-during-rebuild, balancer, and `sim_place`
  (R9; `RW_VERSION` 3, `META_SNAP_VERSION` 7/8/12).** Completes automatic failure handling and rebalancing for
  replicated and erasure-coded cluster volumes (pre-1.0 clusters are initialised again across snapshot/wire bumps; no
  new `tsdbd` config keys were added beyond adding `chunkr` to `cluster.peer.rdma.kinds`):
  - **Timers, holds, guard, and replica faults (`r9-hb`, `r9-out`).** Pure `server/pout.c` drives automatic `DOWN ->
    OUT` at `rebuild_after_s` (1800 s, renaming `out_after_s`), `opening_hold_s` (3600 s while `HBS_NODE.opening`),
    `failstop_out_s` (60 s after a fail-stop last-gasp beat up to 100 ms before exit 1), bounded operator holds (<= 24 h),
    the computed mass-OUT guard (`out_guard_pct` 25% or a whole multi-server rack DOWN, bounded by `out_guard_hold_s`
    7200 s, counted in `tsdb_cluster_out_guard_passed_total`), and per-replica `LOCAL_FAULT` replacement setting aside
    `v<N>.fault-<rid>` permanently as evidence (`server/cvolset.c`).
  - **Pure placement, `sim_place`, and MTTDL (`r9-plan`, `r9-simplace`).** `server/place.c` moves initial placement
    (`place_volume`, `place_stripe`, E9 rack rule `place_rack_survivable`) and endangered-first re-placement after OUT,
    faults, drains, and replaces into a pure module driven deterministically by `tests/sim_place.c` (`make place-soak`,
    `make place-mutants`, and `tests/sim_place.sh mttdl` producing the MTTDL table in `docs/design-cluster-data.md` §5.3).
  - **Retention for DOWN/held members & `FULL` backpressure (`r9-retain`, `r9-full`).** `server/repld.c` ignores
    `repl_retain_s` for DOWN or held members within a per-server atomic `repl_retain_down_gb` (64 GB) budget. Raises
    replication wire version to `RW_VERSION` 3 (`RW_ACK_FULL` bit 1 on ACKs): when a leader or any ISR member reaches
    `young_high_pct` (90%, clearing 2 points lower), writes are refused before WAL append / `lw_enter` with definite
    `UNAVAILABLE` (`TSDB_WHY_FULL`, `tsdb_cluster_node_full`, `tsdb_cluster_full_refusals_total{volume}`), while settles,
    GC, digests, and drops continue.
  - **Degraded settles, checked stripe fills, version barrier, `MK_GC_RELEASE`, and reconcile (`r9-degsettle`,
    `r9-fill`, `r9-whole`, `r9-reconcile`, `r9-return`).** Cluster EC settles wait up to `ec.settle_wait_max_s` with
    exact 1 position DOWN (`m >= 2`) before settling degraded across `k'+m-1` positions (`src/eccold.c`, `.ec`
    `positions` bitmap). `server/sfill.c` (`rebuild_concurrency` 4, `PL_KIND_CHUNKR` = 8, `CS_OP_OBJLIST`) copies 1x
    from `prev` or decodes whole cells from `k` sum-verified survivors, checks rebuilt cells, scrubs on read-back,
    notifies log replicas (`CS_OP_REOPEN` -> `eccache_reopen`), and reports `whole` once all objects below barrier
    `stripe_version` `V` are verified (`META_OP_STRIPE_WHOLE` conditional on `V`; `tsdb_sfill_objects_total{method}`).
    Every chunk delete — partial fills and replaced holders included — goes through committed `MK_GC_RELEASE` /
    `MK_GC_RELEASE_DONE` (`src/ecgcmk.c`) and guarded `CS_OP_DEL_REL` (`server/chunksrv.c`). `server/sreconcile.c` runs
    two-way `CHUNK_LIST` reconciliation against `OBJLIST` and `<state-dir>/chunk_stores` on start and return. Returning
    servers take back `FILLING` stripe positions (`place_return`) and cancel unjoined log moves (`cmove_cancel_auto`).
  - **Margin pacing, operator verbs, balancer, and Jepsen (`r9-pace`, `r9-ops`, `r9-balance`, `r9-jc`).**
    `server/pace.c` paces rebuild and balance traffic on separate `PACE_SEND`/`PACE_RECV` buckets by lowest active margin
    (margin 0 unlimited, margin 1 >= 4x `rebuild_mb_s`, margin >= 2 at `rebuild_mb_s`, balance at `balance_mb_s`
    yielding to rebuilds, halved on foreground query/WAL-sync p99 load; `tsdb_pace_*`). `server/balance.c` adds the pure
    greedy balancer across log, stripe, and leader lists (5% concurrent, 25% automatic cap, live setting `balance`
    default `on`, bumping `META_SNAP_VERSION` to 12 / `"TME9"`, CLI `tsdb cluster balance [--apply]`). `server/cnode.c`
    and `tools/cluster-cli.c` expose `node hold|out|drain|replace|destroyed` and `volume move --pos`. `make
    jepsen-cluster-r9` (`tests/jepsen/cluster_r9.h`) adds 9 R9 nemeses (`out`, `back`, `two`, `mfail`, `m1`, `slowloss`,
    `hold`, `stripeset`, `full`) across `--geometry 4+2|8+2|8+4|16+4|r3` and 4 selftest mutants (`noguard`, `wholeearly`,
    `fillnocheck`, `partialdelnow`).

- **Re-encode and online redundancy conversion (`R10`, production in 0.11.0; `docs/cluster-preview.md`, `docs/tier.md`,
  `docs/tasks/r10-reencode.md`).** Adds background E6 re-encoding on single-server tiers and cluster EC volumes, and
  online redundancy conversion on replicated cluster volumes (`replicas=N <-> ec=K+M` and `ec <-> ec`) without moving
  series to a new volume.
  - **Metadata snapshot version bump (`server/meta.[ch]`).** Conversion state (`conv`, `conv_cancel_gen`,
    `mixed_redundancy`, `stripe_pos[].retired_ver`, `VOLUME_LIVE_OBJS`, and `STRIPE_SET` live-object refusal) bumped
    `META_SNAP_VERSION` from 8 to 9 (`"TME6"`, subsequently raised to `META_SNAP_VERSION = 12` / `"TME9"` by R13/R14/R9;
    pre-1.0 clusters are initialised again, never upgraded).
  - **New operator verbs (`tools/cluster-cli.c`, `tools/tsdb-cli.c`).** Adds
    `tsdb cluster volume redundancy PEER VOLUME (ec=K+M | replicas=N | --cancel) --secret-file F` (progress in
    `tsdb cluster status volume V [--json]`) driven on the Raft leader by `server/credund.c` through
    `grow -> record -> reencode/unsettle -> drop -> shrink` (`CLUSTER_OP_VOLUME_REDUNDANCY = 26`, `MK_UNSETTLE = 14`,
    `rebuild_mb_s`-paced `conv_main` worker, retired-position orphan cleanup before `STRIPE_DROP`, minimum-margin
    reporting in `server/margins.c`, and E38 `cluster_versions_mixed()` pause hook). Single-server tiers configure
    redundancy via `tsdb DIR tier set --redundancy K+M [--volume N]` (applied live to new settles and E6/`--shrink`
    re-encodes via `tierctl`).
  - **E6 background re-encode & fault injection (`src/ecpolicy.c`, `src/settle.c`, `src/merge.c`, `src/ecswap.c`,
    `src/eccold.c`, `src/ecapply.c`, `tests/jepsen/cluster_r10.h`).** Combines keys with `> 4` combinable `.ec`
    objects or `> 10%` tombstoned rows under frozen retention cutoffs and logical digest verification, treating
    re-encodes as merges for the latest table (`lt_merge_marks`) and insert backpressure (`db_wait_merges`), with intent
    v4/v5 crash recovery and Jepsen coverage (`jepsen --tier 6 --reencode`, `jepsen-cluster-r10 --convert`).

- **Cluster scrub, two-class disks, operator CLI, and Prometheus metrics (R12–R14; `META_SNAP_VERSION` 10 -> 11 -> 12 /
  `"TME7"` -> `"TME8"` -> `"TME9"`, `RW_VERSION` 3, `PL_CL_VERSION` 11, `MK_DROP_OBJ` = 15).** Completes background
  data integrity verification, NVMe/SSD/HDD device classes in one server, live cluster settings, structured status
  views, salvage, and 55 cluster metric families (pre-1.0 preview clusters are initialised again across snapshot bumps;
  `--chunk-dir` / `cluster.chunk.dir` and `tsdb chunk-store init` are removed and replaced by `--disk` / `storage.disks`
  and `tsdb disk init`):
  - **Background scrub, chunk repair, and automatic damage healing (`R12`: `src/chunkscrub.c`, `server/chunkrepair.c`,
    `src/scrub.c`, `server/scrubd.c`, `server/cheal.c`, `tests/jepsen/cluster_ec.h`).** Per-store chunk scrub paces at
    `scrub_mb_s` (50 MB/s) within `scrub_days` (14), pauses locally during heals/fills/`CHUNKR`/`CHUNKB`, persists
    advisory progress in `<store>/SCRUB`, reports damage once per pass via `CS_OP_DAMAGED`, and marks a store
    `DOWN_DAMAGED` (triggering immediate device `OUT`) above `scrub_out_count` (8/UTC-day). Volume leaders repair
    damaged chunks under `ecgc_oid_lock` (`ecgc_oid_is_live` before decode and put — never resurrecting retired or
    GC-pending objects) by RS-decoding from `k` sum-verified survivors and issuing `CS_PUT_F_REPLACE` at `writer_epoch`
    with read-back scrub. Log replicas scrub young parts and `.ec` files via `pread` (never mmap, avoiding `SIGBUS`),
    mark damaged replicas `CL_HEALTH_DAMAGED`, leave ISR when keeping `min_isr`, and heal automatically on the Raft
    leader (`cheal_duty`: planned transfer + `REPLICA_RESET`, preserving `v<N>.lost-<rid>`). Verified by Jepsen nemeses
    `rotparity`, `rotcold` (with D9 GC-vs-repair check), `rotthenm`, and `rotyoung`.
  - **Two-class disks (`nvme`/`ssd`/`hdd`), per-disk fault isolation, per-disk FULL, local moves, device `DOWN`/`OUT`,
    and host adoption (`R13`: `src/disk.[ch]`, `src/chunkmove.[ch]`, `server/disks.[ch]`, `server/cvolfs.c`,
    `server/chunksrv.c`, `server/place.c`, `server/balance.c`, `tests/sim_place.c --classes`,
    `tests/jepsen/cluster_r13.h`).** Adds `tsdb disk init|show` (`/sys` NVMe/SSD/HDD detection and 100×4 KiB
    `fdatasync` latency check, `<disk>/DISK` metadata), `--disk PATH[:CLASS]` (`storage.disks`), `--role`,
    `--allow-shared-device`, and `--adopt OLD` (`cluster.adopt`). Places log replicas across UP fast disks (weighted by
    ingest, `nvme` before `ssd`, `log_on_hdd` fallback), places chunks on capacity disks (shared fast disks only on
    flash-only servers, draining locally via `src/chunkmove.c` at 0 peer bytes once HDDs are added), and prefers
    single-class stripe groups. Isolates each disk as its own fault domain (`src/health.c` `O_DIRECT` probes at
    `disk_stall_s`, per-store 2-worker pools, fast-disk `DOWN` deposing only its volumes without exiting `tsdbd`),
    tracks per-disk bytes by use (75/80/90% marks, per-volume `TSDB_WHY_FULL`, early retired-part release, non-shrinking
    merge hold, 95% chunk put cap), drives per-disk `DOWN`/`OUT` timers, sibling-HDD local rebuilds, fast-disk log
    rebuilds, host `--adopt OLD` recovery, and `tsdb cluster disk out|replace|class`, gated by `sim-place-soak-classes`
    and 5 R13 Jepsen disk nemeses (`hddeio`, `nvmestuck`, `diskloss`, `diskback`, `nvmefill`).
  - **Operator CLI, `creport` metrics, live settings, and salvage (`R14`: `server/creport.[ch]`, `src/ecsalvage.[ch]`,
    `tools/cluster-cli.c`, `docs/metrics.md`).** Adds heartbeat-section and metrics registries exporting 55 cluster
    metric families for P4 alerts plus `HBS_PROGRESS` (rebuild bytes/stall, settle backlog, scrub age, drain bytes).
    Restructures `tools/cluster-cli.c` into a declarative verb table with `help` and `status` views (`status`,
    `status volumes`, `status volume V`, `status disks`, `--json`). Adds live cluster settings (`tsdb cluster settings
    show|set`, `META_OP_SETTINGS` CAS on `settings_version`, D25 23-live/16-init-only whitelist, `CLUSTER_OP_SETTINGS`
    = 21, live consumer watch hooks). Hardens `node destroyed` against still-heard members and adds `tsdb cluster volume
    salvage` (`MK_DROP_OBJ` = 15, `CLUSTER_OP_VOLUME_SALVAGE` = 27, `TSDB_WHY_LOST` write refusal and post-salvage
    resume, whole-log-group loss report).

- **Cluster disk flags, start checks, binding, and `HBS_DISKS` (`r13-start`).** Replaces `--chunk-dir`
  (`cluster.chunk.dir`) and `tsdb chunk-store init` with `--disk PATH[:CLASS]` (`storage.disks`, initialised with
  `tsdb disk init`), `--role compute|storage|both` (`cluster.role`), and `--allow-shared-device`
  (`cluster.allow.shared.device`, warning via health and `tsdb_disk_shared_device`). Chunk stores now live at
  `<disk>/chunks/` of capacity (`hdd`) disks, or of fast (`nvme`/`ssd`) disks on servers without capacity disks
  (unless `--role compute`). In cluster mode `--dir` requires `DISK` metadata too (uses its `DISK` class without `/sys`
  detection, with a warning). Enforces E58 start checks before opening the engine (refuses missing `DISK` on unknown
  paths or `--dir`, `st_dev` collisions against `/`, `--state-dir`, or sibling disks unless `--allow-shared-device`,
  live `flock` conflicts, foreign cluster/node or `DESTROYED` stores, and explicit `:CLASS` mismatches; logs and counts
  `/sys` detection mismatches in `tsdb_disk_class_mismatch`; reports known missing secondary stores `DOWN` without
  re-creating them; binds unbound disks via `disk_bind`). Registers heartbeat section `HBS_DISKS` (section 12) on all
  cluster members including witnesses, and proposes `STORE_ADD` / `MEMBER_ROLE` on the Raft leader.

- **Cluster metadata snapshot version 10 and R13 disks, roles, store states and R12/R13 settings (`r13-meta`).** Bumps
  `META_SNAP_VERSION` from 9 to 10 (and entry magic from `"TME6"` to `"TME7"`; snapshot version 9 and `"TME6"` entries
  are refused by name — pre-1.0 preview clusters are re-initialised, not upgraded). Adds per-member registered disks
  (`META_DISKS_MAX = 64`: 16-byte globally unique `store_id`, class `nvme`/`ssd`/`hdd`, uses `log`/`chunk`, size, p50
  sync latency, state `UP`/`DOWN`/`OUT`/`DESTROYED`), declared server `role` (`both`/`compute`/`storage`) and computed
  `capability` updated at apply from UP disks and `log_on_hdd` (E20, E49, E52), ops `META_OP_STORE_ADD`,
  `META_OP_STORE_CLASS`, `META_OP_STORE_STATE` (`OUT` only from `DOWN`; `DESTROYED` only from `OUT` and final;
  `OUT -> DOWN` refused), and `META_OP_MEMBER_ROLE`,
  7 new cluster settings words (`scrub_days` 14, `scrub_mb_s` 50, `scrub_out_count` 8, `log_on_hdd` 0, `young_warn_pct`
  75, `young_move_pct` 80, `disk_stall_s` 10; `META_SETTINGS_WORDS = 38`) with `tsdb cluster init` flags and `status`
  output, `cluster_member_disks()` and `cluster_vol_rec`/`cluster_copy` fields for drivers, and `meta_check_step`
  invariants for log/stripe placement capability and `DESTROYED` store finality.

- **Cluster metadata snapshot version 9 and R10 conversion metadata (`r10-meta`).** Bumps `META_SNAP_VERSION` from 8
  to 9 (and entry magic from `"TME5"` to `"TME6"`; snapshot version 8 and `"TME5"` entries are refused by name — pre-1.0
  preview clusters are re-initialised, not upgraded). Adds persisted redundancy conversion state (`META_OP_VOLUME_REDUNDANCY`,
  `META_OP_VOLUME_CONV_STEP`, `META_OP_VOLUME_CONV_CANCEL`, phases `GROW -> RECORD -> REENCODE -> DROP -> SHRINK`,
  `--cancel` before `DROP`, and E24 `min_isr` update at `RECORD`), per-position `retired_ver`, leader live-object count
  reports (`META_OP_VOLUME_LIVE_OBJS`, skippable heartbeat section `HBS_LIVE_OBJS`, and `STATUS` heard records carrying
  live-object vectors), and `STRIPE_SET`'s live-object refusal when dropping retired stripe positions (refused while
  unknown or above 0 at any `stripe_version` below the position's `retired_ver` under the volume's current epoch).

- **Cluster metadata snapshot version 8 and R9 operator CLI verbs (`r9-ops`).** Bumps `META_SNAP_VERSION` from 7 to 8
  (and entry magic from `"TME4"` to `"TME5"`; snapshot version 7 and `"TME4"` entries are refused by name — pre-1.0
  preview clusters are re-initialised, not upgraded). Persists `replaced_by` on `meta_member` (`META_OP_NODE_REPLACE`)
  so `node replace` survives Raft leader failover, implements Raft leader handlers and CLI verbs for
  `tsdb cluster node hold (--for DUR | --release)`, `node out`, `node drain [--cancel]`, `node replace (NEW | --cancel)`,
  `node destroyed`, and `volume move --pos P --to NODE`, adds `DRAINING` crash/restart/intent tracking and `prev`-source
  protection during stripe fills, and extends `tsdb cluster status` with D23 failure settings, active mass-OUT guard,
  per-member down/hold/OUT-deadline/replace fields, and active stripe fills.

- **Cluster metadata snapshot version 7 (`r9-meta`).** Bumps `META_SNAP_VERSION` from 6 to 7 (and entry magic to
  `"TME4"`; snapshot version 6 and `"TME3"` entries are refused by name — pre-1.0 preview clusters are re-initialised,
  not upgraded). Adds member down timers and reasons (`down_since_ms`, `down_reason`), bounded operator holds
  (`META_OP_NODE_HOLD`, `hold_until_ms`, at most 24 h), `META_DESTROYED` (final, from `OUT` only) with reversible
  `OUT -> UP` (new incarnation; `OUT` keeps peer address and identity reserved until `DESTROYED`), per-position EC
  stripe fill states (`whole`/`filling`, `prev`, `set_ver`, `META_OP_STRIPE_WHOLE`), pure `meta_vol_margins`, and R9
  cluster settings (`rebuild_after_s` renaming `out_after_s` and CLI flag `--rebuild-after-s` renaming `--out-after-s`,
  `opening_hold_s`, `failstop_out_s`, `out_guard_pct`, `out_guard_hold_s`, `repl_retain_down_gb`, `young_high_pct`,
  `balance_mb_s`, `rebuild_concurrency`).

- **`tsdbd --buffer-rows` (`flush.buffer.rows`), at most 16M rows.** The memtable rows of one volume before it is
  flushed (default 1048576). tsdbd refuses a value above 16777216 (`TSDB_BUFFER_ROWS_MAX` in `tsdb.h`), and so does
  an open with `tsdb_options.buffer_rows` above it (`TSDB_ERR_INVALID`): writes are held back at twice the value,
  and at the 2^30 the option first took one series reached its row cap first, so writes failed with NOMEM instead
  of waiting for the flush.
- **Disk format 10 (changed; breaking).** 0.11.0 writes format 10: columnar WAL records (`WAL_KIND_COL`, kind 2: a
  write of 256 rows or more as zstd-compressed columns) and the `F64_FOR` flag (0x40) in float64 fixed-point blocks,
  besides the new block kinds and scales below. A 0.10.x binary would have cut a columnar record as a torn WAL tail
  (acknowledged rows lost without a word) and called the new blocks damage; with the number raised it refuses the
  database at open, naming both versions. 0.11.0 refuses a format-9 database (0.10.x) the same way, and `tsdb DIR
  upgrade` does not carry 9 over in place. **Carry a 0.10.x database over by export and import**: with 0.10.x,
  `tsdb DIR export -o FILE` (stop tsdbd first); with 0.11.0, `tsdb NEWDIR import FILE`. A format-8 database (0.9.0,
  0.9.1) is still carried over in place by `tsdb DIR upgrade`, now straight to 10 (docs/compatibility.md).
  The stream does not carry logins (copy `USERS`, whose format did not change), the volumes (`import
  --create-volumes`) or a change feed (`feed enable` again). A database written by a development build of 0.11.0
  before this change says 9 but may hold columnar records: export it with that build, never with 0.10.x.
  The cluster peer protocol (`PL_CL_VERSION`) is 11 for the same reason: replication carries columnar records, and
  a 0.10.x peer (10) is now refused at HELLO, naming both versions, instead of stalling on the first such record.
- **Codec format improvements (`BLK_INT_FOR`, `BLK_BOOL_PACK`, `BLK_TS_FOR_BP`, dividing decimal/binary scales).**
  Part of disk format 10 (above; all existing block kinds `0..17` and scale indices decode bit-for-bit identically):
  - `BLK_INT_FOR` (kind 18) adds per-vector delta/direct frame-of-reference, 33–63-bit `pack64`, and PFOR outlier
    patching (up to `nv/32` low/high exceptions) for `TSDB_INT64`, shrinking steady counters (-20% to -42%), counters
    with resets/spikes/nulls (-35%, 9.7x faster decode), stationary rates (-6%, 1.7x faster decode), and 40-bit deltas
    (-19%, 11x faster decode).
  - `BLK_BOOL_PACK` (kind 19) adds direct per-vector `uint32` bit-packing and varint RLE for `TSDB_BOOL` and
    `TSDB_STATE`: coin flips drop from 1.29 to 1.01 bits/val raw (6x faster decode), steady door/machine-mode runs drop
    54–67% to 0.02–0.06 bits/val raw (7x faster decode, no ZSTD).
  - `BLK_TS_FOR_BP` (kind 20) adds per-vector bit-packed grid/delta FOR for jittered timestamps under the 1/8 timestamp
    ZSTD threshold, shrinking +-50..200 ms jitter by 5–19% while decoding 1.5–3.4x faster without ZSTD.
  - Dividing decimal (`10^-1..10^-6`) and binary (`2^-1..2^-10`) scales appended to `BLK_DECIMAL_BP` (indices 35..50)
    and `BLK_F64_DECIMAL` (indices 46..61), probed only when `10^0` already passes (zero cost on fractional/noisy
    floats), shrinking multiples of `10^f`/`2^b` by 43–54% and decoding 2.6–2.9x faster.

**Erasure-coded cluster volumes settle, check, and collect chunks across replicas (R8-1, production in 0.11.0).**
Erasure-coded volumes (`--redundancy ec=k+m`, no `--ec-experimental` flag) now settle whole partition keys across the
cluster's log replicas and chunk stores, check their retired copies with a logical digest, garbage-collect retired and
orphan chunks by committed markers, and persist divergence across restarts:

- **Cluster settle cut (`PPOS`, `MK_COLD`, intent v5).** A volume leader settles whole keys past `--ec-settle-grace-s`
  (no per-part, coarse, or eager mode; level-0 insert-written parts rewritten first; skipping keys near retention expiry
  or on diverged engines; waiting up to `--ec-settle-wait-max-s` for a dropped stripe position and flushing active
  memtable rows after `--ec-settle-force-s`). It encodes and puts chunks over `CHUNKB` (`--chunk-rate-mb-s`), closes
  writes into the key's days via the settle gate (`jr_serial`), cuts at log position `Z`, writes `.ec` index files
  (`requires=cluster,tier,ec` in META, `FORMAT_VERSION` still 9), and ships `.ec` + late `Y` parts with `MK_COLD`.
  Every log replica applies `MK_COLD` via intent v5 (listing `.ec` parts under fresh block numbers in the leader's order
  with `Y` above them, retiring own parts with `ppos <= Z` as `settled_*`, stopping `DIVERGED` at any part above `Z`).
  Every cluster EC volume maintains a checksummed append-only `PPOS` file tracking each part's log position (`tests/test_ppos.c`,
  `test_eccold`, `test_ecapply`).
- **Logical digest & copy-rot tolerance (E26, D25).** After the swap, the leader computes a logical digest of the visible
  rows (under the retention cutoff at `now_ms`, plus a canonical tombstone union when parts lie below) and appends
  `MK_DIGEST` (13, `MK_TYPE_LAST`; 14-15 reserved for R10). Replicas verify their `settled_*` copies' checksums and
  logical digest against `MK_DIGEST` before releasing them at `--ec-settle-keep-s` (syncing the directory after unlink);
  checksum rot in a kept `settled_*` copy (and on single-server/leader byte-digest checks, when the `.ec` object matches
  its record) logs and counts the copy lost while continuing to serve the `.ec` part (`test_ecdigest`, `test_keep`).
- **Epoch fencing & cluster chunk GC (`MK_GC`).** Chunk epochs follow the volume's metadata epoch (leaders pin their
  own `lead_epoch`, and unsure stores are raised only from a caught-up metadata copy). Direct chunk deletes and open
  sweeps are disabled on cluster EC volumes; chunks are deleted only after a committed `MK_GC` (12) marker recorded in
  each member's durable `GCMK` file (`MK_GC_RETIRED` past `obsolete_part_lifetime_s` with zero O(1) open holds;
  `MK_GC_ORPHAN` under E14's four conditions while `gc_suspended` is false; `MK_GC_DONE` after `CHUNK_DEL` across the
  stripe). `test_chunkpeer`, `test_ecgc`, `test_cluster ecbasic|ecgc`.
- **Durable `DIVERGED` (`tsdb DIR volume diverged`).** Divergence from a failed digest or a cold-apply part above `Z` is
  written to a checksummed `DIVERGED` file before taking effect, survives restarts, stops replicated volumes (`LOCAL_FAULT`
  in heartbeats, `TSDB_WHY_DIVERGED` in `STATUS`/`TOPOLOGY`/`UNAVAILABLE`, `tsdb_volume_diverged` metric), and refuses
  `--clear` on cluster volumes (use `tsdb cluster replica reset` to rebuild the replica instead; `test_diverge`,
  `test_cluster diverged`, `fuzz_diverge`).
- **Sequential granule cache prefetch & 22-node `16+4` testing (`r8p-prefetch`, `r8q-geom`).** Sequential misses in the
  EC granule cache read ahead 4 to 32 granules within a quarter of the cache budget (`test_seam`). `test_cluster ec16`
  and `jepsen_cluster --ec 4+2|16+4` (`partial`, `diskloss`, `rot`, live per-replica reads) verify both geometries.
- **Single-server re-encode (`r10-reencode`).** Single-server tiers automatically combine keys exceeding `ecpolicy_objects_max`
  (4) objects or >10% hidden tombstone rows into one `.ec` part via intent v4 (`test_settle`, `test_ecswap`).

**The cluster's metadata snapshot is now version 5 (R4: replica set changes).** A volume's record has a replica set
version, a move in progress (`replaces`), the target of a planned transfer and four new settings (`rebuild_mb_s`,
`rebuild_max`, `transfer_wait_ms`, `leader_balance_s`, off by default); `REPLICA_RESET` is a new metadata operation.
A server whose state directory holds metadata of another version refuses to start with a line naming both versions (a
metadata log without a snapshot stops at its first entry with such a line: the log's entries are marked "TME2" now):
a cluster made before this change is initialised again, not upgraded (as for every change of the preview).

**The cluster's metadata snapshot is now version 6 (R8: erasure-coded volumes).** A volume's record says its
redundancy (replicas, or `ec` with k and m), and an erasure-coded volume's record holds its stripe group (k + m
members, one per position, picked by the leader of the group from the members whose heartbeat reports a chunk store
up), its `stripe_version` and `gc_suspended`. `tsdb cluster volume add PEER NAME --redundancy ec=4+2` adds one (its log
on m + 1 servers, `min_isr` m; refused naming how many members qualify), `tsdb cluster status` shows the group, a
force-leader (and a restore, once built) suspends its orphan collection and `tsdb cluster volume gc resume PEER VOLUME` resumes it.
STRIPE_SET, GC_SUSPEND and GC_RESUME are new metadata operations, and the log's entries are marked "TME3": a state
directory of version 5 (or a log of "TME2") is refused with a line naming both, and the cluster is initialised again.
A REPLICA_REMOVE that would leave a volume fewer replicas than its `min_isr` is now refused, for every replicated
volume: `min_isr` never asks for more copies than the volume has (a volume of 2 replicas and `min_isr` 2 is shrunk by
moving a replica, or after lowering `min_isr`, never by a plain remove).

**The peer protocol is now version 10: the replication driver checks its own messages.** Every replication message,
file request and file description between cluster members now ends its fields with an 8-byte check (XXH3-64) that the
receiver verifies before it acts on any of them, whatever `--peer-check` says, `none` included; it never covers the
rows themselves, which carry checksums of their own. A message whose check fails is dropped, counted in the log and sent
again by its sender. Without it, under `none`, a single flipped bit in a replica's acknowledgement could let the leader
count rows as safely stored on that replica before they were, and a power loss there could then lose acknowledged
rows. It costs about 17-20 ns per message, encode and decode together. A member of version 9 is refused by one of 10 with a line
naming both: upgrade every member together.

**The peer protocol is now version 9: the data links' frame check is an option, off by default.** `tsdbd
--peer-check none|header|full` (key `cluster.peer.check`): `none`, the default on every transport, puts no check bytes
on a frame (the wire is trusted to Ethernet's and TCP's checksums, and the payloads that matter, WAL records, files
and chunk cells, carry checksums of their own that their receivers verify); `header` an 8-byte XXH3-64 over each
frame's header and the first 256 bytes of its payload, a fixed cost per frame; `full` the XXH3-128 over the whole frame
described below. A link runs at the stronger of its two ends' levels, so turning it on at one node covers all its
links. In every mode the receivers now bound what a flipped bit in a header or control field could do: replication
messages are checked against the log before they are acted on (an ACK beyond the log, a record unlike its descriptor,
a metadata-only message from a peer are dropped and sent again), a driver frame on a bulk link or an unknown status in
a file transfer's DONE ends the link, a forwarded frame carries a checked frame id and must be of its link's kind, and
a chunk put's meta and every chunk request carry a checksum of their own, with answers matched to their call by op.
`tsdb cluster status`, the client STATUS and the metrics port (`tsdb_peer_links{kind,check}`) say how many links run
at each level. A node of version 8 is refused at HELLO with a line naming both versions; a cluster made before this
change is initialised again (docs/design-rdma.md §6).

**The peer protocol is now version 8: the data links check every frame with XXH3-128 instead of HMAC-SHA256.** The
servers of a cluster run on their own network, so a data-link frame (replication, forwarding, chunks, snapshots) is
checked for corruption, loss, repetition and reordering, not authenticated: XXH3-128 of its type, header and payload,
seeded with a per-connection salt and its sequence number (16 bytes, where the HMAC tag was 32). The handshake still
proves the cluster secret both ways with HMAC-SHA256, so a server of another cluster or a wrong address cannot open a
link. HELLO offers the check types a server runs and HELLO_ACK names the one chosen, so a keyed MAC can be added later
as another type (docs/design-rdma.md §6 and §3.3 have the measurements on the test servers' Xeons: the tag cost
a link about 4 CPU-seconds per GB on each side, the check 0.02-0.07 more than no check at all from 16 KiB frames on
(the hash alone: about 0.03 per GB on one core on 16 KiB to 1 MiB frames, 0.4 on 64-byte ones); a link over TCP on
40GbE moves 26-35 Gbit/s with it from 16 KiB frames on, where the tag held it at 1.9). A node of another version is
refused at HELLO, and the server it dials logs a line naming both versions (the dialing node, whose HELLO_ACK never
comes, does not); a cluster made before this change is
initialised again. xxHash's `xxhash.h` (0.8.3, BSD-2-Clause) is vendored in
`server/xxhash/`.

**The peer protocol is now version 7** (R4's command from the metadata group's leader to a volume's member, and the
member's READY): a node of an older build is refused at HELLO, and a cluster made before this change is initialised
again.

**Rebuild by snapshot (R4: rebuild, catch-up past the caps).** A replica that cannot catch up from the log (a new copy, a
reset one, a member that was away longer than `repl_retain_mb` or `repl_retain_s` allow) no longer stays a learner: it
asks the volume's leader for a snapshot, receives it on a link kind of its own (kind 5), and installs it. The snapshot is
the leader's crash image at its commit point, made while writes go on: hard links of every part, the log segments and
the files of commits in flight, and SERIES, STATES, RETENTION and CLASSES copied last under a lock barrier that adds no
lock to the engine's order. The receiver checks every file against the leader's hashes, every part's checksums and its own
free space (the snapshot's size plus 10%, at least 1 GiB more: the old directory stays until the new one is in place),
swaps the directory in, and opens it as a restart would, under a raised open generation; its fence is never lowered and
its `led` never raised. New settings of `tsdb cluster init`: `--rebuild-mb-s` (200: the sender's rate per link),
`--rebuild-max` (2 snapshots sent, and as many received, at once), shown by `tsdb cluster status`, fixed for the cluster's
life. Not built: a limit on the receiving side, reuse of files the receiver holds, rebuild progress in `status`. A
snapshot of an erasure-coded volume carries its `.ec` parts (index files and object records; the chunks stay on the
stores) and their stripe-position records (SNAPMAN version 3).
The jepsen-cluster nemeses `longdown` (a replica down past `repl_retain_s` must come back through a snapshot) and `rebuild` (a removed replica directory refused, then `replica reset` and rebuilt by a snapshot) run this rebuild under faults on the kv and classes workloads, with the planted bug `snapdroppart` as their selftest; its other evidence is `test_cluster` and `test_snapshot`.
`tsdbd`'s `status` and metrics port show `snap.*` and `tsdb_snapshot_*` (docs/metrics.md). Tests: `test_snapshot` (the
make and the install, with power loss at every step), `test_cluster snap* addsnap keepcap`.

**Replica set changes and `tsdb cluster replica reset` (R4).** A volume's set of copies can change under a running
cluster: a copy is added (as a learner), removed or replaced, and the leader's replication core follows without a
restart (`repl_reconfig`). A removed copy's directory is deleted once the removal is committed; a directory that no longer
belongs (another replica id, or one that a server finds after having been down through a removal) is set aside as
`v<N>.stale-<rid>`, never opened and never deleted by tsdb. A directory that is missing while the group recorded an open of
it is refused at start with a line naming `tsdb cluster replica reset PEER VOLUME NODE`, which gives the copy (one that
neither leads nor is in the in-sync set) a new replica id, sets a directory still there aside as `v<N>.lost-<rid>`, and
rebuilds the copy from a snapshot. It is never done by itself: an unmounted disk looks the same as a lost one.

**A replica's replay start (R4, r4-replay).** A replica names the segments it has flushed in RSTATE (`kept`) and its
open no longer replays them, and it tells the leader the first position it would replay, apart from its log start. The
leader's class switches now wait for that (seconds after a failover) and no longer for `repl_retain_s` (30 minutes by
default). The change is in the replica's RSTATE contents and the ACK; the on-disk formats are as before.

**Moving a log replica (R4, r4-move).** `tsdb cluster volume move PEER VOLUME --log --from A --to B` moves a
volume's copy from one node to another in the background: B is added as a learner, fills and joins the ISR; a transfer
first if A leads; A leaves the ISR only while the ISR without it keeps the size it had before B joined (a lagging member
makes the move wait); then A is removed and B takes its slot. `--cancel` removes the learner. The metadata group's
leader drives it (`server/cmove.c`), a new one carries it on. The reply of `CLUSTER_OP_STATUS` has three more transfer
counters (moves started, done, cancelled) and, after them, a string with the moves running: a `tsdb cluster status`
of an earlier build fails to decode a newer server's reply, and the other way round (no version number moved; the
cluster is a preview). jepsen-cluster's `churn` nemesis now runs, with a check of every move's ISR over the nodes'
traces. Tests: `test_cluster move*`, `removesnap` (a removed replica no longer leaves its `v<N>.snap`), `make
move-mutants`.

**Planned leader transfer and leader balance (R4, r4-transfer).** `tsdb cluster volume transfer` moves a volume's lead
to a member of its ISR: the leader drains (writes answer UNAVAILABLE PROMOTING, retry after 50 ms), says READY to the
metadata group's leader, and a promotion of that member alone follows; with `leader_balance_s` set (it is 0, off, by default: the pause of a transfer is not measured on real servers yet), a volume moves back
to its preferred leader (its first replica) once the metadata group's leader has seen that member up and in the ISR
that long without a break (a member whose heartbeats flap starts the hold again at each break, so the volume does not
follow it), one transfer per server
and one start a second, with a backoff after each failed one. The reply of `CLUSTER_OP_STATUS` has, after
`users_caught_up`, a u32 count and that many u64 transfer counters (`CL_TR_*` in `server/cluster.h`: started, done, timed
out, cancelled, fallen back to failover, by balance, drains timed out, records admitted blind, READYs, replica cuts), and each volume line of `tsdb cluster status` names its `preferred`
leader: a `tsdb cluster status` of an earlier build fails to decode a newer server's reply. Tests: `test_cluster
transfer*`, `balance*`, `make transfer-mutants`.

**Replica set changes in the replication core (R4, r4-core).** `src/repl.[ch]`: `repl_reconfig` (a member added, removed or reset under a running core; refused with
`REPL_E_PENDING` while actions are queued, `REPL_E_INVALID` for a deposed leader), the replica set version in every
replication message (`repl_set_version`; a message of another version is dropped and counted), `repl_leave` (a move's
shrink, D11), `repl_meta_promote_to` (a planned promotion names its target, D14) and the ACK's replay start
(`repl_replay_start`, D17). The replication frames are now `RW_VERSION` 2 (set version and replay start) and the peer
protocol version 6, so a node of an older build is refused at HELLO instead of having its frames dropped: a cluster
made before this change is initialised again, not upgraded (as for every change of the preview).

**A replica volume's RSTATE file is now format 2 (R8: it records a COLD marker in progress).** A replicated volume
whose RSTATE is format 1 is refused at open with a line naming the format: a cluster made before this change is
initialised again, not upgraded (as for every change of the preview).

**Tests and a benchmark for requests through any cluster member (S2-2; harness and docs only, no server change).**

- `tsdbc-bench via --via H:P --volume NAME`: the same load sent to the leader of a cluster volume and then to another
  member that forwards it, alternating in each repetition; prints, as the mean and standard deviation over
  `--reps`, requests a second, the p50 and p99 of writes and reads and the server CPU per 1000 requests, and the hop as
  the paired difference. `test_cluster viabench` runs it.
- jepsen-cluster: the workload `kv-via` (kv's volume of 3 replicas, every client on a random member) with check 6,
  read-your-writes, and the nemesis `fwdstall` (a non-leader holds its forwards for 2 s) with check 7, "old frame": a
  write acknowledged after being held past the forward age fails the run. `make jepsen-cluster` runs the workload
  (and `JEPSEN_VIA_NEMESES`, default `fwdstall`, as one more loop); `make jepsen-cluster-selftest` plants
  `TSDBD_FWD_MUTANT=fwdoldframe` and replica reads (`TSDB_REPLICA_READS=1`) and requires both to fail.
- `docs/cluster-preview.md`: "Writes through any server" (forwarding, what an unknown outcome looks like, the address
  in MOVED); `docs/design-ha-modes.md` S2 row and `docs/design-cluster.md` say what is built.

**Cluster volumes (preview, R3): `tsdb cluster volume add`; a cluster node keeps data in cluster volumes only.** This
changes what a node of the 0.10.0 preview accepts, and its metadata snapshot (version 3) and peer protocol (version 3):
a cluster made with 0.10.0 is initialised again, not upgraded (as for every change of the preview).

- Data links on the peer port (transport only; nothing sends over them yet): the peer protocol is now version 4, whose
  HELLO ends with a link kind (metadata, log, bulk). Per pair of servers a log link (small frames, zstd-1) and a bulk
  link (part files in throttled chunks, resumable from the receiver's offset, an xxh64 per file) have sockets of their
  own, so a large file never delays a small insert; every frame carries a tag under a key of its own link, and a
  slow peer meets a bounded queue; an accepted connection replaces a live link only after it passed AUTH.
  `server/peerlink.[ch]`, `docs/design-cluster.md` 5.1.1.
- `tsdb cluster volume add PEER NAME [--replicas N]`: the group gives the volume the next number, places its copies on
  N members that are up and may hold volumes (one per rack where it can; fewer is refused) and records it. Each of
  those servers makes `<dir>/v<N>` (`META` with `volume=`, `volume_uuid=`, `cluster=` and `requires=cluster,replica`,
  `FNO`, the copy's replica id), raises the copy's open generation at every start, and serves it only once the group has
  recorded that generation and the open's random nonce (`REPLICA_OPEN`), judged against a metadata copy that has
  caught up with the server's own start; a directory whose generation is below the record's, that saved the record's
  generation in another open, or whose replica id differs, is refused, naming both. A `v<N>.tmp` left by a crash is
  removed and made again; a copy's `REPL` (the replica id, open generation and nonce, in two checksummed slots, format 2)
  that is missing, has no valid slot or belongs to another volume, cluster or node refuses the volume, naming the path, and
  one slot damaged skips the open generation ahead by 2^32, is still judged an older copy when its surviving slot is far
  behind the record, and stays "unsure" on disk until a save sets `led` = `fence`; a server makes at most 256 cluster volumes and says so in its log when given more. `status` prints `volume ...` and `replica volume ...` lines.
- A server started with `--cluster` refuses to start with series in its own directory or lines in `VOLUMES` (naming
  them), and with `--wal-sync-ms` other than 0; while it runs, a series in its own directory and `tsdb DIR volume add`
  are refused (`TSDB_ERR_INVALID`). A directory whose `META` says `requires=cluster` opens only inside a cluster
  server, and `feed enable` refuses it.
- Clients name a cluster volume like any volume (`tsdbc_series_at` with its name). Nothing is copied yet: a copy that
  does not lead refuses writes (`UNAVAILABLE`, reason `fenced`), and so does the leader unless its server runs with
  `TSDB_CLUSTER_WRITES=1` (for trying it out; it goes when copying works). The example client takes `TSDB_VOLUME=NAME`.
- `tsdb cluster init` stores the settings of replicated volumes (`--lease-ms`, `--drift-ppm`, `--unanswered-ms`,
  `--commit-interval-ms`, `--repl-retain-mb`, `--repl-retain-s`, `--idle-seal-ms`; the last three are used by the
  replicated volumes below, the others by the leases).
- Liveness and leases (peer protocol 5: every node of a preview cluster is upgraded together and the cluster made
  again). The loop that serves requests stamps a clock every round; while the stamp is older than 2.5 s the server
  sends no heartbeat, so a hung I/O loop makes the member go down although its cluster thread runs (workers stuck
  inside requests while the loop runs are not detected yet). Heartbeats
  carry their send time and the peers the server cannot reach; only the Raft leader's answer, given while its own
  check-quorum lease holds, extends a server's lease to `send time + lease_ms × (1 − drift)`. While its lease has run
  out a server answers reads and writes on the cluster volumes it leads `UNAVAILABLE` (reason `unreachable`, retry
  after 200 ms). The Raft leader declares nobody down before `lease_ms × (1 + drift)` after its last answer to them and
  after it began to lead. A read admitted under the lease is checked again at its first reply frame, after its
  snapshot, and refused if the lease lapsed in between. Lease clocks are `CLOCK_BOOTTIME`, so a suspend counts. A replica directory whose `META` lacks `requires=replica` is refused by the engine. The C
  client returned `TSDB_ERR_CORRUPT` for an `UNAVAILABLE` answer to a raw or values query when it did not retry; it
  returns `TSDB_ERR_UNAVAILABLE`. Tests: `test_cluster` `lease` and `hungloop`, `make lease-mutants`
  (`leaseanyvoter`, `nodrift`, `stampignored`).
- Replicated volumes keep going with a replica down (peer protocol unchanged; a new heartbeat section, `HBS_ISR`, which
  older peers skip). A leader asks the metadata group to take a silent replica out of the ISR (after `isr_lag_ms`, also
  while nothing is written) and to take it back once it has caught up; the request rides the next heartbeat and the
  Raft leader commits it only if the record's epoch and ISR version are still the ones it was based on. Below
  `min_isr` writes are refused (`UNAVAILABLE`, reason `unreachable`, retry after 1 s) while reads go on, and a write
  admitted just before the shrink is answered only once the ISR has grown back. The part files of a large write go out
  at once and are waited for under one deadline (3 s, or twice `isr_lag_ms`, plus 1 s per 32 MiB), no longer 30 s
  each, and a replica that leaves the ISR is no longer waited for. An idle leader writes a `NOW` marker every second
  (and before a drop) and seals its last segment after `idle_seal_ms` (1 s), so replicas flush the same rows. A leader
  keeps flushed segments for a lagging replica up to `repl_retain_mb` and `repl_retain_s` per volume; one that falls
  further behind gets a snapshot. Peer frames wait in a bounded inbox per volume (64 MiB; a link waits up to 0.5 s,
  then drops the frame, which is sent again), part files above 16 MiB are received into a stage file rather than
  memory, and an idle volume sends an empty heartbeat to each peer every 100 ms instead of every 5 ms. Tests:
  `test_cluster` `isr`, `minisr`, `shipstall`, `keepcap`, `idleseal`, `backpressure`; `test_repl idle_shrink`,
  `idle_heartbeat`; mutants `shrinknocond`, `commitpastremoved`, `nominisr`, `ackbelowminisr`, `shipperfile`, `nocap`,
  `noseal`, `nospill`, `noinboxbound` (`make repld-mutants`, `make lease-mutants`) and planted bug 40 in `sim_repl`.
- The cluster tutorial's step 6 adds a volume and writes to it through its leader. Tests: `tests/test_cvol.c` (cluster
  volumes in a handle: holes, routing, the engine swap under readers), `test_cluster` `volumes` and `volrefuse`, with
  the mutants `TSDB_CVOL_MUTANT=noopengen|samerid|anynonce|replnonce`.
- Users in the metadata group (S2-1; tsdbd does not log in from them yet): `tsdb cluster user add|passwd|drop|grant|
  revoke|list` and `tsdb cluster init --superuser NAME --password-file F`. The group assigns each user a uid (never
  reused) and a version that every put is conditional on; a user's record is at most 1 MiB and all users together at
  most 8 MiB. A change is answered once applied on the leader and, after `--wait-ms`, names the members that have not
  applied it yet. The metadata snapshot is now version 4, and the reply of `CLUSTER_OP_STATUS` has a byte
  (`users_caught_up`) before the image: a `tsdb cluster status` of an earlier build fails to decode a newer server's
  reply (initialise the preview cluster again, as for every change of it). jepsen-cluster's workloads propose no user
  operation yet; the metadata simulator (`make meta-soak`) covers them. Tests: `test_meta` (users, limits, the
  snapshot's user rules), `test_cluster users`; mutants `userstaleok`, `uidfromproposer`, `nousersbudget`
  (`make meta-mutants`), `dropnotcommitted`, `caughtupearly`, `floornoapplied` (`make lease-mutants`).

**Statistics over the network, protocol 15 (floor stays 12).** Everything of `docs/design-stats.md` that was embedded-only
is now a request to `tsdbd`: the storage numbers of series, and the numbers, hot series and request costs of tenants.
Older clients keep working (new ops only); the clients send them only to a server that says 15 or more.

- Two ops: STATS_SERIES (46) and STATS_TENANTS (47), with `auth_ops` rows: a user sees the series it may read (a denied
  and a missing series look alike) and, as a tenant admin, its own tenant; a user who reads everything sees all
  tenants, "(none)" and the hot lists' error bounds. Replies obey a work budget (series) and 64 MB (tenants) and carry
  a cursor; CANCEL works on both. Per-tenant numbers are never on the metrics port.
- `tsdbd` keeps a tenant list and counts each tenant's own requests (per request, not per row, off the append path):
  `--tenants FILE` (SIGHUP reloads it; `tenants.file`), else the `prefix:` selectors that tenant admins hold `admin`
  on; a changed list applies after `--tenants-settle` seconds (`tenants.settle`, 30).
- Clients: C `tsdbc_series_stats` and `tsdbc_tenant_stats`; Rust, Python and Java `series_stats`/`tenant_stats`
  (`seriesStats`/`tenantStats`); the embedded bindings got the same calls plus `set_tenants` and `stats_settle`.
- CLI: `tsdb stats series|tenants|hot ... --server HOST:PORT --login NAME --login-password-file FILE` asks a running
  server as that user (also from the `client.*` keys of the configuration file).
- The change feed's planned protocol number is now 16 (statistics landed first).
- Tests: `tests/test_stats_net.c`, `tests/test_cli_stats_net.sh`, fuzz seeds for both ops, tests in the four clients.

**The erasure codec of the cluster's data path is in the tree (`src/ec`), nothing calls it yet; no format or protocol
change.** Reed-Solomon over GF(2^8) with SSSE3, AVX2, AVX-512 and GFNI kernels, copied unchanged from
intellistream-objects (`tools/sync-ec.sh`; `src/ec/UPSTREAM` names the commit), AGPL-3.0-only like the engine, in
`libtsdb` on x86-64 and never in a client library. The kernels run only at the CPU level `src/cpu.c` picked (a
`TSDB_CPU=v2` process never executes an AVX instruction: `tools/check-isa.sh` allows them only in those kernels).

- Tests: `test_rs` (4+2, 8+2, 8+4, 16+4 and the small ones; every erasure pattern up to m for the first three,
  sampled for 16+4; lengths from 1 byte to several MB, unaligned buffers; every kernel of every level; the mutants
  `coef`, `kernel` and `guard` must fail), `test_levels` (the same parity and the same rebuilt data at every level),
  `tools/check-ec-symbols.sh`, and `tools/sync-ec.sh --check`. `build/ec-bench` measures encode and decode per
  geometry, level and kernel (docs/tasks/ec-bench.md).

**The chunk server (R8, cluster): a member serves its chunk stores to the others.** `--chunk-dir PATH` (repeatable,
key `cluster.chunk.dir`) opens a store at start (its `flock`: one owner; a store named twice, held by another process,
or whose META names another cluster or node is refused at start with a line naming both); `--chunk-rate-mb-s`
(`cluster.chunk.rate`) caps the chunk puts apart from replication's bulk rate; `--ec-settle-grace-s`, `-keep-s`,
`-force-s`, `-wait-max-s` and `--ec-cache-mb` (`ec.settle.*`, `ec.cache`) are read for the tier. `tsdb chunk-store init
PATH --cluster UUID --node ID` makes a store bound to one member. Two new peer link kinds, CHUNK (6: READ, SUMS, LIST,
DEL, EPOCH and the PUT answers) and CHUNKB (7: puts as bulk files, every cell checked against its sum, PUT_OK only once
the chunk is synced and named); every request raises the volume's fence first and puts and deletes below it are FENCED.
No peer protocol version change: a server that does not know the kinds refuses their HELLO. `server/chunksrv.[ch]`,
`server/chunksrv_cluster.c`; tests `test_chunksrv`, `test_peerlink chunk`, `test_cluster chunksrv`,
`tests/test_cli_chunkstore.sh`.

**Settled parts on one server (R7, internal): partitions can be erasure coded into a chunk store, behind a test-only
switch; no format change.** The engine can turn the parts of a key into `.ec` parts (the part's granule index in the
volume directory, its bytes erasure coded k + m over a set of store directories), read them back through a granule cache
with every cell checked against its sum, and keep answering exactly as before: same rows, same rank, same key (the
`.ec` file has its source's name and block range). Nothing reaches users yet: the tier is configured only by the test
variable `TSDB_TEST_TIER`, which acts only with `TSDB_TEST_TIER_I_KNOW=1` beside it, there are no options, no CLI and no
tsdbd flag, and a volume opened once for writing with the tier carries `requires=tier` in META from then on, before
anything is settled (E17: `FORMAT_VERSION` stays 9; an older binary, a build without the codec, an open with no tier
configured and every read-only or follower open, `tsdb export` and the CLI's read commands included, refuse the volume). Public options come with R15.

- What it does: a settle encodes each part of a key once (the granule checksums, the footer hash and the class judgement
  are checked on the copy that is encoded) and swaps the parts for their `.ec` files in one intent (intent v4, rolled
  forward or back at open); merges, rewrites, `tsdb_optimize` and the TTL rewrite never take an `.ec` part and a drop
  retires it; the source part stays as `settled_*` for `keep_s` from the settle time and until a digest of the object
  matches, and a digest that does not match makes the volume answer UNAVAILABLE (DIVERGED; the flag is in memory only, so a
  restart clears it and the engine serves the `.ec` part until its open digest fails again; R15); the objects
  of retired parts are deleted at their last reference and the open sweeps orphans. A cluster or replica volume, a
  follower and a build without `TSDB_EC` (`make NO_EC=1`) never settle.
- Not yet: re-encoding a key's objects (R10), the replicated half (`ppos`, the settle gate and cut, markers, shipping
  `.ec` files: R8), the way out of DIVERGED (R15). Late rows settle as further objects of their key.
- Tests: `test_ecpart`, `test_seam`, `test_tier`, `test_ecskip`, `test_ecswap`, `test_keep`, `test_ecgc`, `test_settle`,
  `test_settle_oracle` (settled and unsettled answers bit for bit), `test_ecnames`, each with planted bugs it must catch;
  `fuzz_ecpart`; `make jepsen` runs a directory tier (`--tier`: kill, power, EIO and a power cut at each step of a
  settle).

**Appends without an fsync per call are faster again, no format change.** 0.10.0 lost speed on one-row appends with
`wal_sync_ms` above 0 when many threads append (16 to 17% less than 0.9.1 at 16 and 64 threads, measured; nothing
measurable at one thread or with an fsync per call). The branch gets back about half of it (+10 to 11% over 0.10.0, 7.7%
still below 0.9.1: BENCHMARKS.md, "Format 9"; measured again on the tree with main merged, 16 threads and a 10 ms
sync: ahead in 9 of 10 rounds, median +15%, ranges overlapping). The WAL bytes for the same input are identical, and
every guarantee holds as before.

- The row count of a WAL record is written once, when the record is closed (a buffer swap, a marker, a flush, or the
  record's row cap), not on every append; the memtable's last log number is taken when it is sealed; the hot fields of
  the engine lie in separate cache lines. All of it stays inside the `buf_lock` the append already took.
- Tests: `test_fno` (`test_wal_books`, `test_wal_races`, `test_wal_split`, `test_wal_flush_tail`) checks the record
  bytes, the part's position ranges and a flush that ends an open record, with the mutants `flushclose` and a marker
  that leaves the record open.

**Configuration files.** `tsdbd` and the `tsdb` tool read their settings from a `.properties` file
([docs/config.md](docs/config.md)). Nothing changes for a server started with options.

- `tsdbd --config FILE` (or `/etc/tsdb/tsdbd.properties`, when it exists and `--config` is not given; `--no-config`
  reads none). One dotted key per option (`storage.dir`, `server.port`, `server.io`, `query.threads`, `metrics.port`,
  `health.domains`, `cluster.secret.file`, ...); lists are comma-separated (`health.domains = /mnt/nfs1, /mnt/nfs2`,
  an element with a comma is written `\,`); durations (`30s`, `5m`) and sizes (`8M`, `1G`) take units. The syntax is
  Java's `.properties`, UTF-8 (not Java's ISO-8859-1), stricter: an unknown escape is an error. Precedence: default,
  file, command line. An unknown or duplicate key, a bad value or a list where one value is expected stops the server
  with `file:line`. A file that group or others can write is refused. No passwords in the file (keys name files). No
  reload: restart to apply.
- The command line wins for every option, flags too: `--FLAG=true` and `--FLAG=false` (`--no-auth=false` is login on)
  undo a boolean the file sets; an abbreviated long option (`--work`) is refused, since it would pass for absent and
  be applied beside the file's value; a tsdbd started with `--exit-with-parent` (the test harnesses) reads no default
  file; a default file that cannot be looked at (not just a missing one) is an error; the no-login warning names the
  file and line when the file turned login off. When an option is given twice on the command line the last one counts,
  in every form (`--no-auth --no-auth=false` is login on). `--cluster=false` turns the cluster off over a file that
  sets it (the file's other `cluster.*` keys are left out, and named); a harness's server that skips an existing default
  file says so on stderr. `storage.disks` and `storage.tiers` are reserved for the device classes: a file that sets one
  is refused.
- `tsdbd --check-config` checks the file and prints the effective settings, with the source of each (default,
  `file:line`, command line), and exits; `tsdbd --config-keys` prints the table of keys.
- `tsdb --config FILE` (default `$XDG_CONFIG_HOME/tsdb/tsdb.properties`, `~/.config/tsdb/tsdb.properties`,
  `/etc/tsdb/tsdb.properties`) gives the commands that talk to a server their connection settings: `client.server`,
  `client.login`, `client.login.password.file`, `cluster.secret.file`.
- The systemd unit of the tarball starts `tsdbd --config /etc/tsdb/tsdbd.properties`; the tarball has
  `systemd/tsdbd.properties` as the file to install. **Operators who copied the old unit keep working** (it names
  its options); a new unit needs the file.
- Tests: `tests/test_props.c` (the parser), `tests/test_config.sh` (the table covers every option both ways, the
  tables of docs/config.md are what the programs print, errors, precedence, a server started from a file), and a fuzz
  harness, `make fuzz FUZZ=props`.

**Licence change: the server and the engine are AGPL-3.0-only, the client libraries stay Apache-2.0, and a commercial
licence is available.** (Ships in 0.11.0.) The releases 0.9.0, 0.9.1 and 0.10.0 were published under Apache 2.0 and stay
so: their code may be used under that licence for ever. [LICENSING.md](LICENSING.md) says which directory has which
licence, what links to what, and how to ask for the commercial licence (IntelliStream AS).

- **AGPL-3.0-only** (text in `LICENSE`): `src/` and `libtsdb`, `server/` and `tsdbd`, `tools/` and the `tsdb` CLI, the
  Raft core of the cluster (its source repository, intellistream-objects, is AGPL as well), `tests/`, `bench/`, and the
  embedded bindings, which contain the engine: Rust `Db`, Python `Db` and Java `EmbeddedDb`. A program that links
  `libtsdb` or uses an embedded binding is a work based on the engine: AGPL, or the commercial licence.
- **Apache-2.0** (text in `LICENSES/Apache-2.0.txt`): what a program needs to talk to `tsdbd` over the network and
  nothing more: the C client (`client/tsdb_{client,crypto,calendar,pack}.{c,h}`) and the headers it includes
  (`include/tsdb.h`, `tsdb_protocol.h`, `tsdb_wire.h`, `tsdb_calendar.h`), the Rust crate `intellistream-tsdb-client`, the
  Python package `intellistream-tsdb-client`, the Java client `tsdb-client` and the Pulsar sink. Apache code may be
  part of an AGPL work (`libtsdb` contains `tsdb_calendar.c`, `tsdbd` uses `tsdb_crypto.c`); the reverse is not done,
  and `tools/check-spdx.sh` (in `make test`) fails when an Apache file includes or imports an AGPL one. A header's
  licence does not change the terms of `libtsdb`: only `libtsdbclient.a` and the network clients are Apache.
- Every source file has an `SPDX-License-Identifier` line, every package its `LICENSE` and `NOTICE` (an Apache package
  an Apache-only `NOTICE`, `LICENSES/NOTICE.apache`, which Apache-2.0 section 4(d) passes on to every program that bundles
  it; the AGPL packages the `NOTICE` that names both, and the Apache text, `LICENSES/Apache-2.0.txt`, since they
  contain Apache files), and the tarball `LICENSE`,
  `LICENSES/`, `LICENSING.md`, `NOTICE` and `THIRD-PARTY-NOTICES`; the tarball's `README.dist` and `BUILDINFO` say where the source and the versions of the
  statically linked zstd and liburing are (AGPL section 6). `CONTRIBUTING.md` asks outside contributors for a
  licence grant besides the DCO sign-off, so that the dual licence stays possible (to be checked by a lawyer before
  outside contributions are accepted). `docs/licenses.md` is the audit, redone for the combination.

### What breaks for users of the embedded bindings (the network clients are unchanged)

Before 1.0 the docs already say to use the same release on the server and its clients; the embedded bindings now
live in their own packages, so that the network clients can stay Apache-2.0 without a mixed licence field.

- **Rust.** The `embedded`, `embedded-system` and `native` features of `intellistream-tsdb-client` are gone (a build that
  names them fails with "feature not found"). New crate `intellistream-tsdb-embedded` (`client/rust-embedded`,
  AGPL-3.0-only, library `tsdb_embedded`), which depends on the client crate at exactly the same version. Neither
  crate is on crates.io (`publish = false`): use path dependencies on a checkout of the same release, as the crate's
  README shows, and keep the two on one release (the `=` pin in the embedded crate enforces it):

  ```toml
  intellistream-tsdb-embedded = { path = "../tsdb/client/rust-embedded" }   # features: "system" (link libtsdb.so), "native" (-march=native)
  intellistream-tsdb-client = { path = "../tsdb/client/rust" }              # the types, errors and the Database trait
  ```

  `tsdb_client::Db` is now `tsdb_embedded::Db`; `Options`, `ValueCodec`, `PartInfo`, `ChunkRef` and `RawValues` moved
  with it, everything else (`Error`, `Group`, `QueryOpts`, the `Database` trait, ...) stays in `tsdb_client`.
  The client crate has a `#[doc(hidden)] pub mod __private` that the embedded crate uses (no semver promise, hence the
  exact pin). The embedded examples and tests moved with the crate.
- **Python.** `tsdb_client.Db` is gone: `tsdb_client.Db` and `from tsdb_client import Db` raise an `ImportError` that
  names the new place. New wheel `intellistream-tsdb-embedded` (`client/python-embedded`, AGPL-3.0-only, module
  `tsdb_embedded`, `from tsdb_embedded import Db`), which requires `intellistream-tsdb-client` of the same version:
  `Db` raises `tsdb_client.TsdbError` (one `except` catches both). The result classes (`Buckets`, `Many`, ...) that
  `Db` returns are its own types, `tsdb_embedded.Buckets`, with the same attributes: an `isinstance` check against
  `tsdb_client.Buckets` is false for them. `tsdb_client` never imports `tsdb_embedded` and has no extra for it.
  The shared glue of the two modules is `client/python-common` (Apache-2.0, no `#[pymodule]`).
- **Java.** Unchanged: `tsdb-client` (Apache-2.0) and `tsdb-embedded` (AGPL-3.0-only, depends on the first) keep their
  coordinates and packages.
- **C.** Unchanged, except for the terms: `libtsdb` (embedded use) is AGPL-3.0-only, `libtsdbclient.a` Apache-2.0.
- Tests, examples and benchmarks of the embedded bindings moved to the new directories (`bench/clients/run.sh`
  follows); `make test-rust`, `test-python` and `test-licenses` cover both packages of each language, and
  `tools/check-version.sh` the pins between them.

### Fixed

- **A read-only open beside a settling writer could see no rows, with no error.** A settle or re-encode renames its
  sources (`P.part` to `settled_P.part`, `P.ec` to `retired_P.ec`) before the writer publishes the new `MANIFEST`. A
  read-only open (`tsdb_options.read_only`, `--read-only`, `--follow`) in that window read the old `MANIFEST`, did not
  find the listed part, and returned success with an empty view until the next `tsdb_refresh`. Readers now also look for
  a listed `.part` under its `settled_` name. A listed part that is under no name is no longer taken as an empty
  view: the open reads `MANIFEST` again for up to the follower patience (2 s, or 20 refresh periods if that is longer)
  and then fails with `TSDB_ERR_CORRUPT` naming the part. A running follower keeps its previous view as before, but
  once listed parts stay missing past the patience its `tsdb_refresh` now returns `TSDB_ERR_CORRUPT`, logs it once and
  counts it in `broken_parts` (before, it returned 0 and said nothing).
- **A pause of every server of a cluster could cause a needless failover.** When the metadata group's leader was
  stopped longer than `node_timeout` (a VM pause, `SIGSTOP`, a stalled cluster thread), its first check after the
  pause ran before it had read the heartbeats that came meanwhile, so it proposed the other members down and the
  replicated volumes they led moved to a new epoch. The time a server's cluster thread did not run no longer counts as
  silence of the other members; a member's lease still ends on time, so only the down timer waits
  (`test_cluster loopstall`, `jointpause`).
- **A power cut during recovery could leave a multi-partition insert half applied (every database).** The open's
  roll-forward of an intent unlinked it before the directory was synced, so a power loss could keep the unlink and lose
  a rename. The directory is synced first now (`tests/test_intents.c`, crashfs with `CRASHFS_TEAR`).
- **Damaged granule timestamps could make a bucketed query write outside its arrays** (with `verify_checksums` off, the
  default). `granule_decode` now fails a granule whose timestamps do not strictly increase inside its entry's range
  (`TSDB_ERR_CORRUPT`; `test_damage`).
- `tsdb DIR feed enable` dropped the `requires=` words of META other than `feed` (so it could drop `requires=cluster` or
  `tier`); a volume add copied the root's `vuuid=` into the new volume's META.

### Added

- Cluster volumes report their margins (design-cluster-data.md E15, E24): STATUS `vol.<n>.young_margin` (in-sync
  replicas minus one) and, for an erasure-coded volume, `vol.<n>.settled_margin` (stripe positions present minus k) and
  `vol.<n>.tier` (ok, unavailable, corrupt, lost), and the same on the metrics port (`tsdb_volume_young_margin`,
  `tsdb_volume_settled_margin`, `tsdb_volume_settled_state`). New UNAVAILABLE reason `TSDB_WHY_LOST` (18): settled data
  whose holders were declared destroyed; the four clients name it (`WHY_LOST`) and never retry it (an older client
  retries it as any UNAVAILABLE). No protocol number: TOPOLOGY gets the margins with protocol 16.
- `tsdb cluster` with no arguments (or `help`) prints the cluster commands and options (it printed the general usage and
  exited with 2). New tutorial for the cluster preview, [docs/cluster-preview.md](docs/cluster-preview.md): three servers
  and a witness on one machine, the leader killed and restarted; `tests/test_cluster_tutorial.sh` runs its command block.
- Storage domains: tsdbd logs the first write probe of each DOWN that works but takes longer than `fast_ms` (then one a
  minute at most), since such a probe starts the count of good probes over (a flapping domain on a slow disk stayed DOWN
  with no sign of why); the "recovering in place" line names the volume's own error (`tsdb_volume_failed`, C API, new
  function; `tsdb_abi_version` stays). The outage nemesis of `make jepsen` judges the last heal of a run, reports the
  heals it judged, keeps the server log of a failed run (also one that ends at a server that does not start or a final read that cannot connect), runs the servers with `fast_ms` 2000, extends a flapping heal's bound when the server logged a slow write probe after it and jepsen's own fdatasync was slow then too (never past 150 s after the heal: the heal fails there, naming the slow-probe lines; `tests/jepsen/mutant-slowprobe.sh`, in jepsen-selftest, plants a server that reports every probe slow), bounds the wait for the last heal at the run's end, and takes its seeds from `JEPSEN_OUTAGE_SEEDS`.

### Fixed

- **tsdbd: a storage domain whose volumes cannot be recovered stays DOWN no more.** After an outage of a domain whose only
  volume was DIVERGED (or that holds no volume), nothing set the domain UP again: STATUS and the metrics reported an outage
  that was over, and every request that names no volume (QUERY_MULTI, COMMIT, FLUSH) counted as a waiting worker. The
  volume itself stays refused as DIVERGED (only a restart accepts the loss); the domain is UP when the storage works.
  New option `flap_recover_ms` of `tsdb_health_options` (60000, the wait after a third DOWN in ten minutes, which was
  fixed in the code).
- **A hung disk or NFS server no longer stops the merges, drops and inserts of the volumes on other devices.** The cap
  on concurrent background merges (ncpu / 10, 4 to 8) was one count for the whole process: merges hung in write or
  fdatasync on a dead device held their slots, after which no volume merged, `tsdb_drop_before` on a healthy volume
  waited behind parts marked as merging, and its inserts waited behind the part-count backpressure for as long as the
  outage lasted. The cap is now per device (`st_dev` of the volume's directory), and a merge that finds its device
  full gives its sources back and queues for a slot of the device in arrival order, so it never holds parts as merging
  while it waits and a quiet volume of a busy device is not starved by its neighbours' merges.
- **A replica no longer acknowledges staged files after a failed directory fsync.** The stage workers of a replica
  named their files with one group-committed directory fsync that did not fail the engine: the callers queued behind
  a failed one fsynced again, got 0 (the kernel reports the error once) and the replica acknowledged COMMITs whose
  staged names a power loss could take. A failed group-committed directory fsync is now fail-stop for every caller (the volume stops
  and reports LOCAL_FAULT, as for any other failed fsync of its directory), also for files staged from a spill file,
  for the creation of RETENTION and for a replica's save of RSTATE.
- **The follower's stage workers are per disk.** One pool of 32 workers served every volume of the server; a disk that
  hung took all 32, and the COMMIT files of volumes on healthy disks waited unstaged behind them with their FETCH
  suppressed, so those replicas could not acknowledge. Each disk now has its own workers and bounds; a full pool
  refuses the file after at most 2 s (and at once for 10 s after that) instead of staging on the link thread, and the
  replica fetches it again. The bounds are per disk (32 workers, 1024 files, 512 MB of queued files), and a file above
  16 MB, which goes to a spill file, is still staged by the link thread.

### Security hardening (release security review)

The review found no major issue. These are its minor findings: each needs a cluster member that does not follow the
protocol or someone who can write to the backup target. No format or protocol change.

- **Forwarded reads:** the entry of a forwarded read stream refuses a chunk that comes beyond the credit it granted:
  the forward fails as for a lost link and the connection to the owner is reset. An owner that ignored the credit
  could grow the entry's memory without bound (`test_peerlink fwdover`, mutant `nocreditcheck`).
- **Restore and `tsdb cluster backup export`:** a content file is copied only up to the size in its manifest. A file that
  grew on the backup target after the verify (a sparse 1 TiB file costs nothing there) was copied whole to the local
  disk before the size check refused it (`test_cluster restorecopy`, `test_bkexport` grow).
- **FIFOs on the backup target:** a FIFO planted in place of a file on the backup target fails the open at once. It
  blocked the backup, restore, verify or salvage worker (and with it delete and GC of the target) in `open`
  (`test_bkstore` fifo, `test_cluster restore`, `salvagebackup`).
- **Snapshot install:** the check for files that SNAPMAN does not name is n log n in the number of entries. It was
  quadratic: a forged backup manifest of a million names cost the restore worker hours of CPU (`test_snapshot --only
  man`, mutant `snaplinear`).
- **Metadata snapshots:** a decoded metadata snapshot (from a peer, the state directory or a backup's
  `meta.<hash>.snap`) is refused when a volume's `min_isr`, erasure-code geometry or conversion fields, or a setting,
  lie outside the ranges the ops keep. An out-of-range `min_isr` overflowed a signed computation of the young margin.
  New fuzz harness `make fuzz FUZZ=metasnap`, its corpus replayed by `make test`.

## [0.10.1] - 2026-11-17

**A patch release of 0.10.0: disk format 9, wire protocol 14 (floor 12) and embedded C ABI 7, as in 0.10.0.** A
database written by 0.10.0 opens as it is, and 0.10.0 opens one written by this release. It fixes two ways in which
a write that was refused could still end up in the database, a window in which `tsdbd` answered a dropped user once
more, and the C client's handling of `UNAVAILABLE` in raw and values queries. Use the same release on the server and
its clients.

### Fixed

- **A refused write could come back after a crash.** A small write (one that goes through the WAL and the memtable)
  first went into the WAL buffer and then into the memtable. When the memtable could not grow (out of memory), the
  write was refused, but the rows added before the failure were visible at once, and the whole batch stayed in the WAL
  buffer: the next write's sync made it durable, and a crash brought it back. Who could hit it: a process that ran
  out of memory while writing. Now the room for the whole batch is reserved before anything is written to the WAL, so
  a refused write leaves nothing behind, in memory or after a crash; should the memtable still fail after the WAL
  append, the database stops accepting writes until it is reopened (fail-stop), as for a failed WAL write.
- **A write that was applied could be reported as failed.** When the memtable had grown to twice `buffer_rows`
  (flushes falling behind), the write that found it so ran a flush after its own rows were in the WAL and the
  memtable, and returned the flush's error (out of memory, a part that could not be written) as its own result: the
  caller saw a failure for rows that were visible and came back after a crash. Who could hit it: a database whose
  flushes failed (a full or failing disk, memory exhaustion) under a steady stream of small writes. Now that flush
  runs at the start of the next write, before it appends anything; if the flush fails, that write is refused whole,
  so the memtable stops growing while flushes fail and no applied write reports an error.
- **`tsdbd` could answer one more request of a dropped user.** A user dropped while connected is
  answered `TSDB_ERR_AUTH` once and the connection closes. A request the client sent right after reading that answer,
  while the server's worker had not yet reported done, was read and answered `TSDB_ERR_AUTH` again, and the
  connection stayed open for as long as the client kept sending. Nothing was read or written for such a request; now
  no further request is read once the answer is sent.
- **The C client turned `UNAVAILABLE` in a raw or values query into a broken connection.** `tsdbd` answers
  `TSDB_ERR_UNAVAILABLE` for a volume whose storage domain is down (`--health-domain`). `tsdbc_query_raw` and
  `tsdbc_query_values` read that answer as a damaged reply when the client's retries were off or its time budget
  (`tsdbc_set_retry`) was spent: they returned `TSDB_ERR_CORRUPT` (or `TSDB_ERR_IO`) and every later call on the
  connection failed. They return `TSDB_ERR_UNAVAILABLE` now, and the connection stays usable. The Rust, Python and
  Java clients were not affected.

## [0.10.0] - 2026-11-09

**Disk format 9, wire protocol 14 (floor 12, so clients and servers of protocol 12 and up still talk), embedded C ABI 7.**
0.9.0 and 0.9.1 wrote format 8, spoke protocol 12 and had ABI 3. A 0.9.x database needs one step before this release
opens it: `tsdb DIR upgrade` after a clean shutdown, or export and import (first item below). This release adds the
latest value of every series (`tsdb_latest` and `QUERY_LATEST`, in all four clients), statistics of what is stored and
of what queries did, the disk side of a change feed (**off by default**), and the first build of the cluster's metadata
group (**a preview**: no data replication and no failover yet, do not run it in production). It also fixes a stall of appends during a memtable flush at
a million series, several tsdbd edge cases found by the 0.9.1 security review, and makes a damaged part a barrier inside its
partition instead of a stop for the whole partition. Use the same release on the server and its clients.

### Upgrading from 0.9.x

- **Disk format 9** (step S0 of docs/design-ha-modes.md; the disk half). The WAL record has a 32-byte header with a log
  number (`fno`) and the group commit's time, and can be a marker; the part header is 48 bytes (the range of log numbers
  of its rows, and `written_ms`); every volume has an `FNO` file, two checksummed slots that bound the numbers so
  that they never go back across opens (before a WAL segment is unlinked it holds the segment's end: one `fdatasync`
  per flush); `META` can say `requires=` (a binary refuses a feature it does not know, naming it); `MANIFEST` has an
  `fno_next` line (information for followers). The cost is 16 more bytes per WAL record: not measurable with an
  fsync per call, 1 to 10% on appends without one (BENCHMARKS.md, "Format 9").
  **Carrying a database over:** this release refuses a format-8 database (the line names both versions and this
  command), and 0.9.0 and 0.9.1 refuse a format-9 database the same way ("the database has disk format version 9; tsdb
  0.9.1 reads version 8 only"; nothing is written). So, for a database of 0.9.x: stop tsdbd and every follower, make sure
  it was shut down cleanly, keep the export or a copy, and run `tsdb DIR upgrade` with this release. It carries
  the database over in place when it was closed cleanly by 0.9.0 or 0.9.1 (no WAL segment, intent or tmp part; it
  refuses and says which if not): it writes FNO, MANIFEST and META of each volume, the root last, safe to run again. The parts keep their old
  headers until merges rewrite them (`META` says `parts_v8=1` meanwhile; merges of idle partitions and `tsdb DIR
  optimize` do it, the open logs how many are left). Export and import (docs/export-format.md) still always works.
  See docs/compatibility.md. With one bad `FNO` slot (a torn store or damage; they look alike) the open uses the other
  and skips the numbers ahead by 2^40, so none is handed out twice; do not run 0.9.0's or 0.9.1's `tsdb` (`volume add`) on an
  upgraded database.
- `tsdb_upgrade(dir)` in `tsdb.h` and `tsdb DIR upgrade` (the step above). Nothing else on disk changes for a database
  that stays on format 9; the new files (`FNO`, `FEED`, `FEEDSLOTS`) are made by the open, the upgrade or the feed commands.
- **Protocol 14, floor 12.** A client of 12 or 13 talks to this server and the other way round; a call that needs a
  newer server than the one connected (`latest` below 14) fails with `TSDB_ERR_INVALID` without sending. Version 13
  adds the HA reply bodies and 14 `QUERY_LATEST` (both below). The numbers planned next are the change feed (15) and
  statistics over the wire (16); neither exists yet.
- **ABI 7.** `tsdb_options` gained `stats` and `stats_sweep_mb_s` (4) and `latest_cache` (5), then
  `stats_recompute_s`, `stats_resident_s`, `tenants` and `ntenants`, and `tsdb_volume_stats.stats_tmap_bytes` (6), and
  `tsdb_latest_stats` with `tsdb_get_latest_stats` (7); the
  Rust, Python and Java bindings carry them. The statistics and the latest table change neither the wire protocol
  nor the disk format.

### Added

- **The latest value of every series** (`docs/design-latest.md`), embedded and over the wire.
  - **The latest table** (engine, `docs/design-latest.md` step 2): per volume, the newest non-null row of every series in
    the parts (or a bound on it), kept exact by every listing of parts (flush, insert, replay, delete, replace), by
    retention and by `tsdb_drop_before`, and filled by a background warmer. `tsdb_latest` answers from it in O(1) and
    falls back to the slow path for an entry that is unknown. New option `latest_cache` (bytes; `tsdb_options_init` sets
    RAM/16, 0 turns the table off; followers have none). Large flushes (50,000 series or more) store their rows in a
    window that lookups can read.
  - **QUERY_LATEST over the wire, protocol 14** (`docs/design-latest.md` step 3). New op 39: the newest row of up to
    1,048,576 series by id (optionally as of a time, one `end` or one per id, and with nulls), answered in frames of
    at most 65,536 records of 24 bytes in index order; CANCEL stops it between frames. It needs the right `read` on each
    series (`auth_ops`); a denied id and a missing one look alike (`TSDB_ERR_DENIED`) unless the user has `read` on
    `all` (then `TSDB_ERR_NOTFOUND`). The floor stays 12, a client below 14 asked for `latest` fails with
    `TSDB_ERR_INVALID` without sending. All four clients have `latest` and `latest_by_name` (C `tsdbc_latest`,
    Rust `Client::latest`, Python `latest`, Java `latest`; the embedded bindings too; names resolve through a
    per-connection cache, so a name outside the user's grants answers DENIED in its own record), and the CLI has
    `tsdb DIR latest NAME... [--with-nulls] [--end T]`. `tsdbd --latest-cache BYTES` sets the table's budget. Metrics:
    `tsdb_latest_*` (docs/metrics.md). The jepsen kv workload writes nulls and checks every latest answer against the
    acknowledged writes.
- **Statistics of what is stored and of what queries did** (`docs/design-stats.md`, steps 1 and 2).
  `tsdb_options.stats` (-1 off, 0 lazy, 1 from the open; tsdbd runs with 1, `--no-stats` turns it off) and
  `stats_sweep_mb_s` (a hard cap on the sweeper's index reads, default 256). `tsdb_volume_stats` gains the logical
  bytes (rows x (8 + the value width of the series' type)), the compressed timestamp and value bytes, the index
  and the rest, and the sweeper's progress and CPU time; `tsdb_stats_settle` waits for it. `tsdb_series_stats` gives
  rows, nulls, bytes, parts, granules, the time range and the last write of up to 65,536 series per call, computed
  from the granule index when asked, with a cost bound. `tsdb_query_totals_get` sums what the queries of a handle
  did. Nothing is added to the write path. tsdbd's metrics port gains `tsdb_logical_bytes`, `tsdb_ts_bytes`,
  `tsdb_value_bytes`, `tsdb_index_bytes`, `tsdb_other_bytes`, the `tsdb_stats_*` progress families, the
  `tsdb_query_*_total` counters and `tsdb_major_faults_total` (docs/metrics.md); there are no per-tenant metrics.
  `tsdb DIR stats` now reports the bytes by type and where they go (it used to assume 12 bytes a row for every
  type), and `tsdb DIR stats series NAME...` prints the numbers of single series.
- **Tenants, hot series and page-cache residency** (`docs/design-stats.md`, steps 3 and 4; embedded API and CLI only).
  A tenant is a prefix of series names (`tsdb_options.tenants` or `tsdb_set_tenants`; the longest prefix a name starts
  with wins, the rest are "(none)"). The sweeper keeps each partition's share per tenant, so a tenant's totals are the
  sum of what is stored: `tsdb_tenant_stats_get` gives series, active series, rows, nulls, bytes, ingested and merged
  rows, retention drops, sampled resident bytes (`mincore`, `stats_resident_s`) and how stale the numbers are
  (`stats_recompute_s`; a list change or a sweep in progress sets `TSDB_TENANT_PARTIAL`). `tsdb_hot_series` lists the
  series with the most reads, rows written or bytes per row. `tsdb DIR stats tenants [PREFIX...] [--volumes] [--tenants
  FILE]` and `tsdb DIR stats hot [reads|writes|bytes] [-k N]` print them (reads and writes are counted by a running
  server, so the CLI shows none). Per-tenant numbers are never put on the metrics port, and `tsdbd` has no op for them.
- **Change feed, step F1: the disk side** (docs/design-cdc.md). Off by default; with it off nothing changes on disk or in
  timing. `tsdb DIR feed enable [--retention AGE] [--max-bytes N] [--min-free-pct N]`, `feed disable`, `feed info` and `feed
  new-id` (and `tsdb_feed_enable`, `tsdb_feed_disable`, `tsdb_feed_new_id`, `tsdb_feed_info_get` in `tsdb.h`) turn it on and
  off, refused beside a running writer; a half-finished enable or disable is finished at the next open, the root volume
  deciding for all. Every volume then has `FEED` and `FEEDSLOTS` and `requires=feed` in META (a binary without the feed
  refuses it), and WAL segments the engine no longer needs are kept as `fwal_<seq>.log`; a cleaner thread removes them
  after 24 h or beyond 64 GiB per volume (the oldest first, never the newest), or at once when the disk has less than 10%
  free. Nothing reads the retained segments yet (F2). `jepsen --feed` runs the kv workload with it on.
- **Marker payloads and the namespace-event hook** (docs/design-ha-modes.md 2.1): `COMMIT`, `DROP`, `RETENTION` and
  `EPOCH` have one encoder and one decoder (`src/marker.c`, fuzzed), the type numbers of the feed's and the cluster's
  other markers are reserved, and the engine calls a no-op `jr_intent` / `jr_commit` hook where names and files
  become visible. No backend yet: no marker is written outside the tests.
- **The cluster's metadata group, a preview** (`docs/design-cluster.md`, `docs/design-ha-modes.md` section 7.1). `tsdbd
  --cluster --cluster-secret-file F --state-dir DIR` starts a cluster thread that joins a Raft group of servers on a peer
  port of its own (`--peer-port`, default the client port + 1; `--peer-listen`, `--advertise`, `--rack`, `--power-feed`,
  `--bmc`, `--read-barrier on|off`); `tsdbd --witness --cluster` is a voter without data (no `--dir`). `tsdb cluster init
  PEER`, `node add`, `status` and `secret` set up and inspect the group (`init` takes `--mode replicated|shared`,
  `--failover lease|attested|bmc`, `--read-barrier`, `--lease-s`, and the replication and timing options). What exists is
  the group and its state machine: members, volumes with replicas, owner and epoch, ISR, name slots, shared-volume
  grants and fences, with a simulator, a checker and fault tests (`make test` runs them; `make meta-soak` is the long
  one). **What does not exist yet:** nothing in `tsdbd` replicates data, moves a volume or fails over, the proposer's
  rules for ownership and the time rules are not built, and the client port, the engine and every request are
  unchanged by `--cluster`. The metadata snapshot is version 2 and the peer protocol version 2; builds of the preview
  are not compatible with each other across such a change (a cluster is initialised again, not upgraded), and
  `--state-dir` must be on a local file system (refused on NFS and CIFS). Without `--cluster` nothing of this runs.
- New status codes -18 (`TSDB_ERR_FEED_GONE`) and -19 (`TSDB_ERR_FEED_RESET`) are reserved in `tsdb.h` for the change
  feed; nothing returns them yet.
- **Wire protocol 13: HA reply bodies, before the 1.0 freeze** (`docs/ha.md` 15.4, `include/tsdb_protocol.h`,
  `include/tsdb_wire.h`). The floor stays 12: the new statuses only answer requests a
  client of 12 already sends, and it treats an unknown status as an error. New statuses `TSDB_ERR_MOVED` (-10),
  `TSDB_ERR_UNAVAILABLE` (-11, which already existed without a body), `TSDB_ERR_PARTIAL` (-12) and
  `TSDB_ERR_DROPPED` (-13), each with a body: UNAVAILABLE names the volume, the reason, `retry_after_ms` and the outage;
  MOVED names the volume, epoch and owner address; PARTIAL the status of each volume and the rows not applied; DROPPED
  the volume and its watermark. New ops `TOPOLOGY` (48: nodes, and per volume owner, role, health, epoch; a single
  tsdbd answers itself) and `STATUS` (49: `key=value` lines, superuser). tsdbd sends only UNAVAILABLE, with its body
  from the storage domains (docs/ha.md 15.2); the others are defined, coded, decoded and fuzzed
  (`tests/fuzz/fuzz_wire.c`) for the cluster. All four clients decode the bodies, retry UNAVAILABLE after
  `retry_after` within a time budget (30 s by default, off with `tsdbc_set_retry(c, 0)`, `set_retry`, `retry=`,
  `setRetry`), follow MOVED, and connect to a list of nodes (`tsdbc_connect_nodes`, `connect_nodes`,
  `connectNodes`); new exceptions `TsdbUnavailable`, `TsdbMoved`, `TsdbPartial`, `TsdbDropped` (Python) and
  `UnavailableException` and its siblings (Java), `Status::{Moved, Unavailable, Partial, Dropped}` (Rust). The
  C client keeps a copy of each request until its reply (one more memcpy). A connection gets the bodies only if its
  HELLO said 13 (a client of 12 reads the bare status, as before), and in QUERY_MULTI only the END frame carries the
  body. The Pulsar sink works as before (its tests pass), and treats DROPPED as final (dead letter). **Protocol numbers moved:** `QUERY_LATEST` is protocol 14, the change feed 15, statistics 16.

### Fixed

Fixes from the 0.9.1 security review (the minor findings, no format or protocol change), the merge barrier, and the flush stall.

- **A memtable flush no longer stalls appends and lookups for 8 to 20 ms (a million series).** After a flush swapped in
  a fresh memtable, the first row with a high series id grew its series array (40 MB at 10^6 series) with `realloc`
  and a `memset` under `buf_lock`, and the flusher's big buffers went back through one `munmap`, which holds the mmap
  lock for writing. The array is now a lazily touched mapping grown by `mremap` (Linux), and buffers of 16 MB and more are handed back
  in 2 MB slices first (`tsdb_free_big`; the page size is the kernel's, not 4096). The latest table's fold lists
  (40 MB at 10^6 series) are freed by `lt_end` after the table's write lock is released, not inside it (an `munmap`
  of 2 ms that stalled every lookup with the cache on). `latest-bench` at 10^6 series, mean of the worst lookup in a flush round
  (16 MB build, 5 runs, rounds 2 to 4): 13.6 ms to 0.43 ms (cache off), 15.9 ms to 0.2-0.6 ms from the third round of a run (on;
  the first measured round still shows 2 ms in both modes, a pause not yet explained); worst append 13.5 to 0.84 ms (off). Lookup p99 and flush time
  are unchanged. The price: appends during a flush touch the lazily mapped array's pages under `buf_lock`, so the
  append p50 goes from 2 to 4-5 us and its p99 (cache on) from 7-10 to 16-38 us. No change to the flush's ordering,
  the WAL or what a reader sees.
- A WAL segment whose unlink failed while the database was opened was still counted as removed: an empty merge output
  could then be dropped and the next open replayed the segment, bringing deleted rows back. The open now stops at the
  first segment it could not remove.
- **tsdbd: a slow reader needs a minimum rate, not any movement.** The send timeout (`--send-timeout`) used to be
  reset by any change of the socket's queue, so a client taking a few bytes whenever its small window opened held a
  worker and up to 18 MB of buffers for as long as it liked. A window of `--send-timeout` seconds must now see
  16 KB/s of the output consumed by the client (bytes handed to the socket minus what is still queued). A slow but
  steady reader above that rate is served whole as before. Test: `send_window` in `tests/test_out_send.c`.
- **tsdbd: a query streaming to a slow client no longer holds up the recovery of its volume for long.** While the
  request is inside a health domain that is not up, the connection is closed `--send-timeout` seconds after the
  request's first wait for output space there, over all its waits (not from each wait: a client that takes a whole
  output buffer, up to 9 MB, in less than the timeout ended every wait in time and was never cut). A request that
  does not wait for output (a hung volume call, a client that reads quickly and the reply ends) is not limited
  by this. Tests: `tests/test_outage.c` (step 4), `out_wait_deadline` in `tests/test_out_send.c`.
- **tsdbd: rights are checked before domain admission** for an unpacked many-series INSERT and INSERT_VALUES, so a
  user without the right gets `TSDB_ERR_DENIED` whether or not a volume is down (it answered `UNAVAILABLE` for a
  volume the user could not see, leaking volume numbers). `tests/test_outage.c`, step 1.
- **tsdbd: `dom.vol[].dom` is atomic** (a data race between the recovery thread and the workers).
- **Volume recovery (`tsdb_volume_reopen`)**: it makes the ROOT_ID and META volume-number checks of every open, before it
  repairs or writes anything (an empty directory where the volume was, such as a mount point whose export did not
  come back, was adopted); a recovery no longer keeps every name of the volume until `tsdb_close` (the new engine
  takes over the old one's strings); name, type and class lookups no longer keep `tsdb_volume_idle` from returning
  (a steady stream of them starved recovery); and a `tsdb_query_multi` call keeps the engines it cut allocated, with
  their directories open, until it ends (the recovery swaps the new engine in at once and the call's end retires the old
  one), so a part of its cut is not unlinked through a closed directory, and it never waits for a call that is stuck
  in another volume. Tests: `tests/test_recover.c`.
- **jepsen**: the power nemesis's "was idle" check measures how long the nemesis takes to notice a server that
  died by itself (median reaction, the harness's own restarts excluded), not a count of restarts, which failed
  under machine load with no violations; and it fails a run in which the nemesis restarted the server less than once
  every 2 s, which a load-independent floor (the busiest run had 60 restarts in 20 s) leaves to honest runs. The
  reaction line is always printed. `make jepsen-selftest` plants a nemesis that sleeps through its naps
  (`--mutant-idle`) and one that naps 5 s at a time (`--mutant-longnap`) and requires the check to fail for both.
- **A damaged part is a merge barrier, not a stop for its whole partition.** In 0.9.1 a part that a merge found
  damaged (an index that no longer matches its checksum, or a granule it could not decode) took its whole partition out
  of merges, so the partition's part count grew with every insert until the part was restored (a mapping and a
  descriptor per part, slower queries). Merges combine adjacent block ranges only, so the ranges below and above the
  damaged part are now merged, each alone, and never one across it: the damaged part's tombstones keep hiding the
  lower blocks (the lower output keeps a block number below it), and the upper output keeps the union of its sources'
  tombstones, which keep hiding the damaged part's rows and everything below. The damaged part itself is never a merge
  input, never rewritten alone and never dropped by retention. `tsdb_optimize` now leaves one part per range between
  damaged parts, and still returns `TSDB_ERR_CORRUPT` for a partition with a damaged part. An insert waits for
  merges of such a partition like for any other (bounded by the 30 s stall rule), and ends the wait at once only when
  no two neighbouring parts are left that a merge may combine. `tests/test_damage.c` (`test_merge_barrier`: optimize
  and the merge thread over a partition with deletes and a replace, answers of every query kind identical, with
  `verify_checksums` on and off and after a reopen; `test_merge_barrier_bounded`: a stream of inserts keeps the part
  count at 300).

### Known limitations

The list of 0.9.0 and 0.9.1 below still holds, with these changes:

- The disk format (9) and the wire protocol (14) may still change in a 0.x release; they freeze at 1.0
  (docs/compatibility.md). A database of another format is refused at open; 0.9.x databases go through
  `tsdb DIR upgrade` or export and import.
- The cluster (`tsdbd --cluster`) is a preview: the metadata group only. No data replication, no failover, no
  placement, no rolling upgrade of the peer protocol; shared-storage failover (docs/ha.md) is designed, not built.
- The change feed is the disk side only and off by default: segments are kept (`tsdb DIR feed enable`), nothing reads
  them yet (no reader, no wire op), and `TSDB_ERR_FEED_GONE` and `TSDB_ERR_FEED_RESET` are never returned.
- Tenants, hot series and residency (`tsdb_tenant_stats_get`, `tsdb_hot_series`, `tsdb DIR stats tenants|hot`) are
  in the embedded API and the CLI only; `tsdbd` and the clients have no op for them, and the metrics port carries no
  per-tenant numbers.
- Storage outage handling (`--health-domain`) is still the first step of 0.9.1 (no discovery of domains from the
  mounts, no deadline for a parked request, no queue bound per volume). The clients now decode `TSDB_ERR_UNAVAILABLE`
  and the other HA statuses (protocol 13) and retry UNAVAILABLE within a budget, but tsdbd sends only UNAVAILABLE.
- Merges do not retry a part with a damaged granule, and an insert into its partition goes on (the part count of the
  partition grows) until the part is restored from a backup; the ranges on either side of it are merged.
- Parts of an upgraded database keep their 24-byte format-8 headers until merges rewrite them; a 1.0 will refuse such
  a part (`docs/tasks/pre-1.0-v8-parts.md`).

## [0.9.1] - 2026-11-07

A patch release: **two data fixes**, storage outage handling for NFS, macOS as a developer platform, and smaller
fixes to the server. **Disk format version 8 and wire protocol version 12, as in 0.9.0**, and the embedded C ABI is
still version 3 (it only gained functions and structs). A database of 0.9.0 opens as it is. The wire protocol did
not change (the new status `TSDB_ERR_UNAVAILABLE` only appears for volumes that an operator put in a
`--health-domain`); use the same release on the server and its clients all the same.

### Fixed

- **A deleted partition no longer comes back after a crash while a merge of it was running.**
  `tsdb_drop_before` (and retention dropping an expired partition) acknowledged the drop, but a merge of that
  partition that was already running had named its output (durably) before it found its sources dropped, and only
  unlinked the output. After a kill -9 or a power loss the open listed that output alone, with every dropped row.
  The drop now waits for a merge of the partitions it drops, no new merge starts in them while it waits (a stream
  of merges could otherwise keep it waiting), and retention leaves a partition with a merge in flight to its next
  pass. The merge's own discard of such an output (a backstop) renames it to `retired_` and syncs the directory.
  Tests in `tests/test_tsdb.c` (the drop held against a merge on both sides of the naming, at lifetimes 0 and 480,
  under kill -9 and a simulated power loss; `drop_blocks_new_merges`).

- **A dropped partition no longer comes back after a crash when `obsolete_part_lifetime_s` is 0 or less.** A dropped
  part kept its listed name while any query held a reference to it; `tsdb_drop_before` (or retention) acknowledged
  after the directory fsync, a crash then made the open list the part again, and the dropped rows came back (nothing
  covers a dropped part). Replaced and dropped parts are now renamed to `retired_<name>` at every lifetime, before
  that fsync; at a lifetime of 0 or less the last reference deletes the retired name, and the open deletes any left
  by a crash.
- **Inserts no longer wait for ever on a partition whose merges keep failing.** An insert that leaves a partition with
  more than 300 parts waits for merges (like `parts_to_delay_insert`), and the wait had no end: a merge that failed
  on a granule with damaged payload (the merge checks each granule's hash, the open does not) was retried every
  second, the count never fell, and every insert into the partition, so every worker of `tsdbd`, waited for ever (found
  by `make jepsen`, nemesis `misdirect`, with `verify_checksums` off; the same with it on). Now a merge that cannot
  decode a granule of a source part marks that part, like an index that no longer matches its checksum: logged once,
  counted once in `tsdb_broken_parts`, and left out of merges and drops with its partition (`tsdb_optimize` merges the
  rest and returns `TSDB_ERR_CORRUPT`). The mark is kept in memory only, and the log says to restore the part: queries
  that decode the granule fail with `TSDB_ERR_CORRUPT`, or without `verify_checksums` may return wrong values. The wait
  ends at once for a partition with a marked part and when the engine has failed, and after 30 s in which the count did
  not fall and no merge of the partition ran (for example parts that cannot pair under `max_part_bytes`), or after
  30 s from the first merge of the partition that failed during the wait (a full disk, EIO on the merge output: a
  merge that takes minutes would otherwise stretch the 30 s to hours). The first wait that runs out remembers the
  partition as stalled, so later inserts into it, and the other parts of the same insert, go on at once until its
  count falls or a merge of it commits, instead of each paying 30 s. The rows are published before the wait, so the
  insert still succeeds; the partition's part count grows until the part is restored. `tests/test_damage.c`
  (`test_wait_merges_damaged`, `test_wait_merges_stalled`, `test_wait_merges_failing`).
- **A volume recovery in `tsdbd` no longer frees an engine that a name or type lookup still holds.** While a volume
  is quiesced the server still answers names and types, each holding a reference on the engine, and
  `tsdb_volume_reopen` freed the old engine after swapping it without waiting for a reference taken after its own
  check (a use after free under ASan). It now waits for them to give theirs back before it frees the engine.
- **The loss of a part after a storage outage is no longer hidden by the new engine's merges.** `tsdb_volume_reopen`
  compared the parts the halted engine had with the new engine's list after the new engine's merge and flush threads
  had started: a merge across the gap of a lost part made it look covered (the loss was not reported, no DIVERGED),
  healthy parts being merged were reported lost, and the loop read part pointers a merge freed. The comparison now
  runs inside the open, before those threads start. Tests in `tests/test_recover.c`
  (`meta_reference_at_reopen`, `merge_clears_loss`).
- **A step of the wall clock no longer deletes retired parts early.** The `obsolete_part_lifetime_s` of a part a
  merge replaced (`retired_*`, which a follower on another host may still have mapped) is now counted on the monotonic
  clock, also for the retired files a restart finds. A clock set forward (NTP, an operator, a resumed VM) used to
  delete them at once. `tests/test_graveyard.c` steps a fake wall clock.
- tsdbd closes a connection whose output has not moved for `--send-timeout` seconds even when its whole reply fit in
  the server's buffers (so no worker waited on it): before, a client that sent a query and never read the answer held
  up to about 17 MB per connection for as long as it kept the socket open, outside `--max-request-memory`.
- tsdbd no longer cuts a client that keeps reading its reply, only slowly. A reply larger than 8 MB was lost by a
  client that read less than about 9 MB per `--send-timeout` (150 KB/s at the default of 60 s): a worker waiting for
  output space gave up that long after its wait began, whether the output moved or not. Progress is now any change
  in the socket's queue, checked every second, so the floor is gone for replies of any size. Time the server itself
  was stopped (SIGSTOP, a frozen container) no longer counts against `--send-timeout`, `--frame-timeout` or
  `--login-timeout`.
- `tsdb_query_multi` (QUERY_MULTI) checks the bounds of a bounds query once per call instead of once per series:
  65,536 series over the 33 million bounds of one frame took about 250 s of comparisons. Bounds that do not
  strictly increase now answer `TSDB_ERR_INVALID` for every series, trimmed or not, as the single-series call does
  on the whole bounds. Before, a trimmed series was answered from its own part of the bounds: buckets when that
  part increased, empty when the series had no rows. No client sends such bounds.
- `tsdb_query_multi` claims the first series for the caller before it wakes its helpers. A helper that ran first
  took it as a series ahead: collected and held, or, over 65,536 rows, computed, thrown away and run again at its
  turn. Measured with `tsdbc-bench query --multi 100 --conns 1` (100 series x 1 M rows, optimized; 0.9.0 and this
  change interleaved, 5 runs each; series per second, mean +- sd, lowest-highest):

  | query | 0.9.0 | this change |
  |---|---:|---:|
  | raw, 3600 samples | 79,247 +- 1,699 (77,153-81,053) | 79,511 +- 1,084 (77,652-80,413) |
  | 86,400 samples in 288 buckets | 70,629 +- 1,967 (68,029-72,463) | 70,889 +- 1,363 (68,679-71,847) |
  | 604,800 samples in 168 buckets | 40,522 +- 967 (39,116-41,286) | 37,939 +- 5,485 (28,190-41,001) |
  | TWA, 604,800 samples in 168 buckets | 11,073 +- 184 (10,746-11,188) | 10,963 +- 240 (10,692-11,237) |
  | the whole range in one bucket | 86,061 +- 705 (85,121-86,737) | 84,584 +- 675 (83,664-85,296) |

  The same within the noise, but for the whole range in one bucket (about 12 us a series, from granule statistics):
  1.7% fewer, in each of the five pairs of runs. The 168-bucket column has one slow run (28,190); the other four
  average 40,376. Every answer here is far below 65,536 rows, so the change has nothing to save in this benchmark;
  it saves where the first series' answer is larger.

### Added

- **Storage outages on NFS: the single-server parts of docs/ha.md section 15** (step N1). `tsdbd --health-domain PREFIX`
  (once per NFS server or filesystem) probes each domain with `O_DIRECT` reads and writes and tracks UP, DEGRADED,
  DOWN and RECOVERING (`tsdb_health_*` in `tsdb.h`). Requests for a volume of a DOWN domain answer
  `TSDB_ERR_UNAVAILABLE` (new, -11) at once, at most 4 inside the volume (the cap applies only while the domain is not
  UP), and the other volumes go on. A volume whose reopen finds acknowledged parts, RETENTION or CLASSES records gone
  stays refused (DIVERGED) until tsdbd is restarted, also through a later outage. A tsdbd restarted during an outage
  serves nothing until the heal, and SIGTERM during a hang waits for the heal. A write or sync
  error on such a volume no longer ends tsdbd: the volume is stopped, reopened in place from what is on disk (the WAL
  is replayed, a retried fsync is never trusted), checked against what the engine remembers (WAL tail, SERIES, STATES,
  parts) and resumed; a volume that lost acknowledged parts stays stopped and says which. The root, USERS and volumes
  outside a domain still exit with status 1. New API: `tsdb_volume_quiesce`, `_idle`, `_reopen`, `_resume`,
  `tsdb_set_abandon_flag` and `TSDB_ERR_ABANDONED` (-14). An error while reading a directory now fails the open
  instead of ending the scan. New tests: `outagefs` (a fault shim: hang, EIO, ESTALE, ENOSPC, slow, rollback per path
  prefix), `test_health`, `test_abandon`, `test_recover`, `test_outage`, and an `outage` nemesis in `make jepsen`;
  [docs/tasks/nfs-outage.md](docs/tasks/nfs-outage.md) has the runs for a real NFS server (with
  `build/outage-load`). Not yet: mountinfo discovery of domains, parked requests with a deadline, a bounded queue per
  volume, SIGTERM while a call is stuck, metrics, a local high-water cache.
- **macOS (Apple silicon and Intel) as a developer platform** ([docs/macos.md](docs/macos.md)), not for
  production. `make` (zstd from Homebrew), `make test IO=epoll` and `make test-clients` work there; `tsdbd` runs its
  epoll loop over kqueue (no io_uring), and the embedded Rust, Python and Java builds carry `libtsdb.dylib`. Every
  `fsync` and `fdatasync` is followed by `fcntl(F_FULLFSYNC)`, because a plain `fsync` on macOS leaves the data in
  the drive's cache (`TSDB_FAST_FSYNC=1` gives that up for throwaway data, and says so on stderr). A `tsdb import`
  into a new directory syncs every file there, for want of `syncfs`. Integer variances have the same bits as on x86:
  on Apple silicon `src/ext80.h` does in integers what x86 does in x87 `long double`. The crashfs power-loss runs, the
  hung-volume tests, `make jepsen`, `make dist` and the sanitizers stay Linux only. The Linux build is unchanged:
  the macOS code is behind `__APPLE__` or in inline `tsdb_*` wrappers that are the plain call on Linux, and the
  Linux objects are the same machine code as before.
- tsdbd `--lttb-max-threshold N` (default 16,777,216): the largest LTTB threshold the server computes, for
  QUERY_LTTB and QUERY_MULTI; a larger one is taken as this. A range of no more rows than that still answers every
  point. Newest-first LTTB holds its chosen points until the last is chosen, so before this a threshold near the
  rows of a series of billions held gigabytes for one request, outside `--max-request-memory`.
- **`tsdb_latest`** (embedded API in `tsdb.h`, with `tsdb_latest_opts` and `tsdb_latest_result`): the newest row of
  each of many series, optionally before a bound per series and optionally the newest row even when it is a null,
  with last-write-wins, tombstones, retention and partition classes honoured. It searches the partitions newest
  first and stops as soon as no older part can hold a newer row, so it needs no snapshot and no table. Not yet in
  `tsdbd`, the clients or the protocol. `tests/test_latest.c` compares every answer with a full scan after random
  sequences of inserts, deletes, replaces, retention, drops, class switches, flushes, merges, a reopen and a crash.
- Development tooling that does not change a running tsdb: fuzz harnesses `codecx`, `import`, `users` and `classes`
  next to the existing ones, `make fuzz FUZZ_ARCH=...` and `make asan ASAN_ARCH=...` to run them at a CPU level;
  `.github/workflows/release.yml`, which builds the tarball of a pushed tag `vX.Y.Z`, tests it and attaches it to the
  GitHub release (`docs/release.md`, `tools/release-notes.sh`); and a sans-IO replication core (`src/repl.c`) with
  its simulator (`tests/sim_repl.c`), which `make test` runs but the library does not contain. New designs, not
  built yet: `docs/design-cluster.md`, `docs/design-ha-modes.md`, `docs/design-cdc.md`, `docs/design-stats.md`,
  `docs/design-latest.md`.

### Changed

- An operator's `volume add` (and `import --create-volumes`) refuses a directory that holds a file with a name the
  volume would take for one of its own: `STATES`, `RETENTION`, `CLASSES`, a WAL segment (`wal_<16 hex>.log`), a
  part, a part's temporary, a retired part, an intent or `META.tmp`. The first open would otherwise have cut such a file of the
  user's as a torn tail, replayed it, run it or deleted it. The message names the file; nothing is written.

### Known limitations

The list of 0.9.0 below still holds, with these changes:

- `TSDB_ERR_UNAVAILABLE` (-11) and `TSDB_ERR_ABANDONED` (-14) are known to the engine and to `tsdbd`, but the C, Rust,
  Python and Java clients show them as "unknown error" with the code (-11 means: not applied, try again later).
- Latest-value lookups exist in the embedded API (`tsdb_latest`) only; there is none in `tsdbd` or the clients yet.
- Storage outage handling (`--health-domain`) is the first step: no discovery of domains from the mounts, no
  deadline for a parked request, no queue bound per volume, no metrics yet (see `docs/tasks/nfs-outage.md`).
- Merges do not retry a part with a damaged granule, and an insert into its partition goes on (the part count of the
  partition grows) until the part is restored from a backup.

## [0.9.0] - 2026-11-05

The first release. **Disk format version 8, wire protocol version 12** (the server and the clients refuse a peer
below 12 at HELLO), **embedded C ABI version 3**, series ids of 64 bits, **login required by default**. Both
formats may still change in a 0.9.x
release and freeze at 1.0 ([docs/compatibility.md](docs/compatibility.md)). Nothing was released before this
version, so there is nothing to upgrade from; if you ran a development build, a database of disk format 5, 6 or
7 is refused at open and is carried over with `tsdb export` (the build that wrote it) and `tsdb import` (this
one), see "Changed".

### Added

The engine (the library, `libtsdb`)
- Series of (time in milliseconds, value) points. A series has one value type: float32, float64, int64, bool
  or state (a text label from a small set). Any value may be null.
- MergeTree-style storage: every insert writes an immutable, sorted part; parts live in time partitions and
  are merged in the background. Last write wins: a value written for a time that exists replaces it.
- Compression chosen per block (fixed point, XOR, byte split, bit-packed deltas, a dictionary for readings that
  take few distinct values, ZSTD): about 1.2 bytes per row on mixed sensor data. A float64 series fed float32
  readings (a collector that widens what the sensor gives it) stores them as float32, exactly. Pressures
  converted to psi come down to 0.14-0.20 times their float64 size with the dictionary codec. Background merges
  try the better codecs, re-encode what inserts wrote and rewrite a partition's only insert-written part once the
  partition is idle (`merge_idle_s`) or on `tsdb_optimize`.
- Inserts and memtable flushes write their parts without zstd (`tsdb_options.insert_zstd_level`, default 0;
  tsdbd `--insert-zstd-level`): background merges re-encode every such part at `zstd_level` anyway, with others
  or alone once its partition is idle, so the parts at rest are the same bytes, and only parts not merged yet
  are larger (1.68 instead of 1.12 bytes per row for a CPU temperature). Where nothing merges
  (`merge_idle_s = -1`, `merge_threads = 0`) parts stay as inserted. `-1` writes inserts at `zstd_level`. Also in
  the Rust, Python and Java embedded bindings (`insert_zstd_level`, `insertZstdLevel`);
  `tsdb-bench --insert-zstd N --merge-threads N --fresh`, `insert-bench` and `scale-bench load --insert-zstd N`.
- Partition classes: each series gets partitions of 1, 7, 28 or 364 base partitions (`partition_ms`), the
  shortest that holds at least eight granules of it, chosen from its rate (a fresh series from its first batch,
  others when an idle merge measures them; a band widened 2x either way keeps them from flapping, and a class is
  at most an eighth of the series' retention). Granules still end at every day edge, so bucketed queries answer
  from granule statistics wherever day partitions do, with the same answers bit for bit: a disk temperature read
  every minute takes 0.268 instead of 0.326 bytes per reading, and every query measured is as fast as with day
  partitions or faster; fast series keep their day partitions exactly. `tsdb_options.partition_classes`
  (default 1, fixed at creation), `tsdb_series_class`, `tsdb_part_info.cls`, `.start_ms` and `.end_ms`;
  `tsdb <dir> parts` and `series` print the class. `tsdb_drop_before` drops whole partitions as before, so a slow
  series' rows go in steps of its partition length (7, 28 or 364 days); retention still clamps queries to the
  exact cutoff.
- Queries: raw points (oldest or newest first, with a limit), count/sum/min/max/average per bucket (fixed
  buckets and calendar buckets in a time zone), the spread (range, standard deviation, variance), LTTB
  downsampling and time-weighted averages (step or linear, a gap limit). Aggregates come from stored granule
  statistics wherever a bucket covers whole granules; sums of int64 are exact. Every kind takes an order and a
  limit, and bucketed queries with a limit stop early.
- Many series in one request: `tsdb_query_multi` and `tsdb_query_multi_collect` answer values, buckets (fixed,
  calendar in any zone, bounds), the spread, TWA and LTTB for up to 65,536 series, in the order asked, every
  series read from one snapshot (an insert into several series is seen by all of them or none), with a status per
  series. The series run in parallel under a memory budget (results held ahead of their turn are charged to
  `--max-request-memory`; large series run at their turn, streaming).
- One query scheduler per database (`query_threads`, `request_threads`): concurrent queries share the CPUs by
  groups capped at `request_threads`, the calling thread always works, and decoding of series already started
  comes before new series. The threads one query step uses follow the rows it decodes, so small reads stay on one
  thread; answers are bit-identical at any thread count.
- Range delete and atomic replace of one series, retention per series, several volumes (directories or mounts).
- Durable writes: a write is on disk when it returns (WAL with group commit, or a periodic sync). A failed
  fsync is fail-stop. Tested by killing the process, simulated power loss and injected I/O errors (`make jepsen`).
- One writer and any number of read-only followers on other hosts over NFS.
- SIMD aggregation kernels for float32, float64, int64 and bool at four CPU levels (AVX-512, AVX2, AVX,
  SSE4.2, and a scalar fallback) that give identical results on every CPU.
- tsdbd says at startup when a database or volume directory is on ext2/3/4 or XFS and
  `--verify-checksums` is off: those file systems keep no checksums of the data, so a damaged or misdirected
  data block would be read as wrong values. Turn the option on there, or use a file system that checks its data
  (ZFS).

The server (`tsdbd`)
- One event loop on io_uring or epoll (epoll is chosen by itself where io_uring is disabled, as on AlmaLinux 10
  and RHEL 10).
- Compressed, packed inserts; the clients send about 6 bytes per point.
- QUERY_MULTI answers many series in one request; CANCEL stops a running request.
- Prometheus metrics on a port of their own (`--metrics-port`, docs/metrics.md), including
  `tsdb_multi_series_total`, `tsdb_multi_deferred_total`, `tsdb_requests_total{op="query_multi"}` and
  `tsdb_pinned_index_bytes`.
- Options: `--port 0 --port-file FILE` for scripts and tests, `--version`, `--query-threads N` (threads for
  queries, default one per CPU), `--request-threads N` (at most this many for one request, default all),
  `--multi-max-rows N` (rows or buckets of one QUERY_MULTI, default 268,435,456), `--granule-rows N` (at
  creation), `--merge-idle-s N`, `--flush-interval-ms N`, `--pin-index`, `--insert-zstd-level N`.
- `--exit-with-parent`: the server stops as on SIGTERM (clean close, memtable flushed, status 0) once the
  process that started it is gone, checked once a second; it refuses to start if the parent is already init, and
  with `--exit-with-parent=PID` if the parent is not PID (a launcher that died before tsdbd read its options, under
  a subreaper such as `systemd --user`). Every test harness, the client test helpers and the benchmark scripts pass
  it with their own pid, so a test killed by a timeout no longer leaves its server running.

Logins and access control (protocol 12, [docs/design-auth.md](docs/design-auth.md))
- tsdbd lets in only clients that log in with SCRAM-SHA-256, as PostgreSQL does: the password never crosses the
  network, both sides prove themselves, and the server keeps only a salted verifier per user in `USERS` in the
  database directory (append-only checksummed records, mode 0600, fail-stop on a failed write or sync). An
  unknown user fails exactly like a wrong password. Before login a connection may send only the login messages
  (at most 4 KiB each) and must finish within `--login-timeout` (10 s).
- Rights per user: `read`, `insert`, `delete` and `admin` (`write` is insert and delete) on `all` series, a name
  prefix (`prefix:acme/`, a tenant), one series (`name:N`) or a glob (`glob:acme/*/temp?`: `*` any bytes, `?` one
  byte). Grants only add. A superuser may do everything. A series a user holds no right on answers like a
  missing one (`TSDB_ERR_DENIED` for ids, whether they exist or not); QUERY_MULTI answers the series it may and
  gives each denied one its own status. Every op passes one table indexed by op number; an op missing from it is
  refused.
- Tenant admins: `admin` on a prefix lets a user create, drop and set the password of users named under it and
  grant them rights inside its own `admin` selectors, never more.
- tsdbd refuses to start without a superuser and names the command that adds one. `--no-auth` turns logins off
  (every client may do everything, a warning at start; the user admin requests are refused).
- `tsdb <dir> user add|passwd|drop|alter|grant|revoke|list|compact` edits USERS offline, also while tsdbd runs
  (it reads changes within a second); `tsdb user ... --server HOST:PORT --login NAME` does the same through tsdbd,
  for tenant admins. Passwords come from a prompt, `--password-file` or `TSDB_PASSWORD`, never from the command
  line, and only the verifier leaves the client.
- All four clients log in (C `tsdbc_connect_auth` and `tsdbc_connect_opts`; Rust `Client::connect_opts` with
  `ConnectOptions`; Python `Client(..., user=, password=)` or `password_file=`; Java `TsdbClient.connect(host, port,
  ConnectOptions)`), with a password or a password file, and manage users and grants (`whoami`, `user_create` /
  `userCreate`, `grant`, ...). PBKDF2 runs once per process: the keys are cached. Without a user they work only
  with a tsdbd started with `--no-auth`.
- New error codes `TSDB_ERR_DENIED` (-16) and `TSDB_ERR_AUTH` (-17); the metric `tsdb_logins_total{result}`.
- `examples/client.c` takes a user and a password file.
- The Pulsar sink logs in: `user` and `passwordFile` (a 0600 file on the worker host), or `password` as a Pulsar
  secret (refused in the plain config; Pulsar's default secrets provider is clear text and shows the secret like
  the config, so use it only with a real provider such as Kubernetes secrets). A refused login is retried with the sink's backoff while Pulsar holds the backlog; a
  record the user may not write (`TSDB_ERR_DENIED`) goes to the dead-letter path, the rest of its batch is written.
  `insert` on the sink's series is all the user needs.

Clients and bindings
- Clients of tsdbd in C, Rust, Python and Java, all at protocol 12, with the same operations: the spread (range,
  variance, standard deviation) in fixed, calendar and bounds buckets; time-weighted averages; LTTB; aggregates
  with an order and a limit that stop early; range delete, replace and retention; and many series in one call
  (`tsdbc_query_multi` in C; `query_{rows,buckets,spread,twa,lttb}_multi` and `query_chunks_multi` in Rust
  `Client`, `Pool` and `Db`; the same five in Python with numpy columns and `errors="raise"|"status"`;
  `query*Multi` in Java `TsdbClient` and `EmbeddedDb`). Lists longer than a request holds are split by the
  clients; local time zones are handled by the clients as for single series. A call that needs a newer server
  than the one connected fails with `Invalid` before anything is sent.
- Embedded bindings (no server): Rust `Db`, Python `Db` and Java 22+ `EmbeddedDb`, with the same operations as the
  clients, including `partition_classes`, `pin_index` / `pinIndex` and `series_class` / `seriesClass`. Embedded
  and TCP answers are compared in each client's tests.
- Batch calls, run in parallel. Rust: `Db::query_points_many`, `query_agg_many`, `insert_many` and `Pool`, a fixed
  set of connections to one tsdbd with the same three calls. Python: `Db.query_raw_many`, `query_agg_many`,
  `insert_many` and `tsdb_client.Pool`, with the GIL released for the whole batch. A failed batch raises the
  error of its lowest failing entry and names it (Rust `Error::Batch`, Python `TsdbError.index`); every entry
  below it ran. Inserts that share a series keep their list order. `Db.last_query_stats()` after a batch reports
  the totals of its queries. After a connection breaks (a server restart), a `Pool` replaces every connection
  made before it before its next use, and a query whose connection broke runs once more; inserts are not retried.
- Python returns the spread as extra numpy columns of `Buckets` and TWA as `TwaBuckets`; raw query results are
  numpy arrays over the result vectors, without a copy.
- Package names carry the company: Rust crates `intellistream-tsdb-client` and `intellistream-tsdb-sys`, Python
  distribution `intellistream-tsdb-client`; the imports stay `tsdb_client` and `tsdb_sys`, and the Java artifacts
  (`ai.intellistream:tsdb-client`) are unchanged.
- Apache Pulsar 5 sink (`connectors/pulsar`): Pulsar holds the points while tsdb is down, and a point is taken off
  Pulsar once it is on disk. A sink instance takes all series or chosen ones (`series`, `seriesPrefixes`,
  `seriesPattern`; the rest are acknowledged and counted in `tsdb_skipped_records` / `tsdb_skipped_points`), and
  `volumes` creates new series in the volume their name maps to (a volume tsdbd does not know dead-letters the
  message). It runs only with the processing guarantee `ATLEAST_ONCE` (the default), which loses nothing as tsdb
  writes are idempotent: `EFFECTIVELY_ONCE` (cumulative acknowledgements) and `ATMOST_ONCE` could take messages off
  Pulsar before tsdb has them, and the sink refuses to start with either.

The command line (`tsdb`) and tools
- `tsdb` creates series, inserts, queries, deletes, sets retention, adds volumes, shows stats, parts and series,
  and optimizes.
- `tsdb <dir> export` and `tsdb <dir> import FILE`: a versioned, checksummed stream of whole databases or some
  series (types, volumes, retention, state names, values bit for bit), for backups and for carrying a database
  to a new format version. Every later tsdb reads every stream an earlier one wrote
  ([docs/export-format.md](docs/export-format.md)). An import from a file is checked whole before anything is
  written; `--skip-existing`, `--merge`, `--replace`, `--volume OLD=NEW`, `--volume-root OLD=NEW`,
  `--create-volumes`, `--no-retention`, `--check`. An import into a new database is built beside it, synced once
  at the end and then renamed to its name, so an interrupted one leaves no database under that name.
- `make jepsen` fault injection (kill -9, simulated power loss, pauses, I/O errors) on two workloads, `kv` and
  `classes` (series whose rate changes switch classes under every nemesis while large inserts, replaces and
  deletes race the switches), and two more nemeses, `misdirect` (the crashfs shim sends writes and reads of
  database files to other offsets or files and swaps pages of a mapped part, with `--verify-checksums` and
  without) and `rot` (bits flipped in a file, or the file truncated, while the server is down). The claim they
  check: tsdb answers correctly or reports the damage. Known limits, counted apart: without `--verify-checksums`
  damaged part data reads as wrong values, and damage to the last record of the WAL or an append-only file is cut
  as a torn tail ("Damage on disk" in docs/design.md). The weekly CI run makes every jepsen run 5 minutes long
  (`JEPSEN_SECONDS`).
- Benchmarks: `tsdbc-bench query --multi K`, TWA and whole-range classes; `bench/dbcmp` `tsdbq`/`embq`
  `--batch K`, `twa` and qps classes `NAME.bK`; `build/threads-bench`, one thread against many per work size.

Portable build and project files
- `make dist` makes a tarball (`tsdb-0.9.0-x86_64-linux.tar.gz`) for x86-64-v2 CPUs and newer, with glibc 2.34 or
  newer, and the test suite that runs from it. It is checked on AlmaLinux 10 (Podman) and under an emulated
  Westmere and Sandy Bridge. It carries `LICENSE`, `NOTICE` and `THIRD-PARTY-NOTICES` (zstd and liburing are
  linked into its binaries). So do the other packages: the Python wheel and sdist (`THIRD-PARTY-NOTICES` of the
  linked Rust crates and zstd, made by `tools/gen-third-party.py`; maturin 1.9 or newer builds it), the Rust
  crates, the two Java jars (`META-INF`) and the Pulsar NAR (also zstd-jni, zstd and Jackson). `make
  test-licenses`, part of `make test-clients`, fails when a package lacks them.
- `make integration-tests` runs tsdbd, the CLI and all clients end to end.
- One version: the file `VERSION`; `make check-version` makes sure the header, the binaries and the client
  manifests agree.
- `CONTRIBUTING.md`, `SECURITY.md` and `docs/licenses.md` (the licenses of everything tsdb builds on).
- Documentation: the README compares tsdb with the other databases in a few charts (drawn by
  `tools/readme-charts.py` from `tools/readme-charts.json`), [BENCHMARKS.md](BENCHMARKS.md) holds the full 0.9.0
  comparison, and `site/` is a documentation site published to GitHub Pages (`.github/workflows/pages.yml`).
  `make check-site` (part of `make test`) checks that the site is well formed, its links work, its code blocks
  are the tested programs and its chart numbers are in the published results.

### Changed

For anyone who ran a development build; a first install is not affected.
- **Disk format 8.** Series ids are 64-bit: `(volume + 1) << 32 | local`, the volume's number plus one in the high
  half, the series' index in that volume's `SERIES` file in the low half (`tsdb_sid`, `TSDB_SID`,
  `TSDB_SID_VOLUME`, `TSDB_SID_LOCAL`, `TSDB_SID_NONE`), so routing a series to its volume is a shift. The root
  file `CATALOG` is gone (it only routed a dense 32-bit id to its volume): a series is created with one append to
  its volume's `SERIES` file instead of two, and nothing is read from or kept for the root at an open (at a
  billion series, a 16 GB file and 16-32 GB of memory less). Each volume's `META` holds its number (`volume=N`, 0
  in the database directory), which the open checks against the line of `VOLUMES` the directory is on
  (`TSDB_ERR_CORRUPT`, with a line that names both), so a cached id never reaches another volume's series.
  Nothing costs a bit more per row. Format 8 also holds what formats 6 and 7 introduced: block headers that name
  their codec in 7 bits (the dictionary codec), part keys `4 x first base partition + class` with the `CLASSES`
  file, zstd frames without magic number and content size, and a packed granule index (each part's entries
  bit-packed at a fixed width per field, read in place from the mapping, about 32 bytes an entry instead of 160,
  behind a 64-byte footer that gives the index's length; every field decodes to the exact bits written, the
  writer checks by decoding before the part is named, and a damaged index is `TSDB_ERR_CORRUPT` at open). A year
  of minute readings of 10,000 disks takes 939 instead of 1,407 MB, the index 118 instead of 564 MB of page
  cache, an open 24 instead of 58 ms warm and 77 instead of 341 ms cold; the 100 M-row mixed set 1.14 instead of
  1.17 bytes a row. Queries answered from granule statistics run 1.4 to 1.8 times faster than with the 160-byte
  entries; answers are identical.
- **A database of another disk format is refused at open**, with a message that names both versions (`tsdb: the
  database has disk format version 7; tsdb 0.9.0 reads version 8 only. ...`). Carry it over with `tsdb export`
  (the build that wrote it) and `tsdb import` (this one); every series then gets its class on its first batch.
  The export stream is unchanged, version 1: it names series, never ids, so every stream written so far imports
  as before.
- **Wire protocol 12** (11 widened the ids, 12 added login). Every series id in a request or reply is a `u64`, and
  `tsdbd` and the clients refuse a peer below 12 at HELLO (`TSDB_ERR_INVALID`; there is no operation that a
  version-10 peer and this one could both do safely). The two version-1 aggregate operations QUERY_AGG and
  QUERY_GROUP are removed: QUERY_BUCKETS and QUERY_BOUNDS answer the same queries. Ids cost 4 bytes more per
  request (nothing more where a reserved word took it, about nothing in packed inserts). HELLO's reply says
  whether the server wants a login. tsdbd no longer starts on a database without a superuser: add one with
  `tsdb <dir> user add NAME --superuser`, or start it with `--no-auth` to keep the old open behaviour (tests and
  try-outs only). Clients connecting without a user work only with `--no-auth`; with one they log in. Upgrade the
  server and its clients together.
- **Series ids in the programming interfaces.** Every id is at least 2^32 and 0 is never one, so an id cut to 32
  bits in a cast, a Java `int`, a Rust `as u32` or a Python `"I"` is refused instead of being taken for another
  series: a query of such an id (or of one with any of bits 48-63 set) answers `TSDB_ERR_INVALID` rather than an
  empty range, while a well formed id that is unknown still has no rows. Ids are not dense any more: list series
  with `tsdb_series_foreach` (C), `series_ids` (Rust and Python `Db`) or `seriesIds` (Java `EmbeddedDb`), or
  `TSDB_SID(v, 0 .. tsdb_volume_series_count(db, v) - 1)`, never `0 .. tsdb_series_count() - 1` (which now returns
  `uint64_t`); look ids up by name. `tsdb_abi_version` (3 in this release) names the layout of the C ABI the
  bindings check.
  C `tsdb_sid`, Rust `SeriesId` (`u64`), Python `int` (numpy `uint64` or `int64` columns; a 32-bit column raises
  `TypeError`), Java `long` and `long[]` (the methods that took `int` ids are gone, not overloaded). `tsdb series`
  prints the id. The Pulsar sink keeps its ids as `long`.
- Series creation no longer takes one lock for the whole database across the append and its fsync: a volume on a
  slow or hung file system holds up only the names being created in it, while other names, in any volume, and
  lookups go on. Two creators of one name still take turns and get one series. Opening a volume that was added
  while the database is open, and a follower's read of a volume's `SERIES`, hold no lock that lookups and
  creations in the other volumes need either.
- `verify_checksums` (`--verify-checksums`) now means the granule checksums only. The new option `pin_index`
  (`tsdbd --pin-index`, off by default) reads the granule index and tombstones from the copy that was checked at
  open, so damage that appears later cannot change answers; the copy costs about 32 to 51 bytes of RAM per
  granule in every process that opens the part (at least one granule per series and partition: 51 GB per
  partition generation at 10^9 series), reported as `tsdb_volume_stats.pinned_bytes` and the metric
  `tsdb_pinned_index_bytes`. `pin_index` sits in what was padding of `tsdb_options` (ABI 2), and
  `insert_zstd_level` (see "Added") follows it and grows the struct by 8 bytes: `TSDB_ABI_VERSION` is 3.
- Hour cuts: a granule ends at a UTC hour edge when at least 3000 rows of its series lie in the hour before it
  (a row every 1.2 s or faster), so hourly buckets and the days of zones a whole number of hours from UTC
  (Europe/Oslo, but not Asia/Kolkata) are answered from granule statistics instead of decoding the granules around
  each edge. The rule counts the rows of the hour: a series below 3000 rows an hour keeps its granules as before,
  whether steady or in bursts (a burst is as fast as 1 Hz while it lasts), and whatever its class. Cost: more,
  smaller granules, each extra one 60-320 bytes depending on the codecs (an index entry, the frames of a timestamp
  and a value block, compression context): 1-6% more bytes on the 1 Hz data sets measured (15%, or 0.018 bytes a
  row, on a nearly constant one), up to 10% just above the threshold (1.1-1.2 s), under 1% for faster series and
  none for slower ones. The layout changes, not the format (no `FORMAT_VERSION` bump): readers take any granule
  boundaries, and a database written before keeps its granules until merges rewrite them. Merges copy granules
  only where a writer given their rows would cut them the same way, so a merged layout stays put. Answers stay the
  same; only float sums (float32 and float64, summed in doubles per granule), variances and TWA areas can differ
  in the last bits.
- Python: aggregate queries (`query_agg`, `query_group`, `query_bounds` and the rest) return `Buckets` instead of
  a list of `Bucket`: a `collections.abc.Sequence` of `Bucket` (indexing, slices, iteration, `+` and `==` with
  lists, `count()`, `index()`), with a numpy column per field (`start`, `counts`, `sum`, `min`, `max`, `avg`,
  `isum`, `imin`, `imax`). It is no longer a `list` (`isinstance(b, list)` is false, `append` is gone) and does
  not pickle. Numpy input arrays are copied once with the GIL released instead of while holding it.
- Rust `Db::query_points_many` and `query_agg_many` (and Python's `Db` batch calls over them) run through
  `tsdb_query_multi` instead of one query per rayon task.
- `tsdb_open` refuses a `value_codec` other than `TSDB_VALUES_AUTO`, `_GORILLA` and `_CHIMP` (`TSDB_ERR_INVALID`)
  instead of taking any other number as AUTO.
- Values: float32 and float64 decode faster (fixed point with a 4-lane prefix sum), and AUTO adds packed bit
  deltas (both types) and ALP_rd (float64) as candidates, ranked on a ZSTD-compressed sample of the block.

### Fixed

Writes
- Last write wins in real time. A small write (WAL and memtable) to a key of a large insert, replace or delete could be
  acknowledged while that large write was between its memtable flush and its publish, and then kept winning over it,
  because memtable rows rank above every part: a read showed the small write and, at another key, the large write
  not yet; the large write was acknowledged; reads still showed the small write. Such a small write now waits until
  the large write is published (only one whose rows fall inside the large write's keys: a timestamp range per
  bucket of series), and wins as the newer write. `make jepsen` checks this with a fifth rule: a write acknowledged
  before a read saw another write not yet in effect is older than it, although the two overlap in time; the old
  server failed it in every 20-second run. The wait lasts as long as the large write (seconds for hundreds of
  millions of rows), and while overlapping large writes follow each other without a gap, a small write into their
  keys waits for all of them. A write that waited is refused when the engine failed meanwhile. tsdbd counts such a
  waiting request and the large write it waits for as waiting workers and starts extra ones, so queries and other
  writes keep being answered; embedded servers can do the same with the new `tsdb_set_write_wait_hook`. tsdbd starts
  at most 256 extra workers: more than `--workers` + 256 connections writing into a large write's keys at once
  stall it again until the publish, so keep the writing connections during a big backfill below that, or split the
  backfill into smaller calls (docs/design.md, the server section).

Damage and recovery
- A damaged `SERIES`, `STATES`, `RETENTION` or `CLASSES` record, a misdirected write or a read that returned other
  bytes than the disk holds is no longer taken for a torn tail, which lost acknowledged data silently.
  - The last `SERIES` or `STATES` record, damaged at rest, was cut as a torn tail although a `RETENTION` or
    `CLASSES` record, or a syncing writer's MANIFEST, proved it acknowledged: the next series got its id and
    inherited its retention limit (its rows hidden at once and dropped by merges) or class, or a new state name
    its code. The open now refuses that with `TSDB_ERR_CORRUPT` and changes nothing. MANIFEST has a new optional
    line `states N`.
  - A misdirected write over the last records of `SERIES` made the open cut them as a torn tail, and every series
    they named, with all its rows in parts, was gone without an error. The open now fails with
    `TSDB_ERR_CORRUPT` when a part holds a series `SERIES` does not have (one comparison per part). Likewise for
    rows still in the WAL: the replay skipped rows of a series `SERIES` lacked as those of a series never
    created. It now fails the open with `TSDB_ERR_CORRUPT`, naming the segment, the offset and the series, and
    keeps the segment.
  - A read at the open that returned other bytes than the disk holds could make the last records of the WAL,
    `SERIES`, `STATES`, `RETENTION` or `CLASSES` look torn, and the open cut them: acknowledged rows lost to a
    fault that does not repeat. The tail is now read again from the disk before it is cut; if the reads differ,
    the open fails with `TSDB_ERR_IO` and cuts nothing. Every cut is logged ("cutting a torn tail").
  - A torn end of a WAL segment that a later segment with records follows was cut like a torn append, losing
    acknowledged rows; a power loss cannot do that (each segment is synced before the next takes rows). The open
    now refuses it and names the segment to move aside.
  - `RETENTION` logged `cutting a torn tail` without cutting anything (also in an open that was then refused); its
    torn tail is now cut, after the open's checks, like the others.
- A refused open no longer changes any file: the torn tails of `SERIES`, `STATES` and `CLASSES` were cut before
  the checks that then proved the cut record was acknowledged and refused the open, so a record with one flipped
  bit, which could have been repaired, was gone for good. A writer now cuts torn tails only after the parts,
  `CLASSES` and every WAL segment passed their checks (the WAL is checked whole before the replay writes
  anything), and the refusal names the way out (restore `SERIES`, or move a segment aside; `tsdb export` is
  refused the same way).
- A misdirected write into the granule index of a part the server had open could crash a merge (SIGSEGV; found by
  the jepsen nemesis `misdirect`): the index is checked at the open and then read in the part's mapping, where
  later damage shows. Every entry number taken from the index now stays inside it. Without `pin_index` such
  damage gives wrong answers, like damage to data, and a merge hashes each source's index again first and fails
  on a mismatch rather than write damaged statistics under a fresh hash (before, it copied them, and the damage
  became undetectable); measuring series rates skips runs naming a series beyond `SERIES`, so no class record is
  written for it.
- A retention drop decided from series ids read in the part's mapping: an index damaged after the open could make
  a partition of a series without retention look expired, and it was retired for good. The drop checks each
  part's index first. A part that fails that check, a merge's or the rate measurement's is now marked: logged
  once (a failing merge was retried and logged every second, forever), counted in `broken_parts`, and left out
  of merge selection, so retention drops and the other merges go on (before, nothing expired was ever dropped
  again); `tsdb_optimize` merges the rest and returns `TSDB_ERR_CORRUPT`.
- A WAL segment whose unlink failed after its flush (an I/O error) was counted as removed: an empty merge output
  that keeps the segment's deleted rows from replaying could then be dropped, and the rows came back at the next
  open. The segment now stays counted until a later flush removes it.
- Opening a database no longer deletes a user's files in a volume directory (a volume may be a directory that held
  other files before it was added). The cleanup at open used to remove every name starting with `tmp_` and read
  (then remove) every `txn_*` file as an insert intent; it now touches only the exact names tsdb writes
  (`tmp_<pid>_<n>.part`, `META.tmp`, `txn_<pid>_<n>.intent`), and likewise reads as parts, WAL segments and
  retired parts only `p<partition>_<min>_<max>_<level>.part`, `wal_<16 hex digits>.log` and `retired_` + a part
  name, so a file like `plan.part` or `wal_notes.log` no longer fails the open or gets replayed.
- A part file changed on disk while a query read it could corrupt memory (found by the release security review).
  Without `pin_index` (the default) queries read a part's granule index straight from the file's mapping. A raw
  query sized its buffer from a granule's row count, read the count again, and decoded that many rows: if the count
  had grown in between (a misdirected write, a page read again from a failing disk or from NFS), the rows were
  written past the end of the buffer. A merge had the same gap. Every decode is now bounded by the buffer it
  writes, and a merge refuses a count that changed; such damage now gives `TSDB_ERR_CORRUPT` or wrong answers,
  as documented, never a write outside a buffer. The cost is one comparison per granule.
- One damaged byte in `VOLUMES` could make volumes disappear and their numbers be reused (found by the release
  security review). A NUL byte inside a line, a lost newline between two lines, or two damaged lines made the open
  take the rest of the file for a half-written last line and cut it, with no error: the series in those volumes
  were gone, and the next `volume add` got a cut volume's number, so series ids that clients kept pointed at the
  new volume's series. Now only a tail with no newline at all (an add that died while writing its line) is cut;
  any other damage fails the open, a read-only open and `volume add` with `TSDB_ERR_CORRUPT`, naming the line, and
  the file is left as it was for the operator to repair.
- A crafted `RETENTION` or `CLASSES` record naming series 4294967295 made the open reserve 32 GB or 4 GB of memory
  before it noticed that the series does not exist. Records of series that `SERIES` does not have are no longer
  applied: a writer's open fails on them as before, and a reader leaves them for a later refresh (the writer may
  have created the series a moment ago).

Followers
- Followers, and readers that open through MANIFEST (volumes included), served series whose `SERIES` record was
  damaged as never created: open fine, lookups NOTFOUND, rows unreachable, no error and no log line. After
  reading `SERIES` again they now need as many records as MANIFEST counts and each new part may name no series
  beyond them; otherwise the previous view stays (like for a broken part) and, after the follower patience, the
  refresh or the open fails with `TSDB_ERR_CORRUPT`, logged once and counted in `broken_parts`. A writer without
  fsync says so in MANIFEST (`fsync 0`, a new optional line): a follower then waits a minute for a missing
  record, since NFS can show the writer's files in any order, and says it may still be on its way instead of
  calling `SERIES` damaged. A reader that opens while a writer creates series reads `SERIES` again first (before,
  it could miss the new series' rows); a follower that still lacks the series after reading `SERIES` again stops
  before that WAL record and reports the damage once it outlasts its patience for NFS.
- Followers timed their patience for a series `SERIES` lacks from the start of a gap, which a writer creating
  series steadily keeps open: after a minute (or 2 s for a syncing writer) every refresh failed and the view
  froze. The patience now runs per record, and the views of a writer without fsync are taken meanwhile. A
  follower also notices `SERIES` cut below, or rewritten at, the last record it read.
- A follower could stop seeing new rows after the writer restarted. Every writer numbers its MANIFEST versions
  from 1 again, and a follower took a MANIFEST only when its version changed: after writers that died before they
  flushed (kill -9, power loss), the new writer could publish the version the follower already had, and the
  follower kept the old parts and the old WAL segment until the writer published again, which an idle writer may
  never do. A follower now also compares the MANIFEST's checksum (`make jepsen`, power nemesis: "the follower
  does not catch up").

Values and queries
- The float32 and float64 codecs no longer depend on the CPU's rounding mode. A host application that had set
  `FE_UPWARD`, `FE_DOWNWARD` or `FE_TOWARDZERO` (the engine never does) stored other bytes than at
  round-to-nearest, and in some blocks values that decoded one unit in the last place off at round-to-nearest,
  silently; a block read in another mode (the mode is per thread, and the scheduler's helper threads keep the one
  their creator had when the database was opened) gave other values. The block entry points now run with
  round-to-nearest and restore the caller's mode (a few register accesses per block: no measurable cost).
  Granule statistics (sums, time-weighted areas) are still computed in the calling thread's mode.
- Python: big-endian numpy arrays (`>i8`, `>f4`) were read byte-swapped (PyO3 takes '>' for native on
  little-endian machines); they are now converted element by element.

Memory and speed
- Large inserts (8 million rows or more per call) faulted their memory in again on every call since the 64-bit
  series ids: `tsdb_insert` narrowed the ids into a fresh allocation per batch, which glibc serves from a new
  mmap above 32 MB (4 bytes per row; a batch spanning volumes, 16). They now go to the inserting thread's
  grow-only buffers, as the engine's own sort buffers do: 32 billion rows loaded with 1 million page faults
  instead of 32 million, and a third of the system time. `scale-bench load` writes the ids as it generates the
  rows rather than in a second pass.
- tsdbd no longer copies a large reply whole into a connection's output buffer: a bucket, aggregate or TWA reply
  of up to a frame (256 MB) went in at once, in a buffer rounded up to 512 MB, while the engine's result was
  still held, so one request peaked at about 500 MB of server memory. Replies now reach the output in pieces of
  1 MB, the worker waiting while the output is over its cap (8 MB), as for streamed rows; the peak is the result
  plus a few MB. The wire format is unchanged.

Import
- `tsdb import` refuses a target directory that has files in it and holds no database, before writing anything,
  also through a symlink to one (it used to build the database among those files). A missing or empty directory
  and an existing database are imported into as before; volume directories are unchanged.
- `tsdb import` into a new database: after a failure it no longer tells you to delete a volume directory that was
  there before the import (it may hold your other files). It removes only the files the import provably wrote in
  the volumes it added (tsdb's own file names, not there before), leaves and names anything else, also what
  another process put there meanwhile, and removes the directory only if the import made it and it is empty then;
  a sibling left by a kill names the tsdb files to remove. A target that is a symlink to an empty directory, or a
  dangling symlink, imports at the end of the link instead of failing at the final rename.

### Security hardening (input safety)

- C client: a QUERY_MULTI reply whose series changed value type between its chunks (a bool chunk, then a float64
  one) made `tsdbc_query_multi_collect` write past the series' buffer, which it had sized by the first chunk's type:
  a heap overflow of server-chosen length and bytes. tsdbd never sends that (a series' type is fixed), but a
  hostile server or a man in the middle could. A chunk of another type within one series is now
  `TSDB_ERR_CORRUPT` and breaks the connection, in multi replies and in single-series QUERY_VALUES / LTTB streams
  alike (as the Rust and Java clients already did), and the collector refuses such rows on its own as well. The
  local-period bucket calls no longer overflow `hi + 1` when a server reports a row at `INT64_MAX`.
- `tsdb <dir> ...` run as root on a directory another user owns no longer follows links that user planted there
  (release security review): `user add` through a dangling `USERS` link created any file (`/etc/ld.so.preload`)
  and gave it to the directory's owner, `user compact` through a `USERS.compact` link overwrote and chowned any
  file (`/etc/shadow`), and even `user list` chmodded the file a `USERS` link named. As root, every command now
  first becomes the directory's owner and group for good (setgroups, setgid, setuid; it says so in one line and
  refuses when root could come back); a directory of root's keeps root. Files named on the command line
  (`--password-file`, `export -o`, `import FILE`) are then opened as that user. `USERS` and `USERS.compact` are
  opened through the directory's descriptor with `O_NOFOLLOW` (tsdbd's reads too), `USERS.compact` is made new
  with `O_EXCL` after unlinking whatever had the name, and a `USERS` that is not a regular file or has a second
  name (a hard link) is refused before any chown or chmod.
- Volume paths chosen by a client are checked; a client can never make the server add a volume.
- Query memory follows the rows and buckets a query really has; request memory, frame size and the time to
  deliver a frame are bounded; flags and numbers on the server, CLI and clients are checked.
- Crafted files do not corrupt memory: decoders and file loaders are fuzzed, and damage is never silent (a
  damaged part or log fails the open, it is not skipped).

### Known limitations

- No TLS: data, queries and login exchanges travel in the clear (a recorded login lets an eavesdropper guess
  the password offline), and the metrics port has no login. tsdbd belongs on a trusted network only. Put it
  behind a firewall or a private network, and bind it to the interface you mean (`--listen`, `--metrics-bind`).
  The library and `tsdb <dir>` open the files directly and need no login: the file permissions decide. State
  names are shared by the series of a volume, across tenants, and a series id shows how many series its volume
  held before (SECURITY.md).
- One writing server per database. Read-only followers can read the same directory; automatic failover is
  designed (docs/ha.md) but not built.
- The disk format (version 8) and the wire protocol (version 12) may still change in a 0.9.x release, with
  export and import, or a migration, to carry data over. A database of another format version is refused
  when it is opened, with a message that says so. They freeze at 1.0. See docs/compatibility.md.
- Client and server of different 0.9.x releases may not understand each other: use the same release on both
  sides.
- Without `--verify-checksums` a damaged granule reads as wrong values (on ext4 and XFS, which keep no data
  checksums, turn it on), and without `--pin-index` damage to a part's index after the open can give wrong
  answers.
- No SQL, no tables, no latest-value lookups or series metadata (the industrial context belongs to the
  DataHub platform).
- Linux on x86-64 only for the tarball; other platforms build from source.

/* SPDX-License-Identifier: Apache-2.0 */
/*
 * tsdb wire protocol, spoken by tsdbd and the client library.
 *
 * Everything is little endian. Every message is a frame:
 *
 *   u32 length    bytes that follow this field
 *   u32 id        chosen by the client, echoed in every response frame
 *   u8  op        request: TSDB_OP_*; response: TSDB_OP_REPLY
 *   ...           payload
 *
 * A response payload starts with an i32 status (0 or a TSDB_ERR_* code).
 * Requests on one connection are executed in order, one at a time, so a
 * client may pipeline them and still rely on "last write wins". Arrays are
 * columnar (all timestamps, then all values).
 *
 * Series ids are u64 (tsdb_sid in tsdb.h) since version 11; every id array
 * starts at an 8-aligned offset of the payload.
 *
 * Requests and their successful responses:
 *
 *   HELLO       u32 version                    -> u32 version
 *               the lower of the client's and the server's: the version both
 *               speak. Version 11 changed the width of every series id, so
 *               there is nothing a version-10 peer could do safely: tsdbd
 *               answers a HELLO below 11 with TSDB_ERR_INVALID and closes the
 *               connection, and a client whose server answers below 11 fails
 *               its connect with TSDB_ERR_INVALID.
 *   SERIES      u8 create, u16 len, name [, u16 plen, path]  -> u64 id
 *               (path: the volume to create the series in, one the operator added with
 *               `tsdb <dir> volume add`: tsdbd never adds one, NOTFOUND otherwise; see tsdb_series_at)
 *   SERIES_NAME u64 id                         -> u16 len, name
 *   INSERT      u32 n, u32 0, u64 series, i64 ts[n], f32 v[n]    -> (nothing)
 *               or, with a series per row (series == TSDB_MANY_SERIES):
 *               u32 n, u32 0, u64 TSDB_MANY_SERIES, i64 ts[n], f32 v[n], zero bytes to a multiple of 8,
 *               u64 series[n]
 *   QUERY_RAW   u64 series, i64 start, i64 end [, u8 order, u64 limit]
 *               -> chunks, each a REPLY frame: u8 last, u32 n, i64 ts[n], f32 v[n]
 *               (order 1 = newest first; limit 0 = all)
 *   COMMIT, FLUSH, OPTIMIZE                    -> (nothing)
 *   STATS                                      -> tsdb_stats as 8 x u64
 *
 * Ops 6 (QUERY_AGG) and 11 (QUERY_GROUP), the version-1 aggregates with f32
 * min and max and no nulls, were removed in version 11 (QUERY_BUCKETS and
 * QUERY_BOUNDS answer the same queries); their numbers are unknown ops.
 *
 * Version 2: value types and nulls. INSERT and QUERY_RAW keep their version 1
 * layouts (float32 series only).
 *
 *   SERIES_CREATE u8 type, u16 len, name, u16 plen, path (plen 0: the database directory)
 *               -> u64 id; an existing series of another type is TSDB_ERR_INVALID
 *   SERIES_TYPE u64 id                         -> u8 type
 *   INSERT_VALUES u32 n, u8 type, u8 flags, u16 0, u64 series (or TSDB_MANY_SERIES),
 *               i64 ts[n], values[n], [u8 valid[(n + 7) / 8]], [zero bytes to a multiple of 8, u64 series[n]]
 *               -> (nothing)
 *               values are f32, f64, i64, u8 (bool) or u32 (state codes); with
 *               flags & TSDB_VALID a bitmap follows, bit i (LSB first) set when
 *               value i is known; a ts of INT64_MAX fails the whole batch with
 *               TSDB_ERR_INVALID (no half-open query range reaches it)
 *   QUERY_VALUES as QUERY_RAW
 *               -> chunks: u8 last, u8 type, u8 flags, u8 0, u32 n, i64 ts[n], values[n],
 *                  [u8 valid[(n + 7) / 8] when flags & TSDB_VALID]
 *               (the u16 and u32 after flags, and flag bits other than
 *               TSDB_VALID and TSDB_PACKED, are reserved: they must be zero)
 *               Version 3: with flags & TSDB_PACKED the arrays after the header
 *               are replaced by u32 raw_len and a zstd frame of their packed
 *               form (client/tsdb_pack.h): delta varints, byte planes (the
 *               series column: zigzag varints of the wrapping 64-bit
 *               difference from the previous id, the first from 0).
 *   STATE       u64 series, u8 create, u16 len, name  -> u32 code
 *               (the series only picks the volume, whose dictionary it is)
 *   STATE_NAME  u64 series, u32 code           -> u16 len, name
 *   QUERY_BUCKETS u64 series, i64 start, i64 end, i64 interval, u8 unit, u32 count,
 *               u8 order, u64 limit, u16 len, time zone
 *               (unit 0: buckets of `interval` ms, or one bucket when 0; else
 *               `count` calendar units (tsdb_unit) per bucket)
 *               -> u32 n, n x (i64 start, u64 count, f64 sum, f64 min, f64 max,
 *                              i64 isum, i64 imin, i64 imax)
 *   Version 4: the server knows UTC only. QUERY_BUCKETS takes
 *   no time zone (a zone other than "UTC" is TSDB_ERR_INVALID); for local
 *   periods a client computes their UTC bounds (tsdb_calendar.h) and sends
 *   QUERY_BOUNDS u64 series, i64 start, i64 end, u8 order, u64 limit, u32 n,
 *               i64 bounds[n]                   -> as QUERY_BUCKETS
 *               (bucket i begins at bounds[i]; bounds strictly increase)
 *   LAST_STATS                                 -> f64 elapsed_s, then the ten u64 of
 *               tsdb_query_stats in order: the connection's previous query
 *   Version 5: LTTB downsampling (tsdb_query_lttb). An older server answers
 *   the op with TSDB_ERR_INVALID; clients check HELLO for 5 first.
 *   QUERY_LTTB  u64 series, i64 start, i64 end, u64 threshold
 *               -> chunks as QUERY_VALUES (never with TSDB_VALID: no nulls),
 *               the chosen points in time order with their stored values
 *               (threshold < 3 or a state series: TSDB_ERR_INVALID; a threshold above the server's
 *               --lttb-max-threshold, default 16,777,216, is taken as that, here and in QUERY_MULTI)
 *   Version 6: time-weighted averages (tsdb_query_twa in tsdb.h has the rules).
 *   QUERY_TWA   u64 series, i64 start, i64 end, u8 method (0 STEP, 1 LINEAR), u8 order,
 *               u8 unit, u8 0, i64 max_gap, u64 limit, i64 interval, u32 count, u32 n,
 *               i64 bounds[n]                   (TSDB_TWA_HEADER bytes before the bounds)
 *               buckets: n > 0: bounds as QUERY_BOUNDS (unit and interval 0); else
 *               unit > 0: UTC calendar groups of `count` units; else buckets of
 *               `interval` ms, one bucket when 0
 *               -> u32 n, n x (i64 start, f64 twa, f64 area, i64 covered_ms, u64 count)
 *               A client sends it only to a server whose HELLO says 6 or more.
 *   Version 7: deletes and retention (tsdb_delete_range and friends). An older
 *   server answers these ops with TSDB_ERR_INVALID; clients check HELLO for 7 first.
 *   DELETE_RANGE u64 series, i64 start, i64 end  -> (nothing)
 *   REPLACE_RANGE u32 n, u8 type, u8 flags, u16 0, u64 series, i64 start, i64 end,
 *               i64 ts[n], values[n], [u8 valid[(n + 7) / 8]]  -> (nothing)
 *               (as INSERT_VALUES for one series, unpacked; flags: TSDB_VALID only)
 *   SET_RETENTION u64 series, i64 limit_ms      -> (nothing)
 *   GET_RETENTION u64 series                    -> i64 limit_ms
 *   Version 8: the spread (range, variances, standard deviations;
 *   tsdb_spread_bucket). QUERY_BUCKETS and QUERY_BOUNDS take an optional u8
 *   `fields` after the zone or the bounds; with fields & TSDB_SPREAD each
 *   bucket of the reply carries
 *               f64 range, f64 var_pop, f64 var_samp, f64 stddev_pop, f64 stddev_samp
 *   after its 64 bytes (TSDB_SPREAD_ROW bytes per bucket). Other bits are
 *   reserved (TSDB_ERR_INVALID). Without the byte the reply is as before (and
 *   the server does not compute the spread), so older clients read it
 *   unchanged; a client sends it only to a server whose HELLO says 8 or more
 *   (an older one answers TSDB_ERR_INVALID).
 *   Version 9: order and limit for LTTB. QUERY_LTTB takes an optional
 *               u8 order, u64 limit
 *   after the threshold (41 bytes instead of 32): the same points, newest
 *   first with order 1, and only the first `limit` of them in that order (0:
 *   all); the choice of points does not change. A client sends the longer
 *   form only to a server whose HELLO says 9 or more (an older one answers
 *   TSDB_ERR_INVALID); the 32-byte form is unchanged.
 *   A server of version 9 also stops bucketed queries with a limit early
 *   (QUERY_BUCKETS, QUERY_BOUNDS, QUERY_TWA compute only about the buckets
 *   they return); their replies do not change.
 *   Version 10: many series in one request (tsdb_query_multi in tsdb.h has the rules).
 *   QUERY_MULTI u8 op (QUERY_VALUES, QUERY_BUCKETS, QUERY_BOUNDS, QUERY_LTTB or QUERY_TWA), u8 flags,
 *               u16 threads (0: the server's --request-threads; more is clamped to it), u32 n (1..65536),
 *               u64 max_rows (rows or buckets sent in all; 0: --multi-max-rows; more is clamped), u32 tlen, u32 0,
 *               [i64 starts[n]] [i64 ends[n]] [i64 intervals[n]] (each with its flag: PER_START, PER_END,
 *               PER_INTERVAL), u64 series[n], then template[tlen]: the inner op's
 *               payload with series TSDB_MANY_SERIES, and 0 in every field a flag replaces. The length is exactly that.
 *               PER_INTERVAL: only the interval form of QUERY_BUCKETS and QUERY_TWA; TRIM_LO / TRIM_HI (bounds
 *               of QUERY_BOUNDS or QUERY_TWA only): series i's bounds start at the last one at or before its first
 *               row in range / end at the last one at or before its last row, as a client trims local periods.
 *               Bounds that do not strictly increase answer TSDB_ERR_INVALID for every series, trimmed or not.
 *               Other flag bits are reserved. Duplicate series are answered each time.
 *               -> for each series in index order, exactly the frames the inner op sends for it, each with
 *                  u32 index after the status (TSDB_MULTI_PREFIX; frames up to TSDB_MAX_FRAME + 4); a series'
 *                  status is its own (INVALID for a bad per-series value or a malformed id; an unknown id: 0
 *                  and no rows); then
 *                  the END frame, last: index 0xffffffff, the request's status (0, INVALID, STOPPED,
 *                  TOO_MANY_BUCKETS past max_rows, NOMEM) and u32 answered (series sent). A bad header or
 *                  template gets the END frame alone, with INVALID.
 *   CANCEL      u32 id                          -> no reply
 *               a QUERY_MULTI with that id, running or queued on this connection, ends with END STOPPED after the
 *               series in flight; other ids are ignored. Clients send both only to a server whose HELLO says 10.
 *               tsdbd reads a connection in order and stops reading it while 4 MiB of requests or 16 QUERY_MULTIs
 *               wait on it: a CANCEL sent behind those is read only as they run.
 *   Version 11: 64-bit series ids (tsdb_sid). Every series id in a request or
 *   reply is a u64; the reserved u32 of DELETE_RANGE and SET_RETENTION and
 *   the u32 0 of the INSERT_VALUES header were taken by it (the header stays
 *   16 bytes, type and flags moved to offsets 4 and 5); QUERY_AGG and
 *   QUERY_GROUP were removed. Replies of queries and QUERY_MULTI's u32 index
 *   (an index into the request, not an id) did not change.
 *   Version 12: login and access control (docs/design-auth.md). HELLO's reply grows:
 *   HELLO       u32 version                    -> u32 version, u16 flags, u16 n, n x (u8 len, mechanism)
 *               flags: TSDB_HELLO_AUTH (login required); mechanisms today: "SCRAM-SHA-256". A server
 *               below 12 or a client below 12 is refused as below 11 was (TSDB_ERR_INVALID).
 *   AUTH_START  u8 len, mechanism, u16 len, client-first-message  -> u16 len, server-first-message
 *   AUTH_CONTINUE u16 len, client-final-message                   -> u16 len, server-final-message
 *               SCRAM-SHA-256 (RFC 5802, RFC 7677) with gs2 header "n,," and the user in n=; any failure
 *               (unknown user, wrong proof, anything malformed) is TSDB_ERR_AUTH with no body, and the
 *               connection closes. Before login a connection may send only HELLO, AUTH_START and
 *               AUTH_CONTINUE, each frame at most TSDB_PRELOGIN_MAX bytes (a longer one closes it at once);
 *               any other op is answered TSDB_ERR_AUTH and closes it; a CANCEL closes it. AUTH_* after
 *               login: TSDB_ERR_INVALID.
 *   WHOAMI                                     -> u16 len, user, u8 flags, u32 n, n x grant
 *   USER_CREATE u16 len, name, u8 flags, verifier   -> (nothing)
 *   USER_DROP   u16 len, name                  -> (nothing)
 *   USER_ALTER  u16 len, name, u8 flags        -> (nothing)    (flags: TSDB_USER_SUPERUSER)
 *   USER_PASSWORD u16 len, name, verifier      -> (nothing)
 *   GRANT, REVOKE u16 len, name, u8 kind, u8 rights, u16 len, selector  -> (nothing)
 *   USER_LIST                                  -> chunks: u8 last, u32 n, n x (u16 len, name, u8 flags,
 *               u32 g, g x grant)
 *               verifier: u32 iterations, u8 salt_len, salt, u8 stored_key[32], u8 server_key[32]
 *               grant: u8 kind (TSDB_SEL_*), u8 rights (TSDB_RIGHT_*), u16 len, selector
 *   A request the user holds no right for is TSDB_ERR_DENIED, also when its series does not exist (only a user
 *   with the right on all series sees NOTFOUND); QUERY_MULTI answers a denied series with its own status
 *   TSDB_ERR_DENIED and the others as before. A user dropped while connected is answered TSDB_ERR_AUTH and
 *   the connection closes.
 *   Version 13: the HA bodies (docs/ha.md 9 and 15.4, docs/design-ha-modes.md 2), defined once here and coded once in
 *   tsdb_wire.h. The floor stays 12: the new statuses only ever answer requests a version-12 client already sends, and
 *   a version-12 client treats any status it does not know as an error. A reply with one of these statuses carries the
 *   op's own reply shape for an error (nothing for most ops; for a streaming op the empty last chunk, QUERY_RAW
 *   u8 last, u32 n; QUERY_VALUES and QUERY_LTTB u8 last, u8 type, u8 flags, u8 0, u32 n; QUERY_MULTI's END frame:
 *   u32 index, u32 answered) and then the body:
 *   TSDB_ERR_UNAVAILABLE (-11)  u16 n, n x entry, [u64 resend_from]
 *               entry (TSDB_UNAVAIL_ENTRY bytes): u16 vol, u8 reason (TSDB_WHY_*), u8 flags, u32 epoch, i64 since_ms,
 *               u32 retry_after_ms, u64 outage_id. Definitely not applied: the client retries the same request after
 *               retry_after_ms (the largest of the entries) within its time budget. vol is TSDB_VOL_ANY (0xffff) when
 *               the server cannot say which volume (a request that names none, or a library-level refusal);
 *               epoch is 0 without HA; since_ms is Unix ms of the volume's last state change (0: unknown);
 *               outage_id counts the times the volume left AVAILABLE. resend_from is sent only for a frame that
 *               carried a seq (none does yet: no stream state in 13).
 *   TSDB_ERR_MOVED (-10)        u16 n, n x {u16 vol, u32 epoch, u8 flags, u32 node_id, u16 len, addr}, [u64 resend_from]
 *               flags TSDB_MOVED_HANDOFF: a clean release is under way. Definitely not applied; the client refreshes
 *               TOPOLOGY, or connects to addr, and sends the request again. addr is "host:port" (empty: no address
 *               known, the client asks TOPOLOGY).
 *   TSDB_ERR_PARTIAL (-12)      u16 nv, nv x {u16 vol, i16 status}, u32 nrows, u8 not_applied[(nrows + 7) / 8],
 *               then u16 n, n x entry (the UNAVAILABLE entries of the refused volumes). Bit i of not_applied is set
 *               when row i of the frame was not applied (status UNAVAILABLE or MOVED: send again; DROPPED: never).
 *   TSDB_ERR_DROPPED (-13)      u16 vol, i64 dropped_before. Final: not applied and never will be.
 *   TSDB_ERR_SUMMARIZED (-20)   (empty error body). Below the series' summary horizon; final, never resend.
 *   TOPOLOGY    [u64 since_gen]  ->  u64 gen, u32 nn, nn x {u32 node_id, u8 alive, u16 len, addr},
 *               u32 n, n x {u16 vol, u8 role (TSDB_ROLE_*), u8 health (TSDB_HEALTH_*), u32 epoch, u8 reason, u8 0,
 *               u16 domain, i64 since_ms, u32 owner (a node_id), u16 server, u16 len, addr, u16 plen, path}
 *               An empty request is since_gen 0. since_gen is reserved: version 13 answers in full whatever it is
 *               (the clients send none), so no client may rely on a short reply; a version that answers an
 *               unchanged gen shortly will say so by its number. gen changes whenever anything in the reply does
 *               (clients poll; there is no push). domain and server are 0xffff when unknown. addr is the owner's address for clients;
 *               empty means "the node you are connected to". path is the volume's directory, sent only to a superuser
 *               (a client needs ids, not paths). tsdbd without a cluster answers itself as node 1, every volume
 *               as OWNER (FOLLOWER under --follow), with the health of its storage domain. A cluster node answers
 *               from its metadata copy: every member (alive while up), and per volume one entry per replica with
 *               owner = that member and its address: the leader OWNER, an in-sync replica STANDBY, any other
 *               FOLLOWER; gen also changes with the copy.
 *   STATUS      -> u32 len, then len bytes of `key=value` lines (docs/ha.md 15.4); superuser only.
 *   Version 13 also moves the planned numbers of the other designs one up: QUERY_LATEST is protocol 14, the change
 *   feed 15, statistics 16 (their op numbers are unchanged: 39 to 47; TOPOLOGY is 48 and STATUS 49). Version 15 below
 *   moved statistics up (versions are given in landing order): the change feed is now planned as 16.

 *   Version 14: QUERY_LATEST (docs/design-latest.md 6.2), the newest value of each of many series. The floor stays 12:
 *   a client sends the op only to a server whose HELLO says 14 or more (an older one: TSDB_ERR_INVALID, nothing sent).
 *   QUERY_LATEST u8 flags, u8 0, u16 threads (0: the server's --request-threads; more is clamped), u32 n (1..1048576),
 *               i64 end, [i64 ends[n]], u64 ids[n]
 *               flags: TSDB_LATEST_WITH_NULLS 1 (the newest row, a null included), TSDB_LATEST_PER_END 2 (ends[] is
 *               present and `end` must be 0); other bits are reserved (TSDB_ERR_INVALID). `end`: only rows before it;
 *               TSDB_TS_MAX: no bound. The length is exactly that.
 *               -> frames, each: i32 status, u32 first, u32 m, u8 last, u8 0, u16 0, then m records of 24 bytes:
 *                  i32 status, u8 kind (0 value, 1 null, 2 none), u8 type, u16 0, i64 ts, u64 value (the series'
 *                  slot zero-extended: float32 bits in the low 4 bytes, bool 0/1, state code, float64 or int64 bits;
 *                  0 with NULL and NONE). Records are in index order, at most 65,536 per frame; the frame with
 *                  last = 1 ends the reply. Kind NULL appears only with WITH_NULLS. A record with status NOTFOUND or
 *                  DENIED has kind NONE, type 0, ts 0, value 0. The frame's own status is the request's: INVALID
 *                  for a bad header (one frame, m = 0, last = 1), STOPPED after a CANCEL, NOMEM, or one of the HA
 *                  statuses (these carry the empty frame shape above, then their body).
 *               A denied id (no `read` on its series, existing or not) answers DENIED in its own record; a missing id
 *               answers NOTFOUND for a user with `read` on all series. CANCEL names a QUERY_LATEST as it does a
 *               QUERY_MULTI: it ends after the chunk in flight with STOPPED.
 *
 *   Version 15: statistics (docs/design-stats.md 5.1), two ops. The floor stays 12: a client sends them only to a
 *   server whose HELLO says 15 or more (an older one: TSDB_ERR_INVALID, nothing sent). Every reply is a status, and a
 *   body only when the status is 0. Every integer is little-endian.
 *   STATS_SERIES (46)  u32 n (1..65536), u32 flags, u64 ids[n]      The length is exactly 8 + 8 n.
 *               flags: TSDB_STATS_RESIDENT 1 (fill resident_bytes: at most 1,024 ids). TSDB_STATS_EXACT_ROWS 2 is
 *               reserved and not built: TSDB_ERR_INVALID. Other bits are TSDB_ERR_INVALID.
 *               -> u32 done, u32 0, then `done` records of TSDB_STATS_SERIES_REC (176) bytes in request order:
 *                  i32 status (0, TSDB_ERR_DENIED, TSDB_ERR_NOTFOUND), u8 class, u8 type, u16 flags, u64 rows,
 *                  nulls, memtable_rows, logical_bytes, ts_bytes, value_bytes, index_bytes, tomb_bytes, parts,
 *                  partitions, granules, full_granules, i64 first_ts, last_ts, last_write_ms, u64 resident_bytes,
 *                  reads_est, reads_err, writes_est, writes_err, live_rows (0 for now). Every field after `flags`
 *                  is 0 when status is not 0. flags: TSDB_STATS_NO_RANGE 2, WRITE_FROM_MTIME 4, NO_BOUND 8 (the
 *                  reads_err and writes_err of a user without read on all series are 0).
 *               The reply stops early only at the server's work budget (about 10^8 index probes): the client sends
 *               ids[done..] again. A denied id (no `read` on its series, existing or not) is DENIED in its record.
 *               CANCEL names it as it does a QUERY_MULTI: STOPPED.
 *   STATS_TENANTS (47) u16 flags, u16 k (at most 256), u32 n, u32 cursor, u32 0, then n x {u16 len, prefix bytes}
 *               flags: TSDB_TSTATS_VOLUMES 1 (a row per volume after each tenant's summed row), HOT 2, CALLER 4.
 *               n = 0: every tenant the user may see; len 0 names "(none)". cursor: 0, or the previous reply's.
 *               -> u32 count (rows in this reply), u32 flags (TSDB_TSTATS_PARTIAL 1: a sweep or move is not done;
 *                  TSDB_TSTATS_INGEST_APPROX 2), u32 next_cursor (0xffffffff: done), u32 generation (of the
 *                  tenant list), u64 list_hash, u64 parts_counted, u64 parts_listed (both 0 unless superuser or
 *                  read on all), then `count` rows: i32 status (0, DENIED, NOTFOUND), u32 volume (0xffffffff: the
 *                  sum), u32 flags (PARTIAL 1), u16 len, u16 nhot, the prefix zero-padded to a multiple of 8, 18 x
 *                  u64 (series, series_created, active_series_cur, active_series_prev, rows, nulls, logical_bytes,
 *                  ts_bytes, value_bytes, index_bytes, granules, ingested_rows, ingested_bytes, merged_rows,
 *                  merge_removed_rows, retention_dropped_rows, resident_bytes, stale_s), with CALLER on the summed
 *                  row 20 x u64 (requests_query, _insert, _delete, _admin, _other, rows_decoded, rows_from_stats,
 *                  rows_from_memtable, bytes_read, result_rows, query_us, inserted_rows, inserted_bytes,
 *                  errors_invalid, _notfound, _io, _other, denied_requests, denied_series, failed_logins), with HOT
 *                  on the summed row nhot x {u8 kind (1 reads, 2 writes, 3 bytes per row), u8[7] 0, u64 id,
 *                  u64 estimate, u64 error}. A reply stops at 64 MB and gives the cursor to go on from.
 *               Rights: a superuser or a user with read on all sees every tenant (and "(none)"); `admin` on a
 *               prefix:Q sees each tenant whose prefix starts with Q; the rest see no row in a listing (status 0, count 0)
 *               and DENIED for a tenant they name. A tenant named but not in the list is NOTFOUND to whoever may see
 *               it, DENIED to anyone else. Whole-request statuses:
 *               INVALID (a bad request, or the server runs with --no-stats), STOPPED (after a CANCEL).
 *   SET_RETENTION_ALL (51) i64 limit_ms, u32 volume (0 or TSDB_VOL_ANY = all volumes), u32 0 -> (nothing)
 *               Requires TSDB_RIGHT_RETENTION on `all`. Sets persistent default retention for existing + future series.
 *   SET_RETENTION_MULTI (52) u32 count (1..TSDB_RETENTION_MULTI_MAX), u32 0, i64 limit_ms, count x u64 series_id -> (nothing)
 *               Requires TSDB_RIGHT_RETENTION on every listed series.
 *
 * Version 17 (opt-in per-series error-bounded lossy compression; TSDB_PROTOCOL_MIN stays 16):
 *   A lossy wire record (TSDB_LOSSY_WIRE_REC = 32 bytes):
 *     u8 mode (0=NONE, 1=STEP10, 2=STEP2, 3=MANTISSA, 4=BOUND, 5=DEADBAND, 6=SWINGDOOR), i8 exp, u16 0, u32 0,
 *     i64 from_ts, f64 band (0 unless BOUND/DEADBAND/SWINGDOOR), i64 max_gap_ms (0 unless DEADBAND/SWINGDOOR).
 *   LAST_STATS (19) on connections whose HELLO negotiated >= 17 replies TSDB_STATS_REPLY_V17 (128 bytes):
 *     the 88-byte v16 body followed by f64 max_abs_error, f64 max_rel_error, u32 lossy_flags (TSDB_LOSSY_F_*), u32 0,
 *     u64 rows_from_summary, u64 granules_from_summary.
 *     Connections on protocol 16 still receive TSDB_STATS_REPLY (88 bytes). QUERY_LATEST also populates LAST_STATS.
 *   INSERT_VALUES (14) and REPLACE_RANGE (26) accept flag TSDB_EXACT (8) on protocol >= 17 to bypass lossy rounding
 *     (TSDB_WRITE_EXACT). Requires TSDB_RIGHT_RETENTION in addition to the op's write rights on every series written.
 *   SERIES_LOSSY_SET (55)       u64 series_id, 32B lossy record -> i64 effective_from_ts. Requires TSDB_RIGHT_RETENTION.
 *   SERIES_LOSSY_SET_MULTI (56) u32 count (1..TSDB_LOSSY_MULTI_MAX), u8 mode, i8 exp, u16 0, i64 from_ts, f64 band,
 *                               i64 max_gap_ms, count x u64 series_id -> count x i64 effective_from_ts (or
 *                               TSDB_ERR_PARTIAL with protocol-13 partial bitmap where bits [done..count) are set).
 *                               Requires TSDB_RIGHT_RETENTION.
 *   SERIES_LOSSY_GET (57)       u64 series_id -> 32B active lossy record. Requires TSDB_RIGHT_READ.
 *   SERIES_LOSSY_HISTORY (58)   u64 series_id -> u32 count, u32 0, count x 32B lossy records. Requires TSDB_RIGHT_READ.
 *   SERIES_CREATE_LOSSY (59)    u8 type, u8 flags, u16 name_len, name, u16 path_len, path, u32 nhist (1..TSDB_LOSSY_HISTORY_MAX),
 *                               u32 0, nhist x 32B lossy records -> u64 series_id. Requires TSDB_RIGHT_CREATE | TSDB_RIGHT_RETENTION.
 *   SERIES_LOSSY_BOUND (60)     u64 series_id, i64 start, i64 end -> f64 max_abs_error, f64 max_rel_error, u32 flags, u32 0.
 *                               Requires TSDB_RIGHT_READ.
 *   LOSSY_RULE_ADD (61)         u32 volume (0=root, TSDB_VOL_ANY=all), u32 sel_kind, u32 flags, u16 pat_len, u16 0,
 *                               32B lossy record, pat[pat_len] -> u64 rule_id (0 when TSDB_VOL_ANY).
 *                               Requires TSDB_RIGHT_RETENTION on the selector (`all` for ALL rules).
 *   LOSSY_RULE_DROP (62)        u32 volume, u32 0, u64 rule_id -> (nothing).
 *                               Requires TSDB_RIGHT_RETENTION on the rule's selector.
 *   LOSSY_RULE_LIST (63)        u32 volume (0=root, TSDB_VOL_ANY=all), u32 0 -> u32 count, u32 0, count x rule wire record:
 *                               (u64 id, u32 volume, u32 flags, u32 sel_kind, u32 first_id, 32B lossy record,
 *                                u16 pat_len, u16 0, u32 0, pat[pat_len] zero-padded to 8 bytes).
 *                               Requires login; returns rules covered by caller's READ or RETENTION rights.
 *   Version 17 Phase D (age-based summary policy ops & TSDB_QOPT_APPROXIMATE wire flags; TSDB_PROTOCOL_MIN stays 16):
 *   QUERY_BUCKETS & QUERY_BOUNDS accept TSDB_QFIELDS_APPROX (2) in the optional `fields` byte alongside TSDB_SPREAD (1).
 *   QUERY_TWA accepts TSDB_TWA_F_APPROX (1) in reserved byte p[27].
 *   QUERY_MULTI accepts TSDB_MULTI_WIRE_APPROX (32) in header flags byte p[1] (for BUCKETS/BOUNDS/TWA).
 *   SERIES_SUMMARY_SET (64)     u64 sid, i64 summarize_after_ms, i64 interval_ms -> (nothing).
 *                               Requires TSDB_RIGHT_RETENTION on series; refused until upgrade finish (U1).
 *   SERIES_SUMMARY_GET (65)     u64 sid -> i64 summarize_after_ms, i64 interval_ms.
 *                               Requires TSDB_RIGHT_READ on series.
 *   SUMMARY_RULE_ADD (66)       u32 vol, u32 sel_kind, u32 flags, u32 pat_len, i64 summarize_after_ms, i64 interval_ms,
 *                               u8 pat[pat_len] -> u32 count, count x {u32 vol, u64 rule_id}.
 *                               Requires TSDB_RIGHT_RETENTION on `all`; refused until upgrade finish (U1).
 *   SUMMARY_RULE_DROP (67)      u32 vol, u64 rule_id -> (nothing).
 *                               Requires TSDB_RIGHT_RETENTION on `all`; refused until upgrade finish (U1).
 *   SUMMARY_RULE_LIST (68)      u32 vol -> u32 count, count x {u64 id, u32 vol, u32 sel_kind, u32 flags, u32 pat_len,
 *                               i64 summarize_after_ms, i64 interval_ms, u8 pat[pat_len]}.
 *                               Requires TSDB_RIGHT_READ on `all`.
 *
 * Version 18: value filters, first and last per bucket, resampling (tsdb_value_filter, tsdb_first_last_bucket and
 *   tsdb_query_resample in tsdb.h have the rules). TSDB_PROTOCOL_MIN stays 16: a client sends the forms below only to a
 *   server whose HELLO says 18 or more; an older server, or a connection that said less than 18, gets TSDB_ERR_INVALID.
 *   A filter record (TSDB_FILTER_WIRE_REC = 17 bytes): u8 kind (1: f64 min, f64 max; 2: i64 min, i64 max), both ends
 *     inclusive. Kind 0 is not sent: a request without a filter has no record.
 *   QUERY_RAW, QUERY_VALUES     the record after the optional u8 order, u64 limit (so 50 bytes in all).
 *   QUERY_LTTB                  the record after the optional u8 order, u64 limit (58 bytes in all).
 *   QUERY_BUCKETS & QUERY_BOUNDS two more bits of the optional `fields` byte: TSDB_QFIELDS_FIRST_LAST (4), each bucket of
 *                               the reply carries i64 first_ts, i64 last_ts, f64 first, f64 last, i64 ifirst, i64 ilast
 *                               after its 64 bytes (TSDB_FIRST_LAST_ROW bytes per bucket; not together with TSDB_SPREAD);
 *                               TSDB_QFIELDS_FILTER (8), a filter record follows the fields byte.
 *   QUERY_RESAMPLE (69)         u64 series, i64 start, i64 end, i64 step_ms, u8 method (tsdb_resample_method), u8 order,
 *                               u8 flags (TSDB_RESAMPLE_F_APPROX), u8 0, i64 max_gap_ms, u64 limit
 *                               -> chunks as QUERY_VALUES: a row for every time of the grid, nulls included. Their type is
 *                               the series' for PREVIOUS and NEAREST and float64 for the other methods.
 *                               Requires TSDB_RIGHT_READ on the series.
 *   QUERY_MULTI                 takes the forms above in its template, and op QUERY_RESAMPLE (TSDB_MULTI_PER_INTERVAL:
 *                               the steps; TSDB_MULTI_WIRE_APPROX as for QUERY_TWA).
 *   FEED_SUBSCRIBE (40)         the change feed (tsdb_feed_open in tsdb.h has the rules): u32 flags (TSDB_FEED_FROM_OLDEST=1,
 *                               TSDB_FEED_REPLICA_OK=2 in protocol 19),
 *                               u32 nvolumes (0: every volume), u32 nids, u32 nselectors, u32 ncursors, u32 0, then
 *                               ncursors x {u64 feed_id, u64 event, u32 check, u32 volume}, nids x u64 series,
 *                               nvolumes x u32 volume, nselectors x {u8 kind (TSDB_FEED_SEL_*), u8 0, u16 len, bytes}
 *                               -> frames until the stream ends. A frame with status 0 is one event; the first other
 *                               status is the last frame: TSDB_ERR_STOPPED after CANCEL, TSDB_ERR_AUTH when the user was
 *                               dropped, TSDB_ERR_UNAVAILABLE when the server stops, TSDB_ERR_NOMEM when it carries
 *                               --feed-streams streams already, or the last volume's END status.
 *                               An event: TSDB_FEED_WIRE_EVENT = 56 bytes: u8 kind, u8 origin, u8 value_type, u8 series_flags
 *                               (of its series, as SERIES_FLAGS has them; 0 without one), u32 volume,
 *                               u32 check, i32 status (END), u64 feed_id, u64 event, u64 group_last, i64 commit_ms,
 *                               u64 series; then by kind:
 *                                 ROWS       a chunk as QUERY_VALUES sends: u8 1, u8 type, u8 flags (TSDB_VALID), u8 0, u32 n,
 *                                            n x i64 ts, n values of the type's width, the bitmap when TSDB_VALID
 *                                 DELETE     i64 start, i64 end
 *                                 RETENTION  i64 limit_ms (series 0: the volume's default)
 *                                 DROP       i64 end
 *                                 END        nothing
 *                                 SERIES (6) the series' name (to the end of the frame), its type in value_type. Sent before
 *                                            an event of a series the stream has not named, and again whenever the server likes
 *                                 POS (8)    nothing: every event of `volume` up to `event` that the selection takes was
 *                                            sent. First of all, then once a second while it moves and every 5 s when all is quiet
 *                               One request on a connection: what is sent behind it waits until the stream ends.
 *                               TSDB_RIGHT_READ on every id asked for (else the request is TSDB_ERR_DENIED), and events of
 *                               series the user may not read are left out. Rights are looked at again as they change.
 *   FEED_INFO (41)              (nothing) -> u32 n, u32 0, n x TSDB_FEED_INFO_REC = 72 bytes: u32 volume, u32 on, u64 feed_id,
 *                               u64 floor_event, u64 last_event, u32 retention_s, u32 min_free_pct, u64 max_bytes,
 *                               u64 retained_segments, u64 retained_bytes, u64 0. Any user who logged in.
 *
 * Version 19: durable change-feed slots (F4) and TOPOLOGY per-volume redundancy margins (R8-2). TSDB_PROTOCOL_MIN
 *   stays 16 during pre-1.0 development: a client sends the forms below only to a server whose HELLO says 19 or more.
 *   TOPOLOGY (48)               on connections whose HELLO negotiated >= 19, each volume entry carries a 6-byte margin
 *                               trailer (TSDB_TOPO_MARGIN_TRAILER) immediately after `path`:
 *                                 i16 young_margin (ISR size - 1; 0 when TSDB_TOPO_YOUNG_NA),
 *                                 i16 settled_margin (present stripe positions - k; 0 when settled_tier == NONE),
 *                                 u8 settled_tier (TSDB_TOPO_TIER_NONE=0, OK=1, UNAVAILABLE=2, CORRUPT=3, LOST=4),
 *                                 u8 margin_flags (TSDB_TOPO_YOUNG_NA=1: shared or standalone volume).
 *                               Connections on protocol < 19 receive the exact v13..v18 layout without the trailer.
 *   FEED_SUBSCRIBE (40)         offset 20 of the 24-byte header (u32 0 in v18) becomes u16 slot_len, u16 0 on proto >= 19;
 *                               when slot_len > 0 (<= 128), `slot_len` UTF-8 bytes of slot name follow the selectors.
 *                               In TSDB_FEED_WIRE_EVENT byte 1 (origin), bits 0..3 hold origin and bits 4..7 hold
 *                               ev->reserved flags (TSDB_FEED_END_SLOT_INVALID=1, MISSING=2, EV_SLOT_RESYNCING=4).
 *   FEED_ADVANCE (42)           u32 flags (0 or TSDB_FEED_SLOT_RESYNCED=1), u16 name_len, u16 0, u32 ncursors, u32 0,
 *                               name[name_len] zero-padded to 8 bytes, ncursors x TSDB_FEED_WIRE_CURSOR -> (nothing).
 *   FEED_SLOT_CREATE (43)       u32 flags (TSDB_FEED_SLOT_RESET=1, ALL_VOLUMES=2, FROM_OLDEST=4), u16 name_len, u16 owner_len, u32 nvolumes, u32 0,
 *                               i64 max_age_s, u64 max_bytes, name[name_len], owner[owner_len] zero-padded to 8 bytes,
 *                               nvolumes x u32 volume -> u32 ncursors, u32 0, ncursors x TSDB_FEED_WIRE_CURSOR.
 *   FEED_SLOT_DROP (44)         u16 name_len, u16 0, name[name_len] -> (nothing).
 *   FEED_SLOT_LIST (45)         (nothing) -> u32 nslots, u32 0, nslots x {u64 slot_id, u32 state, u32 flags,
 *                               u32 inv_reason, u32 nvols, i64 max_age_s, u64 max_bytes, u16 name_len, u16 owner_len,
 *                               u32 0, name[name_len], owner[owner_len] zero-padded to 8 bytes, nvols x {u32 volume,
 *                               u32 state, u32 inv_reason, u32 check, u64 feed_id, u64 event, u64 lag_events,
 *                               u64 lag_ms, u64 held_bytes}}.
 */
#ifndef TSDB_PROTOCOL_H
#define TSDB_PROTOCOL_H

#include <stdint.h>

#define TSDB_PROTOCOL_VERSION 19
#define TSDB_PROTOCOL_MIN 16 /* v0.12.0 breaking protocol (SERIES_CREATE flags, TSDB_COUNTER, TSDB_IDEMP); v17 adds lossy */
#define TSDB_DEFAULT_PORT 7070
#define TSDB_MAX_FRAME (256u << 20)
#define TSDB_FRAME_HEADER 9 /* length + id + op */
#define TSDB_MANY_SERIES UINT64_MAX /* the series field of a request with a series per row; never an id */

/* Every request op: X(NAME, number, metric name). The server's rights table (server/auth.c), its metrics names and
 * the test of every op across tenants (tests/test_auth_ops.c) are generated from this one list, so an op added
 * here without a rights entry is refused (TSDB_ERR_DENIED) and the test names it.
 * 6 (QUERY_AGG) and 11 (QUERY_GROUP) were removed in version 11. */
#define TSDB_OPS(X)                                        \
    X(HELLO, 1, hello)                                     \
    X(SERIES, 2, series)                                   \
    X(SERIES_NAME, 3, series_name)                         \
    X(INSERT, 4, insert)                                   \
    X(QUERY_RAW, 5, query_raw)                             \
    X(COMMIT, 7, commit)                                   \
    X(FLUSH, 8, flush)                                     \
    X(OPTIMIZE, 9, optimize)                               \
    X(STATS, 10, stats)                                    \
    X(SERIES_CREATE, 12, series_create)                    \
    X(SERIES_TYPE, 13, series_type)                        \
    X(INSERT_VALUES, 14, insert_values)                    \
    X(QUERY_VALUES, 15, query_values)                      \
    X(STATE, 16, state)                                    \
    X(STATE_NAME, 17, state_name)                          \
    X(QUERY_BUCKETS, 18, query_buckets)                    \
    X(LAST_STATS, 19, last_stats)                          \
    X(QUERY_BOUNDS, 20, query_bounds)                      \
    X(QUERY_LTTB, 21, query_lttb)                          \
    X(QUERY_TWA, 22, query_twa)                            \
    X(QUERY_MULTI, 23, query_multi)                        \
    X(CANCEL, 24, cancel)                                  \
    X(DELETE_RANGE, 25, delete_range)                      \
    X(REPLACE_RANGE, 26, replace_range)                    \
    X(SET_RETENTION, 27, set_retention)                    \
    X(GET_RETENTION, 28, get_retention)                    \
    X(AUTH_START, 29, auth_start)                          \
    X(AUTH_CONTINUE, 30, auth_continue)                    \
    X(WHOAMI, 31, whoami)                                  \
    X(USER_CREATE, 32, user_create)                        \
    X(USER_DROP, 33, user_drop)                            \
    X(USER_ALTER, 34, user_alter)                          \
    X(USER_PASSWORD, 35, user_password)                    \
    X(GRANT, 36, grant)                                    \
    X(REVOKE, 37, revoke)                                  \
    X(USER_LIST, 38, user_list)                            \
    X(QUERY_LATEST, 39, query_latest)                      \
    X(FEED_SUBSCRIBE, 40, feed_subscribe)                  \
    X(FEED_INFO, 41, feed_info)                            \
    X(FEED_ADVANCE, 42, feed_advance)                      \
    X(FEED_SLOT_CREATE, 43, feed_slot_create)              \
    X(FEED_SLOT_DROP, 44, feed_slot_drop)                  \
    X(FEED_SLOT_LIST, 45, feed_slot_list)                  \
    X(STATS_SERIES, 46, stats_series)                      \
    X(STATS_TENANTS, 47, stats_tenants)                    \
    X(TOPOLOGY, 48, topology)                              \
    X(STATUS, 49, status)                                  \
    X(RDMA_UPGRADE, 50, rdma_upgrade)                      \
    X(SET_RETENTION_ALL, 51, set_retention_all)            \
    X(SET_RETENTION_MULTI, 52, set_retention_multi)        \
    X(SERIES_FLAGS, 53, series_flags)                      \
    X(SERIES_LIST, 54, series_list)                        \
    X(SERIES_LOSSY_SET, 55, series_lossy_set)              \
    X(SERIES_LOSSY_SET_MULTI, 56, series_lossy_set_multi)  \
    X(SERIES_LOSSY_GET, 57, series_lossy_get)              \
    X(SERIES_LOSSY_HISTORY, 58, series_lossy_history)      \
    X(SERIES_CREATE_LOSSY, 59, series_create_lossy)        \
    X(SERIES_LOSSY_BOUND, 60, series_lossy_bound)          \
    X(LOSSY_RULE_ADD, 61, lossy_rule_add)                  \
    X(LOSSY_RULE_DROP, 62, lossy_rule_drop)                \
    X(LOSSY_RULE_LIST, 63, lossy_rule_list)                \
    X(SERIES_SUMMARY_SET, 64, series_summary_set)          \
    X(SERIES_SUMMARY_GET, 65, series_summary_get)          \
    X(SUMMARY_RULE_ADD, 66, summary_rule_add)              \
    X(SUMMARY_RULE_DROP, 67, summary_rule_drop)            \
    X(SUMMARY_RULE_LIST, 68, summary_rule_list)            \
    X(QUERY_RESAMPLE, 69, query_resample)

#define TSDB_OP_ENUM_(name, num, metric) TSDB_OP_##name = num,
enum { TSDB_OP_REPLY = 0, TSDB_OPS(TSDB_OP_ENUM_) };
#undef TSDB_OP_ENUM_

/* Version 12: login and access control */
#define TSDB_HELLO_AUTH 1          /* HELLO reply flags: login is required */
#define TSDB_HELLO_RDMA 2          /* HELLO reply flags: server accepts TSDB_OP_RDMA_UPGRADE */
#define TSDB_RDMA_EP_LEN 40        /* encoded RC QP endpoint (matches server/plrdma.h PLR_EP_LEN) */
#define TSDB_RDMA_TOKEN_LEN 16     /* server-generated random token echoed on the QP to prove identity */
#define TSDB_RDMA_PROBE_LEN 24     /* u32 magic ("TRDM") + u32 kind (0=HELLO, 1=READY) + u8 token[16] */
#define TSDB_RDMA_PROBE_MAGIC 0x4d445254u /* "TRDM" */
#define TSDB_PRELOGIN_MAX 4096     /* the largest frame (with its length field) before login */
#define TSDB_SCRAM_SHA256 "SCRAM-SHA-256"
#define TSDB_SCRAM_SHA256_PLUS "SCRAM-SHA-256-PLUS"
#define TSDB_USER_SUPERUSER 1      /* user flags */
enum { TSDB_SEL_ALL = 0, TSDB_SEL_PREFIX = 1, TSDB_SEL_NAME = 2, TSDB_SEL_GLOB = 3 };
enum {
    TSDB_RIGHT_READ = 1,
    TSDB_RIGHT_INSERT = 2,
    TSDB_RIGHT_DELETE = 4,
    TSDB_RIGHT_ADMIN = 8,
    TSDB_RIGHT_RETENTION = 16,
    TSDB_RIGHT_CREATE = 32
};
#define TSDB_RETENTION_MULTI_MAX 65536u

/* Version 13: the HA bodies. Reasons a volume is not available (ha.md 15.2; 0: none given). Never renumbered:
 * clients log them and metrics label by them. */
enum {
    TSDB_WHY_NONE = 0, TSDB_WHY_NFS_DOWN = 1, TSDB_WHY_NOT_MOUNTED = 2, TSDB_WHY_STUCK = 3, TSDB_WHY_FULL = 4,
    TSDB_WHY_BUSY = 5, TSDB_WHY_ROOT_DOWN = 6, TSDB_WHY_LOCKED = 7, TSDB_WHY_RECOVERING = 8, TSDB_WHY_DIVERGED = 9,
    TSDB_WHY_MAINTENANCE = 10, TSDB_WHY_SUSPECT = 11, TSDB_WHY_PROMOTING = 12, TSDB_WHY_FENCED = 13,
    TSDB_WHY_MISMATCH = 14, TSDB_WHY_NO_OWNER = 15, TSDB_WHY_UNREACHABLE = 16, TSDB_WHY_RELOADING = 17,
    /* settled data of a cluster volume whose holders were declared destroyed (design-cluster-data.md E15): it will
     * not come back, so the clients do not retry it (an older client retries it as any UNAVAILABLE until its budget
     * runs out: the reason needs no protocol number) */
    TSDB_WHY_LOST = 18,
    /* per-partition part-count cap reached (PARTS_TO_THROW_INSERT): merges must reduce the partition before inserts
     * resume; definitely not applied, retried like any UNAVAILABLE until it clears */
    TSDB_WHY_TOO_MANY_PARTS = 19,
    TSDB_WHY_LAST = 19
};
enum { TSDB_HEALTH_AVAILABLE = 0, TSDB_HEALTH_DEGRADED = 1, TSDB_HEALTH_UNAVAILABLE = 2 };
enum { TSDB_ROLE_NONE = 0, TSDB_ROLE_OWNER = 1, TSDB_ROLE_STANDBY = 2, TSDB_ROLE_FOLLOWER = 3 };
#define TSDB_MOVED_HANDOFF 1        /* MOVED entry flags */
#define TSDB_VOL_ANY 0xffffu        /* the vol of an entry that names no one volume */
#define TSDB_UNAVAIL_ENTRY 28       /* bytes of one UNAVAILABLE entry */
#define TSDB_UNAVAIL_MAX 1024u      /* entries in one body: a decoder refuses more (a body is never that large) */
#define TSDB_RETRY_MIN_MS 1         /* retry_after_ms is clamped by the client to [1 ms, TSDB_RETRY_MAX_MS] */
#define TSDB_RETRY_MAX_MS 60000u
#define TSDB_BUDGET_MS 30000        /* the default time budget of a client retrying UNAVAILABLE and MOVED */
#define TSDB_TOPOLOGY_MAX_NODES 4096u
#define TSDB_TOPOLOGY_MAX_VOLS 65535u
#define TSDB_TOPO_MARGIN_TRAILER 6u /* v19: i16 young_margin, i16 settled_margin, u8 settled_tier, u8 margin_flags */
#define TSDB_TOPO_YOUNG_NA 1u       /* v19 margin_flags: young_margin does not apply (shared or standalone volume) */
enum {
    TSDB_TOPO_TIER_NONE = 0,
    TSDB_TOPO_TIER_OK = 1,
    TSDB_TOPO_TIER_UNAVAILABLE = 2,
    TSDB_TOPO_TIER_CORRUPT = 3,
    TSDB_TOPO_TIER_LOST = 4
};
#define TSDB_ADDR_MAX 255u          /* the longest address in a body */

#define TSDB_BUCKET_ROW 64 /* bytes per bucket in a QUERY_BUCKETS reply */
#define TSDB_SPREAD 1       /* QUERY_BUCKETS/QUERY_BOUNDS fields: the spread follows each bucket (version 8) */
#define TSDB_QFIELDS_APPROX 2u /* QUERY_BUCKETS/QUERY_BOUNDS fields: TSDB_QOPT_APPROXIMATE (version 17) */
#define TSDB_QFIELDS_FIRST_LAST 4u /* first and last follow each bucket (version 18; not with TSDB_SPREAD) */
#define TSDB_QFIELDS_FILTER 8u /* a filter record follows the fields byte (version 18) */
#define TSDB_SPREAD_ROW 104 /* bytes per bucket in a reply with TSDB_SPREAD */
#define TSDB_FIRST_LAST_ROW 112 /* bytes per bucket in a reply with TSDB_QFIELDS_FIRST_LAST */
#define TSDB_FILTER_WIRE_REC 17 /* u8 kind, then min and max as f64 or i64 (version 18) */
#define TSDB_FEED_WIRE_HEADER 24 /* bytes of a FEED_SUBSCRIBE request before its lists */
#define TSDB_FEED_WIRE_CURSOR 24
#define TSDB_FEED_WIRE_EVENT 56  /* bytes of an event before what its kind adds */
#define TSDB_FEED_INFO_REC 72
#define TSDB_FEED_ADVANCE_HEADER 16     /* v19: u32 flags, u16 name_len, u16 0, u32 ncursors, u32 0 */
#define TSDB_FEED_SLOT_CREATE_HEADER 32 /* v19: u32 flags, u16 name_len, u16 owner_len, u32 nvols, u32 0, i64 age, u64 bytes */
#define TSDB_FEED_SLOT_DROP_HEADER 4    /* v19: u16 name_len, u16 0 */
#define TSDB_FEED_SLOT_LIST_HDR 48      /* v19: fixed header per slot in FEED_SLOT_LIST reply */
#define TSDB_FEED_SLOT_VOL_REC 56       /* v19: per-volume record in FEED_SLOT_LIST reply */
#define TSDB_FEED_WIRE_SERIES 6  /* event kinds of the wire beside tsdb_feed_event's */
#define TSDB_FEED_WIRE_POS 8
#define TSDB_FEED_MAX_IDS (1u << 20)
#define TSDB_FEED_MAX_SELECTORS 1024
#define TSDB_FEED_MAX_PATTERN 1024
#define TSDB_RESAMPLE_LEN 52 /* bytes of a QUERY_RESAMPLE request */
#define TSDB_RESAMPLE_F_APPROX 1u /* QUERY_RESAMPLE p[34]: TSDB_QOPT_APPROXIMATE */

#define TSDB_TWA_HEADER 60 /* bytes of a QUERY_TWA request before the bounds */
#define TSDB_TWA_F_APPROX 1u /* QUERY_TWA p[27]: TSDB_QOPT_APPROXIMATE (version 17) */
#define TSDB_TWA_ROW 40    /* bytes per bucket in a QUERY_TWA reply */
#define TSDB_VALUES_HEADER 16
#define TSDB_REPLACE_HEADER 32 /* REPLACE_RANGE: the INSERT_VALUES header, then start and end */
#define TSDB_IDEMP_HEADER 16   /* v16: u64 seq, u32 attempt, u32 0 (after VALUES/REPLACE header when TSDB_IDEMP set) */
#define TSDB_SESSION_LEN 16    /* v16: client session id carried in HELLO */
#define TSDB_SERIES_LIST_MAX 65536u /* v16: max entries per SERIES_LIST reply */
#define TSDB_STATS_REPLY 88     /* bytes in a protocol-16 LAST_STATS reply after the status */
#define TSDB_STATS_REPLY_V17 128 /* bytes in a protocol-17 LAST_STATS reply (+40B lossy bounds & summary counters) */
#define TSDB_LOSSY_WIRE_REC 32  /* u8 mode, i8 exp, u16 0, u32 0, i64 from_ts, f64 band, i64 max_gap_ms */
#define TSDB_LOSSY_RULE_WIRE_HDR 64 /* u64 id, u32 vol, u32 flags, u32 sel_kind, u32 first_id, 32B lossy, u16 pat_len, u16 0, u32 0 */
#define TSDB_LOSSY_RULE_EXISTING_WIRE 1u
#define TSDB_LOSSY_RULE_PAT_MAX_WIRE 1024u
#define TSDB_SUMMARY_RULE_ADD_HDR 32 /* u32 vol, u32 sel_kind, u32 flags, u32 pat_len, i64 after, i64 iv */
#define TSDB_SUMMARY_RULE_WIRE_HDR 40 /* u64 id, u32 vol, u32 sel_kind, u32 flags, u32 pat_len, i64 after, i64 iv */
#define TSDB_SUMMARY_RULE_REPLY_ENT 12 /* u32 vol, u64 rule_id */
#define TSDB_VALID 1  /* flags: a validity bitmap follows the values */
#define TSDB_PACKED 2 /* flags: the arrays are packed and zstd compressed (version 3) */
#define TSDB_IDEMP 4  /* flags: TSDB_IDEMP_HEADER (seq, attempt, 0) precedes payload (version 16) */
#define TSDB_EXACT 8  /* flags: bypass lossy rounding on write (TSDB_WRITE_EXACT, version 17) */

#define TSDB_LATEST_HEADER 16            /* QUERY_LATEST bytes before the arrays (version 14) */
#define TSDB_LATEST_MAX_IDS 1048576u     /* ids in one QUERY_LATEST (1 << 20) */
#define TSDB_LATEST_FRAME_IDS 65536u     /* records in one reply frame, at most */
#define TSDB_LATEST_PREFIX 12            /* a reply frame after its status: u32 first, u32 m, u8 last, 3 zero bytes */
#define TSDB_LATEST_REC 24               /* bytes of one reply record */
#define TSDB_LATEST_WITH_NULLS 1         /* QUERY_LATEST flags */
#define TSDB_LATEST_PER_END 2

/* Version 15: statistics */
#define TSDB_STATS_SERIES_MAX_IDS 65536u /* ids in one STATS_SERIES */
#define TSDB_STATS_SERIES_RESIDENT_MAX 1024u
#define TSDB_STATS_SERIES_REC 176 /* bytes of one STATS_SERIES record */
#define TSDB_STATS_RESIDENT 1     /* STATS_SERIES flags */
#define TSDB_STATS_EXACT_ROWS 2   /* reserved */
#define TSDB_STATS_NO_RANGE 2     /* a record's flags */
#define TSDB_STATS_WRITE_FROM_MTIME 4
#define TSDB_STATS_NO_BOUND 8
#define TSDB_TSTATS_VOLUMES 1     /* STATS_TENANTS flags */
#define TSDB_TSTATS_HOT 2
#define TSDB_TSTATS_CALLER 4
#define TSDB_TSTATS_PARTIAL 1     /* reply and row flags */
#define TSDB_TSTATS_INGEST_APPROX 2
#define TSDB_TSTATS_HEADER 40     /* bytes of a STATS_TENANTS reply before its rows */
#define TSDB_TSTATS_ROW_HEAD 16
#define TSDB_TSTATS_DATA_FIELDS 18
#define TSDB_TSTATS_CALLER_FIELDS 20
#define TSDB_TSTATS_HOT_REC 32
#define TSDB_TSTATS_MAX_K 256u
#define TSDB_TSTATS_MAX_REPLY ((size_t)64 << 20)
#define TSDB_TSTATS_VOLUME_SUM 0xffffffffu /* a row's volume: the sum over the volumes */
#define TSDB_TSTATS_DONE 0xffffffffu       /* next_cursor: no more */

#define TSDB_MULTI_HEADER 24            /* QUERY_MULTI bytes before the per-series arrays (version 10) */
#define TSDB_MULTI_MAX_SERIES 65536u     /* series in one QUERY_MULTI */
#define TSDB_MULTI_PREFIX 4              /* a QUERY_MULTI reply frame: u32 index after the status */
#define TSDB_MULTI_END 0xffffffffu       /* the index of the END frame */
#define TSDB_MULTI_PER_START 1           /* QUERY_MULTI flags */
#define TSDB_MULTI_PER_END 2
#define TSDB_MULTI_PER_INTERVAL 4
#define TSDB_MULTI_WIRE_TRIM_LO 8
#define TSDB_MULTI_WIRE_TRIM_HI 16
#define TSDB_MULTI_WIRE_APPROX 32 /* TSDB_QOPT_APPROXIMATE (version 17, BUCKETS/BOUNDS/TWA) */

/* bytes per value on the wire: bool is 1, float64/int64/counter are 8, float32/state are 4 */
static inline unsigned tsdb_wire_width(unsigned type)
{
    return type == 3 ? 1 : (type == 1 || type == 2 || type == 5) ? 8 : 4;
}

#endif

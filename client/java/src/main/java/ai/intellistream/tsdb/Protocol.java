// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/** Constants of the wire protocol; the authoritative description is {@code include/tsdb_protocol.h}. */
final class Protocol {
    /* HELLO answers the lower of both versions; 17 adds opt-in lossy compression ops (55..60),
     * TSDB_EXACT and 128-byte LAST_STATS (P7); 18 a filter on the value, first and last per bucket, QUERY_RESAMPLE;
     * 19 durable change-feed slots (ops 42..45, FEED_SUBSCRIBE slot_len) and TOPOLOGY per-volume redundancy margins. */
    static final int VERSION = 19;
    static final int MIN_VERSION = 19;     /* the oldest server the client connects to (1.0.0 protocol floor) */
    static final int DEFAULT_PORT = 7070;
    static final int MAX_FRAME = 256 << 20;
    static final int HEADER = 9;           /* u32 length, u32 id, u8 op */
    static final int REPLY_HEADER = 13;    /* header + i32 status */
    static final long MANY_SERIES = -1L;   /* u64 0xffffffffffffffff: the series field of a request with a series per row */
    static final int BUCKET_ROW = 64;      /* + f64 min, f64 max, i64 isum, i64 imin, i64 imax instead */
    static final int VALUES_HEADER = 16;   /* INSERT_VALUES: u32 n, u8 type, u8 flags, u16 0, u64 series */
    static final int REPLACE_HEADER = 32;  /* REPLACE_RANGE: VALUES_HEADER, then i64 start, i64 end (v7) */
    static final int SPREAD = 1;           /* QUERY_BUCKETS/QUERY_BOUNDS fields: the spread follows each bucket (v8) */
    static final int QFIELDS_APPROX = 2;   /* QUERY_BUCKETS/QUERY_BOUNDS fields: TSDB_QOPT_APPROXIMATE (v17) */
    static final int QFIELDS_FIRST_LAST = 4; /* the first and last value follow each bucket (v18), not with SPREAD */
    static final int QFIELDS_FILTER = 8;   /* a filter record follows the fields byte (v18) */
    static final int FILTER_REC = 17;      /* u8 kind (1: f64 min, max; 2: i64 min, max), the two ends (v18) */
    static final int FIRST_LAST_ROW = 112; /* BUCKET_ROW + i64 first_ts, last_ts, f64 first, last, i64 ifirst, ilast */
    static final int RESAMPLE_LEN = 52;    /* QUERY_RESAMPLE (v18), answered in QUERY_VALUES chunks */
    static final int SPREAD_ROW = 104;     /* BUCKET_ROW + f64 range, var_pop, var_samp, stddev_pop, stddev_samp */
    static final int TWA_HEADER = 60;      /* QUERY_TWA before the bounds (v6) */
    static final int TWA_F_APPROX = 1;     /* QUERY_TWA p[27]: TSDB_QOPT_APPROXIMATE (v17) */
    static final int TWA_ROW = 40;         /* i64 start, f64 twa, f64 area, i64 covered_ms, u64 count */
    static final int STATS_REPLY = 88;     /* LAST_STATS v16: f64 elapsed_s, 10 x u64 */
    static final int STATS_REPLY_V17 = 128;/* LAST_STATS v17: v16 + f64 max_abs, f64 max_rel, u32 lossy_flags, u32 0, u64 rows_from_summary, u64 granules_from_summary */
    static final int VALID = 1;            /* flags: a validity bitmap follows the values */
    static final int PACKED = 2;           /* flags: u32 raw_len and a zstd frame of the packed arrays (v3) */
    static final int IDEMP = 4;            /* flags: TSDB_IDEMP_HEADER follows the op header (v16) */
    static final int EXACT = 8;            /* flags: bypass lossy rounding on write (TSDB_EXACT, v17) */
    static final int IDEMP_HEADER = 16;    /* u64 seq, u32 attempt, u32 0 (v16) */
    static final int SERIES_UNIQUE_TS = 1; /* SERIES_CREATE flag: enforce unique timestamps (last-write-wins) */
    static final int SERIES_LIST_MAX = 65536;
    /* QUERY_MULTI (v10): u8 op, u8 flags, u16 threads, u32 n, u64 max_rows, u32 tlen, u32 0, then the arrays */
    static final int MULTI_HEADER = 24;
    static final int MULTI_MAX_SERIES = 65536;
    static final int MULTI_END = 0xffffffff;  /* the index of the reply's last frame: u32 series answered */
    static final int MULTI_PER_START = 1;
    static final int MULTI_PER_END = 2;
    static final int MULTI_PER_INTERVAL = 4;
    static final int MULTI_TRIM_LO = 8;
    static final int MULTI_TRIM_HI = 16;
    static final int MULTI_APPROX = 32;    /* TSDB_QOPT_APPROXIMATE (v17, BUCKETS/BOUNDS/TWA) */

    /* QUERY_LATEST (v14): u8 flags, u8 0, u16 threads, u32 n, i64 end, [i64 ends[n]], u64 ids[n]; the reply is frames of
     * i32 status, u32 first, u32 m, u8 last, 3 zero bytes, then m records of 24 bytes */
    static final int LATEST_HEADER = 16;
    static final int LATEST_MAX_IDS = 1 << 20;
    static final int LATEST_FRAME_IDS = 65536;
    static final int LATEST_PREFIX = 12;
    static final int LATEST_REC = 24;
    static final int LATEST_WITH_NULLS = 1;
    static final int LATEST_PER_END = 2;

    static final byte OP_REPLY = 0;
    static final byte OP_HELLO = 1;
    static final byte OP_SERIES = 2;
    static final byte OP_SERIES_NAME = 3;
    static final byte OP_INSERT = 4;
    static final byte OP_QUERY_RAW = 5;
    static final byte OP_COMMIT = 7;
    static final byte OP_FLUSH = 8;
    static final byte OP_OPTIMIZE = 9;
    static final byte OP_STATS = 10;
    static final byte OP_SERIES_CREATE = 12;
    static final byte OP_SERIES_TYPE = 13;
    static final byte OP_INSERT_VALUES = 14;
    static final byte OP_QUERY_VALUES = 15;
    static final byte OP_STATE = 16;
    static final byte OP_STATE_NAME = 17;
    static final byte OP_QUERY_BUCKETS = 18;
    static final byte OP_LAST_STATS = 19;
    static final byte OP_QUERY_BOUNDS = 20;
    static final byte OP_QUERY_LTTB = 21;     /* version 5; order and limit version 9 */
    static final byte OP_QUERY_TWA = 22;      /* version 6 */
    static final byte OP_QUERY_MULTI = 23;    /* version 10 */
    static final byte OP_CANCEL = 24;         /* version 10: no reply; its id is the id of the query it stops */
    static final byte OP_DELETE_RANGE = 25;   /* version 7 */
    static final byte OP_REPLACE_RANGE = 26;
    static final byte OP_SET_RETENTION = 27;
    static final byte OP_GET_RETENTION = 28;
    static final byte OP_AUTH_START = 29;     /* version 12: login and users */
    static final byte OP_AUTH_CONTINUE = 30;
    static final byte OP_WHOAMI = 31;
    static final byte OP_USER_CREATE = 32;
    static final byte OP_USER_DROP = 33;
    static final byte OP_USER_ALTER = 34;
    static final byte OP_USER_PASSWORD = 35;
    static final byte OP_GRANT = 36;
    static final byte OP_REVOKE = 37;
    static final byte OP_USER_LIST = 38;
    /* STATS_SERIES (v15): u32 n, u32 flags, u64 ids[n]; the reply is u32 done, u32 0, then done records of 176 bytes.
     * STATS_TENANTS: u16 flags, u16 k, u32 n, u32 cursor, u32 0, n x {u16 len, prefix}; the reply is a 40-byte header
     * (u32 count, flags, next cursor, generation; u64 list_hash, parts_counted, parts_listed) and count rows */
    static final int STATS_SERIES_MAX_IDS = 65536;
    static final int STATS_SERIES_RESIDENT_MAX = 1024;
    static final int STATS_RESIDENT = 1;
    static final int TSTATS_VOLUMES = 1;
    static final int TSTATS_HOT = 2;
    static final int TSTATS_CALLER = 4;
    static final int TSTATS_HEADER = 40;
    static final int TSTATS_ROW_HEAD = 16;
    static final int TSTATS_DATA_FIELDS = 18;
    static final int TSTATS_CALLER_FIELDS = 20;
    static final int TSTATS_HOT_REC = 32;
    static final int TSTATS_VOLUME_SUM = 0xffffffff;
    static final int TSTATS_DONE = 0xffffffff;

    static final byte OP_STATS_SERIES = 46;   /* version 15: the storage numbers of series */
    static final byte OP_STATS_TENANTS = 47;  /* version 15: the numbers of tenants */
    static final byte OP_QUERY_LATEST = 39;   /* version 14: the newest value of each of many series */
    static final byte OP_FEED_SUBSCRIBE = 40; /* version 18: a stream of event frames until a status other than 0 */
    static final byte OP_FEED_INFO = 41;
    static final byte OP_FEED_ADVANCE = 42;     /* version 19: advance durable slot */
    static final byte OP_FEED_SLOT_CREATE = 43; /* version 19: create/reset durable slot */
    static final byte OP_FEED_SLOT_DROP = 44;   /* version 19: drop durable slot */
    static final byte OP_FEED_SLOT_LIST = 45;   /* version 19: list durable slots */
    static final int FEED_EVENT = 56;         /* the header of an event frame */
    static final int FEED_INFO_REC = 72;
    static final int FEED_SLOT_LIST_HDR = 48;
    static final int FEED_SLOT_VOL_REC = 56;
    static final int FEED_MAX_IDS = 1 << 20;
    static final int FEED_MAX_SELECTORS = 1024;
    static final int FEED_MAX_PATTERN = 1024;
    static final byte OP_TOPOLOGY = 48;       /* version 13: the nodes and volumes of the server */
    static final byte OP_STATUS = 49;         /* version 13: key=value lines, a superuser */
    static final byte OP_SET_RETENTION_ALL = 51;
    static final byte OP_SET_RETENTION_MULTI = 52;
    static final byte OP_SERIES_FLAGS = 53;
    static final byte OP_SERIES_LIST = 54;
    static final byte OP_SERIES_LOSSY_SET = 55;
    static final byte OP_SERIES_LOSSY_SET_MULTI = 56;
    static final byte OP_SERIES_LOSSY_GET = 57;
    static final byte OP_SERIES_LOSSY_HISTORY = 58;
    static final byte OP_SERIES_CREATE_LOSSY = 59;
    static final byte OP_SERIES_LOSSY_BOUND = 60;
    static final byte OP_LOSSY_RULE_ADD = 61;
    static final byte OP_LOSSY_RULE_DROP = 62;
    static final byte OP_LOSSY_RULE_LIST = 63;
    static final byte OP_SERIES_SUMMARY_SET = 64;
    static final byte OP_SERIES_SUMMARY_GET = 65;
    static final byte OP_SUMMARY_RULE_ADD = 66;
    static final byte OP_SUMMARY_RULE_DROP = 67;
    static final byte OP_SUMMARY_RULE_LIST = 68;
    static final byte OP_QUERY_RESAMPLE = 69; /* version 18 */
    static final int SUMMARY_RULE_ADD_HDR = 32;
    static final int SUMMARY_RULE_WIRE_HDR = 40;
    static final int SUMMARY_RULE_REPLY_ENT = 12;
    static final int LOSSY_WIRE_REC = 32;
    static final int LOSSY_HISTORY_MAX = 64;
    static final int LOSSY_MULTI_MAX = 65536;
    static final int RETENTION_MULTI_MAX = 65536;
    static final int VOL_ANY = 0xffff;

    static final int HELLO_AUTH = 1;          /* HELLO reply flags: login is required */
    static final String SCRAM_SHA256 = "SCRAM-SHA-256";
    static final String SCRAM_SHA256_PLUS = "SCRAM-SHA-256-PLUS";
    static final int USER_SUPERUSER = 1;      /* user flags */

    private Protocol() {
    }
}

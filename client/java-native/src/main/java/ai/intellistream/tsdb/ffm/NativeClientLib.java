// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.AddressLayout;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Java 22+ Panama Foreign Function &amp; Memory (FFM) bindings to {@code libtsdbclient.so}.
 *
 * <p>Resolves {@code libtsdbclient} in priority order:
 * <ol>
 *   <li>Explicit path via system property {@code -Dtsdb.client.library=...} or env {@code TSDB_CLIENT_LIBRARY}</li>
 *   <li>Bundled platform resource {@code ai/intellistream/tsdb/ffm/native/<platform>/libtsdbclient.<so|dylib>}</li>
 *   <li>{@code java.library.path}</li>
 *   <li>Dynamic linker default search path ({@code LD_LIBRARY_PATH} / {@code ld.so} cache)</li>
 * </ol>
 *
 * <p>Downcall classification follows strict safepoint hygiene:
 * <ul>
 *   <li>{@link Linker.Option#critical(boolean) critical(false)}: pure userspace scalar accessors that never block,
 *       never lock, never invoke syscalls, and never upcall ({@code tsdbc_is_rdma}, {@code tsdbc_bytes_sent},
 *       {@code tsdbc_strerror}, {@code tsdbc_set_compression}, {@code tsdbc_set_retry}).</li>
 *   <li>{@link Linker.Option#critical(boolean) critical(true)}: pure userspace memory-copying helpers that accept
 *       pinned heap arrays without blocking ({@code tsdbc_last_error}, {@code tsdbc_unavailable}).</li>
 *   <li>Regular downcalls: all socket/RDMA I/O and connect/close calls, paired with per-connection pre-allocated
 *       off-heap {@link Scratch} segments so JVM GC safepoints and virtual threads are never stalled.</li>
 * </ul>
 */
public final class NativeClientLib {
    private NativeClientLib() {
    }

    static final Linker LINKER = Linker.nativeLinker();
    static final ValueLayout.OfLong SIZE_T = JAVA_LONG;
    static final AddressLayout PTR = ADDRESS;

    /** RDMA mode constants from {@code client/tsdb_client.h}. */
    static final int RDMA_OFF = 0;
    static final int RDMA_AUTO = 1;
    static final int RDMA_ON = 2;

    // ------------------------------------------------------------------------------------------------ C struct layouts

    /** {@code tsdbc_options} from {@code client/tsdb_client.h}. */
    static final StructLayout TSDBC_OPTIONS = MemoryLayout.structLayout(
            PTR.withName("user"),
            PTR.withName("password"),
            PTR.withName("password_file"),
            JAVA_INT.withName("connect_ms"),
            JAVA_INT.withName("require_auth"),
            JAVA_INT.withName("rdma"),
            MemoryLayout.paddingLayout(4),
            PTR.withName("rdma_dev"),
            JAVA_INT.withName("rdma_poll_us"),
            JAVA_INT.withName("tls"),
            PTR.withName("tls_ca"),
            PTR.withName("tls_cert"),
            PTR.withName("tls_key"),
            PTR.withName("tls_sni"),
            JAVA_INT.withName("tls_min_version"),
            JAVA_INT.withName("tls_insecure_skip_verify")).withName("tsdbc_options");

    /** {@code tsdb_values} from {@code include/tsdb.h}. */
    static final StructLayout VALUES = MemoryLayout.structLayout(
            JAVA_INT.withName("type"),
            MemoryLayout.paddingLayout(4),
            PTR.withName("values"),
            PTR.withName("valid")).withName("tsdb_values");

    /** {@code tsdb_bucket} from {@code include/tsdb.h}. */
    static final StructLayout BUCKET = MemoryLayout.structLayout(
            JAVA_LONG.withName("start"),
            JAVA_LONG.withName("count"),
            JAVA_DOUBLE.withName("sum"),
            JAVA_DOUBLE.withName("min"),
            JAVA_DOUBLE.withName("max"),
            JAVA_LONG.withName("isum"),
            JAVA_LONG.withName("imin"),
            JAVA_LONG.withName("imax")).withName("tsdb_bucket");

    /** {@code tsdb_points} from {@code include/tsdb.h}. */
    static final StructLayout POINTS = MemoryLayout.structLayout(
            PTR.withName("ts"),
            PTR.withName("values"),
            SIZE_T.withName("n"),
            SIZE_T.withName("cap")).withName("tsdb_points");

    /** {@code tsdb_group} from {@code include/tsdb.h}. */
    static final StructLayout GROUP = MemoryLayout.structLayout(
            JAVA_INT.withName("unit"),
            JAVA_INT.withName("count"),
            PTR.withName("timezone")).withName("tsdb_group");

    /** {@code tsdb_value_filter} from {@code include/tsdb.h}. */
    static final StructLayout VALUE_FILTER = MemoryLayout.structLayout(
            JAVA_INT.withName("kind"),
            MemoryLayout.paddingLayout(4),
            JAVA_DOUBLE.withName("min"),
            JAVA_DOUBLE.withName("max"),
            JAVA_LONG.withName("imin"),
            JAVA_LONG.withName("imax")).withName("tsdb_value_filter");

    /** {@code tsdb_query_opts} from {@code include/tsdb.h}. */
    static final StructLayout QUERY_OPTS = MemoryLayout.structLayout(
            JAVA_INT.withName("order"),
            MemoryLayout.paddingLayout(4),
            SIZE_T.withName("limit"),
            JAVA_INT.withName("flags"),
            MemoryLayout.paddingLayout(4),
            VALUE_FILTER.withName("filter")).withName("tsdb_query_opts");

    /** {@code tsdb_query_stats} from {@code include/tsdb.h}. */
    static final StructLayout QUERY_STATS = MemoryLayout.structLayout(
            JAVA_DOUBLE.withName("elapsed_s"),
            JAVA_LONG.withName("rows"),
            JAVA_LONG.withName("rows_decoded"),
            JAVA_LONG.withName("rows_from_stats"),
            JAVA_LONG.withName("memtable_rows"),
            JAVA_LONG.withName("bytes"),
            JAVA_LONG.withName("bytes_read"),
            JAVA_LONG.withName("parts"),
            JAVA_LONG.withName("granules"),
            JAVA_LONG.withName("granules_from_stats"),
            JAVA_LONG.withName("result_rows"),
            JAVA_DOUBLE.withName("max_abs_error"),
            JAVA_DOUBLE.withName("max_rel_error"),
            JAVA_INT.withName("lossy_flags"),
            JAVA_INT.withName("lossy_pad_"),
            JAVA_LONG.withName("rows_from_summary"),
            JAVA_LONG.withName("granules_from_summary")).withName("tsdb_query_stats");

    /** {@code tsdb_stats} from {@code include/tsdb.h}. */
    static final StructLayout STATS = MemoryLayout.structLayout(
            JAVA_LONG.withName("parts"),
            JAVA_LONG.withName("partitions"),
            JAVA_LONG.withName("rows"),
            JAVA_LONG.withName("bytes"),
            JAVA_LONG.withName("merges"),
            JAVA_LONG.withName("merged_rows"),
            JAVA_LONG.withName("passthrough_granules"),
            JAVA_LONG.withName("memtable_rows"),
            JAVA_LONG.withName("broken_parts"),
            JAVA_LONG.withName("follow_errors")).withName("tsdb_stats");

    /** {@code tsdb_latest_result} from {@code include/tsdb.h}. */
    static final StructLayout LATEST = MemoryLayout.structLayout(
            JAVA_INT.withName("status"),
            JAVA_BYTE.withName("kind"),
            JAVA_BYTE.withName("type"),
            MemoryLayout.paddingLayout(2),
            JAVA_LONG.withName("ts"),
            JAVA_LONG.withName("v")).withName("tsdb_latest_result");

    /** {@code tsdb_latest_opts} from {@code include/tsdb.h}. */
    static final StructLayout LATEST_OPTS = MemoryLayout.structLayout(
            JAVA_LONG.withName("end"),
            PTR.withName("ends"),
            JAVA_INT.withName("with_nulls"),
            JAVA_INT.withName("threads")).withName("tsdb_latest_opts");

    /** {@code tsdb_summary_policy} from {@code include/tsdb.h}. */
    static final StructLayout SUMMARY_POLICY = MemoryLayout.structLayout(
            JAVA_LONG.withName("summarize_after_ms"),
            JAVA_LONG.withName("interval_ms")).withName("tsdb_summary_policy");

    /** {@code tsdb_summary_rule} from {@code include/tsdb.h}. */
    static final StructLayout SUMMARY_RULE = MemoryLayout.structLayout(
            JAVA_LONG.withName("id"),
            JAVA_INT.withName("volume"),
            JAVA_INT.withName("flags"),
            JAVA_INT.withName("sel_kind"),
            JAVA_INT.withName("first_id"),
            SUMMARY_POLICY.withName("policy"),
            MemoryLayout.sequenceLayout(ai.intellistream.tsdb.SummaryRule.PAT_MAX, JAVA_BYTE).withName("pattern"))
            .withName("tsdb_summary_rule");

    /** Every struct verified by {@code LayoutTest}. */
    static final StructLayout[] ALL_STRUCTS = {
        TSDBC_OPTIONS, VALUES, BUCKET, POINTS, GROUP, VALUE_FILTER, QUERY_OPTS, QUERY_STATS, STATS, LATEST,
        LATEST_OPTS, SUMMARY_POLICY, SUMMARY_RULE
    };

    static long offset(StructLayout s, String field) {
        return s.byteOffset(MemoryLayout.PathElement.groupElement(field));
    }

    // Precomputed field offsets for hot paths
    static final long OFF_OPTS_USER = offset(TSDBC_OPTIONS, "user");
    static final long OFF_OPTS_PASSWORD = offset(TSDBC_OPTIONS, "password");
    static final long OFF_OPTS_PASSWORD_FILE = offset(TSDBC_OPTIONS, "password_file");
    static final long OFF_OPTS_CONNECT_MS = offset(TSDBC_OPTIONS, "connect_ms");
    static final long OFF_OPTS_REQUIRE_AUTH = offset(TSDBC_OPTIONS, "require_auth");
    static final long OFF_OPTS_RDMA = offset(TSDBC_OPTIONS, "rdma");
    static final long OFF_OPTS_RDMA_DEV = offset(TSDBC_OPTIONS, "rdma_dev");
    static final long OFF_OPTS_RDMA_POLL_US = offset(TSDBC_OPTIONS, "rdma_poll_us");

    static final long OFF_LATEST_STATUS = offset(LATEST, "status");
    static final long OFF_LATEST_KIND = offset(LATEST, "kind");
    static final long OFF_LATEST_TYPE = offset(LATEST, "type");
    static final long OFF_LATEST_TS = offset(LATEST, "ts");
    static final long OFF_LATEST_V = offset(LATEST, "v");

    static final long OFF_LOPTS_END = offset(LATEST_OPTS, "end");
    static final long OFF_LOPTS_ENDS = offset(LATEST_OPTS, "ends");
    static final long OFF_LOPTS_WITH_NULLS = offset(LATEST_OPTS, "with_nulls");
    static final long OFF_LOPTS_THREADS = offset(LATEST_OPTS, "threads");

    // ------------------------------------------------------------------------------------------------ library & handles

    static final Map<String, FunctionDescriptor> BOUND = new LinkedHashMap<>();

    private static final boolean AVAILABLE;
    private static final boolean RDMA_AVAILABLE;
    private static final Throwable UNAVAILABILITY_CAUSE;
    private static final String SOURCE;

    static final MethodHandle LIBC_FREE;

    static final MethodHandle CONNECT_OPTS;
    static final MethodHandle CONNECT_NODES;
    static final MethodHandle CLOSE;
    static final MethodHandle IS_RDMA;
    static final MethodHandle STRERROR;
    static final MethodHandle SERVER_VERSION;
    static final MethodHandle BYTES_SENT;
    static final MethodHandle SET_COMPRESSION;
    static final MethodHandle SET_TIMEOUT;
    static final MethodHandle SET_RETRY;
    static final MethodHandle UNAVAILABLE;

    static final MethodHandle SERIES;
    static final MethodHandle SERIES_AT;
    static final MethodHandle SERIES_CREATE;
    static final MethodHandle SERIES_CREATE_EX;
    static final MethodHandle SERIES_NAME;
    static final MethodHandle SERIES_TYPE;
    static final MethodHandle SERIES_FLAGS;
    static final MethodHandle COUNTER_ADD;
    static final MethodHandle COUNTER_ADD_BATCH;
    static final MethodHandle COUNTER_TOTAL;
    static final MethodHandle STATE;
    static final MethodHandle STATE_LOOKUP;
    static final MethodHandle STATE_NAME;

    static final MethodHandle INSERT;
    static final MethodHandle INSERT_SERIES;
    static final MethodHandle INSERT_ASYNC;
    static final MethodHandle INSERT_SERIES_ASYNC;
    static final MethodHandle INSERT_VALUES;
    static final MethodHandle INSERT_SERIES_VALUES;
    static final MethodHandle INSERT_VALUES_ASYNC;
    static final MethodHandle INSERT_SERIES_VALUES_ASYNC;
    static final MethodHandle WAIT;

    static final MethodHandle QUERY_POINTS_EX;
    static final MethodHandle QUERY_AGG_EX;
    static final MethodHandle QUERY_GROUP;
    static final MethodHandle QUERY_VALUES;
    static final MethodHandle LATEST_CALL;

    static final MethodHandle LAST_QUERY_STATS;
    static final MethodHandle STATS_CALL;
    static final MethodHandle COMMIT;
    static final MethodHandle FLUSH;
    static final MethodHandle OPTIMIZE;
    static final MethodHandle DELETE_RANGE;
    static final MethodHandle SET_RETENTION;
    static final MethodHandle SET_RETENTION_ALL;
    static final MethodHandle SET_RETENTION_MULTI;
    static final MethodHandle GET_RETENTION;

    static final MethodHandle SERIES_CREATE_LOSSY;
    static final MethodHandle SERIES_CREATE_LOSSY_HISTORY;
    static final MethodHandle SERIES_SET_LOSSY;
    static final MethodHandle SERIES_SET_LOSSY_MULTI;
    static final MethodHandle SERIES_LOSSY;
    static final MethodHandle SERIES_LOSSY_HISTORY;
    static final MethodHandle SERIES_LOSSY_BOUND;
    static final MethodHandle INSERT_SERIES_VALUES_EX;
    static final MethodHandle REPLACE_RANGE_EX;
    static final MethodHandle SERIES_SET_SUMMARY;
    static final MethodHandle SERIES_SUMMARY;
    static final MethodHandle SUMMARY_RULE_ADD;
    static final MethodHandle SUMMARY_RULE_DROP;
    static final MethodHandle SUMMARY_RULE_LIST;

    static final StructLayout LOSSY = MemoryLayout.structLayout(
            JAVA_INT.withName("mode"), JAVA_INT.withName("exp"),
            JAVA_DOUBLE.withName("band"), JAVA_LONG.withName("from_ts"),
            JAVA_LONG.withName("max_gap_ms"))
            .withName("tsdb_lossy");

    static final FunctionDescriptor VALUES_FN = i(PTR, PTR, PTR, SIZE_T);

    static {
        boolean avail = false;
        boolean rdmaAvail = false;
        Throwable cause = null;
        String[] src = new String[1];

        MethodHandle libcFree = null;
        MethodHandle connectOpts = null, connectNodes = null, close = null, isRdma = null, strerror = null;
        MethodHandle serverVersion = null, bytesSent = null, setCompression = null, setTimeout = null, setRetry = null;
        MethodHandle unavailable = null;
        MethodHandle series = null, seriesAt = null, seriesCreate = null, seriesCreateEx = null;
        MethodHandle seriesName = null, seriesType = null, seriesFlags = null;
        MethodHandle counterAdd = null, counterAddBatch = null, counterTotal = null;
        MethodHandle state = null, stateLookup = null, stateName = null;
        MethodHandle insert = null, insertSeries = null, insertAsync = null, insertSeriesAsync = null;
        MethodHandle insertValues = null, insertSeriesValues = null, insertValuesAsync = null;
        MethodHandle insertSeriesValuesAsync = null, wait = null;
        MethodHandle queryPointsEx = null, queryAggEx = null, queryGroup = null, queryValues = null, latestCall = null;
        MethodHandle lastQueryStats = null, statsCall = null, commit = null, flush = null, optimize = null;
        MethodHandle deleteRange = null, setRetention = null, setRetentionAll = null, setRetentionMulti = null;
        MethodHandle getRetention = null;
        MethodHandle seriesCreateLossy = null, seriesCreateLossyHistory = null, seriesSetLossy = null;
        MethodHandle seriesSetLossyMulti = null, seriesLossy = null, seriesLossyHistory = null;
        MethodHandle seriesLossyBound = null, insertSeriesValuesEx = null, replaceRangeEx = null;
        MethodHandle seriesSetSummary = null, seriesSummary = null;
        MethodHandle summaryRuleAdd = null, summaryRuleDrop = null, summaryRuleList = null;

        try {
            if (ADDRESS.byteSize() != 8)
                throw new UnsupportedOperationException("tsdb-client-native requires a 64-bit JVM");

            SymbolLookup lib = load(src);
            SymbolLookup stdlib = LINKER.defaultLookup();
            MemorySegment freeSym = stdlib.find("free")
                    .orElseThrow(() -> new UnsatisfiedLinkError("standard C library missing free()"));
            libcFree = LINKER.downcallHandle(freeSym, FunctionDescriptor.ofVoid(PTR));

            Linker.Option criticalNoHeap = Linker.Option.critical(false);
            Linker.Option criticalHeap = Linker.Option.critical(true);

            connectOpts = fn(lib, "tsdbc_connect_opts", i(PTR, JAVA_INT, PTR, PTR));
            connectNodes = fn(lib, "tsdbc_connect_nodes", i(PTR, PTR, PTR));
            close = fn(lib, "tsdbc_close", FunctionDescriptor.ofVoid(PTR));
            isRdma = fn(lib, "tsdbc_is_rdma", i(PTR), criticalNoHeap);
            strerror = fn(lib, "tsdbc_strerror", FunctionDescriptor.of(PTR, JAVA_INT), criticalNoHeap);
            serverVersion = fn(lib, "tsdbc_server_version", FunctionDescriptor.of(JAVA_INT, PTR));
            bytesSent = fn(lib, "tsdbc_bytes_sent", FunctionDescriptor.of(JAVA_LONG, PTR), criticalNoHeap);
            setCompression = fn(lib, "tsdbc_set_compression", i(PTR, JAVA_INT), criticalNoHeap);
            setTimeout = fn(lib, "tsdbc_set_timeout", i(PTR, JAVA_INT));
            setRetry = fn(lib, "tsdbc_set_retry", i(PTR, JAVA_INT), criticalNoHeap);
            unavailable = fn(lib, "tsdbc_unavailable", i(PTR, PTR, JAVA_INT, PTR), criticalHeap);

            series = fn(lib, "tsdbc_series", i(PTR, PTR, JAVA_INT, PTR));
            seriesAt = fn(lib, "tsdbc_series_at", i(PTR, PTR, PTR, PTR));
            seriesCreate = fn(lib, "tsdbc_series_create", i(PTR, PTR, JAVA_INT, PTR, PTR));
            seriesCreateEx = fn(lib, "tsdbc_series_create_ex", i(PTR, PTR, JAVA_INT, PTR, JAVA_INT, PTR));
            seriesName = fn(lib, "tsdbc_series_name", i(PTR, JAVA_LONG, PTR, SIZE_T));
            seriesType = fn(lib, "tsdbc_series_type", i(PTR, JAVA_LONG, PTR));
            seriesFlags = fn(lib, "tsdbc_series_flags", i(PTR, JAVA_LONG, PTR));
            counterAdd = fn(lib, "tsdbc_counter_add", i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG));
            counterAddBatch = fn(lib, "tsdbc_counter_add_batch", i(PTR, JAVA_LONG, PTR, PTR, SIZE_T));
            counterTotal = fn(lib, "tsdbc_counter_total", i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR));
            state = fn(lib, "tsdbc_state", i(PTR, JAVA_LONG, PTR, PTR));
            stateLookup = fn(lib, "tsdbc_state_lookup", i(PTR, JAVA_LONG, PTR, PTR));
            stateName = fn(lib, "tsdbc_state_name", i(PTR, JAVA_LONG, JAVA_INT, PTR, SIZE_T));

            insert = fn(lib, "tsdbc_insert", i(PTR, PTR, PTR, PTR, SIZE_T));
            insertSeries = fn(lib, "tsdbc_insert_series", i(PTR, JAVA_LONG, PTR, PTR, SIZE_T));
            insertAsync = fn(lib, "tsdbc_insert_async", i(PTR, PTR, PTR, PTR, SIZE_T));
            insertSeriesAsync = fn(lib, "tsdbc_insert_series_async", i(PTR, JAVA_LONG, PTR, PTR, SIZE_T));
            insertValues = fn(lib, "tsdbc_insert_values", i(PTR, PTR, PTR, PTR, SIZE_T));
            insertSeriesValues = fn(lib, "tsdbc_insert_series_values", i(PTR, JAVA_LONG, PTR, PTR, SIZE_T));
            insertValuesAsync = fn(lib, "tsdbc_insert_values_async", i(PTR, PTR, PTR, PTR, SIZE_T));
            insertSeriesValuesAsync = fn(lib, "tsdbc_insert_series_values_async",
                    i(PTR, JAVA_LONG, PTR, PTR, SIZE_T));
            wait = fn(lib, "tsdbc_wait", i(PTR));

            queryPointsEx = fn(lib, "tsdbc_query_points_ex", i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR, PTR));
            queryAggEx = fn(lib, "tsdbc_query_agg_ex",
                    i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR, PTR, PTR));
            queryGroup = fn(lib, "tsdbc_query_group",
                    i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR, PTR, PTR, PTR));
            queryValues = fn(lib, "tsdbc_query_values", i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR, PTR, PTR));
            latestCall = fn(lib, "tsdbc_latest", i(PTR, PTR, SIZE_T, PTR, PTR));

            lastQueryStats = fn(lib, "tsdbc_last_query_stats", i(PTR, PTR));
            statsCall = fn(lib, "tsdbc_stats", i(PTR, PTR));
            commit = fn(lib, "tsdbc_commit", i(PTR));
            flush = fn(lib, "tsdbc_flush", i(PTR));
            optimize = fn(lib, "tsdbc_optimize", i(PTR));
            deleteRange = fn(lib, "tsdbc_delete_range", i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG));
            setRetention = fn(lib, "tsdbc_set_retention", i(PTR, JAVA_LONG, JAVA_LONG));
            setRetentionAll = fn(lib, "tsdbc_set_retention_all", i(PTR, JAVA_LONG));
            setRetentionMulti = fn(lib, "tsdbc_set_retention_multi", i(PTR, PTR, SIZE_T, JAVA_LONG));
            getRetention = fn(lib, "tsdbc_get_retention", i(PTR, JAVA_LONG, PTR));
            seriesCreateLossy = fn(lib, "tsdbc_series_create_lossy", i(PTR, PTR, JAVA_INT, PTR, JAVA_INT, PTR, PTR));
            seriesCreateLossyHistory = fn(lib, "tsdbc_series_create_lossy_history",
                    i(PTR, PTR, JAVA_INT, PTR, JAVA_INT, PTR, SIZE_T, PTR));
            seriesSetLossy = fn(lib, "tsdbc_series_set_lossy", i(PTR, JAVA_LONG, PTR, PTR));
            seriesSetLossyMulti = fn(lib, "tsdbc_series_set_lossy_multi", i(PTR, PTR, SIZE_T, PTR, PTR, PTR));
            seriesLossy = fn(lib, "tsdbc_series_lossy", i(PTR, JAVA_LONG, PTR));
            seriesLossyHistory = fn(lib, "tsdbc_series_lossy_history", i(PTR, JAVA_LONG, PTR, SIZE_T, PTR));
            seriesLossyBound = fn(lib, "tsdbc_series_lossy_bound",
                    i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR, PTR, PTR));
            insertSeriesValuesEx = fn(lib, "tsdbc_insert_series_values_ex",
                    i(PTR, JAVA_LONG, PTR, PTR, SIZE_T, JAVA_INT));
            replaceRangeEx = fn(lib, "tsdbc_replace_range_ex",
                    i(PTR, JAVA_LONG, JAVA_LONG, JAVA_LONG, PTR, PTR, SIZE_T, JAVA_INT));
            seriesSetSummary = fn(lib, "tsdbc_series_set_summary", i(PTR, JAVA_LONG, PTR));
            seriesSummary = fn(lib, "tsdbc_series_summary", i(PTR, JAVA_LONG, PTR));
            summaryRuleAdd = fn(lib, "tsdbc_summary_rule_add", i(PTR, JAVA_INT, JAVA_INT, PTR, PTR, JAVA_INT, PTR));
            summaryRuleDrop = fn(lib, "tsdbc_summary_rule_drop", i(PTR, JAVA_INT, JAVA_LONG));
            summaryRuleList = fn(lib, "tsdbc_summary_rule_list", i(PTR, JAVA_INT, PTR, SIZE_T, PTR));

            avail = true;
            rdmaAvail = probeRdmaVerbs();
        } catch (Throwable t) {
            cause = t;
            avail = false;
            rdmaAvail = false;
        }

        AVAILABLE = avail;
        RDMA_AVAILABLE = rdmaAvail;
        UNAVAILABILITY_CAUSE = cause;
        SOURCE = src[0];

        LIBC_FREE = libcFree;
        CONNECT_OPTS = connectOpts;
        CONNECT_NODES = connectNodes;
        CLOSE = close;
        IS_RDMA = isRdma;
        STRERROR = strerror;
        SERVER_VERSION = serverVersion;
        BYTES_SENT = bytesSent;
        SET_COMPRESSION = setCompression;
        SET_TIMEOUT = setTimeout;
        SET_RETRY = setRetry;
        UNAVAILABLE = unavailable;
        SERIES = series;
        SERIES_AT = seriesAt;
        SERIES_CREATE = seriesCreate;
        SERIES_CREATE_EX = seriesCreateEx;
        SERIES_NAME = seriesName;
        SERIES_TYPE = seriesType;
        SERIES_FLAGS = seriesFlags;
        COUNTER_ADD = counterAdd;
        COUNTER_ADD_BATCH = counterAddBatch;
        COUNTER_TOTAL = counterTotal;
        STATE = state;
        STATE_LOOKUP = stateLookup;
        STATE_NAME = stateName;
        INSERT = insert;
        INSERT_SERIES = insertSeries;
        INSERT_ASYNC = insertAsync;
        INSERT_SERIES_ASYNC = insertSeriesAsync;
        INSERT_VALUES = insertValues;
        INSERT_SERIES_VALUES = insertSeriesValues;
        INSERT_VALUES_ASYNC = insertValuesAsync;
        INSERT_SERIES_VALUES_ASYNC = insertSeriesValuesAsync;
        WAIT = wait;
        QUERY_POINTS_EX = queryPointsEx;
        QUERY_AGG_EX = queryAggEx;
        QUERY_GROUP = queryGroup;
        QUERY_VALUES = queryValues;
        LATEST_CALL = latestCall;
        LAST_QUERY_STATS = lastQueryStats;
        STATS_CALL = statsCall;
        COMMIT = commit;
        FLUSH = flush;
        OPTIMIZE = optimize;
        DELETE_RANGE = deleteRange;
        SET_RETENTION = setRetention;
        SET_RETENTION_ALL = setRetentionAll;
        SET_RETENTION_MULTI = setRetentionMulti;
        GET_RETENTION = getRetention;
        SERIES_CREATE_LOSSY = seriesCreateLossy;
        SERIES_CREATE_LOSSY_HISTORY = seriesCreateLossyHistory;
        SERIES_SET_LOSSY = seriesSetLossy;
        SERIES_SET_LOSSY_MULTI = seriesSetLossyMulti;
        SERIES_LOSSY = seriesLossy;
        SERIES_LOSSY_HISTORY = seriesLossyHistory;
        SERIES_LOSSY_BOUND = seriesLossyBound;
        INSERT_SERIES_VALUES_EX = insertSeriesValuesEx;
        REPLACE_RANGE_EX = replaceRangeEx;
        SERIES_SET_SUMMARY = seriesSetSummary;
        SERIES_SUMMARY = seriesSummary;
        SUMMARY_RULE_ADD = summaryRuleAdd;
        SUMMARY_RULE_DROP = summaryRuleDrop;
        SUMMARY_RULE_LIST = summaryRuleList;
    }

    /**
     * Whether {@code libtsdbclient} loaded and bound cleanly on this JVM.
     *
     * @return {@code true} when {@link NativeTsdbClient} can be used
     */
    public static boolean isAvailable() {
        return AVAILABLE;
    }

    /**
     * Why {@link #isAvailable()} returned {@code false}, or {@code null} when available.
     *
     * @return the load failure, or {@code null}
     */
    public static Throwable unavailabilityCause() {
        return UNAVAILABILITY_CAUSE;
    }

    /**
     * Whether Linux RDMA verbs ({@code libibverbs.so.1}) are loadable and at least one InfiniBand/RoCE device is
     * present on this host.
     *
     * <p>When {@code false}, {@link NativeConnectOptions.RdmaMode#AUTO} still works and transparently falls back to
     * TCP inside {@code libtsdbclient}.
     *
     * @return {@code true} if RDMA verbs devices are available on this host
     */
    public static boolean isRdmaAvailable() {
        return RDMA_AVAILABLE;
    }

    /**
     * Where {@code libtsdbclient} was loaded from (system property, bundled resource, {@code java.library.path}, or
     * dynamic linker search), or {@code null} if unavailable.
     *
     * @return the library origin description
     */
    public static String librarySource() {
        return SOURCE;
    }

    /**
     * Ensures {@code libtsdbclient} is loaded, throwing {@link UnsatisfiedLinkError} otherwise.
     */
    public static void ensureAvailable() {
        if (!AVAILABLE) {
            UnsatisfiedLinkError e = new UnsatisfiedLinkError(
                    "libtsdbclient is not available on this platform (" + platform() + ")");
            if (UNAVAILABILITY_CAUSE != null)
                e.initCause(UNAVAILABILITY_CAUSE);
            throw e;
        }
    }

    /**
     * The C client's message for a {@link ai.intellistream.tsdb.Status} code ({@code tsdbc_strerror}).
     *
     * @param status a status code
     * @return human-readable description
     */
    public static String strerror(int status) {
        ensureAvailable();
        try {
            return string((MemorySegment) STRERROR.invokeExact(status));
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    static String platform() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
        if (arch.equals("amd64") || arch.equals("x86-64"))
            arch = "x86_64";
        else if (arch.equals("arm64"))
            arch = "aarch64";
        return (os.startsWith("linux") ? "linux" : os.startsWith("mac") ? "macos" : os.replace(' ', '_')) + "-" + arch;
    }

    private static SymbolLookup load(String[] source) {
        Arena global = Arena.global();
        String explicit = System.getProperty("tsdb.client.library");
        if (explicit == null || explicit.isEmpty())
            explicit = System.getenv("TSDB_CLIENT_LIBRARY");
        if (explicit != null && !explicit.isEmpty()) {
            Path p = Paths.get(explicit);
            source[0] = explicit;
            return SymbolLookup.libraryLookup(p, global);
        }
        String name = System.mapLibraryName("tsdbclient");
        String resource = "native/" + platform() + "/" + name;
        Throwable bundledFailure = null;
        try (InputStream in = NativeClientLib.class.getResourceAsStream(resource)) {
            if (in != null) {
                Path dir = Files.createTempDirectory("tsdb-client-native-");
                Path p = dir.resolve(name);
                try {
                    Files.copy(in, p, StandardCopyOption.REPLACE_EXISTING);
                    SymbolLookup l = SymbolLookup.libraryLookup(p, global);
                    source[0] = "bundled " + resource;
                    return l;
                } finally {
                    Files.deleteIfExists(p);
                    Files.deleteIfExists(dir);
                }
            }
        } catch (Throwable t) {
            /* Fall through to java.library.path and system linker search (e.g. noexec /tmp or missing libzstd). */
            bundledFailure = t;
        }
        String libPath = System.getProperty("java.library.path", "");
        for (String dir : libPath.split(File.pathSeparator)) {
            if (dir.isEmpty())
                continue;
            Path p = Paths.get(dir, name);
            if (Files.isRegularFile(p)) {
                try {
                    SymbolLookup l = SymbolLookup.libraryLookup(p, global);
                    source[0] = p.toString();
                    return l;
                } catch (Throwable t) {
                    if (bundledFailure == null)
                        bundledFailure = t;
                    else
                        bundledFailure.addSuppressed(t);
                }
            }
        }
        try {
            SymbolLookup l = SymbolLookup.libraryLookup(name, global);
            source[0] = name;
            return l;
        } catch (Throwable t) {
            if (bundledFailure != null)
                t.addSuppressed(bundledFailure);
            throw rethrow(t);
        }
    }

    /** Probes libibverbs.so.1 for at least one RDMA device without creating a QP or pinning memlock. */
    private static boolean probeRdmaVerbs() {
        if (Boolean.getBoolean("tsdb.disable.rdma"))
            return false;
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!os.startsWith("linux"))
            return false;
        try {
            SymbolLookup ibv = SymbolLookup.libraryLookup("libibverbs.so.1", Arena.global());
            MemorySegment getListSym = ibv.find("ibv_get_device_list").orElse(null);
            MemorySegment freeListSym = ibv.find("ibv_free_device_list").orElse(null);
            if (getListSym == null || freeListSym == null)
                return false;
            MethodHandle getList = LINKER.downcallHandle(getListSym, FunctionDescriptor.of(PTR, PTR));
            MethodHandle freeList = LINKER.downcallHandle(freeListSym, FunctionDescriptor.ofVoid(PTR));
            try (Arena a = Arena.ofConfined()) {
                MemorySegment count = a.allocate(JAVA_INT);
                MemorySegment list = (MemorySegment) getList.invokeExact(count);
                if (list.address() == 0)
                    return false;
                try {
                    return count.get(JAVA_INT, 0) > 0;
                } finally {
                    freeList.invokeExact(list);
                }
            }
        } catch (Throwable ignored) {
            return false;
        }
    }

    private static MethodHandle fn(SymbolLookup lib, String name, FunctionDescriptor d, Linker.Option... options) {
        BOUND.put(name, d);
        MemorySegment sym = lib.find(name)
                .orElseThrow(() -> new UnsatisfiedLinkError("libtsdbclient: missing symbol " + name));
        return LINKER.downcallHandle(sym, d, options);
    }

    private static FunctionDescriptor i(MemoryLayout... args) {
        return FunctionDescriptor.of(JAVA_INT, args);
    }

    static MemorySegment upcall(MethodHandles.Lookup lookup, String method, FunctionDescriptor d) {
        try {
            MethodHandle h = lookup.findStatic(lookup.lookupClass(), method, d.toMethodType());
            return LINKER.upcallStub(h, d, Arena.global());
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    static void cFree(MemorySegment p) {
        if (p == null || p.address() == 0)
            return;
        try {
            LIBC_FREE.invokeExact(p);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    static String string(MemorySegment p) {
        return p.address() == 0 ? null : p.reinterpret(Long.MAX_VALUE).getString(0);
    }

    static RuntimeException rethrow(Throwable t) {
        if (t instanceof RuntimeException r)
            throw r;
        if (t instanceof Error e)
            throw e;
        throw new IllegalStateException(t);
    }
}

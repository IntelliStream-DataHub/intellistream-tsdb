/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Prints the size of every struct of tsdb.h that the Java binding lays out, and the offset of each field, as the
 * C compiler sees them: "tsdb_bucket 64" and "tsdb_bucket.count 8". LayoutTest compares them with Native's.
 */
#include "tsdb.h"

#include <stddef.h>
#include <stdio.h>

#define S(t) printf(#t " %zu\n", sizeof(t))
#define F(t, f) printf(#t "." #f " %zu\n", offsetof(t, f))

int main(void)
{
    S(tsdb_options);
    F(tsdb_options, partition_ms); F(tsdb_options, granule_rows); F(tsdb_options, zstd_level);
    F(tsdb_options, value_codec); F(tsdb_options, fsync); F(tsdb_options, merge_threads);
    F(tsdb_options, query_threads); F(tsdb_options, buffer_rows); F(tsdb_options, flush_interval_ms);
    F(tsdb_options, wal_sync_ms); F(tsdb_options, wal_max_batch_rows); F(tsdb_options, max_part_bytes);
    F(tsdb_options, read_only); F(tsdb_options, follow); F(tsdb_options, refresh_ms); F(tsdb_options, merge_idle_s);
    F(tsdb_options, obsolete_part_lifetime_s); F(tsdb_options, verify_checksums); F(tsdb_options, retention_merge_s);
    F(tsdb_options, clock_ms); F(tsdb_options, clock_arg); F(tsdb_options, create_volumes);
    F(tsdb_options, request_threads); F(tsdb_options, partition_classes); F(tsdb_options, pin_index);
    F(tsdb_options, insert_zstd_level); F(tsdb_options, stats); F(tsdb_options, stats_sweep_mb_s);
    F(tsdb_options, latest_cache);
    F(tsdb_options, stats_recompute_s); F(tsdb_options, stats_resident_s); F(tsdb_options, tenants);
    F(tsdb_options, ntenants);
    S(tsdb_values);
    F(tsdb_values, type); F(tsdb_values, values); F(tsdb_values, valid);
    S(tsdb_bucket);
    F(tsdb_bucket, start); F(tsdb_bucket, count); F(tsdb_bucket, sum); F(tsdb_bucket, min); F(tsdb_bucket, max);
    F(tsdb_bucket, isum); F(tsdb_bucket, imin); F(tsdb_bucket, imax);
    S(tsdb_points);
    F(tsdb_points, ts); F(tsdb_points, values); F(tsdb_points, n); F(tsdb_points, cap);
    S(tsdb_group);
    F(tsdb_group, unit); F(tsdb_group, count); F(tsdb_group, timezone);
    S(tsdb_query_opts);
    F(tsdb_query_opts, order); F(tsdb_query_opts, limit); F(tsdb_query_opts, flags);
    F(tsdb_query_opts, filter);
    S(tsdb_value_filter);
    F(tsdb_value_filter, kind); F(tsdb_value_filter, min); F(tsdb_value_filter, max); F(tsdb_value_filter, imin);
    F(tsdb_value_filter, imax);
    S(tsdb_first_last_bucket);
    F(tsdb_first_last_bucket, b); F(tsdb_first_last_bucket, first_ts); F(tsdb_first_last_bucket, last_ts);
    F(tsdb_first_last_bucket, first); F(tsdb_first_last_bucket, last); F(tsdb_first_last_bucket, ifirst);
    F(tsdb_first_last_bucket, ilast);
    S(tsdb_resample_opts);
    F(tsdb_resample_opts, method); F(tsdb_resample_opts, max_gap_ms); F(tsdb_resample_opts, order);
    F(tsdb_resample_opts, limit); F(tsdb_resample_opts, flags);
    S(tsdb_query_stats);
    F(tsdb_query_stats, elapsed_s); F(tsdb_query_stats, rows); F(tsdb_query_stats, rows_decoded);
    F(tsdb_query_stats, rows_from_stats); F(tsdb_query_stats, memtable_rows); F(tsdb_query_stats, bytes);
    F(tsdb_query_stats, bytes_read); F(tsdb_query_stats, parts); F(tsdb_query_stats, granules);
    F(tsdb_query_stats, granules_from_stats); F(tsdb_query_stats, result_rows);
    F(tsdb_query_stats, max_abs_error); F(tsdb_query_stats, max_rel_error);
    F(tsdb_query_stats, lossy_flags); F(tsdb_query_stats, lossy_pad_);
    F(tsdb_query_stats, rows_from_summary); F(tsdb_query_stats, granules_from_summary);
    S(tsdb_stats);
    F(tsdb_stats, parts); F(tsdb_stats, partitions); F(tsdb_stats, rows); F(tsdb_stats, bytes); F(tsdb_stats, merges);
    F(tsdb_stats, merged_rows); F(tsdb_stats, passthrough_granules); F(tsdb_stats, memtable_rows);
    F(tsdb_stats, broken_parts); F(tsdb_stats, follow_errors);
    S(tsdb_part_info);
    F(tsdb_part_info, name); F(tsdb_part_info, partition); F(tsdb_part_info, min_ts); F(tsdb_part_info, max_ts);
    F(tsdb_part_info, rows); F(tsdb_part_info, bytes); F(tsdb_part_info, granules); F(tsdb_part_info, level);
    F(tsdb_part_info, created_s); F(tsdb_part_info, written_s); F(tsdb_part_info, cls);
    F(tsdb_part_info, start_ms); F(tsdb_part_info, end_ms);
    S(tsdb_spread_bucket);
    F(tsdb_spread_bucket, b); F(tsdb_spread_bucket, range); F(tsdb_spread_bucket, var_pop);
    F(tsdb_spread_bucket, var_samp); F(tsdb_spread_bucket, stddev_pop); F(tsdb_spread_bucket, stddev_samp);
    S(tsdb_twa_opts);
    F(tsdb_twa_opts, method); F(tsdb_twa_opts, max_gap_ms); F(tsdb_twa_opts, order); F(tsdb_twa_opts, limit);
    F(tsdb_twa_opts, no_stats); F(tsdb_twa_opts, flags);
    S(tsdb_twa_bucket);
    F(tsdb_twa_bucket, start); F(tsdb_twa_bucket, twa); F(tsdb_twa_bucket, area); F(tsdb_twa_bucket, covered_ms);
    F(tsdb_twa_bucket, count);
    S(tsdb_multi_query);
    F(tsdb_multi_query, kind); F(tsdb_multi_query, start); F(tsdb_multi_query, end); F(tsdb_multi_query, starts);
    F(tsdb_multi_query, ends); F(tsdb_multi_query, opts); F(tsdb_multi_query, interval_ms);
    F(tsdb_multi_query, intervals); F(tsdb_multi_query, group); F(tsdb_multi_query, bounds);
    F(tsdb_multi_query, nbounds); F(tsdb_multi_query, trim); F(tsdb_multi_query, threshold); F(tsdb_multi_query, twa);
    F(tsdb_multi_query, resample);
    S(tsdb_series_result);
    F(tsdb_series_result, index); F(tsdb_series_result, series); F(tsdb_series_result, status);
    F(tsdb_series_result, last); F(tsdb_series_result, n); F(tsdb_series_result, ts); F(tsdb_series_result, values);
    F(tsdb_series_result, buckets);
    S(tsdb_multi_opts);
    F(tsdb_multi_opts, threads); F(tsdb_multi_opts, max_rows); F(tsdb_multi_opts, max_held_bytes);
    F(tsdb_multi_opts, cancelled); F(tsdb_multi_opts, on_wait); F(tsdb_multi_opts, budget_take);
    F(tsdb_multi_opts, budget_give); F(tsdb_multi_opts, on_deferred); F(tsdb_multi_opts, hook_ctx);
    S(tsdb_latest_result);
    F(tsdb_latest_result, status); F(tsdb_latest_result, kind); F(tsdb_latest_result, type); F(tsdb_latest_result, ts);
    F(tsdb_latest_result, v);
    S(tsdb_latest_opts);
    F(tsdb_latest_opts, end); F(tsdb_latest_opts, ends); F(tsdb_latest_opts, with_nulls); F(tsdb_latest_opts, threads);
    S(tsdb_summary_policy);
    F(tsdb_summary_policy, summarize_after_ms); F(tsdb_summary_policy, interval_ms);
    S(tsdb_summary_rule);
    F(tsdb_summary_rule, id); F(tsdb_summary_rule, volume); F(tsdb_summary_rule, flags);
    F(tsdb_summary_rule, sel_kind); F(tsdb_summary_rule, first_id); F(tsdb_summary_rule, policy);
    F(tsdb_summary_rule, pattern);
    S(tsdb_feed_options);
    F(tsdb_feed_options, retention_s); F(tsdb_feed_options, max_bytes); F(tsdb_feed_options, min_free_pct);
    S(tsdb_feed_info);
    F(tsdb_feed_info, on); F(tsdb_feed_info, feed_id); F(tsdb_feed_info, retention_s);
    F(tsdb_feed_info, min_free_pct); F(tsdb_feed_info, max_bytes); F(tsdb_feed_info, floor_event);
    F(tsdb_feed_info, retained_segments); F(tsdb_feed_info, retained_bytes); F(tsdb_feed_info, last_event);
    S(tsdb_feed_cursor);
    F(tsdb_feed_cursor, feed_id); F(tsdb_feed_cursor, event); F(tsdb_feed_cursor, check);
    F(tsdb_feed_cursor, volume);
    S(tsdb_feed_selector);
    F(tsdb_feed_selector, kind); F(tsdb_feed_selector, pattern);
    S(tsdb_feed_opts);
    F(tsdb_feed_opts, ids); F(tsdb_feed_opts, nids); F(tsdb_feed_opts, selectors); F(tsdb_feed_opts, nselectors);
    F(tsdb_feed_opts, volumes); F(tsdb_feed_opts, nvolumes); F(tsdb_feed_opts, cursors);
    F(tsdb_feed_opts, ncursors); F(tsdb_feed_opts, flags); F(tsdb_feed_opts, accept); F(tsdb_feed_opts, accept_ctx);
    S(tsdb_feed_event);
    F(tsdb_feed_event, kind); F(tsdb_feed_event, origin); F(tsdb_feed_event, status);
    F(tsdb_feed_event, value_type); F(tsdb_feed_event, volume); F(tsdb_feed_event, check);
    F(tsdb_feed_event, feed_id); F(tsdb_feed_event, event); F(tsdb_feed_event, group_last);
    F(tsdb_feed_event, commit_ms); F(tsdb_feed_event, series); F(tsdb_feed_event, name); F(tsdb_feed_event, n);
    F(tsdb_feed_event, ts); F(tsdb_feed_event, values); F(tsdb_feed_event, start); F(tsdb_feed_event, end);
    F(tsdb_feed_event, limit_ms); F(tsdb_feed_event, series_flags); F(tsdb_feed_event, reserved);
    S(tsdb_feed_slot_spec);
    F(tsdb_feed_slot_spec, name); F(tsdb_feed_slot_spec, owner); F(tsdb_feed_slot_spec, volumes);
    F(tsdb_feed_slot_spec, nvolumes); F(tsdb_feed_slot_spec, max_age_s); F(tsdb_feed_slot_spec, max_bytes);
    S(tsdb_feed_slot_vol_info);
    F(tsdb_feed_slot_vol_info, volume); F(tsdb_feed_slot_vol_info, state); F(tsdb_feed_slot_vol_info, inv_reason);
    F(tsdb_feed_slot_vol_info, check); F(tsdb_feed_slot_vol_info, feed_id); F(tsdb_feed_slot_vol_info, event);
    F(tsdb_feed_slot_vol_info, lag_events); F(tsdb_feed_slot_vol_info, lag_ms); F(tsdb_feed_slot_vol_info, held_bytes);
    S(tsdb_feed_slot_info);
    F(tsdb_feed_slot_info, name); F(tsdb_feed_slot_info, owner); F(tsdb_feed_slot_info, slot_id);
    F(tsdb_feed_slot_info, state); F(tsdb_feed_slot_info, flags); F(tsdb_feed_slot_info, inv_reason);
    F(tsdb_feed_slot_info, reserved); F(tsdb_feed_slot_info, max_age_s); F(tsdb_feed_slot_info, max_bytes);
    F(tsdb_feed_slot_info, vols); F(tsdb_feed_slot_info, nvols);
    /* enum and value-type widths the binding assumes */
    printf("enum %zu\n", sizeof(tsdb_type));
    /* the codes it passes: "type.FLOAT64 1" is ValueType.FLOAT64.code(), "unit.DAY 4" Unit.DAY.code(), "order.DESC 1",
     * and "kind.tsdb_bucket 2" is tsdb_struct_kind, the index of the struct in Native.ALL_STRUCTS */
#define E(prefix, name, value) printf(prefix "." #name " %d\n", (int)(value))
    E("type", FLOAT32, TSDB_FLOAT32); E("type", FLOAT64, TSDB_FLOAT64); E("type", INT64, TSDB_INT64);
    E("type", BOOL, TSDB_BOOL); E("type", STATE, TSDB_STATE); E("type", COUNTER, TSDB_COUNTER);
    E("unit", SECOND, TSDB_SECOND); E("unit", MINUTE, TSDB_MINUTE); E("unit", HOUR, TSDB_HOUR); E("unit", DAY, TSDB_DAY);
    E("unit", WEEK, TSDB_WEEK); E("unit", MONTH, TSDB_MONTH); E("unit", QUARTER, TSDB_QUARTER);
    E("unit", YEAR, TSDB_YEAR);
    E("order", ASC, TSDB_ASC); E("order", DESC, TSDB_DESC);
    E("twa", STEP, TSDB_TWA_STEP); E("twa", LINEAR, TSDB_TWA_LINEAR);
    E("kind", tsdb_options, TSDB_STRUCT_OPTIONS); E("kind", tsdb_values, TSDB_STRUCT_VALUES);
    E("kind", tsdb_bucket, TSDB_STRUCT_BUCKET); E("kind", tsdb_points, TSDB_STRUCT_POINTS);
    E("kind", tsdb_group, TSDB_STRUCT_GROUP); E("kind", tsdb_query_opts, TSDB_STRUCT_QUERY_OPTS);
    E("kind", tsdb_query_stats, TSDB_STRUCT_QUERY_STATS); E("kind", tsdb_stats, TSDB_STRUCT_STATS);
    E("kind", tsdb_part_info, TSDB_STRUCT_PART_INFO); E("kind", tsdb_spread_bucket, TSDB_STRUCT_SPREAD_BUCKET);
    E("kind", tsdb_twa_opts, TSDB_STRUCT_TWA_OPTS); E("kind", tsdb_twa_bucket, TSDB_STRUCT_TWA_BUCKET);
    E("kind", tsdb_multi_query, TSDB_STRUCT_MULTI_QUERY); E("kind", tsdb_series_result, TSDB_STRUCT_SERIES_RESULT);
    E("kind", tsdb_multi_opts, TSDB_STRUCT_MULTI_OPTS); E("kind", tsdb_latest_result, TSDB_STRUCT_LATEST);
    E("kind", tsdb_latest_opts, TSDB_STRUCT_LATEST_OPTS);
    E("kind", tsdb_value_filter, TSDB_STRUCT_VALUE_FILTER);
    E("kind", tsdb_first_last_bucket, TSDB_STRUCT_FIRST_LAST_BUCKET);
    E("kind", tsdb_resample_opts, TSDB_STRUCT_RESAMPLE_OPTS);
    E("filter", FLOAT, TSDB_FILTER_FLOAT); E("filter", INT, TSDB_FILTER_INT);
    E("resample", PREVIOUS, TSDB_RESAMPLE_PREVIOUS); E("resample", NEAREST, TSDB_RESAMPLE_NEAREST);
    E("resample", LINEAR, TSDB_RESAMPLE_LINEAR); E("resample", PCHIP, TSDB_RESAMPLE_PCHIP);
    E("resample", AKIMA, TSDB_RESAMPLE_AKIMA);
    E("multi", VALUES, TSDB_MULTI_VALUES); E("multi", BUCKETS, TSDB_MULTI_BUCKETS); E("multi", SPREAD, TSDB_MULTI_SPREAD);
    E("multi", TWA, TSDB_MULTI_TWA); E("multi", LTTB, TSDB_MULTI_LTTB);
    E("multi", FIRST_LAST, TSDB_MULTI_FIRST_LAST); E("multi", RESAMPLE, TSDB_MULTI_RESAMPLE);
    E("multi", TRIM_LO, TSDB_MULTI_TRIM_LO); E("multi", TRIM_HI, TSDB_MULTI_TRIM_HI);
    E("abi", VERSION, TSDB_ABI_VERSION);
    E("qopt", APPROXIMATE, TSDB_QOPT_APPROXIMATE);
    return 0;
}

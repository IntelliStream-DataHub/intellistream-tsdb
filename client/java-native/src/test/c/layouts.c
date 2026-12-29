/* SPDX-License-Identifier: Apache-2.0 */
#include "tsdb.h"
#include "tsdb_client.h"

#include <stddef.h>
#include <stdio.h>

#define S(T) printf("%s %zu\n", #T, sizeof(T))
#define F(T, f) printf("%s.%s %zu\n", #T, #f, offsetof(T, f))

int main(void)
{
    printf("enum %zu\n", sizeof(tsdb_type));

    S(tsdbc_options);
    F(tsdbc_options, user);
    F(tsdbc_options, password);
    F(tsdbc_options, password_file);
    F(tsdbc_options, connect_ms);
    F(tsdbc_options, require_auth);
    F(tsdbc_options, rdma);
    F(tsdbc_options, rdma_dev);
    F(tsdbc_options, rdma_poll_us);
    F(tsdbc_options, tls);
    F(tsdbc_options, tls_ca);
    F(tsdbc_options, tls_cert);
    F(tsdbc_options, tls_key);
    F(tsdbc_options, tls_sni);
    F(tsdbc_options, tls_min_version);
    F(tsdbc_options, tls_insecure_skip_verify);

    S(tsdb_values);
    F(tsdb_values, type);
    F(tsdb_values, values);
    F(tsdb_values, valid);

    S(tsdb_bucket);
    F(tsdb_bucket, start);
    F(tsdb_bucket, count);
    F(tsdb_bucket, sum);
    F(tsdb_bucket, min);
    F(tsdb_bucket, max);
    F(tsdb_bucket, isum);
    F(tsdb_bucket, imin);
    F(tsdb_bucket, imax);

    S(tsdb_points);
    F(tsdb_points, ts);
    F(tsdb_points, values);
    F(tsdb_points, n);
    F(tsdb_points, cap);

    S(tsdb_group);
    F(tsdb_group, unit);
    F(tsdb_group, count);
    F(tsdb_group, timezone);

    S(tsdb_value_filter);
    F(tsdb_value_filter, kind);
    F(tsdb_value_filter, min);
    F(tsdb_value_filter, max);
    F(tsdb_value_filter, imin);
    F(tsdb_value_filter, imax);

    S(tsdb_query_opts);
    F(tsdb_query_opts, order);
    F(tsdb_query_opts, limit);
    F(tsdb_query_opts, flags);
    F(tsdb_query_opts, filter);

    S(tsdb_query_stats);
    F(tsdb_query_stats, elapsed_s);
    F(tsdb_query_stats, rows);
    F(tsdb_query_stats, rows_decoded);
    F(tsdb_query_stats, rows_from_stats);
    F(tsdb_query_stats, memtable_rows);
    F(tsdb_query_stats, bytes);
    F(tsdb_query_stats, bytes_read);
    F(tsdb_query_stats, parts);
    F(tsdb_query_stats, granules);
    F(tsdb_query_stats, granules_from_stats);
    F(tsdb_query_stats, result_rows);
    F(tsdb_query_stats, max_abs_error);
    F(tsdb_query_stats, max_rel_error);
    F(tsdb_query_stats, lossy_flags);
    F(tsdb_query_stats, lossy_pad_);
    F(tsdb_query_stats, rows_from_summary);
    F(tsdb_query_stats, granules_from_summary);

    S(tsdb_stats);
    F(tsdb_stats, parts);
    F(tsdb_stats, partitions);
    F(tsdb_stats, rows);
    F(tsdb_stats, bytes);
    F(tsdb_stats, merges);
    F(tsdb_stats, merged_rows);
    F(tsdb_stats, passthrough_granules);
    F(tsdb_stats, memtable_rows);
    F(tsdb_stats, broken_parts);
    F(tsdb_stats, follow_errors);

    S(tsdb_latest_result);
    F(tsdb_latest_result, status);
    F(tsdb_latest_result, kind);
    F(tsdb_latest_result, type);
    F(tsdb_latest_result, ts);
    F(tsdb_latest_result, v);

    S(tsdb_latest_opts);
    F(tsdb_latest_opts, end);
    F(tsdb_latest_opts, ends);
    F(tsdb_latest_opts, with_nulls);
    F(tsdb_latest_opts, threads);

    S(tsdb_summary_policy);
    F(tsdb_summary_policy, summarize_after_ms);
    F(tsdb_summary_policy, interval_ms);

    S(tsdb_summary_rule);
    F(tsdb_summary_rule, id);
    F(tsdb_summary_rule, volume);
    F(tsdb_summary_rule, flags);
    F(tsdb_summary_rule, sel_kind);
    F(tsdb_summary_rule, first_id);
    F(tsdb_summary_rule, policy);
    F(tsdb_summary_rule, pattern);

    printf("rdma.OFF %d\n", TSDBC_RDMA_OFF);
    printf("rdma.AUTO %d\n", TSDBC_RDMA_AUTO);
    printf("rdma.ON %d\n", TSDBC_RDMA_ON);
    printf("order.ASC %d\n", TSDB_ASC);
    printf("order.DESC %d\n", TSDB_DESC);
    printf("type.FLOAT32 %d\n", TSDB_FLOAT32);
    printf("type.FLOAT64 %d\n", TSDB_FLOAT64);
    printf("type.INT64 %d\n", TSDB_INT64);
    printf("type.BOOL %d\n", TSDB_BOOL);
    printf("type.STATE %d\n", TSDB_STATE);
    printf("type.COUNTER %d\n", TSDB_COUNTER);
    printf("qopt.APPROXIMATE %d\n", TSDB_QOPT_APPROXIMATE);
    return 0;
}

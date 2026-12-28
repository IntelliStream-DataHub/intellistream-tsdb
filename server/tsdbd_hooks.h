/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Neutral server extension hooks for embedding libtsdbd_core.a.
 *
 * All callbacks are optional (NULL = no-op). When tsdbd_run() is invoked with
 * hooks == NULL (standard tsdbd), request hot paths pay zero hook overhead.
 */
#ifndef TSDBD_HOOKS_H
#define TSDBD_HOOKS_H

#include "auth.h"
#include "tsdb.h"
#include "../tools/cfg.h"

#include <getopt.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct tsdbd_start_info {
    tsdb *db;
    const char *dir;
    const char *state_dir;
    const char *cluster_id; /* cluster UUID hex, standalone DB ID hex, or fallback tag */
    uint32_t node_id;
    bool cluster_on;
    bool read_only;
    bool follow;
    bool no_auth;
    bool stats_enabled;
} tsdbd_start_info;

typedef struct tsdbd_req_info {
    uint64_t ts_ms;         /* request completion wall-clock time (ms since epoch) */
    uint64_t elapsed_us;    /* wall-clock elapsed microseconds */
    uint64_t bytes_read;
    uint64_t rows_decoded;
    uint64_t result_rows;
    uint64_t ingested_rows;
    uint64_t net_rx_bytes;
    uint64_t net_tx_bytes;
    const char *op_name;    /* static op name literal */
    const char *user;       /* authenticated principal name, or "" (valid only during on_req_done) */
    int32_t status;         /* 0 or negative TSDB_ERR_* */
    uint16_t tenant_slot;   /* tenants.h slot */
    uint8_t op;             /* TSDB_OP_* */
    bool forwarded;         /* true if executed as forwarded owner */
} tsdbd_req_info;

typedef struct tsdbd_admit_info {
    uint16_t tenant_slot;
    const char *user;
    uint8_t op;
    bool is_write;
    bool is_query;
    bool forwarded;
    uint32_t payload_len;
    uint32_t row_count;
} tsdbd_admit_info;

typedef struct tsdbd_hooks {
    const char *prog_name; /* program name for banners/errors; NULL -> "tsdbd" */

    /* Extra CLI options and .properties config keys (option val codes MUST be >= 0x200). */
    const struct option *extra_opts;
    size_t extra_nopts;
    const struct cfg_key *extra_keys;
    size_t extra_nkeys;
    /* Handle an option from extra_opts. Return 0 on success, or non-zero exit status (e.g. 2). */
    int (*on_opt)(void *ctx, int opt_val, const char *optarg);

    /* Lifecycle callbacks. */
    int (*on_open)(void *ctx, const tsdbd_start_info *info);
    int (*on_start)(void *ctx, const tsdbd_start_info *info);
    void (*on_closing)(void *ctx);
    void (*on_stop)(void *ctx);

    /* Fast-path toggle for request observation: when non-NULL and false (single relaxed load),
     * per-request observation counters and on_req_done() are skipped completely. */
    const atomic_bool *req_observe_flag;
    void (*on_req_done)(void *ctx, const tsdbd_req_info *info);

    /* Pre-request admission and completion hooks (optional; called on worker threads).
     * Return 0 to admit, or a negative TSDB_ERR_* rejection (DENIED, READONLY, UNAVAILABLE, INVALID, AUTH, STOPPED,
     * TOO_MANY_BUCKETS; any other non-zero return maps to DENIED so bodyless MOVED/PARTIAL never reach the wire).
     * If timeout_ms_out is written > 0 for a local query (QUERY_RAW, QUERY_VALUES, QUERY_LTTB, QUERY_RESAMPLE,
     * QUERY_MULTI, QUERY_LATEST), the 1-second event-loop tick sets cancel_running once elapsed >= timeout_ms (not adjusted for
     * event-loop stalls; single-series BUCKETS/BOUNDS/TWA and remote forwarded queries do not poll it). */
    int (*on_req_admit)(void *ctx, const tsdbd_admit_info *info, void **req_tok_out, uint32_t *timeout_ms_out);
    void (*on_req_exit)(void *ctx, void *req_tok, int rc);

    /* Connection authentication and close hooks (balanced when on_conn_auth returns 0; not called under --no-auth).
     * on_conn_auth runs on a worker thread (returns 0, or UNAVAILABLE/DENIED/AUTH; others map to UNAVAILABLE).
     * on_conn_close runs on the event-loop thread (conn_free) and MUST NOT block on I/O. */
    int (*on_conn_auth)(void *ctx, uint16_t tenant_slot, const char *user);
    void (*on_conn_close)(void *ctx, uint16_t tenant_slot);

    /* Optional external authentication provider (registered via auth_set_ext before auth_init). */
    const auth_ext_ops *ext_auth;

    void *ctx;
} tsdbd_hooks;

/* Entry point of libtsdbd_core.a (callable once per process). Standard tsdbd calls tsdbd_run(argc, argv, NULL). */
int tsdbd_run(int argc, char **argv, const tsdbd_hooks *hooks);

#endif

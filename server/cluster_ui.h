/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Single-page cluster & disk health monitoring UI (--metrics-ui; gateway cluster nodes only).
 * Serves the embedded HTML dashboard and lock-free / leaf-locked JSON snapshot for GET /api/cluster.
 */
#ifndef TSDBD_CLUSTER_UI_H
#define TSDBD_CLUSTER_UI_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>

#include "metrics.h"

struct cluster_ui_cfg {
    time_t start_time;
    const char *role; /* declared gateway role ("both" or "compute") */
    size_t (*margins)(metrics_margin **out);
    int (*vol_diverged)(uint32_t v);
    void (*peer_rdma)(metrics_peer_rdma *out);
    void (*pace)(metrics_pace *out);
    size_t (*fwd_peers)(metrics_fwd_peer *out, size_t cap);
    size_t (*chunk_peers)(metrics_chunk_peer *out, size_t cap);
};

/* Configure the gateway UI callbacks (call before metrics_start). */
void cluster_ui_init(const struct cluster_ui_cfg *cfg);

/* Returns the embedded single-page HTML dashboard and its byte length. */
const char *cluster_ui_html(size_t *len_out);

/* Renders a lock-free/leaf-locked JSON snapshot of cluster & disk health for GET /api/cluster.
 * Returns malloc'd UTF-8 JSON (caller frees) with byte length in *len_out, or NULL on OOM. */
char *cluster_ui_render_json(size_t *len_out);

#endif /* TSDBD_CLUSTER_UI_H */

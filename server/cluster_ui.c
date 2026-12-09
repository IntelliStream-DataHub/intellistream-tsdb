/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Gateway monitoring UI backend (--metrics-ui): embeds server/cluster_ui.html and renders the read-only
 * GET /api/cluster JSON snapshot strictly from lock-free and leaf-locked snapshots. Never blocks on disk
 * or network I/O, never takes db->lock, and never exposes secrets, usernames, or series/tenant names (A21).
 */
#define _GNU_SOURCE
#include "cluster_ui.h"

#include "cluster.h"
#include "creport.h"
#include "disks.h"
#include "margins.h"
#include "meta.h"

#include "cluster_ui_html.h"

#include <inttypes.h>
#include <math.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static struct cluster_ui_cfg g_ui_cfg;

void cluster_ui_init(const struct cluster_ui_cfg *cfg)
{
    if (cfg)
        g_ui_cfg = *cfg;
    else
        memset(&g_ui_cfg, 0, sizeof g_ui_cfg);
}

const char *cluster_ui_html(size_t *len_out)
{
    if (len_out)
        *len_out = cluster_ui_html_len;
    return (const char *)cluster_ui_html_data;
}

/* ---- growable JSON string builder ---- */

typedef struct {
    char *p;
    size_t len, cap;
    bool oom;
} jsb;

static void jsb_reserve(jsb *b, size_t need)
{
    if (b->oom || b->len + need + 1 <= b->cap)
        return;
    size_t cap = b->cap ? b->cap * 2 : 8192;
    while (cap < b->len + need + 1)
        cap *= 2;
    char *q = realloc(b->p, cap);
    if (!q) {
        b->oom = true;
        return;
    }
    b->p = q;
    b->cap = cap;
}

static void jsb_raw(jsb *b, const char *s, size_t n)
{
    if (b->oom || !n)
        return;
    jsb_reserve(b, n);
    if (b->oom)
        return;
    memcpy(b->p + b->len, s, n);
    b->len += n;
    b->p[b->len] = '\0';
}

static void jsb_lit(jsb *b, const char *s) { jsb_raw(b, s, strlen(s)); }

static void jsb_add(jsb *b, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void jsb_add(jsb *b, const char *fmt, ...)
{
    if (b->oom)
        return;
    for (;;) {
        va_list ap;
        va_start(ap, fmt);
        int n = vsnprintf(b->p ? b->p + b->len : NULL, b->cap ? b->cap - b->len : 0, fmt, ap);
        va_end(ap);
        if (n < 0) {
            b->oom = true;
            return;
        }
        if (b->p && (size_t)n < b->cap - b->len) {
            b->len += (size_t)n;
            return;
        }
        jsb_reserve(b, (size_t)n);
        if (b->oom)
            return;
    }
}

/* Strictly RFC 8259 JSON-escaped string (quotes, backslashes, and all control characters < 0x20). */
static void jsb_str(jsb *b, const char *s)
{
    if (!s)
        s = "";
    jsb_raw(b, "\"", 1);
    for (const unsigned char *p = (const unsigned char *)s; *p && !b->oom; p++) {
        unsigned char c = *p;
        if (c == '"')
            jsb_raw(b, "\\\"", 2);
        else if (c == '\\')
            jsb_raw(b, "\\\\", 2);
        else if (c == '\b')
            jsb_raw(b, "\\b", 2);
        else if (c == '\f')
            jsb_raw(b, "\\f", 2);
        else if (c == '\n')
            jsb_raw(b, "\\n", 2);
        else if (c == '\r')
            jsb_raw(b, "\\r", 2);
        else if (c == '\t')
            jsb_raw(b, "\\t", 2);
        else if (c < 0x20u) {
            char esc[8];
            snprintf(esc, sizeof esc, "\\u%04x", (unsigned)c);
            jsb_raw(b, esc, 6);
        } else {
            jsb_raw(b, (const char *)p, 1);
        }
    }
    jsb_raw(b, "\"", 1);
}

static void store_id_hex(const uint8_t id[16], char out[33])
{
    static const char hex[] = "0123456789abcdef";
    for (int i = 0; i < 16; i++) {
        out[i * 2] = hex[id[i] >> 4];
        out[i * 2 + 1] = hex[id[i] & 0xfu];
    }
    out[32] = '\0';
}

static const char *cluster_mode_name(uint8_t mode)
{
    switch (mode) {
    case CLUSTER_MODE_CORE: return "core";
    case CLUSTER_MODE_WATCH: return "watch";
    default: return "none";
    }
}

static const char *ui_raft_role_name(uint8_t mode, uint8_t role)
{
    if (mode != CLUSTER_MODE_CORE)
        return "none";
    switch (role) {
    case 0: return "follower";
    case 1: return "pre_candidate";
    case 2: return "candidate";
    case 3: return "leader";
    default: return "unknown";
    }
}

static const char *disk_uses_name(uint8_t uses)
{
    if ((uses & META_DISK_USE_ALL) == META_DISK_USE_ALL)
        return "log+chunk";
    if (uses & META_DISK_USE_LOG)
        return "log";
    if (uses & META_DISK_USE_CHUNK)
        return "chunk";
    return "none";
}

static const char *probe_state_name(int st)
{
    switch (st) {
    case TSDB_DOM_UP: return "up";
    case TSDB_DOM_DEGRADED: return "degraded";
    case TSDB_DOM_DOWN: return "down";
    case TSDB_DOM_RECOVERING: return "recovering";
    default: return "unknown";
    }
}

static bool id_in_u32_list(uint32_t id, const uint32_t *list, uint32_t n)
{
    for (uint32_t i = 0; i < n; i++)
        if (list[i] == id)
            return true;
    return false;
}

static const struct cluster_ui_member_hb *hb_find_member(const struct cluster_ui_hb_snap *hb, uint32_t id)
{
    if (!hb)
        return NULL;
    for (uint32_t i = 0; i < hb->nmembers; i++)
        if (hb->members[i].id == id)
            return &hb->members[i];
    return NULL;
}

static const struct cluster_ui_disk_hb *hb_find_disk(const struct cluster_ui_member_hb *hm, const uint8_t sid[16])
{
    if (!hm)
        return NULL;
    for (uint32_t i = 0; i < hm->ndisks; i++)
        if (memcmp(hm->disks[i].store_id, sid, 16) == 0)
            return &hm->disks[i];
    return NULL;
}

static const struct disk_info *local_find_disk(const struct disk_info *ld, int n, const uint8_t sid[16])
{
    for (int i = 0; i < n; i++)
        if (memcmp(ld[i].store_id, sid, 16) == 0)
            return &ld[i];
    return NULL;
}

static const struct disk_fill_snap *local_find_usage(const struct disk_fill_snap *lu, int n, const uint8_t sid[16])
{
    for (int i = 0; i < n; i++)
        if (memcmp(lu[i].store_id, sid, 16) == 0)
            return &lu[i];
    return NULL;
}

static const struct disk_iostat *local_find_iostat(const struct disk_iostat *li, int n, const uint8_t sid[16])
{
    for (int i = 0; i < n; i++)
        if (memcmp(li[i].store_id, sid, 16) == 0)
            return &li[i];
    return NULL;
}

static const metrics_margin *margin_find(const metrics_margin *mg, size_t nm, uint32_t vol)
{
    for (size_t i = 0; i < nm; i++)
        if (mg[i].vol == vol)
            return &mg[i];
    return NULL;
}

static uint64_t snap_sample_u64(const struct creport_snap_sample *s)
{
    if (s->val_kind == CREPORT_VAL_U64)
        return s->uval;
    if (s->val_kind == CREPORT_VAL_I64)
        return s->ival > 0 ? (uint64_t)s->ival : 0;
    return s->dval > 0.0 ? (uint64_t)s->dval : 0;
}

static bool snap_sample_has_label(const struct creport_snap_sample *s, const char *k, const char *v)
{
    for (uint8_t i = 0; i < s->nlabels; i++)
        if (strcmp(s->labels[i].key, k) == 0 && strcmp(s->labels[i].val, v) == 0)
            return true;
    return false;
}

/* Merged per-disk view for one member (committed metadata + live heartbeat + local self info). */
struct ui_disk_view {
    uint8_t store_id[16];
    uint8_t disk_class;
    uint8_t uses;
    uint8_t state;
    uint64_t size_bytes;
    uint64_t sync_us;
    uint8_t have_usage;
    uint8_t young_pct;
    uint8_t chunk_pct;
    uint64_t young_bytes;
    uint64_t chunk_bytes;
    uint64_t retained_bytes;
    uint64_t retired_bytes;
    uint64_t index_bytes;
    uint8_t fill_flags;
    uint8_t dev_flags;
    char path[PATH_MAX];
    int probe_state; /* -1: unknown */
    uint8_t have_iostat;
    uint64_t read_ops;
    uint64_t write_ops;
    uint64_t sync_ops;
    uint64_t read_bytes;
    uint64_t write_bytes;
    uint64_t read_wait_ns;
    uint64_t write_wait_ns;
    uint64_t sync_wait_ns;
    uint32_t active_reads;
    uint32_t active_writes;
    uint32_t queued_reads;
    uint32_t queued_writes;
};

static uint32_t collect_member_disks(const struct cluster_copy_member *m, const struct cluster_ui_member_hb *hm,
                                     bool is_self, const struct disk_info *local_disks, int nlocal_disks,
                                     const struct disk_fill_snap *local_usage, int nlocal_usage,
                                     const struct disk_iostat *local_iostat, int nlocal_iostat,
                                     struct ui_disk_view *out, uint32_t cap)
{
    uint32_t nd = 0;
    /* 1. Committed disks from metadata copy. */
    for (uint32_t i = 0; i < m->ndisks && nd < cap; i++) {
        const struct meta_disk *md = &m->disks[i];
        struct ui_disk_view *v = &out[nd++];
        memset(v, 0, sizeof *v);
        memcpy(v->store_id, md->store_id, 16);
        v->disk_class = md->disk_class;
        v->uses = md->uses;
        v->state = md->state;
        v->size_bytes = md->size_bytes;
        v->sync_us = md->sync_us;
        v->probe_state = -1;
    }
    /* 2. Any disks reported in live heartbeat not yet committed in metadata. */
    if (hm) {
        for (uint32_t i = 0; i < hm->ndisks && nd < cap; i++) {
            const struct cluster_ui_disk_hb *hd = &hm->disks[i];
            bool found = false;
            for (uint32_t j = 0; j < nd; j++) {
                if (memcmp(out[j].store_id, hd->store_id, 16) == 0) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                struct ui_disk_view *v = &out[nd++];
                memset(v, 0, sizeof *v);
                memcpy(v->store_id, hd->store_id, 16);
                v->disk_class = hd->disk_class;
                v->uses = hd->uses;
                v->state = hd->state;
                v->size_bytes = hd->size_bytes;
                v->sync_us = hd->sync_us;
                v->probe_state = -1;
            }
        }
    }
    /* 3. On self, include any local disks not yet committed or heartbeated. */
    if (is_self) {
        for (int i = 0; i < nlocal_disks && nd < cap; i++) {
            const struct disk_info *ld = &local_disks[i];
            bool found = false;
            for (uint32_t j = 0; j < nd; j++) {
                if (memcmp(out[j].store_id, ld->store_id, 16) == 0) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                struct ui_disk_view *v = &out[nd++];
                memset(v, 0, sizeof *v);
                memcpy(v->store_id, ld->store_id, 16);
                v->disk_class = (uint8_t)ld->disk_class;
                v->uses = ld->uses;
                v->state = ld->state;
                v->size_bytes = ld->size_bytes;
                v->probe_state = -1;
            }
        }
    }
    /* 4. Enrich each disk with live heartbeat metrics and (on self) local usage, path & probe. */
    for (uint32_t i = 0; i < nd; i++) {
        struct ui_disk_view *v = &out[i];
        const struct cluster_ui_disk_hb *hd = hb_find_disk(hm, v->store_id);
        if (hd) {
            /* Live local failure shows immediately unless metadata already marked OUT/DESTROYED. */
            if (v->state != META_STORE_DESTROYED && v->state != META_STORE_OUT && hd->state != META_STORE_UP)
                v->state = hd->state;
            if (hd->size_bytes)
                v->size_bytes = hd->size_bytes;
            if (hd->sync_us)
                v->sync_us = hd->sync_us;
            v->have_usage = hd->have_usage;
            v->fill_flags = hd->fill_flags;
            v->dev_flags = hd->dev_flags;
            v->young_pct = hd->young_fill_pct;
            v->chunk_pct = hd->chunk_fill_pct;
            v->young_bytes = hd->young_bytes;
            v->chunk_bytes = hd->chunk_bytes;
            v->retained_bytes = hd->retained_bytes;
            v->retired_bytes = hd->retired_bytes;
            v->index_bytes = hd->index_bytes;
            if (hd->have_iostat) {
                v->have_iostat = 1;
                v->read_ops = hd->read_ops;
                v->write_ops = hd->write_ops;
                v->sync_ops = hd->sync_ops;
                v->read_bytes = hd->read_bytes;
                v->write_bytes = hd->write_bytes;
                v->read_wait_ns = hd->read_wait_ns;
                v->write_wait_ns = hd->write_wait_ns;
                v->sync_wait_ns = hd->sync_wait_ns;
                v->active_reads = hd->active_reads;
                v->active_writes = hd->active_writes;
                v->queued_reads = hd->queued_reads;
                v->queued_writes = hd->queued_writes;
            }
        }
        if (is_self) {
            const struct disk_info *ld = local_find_disk(local_disks, nlocal_disks, v->store_id);
            if (ld) {
                snprintf(v->path, sizeof v->path, "%s", ld->path);
                if (v->state != META_STORE_DESTROYED && v->state != META_STORE_OUT && ld->state != META_STORE_UP)
                    v->state = ld->state;
                if (ld->size_bytes && !v->size_bytes)
                    v->size_bytes = ld->size_bytes;
                if (!v->have_usage && ld->have_usage) {
                    v->have_usage = 1;
                    v->young_pct = ld->young_fill_pct;
                    v->chunk_pct = ld->chunk_fill_pct;
                    v->fill_flags = ld->fill_flags;
                    v->young_bytes = ld->young_used_bytes;
                }
            }
            const struct disk_fill_snap *lu = local_find_usage(local_usage, nlocal_usage, v->store_id);
            if (lu && !lu->retired && !v->have_usage) {
                v->have_usage = 1;
                v->fill_flags = lu->fill_flags;
                v->young_pct = lu->young_fill_pct;
                v->chunk_pct = lu->chunk_fill_pct;
                if (lu->size_bytes)
                    v->size_bytes = lu->size_bytes;
                v->young_bytes = lu->young_data_bytes + lu->retained_bytes + lu->retired_bytes + lu->local_bytes +
                                 lu->index_bytes;
                v->chunk_bytes = lu->chunk_bytes;
                v->retained_bytes = lu->retained_bytes;
                v->retired_bytes = lu->retired_bytes;
                v->index_bytes = lu->index_bytes;
            }
            const struct disk_iostat *li = local_find_iostat(local_iostat, nlocal_iostat, v->store_id);
            if (li) {
                v->have_iostat = 1;
                v->read_ops = li->read_ops;
                v->write_ops = li->write_ops;
                v->sync_ops = li->sync_ops;
                v->read_bytes = li->read_bytes;
                v->write_bytes = li->write_bytes;
                v->read_wait_ns = li->read_wait_ns;
                v->write_wait_ns = li->write_wait_ns;
                v->sync_wait_ns = li->sync_wait_ns;
                v->active_reads = li->active_reads;
                v->active_writes = li->active_writes;
                v->queued_reads = li->queued_reads;
                v->queued_writes = li->queued_writes;
            }
            tsdb_domain_info di;
            if (disk_probe_info_by_store(v->store_id, &di) == 0)
                v->probe_state = di.state;
        }
    }
    return nd;
}

enum { UI_HEALTH_OK = 0, UI_HEALTH_WARN = 1, UI_HEALTH_DEGRADED = 2, UI_HEALTH_CRITICAL = 3 };

static const char *health_name(int h)
{
    switch (h) {
    case UI_HEALTH_WARN: return "warn";
    case UI_HEALTH_DEGRADED: return "degraded";
    case UI_HEALTH_CRITICAL: return "critical";
    default: return "ok";
    }
}

#define UI_WARNINGS_MAX 64
struct ui_warnings {
    char items[UI_WARNINGS_MAX][160];
    uint32_t n;
    uint32_t dropped;
    int health;
};

static void ui_warn_add(struct ui_warnings *w, int sev, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static void ui_warn_add(struct ui_warnings *w, int sev, const char *fmt, ...)
{
    if (sev > w->health)
        w->health = sev;
    if (w->n >= UI_WARNINGS_MAX) {
        w->dropped++;
        return;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(w->items[w->n], sizeof w->items[w->n], fmt, ap);
    va_end(ap);
    w->n++;
}

char *cluster_ui_render_json(size_t *len_out)
{
    if (len_out)
        *len_out = 0;

    const struct cluster_copy *cp = cluster_copy_get();
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    const struct cluster_ui_hb_snap *hb = cluster_ui_hb_get();

    struct disk_info *local_disks = calloc(DISKS_MAX, sizeof *local_disks);
    struct disk_fill_snap *local_usage = calloc(DISKS_MAX, sizeof *local_usage);
    struct disk_iostat *local_iostat = calloc(DISKS_MAX, sizeof *local_iostat);
    struct ui_disk_view *dviews = calloc(DISKS_MAX, sizeof *dviews);
    if (!local_disks || !local_usage || !local_iostat || !dviews) {
        free(local_disks);
        free(local_usage);
        free(local_iostat);
        free(dviews);
        cluster_ui_hb_free(hb);
        cluster_copy_put(cp);
        return NULL;
    }
    int nlocal_disks = disks_list(local_disks, DISKS_MAX);
    int nlocal_usage = disks_usage_snapshot(local_usage, DISKS_MAX);
    int nlocal_iostat = disks_iostat_snapshot(local_iostat, DISKS_MAX);

    metrics_margin *mg = NULL;
    size_t nm = 0;
    if (g_ui_cfg.margins) {
        size_t r = g_ui_cfg.margins(&mg);
        if (r != (size_t)-1)
            nm = r;
        else
            mg = NULL;
    }

    metrics_peer_rdma rd;
    memset(&rd, 0, sizeof rd);
    if (g_ui_cfg.peer_rdma)
        g_ui_cfg.peer_rdma(&rd);

    metrics_pace pc;
    memset(&pc, 0, sizeof pc);
    if (g_ui_cfg.pace)
        g_ui_cfg.pace(&pc);

    uint64_t local_scrub_damaged = 0, local_scrub_repaired = 0, local_repair_queued = 0, local_auto_resets = 0;
    struct creport_snap *cs = creport_snap_take();
    if (cs) {
        for (size_t i = 0; i < cs->nfamilies; i++) {
            const struct creport_snap_family *f = &cs->families[i];
            if (strcmp(f->name, "tsdb_young_scrub_damaged_total") == 0 ||
                strcmp(f->name, "tsdb_chunk_scrub_damaged_total") == 0) {
                for (size_t j = 0; j < f->nsamples; j++)
                    local_scrub_damaged += snap_sample_u64(&f->samples[j]);
            } else if (strcmp(f->name, "tsdb_chunk_repairs_total") == 0) {
                for (size_t j = 0; j < f->nsamples; j++)
                    if (snap_sample_has_label(&f->samples[j], "result", "repaired"))
                        local_scrub_repaired += snap_sample_u64(&f->samples[j]);
            } else if (strcmp(f->name, "tsdb_chunk_repair_queue_depth") == 0) {
                for (size_t j = 0; j < f->nsamples; j++)
                    local_repair_queued += snap_sample_u64(&f->samples[j]);
            } else if (strcmp(f->name, "tsdb_cluster_auto_resets_total") == 0) {
                for (size_t j = 0; j < f->nsamples; j++)
                    local_auto_resets += snap_sample_u64(&f->samples[j]);
            }
        }
        creport_snap_free(cs);
    }

    uint32_t self_id = cp ? cp->self : 0;
    if (!self_id) {
        uint8_t cu[16];
        (void)cluster_self_id(cu, &self_id);
    }
    int builds_mixed = cluster_builds_mixed();
    uint32_t cver = cluster_version();
    uint32_t warn_pct = (cp && cp->young_warn_pct) ? cp->young_warn_pct : 75;
    uint32_t move_pct = (cp && cp->young_move_pct) ? cp->young_move_pct : 80;
    uint32_t high_pct = (cp && cp->young_high_pct) ? cp->young_high_pct : 90;

    /* ---- Compute health & active warnings ---- */
    struct ui_warnings warn;
    memset(&warn, 0, sizeof warn);

    if (cp && !cm.raft_quorum)
        ui_warn_add(&warn, UI_HEALTH_CRITICAL, "Metadata Raft quorum lost");
    if (builds_mixed)
        ui_warn_add(&warn, UI_HEALTH_WARN, "Cluster members are running mixed builds");

    if (cp) {
        for (uint32_t i = 0; i < cp->nmembers; i++) {
            const struct cluster_copy_member *m = &cp->members[i];
            const struct cluster_ui_member_hb *hm = hb_find_member(hb, m->id);
            if (m->state == META_DOWN)
                ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Node %" PRIu32 " is DOWN (%s)", m->id,
                            meta_down_reason_name(m->down_reason));
            else if (m->state == META_OUT)
                ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " is OUT", m->id);
            else if (m->state == META_DRAINING)
                ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " is DRAINING", m->id);
            if (hm) {
                if (hm->failstop)
                    ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Node %" PRIu32 " reported fail-stop", m->id);
                if (hm->allow_shared_device)
                    ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " has --allow-shared-device enabled", m->id);
                if (hm->drain_no_space)
                    ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Node %" PRIu32 " disk drain stopped (no space)", m->id);
                if (hm->class_mismatches > 0)
                    ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " reported %" PRIu32 " disk class mismatch(es)",
                                m->id, hm->class_mismatches);
            }
            uint32_t nd = collect_member_disks(m, hm, m->id == self_id, local_disks, nlocal_disks, local_usage,
                                               nlocal_usage, local_iostat, nlocal_iostat, dviews, DISKS_MAX);
            for (uint32_t d = 0; d < nd; d++) {
                const struct ui_disk_view *dv = &dviews[d];
                char sid[33];
                store_id_hex(dv->store_id, sid);
                if (dv->state == META_STORE_DOWN || dv->probe_state == TSDB_DOM_DOWN)
                    ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Node %" PRIu32 " disk %.8s (%s) is DOWN", m->id, sid,
                                meta_disk_class_name(dv->disk_class));
                else if (dv->state == META_STORE_OUT)
                    ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " disk %.8s (%s) is OUT", m->id, sid,
                                meta_disk_class_name(dv->disk_class));
                else if (dv->probe_state == TSDB_DOM_DEGRADED)
                    ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " disk %.8s probe is DEGRADED", m->id, sid);
                if (dv->state == META_STORE_UP) {
                    if ((dv->fill_flags & (HBS_DISK_F_FULL | HBS_DISK_F_CHUNK_FULL)) ||
                        (dv->have_usage && dv->young_pct >= high_pct))
                        ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Node %" PRIu32 " disk %.8s is FULL (young %u%%, chunk %u%%)",
                                    m->id, sid, (unsigned)dv->young_pct, (unsigned)dv->chunk_pct);
                    else if ((dv->fill_flags & HBS_DISK_F_MOVE) || (dv->have_usage && dv->young_pct >= move_pct))
                        ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " disk %.8s above move mark (%u%%)", m->id, sid,
                                    (unsigned)dv->young_pct);
                    else if ((dv->fill_flags & HBS_DISK_F_WARN) || (dv->have_usage && dv->young_pct >= warn_pct))
                        ui_warn_add(&warn, UI_HEALTH_WARN, "Node %" PRIu32 " disk %.8s above warn mark (%u%%)", m->id, sid,
                                    (unsigned)dv->young_pct);
                }
            }
        }
        for (uint32_t i = 0; i < cp->nvolumes; i++) {
            const struct cluster_copy_vol *v = &cp->volumes[i];
            const metrics_margin *vm = margin_find(mg, nm, v->number);
            int div = g_ui_cfg.vol_diverged ? g_ui_cfg.vol_diverged(v->number) : 0;
            bool mixed = cluster_copy_stripe_mixed(cp, v) != 0;
            if (div)
                ui_warn_add(&warn, UI_HEALTH_CRITICAL, "Volume %s (#%" PRIu32 ") is DIVERGED", v->name, v->number);
            if (vm) {
                if (vm->tier == MARGIN_TIER_LOST || vm->tier == MARGIN_TIER_CORRUPT)
                    ui_warn_add(&warn, UI_HEALTH_CRITICAL, "Volume %s (#%" PRIu32 ") settled tier is %s", v->name,
                                v->number, margin_tier_name(vm->tier));
                else if (vm->tier == MARGIN_TIER_UNAVAILABLE)
                    ui_warn_add(&warn, UI_HEALTH_CRITICAL, "Volume %s (#%" PRIu32 ") settled tier is unavailable",
                                v->name, v->number);
                else if (vm->tier == MARGIN_TIER_OK && vm->settled <= 0)
                    ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Volume %s (#%" PRIu32 ") settled margin is %d", v->name,
                                v->number, vm->settled);
                if (!vm->young_na) {
                    if (vm->young < 0 || v->nisr < v->min_isr)
                        ui_warn_add(&warn, UI_HEALTH_CRITICAL,
                                    "Volume %s (#%" PRIu32 ") ISR %" PRIu32 " below min_isr %" PRIu32, v->name,
                                    v->number, v->nisr, v->min_isr);
                    else if (vm->young == 0 && v->nrep > 1)
                        ui_warn_add(&warn, UI_HEALTH_DEGRADED, "Volume %s (#%" PRIu32 ") young margin is 0", v->name,
                                    v->number);
                    else if (v->nisr < v->nrep)
                        ui_warn_add(&warn, UI_HEALTH_DEGRADED,
                                    "Volume %s (#%" PRIu32 ") ISR degraded (%" PRIu32 "/%" PRIu32 ")", v->name,
                                    v->number, v->nisr, v->nrep);
                }
            }
            if (v->redundancy == META_RED_EC) {
                uint32_t filling = 0;
                for (uint32_t p = 0; p < v->nstripe; p++)
                    if (v->stripe_pos[p].state == META_STRIPE_FILLING)
                        filling++;
                if (filling > 0)
                    ui_warn_add(&warn, UI_HEALTH_DEGRADED,
                                "Volume %s (#%" PRIu32 ") has %" PRIu32 " stripe position(s) filling", v->name,
                                v->number, filling);
            }
            if (mixed)
                ui_warn_add(&warn, UI_HEALTH_WARN, "Volume %s (#%" PRIu32 ") stripe spans mixed disk classes", v->name,
                            v->number);
            if (v->gc_suspended)
                ui_warn_add(&warn, UI_HEALTH_WARN, "Volume %s (#%" PRIu32 ") EC orphan GC is suspended", v->name,
                            v->number);
        }
    }

    /* ---- Render JSON ---- */
    jsb b = {0};
    struct timespec now_ts;
    clock_gettime(CLOCK_REALTIME, &now_ts);
    time_t now_t = now_ts.tv_sec;
    uint64_t ts_ms = (uint64_t)now_ts.tv_sec * 1000ull + (uint64_t)now_ts.tv_nsec / 1000000ull;
    uint64_t uptime_s = (g_ui_cfg.start_time > 0 && now_t >= g_ui_cfg.start_time) ? (uint64_t)(now_t - g_ui_cfg.start_time) : 0;

    jsb_lit(&b, "{\"cluster\":{");
    jsb_add(&b, "\"self_id\":%" PRIu32 ",\"role\":", self_id);
    jsb_str(&b, g_ui_cfg.role ? g_ui_cfg.role : "both");
    jsb_add(&b, ",\"version\":%" PRIu32 ",\"applied\":%" PRIu64 ",\"applied_term\":%" PRIu64 ",\"mode\":",
            cver, cp ? cp->applied : cm.raft_applied, cp ? cp->applied_term : cm.raft_term);
    jsb_str(&b, cluster_mode_name(cm.mode));
    jsb_lit(&b, ",\"raft_role\":");
    jsb_str(&b, ui_raft_role_name(cm.mode, cm.raft_role));
    jsb_add(&b, ",\"raft_leader\":%" PRIu32 ",\"quorum\":%s,\"voters\":[", cm.raft_leader_id,
            cm.raft_quorum ? "true" : "false");
    for (uint32_t i = 0; i < cm.nvoters; i++)
        jsb_add(&b, "%s%" PRIu32, i ? "," : "", cm.voters[i]);
    jsb_lit(&b, "],\"learners\":[");
    for (uint32_t i = 0; i < cm.nlearners; i++)
        jsb_add(&b, "%s%" PRIu32, i ? "," : "", cm.learners[i]);
    jsb_lit(&b, "],\"hb_scope\":");
    jsb_str(&b, (hb && hb->scope == 2) ? "cluster" : "self_only");
    jsb_lit(&b, ",\"health\":");
    jsb_str(&b, health_name(warn.health));
    jsb_lit(&b, ",\"warnings\":[");
    for (uint32_t i = 0; i < warn.n; i++) {
        if (i)
            jsb_lit(&b, ",");
        jsb_str(&b, warn.items[i]);
    }
    if (warn.dropped > 0) {
        char more[64];
        snprintf(more, sizeof more, "... and %" PRIu32 " more warning(s)", warn.dropped);
        if (warn.n)
            jsb_lit(&b, ",");
        jsb_str(&b, more);
    }
    jsb_add(&b, "],\"settings\":{\"young_warn_pct\":%" PRIu32 ",\"young_move_pct\":%" PRIu32
                ",\"young_high_pct\":%" PRIu32 ",\"disk_stall_s\":%" PRIu32 ",\"rebuild_mb_s\":%" PRIu32
                ",\"balance_mb_s\":%" PRIu32 ",\"scrub_days\":%" PRIu32 ",\"log_on_hdd\":%s},"
                "\"uptime_s\":%" PRIu64 ",\"ts_ms\":%" PRIu64 ",\"builds_mixed\":%s}",
            warn_pct, move_pct, high_pct,
            cp ? cp->disk_stall_s : 10u,
            cp ? cp->rebuild_mb_s : 200u,
            cp ? cp->balance_mb_s : 0u,
            cp ? cp->scrub_days : 14u,
            (cp && cp->log_on_hdd) ? "true" : "false",
            uptime_s, ts_ms, builds_mixed ? "true" : "false");

    /* ---- nodes[] ---- */
    jsb_lit(&b, ",\"nodes\":[");
    for (uint32_t i = 0; cp && i < cp->nmembers; i++) {
        const struct cluster_copy_member *m = &cp->members[i];
        const struct cluster_ui_member_hb *hm = hb_find_member(hb, m->id);
        struct cluster_build_info bi;
        int have_bi = cluster_member_build(m->id, &bi);
        bool no_volumes = !(m->flags & META_MF_VOLUMES_OK);
        bool is_gw = cluster_member_is_gateway(m);
        bool is_voter = id_in_u32_list(m->id, cm.voters, cm.nvoters);
        bool is_learner = id_in_u32_list(m->id, cm.learners, cm.nlearners);

        if (i)
            jsb_lit(&b, ",");
        jsb_add(&b, "{\"id\":%" PRIu32 ",\"state\":", m->id);
        jsb_str(&b, meta_member_state_name(m->state));
        jsb_lit(&b, ",\"role\":");
        jsb_str(&b, no_volumes ? "coordinator" : meta_role_name(m->role));
        jsb_lit(&b, ",\"capability\":");
        jsb_str(&b, meta_cap_name(m->capability));
        jsb_add(&b, ",\"gateway\":%s,\"voter\":%s,\"learner\":%s,\"addr\":",
                is_gw ? "true" : "false", is_voter ? "true" : "false", is_learner ? "true" : "false");
        jsb_str(&b, m->addr);
        jsb_lit(&b, ",\"peer\":");
        jsb_str(&b, m->peer);
        jsb_lit(&b, ",\"rack\":");
        jsb_str(&b, m->rack);
        jsb_lit(&b, ",\"power_feed\":");
        jsb_str(&b, m->power_feed);
        jsb_add(&b, ",\"incarnation\":%" PRIu64 ",\"down_reason\":", m->incarnation);
        jsb_str(&b, meta_down_reason_name(m->down_reason));
        jsb_add(&b, ",\"down_since_ms\":%" PRIu64 ",\"hold_until_ms\":%" PRIu64 ",\"replaced_by\":%" PRIu32
                    ",\"heard_age_ms\":",
                m->down_since_ms, m->hold_until_ms, m->replaced_by);
        if (hm && hm->heard_age_ms != UINT64_MAX)
            jsb_add(&b, "%" PRIu64, hm->heard_age_ms);
        else
            jsb_lit(&b, "null");
        jsb_add(&b, ",\"opening\":%s,\"failstop\":%s,\"allow_shared_device\":%s,\"drain_no_space\":%s,"
                    "\"class_mismatches\":%" PRIu32 ",\"build\":",
                (hm && hm->opening) ? "true" : "false",
                (hm && hm->failstop) ? "true" : "false",
                (hm && hm->allow_shared_device) ? "true" : "false",
                (hm && hm->drain_no_space) ? "true" : "false",
                hm ? hm->class_mismatches : 0u);
        jsb_str(&b, have_bi ? bi.build : "");
        jsb_lit(&b, ",\"disks\":[");

        bool is_self = (m->id == self_id);
        uint32_t nd = collect_member_disks(m, hm, is_self, local_disks, nlocal_disks, local_usage, nlocal_usage,
                                           local_iostat, nlocal_iostat, dviews, DISKS_MAX);
        for (uint32_t d = 0; d < nd; d++) {
            const struct ui_disk_view *dv = &dviews[d];
            char sid[33];
            store_id_hex(dv->store_id, sid);
            if (d)
                jsb_lit(&b, ",");
            jsb_lit(&b, "{\"store_id\":");
            jsb_str(&b, sid);
            jsb_lit(&b, ",\"class\":");
            jsb_str(&b, meta_disk_class_name(dv->disk_class));
            jsb_lit(&b, ",\"uses\":");
            jsb_str(&b, disk_uses_name(dv->uses));
            jsb_lit(&b, ",\"state\":");
            jsb_str(&b, meta_store_state_name(dv->state));
            jsb_add(&b, ",\"size_bytes\":%" PRIu64 ",\"sync_us\":%" PRIu64 ",\"have_usage\":%s,"
                        "\"young_pct\":%u,\"chunk_pct\":%u,\"young_bytes\":%" PRIu64 ",\"chunk_bytes\":%" PRIu64
                        ",\"retained_bytes\":%" PRIu64 ",\"retired_bytes\":%" PRIu64 ",\"index_bytes\":%" PRIu64
                        ",\"fill_flags\":%u,\"dev_flags\":%u,\"path\":",
                    dv->size_bytes, dv->sync_us, dv->have_usage ? "true" : "false",
                    (unsigned)dv->young_pct, (unsigned)dv->chunk_pct,
                    dv->young_bytes, dv->chunk_bytes, dv->retained_bytes, dv->retired_bytes, dv->index_bytes,
                    (unsigned)dv->fill_flags, (unsigned)dv->dev_flags);
            jsb_str(&b, dv->path);
            jsb_lit(&b, ",\"probe\":");
            jsb_str(&b, probe_state_name(dv->probe_state));
            if (dv->have_iostat) {
                jsb_add(&b,
                        ",\"iostat\":{\"read_ops\":%" PRIu64 ",\"write_ops\":%" PRIu64 ",\"sync_ops\":%" PRIu64
                        ",\"read_bytes\":%" PRIu64 ",\"write_bytes\":%" PRIu64 ",\"read_wait_ns\":%" PRIu64
                        ",\"write_wait_ns\":%" PRIu64 ",\"sync_wait_ns\":%" PRIu64 ",\"active_reads\":%" PRIu32
                        ",\"active_writes\":%" PRIu32 ",\"queued_reads\":%" PRIu32 ",\"queued_writes\":%" PRIu32 "}",
                        dv->read_ops, dv->write_ops, dv->sync_ops, dv->read_bytes, dv->write_bytes, dv->read_wait_ns,
                        dv->write_wait_ns, dv->sync_wait_ns, dv->active_reads, dv->active_writes, dv->queued_reads,
                        dv->queued_writes);
            } else {
                jsb_lit(&b, ",\"iostat\":null");
            }
            jsb_lit(&b, "}");
        }
        jsb_lit(&b, "]}");
    }
    jsb_lit(&b, "]");

    /* ---- volumes[] ---- */
    jsb_lit(&b, ",\"volumes\":[");
    for (uint32_t i = 0; cp && i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        const metrics_margin *vm = margin_find(mg, nm, v->number);
        bool mixed = cluster_copy_stripe_mixed(cp, v) != 0;
        bool div = g_ui_cfg.vol_diverged ? (g_ui_cfg.vol_diverged(v->number) != 0) : false;

        if (i)
            jsb_lit(&b, ",");
        jsb_add(&b, "{\"number\":%" PRIu32 ",\"name\":", v->number);
        jsb_str(&b, v->name);
        jsb_lit(&b, ",\"redundancy\":");
        jsb_str(&b, v->redundancy == META_RED_EC ? "ec" : "replicas");
        jsb_add(&b, ",\"ec_k\":%u,\"ec_m\":%u,\"leader\":%" PRIu32 ",\"epoch\":%" PRIu64
                    ",\"nrep\":%" PRIu32 ",\"nisr\":%" PRIu32 ",\"min_isr\":%" PRIu32 ",\"rep\":[",
                (unsigned)v->ec_k, (unsigned)v->ec_m, v->leader, v->epoch, v->nrep, v->nisr, v->min_isr);
        for (uint32_t r = 0; r < v->nrep; r++) {
            bool in_isr = id_in_u32_list(v->rep[r].node, v->isr, v->nisr);
            jsb_add(&b, "%s{\"node\":%" PRIu32 ",\"in_isr\":%s,\"learner\":%s,\"replaces\":%" PRIu32 "}",
                    r ? "," : "", v->rep[r].node, in_isr ? "true" : "false",
                    v->rep[r].learner ? "true" : "false", v->rep[r].replaces);
        }
        jsb_add(&b, "],\"nstripe\":%" PRIu32 ",\"stripe\":[", v->nstripe);
        for (uint32_t p = 0; p < v->nstripe; p++) {
            jsb_add(&b, "%s{\"pos\":%" PRIu32 ",\"node\":%" PRIu32 ",\"state\":", p ? "," : "", p, v->stripe[p]);
            jsb_str(&b, meta_stripe_state_name(v->stripe_pos[p].state));
            jsb_add(&b, ",\"prev\":%" PRIu32 "}", v->stripe_pos[p].prev);
        }
        jsb_lit(&b, "],\"young_margin\":");
        if (vm && !vm->young_na)
            jsb_add(&b, "%d", vm->young);
        else if (!vm && v->kind == META_VOL_REPLICATED)
            jsb_add(&b, "%d", (int)v->nisr - 1);
        else
            jsb_lit(&b, "null");
        jsb_lit(&b, ",\"settled_margin\":");
        if (vm && vm->tier != MARGIN_TIER_NONE)
            jsb_add(&b, "%d", vm->settled);
        else
            jsb_lit(&b, "null");
        jsb_lit(&b, ",\"tier\":");
        jsb_str(&b, vm ? margin_tier_name(vm->tier) : "none");
        jsb_add(&b, ",\"mixed_class\":%s,\"diverged\":%s,\"gc_suspended\":%s,\"conv\":",
                mixed ? "true" : "false", div ? "true" : "false", v->gc_suspended ? "true" : "false");
        if (v->conv.phase != META_CONV_NONE) {
            jsb_lit(&b, "{\"phase\":");
            jsb_str(&b, meta_conv_phase_name(v->conv.phase));
            jsb_lit(&b, ",\"target_redundancy\":");
            jsb_str(&b, v->conv.target_redundancy == META_RED_EC ? "ec" : "replicas");
            jsb_add(&b, ",\"target_k\":%u,\"target_m\":%u,\"target_replicas\":%" PRIu32 "}",
                    (unsigned)v->conv.target_k, (unsigned)v->conv.target_m, v->conv.target_replicas);
        } else {
            jsb_lit(&b, "null");
        }
        jsb_lit(&b, "}");
    }
    jsb_lit(&b, "]");

    /* ---- transport ---- */
    static const char *const kname[METRICS_PL_NKINDS] = {"meta", "log", "bulk", "fwd", "fwdq", "snap", "chunk",
                                                         "chunkb", "chunkr"};
    uint64_t tcp_total = 0, rdma_total = 0, fb_total = 0;
    for (int k = 1; k < METRICS_PL_NKINDS; k++) {
        tcp_total += rd.up[k][0];
        rdma_total += rd.up[k][1];
    }
    for (int r = 0; r < METRICS_RDMA_FB_MAX; r++)
        fb_total += rd.fallbacks[r];
    const char *rmode = rd.mode == METRICS_RDMA_ON ? "on" : rd.mode == METRICS_RDMA_AUTO ? "auto" : "off";
    const char *cmode = rd.client_mode == METRICS_RDMA_ON ? "on" : rd.client_mode == METRICS_RDMA_AUTO ? "auto" : "off";
    bool configured = rd.compiled && rd.mode != METRICS_RDMA_OFF;
    const char *rsetup = !configured ? "none" : (rd.cm_active || (rd.npools == 0 && rd.cm_configured)) ? "rdma_cm" : "verbs";
    const char *rll = rd.link_layer == 1 ? "IB" : rd.link_layer == 2 ? "RoCE" : "";
    jsb_add(&b, ",\"transport\":{\"peer_rdma\":{\"configured\":%s,\"mode\":", configured ? "true" : "false");
    jsb_str(&b, rmode);
    jsb_lit(&b, ",\"setup\":");
    jsb_str(&b, rsetup);
    jsb_add(&b, ",\"cm_configured\":%s,\"cm_active\":%s,\"npools\":%d,\"ready\":%s,\"pool_mb\":%" PRIu64
                ",\"compiled\":%s,\"cm_compiled\":%s,\"mtu\":%" PRIu32 ",\"link_layer\":",
            rd.cm_configured ? "true" : "false", rd.cm_active ? "true" : "false", rd.npools,
            rd.npools > 0 ? "true" : "false", rd.pool_mb, rd.compiled ? "true" : "false",
            rd.cm_compiled ? "true" : "false", rd.mtu);
    jsb_str(&b, rll);
    jsb_lit(&b, ",\"client_mode\":");
    jsb_str(&b, cmode);
    jsb_lit(&b, ",\"devices\":");
    jsb_str(&b, rd.devices);
    jsb_add(&b, ",\"tcp_links\":%" PRIu64 ",\"rdma_links\":%" PRIu64
                ",\"fallbacks\":%" PRIu64 ",\"credit_stalls\":%" PRIu64 ",\"rnr_retries\":%" PRIu64
                ",\"qp_errors\":%" PRIu64 ",\"by_kind\":{",
            tcp_total, rdma_total, fb_total, rd.credit_stalls, rd.rnr_retries, rd.qp_errors);
    for (int k = 1; k < METRICS_PL_NKINDS; k++) {
        jsb_add(&b, "%s\"%s\":{\"tcp\":%" PRIu64 ",\"rdma\":%" PRIu64 "}",
                k > 1 ? "," : "", kname[k], rd.up[k][0], rd.up[k][1]);
    }
    jsb_add(&b, "}},\"pace\":{\"send_bytes_s\":%" PRIu64 ",\"recv_bytes_s\":%" PRIu64 ",\"halved\":%s}}",
            pc.rate_bytes_s[0], pc.rate_bytes_s[1], pc.halved ? "true" : "false");

    /* ---- latency (local query/WAL histograms + per-peer RTT, forwarded hop, and chunk read) ---- */
    {
        uint64_t q_cum[METRICS_HIST_BUCKETS], w_cum[METRICS_HIST_BUCKETS];
        metrics_p99_snapshot(q_cum, w_cum);
        uint64_t q_cnt = 0, w_cnt = 0;
        for (int i = 0; i < METRICS_HIST_BUCKETS; i++) {
            q_cnt += q_cum[i];
            w_cnt += w_cum[i];
        }
        double qp50 = metrics_hist_quantile(q_cum, 0.50) * 1000.0;
        double qp95 = metrics_hist_quantile(q_cum, 0.95) * 1000.0;
        double qp99 = metrics_hist_quantile(q_cum, 0.99) * 1000.0;
        double wp50 = metrics_hist_quantile(w_cum, 0.50) * 1000.0;
        double wp95 = metrics_hist_quantile(w_cum, 0.95) * 1000.0;
        double wp99 = metrics_hist_quantile(w_cum, 0.99) * 1000.0;
        if (!isfinite(qp50)) qp50 = 0.0;
        if (!isfinite(qp95)) qp95 = 0.0;
        if (!isfinite(qp99)) qp99 = 0.0;
        if (!isfinite(wp50)) wp50 = 0.0;
        if (!isfinite(wp95)) wp95 = 0.0;
        if (!isfinite(wp99)) wp99 = 0.0;

        jsb_add(&b, ",\"latency\":{\"query\":{\"count\":%" PRIu64 ",\"p50_ms\":%.3f,\"p95_ms\":%.3f,\"p99_ms\":%.3f,"
                    "\"buckets\":[",
                q_cnt, qp50, qp95, qp99);
        for (int i = 0; i < METRICS_HIST_BUCKETS; i++)
            jsb_add(&b, "%s%" PRIu64, i ? "," : "", q_cum[i]);
        jsb_add(&b, "]},\"wal_sync\":{\"count\":%" PRIu64 ",\"p50_ms\":%.3f,\"p95_ms\":%.3f,\"p99_ms\":%.3f,"
                    "\"buckets\":[",
                w_cnt, wp50, wp95, wp99);
        for (int i = 0; i < METRICS_HIST_BUCKETS; i++)
            jsb_add(&b, "%s%" PRIu64, i ? "," : "", w_cum[i]);
        jsb_lit(&b, "]},\"peers\":[");

        struct ui_peer_lat {
            uint32_t peer;
            bool have_clock, have_fwd, have_chunk;
            double rtt_us, offset_us;
            uint64_t fwd_frames, fwd_bytes;
            double fwd_p50_us, fwd_p99_us;
            uint64_t chunk_reads, chunk_hedges, chunk_avoids;
            double chunk_p99_ms;
            uint32_t chunk_hedge_ms;
            int chunk_read_avoid;
        };
        struct cluster_peer_clock *clks = calloc(METRICS_CHUNK_PEERS_MAX, sizeof *clks);
        metrics_fwd_peer *fwds = calloc(METRICS_FWD_PEERS_MAX, sizeof *fwds);
        metrics_chunk_peer *chks = calloc(METRICS_CHUNK_PEERS_MAX, sizeof *chks);
        struct ui_peer_lat *pl = calloc(METRICS_CHUNK_PEERS_MAX, sizeof *pl);
        size_t npl = 0;
        if (clks && fwds && chks && pl) {
            size_t nclk = cluster_peer_clock_offsets(clks, METRICS_CHUNK_PEERS_MAX);
            size_t nfwd = g_ui_cfg.fwd_peers ? g_ui_cfg.fwd_peers(fwds, METRICS_FWD_PEERS_MAX) : 0;
            size_t nchk = g_ui_cfg.chunk_peers ? g_ui_cfg.chunk_peers(chks, METRICS_CHUNK_PEERS_MAX) : 0;
            for (size_t i = 0; i < nclk && npl < METRICS_CHUNK_PEERS_MAX; i++) {
                struct ui_peer_lat *e = &pl[npl++];
                e->peer = clks[i].peer;
                e->have_clock = true;
                e->rtt_us = (double)clks[i].rtt_ns / 1000.0;
                e->offset_us = (double)clks[i].offset_ns / 1000.0;
            }
            for (size_t i = 0; i < nfwd; i++) {
                size_t k = 0;
                while (k < npl && pl[k].peer != fwds[i].peer)
                    k++;
                if (k == npl) {
                    if (npl >= METRICS_CHUNK_PEERS_MAX)
                        continue;
                    pl[npl++].peer = fwds[i].peer;
                }
                pl[k].have_fwd = true;
                pl[k].fwd_frames = fwds[i].frames;
                pl[k].fwd_bytes = fwds[i].bytes;
                pl[k].fwd_p50_us = isfinite(fwds[i].p50_us) ? fwds[i].p50_us : 0.0;
                pl[k].fwd_p99_us = isfinite(fwds[i].p99_us) ? fwds[i].p99_us : 0.0;
            }
            for (size_t i = 0; i < nchk; i++) {
                size_t k = 0;
                while (k < npl && pl[k].peer != chks[i].peer)
                    k++;
                if (k == npl) {
                    if (npl >= METRICS_CHUNK_PEERS_MAX)
                        continue;
                    pl[npl++].peer = chks[i].peer;
                }
                pl[k].have_chunk = true;
                pl[k].chunk_reads = chks[i].reads;
                pl[k].chunk_hedges = chks[i].hedges;
                pl[k].chunk_avoids = chks[i].avoids;
                pl[k].chunk_p99_ms = isfinite(chks[i].p99_ms) ? chks[i].p99_ms : 0.0;
                pl[k].chunk_hedge_ms = chks[i].hedge_ms;
                pl[k].chunk_read_avoid = chks[i].read_avoid;
            }
            /* Insertion sort ascending by peer id for deterministic output. */
            for (size_t i = 1; i < npl; i++) {
                struct ui_peer_lat cur = pl[i];
                size_t j = i;
                while (j > 0 && pl[j - 1].peer > cur.peer) {
                    pl[j] = pl[j - 1];
                    j--;
                }
                pl[j] = cur;
            }
            for (size_t i = 0; i < npl; i++) {
                const struct ui_peer_lat *e = &pl[i];
                jsb_add(&b, "%s{\"peer\":%" PRIu32 ",\"rtt_us\":", i ? "," : "", e->peer);
                if (e->have_clock)
                    jsb_add(&b, "%.1f,\"offset_us\":%.1f", e->rtt_us, e->offset_us);
                else
                    jsb_lit(&b, "null,\"offset_us\":null");
                jsb_add(&b, ",\"fwd_frames\":%" PRIu64 ",\"fwd_bytes\":%" PRIu64 ",\"fwd_p50_us\":",
                        e->fwd_frames, e->fwd_bytes);
                if (e->have_fwd && e->fwd_frames > 0)
                    jsb_add(&b, "%.1f,\"fwd_p99_us\":%.1f", e->fwd_p50_us, e->fwd_p99_us);
                else
                    jsb_lit(&b, "null,\"fwd_p99_us\":null");
                jsb_add(&b, ",\"chunk_reads\":%" PRIu64 ",\"chunk_hedges\":%" PRIu64 ",\"chunk_avoids\":%" PRIu64
                            ",\"chunk_p99_ms\":",
                        e->chunk_reads, e->chunk_hedges, e->chunk_avoids);
                if (e->have_chunk && e->chunk_reads > 0)
                    jsb_add(&b, "%.3f,\"chunk_hedge_ms\":%" PRIu32, e->chunk_p99_ms, e->chunk_hedge_ms);
                else
                    jsb_lit(&b, "null,\"chunk_hedge_ms\":null");
                jsb_add(&b, ",\"chunk_read_avoid\":%s}", e->chunk_read_avoid ? "true" : "false");
            }
        }
        free(clks);
        free(fwds);
        free(chks);
        free(pl);
        jsb_lit(&b, "]}");
    }

    /* ---- local ---- */
    jsb_add(&b, ",\"local\":{\"scrub_damaged\":%" PRIu64 ",\"scrub_repaired\":%" PRIu64
                ",\"repair_queued\":%" PRIu64 ",\"auto_resets\":%" PRIu64 "}}\n",
            local_scrub_damaged, local_scrub_repaired, local_repair_queued, local_auto_resets);

    free(mg);
    free(dviews);
    free(local_iostat);
    free(local_usage);
    free(local_disks);
    cluster_ui_hb_free(hb);
    cluster_copy_put(cp);

    if (b.oom) {
        free(b.p);
        return NULL;
    }
    if (len_out)
        *len_out = b.len;
    return b.p;
}

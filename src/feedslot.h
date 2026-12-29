/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Durable change-feed slots (step F4, docs/design-cdc.md §2.7).
 *
 * Slot mutations are recorded as MK_FEED_SLOT markers in each covered volume's WAL (and the root volume's registry)
 * and checkpointed into FEEDSLOTS's 4032-byte body alongside the cleaner's floor (anchor/scratch halves, fail-stop).
 */
#ifndef TSDB_FEEDSLOT_H
#define TSDB_FEEDSLOT_H

#include "feed.h"
#include "marker.h"
#include "tsdb.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct eng;
struct tsdb;

#define FEED_SLOT_BODY_MAX (4096u - 64u) /* matches FS_PAGE - FS_HDR in feedfile.c */
#define FEED_SLOT_SYNC_DEFAULT_MS 1000

extern _Atomic int feed_slot_sync_ms; /* coalescing interval for ADVANCE markers (default 1000 ms) */

typedef struct fslot_entry {
    char name[TSDB_FEED_SLOT_NAME_MAX + 1];
    char owner[TSDB_FEED_SLOT_NAME_MAX + 1];
    uint64_t slot_id;
    uint64_t feed_id;      /* volume feed_id this slot position is bound to (F19) */
    uint64_t event;        /* durable position (cleaner relies ONLY on this) */
    uint32_t check;
    uint64_t pend_event;   /* coalesced in-memory advance (not yet in WAL) */
    uint32_t pend_check;
    int64_t last_sync_ms;
    bool pend_dirty;
    bool pend_resynced;
    uint8_t state;         /* TSDB_FEED_SLOT_* */
    uint8_t inv_reason;    /* TSDB_FEED_SLOT_INV_* */
    uint16_t flags;        /* TSDB_FEED_SLOT_ALL_VOLUMES */
    int64_t max_age_s;
    uint64_t max_bytes;
    uint32_t *vols;        /* root registry only: explicit volume list when !(flags & ALL_VOLUMES) */
    size_t nvols;
    uint64_t held_bytes;   /* computed by cleaner pass */
    uint64_t lag_ms;       /* computed by cleaner pass / list */
} fslot_entry;

typedef struct fslot_table {
    uint64_t next_id;      /* monotonic slot id counter (root volume) */
    fslot_entry *slots;
    size_t nslots, cap;
    bool dirty;            /* changed since last FEEDSLOTS checkpoint */
    uint64_t last_fno;     /* highest durable MK_FEED_SLOT marker fno applied */
} fslot_table;

/* Table lifecycle and FEEDSLOTS body serialization. */
void fslot_table_free(fslot_table *t);
int fslot_table_encode(const fslot_table *t, uint8_t *buf, size_t cap, uint32_t *len_out);
int fslot_table_decode(fslot_table *t, const uint8_t *buf, size_t len);
int fslot_table_apply(fslot_table *t, const mk_feed_slot *fs, uint64_t marker_fno);

/* Engine lifecycle hooks (db->feed_lock handled internally). */
void feedslot_eng_free(struct eng *db);
int feedslot_eng_load_body(struct eng *db, const uint8_t *body, size_t body_len, uint64_t ckpt_fno);
int feedslot_eng_encode_locked(const struct eng *db, uint8_t *buf, size_t cap, uint32_t *len_out, uint64_t *ckpt_fno);
bool feedslot_eng_dirty_locked(const struct eng *db);
void feedslot_eng_mark_clean_locked(struct eng *db, uint64_t ckpt_fno);

/* Replay MK_FEED_SLOT markers after db->fs_ckpt_fno from fwal_/wal_ segments (at open and for read-only handles). */
int feedslot_replay_tail(struct eng *db);
int feedslot_apply_marker(struct eng *db, uint64_t marker_fno, const mk_feed_slot *fs);
uint64_t feedslot_last_data_fno(struct eng *db, uint64_t up_to_fno);
int feedslot_read_ro(struct eng *db, fslot_table *out);

/* Cleaner & close hooks: flush due coalesced advances, compute lag/held bytes, enforce caps, return min held fno. */
void feedslot_flush_due(struct eng *db, bool force);
/* True if this volume has any ACTIVE/RESYNCING slot that pins segments on this volume. */
bool feedslot_has_active(struct eng *db);

uint64_t feedslot_min_hold_fno(struct eng *db);
void feedslot_cleaner_caps(struct eng *db, const fseg *snap, size_t n, uint64_t total_bytes, uint64_t lonely_bytes,
                           uint32_t free_pct_now, uint32_t min_free_pct, uint32_t base_ret_s, uint64_t base_max_bytes,
                           int64_t now_ms);

/* Seed ALL_VOLUMES slots into a newly opened volume whose FEED has seeded == 0 (caller holds feedslot_op_lock). */
void feedslot_op_lock(void);
void feedslot_op_unlock(void);
int feedslot_seed_volume(struct eng *root, struct eng *vol);

/* Slot name validation: 1..128 chars in [A-Za-z0-9._:@/-]. */
bool feedslot_name_valid(const char *name, size_t len);

/* Database-level slot operations (called from volumes.c and tsdbd). */
int feedslot_db_create(struct tsdb *db, const tsdb_feed_slot_spec *spec, uint32_t flags, tsdb_feed_cursor *start,
                       size_t cap, size_t *nout);
int feedslot_db_advance(struct tsdb *db, const char *name, const tsdb_feed_cursor *cursors, size_t n, uint32_t flags,
                        int32_t *per_vol_status);
int feedslot_db_drop(struct tsdb *db, const char *name);
int feedslot_db_list(struct tsdb *db, tsdb_feed_slot_info **out, size_t *nout);
void feedslot_db_list_free(tsdb_feed_slot_info *list, size_t n);

/* Lookup for tsdb_feed_open_slot and tsdbd auth checks. */
typedef struct fslot_open_info {
    uint64_t slot_id;
    uint8_t state;
    uint8_t inv_reason;
    uint16_t flags;
    char owner[TSDB_FEED_SLOT_NAME_MAX + 1];
    uint32_t *vols;
    size_t nvols;
} fslot_open_info;
int feedslot_lookup_root(struct tsdb *db, const char *name, fslot_open_info *out);
void feedslot_open_info_free(fslot_open_info *info);
int feedslot_lookup_vol(struct eng *db, const char *name, uint64_t slot_id, uint64_t *feed_id, uint64_t *event,
                        uint32_t *check, uint8_t *state, uint8_t *inv_reason);

#endif

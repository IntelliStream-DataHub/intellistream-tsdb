/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Raw block device chunk store adapter (over src/rawcs, vendored from intellistream-objects).
 *
 * Bridges tsdb's chunk_store / disk_meta layer onto a raw block device (HDD, NVMe, HM-SMR / ZNS
 * zoned drives) or a pre-sized regular file image, with zero filesystem overhead, O_DIRECT
 * sequential segment appends, BLAKE3 integrity, sub-block ranged reads, and background segment GC.
 *
 * When TSDB_RAW_DISK is not defined (macOS or NO_RAW_DISK=1), all functions compile to stubs that
 * report paths as non-raw and refuse raw formatting/opening with TSDB_ERR_INVALID.
 */
#ifndef TSDB_CHUNKSTORE_RAW_H
#define TSDB_CHUNKSTORE_RAW_H

#include "chunk.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

typedef struct chunk_raw_store chunk_raw_store;
typedef struct chunk_raw_rd chunk_raw_rd;

typedef struct chunk_raw_probe_info {
    bool formatted;
    bool is_blkdev;
    bool rotational;
    uint64_t device_size;
    uint32_t block_size;
    uint32_t max_chunk_bytes;
    uint8_t zoned_model; /* 0 = none, 1 = host-aware, 2 = host-managed */
    uint8_t dev_uuid[16];
} chunk_raw_probe_info;

/* True when path is a block device (S_ISBLK) or an existing regular file with a rawcs superblock. */
bool chunk_raw_is_path(const char *path);
/* True when path is a block device (S_ISBLK). */
bool chunk_raw_is_blkdev(const char *path);

/* Probe a raw block device or image without taking an exclusive open. */
int chunk_raw_probe(const char *path, chunk_raw_probe_info *out, char *err, size_t errlen);

/* Format a raw block device or regular file as a raw tsdb chunk store, storing META text (required)
 * and optional DISK text (when disk_text != NULL). Refuses an already-formatted device or foreign
 * filesystem/LVM/ZFS/RAID signature unless force is true. */
int chunk_raw_format(const char *path, const uint8_t store_id[16], const char *meta_text, size_t meta_len,
                     const char *disk_text, size_t disk_len, bool force, char *err, size_t errlen);

/* Read/write the raw store's META text (exact same format as <store>/META) without holding it open. */
int chunk_raw_meta_text_read(const char *path, char *buf, size_t cap, size_t *got_out);
int chunk_raw_meta_text_write(const char *path, const char *buf, size_t len, char *err, size_t errlen);

/* Whether a refusal named by (PATH, WHY) has not been written to stderr yet (the last 16 are remembered): a poll that meets
 * the same refusal every second writes one line. */
int chunk_raw_say_once(const char *path, int why);

/* Read/write the raw disk's DISK metadata text (exact same format as <disk>/DISK). */
int chunk_raw_disk_text_read(const char *path, char *buf, size_t cap, size_t *got_out);
int chunk_raw_disk_text_write(const char *path, const char *buf, size_t len, char *err, size_t errlen);
/* Write DISK metadata through an already-open raw store (for late binding while chunksrv holds it open). */
int chunk_raw_disk_write_open(chunk_raw_store *rs, const void *buf, size_t len);

/* Open/close a raw store for chunk_store.
 * meta_buf receives the stored META text; vols_out/epochs_out receive all persisted volume epochs
 * (caller frees both arrays). */
int chunk_raw_open(const char *path, bool read_only, bool quiet, chunk_raw_store **out,
                   char *meta_buf, size_t meta_cap, size_t *meta_len,
                   uint32_t **vols_out, uint64_t **epochs_out, size_t *nvols_out);
void chunk_raw_close(chunk_raw_store *rs);
bool chunk_raw_failed(const chunk_raw_store *rs);
int chunk_raw_probe_alive(chunk_raw_store *rs);
int chunk_raw_fs_stats(chunk_raw_store *rs, uint64_t *used_out, uint64_t *avail_out, uint64_t *total_out);

/* Persist a volume's epoch fence durably (append + sync). */
int chunk_raw_epoch_store(chunk_raw_store *rs, uint32_t volume, uint64_t epoch);

/* True when (volume, oid, pos) is currently live in the raw store. */
bool chunk_raw_exists(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos);
/* In-memory catalog lookup (O(1), zero disk I/O) for live chunk metadata. */
bool chunk_raw_cat_lookup(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                          uint8_t vuuid_out[16], uint64_t *epoch_out, uint64_t *size_out);

/* Allocate/return a pooled block-aligned write buffer with CS_REC_HDR_SIZE (128 B) leading
 * headroom and trailing block-size padding for zero-copy O_DIRECT writes. Returns payload pointer
 * (base + 128); caller releases via chunk_raw_buf_put(). */
uint8_t *chunk_raw_buf_get(chunk_raw_store *rs, size_t payload_len, size_t *alloc_out);
void chunk_raw_buf_put(chunk_raw_store *rs, uint8_t *payload_ptr, size_t alloc_cap);
/* Precompute the BLAKE3 record digest outside store locks for single-piece chunk_raw_put_append. */
void chunk_raw_hash_img(const uint8_t *img, size_t img_len, uint8_t hash_out[32]);
/* Append a complete chunk image (header + cells + sums + footer) without final cs_sync.
 * Continuation pieces (when img_len > max_chunk_bytes) are written and synced first so piece 0
 * commits atomically. When `framed` is true, `img` came from chunk_raw_buf_get() (128-byte leading
 * headroom + block-aligned padded buffer) and writes zero-copy via O_DIRECT. */
int chunk_raw_put_append(chunk_raw_store *rs, uint32_t volume, const chunk_hdr *h,
                         uint8_t *img, size_t img_len, const uint8_t *pre_hash,
                         bool framed, bool replace_only, uint64_t *wseq_out);
/* Make all appended puts/deletes durable (chunk_raw_sync_wseq skips flush if wseq is already durable). */
int chunk_raw_sync(chunk_raw_store *rs);
int chunk_raw_sync_wseq(chunk_raw_store *rs, uint64_t wseq);

/* Delete a chunk from the raw store (without final cs_sync; caller calls chunk_raw_sync()). */
int chunk_raw_del_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos);

/* Read a chunk's header and full chunk size (range read of first CHUNK_HDR_BYTES). */
int chunk_raw_peek(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                   chunk_hdr *h_out, uint64_t *size_out, bool *real_io);

/* Open a chunk for reading (checks header, size, sums table, footer, optional want_vuuid). */
int chunk_raw_rd_open(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                      const uint8_t *want_vuuid, chunk_hdr *h_out, uint64_t **sums_out,
                      uint64_t *ncells_out, chunk_raw_rd **rd_out, bool *real_io);
void chunk_raw_rd_close(chunk_raw_rd *rd);
int chunk_raw_rd_read(chunk_raw_rd *rd, uint64_t off, void *buf, size_t len, bool *real_io);
/* Zero-copy single-piece view read: returns 0 with *view_out pointing into the thread's aligned
 * scratch buffer (valid until this thread's next raw read), or TSDB_ERR_INVALID for multi-piece
 * chunks (caller falls back to chunk_raw_rd_read). */
int chunk_raw_rd_read_view(chunk_raw_rd *rd, uint64_t off, size_t len, const uint8_t **view_out, bool *real_io);
int chunk_raw_rd_stat(const chunk_raw_rd *rd, dev_t *dev_out, ino_t *ino_out);
int chunk_raw_stat_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                         dev_t *dev_out, ino_t *ino_out);

/* List chunks in a volume. */
int chunk_raw_list(chunk_raw_store *rs, uint32_t volume, bool verify, bool names_only,
                   chunk_list_fn fn, void *ctx);
int chunk_raw_list_one(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                       bool verify, chunk_listed *out);

/* Test hook: flip 1 byte in cell 0 of the chunk and rewrite it via cs_repair so tsdb's cell-level
 * xxh64 scrubber sees the cell mismatch. */
int chunk_raw_test_flip(chunk_raw_store *rs, const chunk_ident *id);

#endif /* TSDB_CHUNKSTORE_RAW_H */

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

/* One volume's fence as the open found it. A fence is two records (copies 0 and 1, each with a generation),
 * both written at every raise (the older copy first), so that one lost record never loses the newest fence:
 * `epoch`/`gen` are the newer valid copy's, `slot` its copy number, and `unsure` says a copy was missing, damaged or
 * unreadable, the two disagree, or a log walk since the volume's last raise dropped a record (the store's unsure mark
 * is above what its copies carry), so that the epoch may be lower than the fence this store once held: puts and
 * deletes wait for chunk_store_raise. */
typedef struct chunk_raw_vol {
    uint32_t vol;
    uint64_t epoch;
    uint64_t gen;
    uint8_t slot;
    bool unsure;
} chunk_raw_vol;

/* LOCK_EX|LOCK_NB on an open raw path, retrying for half a second (50 x 10 ms) when `retry`: udevd takes a short shared
 * flock on a device it probes after a close. -1 with errno EWOULDBLOCK when held. The caller keeps the descriptor. */
int chunk_raw_flock_ex(int fd, bool retry);

/* The caller's judgement of the store's META text: 0 takes the store, anything else is what the open returns. */
typedef int (*chunk_raw_accept_fn)(void *arg, const char *meta, size_t len);
/* Open/close a raw store for chunk_store. `accept` sees the META text before anything is written: a store it refuses,
 * one without a readable META and one with fences of another version (TSDB_ERR_CORRUPT, one line) keep every byte as
 * it was, for a writable open too. vols_out receives every volume the store holds (a fence record or data; caller frees
 * the array). */
int chunk_raw_open(const char *path, bool read_only, bool quiet, chunk_raw_accept_fn accept, void *arg,
                   chunk_raw_store **out, chunk_raw_vol **vols_out, size_t *nvols_out);
void chunk_raw_close(chunk_raw_store *rs);
/* Releases a store whose open its caller gives up (out of memory): no catalog, no checkpoint, as a killed process. */
void chunk_raw_abandon(chunk_raw_store *rs);
bool chunk_raw_failed(const chunk_raw_store *rs);
int chunk_raw_probe_alive(chunk_raw_store *rs);
int chunk_raw_fs_stats(chunk_raw_store *rs, uint64_t *used_out, uint64_t *avail_out, uint64_t *total_out);

/* Persist one copy (0 or 1) of a volume's epoch fence, generation `gen`, durably (append + sync). A full store takes
 * it (cs_repair_system); CHUNK_ERR_FULL only when the device has no segment left at all, and nothing was written. */
int chunk_raw_epoch_store(chunk_raw_store *rs, uint32_t volume, uint64_t epoch, uint64_t gen, unsigned copy,
                          bool sure);
/* The store's unsure mark in force (0: none). A fence written with `sure` carries it; one written without (a volume
 * created while a mark is in force, where nothing says what its fence was) does not, and opens unsure. */
uint64_t chunk_raw_mark_seq(const chunk_raw_store *rs);
/* The start's preflight: -1 with a line in err when the store holds fence records of another version. */
int chunk_raw_check_epoch_versions(const char *path, char *err, size_t errlen);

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
/* Atomic vuuid + optional min_epoch check and delete under the per-chunk stripe lock. */
int chunk_raw_del_chunk_checked(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                                const uint8_t *want_vuuid, uint64_t min_epoch, bool check_epoch);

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
/* Test hook: the byte offset in the device or image of piece 0's record header (a test damages it by hand). */
int chunk_raw_test_rec_offset(chunk_raw_store *rs, const chunk_ident *id, uint64_t *off_out);
/* Test hook: delete one piece of a chunk alone: piece 0 leaves the continuation pieces (a crash in the middle of a
 * delete), another piece leaves a chunk whose tail is missing (a damaged record the collector dropped). */
/* or'ed into `piece` 0: leave the catalog name, as the collector's drop of a damaged chunk does */
#define CHUNK_RAW_CUT_KEEP_NAME 0x80000000u
int chunk_raw_test_cut_piece(chunk_raw_store *rs, const chunk_ident *id, uint32_t piece);
/* Test hooks on a volume's fence copy (0 or 1): where its record lies (a test damages it by hand), and deleting it
 * alone (what the collector does to a record it finds damaged). */
int chunk_raw_test_epoch_offset(chunk_raw_store *rs, uint32_t volume, unsigned copy, uint64_t *off_out);
int chunk_raw_test_epoch_cut(chunk_raw_store *rs, uint32_t volume, unsigned copy);
/* Test hook: a fence record as an earlier build of version `ver` (0-9, not this build's) wrote it (the id differs). */
int chunk_raw_test_put_other_epoch(chunk_raw_store *rs, uint32_t volume, unsigned ver);
/* Test hooks: the append that comes `after` appends from now (0: the next) is refused once, with CHUNK_ERR_FULL (room)
 * or anything else (the disk: an I/O error); and the read of one fence copy at open fails as a bad sector does. */
void chunk_raw_test_refuse(int after, int err);
/* The append after the one chunk_raw_test_refuse refuses is refused too, with `err` (0: off). Call it after that one. */
void chunk_raw_test_refuse_next(int err);
void chunk_raw_test_epoch_eio(uint32_t volume, unsigned copy_mask, bool on); /* bit c of the mask: copy c fails */
/* Test hook: the device's live payload bytes, measured now (chunk_raw_fs_stats answers with the last measurement). */
int chunk_raw_test_live_bytes(chunk_raw_store *rs, uint64_t *live_out);

/* Test hook: collects segments (cs_gc_run) until none is worth it; *damaged_out: live records the collector dropped as
 * failing their digest (cs gc_damaged) since the open. */
int chunk_raw_test_gc(chunk_raw_store *rs, uint64_t *damaged_out);
void chunk_raw_test_gc_stop(chunk_raw_store *rs); /* no background collector from here on */
/* Test hook: device reads (cs device_reads) since the store was opened, the open's own included. */
int chunk_raw_test_device_reads(chunk_raw_store *rs, uint64_t *reads_out);

/* Test hooks on the saved catalog: entries per part (0: as many as a chunk holds), for stores with a few hundred
 * chunks; deleting part `part` (-1: every part) and keeping the store from saving it again at close; how many parts
 * lie on the device (consecutive from 0). */
void chunk_raw_test_cat_part_entries(size_t n);
void chunk_raw_test_cat_save_stop(size_t parts); /* 0: off; else a catalog save writes that many parts and stops */
void chunk_raw_test_cat_save_full(size_t parts); /* 0: off; else the part after that many is refused for room */
/* Run fn(arg) at a step of the store: 0 in a delete between taking the name out of the catalog and deleting the
 * record, 1 at the start of the answer to a read that missed the device index, 2 in that answer after the catalog
 * named the chunk, 3 in the open of a reader between its header and its sums. NULL fn: off. */
void chunk_raw_test_step_hook(int where, void (*fn)(void *), void *arg);
int chunk_raw_test_cat_drop(chunk_raw_store *rs, int part);
int chunk_raw_test_cat_parts(chunk_raw_store *rs, unsigned *n_out);

#endif /* TSDB_CHUNKSTORE_RAW_H */

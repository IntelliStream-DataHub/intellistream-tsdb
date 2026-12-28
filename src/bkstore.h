/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Backup target store (v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * Pure engine/library layer (zero server/ dependencies) usable by tsdbd, tsdb CLI, and offline tools
 * (backup verify, backup list, backup delete, restore, salvage, export).
 *
 * Target layout under `<target_dir>/<cluster_uuid_hex>/`:
 *   TARGET                     cluster UUID + version (v1) + xxh64; refuses open with a different cluster UUID
 *   LOCK                       flock file guarding bks_delete mark-and-sweep and concurrent manifest updates
 *   files/<xx>/<xxh64>-<size>  content-keyed immutable storage for young .part, WAL, dicts, FNO, MANIFEST,
 *                              META, RSTATE, PPOS (incremental dedup by content key)
 *   objects/<oid_hex>.part     immutable decoded .part files for settled .ec objects (geometry-independent)
 *   backups/<id>/v<N>.<xxh64>.man  checksummed volume manifest (volume, P, epoch, file -> key, .ec -> oid), named by
 *                              the hash of its bytes: MANIFEST names it, and nobody writes that name again
 *   backups/<id>/meta.<xxh64>.snap  optional cluster metadata snapshot copy, named the same way
 *   backups/<id>/MANIFEST      checksummed backup manifest written LAST (backup is complete iff valid)
 *
 * Internal: engine, CLI, and tsdbd only, never exported from libtsdb.so.
 * Builds with and without TSDB_EC.
 */
#ifndef TSDB_BKSTORE_H
#define TSDB_BKSTORE_H

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/stat.h>
#include <unistd.h>

#include "bkcut.h"

struct ec_record;

#define BKS_VERSION 2u /* 2: v<N>.<hash>.man and meta.<hash>.snap, named by their content */
#define BKS_TARGET_FILE "TARGET"
#define BKS_LOCK_FILE "LOCK"
#define BKS_MANIFEST_FILE "MANIFEST"
#define BKS_VOL_MAN_NAME_MAX 48     /* "v<N>.<16 hex>.man" */
#define BKS_META_SNAP_NAME_MAX 40   /* "meta.<16 hex>.snap" */

/* Streaming xxh64 (seed 0; matches xxh64(data, len, 0)). */
typedef struct bks_xs {
    uint64_t v[4], total;
    uint8_t buf[32];
    size_t nbuf;
} bks_xs;

void bks_xs_init(bks_xs *s);
void bks_xs_update(bks_xs *s, const void *data, size_t len);
uint64_t bks_xs_digest(const bks_xs *s);

/* Formatting helpers (lowercase hex). */
void bks_hex_encode(const uint8_t *in, size_t n, char *out); /* out must have >= 2*n + 1 bytes */
int bks_hex_decode(const char *hex, uint8_t *out, size_t n);
int bks_file_relpath(uint64_t xxh64, uint64_t size, char *buf, size_t cap); /* "files/<xx>/<16-hex>-<size>" */
int bks_obj_relpath(const uint8_t oid[16], char *buf, size_t cap);          /* "objects/<32-hex>.part" */

/* Target store handle. */
typedef struct bks_store bks_store;

/* Opens (or initializes on first use) `<target_dir>/<cluster_uuid_hex>/`.
 * Writes `TARGET` on first use; refuses if `target_dir` or `TARGET` belongs to a different cluster UUID
 * (`TSDB_ERR_INVALID`) or if `TARGET` is corrupt (`TSDB_ERR_CORRUPT`). */
int bks_open(const char *target_dir, const uint8_t cluster_uuid[16], bks_store **out);
void bks_close(bks_store *st);
const char *bks_root_path(const bks_store *st);
const uint8_t *bks_cluster_uuid(const bks_store *st);

/* Acquires/releases a shared flock on `<root>/LOCK` across a multi-step backup session
 * (e.g. bkcopy + meta.snap + bks_write_manifest), serializing with bks_delete's LOCK_EX so
 * mark-and-sweep never sweeps files/objects before MANIFEST is published.
 * Returns a lock fd >= 0 on success (pass to bks_unlock), or negative TSDB_ERR_*. */
int bks_lock_shared(bks_store *st);
void bks_unlock(int lock_fd);

/* Optional byte-level pacing callback invoked per copied chunk (and with bytes == 0 per entry for cancellation).
 * Return 0 to continue or negative TSDB_ERR_*. */
typedef int (*bks_pace_fn)(void *ctx, size_t bytes);

/* Stores a regular file into `files/<xx>/<xxh64>-<size>`.
 * Always hashes source bytes; if `has_known` is true, verifies source size and xxh64 match `(known_size, known_xxh64)`
 * (mismatch -> CORRUPT). If the content key already exists on target, verifies its size and xxh64 match
 * (mismatch -> CORRUPT) and skips copy (`*skipped_out = true`). Otherwise writes unique `.tmp` -> `fdatasync` ->
 * `rename` -> `fsync` parent dir. */
int bks_put_file(bks_store *st, const char *src_path, bool has_known, uint64_t known_size, uint64_t known_xxh64,
                 uint64_t *size_out, uint64_t *xxh64_out, bool *skipped_out, bks_pace_fn pace, void *pace_ctx);
int bks_put_file_at(bks_store *st, int src_dirfd, const char *src_name, bool has_known, uint64_t known_size,
                    uint64_t known_xxh64, uint64_t *size_out, uint64_t *xxh64_out, bool *skipped_out,
                    bks_pace_fn pace, void *pace_ctx);

/* Checks if `objects/<oid_hex>.part` already exists with matching verified size and xxh64.
 * Returns 1 if present and verified, 0 if absent, or negative TSDB_ERR_* on mismatch/corruption/I/O error. */
int bks_has_object(bks_store *st, const uint8_t oid[16], uint64_t expected_size, uint64_t expected_xxh64);

/* Stores an immutable decoded `.part` for `oid` into `objects/<oid_hex>.part`.
 * Verifies size, xxh64, and full `.part` checksums (`bks_verify_part_fd`) before publishing.
 * If already present: verifies existing size and xxh64 match (mismatch -> CORRUPT) and sets `*skipped_out = true`. */
int bks_put_object_fd(bks_store *st, const uint8_t oid[16], int src_fd, uint64_t expected_size, uint64_t expected_xxh64,
                      bool *skipped_out, bks_pace_fn pace, void *pace_ctx);
int bks_put_object_buf(bks_store *st, const uint8_t oid[16], const void *data, size_t len, uint64_t expected_xxh64,
                       bool *skipped_out, bks_pace_fn pace, void *pace_ctx);

/* Full offline `.part` checksum verification via pread (never mmap): header, footer, header+index+tombstones+footer
 * hash, tombstones, packed granule index, non-overlapping granule layout, every granule's xxh64 crc, zero alignment
 * padding before index_off, and footer rows/ts range. */
int bks_verify_part_fd(int fd, uint64_t expected_size);

/* Volume manifest (`backups/<id>/v<N>.man`).
 * Note: decoding sorts `files` and `objs` in place by `name` to validate uniqueness without extra allocations. */
struct bks_file_entry {
    char name[96];
    uint8_t kind; /* enum bk_file_kind (non-EC) */
    uint64_t size;
    uint64_t xxh64;
    uint64_t ppos;
};

struct bks_obj_entry {
    char name[96]; /* .ec filename in the cut */
    uint8_t oid[16];
    uint64_t size;  /* decoded .part size */
    uint64_t xxh64; /* decoded .part xxh64 */
    uint64_t ppos;
};

struct bks_vol_man {
    uint32_t version;
    uint32_t flags;
    uint64_t backup_id;
    int64_t volume;
    uint8_t vuuid[16];
    uint64_t p;
    uint64_t epoch;
    uint64_t p_seq;
    uint64_t s_seq;
    uint64_t s_first;
    uint64_t done;
    struct bks_file_entry *files;
    size_t nfiles;
    struct bks_obj_entry *objs;
    size_t nobjs;
};

void bks_vol_man_free(struct bks_vol_man *m);
int bks_write_vol_man(bks_store *st, const struct bks_vol_man *m, uint64_t *size_out, uint64_t *xxh64_out);
/* Names are the content's xxh64 (the one MANIFEST keeps as `man_xxh64` / `meta_snap_xxh64`), so a file a MANIFEST names
 * is never written again: a worker of an earlier attempt that finishes late writes a name of its own. */
int bks_vol_man_name(int64_t volume, uint64_t man_xxh64, char *buf, size_t cap);
int bks_meta_snap_name(uint64_t snap_xxh64, char *buf, size_t cap);
/* Reads the manifest MANIFEST names (`man_xxh64`); the file must hash to it. */
int bks_read_vol_man(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, int64_t volume,
                     uint64_t man_xxh64, struct bks_vol_man *out);
/* Before MANIFEST exists: the newest (epoch, then P) intact `v<N>.*.man` of the backup for which `accept` (optional)
 * says yes. NOTFOUND when there is none. */
typedef bool (*bks_vol_man_accept_fn)(const struct bks_vol_man *vm, void *ctx);
int bks_find_vol_man(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, int64_t volume,
                     bks_vol_man_accept_fn accept, void *ctx, struct bks_vol_man *out, uint64_t *size_out,
                     uint64_t *xxh64_out);

/* Writes `backups/<id>/meta.<xxh64>.snap` atomically (`.tmp` -> `fdatasync` -> `rename` -> `fsync`). */
int bks_put_meta_snap(bks_store *st, uint64_t backup_id, const void *data, size_t len, uint64_t *size_out,
                      uint64_t *xxh64_out);

/* Backup manifest (`backups/<id>/MANIFEST`, written LAST). */
enum {
    BKS_MF_HAS_META_SNAP = 1u << 0,
};

struct bks_man_vol {
    int64_t volume;
    uint8_t vuuid[16];
    uint64_t p;
    uint64_t epoch;
    uint64_t man_size;
    uint64_t man_xxh64;
};

struct bks_manifest {
    uint32_t version;
    uint32_t flags;
    uint64_t backup_id;
    uint8_t cluster_uuid[16];
    int64_t created_ms;
    uint32_t format_version;
    uint64_t meta_snap_size;
    uint64_t meta_snap_xxh64;
    struct bks_man_vol *vols;
    size_t nvols;
};

void bks_manifest_free(struct bks_manifest *m);
int bks_write_manifest(bks_store *st, const struct bks_manifest *m);
int bks_read_manifest(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id,
                      struct bks_manifest *out);

/* Offline verification of `backup_id` with no running cluster:
 * checks TARGET, MANIFEST checksum, meta.snap (when flagged), every v<N>.man checksum, every referenced content-keyed
 * file's existence/size/xxh64 (+ full part verification for BK_FILE_PART), and every referenced objects/<oid>.part's
 * existence/size/xxh64 (+ full part verification). `cluster_uuid` may be NULL if `target_dir` holds one cluster. */
struct bks_verify_report {
    uint64_t volumes;
    uint64_t files_checked;
    uint64_t parts_checked;
    uint64_t objects_checked;
    uint64_t bytes_checked;
};

int bks_verify(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, struct bks_verify_report *rep);

/* Lists all backups under `backups/`, sorted ascending by `backup_id`. Caller frees `*out`. */
struct bks_backup_info {
    uint64_t backup_id;
    int64_t created_ms;
    uint32_t nvols;
    uint32_t format_version;
    bool complete;
};

int bks_list(const char *target_dir, const uint8_t *cluster_uuid, struct bks_backup_info **out, size_t *count_out);

/* Deletes `backup_id`: unlinks `backups/<id>/MANIFEST` first (fsync), removes `backups/<id>/`, then under LOCK flock
 * marks all keys & oids referenced by remaining complete backups and sweeps unreferenced files/objects. */
struct bks_delete_report {
    uint64_t files_kept;
    uint64_t files_swept;
    uint64_t objects_kept;
    uint64_t objects_swept;
};

int bks_delete(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, struct bks_delete_report *rep);

/* Callback that decodes one `.ec` object into `out_fd` (verifying cell sums and writing `rec->object_len` bytes). */
typedef int (*bks_obj_decode_fn)(void *ctx, const char *cut_dir, const struct bk_cut_file *ec_file,
                                 const struct ec_record *rec, int out_fd);

struct bks_copy_stats {
    uint64_t files_copied;
    uint64_t files_skipped;
    uint64_t objects_copied;
    uint64_t objects_skipped;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
};

/* Copies one volume cut into `st` and atomically writes `backups/<backup_id>/v<N>.man`.
 * Populates `*vol_out` (for `bks_write_manifest`) and `*stats_out` (optional). */
int bks_copy_cut(bks_store *st, uint64_t backup_id, const char *cut_dir, bool cluster_ec, bks_obj_decode_fn decode_fn,
                 void *decode_ctx, bks_pace_fn pace, void *pace_ctx, struct bks_man_vol *vol_out,
                 struct bks_copy_stats *stats_out);

/* Copies one or more cuts, writes optional `meta.snap`, and writes `backups/<backup_id>/MANIFEST` LAST. */
struct bks_cut_src {
    const char *cut_dir;
    bool cluster_ec;
    bks_obj_decode_fn decode_fn;
    void *decode_ctx;
};

int bks_backup_cuts(bks_store *st, uint64_t backup_id, const struct bks_cut_src *cuts, size_t ncuts,
                    const void *meta_snap, size_t meta_len, bks_pace_fn pace, void *pace_ctx,
                    struct bks_copy_stats *stats_out);

/* Planted bugs (gated on TSDB_TEST_HOOKS; TSDB_BKSTORE_MUTANT=NAME or tests/test_bkstore --mutant NAME). */
enum bks_mutant {
    BKS_MUT_NONE = 0,
    BKS_MUT_MANIFEST_FIRST, /* manifestfirst: writes backups/<id>/MANIFEST before v<N>.man and files */
    BKS_MUT_NOSUMCHECK,     /* nosumcheck: skips byte/checksum verification in bks_verify */
    BKS_MUT_SKIPBYNAME,     /* skipbyname: skips copying a file if same filename existed in prior backup */
    BKS_MUT_STOPLATE,       /* stoplate: a copy told to stop goes on to the end of its file (server/bkcopy.c) */
};

extern int bks_mutant;
int bks_mutant_parse(const char *name);
void bks_test_tmp_name(char out[64]); /* test hook, see bkstore.c */
void bks_env_init(void);

/* Opens a file of the backup target for reading: never follows a link, never blocks (a FIFO planted on the target
 * would hang a plain open in openat while the caller holds the target's LOCK), and is a regular file or nothing: any
 * other type closes the fd and fails with ELOOP, which every caller already maps to CORRUPT. O_NONBLOCK is cleared
 * again (a regular file ignores it; the readers are blocking). Returns the fd, or -1 with errno set. */
static inline int bks_open_reg_at(int dirfd, const char *name)
{
    int fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0)
        return -1;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        int e = errno;
        close(fd);
        errno = e;
        return -1;
    }
    if (!S_ISREG(st.st_mode)) {
        close(fd);
        errno = ELOOP;
        return -1;
    }
    int fl = fcntl(fd, F_GETFL);
    if (fl < 0 || fcntl(fd, F_SETFL, fl & ~O_NONBLOCK) != 0) {
        int e = errno;
        close(fd);
        errno = e;
        return -1;
    }
    return fd;
}

#endif

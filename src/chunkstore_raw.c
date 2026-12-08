/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Raw block device chunk store adapter (over src/rawcs).
 */
#include "internal.h"
#include "chunk.h"
#include "chunk_priv.h"
#include "chunkstore_raw.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/file.h>
#include <sys/stat.h>
#ifdef __linux__
#include <sys/sysmacros.h>
#endif
#include <unistd.h>

/* Whether (PATH, WHY) has not been written to stderr yet: a table of the last few, so a poll that meets the same refusal
 * every second writes one line and a path whose reason changes writes again. */
int chunk_raw_say_once(const char *path, int why)
{
    enum { SEEN = 16 };
    static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    static struct {
        char path[PATH_MAX];
        int why;
    } seen[SEEN];
    static unsigned next;
    int fresh = 1;
    pthread_mutex_lock(&mu);
    for (unsigned i = 0; i < SEEN; i++)
        if (seen[i].why == why && strncmp(seen[i].path, path, PATH_MAX - 1) == 0) {
            fresh = 0;
            break;
        }
    if (fresh) {
        snprintf(seen[next % SEEN].path, PATH_MAX, "%s", path);
        seen[next % SEEN].why = why;
        next++;
    }
    pthread_mutex_unlock(&mu);
    return fresh;
}

#ifndef TSDB_RAW_DISK

bool chunk_raw_is_path(const char *path) { (void)path; return false; }
bool chunk_raw_is_blkdev(const char *path) { (void)path; return false; }

int chunk_raw_probe(const char *path, chunk_raw_probe_info *out, char *err, size_t errlen)
{
    (void)path;
    if (out)
        memset(out, 0, sizeof *out);
    if (err && errlen)
        snprintf(err, errlen, "raw block device support is disabled in this build");
    return TSDB_ERR_INVALID;
}

int chunk_raw_format(const char *path, const uint8_t store_id[16], const char *meta_text, size_t meta_len,
                     const char *disk_text, size_t disk_len, bool force, char *err, size_t errlen)
{
    (void)path; (void)store_id; (void)meta_text; (void)meta_len; (void)disk_text; (void)disk_len; (void)force;
    if (err && errlen)
        snprintf(err, errlen, "raw block device support is disabled in this build");
    return TSDB_ERR_INVALID;
}

int chunk_raw_meta_text_read(const char *path, char *buf, size_t cap, size_t *got_out)
{
    (void)path; (void)buf; (void)cap; (void)got_out;
    return TSDB_ERR_INVALID;
}

int chunk_raw_meta_text_write(const char *path, const char *buf, size_t len, char *err, size_t errlen)
{
    (void)path; (void)buf; (void)len;
    if (err && errlen)
        snprintf(err, errlen, "raw block device support is disabled in this build");
    return TSDB_ERR_INVALID;
}

int chunk_raw_disk_text_read(const char *path, char *buf, size_t cap, size_t *got_out)
{
    (void)path; (void)buf; (void)cap; (void)got_out;
    return TSDB_ERR_INVALID;
}

int chunk_raw_disk_text_write(const char *path, const char *buf, size_t len, char *err, size_t errlen)
{
    (void)path; (void)buf; (void)len;
    if (err && errlen)
        snprintf(err, errlen, "raw block device support is disabled in this build");
    return TSDB_ERR_INVALID;
}

int chunk_raw_disk_write_open(chunk_raw_store *rs, const void *buf, size_t len)
{
    (void)rs; (void)buf; (void)len;
    return TSDB_ERR_INVALID;
}

int chunk_raw_flock_ex(int fd, bool retry)
{
    (void)fd; (void)retry;
    errno = ENOSYS;
    return -1;
}

int chunk_raw_open(const char *path, bool read_only, bool quiet, chunk_raw_accept_fn accept, void *arg,
                   chunk_raw_store **out, chunk_raw_vol **vols_out, size_t *nvols_out)
{
    (void)path; (void)read_only; (void)quiet; (void)accept; (void)arg;
    (void)vols_out; (void)nvols_out;
    if (out)
        *out = NULL;
    return TSDB_ERR_INVALID;
}

void chunk_raw_close(chunk_raw_store *rs) { (void)rs; }
void chunk_raw_abandon(chunk_raw_store *rs) { (void)rs; }
bool chunk_raw_failed(const chunk_raw_store *rs) { (void)rs; return true; }
int chunk_raw_probe_alive(chunk_raw_store *rs) { (void)rs; return TSDB_ERR_INVALID; }
int chunk_raw_fs_stats(chunk_raw_store *rs, uint64_t *used_out, uint64_t *avail_out, uint64_t *total_out)
{
    (void)rs; (void)used_out; (void)avail_out; (void)total_out;
    return -1;
}
int chunk_raw_epoch_store(chunk_raw_store *rs, uint32_t volume, uint64_t epoch, uint64_t gen, unsigned copy,
                          bool sure)
{
    (void)gen; (void)copy; (void)rs; (void)volume; (void)epoch; (void)sure;
    return TSDB_ERR_INVALID;
}
uint64_t chunk_raw_mark_seq(const chunk_raw_store *rs) { (void)rs; return 0; }
int chunk_raw_check_epoch_versions(const char *path, char *err, size_t errlen)
{
    (void)path; (void)err; (void)errlen;
    return 0;
}
bool chunk_raw_exists(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    (void)rs; (void)volume; (void)oid; (void)pos;
    return false;
}
bool chunk_raw_cat_lookup(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                          uint8_t vuuid_out[16], uint64_t *epoch_out, uint64_t *size_out)
{
    (void)rs; (void)volume; (void)oid; (void)pos; (void)vuuid_out; (void)epoch_out; (void)size_out;
    return false;
}
uint8_t *chunk_raw_buf_get(chunk_raw_store *rs, size_t payload_len, size_t *alloc_out)
{
    (void)rs; (void)payload_len;
    if (alloc_out)
        *alloc_out = 0;
    return NULL;
}
void chunk_raw_buf_put(chunk_raw_store *rs, uint8_t *payload_ptr, size_t alloc_cap)
{
    (void)rs; (void)payload_ptr; (void)alloc_cap;
}
void chunk_raw_hash_img(const uint8_t *img, size_t img_len, uint8_t hash_out[32])
{
    (void)img; (void)img_len;
    if (hash_out)
        memset(hash_out, 0, 32);
}
int chunk_raw_put_append(chunk_raw_store *rs, uint32_t volume, const chunk_hdr *h,
                         uint8_t *img, size_t img_len, const uint8_t *pre_hash,
                         bool framed, bool replace_only, uint64_t *wseq_out)
{
    (void)rs; (void)volume; (void)h; (void)img; (void)img_len; (void)pre_hash; (void)framed; (void)replace_only;
    if (wseq_out)
        *wseq_out = 0;
    return TSDB_ERR_INVALID;
}
int chunk_raw_sync(chunk_raw_store *rs) { (void)rs; return TSDB_ERR_INVALID; }
int chunk_raw_sync_wseq(chunk_raw_store *rs, uint64_t wseq) { (void)rs; (void)wseq; return TSDB_ERR_INVALID; }
int chunk_raw_del_chunk_checked(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                                const uint8_t *want_vuuid, uint64_t min_epoch, bool check_epoch)
{
    (void)rs; (void)volume; (void)oid; (void)pos; (void)want_vuuid; (void)min_epoch; (void)check_epoch;
    return TSDB_ERR_INVALID;
}
int chunk_raw_del_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    (void)rs; (void)volume; (void)oid; (void)pos;
    return TSDB_ERR_INVALID;
}
int chunk_raw_peek(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                   chunk_hdr *h_out, uint64_t *size_out, bool *real_io)
{
    (void)rs; (void)volume; (void)oid; (void)pos; (void)h_out; (void)size_out; (void)real_io;
    return TSDB_ERR_INVALID;
}
int chunk_raw_rd_open(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                      const uint8_t *want_vuuid, chunk_hdr *h_out, uint64_t **sums_out,
                      uint64_t *ncells_out, chunk_raw_rd **rd_out, bool *real_io)
{
    (void)rs; (void)volume; (void)oid; (void)pos; (void)want_vuuid; (void)h_out; (void)sums_out;
    (void)ncells_out; (void)rd_out; (void)real_io;
    return TSDB_ERR_INVALID;
}
void chunk_raw_rd_close(chunk_raw_rd *rd) { (void)rd; }
int chunk_raw_rd_read(chunk_raw_rd *rd, uint64_t off, void *buf, size_t len, bool *real_io)
{
    (void)rd; (void)off; (void)buf; (void)len; (void)real_io;
    return TSDB_ERR_INVALID;
}
int chunk_raw_rd_read_view(chunk_raw_rd *rd, uint64_t off, size_t len, const uint8_t **view_out, bool *real_io)
{
    (void)rd; (void)off; (void)len; (void)view_out; (void)real_io;
    return TSDB_ERR_INVALID;
}
int chunk_raw_rd_stat(const chunk_raw_rd *rd, dev_t *dev_out, ino_t *ino_out)
{
    (void)rd; (void)dev_out; (void)ino_out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_stat_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                         dev_t *dev_out, ino_t *ino_out)
{
    (void)rs; (void)volume; (void)oid; (void)pos; (void)dev_out; (void)ino_out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_list(chunk_raw_store *rs, uint32_t volume, bool verify, bool names_only,
                   chunk_list_fn fn, void *ctx)
{
    (void)rs; (void)volume; (void)verify; (void)names_only; (void)fn; (void)ctx;
    return TSDB_ERR_INVALID;
}
int chunk_raw_list_one(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                       bool verify, chunk_listed *out)
{
    (void)rs; (void)volume; (void)oid; (void)pos; (void)verify; (void)out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_flip(chunk_raw_store *rs, const chunk_ident *id)
{
    (void)rs; (void)id;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_rec_offset(chunk_raw_store *rs, const chunk_ident *id, uint64_t *off_out)
{
    (void)rs; (void)id; (void)off_out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_cut_piece(chunk_raw_store *rs, const chunk_ident *id, uint32_t piece)
{
    (void)rs; (void)id; (void)piece;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_live_bytes(chunk_raw_store *rs, uint64_t *live_out)
{
    (void)rs; (void)live_out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_gc(chunk_raw_store *rs, uint64_t *damaged_out)
{
    (void)rs; (void)damaged_out;
    return TSDB_ERR_INVALID;
}
void chunk_raw_test_gc_stop(chunk_raw_store *rs) { (void)rs; }
void chunk_raw_test_cat_part_entries(size_t n) { (void)n; }
void chunk_raw_test_cat_save_stop(size_t parts) { (void)parts; }
void chunk_raw_test_cat_save_full(size_t parts) { (void)parts; }
void chunk_raw_test_step_hook(int where, void (*fn)(void *), void *arg) { (void)where; (void)fn; (void)arg; }
int chunk_raw_test_cat_drop(chunk_raw_store *rs, int part)
{
    (void)rs; (void)part;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_cat_parts(chunk_raw_store *rs, unsigned *n_out)
{
    (void)rs; (void)n_out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_device_reads(chunk_raw_store *rs, uint64_t *reads_out)
{
    (void)rs; (void)reads_out;
    return TSDB_ERR_INVALID;
}
void chunk_raw_test_refuse(int after, int err) { (void)after; (void)err; }
void chunk_raw_test_refuse_next(int err) { (void)err; }
void chunk_raw_test_epoch_eio(uint32_t volume, unsigned copy_mask, bool on) { (void)volume; (void)copy_mask; (void)on; }
int chunk_raw_test_epoch_offset(chunk_raw_store *rs, uint32_t volume, unsigned copy, uint64_t *off_out)
{
    (void)rs; (void)volume; (void)copy; (void)off_out;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_epoch_cut(chunk_raw_store *rs, uint32_t volume, unsigned copy)
{
    (void)rs; (void)volume; (void)copy;
    return TSDB_ERR_INVALID;
}
int chunk_raw_test_put_other_epoch(chunk_raw_store *rs, uint32_t volume, unsigned ver)
{
    (void)rs; (void)volume; (void)ver;
    return TSDB_ERR_INVALID;
}

#else /* TSDB_RAW_DISK */

#include "chunkstore/cs.h"
#include "chunkstore/cs_format.h"
#include "common/log.h"
#include "crypto/hash.h"

/* ---------------------------------------------------------------- reserved & data IDs */

static const cs_chunk_id RAW_ID_META = {
    .b = { 0xFF, 'T', 'S', 'D', 'B', '_', 'M', 'E', 'T', 'A', '_', 'V', '1', 0, 0, 0 }
};

static const cs_chunk_id RAW_ID_DISK = {
    .b = { 0xFF, 'T', 'S', 'D', 'B', '_', 'D', 'I', 'S', 'K', '_', 'V', '1', 0, 0, 0 }
};

/* The store-wide mark "the fences may be older than what was acknowledged since": written by an open whose log walk
 * dropped a record (see chunk_raw_open). Its sequence is what every fence record that was raised after it carries. */
static const cs_chunk_id RAW_ID_UNSURE = {
    .b = { 0xFF, 'T', 'S', 'D', 'B', '_', 'U', 'N', 'S', '_', 'V', '1', 0, 0, 0, 0 }
};

static const cs_chunk_id RAW_ID_CAT = {
    .b = { 0xFF, 'T', 'S', 'D', 'B', '_', 'C', 'A', 'T', '_', 'V', '1', 0, 0, 0, 0 }
};

static void put_le32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v & 0xffu);
    p[1] = (uint8_t)((v >> 8) & 0xffu);
    p[2] = (uint8_t)((v >> 16) & 0xffu);
    p[3] = (uint8_t)((v >> 24) & 0xffu);
}

static uint32_t get_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void put_le16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)(v & 0xffu);
    p[1] = (uint8_t)((v >> 8) & 0xffu);
}

static uint16_t get_le16(const uint8_t *p)
{
    return (uint16_t)p[0] | ((uint16_t)p[1] << 8);
}

/* A volume's fence is two records, copy 0 and copy 1 (ids TSDB_EPO2, copy in byte 10), as the directory store has two
 * EPOCH slots. Version 1 held one record under TSDB_EPO1: a store with those is refused at open (a raw store with a
 * fence of another version needs a maintenance window), never read as a store without fences. */
static cs_chunk_id raw_epoch_id(uint32_t vol, unsigned copy)
{
    cs_chunk_id id = {
        .b = { 0xFF, 'T', 'S', 'D', 'B', '_', 'E', 'P', 'O', '2', 0, 0, 0, 0, 0, 0 }
    };
    id.b[10] = (uint8_t)copy;
    put_le32(id.b + 12, vol);
    return id;
}

static bool is_raw_epoch_id(const cs_chunk_id *id, uint32_t *vol_out, unsigned *copy_out)
{
    static const uint8_t pfx[10] = { 0xFF, 'T', 'S', 'D', 'B', '_', 'E', 'P', 'O', '2' };
    if (memcmp(id->b, pfx, 10) != 0 || id->b[10] > 1 || id->b[11] != 0)
        return false;
    if (vol_out)
        *vol_out = get_le32(id->b + 12);
    if (copy_out)
        *copy_out = id->b[10];
    return true;
}

/* The id of an epoch record of another version ('TSDB_EPO' and a digit that is not this build's). */
static bool is_other_epoch_id(const cs_chunk_id *id, unsigned *ver_out)
{
    static const uint8_t pfx[9] = { 0xFF, 'T', 'S', 'D', 'B', '_', 'E', 'P', 'O' };
    if (memcmp(id->b, pfx, 9) != 0 || id->b[9] < '0' || id->b[9] > '9' || id->b[9] == '2')
        return false;
    if (ver_out)
        *ver_out = (unsigned)(id->b[9] - '0');
    return true;
}

/* Data chunk IDs:
 *   piece 0:  b[0] = pos (0..19, < 0x40), b[1..4] = le32(vol), b[5..15] = blake3("TSDB_CHK"||vol||oid||pos)[0..10]
 *   piece>0:  b[0] = 0x40 | pos,          b[1..4] = le32(vol), b[5..15] = blake3("TSDB_CPX"||vol||oid||pos||piece)[0..10]
 */
static cs_chunk_id raw_data_id(uint32_t volume, const uint8_t oid[16], unsigned pos, uint32_t piece)
{
    cs_chunk_id id;
    iso_hash h;
    if (piece == 0) {
        uint8_t msg[8 + 4 + 16 + 2];
        memcpy(msg, "TSDB_CHK", 8);
        put_le32(msg + 8, volume);
        memcpy(msg + 12, oid, 16);
        put_le16(msg + 28, (uint16_t)pos);
        iso_hash_buf(&h, msg, sizeof msg);
        id.b[0] = (uint8_t)(pos & 0x3fu);
    } else {
        uint8_t msg[8 + 4 + 16 + 2 + 4];
        memcpy(msg, "TSDB_CPX", 8);
        put_le32(msg + 8, volume);
        memcpy(msg + 12, oid, 16);
        put_le16(msg + 28, (uint16_t)pos);
        put_le32(msg + 30, piece);
        iso_hash_buf(&h, msg, sizeof msg);
        id.b[0] = (uint8_t)(0x40u | (pos & 0x3fu));
    }
    put_le32(id.b + 1, volume);
    memcpy(id.b + 5, h.b, 11);
    return id;
}

static bool is_raw_piece0_id(const cs_chunk_id *id, uint32_t *vol_out, uint16_t *pos_out)
{
    if (id->b[0] >= CHUNK_POS_MAX)
        return false;
    if (pos_out)
        *pos_out = id->b[0];
    if (vol_out)
        *vol_out = get_le32(id->b + 1);
    return true;
}

static int map_iso_err(iso_err rc)
{
    switch (rc) {
    case ISO_OK:              return 0;
    case ISO_ERR_NOTFOUND:    return TSDB_ERR_NOTFOUND;
    case ISO_ERR_CORRUPT:     return TSDB_ERR_CORRUPT;
    case ISO_ERR_FULL:        return CHUNK_ERR_FULL;
    case ISO_ERR_BUSY:        return CHUNK_ERR_BUSY;
    case ISO_ERR_NOMEM:       return TSDB_ERR_NOMEM;
    case ISO_ERR_PERM:        return TSDB_ERR_READONLY;
    case ISO_ERR_INVAL:
    case ISO_ERR_RANGE:
    case ISO_ERR_TOOBIG:
    case ISO_ERR_UNSUPPORTED: return TSDB_ERR_INVALID;
    default:                  return TSDB_ERR_IO;
    }
}

/* Optional log level override via TSDB_RAWCS_LOG=err|warn|info|debug. */
static pthread_once_t rawcs_log_once = PTHREAD_ONCE_INIT;
static void rawcs_log_init(void)
{
    const char *lv = getenv("TSDB_RAWCS_LOG");
    iso_log_level parsed;
    if (lv && *lv && iso_log_parse_level(lv, &parsed))
        iso_log_set_level(parsed);
}

/* ---------------------------------------------------------------- path detection & probing */

bool chunk_raw_is_blkdev(const char *path)
{
    if (!path || !*path)
        return false;
    struct stat st;
    if (stat(path, &st) != 0)
        return false;
    return S_ISBLK(st.st_mode);
}

bool chunk_raw_is_path(const char *path)
{
    if (!path || !*path)
        return false;
    struct stat st;
    if (stat(path, &st) != 0)
        return false;
    if (S_ISBLK(st.st_mode))
        return true;
    if (!S_ISREG(st.st_mode) || st.st_size < (off_t)CS_MIN_BLOCK_SIZE)
        return false;
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return false;
    uint8_t magic[8];
    bool match = false;
    if (pread(fd, magic, sizeof magic, 0) == (ssize_t)sizeof magic &&
        memcmp(magic, CS_SB_MAGIC, 8) == 0)
        match = true;
    else if (st.st_size >= (off_t)(2 * CS_MIN_BLOCK_SIZE)) {
        /* Check backup superblock at the last 4 KiB block in case block 0 was damaged. */
        off_t off = st.st_size - (off_t)CS_MIN_BLOCK_SIZE;
        if (pread(fd, magic, sizeof magic, off) == (ssize_t)sizeof magic &&
            memcmp(magic, CS_SB_MAGIC, 8) == 0)
            match = true;
    }
    close(fd);
    return match;
}

int chunk_raw_probe(const char *path, chunk_raw_probe_info *out, char *err, size_t errlen)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    if (out)
        memset(out, 0, sizeof *out);
    if (!path || !*path)
        return TSDB_ERR_INVALID;
    cs_probe_info pi;
    char ebuf[256] = {0};
    iso_err rc = cs_probe(path, &pi, ebuf, sizeof ebuf);
    if (rc != ISO_OK) {
        if (err && errlen)
            snprintf(err, errlen, "%s", ebuf[0] ? ebuf : iso_strerr(rc));
        return map_iso_err(rc);
    }
    if (out) {
        out->formatted = pi.formatted;
        out->is_blkdev = pi.is_block_device;
        out->rotational = pi.rotational;
        out->device_size = pi.device_size;
        if (pi.formatted) {
            out->block_size = pi.sb.block_size;
            out->max_chunk_bytes = pi.sb.max_chunk_bytes;
            out->zoned_model = pi.sb.zoned_model;
            memcpy(out->dev_uuid, pi.sb.dev_uuid.b, 16);
        } else {
            out->block_size = pi.physical_sector >= CS_MIN_BLOCK_SIZE ? pi.physical_sector : CS_DEFAULT_BLOCK_SIZE;
        }
    }
    return 0;
}

/* ---------------------------------------------------------------- in-memory catalog */

typedef struct raw_cat_ent {
    uint8_t state; /* 0 = empty, 1 = occupied, 2 = tombstone */
    uint8_t pad;
    uint16_t pos;
    uint32_t volume;
    uint8_t oid[16];
    uint8_t vuuid[16];
    uint64_t epoch;
    uint64_t size; /* full tsdb chunk_file_size */
    cs_chunk_id cid;
    uint64_t seq; /* a new one at every put of the name */
} raw_cat_ent;

#define RAW_META_MAX 320u /* longer than any META text */
#define RAW_WBUF_POOL_MAX 8
#define RAW_WBUF_POOL_CAP ((size_t)8u << 20) /* pool aligned buffers up to 8 MiB */
#define RAW_CHUNK_STRIPES 64u                /* per-chunk stripe locks serializing put vs del on the same cid0 */

struct chunk_raw_store {
    cs_device *dev;
    int lock_fd;
    dev_t dev_id;
    bool read_only;
    bool gc_started;
    uint64_t check_reads; /* device reads of the open's read-only first look, for chunk_raw_test_device_reads */
    bool abandon; /* a failed open: release the device without a checkpoint (see chunk_raw_open) */
    uint32_t max_chunk_bytes;
    uint32_t block_size;
    char *path;

    pthread_mutex_t chunk_mu[RAW_CHUNK_STRIPES]; /* serializes put & del on the same (vol, oid, pos) off st->mu */
    pthread_mutex_t cat_mu;
    raw_cat_ent *cat;
    size_t cat_cap;
    size_t cat_n;    /* occupied */
    size_t cat_used; /* occupied + tombstones */
    bool cat_dirty;
    uint64_t cat_seq;
    bool cat_nosave; /* test hook: the catalog is not saved at close */
    uint64_t mark_seq; /* the unsure mark in force (0: none); fence records are written with it */

    pthread_mutex_t wbuf_mu;
    uint8_t *wbuf_ptrs[RAW_WBUF_POOL_MAX];
    size_t wbuf_caps[RAW_WBUF_POOL_MAX];
    int wbuf_n;
};

struct chunk_raw_rd {
    chunk_raw_store *rs;
    cs_chunk_id cid0;
    uint32_t volume;
    uint8_t oid[16];
    uint16_t pos;
    uint64_t total_size;
    uint32_t piece_cap;
    uint64_t block0;
};

/* Test hooks (chunk_raw_test_step_hook): a function run at a named step, to put a second operation exactly into a
 * window that a thread race would hit once in millions of rounds. Set before any thread runs; NULL in production. */
enum { RAW_STEP_DEL_MID, RAW_STEP_NOTFOUND, RAW_STEP_NAMED, RAW_STEP_RD_TAIL, RAW_STEP_N };
static void (*step_fn[RAW_STEP_N])(void *);
static void *step_arg[RAW_STEP_N];
#define RAW_STEP(w) do { if (step_fn[w]) step_fn[w](step_arg[w]); } while (0)

/* The adapter's catalog is the authority for which chunks exist: a name in it that the device index lacks is a chunk
 * the collector dropped as damaged (cs_gc.c drop_damaged: it fails its digest, leaves the index, and nothing tells
 * tsdb). That chunk is damaged, not deleted: a read says CORRUPT, so that the scrub reports it and the repair (a
 * replace-put, which needs it to exist) rebuilds it from parity. NOTFOUND is only for a name in neither. */
static bool raw_named(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    return chunk_raw_cat_lookup(rs, volume, oid, pos, NULL, NULL, NULL);
}

static uint64_t cid_hash(const cs_chunk_id *cid);
static uint64_t raw_name_seq(chunk_raw_store *rs, const cs_chunk_id *cid0)
{
    uint64_t seq = 0;
    pthread_mutex_lock(&rs->cat_mu);
    if (rs->cat_cap > 0)
        for (size_t mask = rs->cat_cap - 1, i = (size_t)cid_hash(cid0) & mask; rs->cat[i].state != 0; i = (i + 1) & mask)
            if (rs->cat[i].state == 1 && memcmp(rs->cat[i].cid.b, cid0->b, 16) == 0) {
                seq = rs->cat[i].seq;
                break;
            }
    pthread_mutex_unlock(&rs->cat_mu);
    return seq;
}

static int raw_notfound(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    RAW_STEP(RAW_STEP_NOTFOUND); /* test: a put lands between the read that missed and the catalog's answer */
    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    uint64_t seq = raw_name_seq(rs, &cid0);
    if (!seq)
        return TSDB_ERR_NOTFOUND;
    RAW_STEP(RAW_STEP_NAMED); /* test: the chunk is put and deleted again between the catalog's answer and the index's */
    /* A put writes the device index first and the catalog second, a reader looks in the index first and the catalog
     * second: a chunk put between the two looks, in the catalog, like a dropped one. Ask the index again: if it has
     * the chunk now, the chunk came after the read, and NOTFOUND was true. CORRUPT only when it is still missing, and
     * the catalog still holds the same entry: a put and delete of the name in between made the entry another one (a
     * number at every put) and the chunk was never damaged. */
    if (cs_exists(rs->dev, &cid0))
        return TSDB_ERR_NOTFOUND;
    return raw_name_seq(rs, &cid0) == seq ? TSDB_ERR_CORRUPT : TSDB_ERR_NOTFOUND;
}

static uint64_t cid_hash(const cs_chunk_id *cid)
{
    uint64_t a = chunk_le64(cid->b);
    uint64_t b = chunk_le64(cid->b + 8);
    uint64_t x = a ^ (b * 0x9e3779b97f4a7c15ull);
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdull;
    x ^= x >> 33;
    return x;
}

static int cat_rehash(chunk_raw_store *rs, size_t new_cap)
{
    raw_cat_ent *nt = calloc(new_cap, sizeof *nt);
    if (!nt)
        return TSDB_ERR_NOMEM;
    size_t mask = new_cap - 1;
    for (size_t i = 0; i < rs->cat_cap; i++) {
        if (rs->cat[i].state != 1)
            continue;
        size_t idx = (size_t)cid_hash(&rs->cat[i].cid) & mask;
        while (nt[idx].state == 1)
            idx = (idx + 1) & mask;
        nt[idx] = rs->cat[i];
    }
    free(rs->cat);
    rs->cat = nt;
    rs->cat_cap = new_cap;
    rs->cat_used = rs->cat_n;
    return 0;
}

static int cat_put_locked(chunk_raw_store *rs, const raw_cat_ent *e)
{
    if (rs->cat_cap == 0 || (rs->cat_used + 1) * 10 >= rs->cat_cap * 7) {
        size_t nc = rs->cat_cap ? rs->cat_cap * 2 : 64;
        if (rs->cat_n * 4 < rs->cat_cap && rs->cat_cap >= 64)
            nc = rs->cat_cap; /* just clear tombstones */
        int rc = cat_rehash(rs, nc);
        if (rc)
            return rc;
    }
    size_t mask = rs->cat_cap - 1;
    size_t idx = (size_t)cid_hash(&e->cid) & mask;
    size_t first_tomb = (size_t)-1;
    for (;;) {
        if (rs->cat[idx].state == 0) {
            size_t dst = first_tomb != (size_t)-1 ? first_tomb : idx;
            if (rs->cat[dst].state == 0)
                rs->cat_used++;
            rs->cat[dst] = *e;
            rs->cat[dst].seq = ++rs->cat_seq;
            rs->cat[dst].state = 1;
            rs->cat_n++;
            rs->cat_dirty = true;
            return 0;
        }
        if (rs->cat[idx].state == 1 && memcmp(rs->cat[idx].cid.b, e->cid.b, 16) == 0) {
            rs->cat[idx] = *e;
            rs->cat[idx].seq = ++rs->cat_seq;
            rs->cat[idx].state = 1;
            rs->cat_dirty = true;
            return 0;
        }
        if (rs->cat[idx].state == 2 && first_tomb == (size_t)-1)
            first_tomb = idx;
        idx = (idx + 1) & mask;
    }
}

static void cat_del_locked(chunk_raw_store *rs, const cs_chunk_id *cid)
{
    if (rs->cat_cap == 0)
        return;
    size_t mask = rs->cat_cap - 1;
    size_t idx = (size_t)cid_hash(cid) & mask;
    for (;;) {
        if (rs->cat[idx].state == 0)
            return;
        if (rs->cat[idx].state == 1 && memcmp(rs->cat[idx].cid.b, cid->b, 16) == 0) {
            rs->cat[idx].state = 2;
            rs->cat_n--;
            rs->cat_dirty = true;
            return;
        }
        idx = (idx + 1) & mask;
    }
}

/* Catalog binary serialization (RAW_ID_CAT, one record, "TSDBCAT1": older builds; read, never written now):
 *   Header (24 B): "TSDBCAT1" (8) + le32(1) + le32(count) + le64(xxh64(entries))
 * and its successor, "TSDBCAT2": the catalog in numbered parts of at most max_chunk_bytes each, so that however many
 * chunks a store holds it fits (one record had to fit one chunk: past about 116,000 chunks on an 8 MiB device it was
 * never saved, and every open then read every chunk's header). It is written past the put line (cs_repair_catalog),
 * and refused only when the device has no segment left, which is logged: the next open then reads the headers. Part p is the record with the id
 * RAW_ID_CAT whose bytes 12-13 are p (part 0 keeps the old id, so a build that does not know the format finds a
 * magic it does not read and does what it does without a catalog):
 *   Header (40 B): "TSDBCAT2" (8) + le32(nparts) + le32(part) + le32(count) + le32(total) + le64(nonce)
 *                  + le64(xxh64(entries of this part))
 *   Entry  (72 B): cid(16) + oid(16) + vuuid(16) + le32(vol) + le16(pos) + le16(0) + le64(epoch) + le64(size)
 * A load takes the catalog only when every part 0..nparts-1 is there with the same nonce, nparts and total: a save
 * that stopped halfway (parts of two saves) is not a catalog. */
#define RAW_CAT_MAGIC "TSDBCAT1"
#define RAW_CAT_HDR_LEN 24u
#define RAW_CAT2_MAGIC "TSDBCAT2"
#define RAW_CAT2_HDR_LEN 40u
#define RAW_CAT_ENT_LEN 72u
#define RAW_CAT_PARTS_MAX 65535u
#define RAW_OPEN_IO_HDR_MAX 16u /* unreadable record headers one open puts up with */

static cs_chunk_id raw_cat_id(unsigned part)
{
    cs_chunk_id id = RAW_ID_CAT;
    id.b[12] = (uint8_t)(part & 0xffu);
    id.b[13] = (uint8_t)(part >> 8);
    return id;
}

static void cat_encode_ent(uint8_t *p, const raw_cat_ent *e)
{
    memcpy(p, e->cid.b, 16);
    memcpy(p + 16, e->oid, 16);
    memcpy(p + 32, e->vuuid, 16);
    put_le32(p + 48, e->volume);
    put_le16(p + 52, e->pos);
    put_le16(p + 54, 0);
    chunk_put_le64(p + 56, e->epoch);
    chunk_put_le64(p + 64, e->size);
}

static size_t cat_per_override; /* test hook: entries per part */
static size_t cat_stop_after;   /* test hook: a save that stops after this many parts, as a power cut would */
static size_t cat_full_after;   /* test hook: the part after this many is refused for room */

static void cat_save(chunk_raw_store *rs)
{
    if (!rs || rs->read_only || !rs->cat_dirty || rs->cat_nosave || cs_failed(rs->dev))
        return;
    if (rs->max_chunk_bytes < RAW_CAT2_HDR_LEN + RAW_CAT_ENT_LEN)
        return;
    size_t per = (rs->max_chunk_bytes - RAW_CAT2_HDR_LEN) / RAW_CAT_ENT_LEN;
    if (cat_per_override && cat_per_override < per)
        per = cat_per_override;
    pthread_mutex_lock(&rs->cat_mu);
    size_t n = rs->cat_n;
    size_t nparts = n ? (n + per - 1) / per : 1;
    if (n > UINT32_MAX || nparts > RAW_CAT_PARTS_MAX) {
        pthread_mutex_unlock(&rs->cat_mu);
        return;
    }
    uint8_t *ents = malloc((n ? n : 1) * RAW_CAT_ENT_LEN);
    if (!ents) {
        pthread_mutex_unlock(&rs->cat_mu);
        return;
    }
    size_t k = 0;
    for (size_t i = 0; i < rs->cat_cap && k < n; i++)
        if (rs->cat[i].state == 1)
            cat_encode_ent(ents + (k++) * RAW_CAT_ENT_LEN, &rs->cat[i]);
    rs->cat_dirty = false;
    pthread_mutex_unlock(&rs->cat_mu);
    n = k;

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    uint64_t nonce = xxh64(&ts, sizeof ts, (uint64_t)getpid());
    uint8_t *rec = malloc(RAW_CAT2_HDR_LEN + (n < per ? n : per) * RAW_CAT_ENT_LEN);
    bool ok = rec != NULL;
    iso_err save_rc = rec ? ISO_OK : ISO_ERR_NOMEM;
    for (size_t part = 0; ok && part < nparts; part++) {
        if (cat_stop_after && part >= cat_stop_after) {
            free(rec);
            free(ents);
            return;
        }
        size_t first = part * per;
        size_t cnt = n > first ? (n - first < per ? n - first : per) : 0;
        memcpy(rec + RAW_CAT2_HDR_LEN, ents + first * RAW_CAT_ENT_LEN, cnt * RAW_CAT_ENT_LEN);
        memcpy(rec, RAW_CAT2_MAGIC, 8);
        put_le32(rec + 8, (uint32_t)nparts);
        put_le32(rec + 12, (uint32_t)part);
        put_le32(rec + 16, (uint32_t)cnt);
        put_le32(rec + 20, (uint32_t)n);
        chunk_put_le64(rec + 24, nonce);
        chunk_put_le64(rec + 32, xxh64(rec + RAW_CAT2_HDR_LEN, cnt * RAW_CAT_ENT_LEN, 0));
        cs_chunk_id id = raw_cat_id((unsigned)part);
        uint32_t len = (uint32_t)(RAW_CAT2_HDR_LEN + cnt * RAW_CAT_ENT_LEN);
        /* past the put line: a store that has reached it holds the most chunks, and is the one that needs the catalog */
        save_rc = cat_full_after && part >= cat_full_after ? ISO_ERR_FULL
                                                           : cs_repair_catalog(rs->dev, &id, rec, len, NULL);
        ok = save_rc == ISO_OK;
    }
    free(rec);
    free(ents);
    if (!ok) {
        /* Parts of two saves do not load, and a part 0 left from an earlier save would be stale: take it away, so
         * that the next open reads the headers (slow, never wrong), and say so. The others go after it: they are no
         * catalog without it and take up room on a device that has none. */
        rs->cat_dirty = true;
        for (size_t part = 0; part <= RAW_CAT_PARTS_MAX; part++) {
            cs_chunk_id id = raw_cat_id((unsigned)part);
            if (!cs_exists(rs->dev, &id)) {
                if (part)
                    break;
                continue;
            }
            if (cs_delete(rs->dev, &id) != ISO_OK)
                break;
        }
        fprintf(stderr, "tsdb: raw chunk store %s: the catalog could not be saved (%s): the next open reads every chunk's "
                        "header\n", rs->path, iso_strerr(save_rc));
        return;
    }
    /* parts of an earlier, longer catalog go: the load stops at nparts, but they are space for nothing */
    for (size_t part = nparts; part <= RAW_CAT_PARTS_MAX; part++) {
        cs_chunk_id id = raw_cat_id((unsigned)part);
        if (!cs_exists(rs->dev, &id) || cs_delete(rs->dev, &id) != ISO_OK)
            break;
    }
    (void)cs_sync(rs->dev, NULL);
}

/* Temporary map used only during open() to avoid header reads for chunks already in RAW_ID_CAT. */
typedef struct saved_cat {
    raw_cat_ent *tab;
    size_t cap;
} saved_cat;

static void saved_cat_add(saved_cat *sc, const uint8_t *p)
{
    raw_cat_ent e;
    memset(&e, 0, sizeof e);
    e.state = 1;
    memcpy(e.cid.b, p, 16);
    memcpy(e.oid, p + 16, 16);
    memcpy(e.vuuid, p + 32, 16);
    e.volume = get_le32(p + 48);
    e.pos = get_le16(p + 52);
    e.epoch = chunk_le64(p + 56);
    e.size = chunk_le64(p + 64);
    const uint64_t max_csz = (uint64_t)CHUNK_OBJ_MAX + CHUNK_CELL_LIMIT + 8ull * CHUNK_NCELLS_MAX +
                             CHUNK_HDR_BYTES + CHUNK_FTR_BYTES;
    if (e.size < CHUNK_HDR_BYTES + CHUNK_FTR_BYTES || e.size > max_csz)
        return;
    size_t mask = sc->cap - 1;
    size_t idx = (size_t)cid_hash(&e.cid) & mask;
    while (sc->tab[idx].state == 1)
        idx = (idx + 1) & mask;
    sc->tab[idx] = e;
}

static bool saved_cat_alloc(saved_cat *sc, size_t count)
{
    size_t cap = 64;
    while (cap < count * 2)
        cap <<= 1;
    sc->tab = calloc(cap, sizeof *sc->tab);
    if (!sc->tab)
        return false;
    sc->cap = cap;
    return true;
}

static void saved_cat_load(cs_device *dev, saved_cat *sc)
{
    memset(sc, 0, sizeof *sc);
    const uint8_t *view = NULL;
    cs_chunk_info info;
    if (cs_get_view(dev, &RAW_ID_CAT, true, &view, &info) != ISO_OK)
        return;
    if (info.len >= RAW_CAT_HDR_LEN && memcmp(view, RAW_CAT_MAGIC, 8) == 0) { /* the single record of older builds */
        if (get_le32(view + 8) != 1u)
            return;
        uint32_t count = get_le32(view + 12);
        if ((uint64_t)info.len != RAW_CAT_HDR_LEN + (uint64_t)count * RAW_CAT_ENT_LEN)
            return;
        if (xxh64(view + RAW_CAT_HDR_LEN, (size_t)count * RAW_CAT_ENT_LEN, 0) != chunk_le64(view + 16) || count == 0)
            return;
        if (!saved_cat_alloc(sc, count))
            return;
        const uint8_t *p = view + RAW_CAT_HDR_LEN;
        for (uint32_t i = 0; i < count; i++, p += RAW_CAT_ENT_LEN)
            saved_cat_add(sc, p);
        return;
    }
    if (info.len < RAW_CAT2_HDR_LEN || memcmp(view, RAW_CAT2_MAGIC, 8) != 0)
        return;
    const uint32_t nparts = get_le32(view + 8), total = get_le32(view + 20);
    const uint64_t nonce = chunk_le64(view + 24);
    if (nparts == 0 || nparts > RAW_CAT_PARTS_MAX || total == 0)
        return;
    if (!saved_cat_alloc(sc, total))
        return;
    uint64_t seen = 0;
    for (uint32_t part = 0; part < nparts; part++) {
        if (part > 0) {
            cs_chunk_id id = raw_cat_id(part);
            if (cs_get_view(dev, &id, true, &view, &info) != ISO_OK)
                goto bad;
        }
        if (info.len < RAW_CAT2_HDR_LEN || memcmp(view, RAW_CAT2_MAGIC, 8) != 0 || get_le32(view + 8) != nparts ||
            get_le32(view + 12) != part || get_le32(view + 20) != total || chunk_le64(view + 24) != nonce)
            goto bad;
        uint32_t count = get_le32(view + 16);
        if ((uint64_t)info.len != RAW_CAT2_HDR_LEN + (uint64_t)count * RAW_CAT_ENT_LEN ||
            xxh64(view + RAW_CAT2_HDR_LEN, (size_t)count * RAW_CAT_ENT_LEN, 0) != chunk_le64(view + 32))
            goto bad;
        seen += count;
        if (seen > total)
            goto bad;
        const uint8_t *p = view + RAW_CAT2_HDR_LEN;
        for (uint32_t i = 0; i < count; i++, p += RAW_CAT_ENT_LEN)
            saved_cat_add(sc, p);
    }
    if (seen == total)
        return;
bad:
    free(sc->tab);
    memset(sc, 0, sizeof *sc);
}

static const raw_cat_ent *saved_cat_find(const saved_cat *sc, const cs_chunk_id *cid)
{
    if (!sc->tab || sc->cap == 0)
        return NULL;
    size_t mask = sc->cap - 1;
    size_t idx = (size_t)cid_hash(cid) & mask;
    for (;;) {
        if (sc->tab[idx].state == 0)
            return NULL;
        if (memcmp(sc->tab[idx].cid.b, cid->b, 16) == 0)
            return &sc->tab[idx];
        idx = (idx + 1) & mask;
    }
}

/* ---------------------------------------------------------------- multi-piece I/O helpers */

static int raw_read_slice(cs_device *dev, const cs_chunk_id *cid0, uint32_t volume, const uint8_t oid[16],
                          unsigned pos, uint64_t total_size, uint32_t piece_cap, uint64_t file_off,
                          void *dst, size_t len, bool *real_io)
{
    if (real_io)
        *real_io = false;
    if (len == 0)
        return 0;
    if (file_off > total_size || len > total_size - file_off)
        return TSDB_ERR_INVALID;

    uint8_t *out = dst;
    if (piece_cap >= total_size) {
        cs_chunk_info info;
        iso_err rc = cs_read_range_direct(dev, cid0, (uint32_t)file_off, (uint32_t)len, out, &info);
        if (rc != ISO_OK) {
            if (rc == ISO_ERR_IO && real_io)
                *real_io = true;
            return map_iso_err(rc);
        }
        return 0;
    }

    size_t done = 0;
    while (done < len) {
        uint64_t cur = file_off + done;
        uint32_t p = (uint32_t)(cur / piece_cap);
        uint32_t poff = (uint32_t)(cur % piece_cap);
        uint64_t prem = (uint64_t)piece_cap - poff;
        if (p == (uint32_t)((total_size - 1) / piece_cap)) {
            uint64_t last_len = total_size - (uint64_t)p * piece_cap;
            if (poff >= last_len)
                return TSDB_ERR_CORRUPT;
            prem = last_len - poff;
        }
        size_t take = len - done < prem ? len - done : (size_t)prem;
        cs_chunk_id pid = (p == 0) ? *cid0 : raw_data_id(volume, oid, pos, p);
        cs_chunk_info info;
        iso_err rc = cs_read_range_direct(dev, &pid, poff, (uint32_t)take, out + done, &info);
        if (rc != ISO_OK) {
            if (rc == ISO_ERR_IO && real_io)
                *real_io = true;
            if (rc == ISO_ERR_NOTFOUND)
                return TSDB_ERR_CORRUPT; /* missing continuation piece of a visible chunk */
            return map_iso_err(rc);
        }
        done += take;
    }
    return 0;
}

/* Test hook (chunk_raw_test_refuse): the append that comes `after` appends from now is refused with `err` (ISO_ERR_FULL
 * for room, ISO_ERR_IO for a disk), once; counts every append of a record (chunk piece or system record). */
static _Atomic long refuse_after = -1;
static _Atomic int refuse_err;
static _Atomic int refuse_next; /* chunk_raw_test_refuse_next: the error of the append after that one, ISO_OK: none */

static bool refuse_this_append(iso_err *rc)
{
    long n = atomic_load(&refuse_after);
    if (n < 0)
        return false;
    if (n > 0) {
        atomic_fetch_sub(&refuse_after, 1);
        return false;
    }
    *rc = (iso_err)atomic_load(&refuse_err);
    int next = atomic_exchange(&refuse_next, ISO_OK);
    atomic_store(&refuse_err, next);
    atomic_store(&refuse_after, next != ISO_OK ? 0 : -1);
    return true;
}

static iso_err raw_repair_with_gc_ex(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
                                     const iso_hash *pre_hash, bool nosubtab, bool framed, uint64_t *wseq_out)
{
    iso_err rc;
    if (refuse_this_append(&rc))
        return rc;
    rc = framed   ? cs_repair_nosubtab_framed(dev, id, (uint8_t *)(uintptr_t)buf, len, pre_hash, wseq_out)
               : nosubtab ? cs_repair_nosubtab(dev, id, buf, len, pre_hash, wseq_out)
                          : cs_repair(dev, id, buf, len, pre_hash, ISO_COMPRESS_NONE, 0, len, wseq_out);
    for (int tries = 0; rc == ISO_ERR_FULL && tries < 4 && cs_gc_needed(dev); tries++) {
        uint64_t freed = 0;
        iso_err grc = cs_gc_run(dev, &freed);
        if (grc != ISO_OK && grc != ISO_ERR_NOTFOUND)
            break;
        if (freed == 0 && grc == ISO_ERR_NOTFOUND)
            break;
        rc = framed   ? cs_repair_nosubtab_framed(dev, id, (uint8_t *)(uintptr_t)buf, len, pre_hash, wseq_out)
           : nosubtab ? cs_repair_nosubtab(dev, id, buf, len, pre_hash, wseq_out)
                      : cs_repair(dev, id, buf, len, pre_hash, ISO_COMPRESS_NONE, 0, len, wseq_out);
    }
    return rc;
}

static iso_err raw_repair_with_gc(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len)
{
    return raw_repair_with_gc_ex(dev, id, buf, len, NULL, false, false, NULL);
}

/* A small record of the store itself (fence, META, DISK): past the put line (cs_repair_system), so that a full store can
 * still raise a fence before the delete that frees space. When even that finds no segment, the collector gets its
 * tries as for any write. Larger than CS_SYSTEM_MAX: an ordinary write. */
static iso_err raw_system_with_gc(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len)
{
    if (len > CS_SYSTEM_MAX)
        return raw_repair_with_gc(dev, id, buf, len);
    iso_err rc;
    if (refuse_this_append(&rc))
        return rc;
    rc = cs_repair_system(dev, id, buf, len, NULL);
    for (int tries = 0; rc == ISO_ERR_FULL && tries < 4 && cs_gc_needed(dev); tries++) {
        uint64_t freed = 0;
        iso_err grc = cs_gc_run(dev, &freed);
        if ((grc != ISO_OK && grc != ISO_ERR_NOTFOUND) || (freed == 0 && grc == ISO_ERR_NOTFOUND))
            break;
        rc = cs_repair_system(dev, id, buf, len, NULL);
    }
    return rc;
}

/* ---------------------------------------------------------------- format & offline META/DISK */

#ifdef TSDB_TEST_HOOKS
static iso_err raw_open_cs_maybe_zoned(const char *path, const cs_open_opts *oopts, cs_device **dev_out,
                                       char *err, size_t errsize)
{
    const char *spec = cs_zoned_seam_spec();
    if (!spec)
        return cs_open(path, oopts, dev_out, err, errsize);
    cs_zoned_seam seam;
    bool matched = false;
    iso_err rc = cs_zoned_seam_match(spec, path, &seam, &matched, err, errsize);
    if (rc != ISO_OK)
        return rc;
    if (!matched)
        return cs_open(path, oopts, dev_out, err, errsize);
    cs_io_sync_opts iopts;
    cs_io_sync_opts_defaults(&iopts);
    iopts.read_only = oopts ? oopts->read_only : false;
    iopts.direct = oopts ? oopts->direct : true;
    cs_io *inner = cs_io_sync_open(path, &iopts, err, errsize);
    if (!inner)
        return ISO_ERR_IO;
    cs_io *zio = cs_io_zoned_wrap(inner, &seam.opts);
    if (!zio) {
        if (err && errsize)
            snprintf(err, errsize, "%s: cs_io_zoned_wrap failed", path);
        return ISO_ERR_IO;
    }
    return cs_open_io(zio, oopts, dev_out, err, errsize);
}

static iso_err raw_format_maybe_zoned(const char *path, const cs_format_opts *fopts, char *err, size_t errsize)
{
    const char *spec = cs_zoned_seam_spec();
    if (!spec)
        return cs_format(path, fopts, err, errsize);
    cs_zoned_seam seam;
    bool matched = false;
    iso_err rc = cs_zoned_seam_match(spec, path, &seam, &matched, err, errsize);
    if (rc != ISO_OK)
        return rc;
    if (!matched)
        return cs_format(path, fopts, err, errsize);
    cs_io_sync_opts iopts;
    cs_io_sync_opts_defaults(&iopts);
    iopts.read_only = false;
    iopts.direct = true;
    cs_io *inner = cs_io_sync_open(path, &iopts, err, errsize);
    if (!inner)
        return ISO_ERR_IO;
    cs_io *zio = cs_io_zoned_wrap(inner, &seam.opts);
    if (!zio) {
        if (err && errsize)
            snprintf(err, errsize, "%s: cs_io_zoned_wrap failed", path);
        return ISO_ERR_IO;
    }
    cs_format_opts fo = *fopts;
    if (fo.block_size == 0)
        fo.block_size = CS_DEFAULT_BLOCK_SIZE;
    rc = cs_format_io(zio, &fo, err, errsize);
    cs_io_close(zio);
    return rc;
}
#else
static iso_err raw_open_cs_maybe_zoned(const char *path, const cs_open_opts *oopts, cs_device **dev_out,
                                       char *err, size_t errsize)
{
    return cs_open(path, oopts, dev_out, err, errsize);
}

static iso_err raw_format_maybe_zoned(const char *path, const cs_format_opts *fopts, char *err, size_t errsize)
{
    return cs_format(path, fopts, err, errsize);
}
#endif

int chunk_raw_flock_ex(int fd, bool retry)
{
    /* On Linux block devices, systemd-udevd takes a brief shared BSD flock() on IN_CLOSE_WRITE
     * while blkid probes a freshly closed device; retry briefly (retry: a block device, and an image the caller says may be probed) to avoid racing udev. */
    int tries = retry ? 50 : 1;
    for (int i = 0; i < tries; i++) {
        if (flock(fd, LOCK_EX | LOCK_NB) == 0)
            return 0;
        if (errno != EWOULDBLOCK && errno != EINTR)
            return -1;
        if (i + 1 < tries) {
            struct timespec ts = { 0, 10000000 }; /* 10 ms */
            nanosleep(&ts, NULL);
        }
    }
    errno = EWOULDBLOCK;
    return -1;
}

static int raw_format_impl(const char *path, const uint8_t store_id[16], const char *meta_text, size_t meta_len,
                     const char *disk_text, size_t disk_len, bool force, char *err, size_t errlen)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    if (!path || !*path || !store_id || !meta_text || meta_len == 0)
        return TSDB_ERR_INVALID;

    cs_probe_info pi;
    char ebuf[512] = {0};
    iso_err prc = cs_probe(path, &pi, ebuf, sizeof ebuf);
    if (prc != ISO_OK) {
        if (err && errlen)
            snprintf(err, errlen, "%s", ebuf[0] ? ebuf : iso_strerr(prc));
        return map_iso_err(prc);
    }

    cs_format_opts fopts;
    cs_format_opts_defaults(&fopts);
    memcpy(fopts.dev_uuid.b, store_id, 16);
    fopts.force = force;
    fopts.index64_past_index = true;
    fopts.path = path;
    /* Allow up to 64 MiB single-record chunks on real drives (>= 4 GiB) so almost all EC shards
     * land in a single record; on smaller non-zoned test images (< 4 GiB), aim for ~16 segments
     * so GC reserve only occupies a small fraction of the image instead of half of it. */
    if (pi.device_size >= (4ull << 30)) {
        fopts.max_chunk_bytes = 64u << 20;
    } else if (pi.device_size > (2ull << 20)) {
        uint64_t usable = pi.device_size - (1ull << 20);
        uint64_t seg = (usable / 16u) & ~4095ull;
        if (seg >= (1ull << 20) && seg < CS_DEFAULT_SEGMENT_BYTES)
            fopts.segment_bytes = seg;
    }

    iso_err rc = raw_format_maybe_zoned(path, &fopts, ebuf, sizeof ebuf);
    if (rc != ISO_OK) {
        if (err && errlen)
            snprintf(err, errlen, "%s", ebuf[0] ? ebuf : iso_strerr(rc));
        return rc == ISO_ERR_EXISTS ? TSDB_ERR_INVALID : map_iso_err(rc);
    }

    /* Open newly formatted device and persist META (and optional DISK) durably. */
    cs_open_opts oopts;
    cs_open_opts_defaults(&oopts);
    oopts.direct = true;
    cs_device *dev = NULL;
    rc = raw_open_cs_maybe_zoned(path, &oopts, &dev, ebuf, sizeof ebuf);
    if (rc != ISO_OK) {
        if (err && errlen)
            snprintf(err, errlen, "%s", ebuf[0] ? ebuf : iso_strerr(rc));
        return map_iso_err(rc);
    }

    rc = cs_repair(dev, &RAW_ID_META, meta_text, (uint32_t)meta_len, NULL, ISO_COMPRESS_NONE, 0,
                   (uint32_t)meta_len, NULL);
    if (rc == ISO_OK && disk_text && disk_len > 0)
        rc = cs_repair(dev, &RAW_ID_DISK, disk_text, (uint32_t)disk_len, NULL, ISO_COMPRESS_NONE, 0,
                       (uint32_t)disk_len, NULL);
    if (rc == ISO_OK)
        rc = cs_sync(dev, NULL);
    iso_err crc = cs_close(dev);
    if (rc == ISO_OK)
        rc = crc;
    if (rc != ISO_OK) {
        if (err && errlen)
            snprintf(err, errlen, "%s: writing raw store metadata failed: %s", path, iso_strerr(rc));
        return map_iso_err(rc);
    }
    return 0;
}

/* No raw store that a process has open may be formatted under it, whatever --force says: its later puts would be
 * acknowledged into a store it no longer reads, and lost at its next open. The open holds LOCK_EX on the path, so the
 * format takes it too, and holds it until the superblock, META and DISK are written and the device is closed. (A block
 * device is also held by cs_format's exclusive open; an image has only this.) */
int chunk_raw_format(const char *path, const uint8_t store_id[16], const char *meta_text, size_t meta_len,
                     const char *disk_text, size_t disk_len, bool force, char *err, size_t errlen)
{
    if (!path || !*path)
        return TSDB_ERR_INVALID;
    struct stat st;
    int lfd = open(path, O_RDONLY | O_CLOEXEC);
    if (lfd >= 0 && fstat(lfd, &st) == 0) {
        if (chunk_raw_flock_ex(lfd, S_ISBLK(st.st_mode)) != 0) {
            int e = errno;
            close(lfd);
            if (err && errlen)
                snprintf(err, errlen, "%s is open in another process; --force does not override this", path);
            return e == EWOULDBLOCK ? CHUNK_ERR_BUSY : TSDB_ERR_IO;
        }
    } else if (lfd >= 0) {
        close(lfd);
        lfd = -1;
    }
    /* (a path that cannot be opened is left to the format's own refusal, which says why) */
    int rc = raw_format_impl(path, store_id, meta_text, meta_len, disk_text, disk_len, force, err, errlen);
    if (lfd >= 0)
        close(lfd);
    return rc;
}

/* A host-managed (zoned) drive keeps its backup superblock at the end of its conventional zones (cs_dev.c), not in its
 * last block: raw_no_superblock cannot say "never ours" for it from the last block alone. */
static bool raw_host_managed(int fd)
{
#ifdef __linux__
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISBLK(st.st_mode))
        return false;
    static const char *const fmt[] = {"/sys/dev/block/%u:%u/queue/zoned", "/sys/dev/block/%u:%u/../queue/zoned"};
    for (size_t i = 0; i < sizeof fmt / sizeof *fmt; i++) {
        char p[128], v[32] = {0};
        snprintf(p, sizeof p, fmt[i], major(st.st_rdev), minor(st.st_rdev));
        int zfd = open(p, O_RDONLY | O_CLOEXEC);
        if (zfd < 0)
            continue;
        ssize_t k = read(zfd, v, sizeof v - 1);
        close(zfd);
        return k > 0 && strncmp(v, "none", 4) != 0;
    }
#else
    (void)fd;
#endif
    return false;
}

/* True when block 0 and every place a backup superblock may lie (the last block, for each block size a format can
 * choose) were read and none of them carries our magic: a device that was never ours, or was wiped. A copy that is
 * there but damaged, or a read that fails, is NOT this (the device is ours and hurt, or cannot be told); nor is a
 * host-managed drive, whose backup lies elsewhere. */
static bool raw_no_superblock(const char *path)
{
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return false;
    if (raw_host_managed(fd)) {
        close(fd);
        return false; /* keep CORRUPT: the backup is not where this looks */
    }
    bool none = false;
    off_t size = lseek(fd, 0, SEEK_END);
    uint8_t magic[8];
    if (size > 0 && pread(fd, magic, sizeof magic, 0) == (ssize_t)sizeof magic && memcmp(magic, CS_SB_MAGIC, 8) != 0) {
        none = true;
        for (uint32_t bs = CS_MIN_BLOCK_SIZE; none && bs <= CS_MAX_BLOCK_SIZE; bs <<= 1) {
            if ((uint64_t)size < 2ull * bs)
                break;
            off_t off = (off_t)(((uint64_t)size / bs - 1) * bs);
            if (pread(fd, magic, sizeof magic, off) != (ssize_t)sizeof magic || !memcmp(magic, CS_SB_MAGIC, 8))
                none = false;
        }
    }
    close(fd);
    return none;
}

static int raw_sys_read(const char *path, const cs_chunk_id *sys_id, char *buf, size_t cap, size_t *got_out)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    if (got_out)
        *got_out = 0;
    if (!path || !*path || !buf || cap == 0)
        return TSDB_ERR_INVALID;
    cs_open_opts oopts;
    cs_open_opts_defaults(&oopts);
    oopts.read_only = true;
    oopts.direct = true;
    cs_device *dev = NULL;
    char ebuf[256] = {0};
    iso_err rc = raw_open_cs_maybe_zoned(path, &oopts, &dev, ebuf, sizeof ebuf);
    if (rc != ISO_OK) {
        bool notours = rc == ISO_ERR_INVAL || (rc == ISO_ERR_CORRUPT && raw_no_superblock(path)); /* "run tsdb disk init" */
        /* A drive that is not a store yet (blank, or another product's) is the normal answer for a new drive and says nothing:
         * tsdbd asks every second while it waits for a replacement. The other errors name the path and the reason;
         * without it a refused open (EACCES: the file mode, a systemd DevicePolicy, a cgroup device filter) reads as a
         * broken drive ("I/O error"). Once per path and reason: a poll must not write a line a second. */
        if (!notours) {
            int e = 0; /* asked again: errno does not survive the open's own cleanup */
            int pfd = open(path, O_RDONLY | O_NONBLOCK | O_NOCTTY | O_CLOEXEC);
            if (pfd < 0)
                e = errno;
            else
                close(pfd);
            if (e == EACCES || e == EPERM) {
                if (chunk_raw_say_once(path, e))
                    fprintf(stderr, "tsdb: %s: %s (the service user needs read and write access to the device)\n",
                            path, strerror(e));
            } else if (ebuf[0] && chunk_raw_say_once(path, (int)rc) /* negative: never an errno */) {
                /* The library's text for a blank or foreign drive ends in the advice of another product's tool
                 * (`isod device init`, which erases the drive); ours is `tsdb disk init`. */
                char *adv = strstr(ebuf, " Use `isod");
                if (adv)
                    *adv = 0;
                fprintf(stderr, "tsdb: %s%s\n", ebuf, adv ? " (`tsdb disk init` formats a new drive)" : "");
            }
        }
        return notours ? TSDB_ERR_NOTFOUND : map_iso_err(rc);
    }

    uint32_t len = (uint32_t)cap;
    rc = cs_get(dev, sys_id, buf, &len);
    (void)cs_close(dev);
    if (rc == ISO_ERR_RANGE)
        return TSDB_ERR_CORRUPT;
    if (rc != ISO_OK)
        return map_iso_err(rc);
    if (got_out)
        *got_out = len;
    return 0;
}

static iso_err raw_mark_if_hurt(cs_device *dev);

static int raw_sys_write(const char *path, const cs_chunk_id *sys_id, const char *buf, size_t len,
                         char *err, size_t errlen)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    if (!path || !*path || !buf || len == 0)
        return TSDB_ERR_INVALID;
    struct stat st;
    if (stat(path, &st) != 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    int lfd = open(path, O_RDONLY | O_CLOEXEC);
    if (lfd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    if (chunk_raw_flock_ex(lfd, S_ISBLK(st.st_mode)) != 0) {
        int e = errno;
        close(lfd);
        if (err && errlen)
            snprintf(err, errlen, "%s: device is busy", path);
        return e == EWOULDBLOCK ? CHUNK_ERR_BUSY : TSDB_ERR_IO;
    }
    cs_open_opts oopts;
    cs_open_opts_defaults(&oopts);
    oopts.direct = true;
    cs_device *dev = NULL;
    char ebuf[256] = {0};
    iso_err rc = raw_open_cs_maybe_zoned(path, &oopts, &dev, ebuf, sizeof ebuf);
    if (rc != ISO_OK) {
        close(lfd);
        if (err && errlen)
            snprintf(err, errlen, "%s", ebuf[0] ? ebuf : iso_strerr(rc));
        return map_iso_err(rc);
    }
    /* This open walks the log in place of the store's next one: what it finds lost must be marked here, or the close's
     * checkpoint hides it and a volume whose newest fence is gone opens sure (a disk adopted from a server that died). */
    rc = raw_mark_if_hurt(dev);
    if (rc != ISO_OK) {
        cs_abandon(dev);
        close(lfd);
        if (err && errlen)
            snprintf(err, errlen, "%s: cannot write the fence mark: %s", path, iso_strerr(rc));
        return map_iso_err(rc);
    }
    rc = raw_system_with_gc(dev, sys_id, buf, (uint32_t)len);
    if (rc == ISO_OK)
        rc = cs_sync(dev, NULL);
    iso_err crc = cs_close(dev);
    close(lfd);
    if (rc == ISO_OK)
        rc = crc;
    if (rc != ISO_OK) {
        if (err && errlen)
            snprintf(err, errlen, "%s: %s", path, iso_strerr(rc));
        return map_iso_err(rc);
    }
    return 0;
}

int chunk_raw_meta_text_read(const char *path, char *buf, size_t cap, size_t *got_out)
{
    return raw_sys_read(path, &RAW_ID_META, buf, cap, got_out);
}

int chunk_raw_meta_text_write(const char *path, const char *buf, size_t len, char *err, size_t errlen)
{
    return raw_sys_write(path, &RAW_ID_META, buf, len, err, errlen);
}

int chunk_raw_disk_text_read(const char *path, char *buf, size_t cap, size_t *got_out)
{
    return raw_sys_read(path, &RAW_ID_DISK, buf, cap, got_out);
}

int chunk_raw_disk_text_write(const char *path, const char *buf, size_t len, char *err, size_t errlen)
{
    return raw_sys_write(path, &RAW_ID_DISK, buf, len, err, errlen);
}

int chunk_raw_disk_write_open(chunk_raw_store *rs, const void *buf, size_t len)
{
    if (!rs || !rs->dev || !buf || len == 0)
        return TSDB_ERR_INVALID;
    if (rs->read_only)
        return TSDB_ERR_READONLY;
    iso_err rc = raw_system_with_gc(rs->dev, &RAW_ID_DISK, buf, (uint32_t)len);
    if (rc == ISO_OK)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

/* ---------------------------------------------------------------- open / close / health / stats */

#define RAW_EPOCH_MAGIC "TSDBEPO2"
#define RAW_EPOCH_VERSION 2u
#define RAW_EPOCH_BYTES 48u
#define RAW_MARK_MAGIC "TSDBUNS1"
#define RAW_MARK_BYTES 24u

/* A fence record: magic, version, volume, epoch, generation, `mark` (the store's unsure mark in force when it was
 * written: a volume is sure only when both its copies carry the current mark), xxh64 of the rest. */
static void encode_epoch_rec(uint8_t out[RAW_EPOCH_BYTES], uint32_t vol, uint64_t epoch, uint64_t gen,
                             uint64_t mark)
{
    memcpy(out, RAW_EPOCH_MAGIC, 8);
    put_le32(out + 8, RAW_EPOCH_VERSION);
    put_le32(out + 12, vol);
    chunk_put_le64(out + 16, epoch);
    chunk_put_le64(out + 24, gen);
    chunk_put_le64(out + 32, mark);
    chunk_put_le64(out + 40, xxh64(out, 40, 0));
}

static bool decode_epoch_rec(const uint8_t in[RAW_EPOCH_BYTES], uint32_t expect_vol, uint64_t *epoch_out,
                             uint64_t *gen_out, uint64_t *mark_out)
{
    if (memcmp(in, RAW_EPOCH_MAGIC, 8) != 0)
        return false;
    if (get_le32(in + 8) != RAW_EPOCH_VERSION || get_le32(in + 12) != expect_vol)
        return false;
    if (xxh64(in, 40, 0) != chunk_le64(in + 40))
        return false;
    *epoch_out = chunk_le64(in + 16);
    *gen_out = chunk_le64(in + 24);
    *mark_out = chunk_le64(in + 32);
    return true;
}

static void encode_mark_rec(uint8_t out[RAW_MARK_BYTES], uint64_t seq)
{
    memcpy(out, RAW_MARK_MAGIC, 8);
    chunk_put_le64(out + 8, seq);
    chunk_put_le64(out + 16, xxh64(out, 16, 0));
}

static bool decode_mark_rec(const uint8_t in[RAW_MARK_BYTES], uint64_t *seq_out)
{
    if (memcmp(in, RAW_MARK_MAGIC, 8) != 0 || xxh64(in, 16, 0) != chunk_le64(in + 16))
        return false;
    *seq_out = chunk_le64(in + 8);
    return true;
}

/* The open's walk of the log dropped a record or could not read one. */
static bool raw_log_hurt(cs_device *dev)
{
    cs_stats s;
    memset(&s, 0, sizeof s);
    cs_stat(dev, &s);
    return s.log_damaged || s.log_damage_stop_block || s.log_read_stop || s.log_reconcile;
}

static iso_err raw_mark_write(cs_device *dev, uint64_t seq)
{
    uint8_t rec[RAW_MARK_BYTES];
    encode_mark_rec(rec, seq);
    iso_err rc = raw_system_with_gc(dev, &RAW_ID_UNSURE, rec, sizeof rec);
    return rc == ISO_OK ? cs_sync(dev, NULL) : rc;
}

/* The mark in force; false when its record is there and cannot be used. */
static bool raw_mark_read(cs_device *dev, uint64_t *seq)
{
    uint8_t rec[RAW_MARK_BYTES];
    uint32_t len = sizeof rec;
    *seq = 0;
    iso_err rc = cs_get(dev, &RAW_ID_UNSURE, rec, &len);
    return rc == ISO_ERR_NOTFOUND || (rc == ISO_OK && len == RAW_MARK_BYTES && decode_mark_rec(rec, seq));
}

struct fence_ids {
    cs_chunk_id *id;
    size_t n, cap;
    bool nomem;
};

static bool fence_ids_cb(void *user, const cs_chunk_id *id, const cs_chunk_info *info)
{
    (void)info;
    struct fence_ids *f = user;
    if (!is_raw_epoch_id(id, NULL, NULL))
        return true;
    if (f->n == f->cap) {
        size_t nc = f->cap ? f->cap * 2 : 16;
        cs_chunk_id *ni = realloc(f->id, nc * sizeof *ni);
        if (!ni) {
            f->nomem = true;
            return false;
        }
        f->id = ni;
        f->cap = nc;
    }
    f->id[f->n++] = *id;
    return true;
}

/* For a writable open that is not the store's own (raw_sys_write): the unsure mark chunk_raw_open would have written,
 * one above every mark the records still show. Nothing on a log that was whole. */
static iso_err raw_mark_if_hurt(cs_device *dev)
{
    if (!raw_log_hurt(dev))
        return ISO_OK;
    uint64_t seq = 0;
    (void)raw_mark_read(dev, &seq);
    struct fence_ids f = {0};
    cs_iterate_index(dev, fence_ids_cb, &f);
    for (size_t i = 0; !f.nomem && i < f.n; i++) {
        uint32_t vol = 0, len = RAW_EPOCH_BYTES;
        uint8_t rec[RAW_EPOCH_BYTES];
        uint64_t ep, gen, mark;
        (void)is_raw_epoch_id(&f.id[i], &vol, NULL);
        if (cs_get(dev, &f.id[i], rec, &len) == ISO_OK && len == RAW_EPOCH_BYTES &&
            decode_epoch_rec(rec, vol, &ep, &gen, &mark) && mark > seq)
            seq = mark;
    }
    free(f.id);
    return f.nomem ? ISO_ERR_NOMEM : raw_mark_write(dev, seq + 1);
}

/* Test hook (chunk_raw_test_epoch_eio): the read of one fence copy at open fails as a bad sector does. */
static _Atomic uint64_t eio_key = UINT64_MAX; /* volume << 2 | mask of the copies that fail, UINT64_MAX: none */

static bool epoch_read_eio(uint32_t vol, unsigned copy)
{
    uint64_t k = atomic_load(&eio_key);
    return k != UINT64_MAX && (k >> 2) == vol && ((k & 3u) & (1u << copy)) != 0;
}

struct scan_vol {
    uint32_t vol;
    bool copy[2]; /* a fence record of that copy is in the index */
    bool data;    /* a data chunk of the volume is */
};

typedef struct open_scan_ctx {
    chunk_raw_store *rs;
    const saved_cat *saved;
    struct scan_vol *vols;
    size_t n_vols, cap_vols;
    struct scan_miss {
        cs_chunk_id id;
        uint64_t blk; /* where its record lies: the headers of the misses are read in this order */
    } *miss_ids;
    size_t n_miss, cap_miss;
    bool hdr_unread;       /* a live piece 0's header could not be read: its piece count is unknown */
    cs_chunk_id *cont_ids; /* continuation pieces (0x40 | pos) found: kept only where a chunk's piece 0 names them */
    size_t n_cont, cap_cont;
    int err;
} open_scan_ctx;

static struct scan_vol *scan_vol_get(open_scan_ctx *c, uint32_t vol)
{
    for (size_t i = 0; i < c->n_vols; i++)
        if (c->vols[i].vol == vol)
            return &c->vols[i];
    if (c->n_vols == c->cap_vols) {
        size_t nc = c->cap_vols ? c->cap_vols * 2 : 8;
        struct scan_vol *nv = realloc(c->vols, nc * sizeof *nv);
        if (!nv) {
            c->err = TSDB_ERR_NOMEM;
            return NULL;
        }
        c->vols = nv;
        c->cap_vols = nc;
    }
    struct scan_vol *sv = &c->vols[c->n_vols++];
    memset(sv, 0, sizeof *sv);
    sv->vol = vol;
    return sv;
}

static bool open_scan_cb(void *user, const cs_chunk_id *id, const cs_chunk_info *info)
{
    open_scan_ctx *c = user;
    uint32_t vol = 0;
    uint16_t pos = 0;

    unsigned copy = 0;
    if (is_raw_epoch_id(id, &vol, &copy)) {
        struct scan_vol *sv = scan_vol_get(c, vol);
        if (!sv)
            return false;
        sv->copy[copy] = true;
        return true;
    }

    if (is_raw_piece0_id(id, &vol, &pos)) {
        struct scan_vol *dv = scan_vol_get(c, vol);
        if (!dv)
            return false;
        dv->data = true;
        const raw_cat_ent *hit = saved_cat_find(c->saved, id);
        if (hit && hit->volume == vol && hit->pos == pos) {
            if (cat_put_locked(c->rs, hit) != 0) {
                c->err = TSDB_ERR_NOMEM;
                return false;
            }
            return true;
        }
        if (c->n_miss == c->cap_miss) {
            size_t nc = c->cap_miss ? c->cap_miss * 2 : 64;
            struct scan_miss *nm = realloc(c->miss_ids, nc * sizeof *nm);
            if (!nm) {
                c->err = TSDB_ERR_NOMEM;
                return false;
            }
            c->miss_ids = nm;
            c->cap_miss = nc;
        }
        c->miss_ids[c->n_miss].id = *id;
        c->miss_ids[c->n_miss].blk = info->block;
        c->n_miss++;
        return true;
    }

    if ((id->b[0] & 0xC0u) == 0x40u && (id->b[0] & 0x3fu) < CHUNK_POS_MAX) {
        if (c->n_cont == c->cap_cont) {
            size_t nc = c->cap_cont ? c->cap_cont * 2 : 64;
            cs_chunk_id *nm = realloc(c->cont_ids, nc * sizeof *nm);
            if (!nm) {
                c->err = TSDB_ERR_NOMEM;
                return false;
            }
            c->cont_ids = nm;
            c->cap_cont = nc;
        }
        c->cont_ids[c->n_cont++] = *id;
    }
    return true;
}

static int miss_cmp(const void *a, const void *b)
{
    uint64_t x = ((const struct scan_miss *)a)->blk, y = ((const struct scan_miss *)b)->blk;
    return x < y ? -1 : x > y;
}

static int cid_cmp(const void *a, const void *b)
{
    return memcmp(((const cs_chunk_id *)a)->b, ((const cs_chunk_id *)b)->b, sizeof(((cs_chunk_id *)0)->b));
}

/* Removes the continuation pieces no live piece 0 names: what a crash between the pieces and piece 0 of a first write
 * left, or a delete whose tombstones for the tail did not all go out. Without this the collector copies them for ever
 * (nothing lists a continuation id). Needs every live piece 0 read: `complete` is false when one header could not
 * be (the tail of a chunk that is only unread must stay). Never run on a log walk that dropped or could not read a
 * record: the piece 0 of such a tail may be the record the disk will not read, and the tail is live then. Run with the
 * catalog filled, before the collector starts. */
static int sweep_orphan_pieces(chunk_raw_store *rs, const cs_chunk_id *cont, size_t n_cont, bool complete)
{
    if (!complete || n_cont == 0 || rs->max_chunk_bytes < CHUNK_HDR_BYTES)
        return 0;
    size_t need_n = 0, need_cap = 0;
    cs_chunk_id *need = NULL;
    for (size_t i = 0; i < rs->cat_cap; i++) {
        const raw_cat_ent *e = &rs->cat[i];
        if (e->state != 1 || e->size <= rs->max_chunk_bytes)
            continue;
        uint64_t np64 = 1ull + (e->size - 1ull) / rs->max_chunk_bytes;
        if (np64 > 65536ull)
            np64 = 65536ull;
        for (uint32_t p = 1; p < np64; p++) {
            if (need_n == need_cap) {
                size_t nc = need_cap ? need_cap * 2 : 64;
                cs_chunk_id *nn = realloc(need, nc * sizeof *nn);
                if (!nn) {
                    free(need);
                    return TSDB_ERR_NOMEM;
                }
                need = nn;
                need_cap = nc;
            }
            need[need_n++] = raw_data_id(e->volume, e->oid, e->pos, p);
        }
    }
    if (need_n > 1)
        qsort(need, need_n, sizeof *need, cid_cmp);
    size_t removed = 0, failed = 0;
    iso_err first = ISO_OK;
    for (size_t i = 0; i < n_cont; i++) {
        if (need_n && bsearch(&cont[i], need, need_n, sizeof *need, cid_cmp))
            continue;
        iso_err drc = cs_delete(rs->dev, &cont[i]);
        if (drc == ISO_OK) {
            removed++;
        } else if (drc != ISO_ERR_NOTFOUND && drc != ISO_ERR_FULL) { /* FULL: the store keeps the delete for later */
            if (failed++ == 0)
                first = drc;
        }
    }
    free(need);
    if (removed > 0) {
        fprintf(stderr, "tsdb: raw chunk store %s: removed %zu continuation piece(s) of no chunk\n", rs->path,
                removed);
        iso_err src = cs_sync(rs->dev, NULL);
        if (src != ISO_OK && failed++ == 0)
            first = src;
    }
    /* Housekeeping, never a reason to refuse a store that reads: a failed delete or sync is said here (a failed
     * device says it again at the next write) and the pieces wait for the next open. */
    if (failed)
        fprintf(stderr, "tsdb: raw chunk store %s: continuation pieces of no chunk: %zu step(s) failed (%s), "
                "left for the next open\n", rs->path, failed, iso_strerr(first));
    return 0;
}

struct ver_scan {
    unsigned ver;
    bool found;
};

static bool ver_scan_cb(void *user, const cs_chunk_id *id, const cs_chunk_info *info)
{
    (void)info;
    struct ver_scan *vs = user;
    unsigned ver = 0;
    if (is_other_epoch_id(id, &ver)) {
        vs->ver = ver;
        vs->found = true;
        return false;
    }
    return true;
}

static int raw_open_dev(const char *path, bool read_only, bool quiet, cs_device **dev)
{
    cs_open_opts oopts;
    cs_open_opts_defaults(&oopts);
    oopts.read_only = read_only;
    oopts.direct = true;
    char ebuf[256] = {0};
    iso_err irc = raw_open_cs_maybe_zoned(path, &oopts, dev, ebuf, sizeof ebuf);
    if (irc == ISO_OK)
        return 0;
    if (!quiet && irc != ISO_ERR_INVAL)
        fprintf(stderr, "tsdb: raw chunk store %s: open failed: %s\n", path, ebuf[0] ? ebuf : iso_strerr(irc));
    return irc == ISO_ERR_INVAL ? TSDB_ERR_NOTFOUND : map_iso_err(irc);
}

/* Is this a store the caller takes and this build reads: META first (a foreign store is called that, whatever else it
 * holds), then the versions of the fence records, from the index alone. Writes nothing. */
static int raw_check_store(cs_device *dev, const char *path, bool quiet, chunk_raw_accept_fn accept, void *arg)
{
    char meta[RAW_META_MAX];
    uint32_t mlen = sizeof meta;
    iso_err irc = cs_get(dev, &RAW_ID_META, meta, &mlen);
    if (irc != ISO_OK)
        return irc == ISO_ERR_RANGE ? TSDB_ERR_CORRUPT : map_iso_err(irc);
    int rc = accept ? accept(arg, meta, mlen) : 0;
    if (rc != 0)
        return rc;
    struct ver_scan vs = {0};
    cs_iterate_index(dev, ver_scan_cb, &vs);
    if (!vs.found)
        return 0;
    if (!quiet)
        fprintf(stderr,
                "tsdb: raw chunk store %s: EPOCH records of version %u, this build reads %u — this release needs "
                "a maintenance window: see its CHANGELOG (docs/release.md)\n",
                path, vs.ver, RAW_EPOCH_VERSION);
    return TSDB_ERR_CORRUPT;
}

int chunk_raw_open(const char *path, bool read_only, bool quiet, chunk_raw_accept_fn accept, void *arg,
                   chunk_raw_store **out, chunk_raw_vol **vols_out, size_t *nvols_out)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    *out = NULL;
    if (vols_out)
        *vols_out = NULL;
    if (nvols_out)
        *nvols_out = 0;

    struct stat st;
    if (stat(path, &st) != 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;

    int lfd = -1;
    if (!read_only) {
        lfd = open(path, O_RDONLY | O_CLOEXEC);
        if (lfd < 0)
            return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
        if (chunk_raw_flock_ex(lfd, S_ISBLK(st.st_mode)) != 0) {
            int busy = (errno == EWOULDBLOCK);
            if (busy && !quiet)
                fprintf(stderr, "tsdb: raw chunk store %s is open elsewhere\n", path);
            close(lfd);
            return busy ? CHUNK_ERR_BUSY : TSDB_ERR_IO;
        }
    }

    /* Whose store this is stands in META, a record of its own log, and a writable open of the device writes before
     * anyone can ask for a record: its epoch's root, a superblock put back from its backup, a segment header, what a
     * full store's collector moves. A foreign, swapped or other-version disk would be changed by the open that refuses
     * it, and what a later open must see of a damaged log would be gone. So a store is judged through a read-only device
     * first (its descriptor cannot write), the flock held from before that until the store is closed. The price is the
     * checkpoint read twice, and after a crash the log since it. */
    cs_device *dev = NULL;
    int orc = raw_open_dev(path, true, quiet, &dev);
    uint64_t check_reads = 0;
    if (orc == 0) {
        orc = raw_check_store(dev, path, quiet, accept, arg);
        if (orc != 0 || !read_only) {
            cs_stats rst;
            memset(&rst, 0, sizeof rst);
            cs_stat(dev, &rst);
            check_reads = rst.device_reads;
            cs_abandon(dev);
            dev = NULL;
        }
    }
    if (orc == 0 && !read_only)
        orc = raw_open_dev(path, false, quiet, &dev);
    if (orc != 0) {
        if (lfd >= 0)
            close(lfd);
        return orc;
    }

    chunk_raw_store *rs = calloc(1, sizeof *rs);
    if (!rs) {
        cs_abandon(dev);
        if (lfd >= 0)
            close(lfd);
        return TSDB_ERR_NOMEM;
    }
    rs->dev = dev;
    rs->lock_fd = lfd;
    rs->dev_id = st.st_dev ^ (dev_t)st.st_ino;
    rs->read_only = read_only;
    rs->check_reads = check_reads;
    rs->max_chunk_bytes = cs_max_chunk_bytes(dev);
    rs->block_size = cs_block_size(dev);
    rs->path = strdup(path);
    for (size_t i = 0; i < RAW_CHUNK_STRIPES; i++)
        pthread_mutex_init(&rs->chunk_mu[i], NULL);
    pthread_mutex_init(&rs->cat_mu, NULL);
    pthread_mutex_init(&rs->wbuf_mu, NULL);
    if (!rs->path) {
        rs->abandon = true;
        chunk_raw_close(rs);
        return TSDB_ERR_NOMEM;
    }

    /* Load optional catalog snapshot and reconcile against all live records on the device. */
    saved_cat saved;
    saved_cat_load(dev, &saved);

    open_scan_ctx scan = { .rs = rs, .saved = &saved };
    cs_iterate_index(dev, open_scan_cb, &scan); /* the index alone: no header read per chunk */
    free(saved.tab);

    int rc = scan.err;

    /* Load every volume's fence: two copies, the newer valid one wins. A volume opens unsure (puts and deletes wait
     * for the epoch of the metadata group) when a copy is missing, damaged or unreadable, the two disagree, its data
     * has no fence at all, or its fence is older than the store's unsure mark. The mark is what makes "a log walk
     * dropped a record" last: such a record can be the newest fence, which the older copy would then stand in for
     * without a word, and not for this open only (a clean close and a reopen walk nothing). An open that finds the log
     * hurt (or the mark itself lost or damaged) writes a mark one higher than any it can see, before anything else
     * is done on the store; a fence written by a raise carries the mark in force, so the volumes that were raised
     * since are sure and the others, and any volume created later, wait for chunk_store_raise.
     * What this leaves open: a crash between the log walk and the mark's record (the next open walks a log that no
     * longer looks hurt), and the mark's record itself rotted at the very end of the log (a torn tail), which no
     * volume raised since can show when none was raised. */
    chunk_raw_vol *vols = NULL;
    size_t nv = 0;
    bool log_hurt = raw_log_hurt(dev);
    bool hurt_open = log_hurt; /* the walk or the mark says records may be gone: no sweep that deletes on what it saw */
    if (rc == 0) {
        uint64_t mark_read = 0, max_fence_mark = 0;
        bool mark_bad = !raw_mark_read(dev, &mark_read);
        uint64_t *vmark = NULL;
        bool (*ok2)[2] = NULL;
        const char **why = NULL;
        if (scan.n_vols > 0) {
            vols = calloc(scan.n_vols, sizeof *vols);
            vmark = calloc(scan.n_vols, 2 * sizeof *vmark);
            ok2 = calloc(scan.n_vols, sizeof *ok2);
            why = calloc(scan.n_vols, sizeof *why);
            if (!vols || !vmark || !ok2 || !why)
                rc = TSDB_ERR_NOMEM;
        }
        for (size_t i = 0; rc == 0 && i < scan.n_vols; i++) {
            const struct scan_vol *sv = &scan.vols[i];
            uint64_t ep[2] = {0, 0}, gen[2] = {0, 0};
            for (unsigned c = 0; c < 2; c++) {
                if (!sv->copy[c])
                    continue;
                cs_chunk_id eid = raw_epoch_id(sv->vol, c);
                uint8_t rec[RAW_EPOCH_BYTES];
                uint32_t elen = sizeof rec;
                iso_err erc = epoch_read_eio(sv->vol, c) ? ISO_ERR_IO : cs_get(dev, &eid, rec, &elen);
                /* a sector the disk cannot read is one lost copy, as a flipped byte is: the other copy and the
                 * unsure state carry the volume; refusing the whole store would lose every volume on it */
                if (erc == ISO_ERR_IO && !quiet)
                    fprintf(stderr, "tsdb: raw chunk store %s: volume %u: fence copy %u cannot be read (I/O error)\n",
                            path, sv->vol, c);
                ok2[i][c] = erc == ISO_OK && elen == RAW_EPOCH_BYTES &&
                            decode_epoch_rec(rec, sv->vol, &ep[c], &gen[c], &vmark[2 * i + c]);
                if (ok2[i][c] && vmark[2 * i + c] > max_fence_mark)
                    max_fence_mark = vmark[2 * i + c];
            }
            vols[i].vol = sv->vol;
            bool *ok = ok2[i];
            if (ok[0] || ok[1]) {
                unsigned best = (ok[0] && (!ok[1] || gen[0] >= gen[1])) ? 0 : 1;
                vols[i].epoch = ep[best];
                vols[i].gen = gen[best];
                vols[i].slot = (uint8_t)best;
                /* every raise writes both copies: two valid copies of one epoch and two generations are the only
                 * sure state (a raise that lost its last record leaves them apart) */
                vols[i].unsure = !(ok[0] && ok[1]) || gen[0] == gen[1] || ep[0] != ep[1];
                why[i] = !(ok[0] && ok[1]) ? "a copy is missing, damaged or unreadable" : "its two copies differ";
            } else {
                vols[i].unsure = true;
                why[i] = "no valid copy";
            }
        }
        nv = rc == 0 ? scan.n_vols : 0;
        if (rc == 0) {
            /* a fence that carries a mark above the record's: the record was lost (the log's tail) */
            bool lost = max_fence_mark > mark_read;
            bool hurt = log_hurt || mark_bad || lost;
            hurt_open = hurt;
            uint64_t seq = mark_read > max_fence_mark ? mark_read : max_fence_mark;
            if (hurt)
                seq++;
            if (hurt && !read_only) {
                iso_err wrc = raw_mark_write(dev, seq);
                if (wrc != ISO_OK) {
                    if (!quiet)
                        fprintf(stderr, "tsdb: raw chunk store %s: cannot write its fence mark (%s): the open fails\n",
                                path, iso_strerr(wrc));
                    rc = map_iso_err(wrc);
                }
            }
            rs->mark_seq = hurt || mark_read > 0 ? seq : 0;
            for (size_t i = 0; rc == 0 && i < nv; i++) {
                chunk_raw_vol *v = &vols[i];
                const bool *ok = ok2[i];
                bool older = false;
                for (unsigned c = 0; c < 2; c++)
                    if (ok[c] && vmark[2 * i + c] < rs->mark_seq)
                        older = true;
                if (older && !v->unsure)
                    why[i] = "the log had damage since its last raise";
                v->unsure |= older;
                if (v->unsure && !quiet)
                    fprintf(stderr,
                            "tsdb: raw chunk store %s: volume %u: its fence is not certain (%s): opens with epoch %" PRIu64
                            ", puts and deletes wait for the epoch of the metadata group\n",
                            path, v->vol, why[i], v->epoch);
            }
        }
        free(why);
        free(vmark);
        free(ok2);
    }
    if (rc == 0) {
        if (vols_out)
            *vols_out = vols;
        else
            free(vols);
        if (nvols_out)
            *nvols_out = nv;
    } else {
        free(vols);
    }

    /* Populate catalog entries for any live data chunks absent from the saved catalog, in the order their records lie
     * on the device (a sorted pass over a disk, not one seek per chunk in hash order). A header that cannot be read
     * or does not decode is one damaged chunk, never a reason to refuse the store: it stays out of the catalog (the
     * id holds a hash of the oid, so no name can be made of it), the metadata group's reconcile sees the position
     * missing and refills it, and the put over the same id replaces the bad record. A device that fails the
     * read of more than RAW_OPEN_IO_HDR_MAX headers (or has failed) fails the open: that disk is then DOWN. */
    if (scan.n_miss > 1)
        qsort(scan.miss_ids, scan.n_miss, sizeof *scan.miss_ids, miss_cmp);
    size_t bad_hdrs = 0, io_hdrs = 0;
    for (size_t i = 0; rc == 0 && i < scan.n_miss; i++) {
        uint32_t vol = 0;
        uint16_t pos = 0;
        if (!is_raw_piece0_id(&scan.miss_ids[i].id, &vol, &pos))
            continue;
        uint8_t hb[CHUNK_HDR_BYTES];
        cs_chunk_info info;
        iso_err grc = cs_read_range_direct(dev, &scan.miss_ids[i].id, 0, CHUNK_HDR_BYTES, hb, &info);
        if (grc == ISO_OK) {
            chunk_hdr h;
            if (chunk_hdr_decode(hb, &h) == 0 && h.pos == pos) {
                raw_cat_ent e;
                memset(&e, 0, sizeof e);
                e.state = 1;
                e.pos = pos;
                e.volume = vol;
                memcpy(e.oid, h.oid, 16);
                memcpy(e.vuuid, h.vuuid, 16);
                e.epoch = h.epoch;
                e.size = chunk_file_size(&h.g, h.pos);
                e.cid = scan.miss_ids[i].id;
                rc = cat_put_locked(rs, &e);
                continue;
            }
        } else if (grc == ISO_ERR_IO) {
            /* A few unreadable sectors are damage to those chunks; a drive that reads none of its headers is a dead
             * drive, which must be DOWN (rebuilt elsewhere), not an empty store that is UP. Each failed read costs an
             * HDD seconds of retries too, so the open does not go on for ever. */
            if (++io_hdrs > RAW_OPEN_IO_HDR_MAX || cs_failed(dev)) {
                if (!quiet)
                    fprintf(stderr, "tsdb: raw chunk store %s: %zu record headers cannot be read: the device is "
                            "failing\n", path, io_hdrs);
                rc = TSDB_ERR_IO;
                continue;
            }
        }
        scan.hdr_unread = true;
        if (!quiet && bad_hdrs++ < 8)
            fprintf(stderr, "tsdb: raw chunk store %s: volume %u position %u: the record header %s: the chunk is left "
                    "out, to be refilled\n", path, vol, (unsigned)pos,
                    grc == ISO_OK ? "does not decode" : grc == ISO_ERR_IO ? "cannot be read" : "is not there");
    }
    if (!quiet && bad_hdrs > 8)
        fprintf(stderr, "tsdb: raw chunk store %s: %zu record headers in all could not be used\n", path, bad_hdrs);
    rs->cat_dirty = (scan.n_miss > 0);
    if (rc == 0 && !read_only && !hurt_open)
        rc = sweep_orphan_pieces(rs, scan.cont_ids, scan.n_cont, !scan.hdr_unread);
    free(scan.cont_ids);

    free(scan.vols);
    free(scan.miss_ids);

    if (rc != 0) {
        if (vols_out) { free(*vols_out); *vols_out = NULL; }
        if (nvols_out) *nvols_out = 0;
        rs->abandon = true;
        chunk_raw_close(rs);
        return rc;
    }

    /* Start background segment garbage collection for writable stores. */
    if (!read_only) {
        cs_gc_opts gopts;
        memset(&gopts, 0, sizeof gopts);
        gopts.idle_ns = 500ull * 1000000ull; /* 500 ms */
        snprintf(gopts.thread_name, sizeof gopts.thread_name, "tsdb-rawgc");
        if (cs_gc_start(dev, &gopts) == ISO_OK)
            rs->gc_started = true;
    }

    *out = rs;
    return 0;
}

void chunk_raw_close(chunk_raw_store *rs)
{
    if (!rs)
        return;
    if (rs->dev) {
        if (rs->gc_started) {
            cs_gc_stop(rs->dev);
            rs->gc_started = false;
        }
        if (rs->abandon) {
            /* A refused or failed open leaves the disk as it found it: a checkpoint here would hide a damaged log
             * (the next open walks nothing, sees no damage and no unsure mark was written) and would write into a
             * store of another version that this build refused. */
            cs_abandon(rs->dev);
        } else {
            if (!rs->read_only)
                cat_save(rs);
            (void)cs_close(rs->dev);
        }
        rs->dev = NULL;
    }
    if (rs->lock_fd >= 0) {
        close(rs->lock_fd);
        rs->lock_fd = -1;
    }
    for (size_t i = 0; i < RAW_CHUNK_STRIPES; i++)
        pthread_mutex_destroy(&rs->chunk_mu[i]);
    pthread_mutex_destroy(&rs->cat_mu);
    for (int i = 0; i < rs->wbuf_n; i++)
        free(rs->wbuf_ptrs[i]);
    pthread_mutex_destroy(&rs->wbuf_mu);
    free(rs->cat);
    free(rs->path);
    free(rs);
}

void chunk_raw_abandon(chunk_raw_store *rs)
{
    if (rs)
        rs->abandon = true;
    chunk_raw_close(rs);
}

bool chunk_raw_failed(const chunk_raw_store *rs)
{
    return !rs || !rs->dev || cs_failed(rs->dev);
}

int chunk_raw_probe_alive(chunk_raw_store *rs)
{
    if (!rs || !rs->dev)
        return TSDB_ERR_IO;
    iso_err rc = cs_probe_alive(rs->dev);
    return map_iso_err(rc);
}

int chunk_raw_fs_stats(chunk_raw_store *rs, uint64_t *used_out, uint64_t *avail_out, uint64_t *total_out)
{
    if (!rs || !rs->dev)
        return -1;
    cs_stats s;
    memset(&s, 0, sizeof s);
    (void)cs_stat_nowait(rs->dev, &s);
    uint64_t total = s.total_bytes;
    if (total == 0)
        return -1;
    /* Full is where puts stop, not where the last segment is gone: the log refuses a put at its put line (the
     * free-segment reserve) and the collector takes nothing worth taking (`gc_live_full`), which on big chunks is
     * well below the fill marks that count live bytes. Reported as full from there, the fill mark and the store cap
     * refuse in time and a put that finds no room is an ordinary refusal. */
    bool full = s.log_full || s.host_full || (s.free_bytes == 0 && s.gc_live_full);
    uint64_t used = full ? total : (s.live_bytes <= total ? s.live_bytes : total);
    uint64_t avail = full ? 0 : (total > used ? total - used : 0);
    if (used_out)
        *used_out = used;
    if (avail_out)
        *avail_out = avail;
    if (total_out)
        *total_out = total;
    return 0;
}

/* ---------------------------------------------------------------- epoch, put, del */

uint64_t chunk_raw_mark_seq(const chunk_raw_store *rs)
{
    return rs ? rs->mark_seq : 0;
}

int chunk_raw_epoch_store(chunk_raw_store *rs, uint32_t volume, uint64_t epoch, uint64_t gen, unsigned copy,
                          bool sure)
{
    if (!rs || !rs->dev || copy > 1)
        return TSDB_ERR_IO;
    if (rs->read_only)
        return TSDB_ERR_READONLY;
    cs_chunk_id eid = raw_epoch_id(volume, copy);
    uint8_t buf[RAW_EPOCH_BYTES];
    /* sure = false: a fence made where the store cannot know what an earlier one was (a volume created after the
     * mark): it carries no mark, so a reopen finds it unsure until chunk_store_raise */
    encode_epoch_rec(buf, volume, epoch, gen, sure ? rs->mark_seq : 0);
    /* A fence is what lets a full store go on freeing space (a delete raises it first), so it is written like a
     * tombstone, past the put line (raw_system_with_gc). */
    iso_err rc = raw_system_with_gc(rs->dev, &eid, buf, sizeof buf);
    if (rc == ISO_OK && chunk_mutant != CHUNK_MUT_EPOCH_NOSYNC)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

bool chunk_raw_exists(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return false;
    cs_chunk_id cid = raw_data_id(volume, oid, pos, 0);
    return cs_exists(rs->dev, &cid) || raw_named(rs, volume, oid, pos);
}

bool chunk_raw_cat_lookup(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                          uint8_t vuuid_out[16], uint64_t *epoch_out, uint64_t *size_out)
{
    if (!rs || pos >= CHUNK_POS_MAX)
        return false;
    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    bool found = false;
    pthread_mutex_lock(&rs->cat_mu);
    if (rs->cat_cap > 0) {
        size_t mask = rs->cat_cap - 1;
        size_t idx = (size_t)cid_hash(&cid0) & mask;
        for (;;) {
            const raw_cat_ent *e = &rs->cat[idx];
            if (e->state == 0)
                break;
            if (e->state == 1 && memcmp(e->cid.b, cid0.b, 16) == 0 &&
                e->volume == volume && e->pos == pos && memcmp(e->oid, oid, 16) == 0) {
                if (vuuid_out)
                    memcpy(vuuid_out, e->vuuid, 16);
                if (epoch_out)
                    *epoch_out = e->epoch;
                if (size_out)
                    *size_out = e->size;
                found = true;
                break;
            }
            idx = (idx + 1) & mask;
        }
    }
    pthread_mutex_unlock(&rs->cat_mu);
    return found;
}

uint8_t *chunk_raw_buf_get(chunk_raw_store *rs, size_t payload_len, size_t *alloc_out)
{
    if (alloc_out)
        *alloc_out = 0;
    if (!rs)
        return NULL;
    size_t bs = rs->block_size ? rs->block_size : CS_DEFAULT_BLOCK_SIZE;
    if (payload_len > SIZE_MAX - CS_REC_HDR_SIZE - bs)
        return NULL;
    size_t need = (CS_REC_HDR_SIZE + payload_len + bs - 1) & ~(bs - 1);

    uint8_t *base = NULL;
    size_t cap = 0;
    if (need <= RAW_WBUF_POOL_CAP) {
        pthread_mutex_lock(&rs->wbuf_mu);
        int best = -1;
        for (int i = 0; i < rs->wbuf_n; i++) {
            if (rs->wbuf_caps[i] >= need && (best < 0 || rs->wbuf_caps[i] < rs->wbuf_caps[best]))
                best = i;
        }
        if (best >= 0) {
            base = rs->wbuf_ptrs[best];
            cap = rs->wbuf_caps[best];
            rs->wbuf_n--;
            rs->wbuf_ptrs[best] = rs->wbuf_ptrs[rs->wbuf_n];
            rs->wbuf_caps[best] = rs->wbuf_caps[rs->wbuf_n];
        }
        pthread_mutex_unlock(&rs->wbuf_mu);
    }
    if (!base) {
        void *p = NULL;
        if (posix_memalign(&p, bs, need) != 0)
            return NULL;
        base = p;
        cap = need;
    }
    if (alloc_out)
        *alloc_out = cap;
    return base + CS_REC_HDR_SIZE;
}

void chunk_raw_buf_put(chunk_raw_store *rs, uint8_t *payload_ptr, size_t alloc_cap)
{
    if (!payload_ptr)
        return;
    uint8_t *base = payload_ptr - CS_REC_HDR_SIZE;
    if (rs && alloc_cap > 0 && alloc_cap <= RAW_WBUF_POOL_CAP) {
        pthread_mutex_lock(&rs->wbuf_mu);
        if (rs->wbuf_n < RAW_WBUF_POOL_MAX) {
            rs->wbuf_ptrs[rs->wbuf_n] = base;
            rs->wbuf_caps[rs->wbuf_n] = alloc_cap;
            rs->wbuf_n++;
            pthread_mutex_unlock(&rs->wbuf_mu);
            return;
        }
        /* Replace a smaller pooled buffer so the pool adapts up to the working set size. */
        int smallest = 0;
        for (int i = 1; i < rs->wbuf_n; i++)
            if (rs->wbuf_caps[i] < rs->wbuf_caps[smallest])
                smallest = i;
        if (alloc_cap > rs->wbuf_caps[smallest]) {
            uint8_t *evict = rs->wbuf_ptrs[smallest];
            rs->wbuf_ptrs[smallest] = base;
            rs->wbuf_caps[smallest] = alloc_cap;
            pthread_mutex_unlock(&rs->wbuf_mu);
            free(evict);
            return;
        }
        pthread_mutex_unlock(&rs->wbuf_mu);
    }
    free(base);
}

void chunk_raw_hash_img(const uint8_t *img, size_t img_len, uint8_t hash_out[32])
{
    if (!hash_out)
        return;
    iso_hash h;
    iso_hash_buf(&h, img, img_len);
    memcpy(hash_out, h.b, 32);
}

int chunk_raw_put_append(chunk_raw_store *rs, uint32_t volume, const chunk_hdr *h,
                         uint8_t *img, size_t img_len, const uint8_t *pre_hash,
                         bool framed, bool replace_only, uint64_t *wseq_out)
{
    if (wseq_out)
        *wseq_out = 0;
    if (!rs || !rs->dev || !h || !img || img_len < CHUNK_HDR_BYTES + CHUNK_FTR_BYTES)
        return TSDB_ERR_INVALID;
    if (rs->read_only)
        return TSDB_ERR_READONLY;
    cs_chunk_id cid0 = raw_data_id(volume, h->oid, h->pos, 0);
    uint32_t cap = rs->max_chunk_bytes;
    if (cap < CHUNK_HDR_BYTES)
        return TSDB_ERR_INVALID;

    pthread_mutex_t *cmu = &rs->chunk_mu[(size_t)cid_hash(&cid0) & (RAW_CHUNK_STRIPES - 1u)];
    pthread_mutex_lock(cmu);
    if (replace_only && !cs_exists(rs->dev, &cid0) && !raw_named(rs, volume, h->oid, h->pos)) {
        pthread_mutex_unlock(cmu);
        return TSDB_ERR_NOTFOUND;
    }

    if (img_len <= cap) {
        iso_hash ph;
        const iso_hash *hp = NULL;
        if (pre_hash) {
            memcpy(ph.b, pre_hash, 32);
            hp = &ph;
        }
        const void *arg = framed ? (const void *)(img - CS_REC_HDR_SIZE) : (const void *)img;
        iso_err rc = raw_repair_with_gc_ex(rs->dev, &cid0, arg, (uint32_t)img_len, hp, true, framed, wseq_out);
        if (rc != ISO_OK) {
            pthread_mutex_unlock(cmu);
            return map_iso_err(rc);
        }
    } else {
        /* Write continuation pieces 1..np-1 first and sync them before committing piece 0 so
         * piece 0 never becomes visible with missing tail pieces after a crash. */
        uint64_t np64 = 1ull + ((uint64_t)img_len - 1ull) / cap;
        if (np64 > 65536ull) {
            pthread_mutex_unlock(cmu);
            return TSDB_ERR_INVALID;
        }
        uint32_t np = (uint32_t)np64;
        /* The pieces' ids do not depend on the write, so a rewrite (heal, repair put) of a chunk that is already there
         * replaces its pieces one by one. A refused or failed rewrite must not delete pieces then: they may be the
         * only copy of the old chunk's tail. A mixture of old and new pieces stays valid, since a rewrite carries the
         * same object in the same geometry (header, sums and footer are byte for byte the same: the precondition of
         * every caller of a replace, heal, sfill and repair put, which carry the object's writer_epoch in the header;
         * a plain put over a live chunk at another header epoch would leave a refused rewrite torn). Only a chunk that was
         * not there leaves pieces nobody names, and those are removed here (and by the open's sweep after a crash). */
        const bool live = cs_exists(rs->dev, &cid0);
        for (uint32_t p = 1; p < np; p++) {
            size_t off = (size_t)p * cap;
            uint32_t plen = (uint32_t)(img_len - off < cap ? img_len - off : cap);
            cs_chunk_id pid = raw_data_id(volume, h->oid, h->pos, p);
            iso_err rc = raw_repair_with_gc_ex(rs->dev, &pid, img + off, plen, NULL, true, false, NULL);
            if (rc != ISO_OK) {
                for (uint32_t q = 1; q < p && !live; q++) {
                    cs_chunk_id qid = raw_data_id(volume, h->oid, h->pos, q);
                    (void)cs_delete(rs->dev, &qid);
                }
                pthread_mutex_unlock(cmu);
                return map_iso_err(rc);
            }
        }
        iso_err ssrc = cs_sync(rs->dev, NULL);
        if (ssrc != ISO_OK) {
            pthread_mutex_unlock(cmu);
            return map_iso_err(ssrc);
        }
        iso_err rc = raw_repair_with_gc_ex(rs->dev, &cid0, img, cap, NULL, true, false, wseq_out);
        if (rc != ISO_OK) {
            for (uint32_t q = 1; q < np && !live; q++) {
                cs_chunk_id qid = raw_data_id(volume, h->oid, h->pos, q);
                (void)cs_delete(rs->dev, &qid);
            }
            pthread_mutex_unlock(cmu);
            return map_iso_err(rc);
        }
    }

    raw_cat_ent e;
    memset(&e, 0, sizeof e);
    e.state = 1;
    e.pos = h->pos;
    e.volume = volume;
    memcpy(e.oid, h->oid, 16);
    memcpy(e.vuuid, h->vuuid, 16);
    e.epoch = h->epoch;
    e.size = (uint64_t)img_len;
    e.cid = cid0;
    pthread_mutex_lock(&rs->cat_mu);
    int crc = cat_put_locked(rs, &e);
    pthread_mutex_unlock(&rs->cat_mu);
    pthread_mutex_unlock(cmu);
    return crc;
}

int chunk_raw_sync_wseq(chunk_raw_store *rs, uint64_t wseq)
{
    if (!rs || !rs->dev)
        return TSDB_ERR_IO;
    if (chunk_mutant == CHUNK_MUT_NOSYNC)
        return 0;
    iso_err rc = cs_sync_to(rs->dev, wseq, NULL);
    return map_iso_err(rc);
}

int chunk_raw_sync(chunk_raw_store *rs)
{
    return chunk_raw_sync_wseq(rs, 0);
}

/* Takes the catalog entry of a chunk out (a copy in *e) and says whether there was one. */
static bool cat_take(chunk_raw_store *rs, const cs_chunk_id *cid0, raw_cat_ent *e)
{
    bool had = false;
    pthread_mutex_lock(&rs->cat_mu);
    if (rs->cat_cap > 0) {
        size_t mask = rs->cat_cap - 1;
        size_t idx = (size_t)cid_hash(cid0) & mask;
        for (;;) {
            if (rs->cat[idx].state == 0)
                break;
            if (rs->cat[idx].state == 1 && memcmp(rs->cat[idx].cid.b, cid0->b, 16) == 0) {
                *e = rs->cat[idx];
                had = true;
                break;
            }
            idx = (idx + 1) & mask;
        }
        if (had)
            cat_del_locked(rs, cid0);
    }
    pthread_mutex_unlock(&rs->cat_mu);
    return had;
}

static void cat_untake(chunk_raw_store *rs, const raw_cat_ent *e)
{
    pthread_mutex_lock(&rs->cat_mu);
    (void)cat_put_locked(rs, e); /* it had a slot a moment ago; a failed allocation leaves the chunk unlisted */
    pthread_mutex_unlock(&rs->cat_mu);
}

static uint32_t raw_npieces(const chunk_raw_store *rs, uint64_t fsz)
{
    if (fsz <= rs->max_chunk_bytes)
        return 1;
    uint64_t np64 = 1ull + (fsz - 1ull) / rs->max_chunk_bytes;
    return np64 > 65536ull ? 65536u : (uint32_t)np64;
}

int chunk_raw_del_chunk_checked(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                                const uint8_t *want_vuuid, uint64_t min_epoch, bool check_epoch)
{
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    if (rs->read_only)
        return TSDB_ERR_READONLY;

    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    pthread_mutex_t *cmu = &rs->chunk_mu[(size_t)cid_hash(&cid0) & (RAW_CHUNK_STRIPES - 1u)];
    pthread_mutex_lock(cmu);
    /* Determine whether this chunk had continuation pieces before removing piece 0.
     * Piece 0 is always filled to exactly rs->max_chunk_bytes before piece 1 is created,
     * so info.len < rs->max_chunk_bytes proves npieces == 1 with zero disk reads. */
    uint32_t npieces = 1;
    uint8_t cat_vuuid[16];
    uint64_t cat_epoch = 0, cat_size = 0;
    const bool named = chunk_raw_cat_lookup(rs, volume, oid, pos, cat_vuuid, &cat_epoch, &cat_size);
    if (want_vuuid) {
        if (named) {
            if (memcmp(cat_vuuid, want_vuuid, 16) != 0) {
                pthread_mutex_unlock(cmu);
                return TSDB_ERR_NOTFOUND;
            }
            if (check_epoch && min_epoch < cat_epoch) {
                pthread_mutex_unlock(cmu);
                return CHUNK_ERR_FENCED;
            }
        } else {
            chunk_hdr h;
            int pr = chunk_raw_peek(rs, volume, oid, pos, &h, NULL, NULL);
            if (pr == TSDB_ERR_NOTFOUND) {
                pthread_mutex_unlock(cmu);
                return TSDB_ERR_NOTFOUND;
            }
            if (pr == 0) {
                if (memcmp(h.vuuid, want_vuuid, 16) != 0) {
                    pthread_mutex_unlock(cmu);
                    return TSDB_ERR_NOTFOUND;
                }
                if (check_epoch && min_epoch < h.epoch) {
                    pthread_mutex_unlock(cmu);
                    return CHUNK_ERR_FENCED;
                }
            }
            /* pr == TSDB_ERR_CORRUPT or TSDB_ERR_IO: damaged header left out of catalog; allow tombstone delete
             * because volume fence was checked and an eternal IO error would block MK_GC of sibling positions. */
        }
    }
    cs_chunk_info info;
    iso_err src = cs_stat_chunk(rs->dev, &cid0, &info);
    if (src == ISO_ERR_NOTFOUND && !named) {
        pthread_mutex_unlock(cmu);
        return TSDB_ERR_NOTFOUND;
    }
    if (src != ISO_OK) {
        /* A record whose header is damaged or unreadable is still there: NOTFOUND would count as deleted (MK_GC_DONE)
         * with the chunk listed and readable. Take the piece count from the catalog and write the tombstone, which
         * needs no header (cs_delete itself refuses on a failed device). A record the collector dropped as damaged
         * (not in the index, but named in the catalog) is deleted all the same: its name goes and so do its tail
         * pieces, which the collector leaves. */
        if (named)
            npieces = raw_npieces(rs, cat_size);
        info.len = 0;
    } else if (info.len >= rs->max_chunk_bytes && info.len > 0) {
        uint64_t fsz = 0;
        uint64_t piece_len = info.len;
        if (named && cat_size > piece_len) {
            fsz = cat_size;
            uint64_t np64 = 1ull + (fsz - 1ull) / piece_len;
            npieces = np64 > 65536ull ? 65536u : (uint32_t)np64;
        } else {
            uint8_t hb[CHUNK_HDR_BYTES];
            cs_chunk_info hinfo;
            if (cs_read_range_direct(rs->dev, &cid0, 0, CHUNK_HDR_BYTES, hb, &hinfo) == ISO_OK) {
                chunk_hdr h;
                if (chunk_hdr_decode(hb, &h) == 0 && hinfo.len > 0) {
                    fsz = chunk_file_size(&h.g, h.pos);
                    if (fsz > hinfo.len) {
                        uint64_t np64 = 1ull + (fsz - 1ull) / hinfo.len;
                        npieces = np64 > 65536ull ? 65536u : (uint32_t)np64;
                    }
                }
            }
        }
    }

    /* The name leaves the catalog BEFORE the record does: a scrub that finds piece 0 gone and the name still listed
     * would call a chunk that is being deleted damaged (raw_named). A failed delete puts it back. */
    raw_cat_ent taken;
    const bool had = cat_take(rs, &cid0, &taken);
    RAW_STEP(RAW_STEP_DEL_MID); /* test: a reader here must find the chunk or nothing, never a name without it */
    iso_err rc = cs_delete(rs->dev, &cid0);
    if (rc == ISO_ERR_NOTFOUND && had)
        rc = ISO_OK; /* the collector had dropped the record: the delete of the name is the whole of it */
    if (rc != ISO_OK) {
        if (had)
            cat_untake(rs, &taken);
        pthread_mutex_unlock(cmu);
        return map_iso_err(rc);
    }

    iso_err first = ISO_OK;
    for (uint32_t p = 1; p < npieces; p++) {
        cs_chunk_id pid = raw_data_id(volume, oid, pos, p);
        iso_err prc = cs_delete(rs->dev, &pid);
        if (prc != ISO_OK && prc != ISO_ERR_NOTFOUND && first == ISO_OK)
            first = prc;
    }
    if (first != ISO_OK && src == ISO_ERR_NOTFOUND) {
        /* piece 0 was not there to delete, so the tail is all this call did: not done */
        if (had)
            cat_untake(rs, &taken);
        pthread_mutex_unlock(cmu);
        return map_iso_err(first);
    }
    pthread_mutex_unlock(cmu);

    if (rs->gc_started && cs_gc_needed_nowait(rs->dev))
        cs_gc_kick(rs->dev);
    return 0;
}

int chunk_raw_del_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    return chunk_raw_del_chunk_checked(rs, volume, oid, pos, NULL, 0, false);
}

/* ---------------------------------------------------------------- read / peek / stat */

int chunk_raw_peek(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                   chunk_hdr *h_out, uint64_t *size_out, bool *real_io)
{
    if (real_io)
        *real_io = false;
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    uint8_t hb[CHUNK_HDR_BYTES];
    cs_chunk_info info;
    iso_err rc = cs_read_range_direct(rs->dev, &cid0, 0, CHUNK_HDR_BYTES, hb, &info);
    if (rc != ISO_OK) {
        if (rc == ISO_ERR_IO && real_io)
            *real_io = true;
        if (rc == ISO_ERR_RANGE)
            return TSDB_ERR_CORRUPT;
        if (rc == ISO_ERR_NOTFOUND)
            return raw_notfound(rs, volume, oid, pos);
        return map_iso_err(rc);
    }
    chunk_hdr h;
    if (chunk_hdr_decode(hb, &h) != 0 || memcmp(h.oid, oid, 16) != 0 || h.pos != pos)
        return TSDB_ERR_CORRUPT;
    uint64_t expected = chunk_file_size(&h.g, h.pos);
    if (info.len > expected)
        return TSDB_ERR_CORRUPT;
    if (h_out)
        *h_out = h;
    if (size_out)
        *size_out = expected;
    return 0;
}

int chunk_raw_rd_open(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                      const uint8_t *want_vuuid, chunk_hdr *h_out, uint64_t **sums_out,
                      uint64_t *ncells_out, chunk_raw_rd **rd_out, bool *real_io)
{
    if (real_io)
        *real_io = false;
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;

    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    int attempts = 0;
retry:;
    uint8_t hb[CHUNK_HDR_BYTES];
    cs_chunk_info info;
    iso_err irc = cs_read_range_direct(rs->dev, &cid0, 0, CHUNK_HDR_BYTES, hb, &info);
    if (irc != ISO_OK) {
        if (irc == ISO_ERR_IO && real_io)
            *real_io = true;
        if (irc == ISO_ERR_RANGE)
            return TSDB_ERR_CORRUPT;
        if (irc == ISO_ERR_NOTFOUND)
            return raw_notfound(rs, volume, oid, pos);
        return map_iso_err(irc);
    }
    chunk_hdr h;
    if (chunk_hdr_decode(hb, &h) != 0 || memcmp(h.oid, oid, 16) != 0 || h.pos != pos ||
        (want_vuuid && memcmp(h.vuuid, want_vuuid, 16) != 0))
        return TSDB_ERR_CORRUPT;

    uint64_t total_size = chunk_file_size(&h.g, h.pos);
    if (info.len == 0 || info.len > total_size)
        return TSDB_ERR_CORRUPT;

    /* For multi-piece chunks, verify the last piece has the exact expected trailing length. */
    if (info.len < total_size) {
        uint64_t last_p64 = (total_size - 1ull) / info.len;
        if (last_p64 > UINT32_MAX)
            return TSDB_ERR_CORRUPT;
        uint32_t last_p = (uint32_t)last_p64;
        uint64_t want_last = total_size - (uint64_t)last_p * info.len;
        cs_chunk_id lpid = raw_data_id(volume, oid, pos, last_p);
        cs_chunk_info linfo;
        iso_err lrc = cs_stat_chunk(rs->dev, &lpid, &linfo);
        if (lrc != ISO_OK || linfo.len != want_last)
            return lrc == ISO_ERR_IO ? TSDB_ERR_IO : TSDB_ERR_CORRUPT;
    }

    uint64_t nc = chunk_pos_cells(&h.g, h.pos);
    size_t tl = 8 * (size_t)nc + CHUNK_FTR_BYTES;
    uint8_t *tail = malloc(tl);
    if (!tail)
        return TSDB_ERR_NOMEM;
    RAW_STEP(RAW_STEP_RD_TAIL); /* test: the collector drops the chunk between its header and its sums */
    int rc = raw_read_slice(rs->dev, &cid0, volume, oid, pos, total_size, info.len,
                            CHUNK_HDR_BYTES + h.chunk_len, tail, tl, real_io);
    if (rc == TSDB_ERR_NOTFOUND) /* gone since the header was read: deleted, or dropped by the collector as damaged */
        rc = raw_notfound(rs, volume, oid, pos);
    if (rc == 0 && chunk_ftr_check(hb, tail, nc, tail + 8 * nc) != 0) {
        /* A concurrent overwrite at a newer epoch replaces cid0 at a different device block between reading hb and
         * reading tail (unlike a filesystem openat FD which pins one inode). If cid0 moved to a new block, retry
         * so both hb and tail come from the same record; if cid0 was deleted in between, raw_notfound distinguishes
         * deletion (NOTFOUND) from a GC drop of a damaged chunk (CORRUPT). A damaged record at info.block stays CORRUPT. */
        cs_chunk_info now_info;
        iso_err ssrc = cs_stat_chunk(rs->dev, &cid0, &now_info);
        if (ssrc == ISO_ERR_NOTFOUND) {
            rc = raw_notfound(rs, volume, oid, pos);
        } else if (attempts < 4 && ssrc == ISO_OK && now_info.block != info.block) {
            free(tail);
            attempts++;
            goto retry;
        } else {
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (rc != 0) {
        free(tail);
        return rc;
    }

    uint64_t *sums = malloc((nc ? nc : 1) * sizeof *sums);
    chunk_raw_rd *rd = calloc(1, sizeof *rd);
    if (!sums || !rd) {
        free(sums);
        free(rd);
        free(tail);
        return TSDB_ERR_NOMEM;
    }
    for (uint64_t i = 0; i < nc; i++)
        sums[i] = chunk_le64(tail + 8 * i);
    free(tail);

    rd->rs = rs;
    rd->cid0 = cid0;
    rd->volume = volume;
    memcpy(rd->oid, oid, 16);
    rd->pos = (uint16_t)pos;
    rd->total_size = total_size;
    rd->piece_cap = info.len;
    rd->block0 = info.block;

    if (h_out)
        *h_out = h;
    if (sums_out)
        *sums_out = sums;
    else
        free(sums);
    if (ncells_out)
        *ncells_out = nc;
    if (rd_out)
        *rd_out = rd;
    else
        free(rd);
    return 0;
}

void chunk_raw_rd_close(chunk_raw_rd *rd)
{
    free(rd);
}

int chunk_raw_rd_read(chunk_raw_rd *rd, uint64_t off, void *buf, size_t len, bool *real_io)
{
    if (!rd || !rd->rs || !rd->rs->dev)
        return TSDB_ERR_INVALID;
    int rc = raw_read_slice(rd->rs->dev, &rd->cid0, rd->volume, rd->oid, rd->pos,
                            rd->total_size, rd->piece_cap, CHUNK_HDR_BYTES + off, buf, len, real_io);
    if (rc == TSDB_ERR_NOTFOUND) /* gone since the open: deleted (NOTFOUND), or dropped by the collector (CORRUPT) */
        rc = raw_notfound(rd->rs, rd->volume, rd->oid, rd->pos);
    return rc;
}

int chunk_raw_rd_read_view(chunk_raw_rd *rd, uint64_t off, size_t len, const uint8_t **view_out, bool *real_io)
{
    if (real_io)
        *real_io = false;
    if (view_out)
        *view_out = NULL;
    if (!rd || !rd->rs || !rd->rs->dev || !view_out)
        return TSDB_ERR_INVALID;
    if (rd->piece_cap < rd->total_size)
        return TSDB_ERR_INVALID; /* multi-piece: caller falls back to chunk_raw_rd_read */
    uint64_t file_off = CHUNK_HDR_BYTES + off;
    if (file_off > rd->total_size || len > rd->total_size - file_off)
        return TSDB_ERR_INVALID;
    cs_chunk_info info;
    iso_err rc = cs_read_range_view_direct(rd->rs->dev, &rd->cid0, (uint32_t)file_off, (uint32_t)len,
                                           view_out, &info);
    if (rc != ISO_OK) {
        if (rc == ISO_ERR_IO && real_io)
            *real_io = true;
        if (rc == ISO_ERR_NOTFOUND)
            return raw_notfound(rd->rs, rd->volume, rd->oid, rd->pos);
        return map_iso_err(rc);
    }
    return 0;
}

int chunk_raw_rd_stat(const chunk_raw_rd *rd, dev_t *dev_out, ino_t *ino_out)
{
    if (!rd || !rd->rs)
        return TSDB_ERR_INVALID;
    if (dev_out)
        *dev_out = rd->rs->dev_id;
    if (ino_out)
        *ino_out = (ino_t)rd->block0;
    return 0;
}

int chunk_raw_stat_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                         dev_t *dev_out, ino_t *ino_out)
{
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    cs_chunk_info info;
    iso_err rc = cs_stat_chunk(rs->dev, &cid0, &info);
    if (rc == ISO_ERR_NOTFOUND)
        return raw_notfound(rs, volume, oid, pos);
    if (rc != ISO_OK)
        return map_iso_err(rc);
    if (dev_out)
        *dev_out = rs->dev_id;
    if (ino_out)
        *ino_out = (ino_t)info.block;
    return 0;
}

/* ---------------------------------------------------------------- list */

static int raw_list_one_impl(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                             bool verify, chunk_listed *out)
{
    memset(out, 0, sizeof *out);
    memcpy(out->oid, oid, 16);
    out->pos = (uint16_t)pos;
    if (verify) {
        chunk_hdr h;
        uint64_t *sums = NULL;
        uint64_t nc = 0;
        chunk_raw_rd *rd = NULL;
        int lr = chunk_raw_rd_open(rs, volume, oid, pos, NULL, &h, &sums, &nc, &rd, NULL);
        if (lr == TSDB_ERR_NOTFOUND)
            return TSDB_ERR_NOTFOUND;
        if (lr == 0) {
            out->status = CHUNK_ST_OK;
            out->size = rd->total_size;
            out->epoch = h.epoch;
            memcpy(out->vuuid, h.vuuid, 16);
            chunk_raw_rd_close(rd);
            free(sums);
        } else {
            out->status = lr == TSDB_ERR_IO ? CHUNK_ST_IOERR : CHUNK_ST_DAMAGED;
        }
        return 0;
    }

    chunk_hdr h;
    uint64_t fsz = 0;
    int pr = chunk_raw_peek(rs, volume, oid, pos, &h, &fsz, NULL);
    if (pr == TSDB_ERR_NOTFOUND)
        return TSDB_ERR_NOTFOUND;
    if (pr == 0) {
        out->status = CHUNK_ST_OK;
        out->size = fsz;
        out->epoch = h.epoch;
        memcpy(out->vuuid, h.vuuid, 16);
    } else {
        out->status = pr == TSDB_ERR_IO ? CHUNK_ST_IOERR : CHUNK_ST_DAMAGED;
    }
    return 0;
}

int chunk_raw_list(chunk_raw_store *rs, uint32_t volume, bool verify, bool names_only,
                   chunk_list_fn fn, void *ctx)
{
    if (!rs || !rs->dev || !fn)
        return TSDB_ERR_INVALID;

    /* Snapshot matching catalog entries under cat_mu so callbacks may safely run unlocked. */
    pthread_mutex_lock(&rs->cat_mu);
    size_t n = 0;
    for (size_t i = 0; i < rs->cat_cap; i++)
        if (rs->cat[i].state == 1 && rs->cat[i].volume == volume)
            n++;
    raw_cat_ent *snap = n ? malloc(n * sizeof *snap) : NULL;
    if (n && !snap) {
        pthread_mutex_unlock(&rs->cat_mu);
        return TSDB_ERR_NOMEM;
    }
    size_t k = 0;
    for (size_t i = 0; i < rs->cat_cap; i++)
        if (rs->cat[i].state == 1 && rs->cat[i].volume == volume)
            snap[k++] = rs->cat[i];
    pthread_mutex_unlock(&rs->cat_mu);

    int rc = 0;
    for (size_t i = 0; rc == 0 && i < k; i++) {
        chunk_listed c;
        memset(&c, 0, sizeof c);
        memcpy(c.oid, snap[i].oid, 16);
        c.pos = snap[i].pos;
        if (names_only) {
            rc = fn(ctx, &c);
            continue;
        }
        int lr = raw_list_one_impl(rs, volume, snap[i].oid, snap[i].pos, verify, &c);
        if (lr == TSDB_ERR_NOTFOUND)
            continue; /* deleted concurrently during scan */
        rc = fn(ctx, &c);
    }
    free(snap);
    return rc;
}

int chunk_raw_list_one(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos,
                       bool verify, chunk_listed *out)
{
    if (!rs || !rs->dev || !out || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    return raw_list_one_impl(rs, volume, oid, pos, verify, out);
}

/* ---------------------------------------------------------------- test hook */

int chunk_raw_test_flip(chunk_raw_store *rs, const chunk_ident *id)
{
    if (!rs || !rs->dev || !id || id->pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    cs_chunk_id cid0 = raw_data_id(id->volume, id->oid, id->pos, 0);
    const uint8_t *view = NULL;
    cs_chunk_info info;
    iso_err rc = cs_get_view(rs->dev, &cid0, true, &view, &info);
    if (rc != ISO_OK || info.len <= CHUNK_HDR_BYTES)
        return TSDB_ERR_IO;
    uint8_t *copy = malloc(info.len);
    if (!copy)
        return TSDB_ERR_NOMEM;
    memcpy(copy, view, info.len);
    copy[CHUNK_HDR_BYTES] ^= 0x5au;
    rc = raw_repair_with_gc(rs->dev, &cid0, copy, info.len);
    free(copy);
    if (rc == ISO_OK)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

int chunk_raw_test_rec_offset(chunk_raw_store *rs, const chunk_ident *id, uint64_t *off_out)
{
    if (!rs || !rs->dev || !id || !off_out || id->pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    cs_chunk_id cid0 = raw_data_id(id->volume, id->oid, id->pos, 0);
    cs_chunk_info info;
    iso_err rc = cs_stat_chunk(rs->dev, &cid0, &info);
    if (rc != ISO_OK)
        return map_iso_err(rc);
    *off_out = info.block * (uint64_t)rs->block_size;
    return 0;
}

int chunk_raw_test_cut_piece(chunk_raw_store *rs, const chunk_ident *id, uint32_t piece)
{
    if (!rs || !rs->dev || !id || id->pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    const bool keep_name = (piece & CHUNK_RAW_CUT_KEEP_NAME) != 0;
    piece &= ~CHUNK_RAW_CUT_KEEP_NAME;
    cs_chunk_id cid0 = raw_data_id(id->volume, id->oid, id->pos, 0);
    cs_chunk_id cid = raw_data_id(id->volume, id->oid, id->pos, piece);
    iso_err rc = cs_delete(rs->dev, &cid);
    if (rc == ISO_OK)
        rc = cs_sync(rs->dev, NULL);
    if (piece == 0 && !keep_name) {
        pthread_mutex_lock(&rs->cat_mu);
        cat_del_locked(rs, &cid0);
        pthread_mutex_unlock(&rs->cat_mu);
    }
    return map_iso_err(rc);
}

int chunk_raw_test_epoch_offset(chunk_raw_store *rs, uint32_t volume, unsigned copy, uint64_t *off_out)
{
    if (!rs || !rs->dev || !off_out || copy > 1)
        return TSDB_ERR_INVALID;
    cs_chunk_id eid = raw_epoch_id(volume, copy);
    cs_chunk_info info;
    iso_err rc = cs_stat_chunk(rs->dev, &eid, &info);
    if (rc != ISO_OK)
        return map_iso_err(rc);
    *off_out = info.block * (uint64_t)rs->block_size;
    return 0;
}

int chunk_raw_test_epoch_cut(chunk_raw_store *rs, uint32_t volume, unsigned copy)
{
    if (!rs || !rs->dev || copy > 1)
        return TSDB_ERR_INVALID;
    cs_chunk_id eid = raw_epoch_id(volume, copy);
    iso_err rc = cs_delete(rs->dev, &eid);
    if (rc == ISO_OK)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

int chunk_raw_test_put_other_epoch(chunk_raw_store *rs, uint32_t volume, unsigned ver)
{
    if (!rs || !rs->dev || ver > 9 || ver == 2)
        return TSDB_ERR_INVALID;
    cs_chunk_id eid = raw_epoch_id(volume, 0);
    eid.b[9] = (uint8_t)('0' + ver);
    uint8_t buf[RAW_EPOCH_BYTES];
    encode_epoch_rec(buf, volume, 5, 1, 0);
    iso_err rc = raw_system_with_gc(rs->dev, &eid, buf, sizeof buf);
    if (rc == ISO_OK)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

void chunk_raw_test_cat_part_entries(size_t n)
{
    cat_per_override = n;
}

void chunk_raw_test_cat_save_stop(size_t parts)
{
    cat_stop_after = parts;
}

void chunk_raw_test_cat_save_full(size_t parts)
{
    cat_full_after = parts;
}

void chunk_raw_test_step_hook(int where, void (*fn)(void *), void *arg)
{
    if (where >= 0 && where < RAW_STEP_N) {
        step_fn[where] = fn;
        step_arg[where] = arg;
    }
}

int chunk_raw_test_cat_drop(chunk_raw_store *rs, int part)
{
    if (!rs || !rs->dev || part < -1)
        return TSDB_ERR_INVALID;
    rs->cat_nosave = true;
    for (unsigned p = part < 0 ? 0 : (unsigned)part; p <= RAW_CAT_PARTS_MAX; p++) {
        cs_chunk_id id = raw_cat_id(p);
        if (cs_exists(rs->dev, &id) && cs_delete(rs->dev, &id) != ISO_OK)
            return TSDB_ERR_IO;
        if (part >= 0)
            break;
    }
    return map_iso_err(cs_sync(rs->dev, NULL));
}

int chunk_raw_test_cat_parts(chunk_raw_store *rs, unsigned *n_out)
{
    if (!rs || !rs->dev || !n_out)
        return TSDB_ERR_INVALID;
    unsigned n = 0;
    for (; n <= RAW_CAT_PARTS_MAX; n++) {
        cs_chunk_id id = raw_cat_id(n);
        if (!cs_exists(rs->dev, &id))
            break;
    }
    *n_out = n;
    return 0;
}

void chunk_raw_test_gc_stop(chunk_raw_store *rs)
{
    if (rs && rs->dev && rs->gc_started) {
        cs_gc_stop(rs->dev);
        rs->gc_started = false;
    }
}

int chunk_raw_test_gc(chunk_raw_store *rs, uint64_t *damaged_out)
{
    if (!rs || !rs->dev)
        return TSDB_ERR_INVALID;
    for (int i = 0; i < 1000; i++) {
        uint64_t freed = 0;
        iso_err rc = cs_gc_run(rs->dev, &freed);
        if (rc == ISO_ERR_NOTFOUND)
            break;
        if (rc != ISO_OK && rc != ISO_ERR_CORRUPT)
            return map_iso_err(rc);
    }
    cs_stats s;
    memset(&s, 0, sizeof s);
    cs_stat(rs->dev, &s);
    if (damaged_out)
        *damaged_out = s.gc_damaged;
    return 0;
}

int chunk_raw_test_device_reads(chunk_raw_store *rs, uint64_t *reads_out)
{
    if (!rs || !rs->dev || !reads_out)
        return TSDB_ERR_INVALID;
    cs_stats s;
    memset(&s, 0, sizeof s);
    cs_stat(rs->dev, &s);
    *reads_out = s.device_reads + rs->check_reads;
    return 0;
}

int chunk_raw_test_live_bytes(chunk_raw_store *rs, uint64_t *live_out)
{
    if (!rs || !rs->dev || !live_out)
        return TSDB_ERR_INVALID;
    cs_stats s;
    memset(&s, 0, sizeof s);
    cs_stat(rs->dev, &s);
    *live_out = s.live_bytes;
    return 0;
}

void chunk_raw_test_refuse(int after, int err)
{
    atomic_store(&refuse_next, ISO_OK);
    atomic_store(&refuse_err, err == CHUNK_ERR_FULL ? (int)ISO_ERR_FULL : (int)ISO_ERR_IO);
    atomic_store(&refuse_after, after < 0 ? -1 : after);
}

void chunk_raw_test_refuse_next(int err)
{
    atomic_store(&refuse_next, err == 0 ? (int)ISO_OK : err == CHUNK_ERR_FULL ? (int)ISO_ERR_FULL : (int)ISO_ERR_IO);
}

void chunk_raw_test_epoch_eio(uint32_t volume, unsigned copy_mask, bool on)
{
    atomic_store(&eio_key, on ? (((uint64_t)volume << 2) | (copy_mask & 3u)) : UINT64_MAX);
}

/* The start's preflight (server/disks.c): a raw store whose fence records are of another version, refused before
 * anything opens it, with the line the directory store's EPOCH gets. A store that cannot be looked at here (busy,
 * unreadable) is left to the open, which says why. */
int chunk_raw_check_epoch_versions(const char *path, char *err, size_t errlen)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    cs_open_opts oopts;
    cs_open_opts_defaults(&oopts);
    oopts.read_only = true;
    oopts.direct = true;
    cs_device *dev = NULL;
    char ebuf[256] = {0};
    if (raw_open_cs_maybe_zoned(path, &oopts, &dev, ebuf, sizeof ebuf) != ISO_OK)
        return 0;
    struct ver_scan vs = {0};
    cs_iterate_index(dev, ver_scan_cb, &vs); /* the ids alone: a header read per chunk is hours on a disk of millions */
    (void)cs_close(dev);
    if (!vs.found)
        return 0;
    if (err && errlen)
        snprintf(err, errlen,
                 "%s: raw chunk store EPOCH records of version %u, this build reads %u — this release needs a "
                 "maintenance window: see its CHANGELOG (docs/release.md)", path, vs.ver, RAW_EPOCH_VERSION);
    return -1;
}

#endif /* TSDB_RAW_DISK */

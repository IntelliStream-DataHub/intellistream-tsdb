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
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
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

int chunk_raw_open(const char *path, bool read_only, bool quiet, chunk_raw_store **out,
                   char *meta_buf, size_t meta_cap, size_t *meta_len,
                   uint32_t **vols_out, uint64_t **epochs_out, size_t *nvols_out)
{
    (void)path; (void)read_only; (void)quiet; (void)meta_buf; (void)meta_cap; (void)meta_len;
    (void)vols_out; (void)epochs_out; (void)nvols_out;
    if (out)
        *out = NULL;
    return TSDB_ERR_INVALID;
}

void chunk_raw_close(chunk_raw_store *rs) { (void)rs; }
bool chunk_raw_failed(const chunk_raw_store *rs) { (void)rs; return true; }
int chunk_raw_probe_alive(chunk_raw_store *rs) { (void)rs; return TSDB_ERR_INVALID; }
int chunk_raw_fs_stats(chunk_raw_store *rs, uint64_t *used_out, uint64_t *avail_out, uint64_t *total_out)
{
    (void)rs; (void)used_out; (void)avail_out; (void)total_out;
    return -1;
}
int chunk_raw_epoch_store(chunk_raw_store *rs, uint32_t volume, uint64_t epoch)
{
    (void)rs; (void)volume; (void)epoch;
    return TSDB_ERR_INVALID;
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

static cs_chunk_id raw_epoch_id(uint32_t vol)
{
    cs_chunk_id id = {
        .b = { 0xFF, 'T', 'S', 'D', 'B', '_', 'E', 'P', 'O', '1', 0, 0, 0, 0, 0, 0 }
    };
    put_le32(id.b + 12, vol);
    return id;
}

static bool is_raw_epoch_id(const cs_chunk_id *id, uint32_t *vol_out)
{
    static const uint8_t pfx[12] = { 0xFF, 'T', 'S', 'D', 'B', '_', 'E', 'P', 'O', '1', 0, 0 };
    if (memcmp(id->b, pfx, 12) != 0)
        return false;
    if (vol_out)
        *vol_out = get_le32(id->b + 12);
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
} raw_cat_ent;

#define RAW_WBUF_POOL_MAX 8
#define RAW_WBUF_POOL_CAP ((size_t)8u << 20) /* pool aligned buffers up to 8 MiB */

struct chunk_raw_store {
    cs_device *dev;
    int lock_fd;
    dev_t dev_id;
    bool read_only;
    bool gc_started;
    uint32_t max_chunk_bytes;
    uint32_t block_size;
    char *path;

    pthread_mutex_t cat_mu;
    raw_cat_ent *cat;
    size_t cat_cap;
    size_t cat_n;    /* occupied */
    size_t cat_used; /* occupied + tombstones */
    bool cat_dirty;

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
            rs->cat[dst].state = 1;
            rs->cat_n++;
            rs->cat_dirty = true;
            return 0;
        }
        if (rs->cat[idx].state == 1 && memcmp(rs->cat[idx].cid.b, e->cid.b, 16) == 0) {
            rs->cat[idx] = *e;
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

/* Catalog binary serialization (RAW_ID_CAT):
 *   Header (24 B): "TSDBCAT1" (8) + le32(1) + le32(count) + le64(xxh64(entries))
 *   Entry  (72 B): cid(16) + oid(16) + vuuid(16) + le32(vol) + le16(pos) + le16(0) + le64(epoch) + le64(size)
 */
#define RAW_CAT_MAGIC "TSDBCAT1"
#define RAW_CAT_HDR_LEN 24u
#define RAW_CAT_ENT_LEN 72u

static void cat_save(chunk_raw_store *rs)
{
    if (!rs || rs->read_only || !rs->cat_dirty || cs_failed(rs->dev))
        return;
    pthread_mutex_lock(&rs->cat_mu);
    size_t n = rs->cat_n;
    size_t total = RAW_CAT_HDR_LEN + n * RAW_CAT_ENT_LEN;
    if (n > UINT32_MAX || total > rs->max_chunk_bytes) {
        pthread_mutex_unlock(&rs->cat_mu);
        return;
    }
    uint8_t *buf = malloc(total);
    if (!buf) {
        pthread_mutex_unlock(&rs->cat_mu);
        return;
    }
    uint8_t *p = buf + RAW_CAT_HDR_LEN;
    size_t written = 0;
    for (size_t i = 0; i < rs->cat_cap; i++) {
        const raw_cat_ent *e = &rs->cat[i];
        if (e->state != 1)
            continue;
        memcpy(p, e->cid.b, 16);
        memcpy(p + 16, e->oid, 16);
        memcpy(p + 32, e->vuuid, 16);
        put_le32(p + 48, e->volume);
        put_le16(p + 52, e->pos);
        put_le16(p + 54, 0);
        chunk_put_le64(p + 56, e->epoch);
        chunk_put_le64(p + 64, e->size);
        p += RAW_CAT_ENT_LEN;
        written++;
    }
    rs->cat_dirty = false;
    pthread_mutex_unlock(&rs->cat_mu);

    memcpy(buf, RAW_CAT_MAGIC, 8);
    put_le32(buf + 8, 1u);
    put_le32(buf + 12, (uint32_t)written);
    chunk_put_le64(buf + 16, xxh64(buf + RAW_CAT_HDR_LEN, written * RAW_CAT_ENT_LEN, 0));

    if (cs_repair(rs->dev, &RAW_ID_CAT, buf, (uint32_t)(RAW_CAT_HDR_LEN + written * RAW_CAT_ENT_LEN),
                  NULL, ISO_COMPRESS_NONE, 0, (uint32_t)(RAW_CAT_HDR_LEN + written * RAW_CAT_ENT_LEN), NULL) == ISO_OK)
        (void)cs_sync(rs->dev, NULL);
    free(buf);
}

/* Temporary map used only during open() to avoid header reads for chunks already in RAW_ID_CAT. */
typedef struct saved_cat {
    raw_cat_ent *tab;
    size_t cap;
} saved_cat;

static void saved_cat_load(cs_device *dev, saved_cat *sc)
{
    memset(sc, 0, sizeof *sc);
    const uint8_t *view = NULL;
    cs_chunk_info info;
    if (cs_get_view(dev, &RAW_ID_CAT, true, &view, &info) != ISO_OK)
        return;
    if (info.len < RAW_CAT_HDR_LEN || memcmp(view, RAW_CAT_MAGIC, 8) != 0)
        return;
    if (get_le32(view + 8) != 1u)
        return;
    uint32_t count = get_le32(view + 12);
    if ((uint64_t)info.len != RAW_CAT_HDR_LEN + (uint64_t)count * RAW_CAT_ENT_LEN)
        return;
    uint64_t want = chunk_le64(view + 16);
    if (xxh64(view + RAW_CAT_HDR_LEN, (size_t)count * RAW_CAT_ENT_LEN, 0) != want)
        return;
    if (count == 0)
        return;
    size_t cap = 64;
    while (cap < (size_t)count * 2)
        cap <<= 1;
    sc->tab = calloc(cap, sizeof *sc->tab);
    if (!sc->tab)
        return;
    sc->cap = cap;
    size_t mask = cap - 1;
    const uint8_t *p = view + RAW_CAT_HDR_LEN;
    for (uint32_t i = 0; i < count; i++, p += RAW_CAT_ENT_LEN) {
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
            continue;
        size_t idx = (size_t)cid_hash(&e.cid) & mask;
        while (sc->tab[idx].state == 1)
            idx = (idx + 1) & mask;
        sc->tab[idx] = e;
    }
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

static iso_err raw_repair_with_gc_ex(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
                                     const iso_hash *pre_hash, bool nosubtab, bool framed, uint64_t *wseq_out)
{
    iso_err rc = framed   ? cs_repair_nosubtab_framed(dev, id, (uint8_t *)(uintptr_t)buf, len, pre_hash, wseq_out)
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

int chunk_raw_format(const char *path, const uint8_t store_id[16], const char *meta_text, size_t meta_len,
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
        /* A drive that is not a store yet (ISO_ERR_INVAL) is the normal answer for a blank new drive and says nothing:
         * tsdbd asks every second while it waits for a replacement. The other errors name the path and the reason;
         * without it a refused open (EACCES: the file mode, a systemd DevicePolicy, a cgroup device filter) reads as a
         * broken drive ("I/O error"). Once per path and reason: a poll must not write a line a second. */
        if (rc != ISO_ERR_INVAL) {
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
        return rc == ISO_ERR_INVAL ? TSDB_ERR_NOTFOUND : map_iso_err(rc);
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

static int raw_flock_ex(int fd, bool is_blk)
{
    /* On Linux block devices, systemd-udevd takes a brief shared BSD flock() on IN_CLOSE_WRITE
     * while blkid probes a freshly closed device; retry briefly on S_ISBLK to avoid racing udev. */
    int tries = is_blk ? 50 : 1;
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
    if (raw_flock_ex(lfd, S_ISBLK(st.st_mode)) != 0) {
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
    rc = raw_repair_with_gc(dev, sys_id, buf, (uint32_t)len);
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
    iso_err rc = raw_repair_with_gc(rs->dev, &RAW_ID_DISK, buf, (uint32_t)len);
    if (rc == ISO_OK)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

/* ---------------------------------------------------------------- open / close / health / stats */

#define RAW_EPOCH_MAGIC "TSDBEPO1"
#define RAW_EPOCH_BYTES 32u

static void encode_epoch_rec(uint8_t out[RAW_EPOCH_BYTES], uint32_t vol, uint64_t epoch)
{
    memcpy(out, RAW_EPOCH_MAGIC, 8);
    put_le32(out + 8, 1u);
    put_le32(out + 12, vol);
    chunk_put_le64(out + 16, epoch);
    chunk_put_le64(out + 24, xxh64(out, 24, 0));
}

static bool decode_epoch_rec(const uint8_t in[RAW_EPOCH_BYTES], uint32_t expect_vol, uint64_t *epoch_out)
{
    if (memcmp(in, RAW_EPOCH_MAGIC, 8) != 0)
        return false;
    if (get_le32(in + 8) != 1u || get_le32(in + 12) != expect_vol)
        return false;
    if (xxh64(in, 24, 0) != chunk_le64(in + 24))
        return false;
    *epoch_out = chunk_le64(in + 16);
    return true;
}

typedef struct open_scan_ctx {
    chunk_raw_store *rs;
    const saved_cat *saved;
    cs_chunk_id *ep_ids;
    uint32_t *ep_vols;
    size_t n_ep, cap_ep;
    cs_chunk_id *miss_ids;
    size_t n_miss, cap_miss;
    int err;
} open_scan_ctx;

static bool open_scan_cb(void *user, const cs_chunk_id *id, const cs_chunk_info *info)
{
    (void)info;
    open_scan_ctx *c = user;
    uint32_t vol = 0;
    uint16_t pos = 0;

    if (is_raw_epoch_id(id, &vol)) {
        if (c->n_ep == c->cap_ep) {
            size_t nc = c->cap_ep ? c->cap_ep * 2 : 16;
            cs_chunk_id *ni = realloc(c->ep_ids, nc * sizeof *ni);
            uint32_t *nv = realloc(c->ep_vols, nc * sizeof *nv);
            if (!ni || !nv) {
                free(ni ? ni : c->ep_ids);
                free(nv ? nv : c->ep_vols);
                c->ep_ids = NULL;
                c->ep_vols = NULL;
                c->err = TSDB_ERR_NOMEM;
                return false;
            }
            c->ep_ids = ni;
            c->ep_vols = nv;
            c->cap_ep = nc;
        }
        c->ep_ids[c->n_ep] = *id;
        c->ep_vols[c->n_ep] = vol;
        c->n_ep++;
        return true;
    }

    if (is_raw_piece0_id(id, &vol, &pos)) {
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
            cs_chunk_id *nm = realloc(c->miss_ids, nc * sizeof *nm);
            if (!nm) {
                c->err = TSDB_ERR_NOMEM;
                return false;
            }
            c->miss_ids = nm;
            c->cap_miss = nc;
        }
        c->miss_ids[c->n_miss++] = *id;
    }
    return true;
}

int chunk_raw_open(const char *path, bool read_only, bool quiet, chunk_raw_store **out,
                   char *meta_buf, size_t meta_cap, size_t *meta_len,
                   uint32_t **vols_out, uint64_t **epochs_out, size_t *nvols_out)
{
    pthread_once(&rawcs_log_once, rawcs_log_init);
    *out = NULL;
    if (meta_len)
        *meta_len = 0;
    if (vols_out)
        *vols_out = NULL;
    if (epochs_out)
        *epochs_out = NULL;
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
        if (raw_flock_ex(lfd, S_ISBLK(st.st_mode)) != 0) {
            int busy = (errno == EWOULDBLOCK);
            if (busy && !quiet)
                fprintf(stderr, "tsdb: raw chunk store %s is open elsewhere\n", path);
            close(lfd);
            return busy ? CHUNK_ERR_BUSY : TSDB_ERR_IO;
        }
    }

    cs_open_opts oopts;
    cs_open_opts_defaults(&oopts);
    oopts.read_only = read_only;
    oopts.direct = true;
    cs_device *dev = NULL;
    char ebuf[256] = {0};
    iso_err irc = raw_open_cs_maybe_zoned(path, &oopts, &dev, ebuf, sizeof ebuf);
    if (irc != ISO_OK) {
        if (!quiet && irc != ISO_ERR_INVAL)
            fprintf(stderr, "tsdb: raw chunk store %s: open failed: %s\n", path,
                    ebuf[0] ? ebuf : iso_strerr(irc));
        if (lfd >= 0)
            close(lfd);
        if (irc == ISO_ERR_INVAL)
            return TSDB_ERR_NOTFOUND;
        return map_iso_err(irc);
    }

    /* Read META text so chunkstore.c validates store_id, owner, db_id, version identically. */
    uint32_t mlen = (uint32_t)meta_cap;
    irc = cs_get(dev, &RAW_ID_META, meta_buf, &mlen);
    if (irc != ISO_OK) {
        (void)cs_close(dev);
        if (lfd >= 0)
            close(lfd);
        return irc == ISO_ERR_RANGE ? TSDB_ERR_CORRUPT : map_iso_err(irc);
    }
    if (meta_len)
        *meta_len = mlen;

    chunk_raw_store *rs = calloc(1, sizeof *rs);
    if (!rs) {
        (void)cs_close(dev);
        if (lfd >= 0)
            close(lfd);
        return TSDB_ERR_NOMEM;
    }
    rs->dev = dev;
    rs->lock_fd = lfd;
    rs->dev_id = st.st_dev ^ (dev_t)st.st_ino;
    rs->read_only = read_only;
    rs->max_chunk_bytes = cs_max_chunk_bytes(dev);
    rs->block_size = cs_block_size(dev);
    rs->path = strdup(path);
    pthread_mutex_init(&rs->cat_mu, NULL);
    pthread_mutex_init(&rs->wbuf_mu, NULL);
    if (!rs->path) {
        chunk_raw_close(rs);
        return TSDB_ERR_NOMEM;
    }

    /* Load optional catalog snapshot and reconcile against all live records on the device. */
    saved_cat saved;
    saved_cat_load(dev, &saved);

    open_scan_ctx scan = { .rs = rs, .saved = &saved };
    cs_iterate(dev, open_scan_cb, &scan);
    free(saved.tab);

    int rc = scan.err;

    /* Load all volume EPOCH records found. */
    if (rc == 0 && scan.n_ep > 0) {
        uint32_t *vols = malloc(scan.n_ep * sizeof *vols);
        uint64_t *eps = malloc(scan.n_ep * sizeof *eps);
        if (!vols || !eps) {
            free(vols);
            free(eps);
            rc = TSDB_ERR_NOMEM;
        } else {
            size_t nv = 0;
            for (size_t i = 0; i < scan.n_ep; i++) {
                uint8_t ebuf_rec[RAW_EPOCH_BYTES];
                uint32_t elen = sizeof ebuf_rec;
                iso_err erc = cs_get(dev, &scan.ep_ids[i], ebuf_rec, &elen);
                uint64_t ep = 0;
                if (erc != ISO_OK || elen != RAW_EPOCH_BYTES || !decode_epoch_rec(ebuf_rec, scan.ep_vols[i], &ep)) {
                    if (!quiet)
                        fprintf(stderr, "tsdb: raw chunk store %s: volume %u EPOCH record damaged\n",
                                path, scan.ep_vols[i]);
                    rc = erc == ISO_ERR_IO ? TSDB_ERR_IO : TSDB_ERR_CORRUPT;
                    break;
                }
                vols[nv] = scan.ep_vols[i];
                eps[nv] = ep;
                nv++;
            }
            if (rc == 0) {
                if (vols_out)
                    *vols_out = vols;
                else
                    free(vols);
                if (epochs_out)
                    *epochs_out = eps;
                else
                    free(eps);
                if (nvols_out)
                    *nvols_out = nv;
            } else {
                free(vols);
                free(eps);
            }
        }
    }

    /* Populate catalog entries for any live data chunks absent from the saved catalog. */
    for (size_t i = 0; rc == 0 && i < scan.n_miss; i++) {
        uint32_t vol = 0;
        uint16_t pos = 0;
        if (!is_raw_piece0_id(&scan.miss_ids[i], &vol, &pos))
            continue;
        uint8_t hb[CHUNK_HDR_BYTES];
        cs_chunk_info info;
        iso_err grc = cs_read_range_direct(dev, &scan.miss_ids[i], 0, CHUNK_HDR_BYTES, hb, &info);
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
                e.cid = scan.miss_ids[i];
                rc = cat_put_locked(rs, &e);
            }
        } else if (grc == ISO_ERR_IO) {
            rc = TSDB_ERR_IO;
        }
    }
    rs->cat_dirty = (scan.n_miss > 0);

    free(scan.ep_ids);
    free(scan.ep_vols);
    free(scan.miss_ids);

    if (rc != 0) {
        if (vols_out) { free(*vols_out); *vols_out = NULL; }
        if (epochs_out) { free(*epochs_out); *epochs_out = NULL; }
        if (nvols_out) *nvols_out = 0;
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
        if (!rs->read_only)
            cat_save(rs);
        (void)cs_close(rs->dev);
        rs->dev = NULL;
    }
    if (rs->lock_fd >= 0) {
        close(rs->lock_fd);
        rs->lock_fd = -1;
    }
    pthread_mutex_destroy(&rs->cat_mu);
    for (int i = 0; i < rs->wbuf_n; i++)
        free(rs->wbuf_ptrs[i]);
    pthread_mutex_destroy(&rs->wbuf_mu);
    free(rs->cat);
    free(rs->path);
    free(rs);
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
    uint64_t used = (s.log_full || s.host_full) ? total : (s.live_bytes <= total ? s.live_bytes : total);
    uint64_t avail = (s.log_full || s.host_full) ? 0 : (total > used ? total - used : 0);
    if (used_out)
        *used_out = used;
    if (avail_out)
        *avail_out = avail;
    if (total_out)
        *total_out = total;
    return 0;
}

/* ---------------------------------------------------------------- epoch, put, del */

int chunk_raw_epoch_store(chunk_raw_store *rs, uint32_t volume, uint64_t epoch)
{
    if (!rs || !rs->dev)
        return TSDB_ERR_IO;
    if (rs->read_only)
        return TSDB_ERR_READONLY;
    cs_chunk_id eid = raw_epoch_id(volume);
    uint8_t buf[RAW_EPOCH_BYTES];
    encode_epoch_rec(buf, volume, epoch);
    iso_err rc = raw_repair_with_gc(rs->dev, &eid, buf, sizeof buf);
    if (rc == ISO_OK && chunk_mutant != CHUNK_MUT_EPOCH_NOSYNC)
        rc = cs_sync(rs->dev, NULL);
    return map_iso_err(rc);
}

bool chunk_raw_exists(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return false;
    cs_chunk_id cid = raw_data_id(volume, oid, pos, 0);
    return cs_exists(rs->dev, &cid);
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
    if (replace_only && !cs_exists(rs->dev, &cid0))
        return TSDB_ERR_NOTFOUND;

    uint32_t cap = rs->max_chunk_bytes;
    if (cap < CHUNK_HDR_BYTES)
        return TSDB_ERR_INVALID;

    if (img_len <= cap) {
        iso_hash ph;
        const iso_hash *hp = NULL;
        if (pre_hash) {
            memcpy(ph.b, pre_hash, 32);
            hp = &ph;
        }
        const void *arg = framed ? (const void *)(img - CS_REC_HDR_SIZE) : (const void *)img;
        iso_err rc = raw_repair_with_gc_ex(rs->dev, &cid0, arg, (uint32_t)img_len, hp, true, framed, wseq_out);
        if (rc != ISO_OK)
            return map_iso_err(rc);
    } else {
        /* Write continuation pieces 1..np-1 first and sync them before committing piece 0 so
         * piece 0 never becomes visible with missing tail pieces after a crash. */
        uint64_t np64 = 1ull + ((uint64_t)img_len - 1ull) / cap;
        if (np64 > 65536ull)
            return TSDB_ERR_INVALID;
        uint32_t np = (uint32_t)np64;
        for (uint32_t p = 1; p < np; p++) {
            size_t off = (size_t)p * cap;
            uint32_t plen = (uint32_t)(img_len - off < cap ? img_len - off : cap);
            cs_chunk_id pid = raw_data_id(volume, h->oid, h->pos, p);
            iso_err rc = raw_repair_with_gc_ex(rs->dev, &pid, img + off, plen, NULL, true, false, NULL);
            if (rc != ISO_OK) {
                for (uint32_t q = 1; q < p; q++) {
                    cs_chunk_id qid = raw_data_id(volume, h->oid, h->pos, q);
                    (void)cs_delete(rs->dev, &qid);
                }
                return map_iso_err(rc);
            }
        }
        iso_err ssrc = cs_sync(rs->dev, NULL);
        if (ssrc != ISO_OK)
            return map_iso_err(ssrc);
        iso_err rc = raw_repair_with_gc_ex(rs->dev, &cid0, img, cap, NULL, true, false, wseq_out);
        if (rc != ISO_OK) {
            for (uint32_t q = 1; q < np; q++) {
                cs_chunk_id qid = raw_data_id(volume, h->oid, h->pos, q);
                (void)cs_delete(rs->dev, &qid);
            }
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

int chunk_raw_del_chunk(chunk_raw_store *rs, uint32_t volume, const uint8_t oid[16], unsigned pos)
{
    if (!rs || !rs->dev || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    if (rs->read_only)
        return TSDB_ERR_READONLY;

    cs_chunk_id cid0 = raw_data_id(volume, oid, pos, 0);
    /* Determine whether this chunk had continuation pieces before removing piece 0.
     * Piece 0 is always filled to exactly rs->max_chunk_bytes before piece 1 is created,
     * so info.len < rs->max_chunk_bytes proves npieces == 1 with zero disk reads. */
    uint32_t npieces = 1;
    cs_chunk_info info;
    if (cs_stat_chunk(rs->dev, &cid0, &info) != ISO_OK)
        return TSDB_ERR_NOTFOUND;
    if (info.len >= rs->max_chunk_bytes && info.len > 0) {
        uint64_t fsz = 0;
        uint64_t piece_len = info.len;
        if (chunk_raw_cat_lookup(rs, volume, oid, pos, NULL, NULL, &fsz) && fsz > piece_len) {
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

    iso_err rc = cs_delete(rs->dev, &cid0);
    if (rc != ISO_OK)
        return map_iso_err(rc);

    for (uint32_t p = 1; p < npieces; p++) {
        cs_chunk_id pid = raw_data_id(volume, oid, pos, p);
        (void)cs_delete(rs->dev, &pid);
    }

    pthread_mutex_lock(&rs->cat_mu);
    cat_del_locked(rs, &cid0);
    pthread_mutex_unlock(&rs->cat_mu);

    if (rs->gc_started && cs_gc_needed_nowait(rs->dev))
        cs_gc_kick(rs->dev);
    return 0;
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
    uint8_t hb[CHUNK_HDR_BYTES];
    cs_chunk_info info;
    iso_err irc = cs_read_range_direct(rs->dev, &cid0, 0, CHUNK_HDR_BYTES, hb, &info);
    if (irc != ISO_OK) {
        if (irc == ISO_ERR_IO && real_io)
            *real_io = true;
        if (irc == ISO_ERR_RANGE)
            return TSDB_ERR_CORRUPT;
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
    int rc = raw_read_slice(rs->dev, &cid0, volume, oid, pos, total_size, info.len,
                            CHUNK_HDR_BYTES + h.chunk_len, tail, tl, real_io);
    if (rc == 0 && chunk_ftr_check(hb, tail, nc, tail + 8 * nc) != 0)
        rc = TSDB_ERR_CORRUPT;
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
    return raw_read_slice(rd->rs->dev, &rd->cid0, rd->volume, rd->oid, rd->pos,
                          rd->total_size, rd->piece_cap, CHUNK_HDR_BYTES + off, buf, len, real_io);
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

#endif /* TSDB_RAW_DISK */

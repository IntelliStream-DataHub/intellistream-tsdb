/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Backup cut of a volume at commit point P (src/bkcut.h; v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * Follows src/snapshot.c's cut and barrier rules:
 * 1. Under flush_lock > publish_lock (and briefly db->lock > buf_lock, plus ppos leaf mutex), capture memory-only
 *    state at commit point P: listed young `.part` and settled `.ec` names (+ their PPOS records), oldest unflushed
 *    memtable segment `mem_seq` holding rows <= P, `wal_flushed`, and (on a replicated leader) RSTATE + committed
 *    MK_COMMIT/MK_COLD link list. If an unsettle is mid-flight or a committed MK_COMMIT/MK_COLD at <= P has not yet
 *    finished publishing its parts, unlock and retry (BK_RETRY).
 * 2. Outside all locks, hard-link every listed part (`.part` and `.ec`) first into `<vol_dir>.bk-<id>.tmp/`
 *    (falling back to `retired_<name>` if a merge/drop renamed it after the cut; retrying if already unlinked).
 *    Zero data copied for parts!
 * 3. Take each dictionary lock alone (series.append_lock, states.append_lock, ret_lock, class_lock — never nested,
 *    zero new lock-order edges) to read its exact byte length (and counts), then copy non-empty dictionaries up to
 *    that length.
 * 4. Include the WAL tail `[mem_seq, p_seq]` when unflushed memtable rows <= P exist: closed segments `< p_seq` are
 *    hard-linked (zero data copied), and `p_seq` is copied record-by-record up to the exact end of position P.
 * 5. Write crash-consistent FNO (at P + 1), MANIFEST (matching exact cut parts, series/states counts, wal_flushed,
 *    wal_active), META, and (when applicable) RSTATE and PPOS.
 * 6. Write checksummed `CUT` manifest via `CUT.tmp` + fdatasync + rename, fsync `.tmp` dir, atomically rename
 *    `<vol_dir>.bk-<id>.tmp` -> `<vol_dir>.bk-<id>`, and fsync parent dir.
 *
 * CUT binary format (little endian):
 *   "TSDBCUT1" (8) | u32 version (1) | u32 flags (0) | u32 nfiles | u32 0 |
 *   u64 backup_id | i64 volume | u8 uuid[16] |
 *   u64 p | u64 epoch | u64 p_seq | u64 s_seq | u64 s_first | u64 done |
 *   nfiles x (u16 name_len, name[name_len], u8 kind, u32 file_flags, u64 size, u64 xxh64, u64 ppos) |
 *   u64 xxh64 of all preceding bytes (seed 0).
 */
#include "internal.h"
#include "bkcut.h"
#include "ecpart.h"
#include "ecunsettle.h"
#include "ppos.h"
#include "snapshot.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

void (*bk_test_hook)(struct eng *db, int at, const char *arg);
void (*bk_test_cut)(struct eng *db, uint64_t p, const char (*parts)[96], size_t nparts);
int bk_mutant;

int bk_mutant_parse(const char *name)
{
    if (!name)
        return -1;
    if (strcmp(name, "none") == 0)
        return BK_MUT_NONE;
    if (strcmp(name, "cutnolink") == 0)
        return BK_MUT_NOLINK;
    if (strcmp(name, "cutpastp") == 0)
        return BK_MUT_PASTP;
    return -1;
}

static pthread_once_t bk_env_once = PTHREAD_ONCE_INIT;

static void bk_env_init_fn(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_BKCUT_MUTANT");
    if (m && *m) {
        int v = bk_mutant_parse(m);
        if (v < 0) {
            fprintf(stderr, "tsdb: TSDB_BKCUT_MUTANT=%s names no mutant: exiting with status 2\n", m);
            _exit(2);
        }
        if (bk_mutant == BK_MUT_NONE)
            bk_mutant = v;
        fprintf(stderr, "tsdb: bkcut MUTANT %s (tests only)\n", m);
    }
#endif
}

void bk_env_init(void) { pthread_once(&bk_env_once, bk_env_init_fn); }

static void hook(eng *db, int at, const char *arg)
{
    void (*h)(eng *, int, const char *) = __atomic_load_n(&bk_test_hook, __ATOMIC_ACQUIRE);
    if (h)
        h(db, at, arg);
}

#define BK_IOBUF (1u << 20)
#define BK_MAX_RETRIES 64u

/* ---- path helpers ---- */

static int split_vol_path(const char *vol_dir, char parent[PATH_MAX], char base[256])
{
    if (!vol_dir || !vol_dir[0])
        return TSDB_ERR_INVALID;
    size_t len = strlen(vol_dir);
    while (len > 1 && vol_dir[len - 1] == '/')
        len--;
    if (len >= PATH_MAX)
        return TSDB_ERR_INVALID;
    char clean[PATH_MAX];
    memcpy(clean, vol_dir, len);
    clean[len] = '\0';
    if (strcmp(clean, "/") == 0 || strcmp(clean, ".") == 0 || strcmp(clean, "..") == 0)
        return TSDB_ERR_INVALID;
    char *slash = strrchr(clean, '/');
    const char *b;
    if (!slash) {
        snprintf(parent, PATH_MAX, ".");
        b = clean;
    } else if (slash == clean) {
        snprintf(parent, PATH_MAX, "/");
        b = slash + 1;
    } else {
        *slash = '\0';
        snprintf(parent, PATH_MAX, "%s", clean);
        b = slash + 1;
    }
    size_t blen = strlen(b);
    if (blen == 0 || strcmp(b, ".") == 0 || strcmp(b, "..") == 0 || blen >= 200)
        return TSDB_ERR_INVALID;
    memcpy(base, b, blen + 1);
    return 0;
}

static int join_path(char out[PATH_MAX], const char *parent, const char *name)
{
    int n;
    if (strcmp(parent, "/") == 0)
        n = snprintf(out, PATH_MAX, "/%s", name);
    else
        n = snprintf(out, PATH_MAX, "%s/%s", parent, name);
    return (n > 0 && (size_t)n < PATH_MAX) ? 0 : TSDB_ERR_INVALID;
}

/* Independent open file description on dirfd so concurrent scans never share a directory offset. */

/* Safe recursive directory removal: lists all entries before unlinking, syncs directory after each pass
 * (crashfs-safe), then rmdirs. Idempotent on ENOENT. */
static int rm_dir_depth(int pfd, const char *name, int depth)
{
    int dfd = openat(pfd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (dfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    int rc = 0;
    for (size_t found = 1, pass = 0; rc == 0 && found; pass++) {
        if (pass == 16) {
            rc = TSDB_ERR_IO;
            break;
        }
        found = 0;
        DIR *d = dir_open_own(dfd);
        if (!d) {
            rc = TSDB_ERR_IO;
            break;
        }
        char (*v)[256] = NULL;
        size_t cap = 0;
        struct dirent *e;
        for (errno = 0; (e = readdir(d)); errno = 0) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
                continue;
            if (found == cap) {
                size_t nc = cap ? cap * 2 : 64;
                void *p = realloc(v, nc * sizeof *v);
                if (!p) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                v = p;
                cap = nc;
            }
            snprintf(v[found++], sizeof v[0], "%s", e->d_name);
        }
        if (rc == 0 && errno)
            rc = TSDB_ERR_IO;
        closedir(d);
        for (size_t i = 0; rc == 0 && i < found; i++) {
            if (unlinkat(dfd, v[i], 0) == 0 || errno == ENOENT)
                continue;
            rc = (errno == EISDIR || errno == EPERM) && depth < 3 ? rm_dir_depth(dfd, v[i], depth + 1) : TSDB_ERR_IO;
        }
        if (rc == 0 && found && tsdb_fsync(dfd) != 0)
            rc = TSDB_ERR_IO;
        free(v);
    }
    close(dfd);
    if (rc == 0 && unlinkat(pfd, name, AT_REMOVEDIR) != 0 && errno != ENOENT)
        rc = TSDB_ERR_IO;
    return rc;
}

static int rm_dir_at(int pfd, const char *name) { return rm_dir_depth(pfd, name, 0); }

/* ---- cut building context ---- */

typedef struct bk_ctx {
    eng *db;
    int cutfd;
    struct bk_cut_file *f;
    size_t nf, cap;
    struct bk_cut_info *out;
} bk_ctx;

static int add_file(bk_ctx *c, const char *name, uint8_t kind, uint32_t flags, uint64_t size, uint64_t xxh,
                    uint64_t ppos)
{
    if (strlen(name) >= sizeof c->f[0].name)
        return TSDB_ERR_INVALID;
    if (c->nf == c->cap) {
        size_t nc = c->cap ? c->cap * 2 : 64;
        void *p = realloc(c->f, nc * sizeof *c->f);
        if (!p)
            return TSDB_ERR_NOMEM;
        c->f = p;
        c->cap = nc;
    }
    struct bk_cut_file *f = &c->f[c->nf++];
    memset(f, 0, sizeof *f);
    snprintf(f->name, sizeof f->name, "%s", name);
    f->kind = kind;
    f->flags = flags;
    f->size = size;
    f->xxh64 = xxh;
    f->ppos = ppos;
    c->out->bytes += size;
    return 0;
}

/* Stats, optionally hashes (all metadata/dict/WAL/.ec files, plus .part <= BK_CUT_XXH_MAX), and fdatasyncs
 * newly written/copied files inside the cut directory. */
static int seal_file(bk_ctx *c, const char *name, uint8_t kind, uint32_t flags, uint64_t ppos, bool sync_data)
{
    int oflags = O_RDONLY | O_CLOEXEC;
    if (bk_mutant != BK_MUT_NOLINK)
        oflags |= O_NOFOLLOW;
    int fd = openat(c->cutfd, name, oflags);
    if (fd < 0)
        return TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    uint64_t size = (uint64_t)st.st_size;
    uint64_t xxh = 0;
    bool want_hash = (kind != BK_FILE_PART) || (size <= BK_CUT_XXH_MAX);
    int rc = 0;
    if (want_hash) {
        uint64_t hsz = 0;
        rc = snap_xxh64_fd(fd, &hsz, &xxh);
        if (rc == 0) {
            size = hsz;
            flags |= BK_FF_XXH64;
        }
    }
    if (rc == 0 && sync_data && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    close(fd);
    return rc ? rc : add_file(c, name, kind, flags, size, xxh, ppos);
}

/* Hard-links `src` from live volume into cut dir as `dst`: 0, 1 if ENOENT, or error. */
static int link_at(bk_ctx *c, const char *src, const char *dst)
{
    if (bk_mutant == BK_MUT_NOLINK) {
        /* Planted bug (cutnolink): creates a symlink to the live file instead of a hard link, so a concurrent
         * merge or drop retiring/unlinking the live file breaks the cut (and O_NOFOLLOW verification fails). */
        struct stat st;
        if (fstatat(c->db->dirfd, src, &st, AT_SYMLINK_NOFOLLOW) != 0)
            return errno == ENOENT ? 1 : TSDB_ERR_IO;
        char target[PATH_MAX];
        int n = snprintf(target, sizeof target, "%s/%s", c->db->dir, src);
        if (n <= 0 || (size_t)n >= sizeof target)
            return TSDB_ERR_INVALID;
        if (symlinkat(target, c->cutfd, dst) != 0)
            return TSDB_ERR_IO;
        return 0;
    }
    if (linkat(c->db->dirfd, src, c->cutfd, dst, 0) != 0)
        return errno == ENOENT ? 1 : TSDB_ERR_IO;
    return 0;
}

/* Copies the first `len` bytes of live `src` into cut dir as `dst`, fdatasyncing the copy.
 * Returns 0, 1 on ENOENT, or negative error. */
static int copy_file(bk_ctx *c, const char *src, const char *dst, uint64_t len, uint8_t kind)
{
    int in = openat(c->db->dirfd, src, O_RDONLY | O_CLOEXEC);
    if (in < 0)
        return errno == ENOENT ? 1 : TSDB_ERR_IO;
    int out = openat(c->cutfd, dst, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    uint8_t *b = malloc(BK_IOBUF);
    int rc = out < 0 ? TSDB_ERR_IO : !b ? TSDB_ERR_NOMEM : 0;
    for (uint64_t off = 0; rc == 0 && off < len;) {
        size_t want = len - off < BK_IOBUF ? (size_t)(len - off) : BK_IOBUF;
        ssize_t got = pread(in, b, want, (off_t)off);
        if (got < 0 && errno == EINTR)
            continue;
        if (got <= 0) {
            rc = got == 0 ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
            break;
        }
        if (write_full(out, b, (size_t)got) != 0)
            rc = TSDB_ERR_IO;
        off += (uint64_t)got;
    }
    if (rc == 0 && tsdb_fdatasync(out) != 0)
        rc = TSDB_ERR_IO;
    free(b);
    close(in);
    if (out >= 0 && close(out) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    return rc ? rc : seal_file(c, dst, kind, 0, 0, false);
}

static int write_buf_file(bk_ctx *c, const char *name, const void *buf, size_t len, uint8_t kind)
{
    int fd = openat(c->cutfd, name, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = (len && write_full(fd, buf, len) != 0) ? TSDB_ERR_IO : 0;
    if (rc == 0 && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    return rc ? rc : seal_file(c, name, kind, 0, 0, false);
}

/* ---- WAL segment inspection (same windowing rules as src/snapshot.c) ---- */

static int seg_end_at(eng *db, uint64_t seq, uint64_t p, uint64_t *end)
{
    char name[64];
    wal_name(name, sizeof name, seq);
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? BK_RETRY : TSDB_ERR_IO;
    size_t cap = BK_IOBUF;
    uint8_t *b = malloc(cap);
    uint64_t base = 0;
    size_t have = 0;
    int rc = b ? 1 : TSDB_ERR_NOMEM;
    bool eof = false;
    while (rc == 1) {
        if (!eof && have < cap) {
            ssize_t got = pread(fd, b + have, cap - have, (off_t)(base + have));
            if (got < 0 && errno == EINTR)
                continue;
            if (got < 0) {
                rc = TSDB_ERR_IO;
                break;
            }
            eof = got == 0;
            have += (size_t)got;
        }
        size_t pos = 0;
        while (rc == 1 && pos < have) {
            wal_rec wr;
            size_t sz = wal_record(b + pos, have - pos, seq, base + pos, &wr);
            if (!sz)
                break;
            uint64_t last = wr.fno + wr.span - 1;
            if (wr.fno > p || last > p) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            pos += sz;
            if (last == p) {
                *end = base + pos;
                rc = 0;
            }
        }
        if (rc != 1)
            break;
        if (pos == 0 && eof) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (pos == 0 && have == cap) {
            uint8_t *nb = realloc(b, cap * 2);
            if (!nb) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            b = nb;
            cap *= 2;
            continue;
        }
        memmove(b, b + pos, have - pos);
        base += pos;
        have -= pos;
        if (eof && pos == 0)
            rc = TSDB_ERR_INVALID;
    }
    free(b);
    close(fd);
    return rc;
}

static int seg_file_len(eng *db, uint64_t seq, uint64_t *len_out)
{
    char name[64];
    wal_name(name, sizeof name, seq);
    struct stat st;
    if (fstatat(db->dirfd, name, &st, 0) != 0)
        return errno == ENOENT ? BK_RETRY : TSDB_ERR_IO;
    if (st.st_size < 0)
        return TSDB_ERR_IO;
    *len_out = (uint64_t)st.st_size;
    return 0;
}

static int seg_first(eng *db, uint64_t seq, uint64_t *first)
{
    char name[64];
    wal_name(name, sizeof name, seq);
    *first = 0;
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? BK_RETRY : TSDB_ERR_IO;
    size_t cap = 65536;
    int rc = 1;
    while (rc == 1) {
        uint8_t *b = malloc(cap);
        if (!b) {
            rc = TSDB_ERR_NOMEM;
            break;
        }
        ssize_t got = pread(fd, b, cap, 0);
        if (got < 0) {
            free(b);
            rc = errno == EINTR ? 1 : TSDB_ERR_IO;
            continue;
        }
        wal_rec wr;
        if (wal_record(b, (size_t)got, seq, 0, &wr))
            *first = wr.fno, rc = 0;
        else if ((size_t)got < cap)
            rc = 0;
        else
            cap *= 2;
        free(b);
    }
    close(fd);
    return rc;
}

typedef struct bk_seginfo {
    uint64_t seq, first;
} bk_seginfo;

static int cmp_seginfo(const void *a, const void *b)
{
    const bk_seginfo *x = a, *y = b;
    return x->seq < y->seq ? -1 : x->seq > y->seq;
}

static int list_segs(eng *db, bk_seginfo **out, size_t *n)
{
    *out = NULL;
    *n = 0;
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    bk_seginfo *v = NULL;
    size_t nv = 0, cap = 0;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t sq;
        int consumed = 0;
        if (!wal_file_name(e->d_name) || sscanf(e->d_name, "wal_%" SCNx64 ".log%n", &sq, &consumed) != 1 ||
            e->d_name[consumed])
            continue;
        if (nv == cap) {
            size_t nc = cap ? cap * 2 : 16;
            void *p = realloc(v, nc * sizeof *v);
            if (!p) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            v = p;
            cap = nc;
        }
        v[nv++] = (bk_seginfo){sq, 0};
    }
    if (rc == 0 && errno)
        rc = TSDB_ERR_IO;
    closedir(d);
    if (rc == 0 && nv > 1)
        qsort(v, nv, sizeof *v, cmp_seginfo);
    for (size_t i = 0; rc == 0 && i < nv; i++) {
        rc = seg_first(db, v[i].seq, &v[i].first);
        if (rc == BK_RETRY) {
            memmove(v + i, v + i + 1, (nv - i - 1) * sizeof *v);
            nv--;
            i--;
            rc = 0;
        }
    }
    if (rc) {
        free(v);
        return rc;
    }
    *out = v;
    *n = nv;
    return 0;
}

/* ---- META, dictionaries, parts, MANIFEST, CUT ---- */

static void parse_meta_ids(const uint8_t *b, size_t len, int64_t *volume, uint8_t uuid[16])
{
    *volume = -1;
    memset(uuid, 0, 16);
    bool got_uuid = false;
    for (size_t o = 0; o < len;) {
        const uint8_t *nl = memchr(b + o, '\n', len - o);
        size_t l = nl ? (size_t)(nl - (b + o)) : len - o;
        char line[128];
        if (l < sizeof line) {
            memcpy(line, b + o, l);
            line[l] = '\0';
            unsigned long v;
            char hex[33];
            if (sscanf(line, "volume=%lu", &v) == 1) {
                *volume = (int64_t)v;
            } else if (!got_uuid && ((sscanf(line, "volume_uuid=%32[0-9a-fA-F]", hex) == 1 && strlen(hex) == 32) ||
                                     (sscanf(line, "vuuid=%32[0-9a-fA-F]", hex) == 1 && strlen(hex) == 32))) {
                for (int i = 0; i < 16; i++) {
                    unsigned x = 0;
                    sscanf(hex + 2 * i, "%2x", &x);
                    uuid[i] = (uint8_t)x;
                }
                got_uuid = true;
            }
        }
        o += l + 1;
    }
}

struct bk_dictlen {
    uint64_t series, states, ret, cls, lossy;
    uint32_t series_count, states_count;
};

/* Lock barrier identical to src/snapshot.c: series.append_lock > lossy_lock (C2), others alone. */
static void dict_barrier(eng *db, struct bk_dictlen *dl)
{
    pthread_mutex_lock(&db->series.append_lock);
    pthread_mutex_lock(&db->lossy_lock);
    dl->series = db->series.file_off;
    dl->series_count = atomic_load(&db->series.count);
    dl->lossy = db->lossy.size;
    pthread_mutex_unlock(&db->lossy_lock);
    pthread_mutex_unlock(&db->series.append_lock);

    pthread_mutex_lock(&db->states.append_lock);
    dl->states = db->states.file_off;
    dl->states_count = atomic_load(&db->states.count);
    pthread_mutex_unlock(&db->states.append_lock);

    pthread_mutex_lock(&db->ret_lock);
    dl->ret = db->ret_off;
    pthread_mutex_unlock(&db->ret_lock);

    pthread_mutex_lock(&db->class_lock);
    dl->cls = db->cls_off;
    pthread_mutex_unlock(&db->class_lock);
}

static int copy_dicts(bk_ctx *c, const struct bk_dictlen *dl)
{
    const struct {
        const char *name;
        uint64_t len;
    } d[] = {{"SERIES", dl->series},
             {"STATES", dl->states},
             {"RETENTION", dl->ret},
             {"CLASSES", dl->cls},
             {"LOSSY", dl->lossy}};
    for (size_t i = 0; i < sizeof d / sizeof d[0]; i++) {
        if (d[i].len == 0)
            continue;
        int rc = copy_file(c, d[i].name, d[i].name, d[i].len, BK_FILE_DICT);
        if (rc)
            return rc == 1 ? TSDB_ERR_CORRUPT : rc;
    }
    return 0;
}

static int list_part_names(eng *db, char (**out)[96], uint64_t **pp, size_t *n, uint64_t *max_fno_out)
{
    pthread_mutex_lock(&db->lock);
    size_t np = db->nparts;
    char (*v)[96] = malloc((np ? np : 1) * sizeof *v);
    uint64_t *pv = calloc(np ? np : 1, sizeof *pv);
    int rc = v && pv ? 0 : TSDB_ERR_NOMEM;
    uint64_t max_fno = 0;
    for (size_t i = 0; rc == 0 && i < np; i++) {
        memcpy(v[i], db->parts[i]->name, sizeof v[i]);
        if (db->parts[i]->fno_hi > max_fno)
            max_fno = db->parts[i]->fno_hi;
        if (db->ppos && ppos_of(db, v[i], &pv[i]) != 0)
            rc = TSDB_ERR_CORRUPT;
    }
    pthread_mutex_unlock(&db->lock);
    if (rc) {
        free(v);
        free(pv);
        return rc;
    }
    *out = v;
    *pp = pv;
    *n = np;
    *max_fno_out = max_fno;
    return 0;
}

/* Hard-link every part (both young .part and settled .ec) BEFORE hashing any, so a concurrent merge/drop
 * racing us cannot expire retired parts while we hash earlier ones. */
static int link_parts(bk_ctx *c, char (*names)[96], const uint64_t *pp, size_t n)
{
    for (size_t i = 0; i < n; i++) {
        hook(c->db, BK_AT_PART, names[i]);
        int rc = link_at(c, names[i], names[i]);
        if (rc == 1) {
            char r[128];
            snprintf(r, sizeof r, "retired_%s", names[i]);
            rc = link_at(c, r, names[i]);
        }
        if (rc == 1)
            return BK_RETRY;
        if (rc)
            return rc;
    }
    for (size_t i = 0; i < n; i++) {
        bool is_ec = ec_file_name(names[i]);
        uint8_t kind = is_ec ? BK_FILE_EC : BK_FILE_PART;
        int rc = seal_file(c, names[i], kind, BK_FF_HARDLINK, pp[i], true);
        if (rc)
            return rc;
        if (is_ec)
            c->out->nec++;
        else
            c->out->nparts++;
    }
    return 0;
}

static int write_manifest(bk_ctx *c, const struct bk_dictlen *dl, uint64_t wal_flushed, uint64_t wal_active,
                          uint64_t fno_next, char (*parts)[96], size_t nparts)
{
    size_t cap = 256 + nparts * 112;
    char *buf = malloc(cap);
    if (!buf)
        return TSDB_ERR_NOMEM;
    size_t len = 0;
    int r = snprintf(buf + len, cap - len,
                     "tsdb-manifest %d\nversion 1\nseries %u\nwal_flushed %" PRIu64 "\nwal_active %" PRIu64
                     "\nfsync 1\nstates %u\nfno_next %" PRIu64 "\nparts %zu\n",
                     FORMAT_VERSION, dl->series_count, wal_flushed, wal_active, dl->states_count, fno_next, nparts);
    if (r < 0 || (size_t)r >= cap - len) {
        free(buf);
        return TSDB_ERR_INVALID;
    }
    len += (size_t)r;
    for (size_t i = 0; i < nparts; i++) {
        r = snprintf(buf + len, cap - len, "%s\n", parts[i]);
        if (r < 0 || (size_t)r >= cap - len) {
            free(buf);
            return TSDB_ERR_INVALID;
        }
        len += (size_t)r;
    }
    r = snprintf(buf + len, cap - len, "checksum %016" PRIx64 "\n", xxh64(buf, len, 0));
    if (r < 0 || (size_t)r >= cap - len) {
        free(buf);
        return TSDB_ERR_INVALID;
    }
    len += (size_t)r;
    int rc = write_buf_file(c, "MANIFEST", buf, len, BK_FILE_MANIFEST);
    free(buf);
    return rc;
}

static void put32(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }
static void put64(uint8_t *p, uint64_t v) { memcpy(p, &v, 8); }
static uint32_t get32(const uint8_t *p)
{
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
}
static uint64_t get64(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

static int write_cut_manifest(bk_ctx *c, int64_t volume, const uint8_t uuid[16], const struct bk_cut_info *ci)
{
    /* Header: 8 magic + 16 (ver,flags,nfiles,0) + 8 backup_id + 8 vol + 16 uuid + 6*8 fields = 104 bytes; + 8 crc */
    size_t n = 8 + 16 + 8 + 8 + 16 + 6 * 8 + 8;
    for (size_t i = 0; i < c->nf; i++)
        n += 2 + strlen(c->f[i].name) + 1 + 4 + 8 + 8 + 8;
    uint8_t *b = calloc(1, n);
    if (!b)
        return TSDB_ERR_NOMEM;
    size_t o = 0;
    memcpy(b + o, "TSDBCUT1", 8), o += 8;
    put32(b + o, BK_CUT_VERSION), o += 4;
    put32(b + o, 0), o += 4;
    put32(b + o, (uint32_t)c->nf), o += 4;
    put32(b + o, 0), o += 4;
    put64(b + o, ci->backup_id), o += 8;
    put64(b + o, (uint64_t)volume), o += 8;
    memcpy(b + o, uuid, 16), o += 16;
    put64(b + o, ci->p), o += 8;
    put64(b + o, ci->epoch), o += 8;
    put64(b + o, ci->p_seq), o += 8;
    put64(b + o, ci->s_seq), o += 8;
    put64(b + o, ci->s_first), o += 8;
    put64(b + o, ci->done), o += 8;
    for (size_t i = 0; i < c->nf; i++) {
        uint16_t l = (uint16_t)strlen(c->f[i].name);
        memcpy(b + o, &l, 2), o += 2;
        memcpy(b + o, c->f[i].name, l), o += l;
        b[o++] = c->f[i].kind;
        put32(b + o, c->f[i].flags), o += 4;
        put64(b + o, c->f[i].size), o += 8;
        put64(b + o, c->f[i].xxh64), o += 8;
        put64(b + o, c->f[i].ppos), o += 8;
    }
    put64(b + o, xxh64(b, o, 0)), o += 8;

    int fd = openat(c->cutfd, BK_CUT_MAN ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    int rc = (fd < 0 || write_full(fd, b, o) != 0 || tsdb_fdatasync(fd) != 0) ? TSDB_ERR_IO : 0;
    if (fd >= 0 && close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    free(b);
    if (rc == 0 && renameat(c->cutfd, BK_CUT_MAN ".tmp", c->cutfd, BK_CUT_MAN) != 0)
        rc = TSDB_ERR_IO;
    return rc;
}

/* ---- single attempt of bk_cut ---- */

static int bk_cut_attempt(eng *db, int pfd, const char *parent, const char *tmp_name, const char *final_name,
                          uint64_t backup_id, const struct snap_epoch *hist, size_t nhist, uint64_t hint_epoch,
                          struct bk_cut_info *out)
{
    memset(out, 0, sizeof *out);
    out->hist = hist;
    out->nhist = nhist;
    out->backup_id = backup_id;
    if (join_path(out->path, parent, final_name) != 0)
        return TSDB_ERR_INVALID;

    /* Reject if final cut or tmp dir already exists (never clobber another backup). */
    if (faccessat(pfd, final_name, F_OK, AT_SYMLINK_NOFOLLOW) == 0)
        return TSDB_ERR_INVALID;
    if (mkdirat(pfd, tmp_name, 0755) != 0)
        return errno == EEXIST ? TSDB_ERR_INVALID : TSDB_ERR_IO;

    bk_ctx c = {.db = db, .out = out};
    c.cutfd = openat(pfd, tmp_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int rc = c.cutfd < 0 ? TSDB_ERR_IO : 0;
    bool renamed = false;

    char (*parts)[96] = NULL;
    uint64_t *pp = NULL;
    size_t nparts = 0, nlf = 0, nsegs = 0;
    struct lkfile *lf = NULL;
    uint8_t *rsb = NULL, *meta = NULL;
    size_t rsl = 0, metal = 0;
    bk_seginfo *segs = NULL;
    struct bk_dictlen dl = {0};
    uint64_t p = 0, done = 0, mem_seq = UINT64_MAX;
    uint64_t cut_wal_flushed = 0, cut_wal_seq = 0, max_part_fno = 0;
    bool is_leader = eng_jr(db) != NULL;

    if (rc)
        goto out;

    /* ---- 1. Memory-only cut under flush_lock > publish_lock (same lock order as src/snapshot.c) ---- */
    uint64_t lgen = 0;
    pthread_mutex_lock(&db->flush_lock);
    pthread_mutex_lock(&db->publish_lock);
    lgen = lossy_gen_now(db); /* W15/C2: even under flush_lock; finer changes bump it */
    if (eng_check(db) || atomic_load(&db->stop)) {
        rc = TSDB_ERR_IO;
    } else if (is_leader) {
        p = atomic_load_explicit(&db->lead_commit, memory_order_acquire);
        if (eng_unsettle_hold_pos(db) != 0)
            rc = BK_RETRY;
    } else {
        p = db->wal_enabled ? atomic_load_explicit(&db->wal_durable, memory_order_acquire) : 0;
    }
    if (rc == 0 && bk_mutant != BK_MUT_PASTP)
        rc = list_part_names(db, &parts, &pp, &nparts, &max_part_fno);
    if (rc == 0) {
        pthread_mutex_lock(&db->lock);
        pthread_mutex_lock(&db->buf_lock);
        cut_wal_flushed = db->wal_flushed;
        cut_wal_seq = db->wal_seq;
        if (bk_mutant != BK_MUT_PASTP) {
            for (size_t i = 0; i <= db->nflushing; i++) {
                memtable *m = i < db->nflushing ? db->flushing[i] : db->active;
                if (m && m->rows && (m->fno_lo == 0 || m->fno_lo <= p))
                    mem_seq = MIN(mem_seq, m->wal_seq);
            }
        }
        pthread_mutex_unlock(&db->buf_lock);
        pthread_mutex_unlock(&db->lock);
    }
    if (rc == 0 && is_leader) {
        rc = leader_rs_image(db, &rsb, &rsl, &done);
        if (rc == 0)
            rc = leader_links_list(db, p, &lf, &nlf);
        /* If a committed MK_COMMIT/MK_COLD at <= P has not finished parts_commit yet, retry so that
         * every committed large write / replace / delete / settle <= P is listed in parts & MANIFEST. */
        for (size_t i = 0; rc == 0 && i < nlf; i++)
            if (!lf[i].keep && lf[i].fno > done)
                rc = BK_RETRY;
    }
    void (*cut_cb)(eng *, uint64_t, const char (*)[96], size_t) = __atomic_load_n(&bk_test_cut, __ATOMIC_ACQUIRE);
    if (rc == 0 && cut_cb)
        cut_cb(db, p, bk_mutant == BK_MUT_PASTP ? NULL : (const char (*)[96])parts, nparts);
    pthread_mutex_unlock(&db->publish_lock);
    pthread_mutex_unlock(&db->flush_lock);
    if (rc)
        goto out;

    out->p = p;
    out->done = done;
    hook(db, BK_AT_CUT, NULL);

    /* ---- 2. Hard-link all young .part and settled .ec files first (zero data copied) ---- */
    if (bk_mutant != BK_MUT_PASTP) {
        rc = link_parts(&c, parts, pp, nparts);
        if (rc)
            goto out;
    }
    hook(db, BK_AT_LINKED, NULL);

    /* ---- 3. Dictionaries via lock barrier (each lock taken alone, no new lock-order edge) ---- */
    dict_barrier(db, &dl);
    /* W15/C2: if a finer lossy change ran between the cut and the dict barrier, retry. */
    if (lossy_gen_now(db) != lgen) {
        rc = BK_RETRY;
        goto out;
    }
    if ((rc = copy_dicts(&c, &dl)) != 0)
        goto out;
    if (bk_mutant == BK_MUT_PASTP) {
        /* Planted bug (cutpastp): captures parts and memtables AFTER cut locks, including post-P writes. */
        if ((rc = list_part_names(db, &parts, &pp, &nparts, &max_part_fno)) != 0 ||
            (rc = link_parts(&c, parts, pp, nparts)) != 0)
            goto out;
        pthread_mutex_lock(&db->lock);
        pthread_mutex_lock(&db->buf_lock);
        cut_wal_flushed = db->wal_flushed;
        cut_wal_seq = db->wal_seq;
        for (size_t i = 0; i <= db->nflushing; i++) {
            memtable *m = i < db->nflushing ? db->flushing[i] : db->active;
            if (m && m->rows)
                mem_seq = MIN(mem_seq, m->wal_seq);
        }
        pthread_mutex_unlock(&db->buf_lock);
        pthread_mutex_unlock(&db->lock);
    }
    hook(db, BK_AT_DICTS, NULL);

    /* ---- 4. WAL tail up to P (closed segments hard-linked, active segment copied up to P) ---- */
    uint64_t pseq = 0, sseq = 0;
    uint64_t manifest_flushed = cut_wal_flushed, manifest_active = cut_wal_flushed;
    if (mem_seq != UINT64_MAX) {
        if ((rc = list_segs(db, &segs, &nsegs)) != 0)
            goto out;
        bool mem_listed = false;
        for (size_t i = 0; i < nsegs; i++) {
            if (segs[i].seq == mem_seq)
                mem_listed = true;
            if (bk_mutant == BK_MUT_PASTP) {
                if (segs[i].first)
                    pseq = segs[i].seq;
            } else if (segs[i].first && segs[i].first <= p) {
                pseq = segs[i].seq;
            }
        }
        if (!mem_listed) {
            rc = BK_RETRY; /* flushed and unlinked after the cut */
            goto out;
        }
        if (!pseq) {
            rc = p ? TSDB_ERR_CORRUPT : BK_RETRY;
            goto out;
        }
        sseq = MIN(pseq, mem_seq);
        out->p_seq = pseq;
        out->s_seq = sseq;
        for (size_t i = 0; i < nsegs; i++) {
            if (segs[i].seq < sseq || segs[i].seq > pseq)
                continue;
            if (!out->s_first)
                out->s_first = segs[i].first;
            char nm[64];
            wal_name(nm, sizeof nm, segs[i].seq);
            if (segs[i].seq == pseq) {
                uint64_t end = 0;
                if (bk_mutant == BK_MUT_PASTP)
                    rc = seg_file_len(db, pseq, &end);
                else
                    rc = seg_end_at(db, pseq, p, &end);
                if (rc == 0) {
                    rc = copy_file(&c, nm, nm, end, BK_FILE_WAL);
                    if (rc == 1)
                        rc = BK_RETRY;
                }
            } else {
                int lrc = link_at(&c, nm, nm);
                if (lrc == 1)
                    rc = BK_RETRY;
                else if (lrc != 0)
                    rc = lrc;
                else
                    rc = seal_file(&c, nm, BK_FILE_WAL, BK_FF_HARDLINK, 0, true);
            }
            if (rc)
                goto out;
            out->nsegs++;
        }
        manifest_flushed = sseq > 0 ? sseq - 1 : 0;
        manifest_active = pseq;
    }
    hook(db, BK_AT_WAL, NULL);

    /* ---- 5. FNO, MANIFEST, META, RSTATE, PPOS ---- */
    uint64_t fno_val = p + 1;
    if (max_part_fno >= fno_val)
        fno_val = max_part_fno + 1;
    if (fno_val == 0)
        fno_val = 1;
    if ((rc = fno_create(c.cutfd, fno_val, true)) != 0)
        goto out;
    if ((rc = seal_file(&c, FNO_FILE, BK_FILE_FNO, 0, 0, false)) != 0)
        goto out;

    if ((rc = write_manifest(&c, &dl, manifest_flushed, manifest_active, fno_val, parts, nparts)) != 0)
        goto out;

    int64_t volume = -1;
    uint8_t uuid[16] = {0};
    if ((rc = read_file(db->dirfd, "META", &meta, &metal)) != 0)
        goto out;
    parse_meta_ids(meta, metal, &volume, uuid);
    if ((rc = write_buf_file(&c, "META", meta, metal, BK_FILE_META)) != 0)
        goto out;

    if (rsb && (rc = write_buf_file(&c, "RSTATE", rsb, rsl, BK_FILE_RSTATE)) != 0)
        goto out;

    {
        uint8_t clk_buf[2 * RET_CLOCK_PAGE];
        bool have_clk = false;
        if ((rc = ret_clock_encode_snapshot(db, clk_buf, &have_clk)) != 0)
            goto out;
        if (have_clk && (rc = write_buf_file(&c, "CLOCK", clk_buf, sizeof clk_buf, BK_FILE_CLOCK)) != 0)
            goto out;
    }

    if (db->ppos) {
        const char **ptrs = malloc((nparts ? nparts : 1) * sizeof *ptrs);
        if (!ptrs) {
            rc = TSDB_ERR_NOMEM;
            goto out;
        }
        for (size_t i = 0; i < nparts; i++)
            ptrs[i] = parts[i];
        rc = ppos_write_new(c.cutfd, ptrs, pp, nparts, true);
        free(ptrs);
        if (rc == 0)
            rc = seal_file(&c, "PPOS", BK_FILE_PPOS, 0, 0, false);
        if (rc)
            goto out;
    }
    hook(db, BK_AT_META, NULL);

    /* Compute epoch at P: explicit hist > explicit hint_epoch > wal_seq epoch bits. */
    uint64_t ep = 0;
    for (size_t i = 0; i < nhist; i++)
        if (hist[i].first <= p)
            ep = hist[i].epoch;
    if (ep == 0 && hint_epoch > 0)
        ep = hint_epoch;
    if (ep == 0 && (cut_wal_seq >> 40) > 0)
        ep = cut_wal_seq >> 40;
    out->epoch = ep;
    out->nfiles = c.nf;

    /* ---- 6. Write CUT manifest, fsync .tmp dir, atomic rename .tmp -> final, fsync parent dir ---- */
    if ((rc = write_cut_manifest(&c, volume, uuid, out)) != 0)
        goto out;
    hook(db, BK_AT_CUT_FILE, NULL);

    if (tsdb_fsync(c.cutfd) != 0) {
        rc = TSDB_ERR_IO;
        goto out;
    }
    hook(db, BK_AT_DIRSYNC, NULL);

    close(c.cutfd);
    c.cutfd = -1;

    if (renameat(pfd, tmp_name, pfd, final_name) != 0) {
        rc = errno == EEXIST || errno == ENOTEMPTY ? TSDB_ERR_INVALID : TSDB_ERR_IO;
        goto out;
    }
    renamed = true;
    hook(db, BK_AT_RENAMED, NULL);

    if (tsdb_fsync(pfd) != 0) {
        rc = TSDB_ERR_IO;
        goto out;
    }
    hook(db, BK_AT_DONE, NULL);

out:
    if (c.cutfd >= 0)
        close(c.cutfd);
    if (rc && !renamed) {
        (void)rm_dir_at(pfd, tmp_name);
        (void)tsdb_fsync(pfd);
    }
    free(parts);
    free(pp);
    free(lf);
    free(rsb);
    free(meta);
    free(segs);
    free(c.f);
    return rc;
}

int bk_cut(struct eng *db, const char *vol_dir, uint64_t backup_id, struct bk_cut_info *out)
{
    bk_env_init();
    if (!db || !out || db->rp || db->opt.read_only || !db->wal_enabled)
        return TSDB_ERR_INVALID;
    if (eng_jr(db) && !db->lrs)
        return TSDB_ERR_INVALID;
    const char *vdir = (vol_dir && vol_dir[0]) ? vol_dir : db->dir;
    char parent[PATH_MAX], base[256];
    if (split_vol_path(vdir, parent, base) != 0)
        return TSDB_ERR_INVALID;

    char final_name[256], tmp_name[256];
    int fn = snprintf(final_name, sizeof final_name, "%s.bk-%" PRIu64, base, backup_id);
    int tn = snprintf(tmp_name, sizeof tmp_name, "%s.bk-%" PRIu64 ".tmp", base, backup_id);
    if (fn <= 0 || (size_t)fn >= sizeof final_name || tn <= 0 || (size_t)tn >= sizeof tmp_name)
        return TSDB_ERR_INVALID;

    int pfd = open(parent, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (pfd < 0)
        return TSDB_ERR_IO;

    const struct snap_epoch *hist = out->hist;
    size_t nhist = out->nhist;
    uint64_t hint_epoch = out->epoch;
    unsigned retries = 0;
    int rc = 0;
    for (;;) {
        rc = bk_cut_attempt(db, pfd, parent, tmp_name, final_name, backup_id, hist, nhist, hint_epoch, out);
        if (rc != BK_RETRY || retries >= BK_MAX_RETRIES || eng_check(db) || atomic_load(&db->stop))
            break;
        retries++;
        if (retries <= 2) {
            sched_yield();
        } else {
            struct timespec ts = {0, 1000000L}; /* 1 ms */
            nanosleep(&ts, NULL);
        }
    }
    out->retries = retries;
    close(pfd);
    return rc;
}

/* ---- release and startup cleanup ---- */

int bk_release(const char *vol_dir, uint64_t backup_id)
{
    char parent[PATH_MAX], base[256];
    if (split_vol_path(vol_dir, parent, base) != 0)
        return TSDB_ERR_INVALID;
    char final_name[256], tmp_name[256];
    int fn = snprintf(final_name, sizeof final_name, "%s.bk-%" PRIu64, base, backup_id);
    int tn = snprintf(tmp_name, sizeof tmp_name, "%s.bk-%" PRIu64 ".tmp", base, backup_id);
    if (fn <= 0 || (size_t)fn >= sizeof final_name || tn <= 0 || (size_t)tn >= sizeof tmp_name)
        return TSDB_ERR_INVALID;

    int pfd = open(parent, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (pfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;

    hook(NULL, BK_AT_REL_PRE, final_name);
    int rc = rm_dir_at(pfd, final_name);
    if (rc == 0)
        rc = rm_dir_at(pfd, tmp_name);
    hook(NULL, BK_AT_REL_POST, final_name);
    if (rc == 0 && tsdb_fsync(pfd) != 0)
        rc = TSDB_ERR_IO;
    close(pfd);
    return rc;
}

/* The rest of a name after "<base>.bk-" that bk_cut makes: a decimal backup id (no sign, no leading space, at most
 * 20 digits and below 2^64) and optionally ".tmp". Anything else is somebody else's directory. */
static bool stale_cut_suffix_ok(const char *s)
{
    size_t nd = 0;
    uint64_t v = 0;
    for (; s[nd] >= '0' && s[nd] <= '9'; nd++) {
        unsigned dgt = (unsigned)(s[nd] - '0');
        if (nd >= 20 || v > (UINT64_MAX - dgt) / 10)
            return false;
        v = v * 10 + dgt;
    }
    if (nd == 0)
        return false;
    return s[nd] == '\0' || strcmp(s + nd, ".tmp") == 0;
}

/* `v<u32>.bkwork.bk-<u64>[.tmp]` exactly: true with the volume and the backup id. */
static bool orphan_cut_name(const char *name, uint32_t *vol, uint64_t *id)
{
    if (name[0] != 'v')
        return false;
    size_t i = 1;
    uint64_t v = 0;
    for (; name[i] >= '0' && name[i] <= '9'; i++) {
        if (i > 10)
            return false;
        v = v * 10 + (uint64_t)(name[i] - '0');
    }
    if (i == 1 || v > UINT32_MAX || strncmp(name + i, ".bkwork.bk-", 11) != 0)
        return false;
    const char *s = name + i + 11;
    if (!stale_cut_suffix_ok(s))
        return false;
    uint64_t x = 0;
    for (; *s >= '0' && *s <= '9'; s++)
        x = x * 10 + (uint64_t)(*s - '0');
    *vol = (uint32_t)v;
    *id = x;
    return true;
}

static int sweep_cuts(const char *parent_dir, const char *vol_name, bk_keep_fn keep, void *kctx)
{
    if (!parent_dir || !parent_dir[0])
        return TSDB_ERR_INVALID;
    if (vol_name && (!vol_name[0] || strchr(vol_name, '/') || strcmp(vol_name, ".") == 0 || strcmp(vol_name, "..") == 0))
        return TSDB_ERR_INVALID;

    char prefix[256] = "";
    size_t plen = 0;
    if (vol_name) {
        int pn = snprintf(prefix, sizeof prefix, "%s.bk-", vol_name);
        if (pn <= 0 || (size_t)pn >= sizeof prefix)
            return TSDB_ERR_INVALID;
        plen = (size_t)pn;
    }

    int pfd = open(parent_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (pfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;

    DIR *d = dir_open_own(pfd);
    if (!d) {
        close(pfd);
        return TSDB_ERR_IO;
    }

    char (*v)[256] = NULL;
    size_t n = 0, cap = 0;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        if (vol_name) {
            if (strncmp(e->d_name, prefix, plen) != 0 || !stale_cut_suffix_ok(e->d_name + plen))
                continue; /* only names bk_cut makes: a hand-made copy such as <vol>.bk-old is never ours to remove */
        } else {
            uint32_t ov = 0;
            uint64_t oid = 0;
            if (!orphan_cut_name(e->d_name, &ov, &oid) || (keep && keep(ov, oid, kctx)))
                continue;
        }
        struct stat st;
        if (fstatat(pfd, e->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0 || !S_ISDIR(st.st_mode))
            continue;
        if (n == cap) {
            size_t nc = cap ? cap * 2 : 8;
            void *p = realloc(v, nc * sizeof *v);
            if (!p) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            v = p;
            cap = nc;
        }
        snprintf(v[n++], sizeof v[0], "%s", e->d_name);
    }
    if (rc == 0 && errno)
        rc = TSDB_ERR_IO;
    closedir(d);

    size_t removed = 0;
    for (size_t i = 0; rc == 0 && i < n; i++) {
        rc = rm_dir_at(pfd, v[i]);
        if (rc == 0) {
            removed++;
            fprintf(stderr, "tsdb: %s/%s: removed stale backup cut directory %s\n", parent_dir, vol_name ? vol_name : "",
                    v[i]);
        }
    }
    if (rc == 0 && removed > 0 && tsdb_fsync(pfd) != 0)
        rc = TSDB_ERR_IO;
    free(v);
    close(pfd);
    return rc;
}

int bk_cleanup_stale(const char *parent_dir, const char *vol_name)
{
    return vol_name ? sweep_cuts(parent_dir, vol_name, NULL, NULL) : TSDB_ERR_INVALID;
}

int bk_sweep_orphan_cuts(const char *parent_dir, bk_keep_fn keep, void *ctx)
{
    return sweep_cuts(parent_dir, NULL, keep, ctx);
}

/* ---- CUT manifest reader and verifier ---- */

static int cmp_cfname(const void *a, const void *b)
{
    return strcmp((*(const struct bk_cut_file *const *)a)->name, (*(const struct bk_cut_file *const *)b)->name);
}

static bool bk_kind_name_ok(uint8_t kind, const char *name)
{
    if (!strncmp(name, "retired_", 8) || !strncmp(name, "settled_", 8))
        return false;
    switch (kind) {
    case BK_FILE_PART:
        return part_file_name(name);
    case BK_FILE_EC:
        return ec_file_name(name);
    case BK_FILE_WAL:
        return wal_file_name(name);
    case BK_FILE_DICT:
        return !strcmp(name, "SERIES") || !strcmp(name, "STATES") || !strcmp(name, "RETENTION") ||
               !strcmp(name, "CLASSES") || !strcmp(name, "LOSSY");
    case BK_FILE_FNO:
        return !strcmp(name, FNO_FILE);
    case BK_FILE_MANIFEST:
        return !strcmp(name, "MANIFEST");
    case BK_FILE_META:
        return !strcmp(name, "META");
    case BK_FILE_RSTATE:
        return !strcmp(name, "RSTATE");
    case BK_FILE_PPOS:
        return !strcmp(name, "PPOS");
    case BK_FILE_CLOCK:
        return !strcmp(name, "CLOCK");
    default:
        return false;
    }
}

static int cmp_cfname_key(const void *key, const void *elem)
{
    return strcmp((const char *)key, (*(const struct bk_cut_file *const *)elem)->name);
}

static int read_cut_file_nofollow(int dfd, uint8_t **out, size_t *len_out)
{
    *out = NULL;
    *len_out = 0;
    int fd = openat(dfd, BK_CUT_MAN, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size > (64ull << 20)) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    size_t sz = (size_t)st.st_size;
    uint8_t *buf = malloc(sz ? sz : 1);
    if (!buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    size_t got = 0;
    while (got < sz) {
        ssize_t r = pread(fd, buf + got, sz - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0) {
            free(buf);
            close(fd);
            return r == 0 ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
        }
        got += (size_t)r;
    }
    close(fd);
    *out = buf;
    *len_out = sz;
    return 0;
}

int bk_cut_man_read(const char *cut_dir, struct bk_cut_man *m)
{
    memset(m, 0, sizeof *m);
    int dfd = open(cut_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (dfd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP || errno == ENOTDIR)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }
    uint8_t *b = NULL;
    size_t len = 0;
    int rc = read_cut_file_nofollow(dfd, &b, &len);
    close(dfd);
    if (rc)
        return rc;

    const size_t head = 8 + 16 + 8 + 8 + 16 + 6 * 8; /* 104 bytes */
    bool ok = len >= head + 8 && memcmp(b, "TSDBCUT1", 8) == 0 && get64(b + len - 8) == xxh64(b, len - 8, 0);
    uint32_t nf = 0;
    if (ok) {
        m->version = get32(b + 8);
        m->flags = get32(b + 12);
        nf = get32(b + 16);
        uint32_t res = get32(b + 20);
        /* Each file entry is at least 2 + 1 + 1 + 4 + 8 + 8 + 8 = 32 bytes. */
        ok = m->version == BK_CUT_VERSION && m->flags == 0 && res == 0 && nf <= (len - head - 8) / 32;
    }
    size_t o = 24;
    if (ok) {
        m->backup_id = get64(b + o), o += 8;
        m->volume = (int64_t)get64(b + o), o += 8;
        memcpy(m->uuid, b + o, 16), o += 16;
        m->p = get64(b + o), o += 8;
        m->epoch = get64(b + o), o += 8;
        m->p_seq = get64(b + o), o += 8;
        m->s_seq = get64(b + o), o += 8;
        m->s_first = get64(b + o), o += 8;
        m->done = get64(b + o), o += 8;
        m->files = calloc(nf ? nf : 1, sizeof *m->files);
        if (!m->files) {
            free(b);
            bk_cut_man_free(m);
            return TSDB_ERR_NOMEM;
        }
        for (uint32_t i = 0; ok && i < nf; i++) {
            if (o + 2 > len - 8) {
                ok = false;
                break;
            }
            uint16_t l = 0;
            memcpy(&l, b + o, 2), o += 2;
            if (l == 0 || l >= sizeof m->files[i].name || o + l + 29 > len - 8 || memchr(b + o, '/', l) ||
                memchr(b + o, 0, l)) {
                ok = false;
                break;
            }
            struct bk_cut_file *f = &m->files[i];
            memcpy(f->name, b + o, l), o += l;
            f->kind = b[o++];
            f->flags = get32(b + o), o += 4;
            f->size = get64(b + o), o += 8;
            f->xxh64 = get64(b + o), o += 8;
            f->ppos = get64(b + o), o += 8;
            ok = strcmp(f->name, ".") != 0 && strcmp(f->name, "..") != 0 && strcmp(f->name, BK_CUT_MAN) != 0 &&
                 strcmp(f->name, BK_CUT_MAN ".tmp") != 0 && bk_kind_name_ok(f->kind, f->name) &&
                 (f->flags & ~(BK_FF_XXH64 | BK_FF_HARDLINK)) == 0 &&
                 (f->ppos == 0 || f->kind == BK_FILE_PART || f->kind == BK_FILE_EC);
            m->nfiles++;
        }
        if (ok && m->nfiles > 1) {
            struct bk_cut_file **v = malloc(m->nfiles * sizeof *v);
            if (!v) {
                free(b);
                bk_cut_man_free(m);
                return TSDB_ERR_NOMEM;
            }
            for (size_t i = 0; i < m->nfiles; i++)
                v[i] = &m->files[i];
            qsort(v, m->nfiles, sizeof *v, cmp_cfname);
            for (size_t i = 1; ok && i < m->nfiles; i++)
                ok = strcmp(v[i - 1]->name, v[i]->name) != 0;
            free(v);
        }
        ok = ok && o == len - 8;
    }
    free(b);
    if (!ok) {
        bk_cut_man_free(m);
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

void bk_cut_man_free(struct bk_cut_man *m)
{
    free(m->files);
    m->files = NULL;
    m->nfiles = 0;
}

int bk_cut_verify(const char *cut_dir, struct bk_cut_man *out_man)
{
    struct bk_cut_man m;
    int rc = bk_cut_man_read(cut_dir, &m);
    if (rc)
        return rc;
    int dfd = open(cut_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (dfd < 0) {
        bk_cut_man_free(&m);
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP || errno == ENOTDIR)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }

    /* 1. Verify every listed file exists as a regular file (never symlink) and matches size and xxh64. */
    for (size_t i = 0; rc == 0 && i < m.nfiles; i++) {
        const struct bk_cut_file *f = &m.files[i];
        int fd = openat(dfd, f->name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0) {
            rc = (errno == ENOENT || errno == ELOOP) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
            break;
        }
        struct stat st;
        if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != f->size) {
            rc = TSDB_ERR_CORRUPT;
        } else if (f->flags & BK_FF_XXH64) {
            uint64_t sz = 0, h = 0;
            rc = snap_xxh64_fd(fd, &sz, &h);
            if (rc == 0 && (sz != f->size || h != f->xxh64))
                rc = TSDB_ERR_CORRUPT;
        }
        close(fd);
    }

    /* 2. Verify no unexpected files exist in cut_dir (O(N log N) via sorted index + bsearch). */
    if (rc == 0) {
        const struct bk_cut_file **idx = m.nfiles ? malloc(m.nfiles * sizeof *idx) : NULL;
        if (m.nfiles && !idx) {
            rc = TSDB_ERR_NOMEM;
        } else {
            for (size_t i = 0; i < m.nfiles; i++)
                idx[i] = &m.files[i];
            if (m.nfiles > 1)
                qsort(idx, m.nfiles, sizeof *idx, cmp_cfname);
            DIR *d = dir_open_own(dfd);
            if (!d) {
                rc = TSDB_ERR_IO;
            } else {
                size_t seen = 0;
                struct dirent *e;
                for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
                    if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..") || !strcmp(e->d_name, BK_CUT_MAN))
                        continue;
                    if (!m.nfiles || !bsearch(e->d_name, idx, m.nfiles, sizeof *idx, cmp_cfname_key))
                        rc = TSDB_ERR_CORRUPT;
                    else
                        seen++;
                }
                if (rc == 0 && errno)
                    rc = TSDB_ERR_IO;
                if (rc == 0 && seen != m.nfiles)
                    rc = TSDB_ERR_CORRUPT;
                closedir(d);
            }
            free(idx);
        }
    }

    close(dfd);
    if (rc == 0 && out_man)
        *out_man = m;
    else
        bk_cut_man_free(&m);
    return rc;
}

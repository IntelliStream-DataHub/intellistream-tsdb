/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The public tsdb: one root directory plus any number of volumes, each a
 * storage directory of its own (its parts, WAL, MANIFEST and LOCK), for
 * example one per NFS mount. A series lives in one volume, chosen when it is
 * created (tsdb_series_at); everything about it is routed there. Writes to
 * different volumes share nothing, so they scale with the number of mounts.
 *
 * The root directory is volume 0, so a database without extra volumes is
 * exactly what a single engine stores. The root also holds:
 *
 *   VOLUMES   one line per extra volume (volume i is line i): "<check> <path>", check
 *             the low 32 bits of xxh64(path, seed i) in hex
 *   ID        a random identifier; every volume holds a copy in ROOT_ID, so a
 *             volume cannot be attached to another database by mistake
 *
 * A series id is TSDB_SID(volume, local): the volume's number plus one in bits
 * 32-47 and the series' index in that volume's SERIES dictionary in bits 0-31.
 * Routing is arithmetic, with no table to load or keep: an id whose volume
 * field is 0 or beyond the volumes, whose bits 48-63 are set, or whose local
 * index the volume has not handed out is unknown and touches nothing. Since
 * ids carry the volume number, each volume's META says which number it is
 * ("volume=N", written by the add before its VOLUMES line), and every open
 * checks it against the line: a directory reached under another line's path
 * (swapped, bind-mounted twice, a VOLUMES rebuilt by hand) would otherwise
 * send the writes of ids clients hold to other series without a word.
 *
 * Names are unique in the whole database. A lookup probes the volumes' own
 * dictionaries, always in volume order (lookup_from); a creation probes
 * every volume again while it holds its name (name_reserve), which a creation
 * of the same name waits for, so no two volumes ever hold one name. Creating a
 * series is one durable append to its volume's SERIES and touches no other
 * directory; creations of other names, in that volume or another, and lookups
 * do not wait for it, so a volume on a hung file system holds up only the
 * names being created in it. create_lock is held only to find or add the
 * volume a creation names.
 *
 * VOLUMES only grows, by appends. At open the writer cuts a torn tail (a
 * partial or unchecked last line, with no valid one after it), so the next
 * append starts on a line boundary. A line that fails its check with a valid
 * one after it is damage to durable data: the open fails with
 * TSDB_ERR_CORRUPT rather than renumber the volumes that follow. Followers stop
 * at the first line they cannot use (the writer may still be appending it) and
 * read again later.
 */
#include "internal.h"
#include "feedslot.h"
#include "ondisk.h"
#include "qstats.h"
#include "cvol.h"
#include "replica.h"
#include "ecpart.h"
#include "eccache.h"
#include "eckeep.h"
#include "stats_priv.h"
#include "tier.h"
#include "tierfill.h"
#include "tierctl.h"
#include "tiersalv.h"
#include "tierscrub.h"
#include "tiers.h"
#include "settle.h"
#include "chunk.h"
#include "summary.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdlib.h>
#include <sys/file.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#define VOLUMES_FILE "VOLUMES"
#define ID_FILE "ID"
#define ROOT_ID_FILE "ROOT_ID"

/* VOLUMES as last read. Its size alone does not show every change: an add may cut a torn tail and append a line
 * of the same length (a power loss leaves zeros as long as the line). The cut and the write both move ctime. */
typedef struct {
    off_t size;
    ino_t ino;
    struct timespec ctim;
} vols_stamp;

static vols_stamp stamp_of(const struct stat *st)
{
    return (vols_stamp){.size = st->st_size, .ino = st->st_ino, .ctim = st->st_ctim};
}

static bool stamp_same(const vols_stamp *s, const struct stat *st)
{
    return s->size == st->st_size && s->ino == st->st_ino && s->ctim.tv_sec == st->st_ctim.tv_sec &&
           s->ctim.tv_nsec == st->st_ctim.tv_nsec;
}

struct tsdb {
    tsdb_options opt;
    char *dir;
    int dirfd;
    /* R7 (src/tier.h): the handle's tier (TSDB_TEST_TIER), NULL without one; this reference is tsdb_close's to give
     * back, each engine holds its own (tier_want before every engine open below) */
    struct tier *tier;
    uint64_t id;
    /* R15 (D2, D3): database id from root META db_id= (written by the first tier add, read at every open). */
    bool has_db_id;
    uint8_t db_id[16];
    /* Keep t->lock on its own 64-byte cache line away from read-only handle fields above and
     * read-hot vols/paths/nvols below (explicit padding keeps calloc UBSan-clean). */
    char pad_lock_pre[64];
    pthread_rwlock_t lock; /* the arrays below; written when volumes are added */
    char pad_lock_post[64];
    eng **vols;
    char **paths; /* canonical, [0] is the root */
    size_t nvols, vols_cap;
    /* A cluster node's handle (cvol.h): volumes are numbered by the metadata group, so vols[] has holes (NULL: a
     * volume this server does not hold, or no volume) and cnames[v] is the cluster name of every volume declared;
     * crole[v] what this server is for it. No series in the root, no VOLUMES. All under `lock`. */
    bool cluster;
    char **cnames;
    uint8_t *crole;
    pthread_mutex_t create_lock; /* one volume add or resolve at a time */
    /* A follower's opens of new volumes, one thread at a time (volume_at): the others wait for it and find the
     * volume listed, rather than each run a full open of it. Lookups and routes to open volumes never take it. */
    pthread_mutex_t layout_lock;
    vols_stamp vols_seen;        /* VOLUMES when last read (a writer: create_lock; a follower: layout_lock + lock) */
    int vols_rc;                 /* and what that read gave: damage is reported once per change, not per request */
    /* When vols_rc is a volume's META naming another number (a writer; create_lock): that line, read again before
     * vols_rc is given out. An add of the same directory under another path writes its number there for a moment
     * (volume_add puts it back), and such a passing CORRUPT must not refuse the volume until VOLUMES changes. */
    char *meta_bad_path;
    uint32_t meta_bad_index;
    sched *sched;                /* the query helpers of every volume */
    qreg *reg;                   /* query counters (tsdb_query_totals_get); NULL with stats = -1 */
    tlist *tl;                   /* the tenant list (stats_priv.h), NULL with stats = -1; under tl_mu */
    uint32_t tlgen;              /* one more at every tsdb_set_tenants */
    pthread_mutex_t tl_mu;       /* a leaf */
    /* Serializes every change of the list with its push to the engines: tsdb_set_tenants (swap and push), and a
     * volume's catch-up with its listing (volume_open, volume_reopen). Below create_lock and layout_lock, above the
     * tsdb rwlock (taken inside) and tl_mu. Without it a second set frees the list the first still reads, two pushes
     * land in reverse order, and a volume opened meanwhile never gets the list set between its catch-up and its
     * listing. */
    pthread_mutex_t set_mu;
    /* The names being created now: a creation holds its name from the probe of every volume to its append, so
     * two creators of one name take turns and those of different names do not wait for each other's disks. */
    pthread_mutex_t name_mu;
    pthread_cond_t name_cv;
    const char **names_held;
    char **kept_names; /* name strings of retired engines: tsdb_series_name pointers outlive a reopen */
    size_t nkept, capkept;
    atomic_int ndeferred;     /* retired engines a multi call's cut still keeps (eng_cut_drop retires them) */
    pthread_mutex_t kept_mu; /* a leaf: guards the three above */
    size_t nheld, held_cap;
    atomic_bool dup_logged; /* a name found in two volumes (damage, or a hand-made copy) is reported once */
    void (*wait_fn)(void *ctx, int delta); /* tsdb_set_write_wait_hook (lock), copied to every volume */
    void *wait_ctx;
    void (*test_precommit)(void *); /* tsdb_test_precommit (lock), copied to every volume */
    void *test_precommit_arg;
};
_Static_assert(offsetof(struct tsdb, lock) >= offsetof(struct tsdb, id) + sizeof(((struct tsdb *)0)->id) + 64,
               "tsdb.lock must stay isolated from preceding fields");
_Static_assert(offsetof(struct tsdb, vols) >= offsetof(struct tsdb, lock) + sizeof(((struct tsdb *)0)->lock) + 64,
               "tsdb.lock must stay isolated from hot vols/nvols fields");

/* ---------------------------------------------------------------- helpers */

/* errno tells why on failure */
static int append_file(int dirfd, const char *name, const void *data, size_t len, bool sync)
{
    int fd = openat(dirfd, name, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    ssize_t wr = write(fd, data, len);
    bool ok = wr == (ssize_t)len && (!sync || tsdb_fdatasync(fd) == 0);
    int err = ok ? 0 : wr >= 0 && wr != (ssize_t)len ? ENOSPC : errno;
    close(fd);
    errno = err;
    return ok ? 0 : TSDB_ERR_IO;
}

/* The check of VOLUMES line i (counting from 1) for this path. */
static uint32_t vol_check(const char *path, size_t len, size_t i)
{
    return (uint32_t)xxh64(path, len, i);
}

/* Writer at open: cuts a torn tail off name at len. */
static int cut_tail(tsdb *t, const char *name, size_t len, size_t size)
{
    fprintf(stderr, "tsdb: %s: cutting a torn tail of %zu bytes\n", name, size - len);
    int fd = openat(t->dirfd, name, O_WRONLY | O_CLOEXEC);
    int rc = fd < 0 || ftruncate(fd, (off_t)len) != 0 || (t->opt.fsync && tsdb_fdatasync(fd) != 0) ? TSDB_ERR_IO : 0;
    if (fd >= 0)
        close(fd);
    return rc;
}

/* The whole file; a short read is an error too, never the end of the file. */
static int read_fd_all(int fd, char **out, size_t *len)
{
    *out = NULL;
    *len = 0;
    struct stat st;
    if (fstat(fd, &st) != 0)
        return TSDB_ERR_IO;
    *out = malloc((size_t)st.st_size + 1);
    ssize_t got = *out ? pread(fd, *out, (size_t)st.st_size, 0) : -1;
    if (got != st.st_size) {
        int rc = *out ? TSDB_ERR_IO : TSDB_ERR_NOMEM;
        free(*out);
        *out = NULL;
        return rc;
    }
    (*out)[got] = '\0';
    *len = (size_t)got;
    return 0;
}

static int read_file_all(int dirfd, const char *name, char **out, size_t *len)
{
    *out = NULL;
    *len = 0;
    int fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    int rc = read_fd_all(fd, out, len);
    close(fd);
    return rc;
}

/* --------------------------------------------------------------- volumes */

/*
 * Volumes are added on purpose, never by a stray path: tsdb_volume_add (an
 * open writer), tsdb_volume_add_dir (tsdb-cli, also while a server has the
 * database open) and, only with create_volumes, tsdb_series_at. tsdbd leaves
 * create_volumes off, so a client can only name a volume an operator added.
 * Every add takes an OFD lock on VOLUMES, validates the path, creates the
 * directory (one level) and its ROOT_ID, and appends the line; the engine
 * files are made by the first writer that opens it, with that writer's options.
 * A writer asked for a path it does not know reads the lines added since.
 */

#define MAX_VOLUMES 65535 /* the root and 65534 more */

/* A volume path as a caller gives it: absolute, no control characters (VOLUMES
 * has one line per volume, and a newline would split its record so that the
 * database no longer opens), no "." or ".." component. */
static int path_valid(const char *p)
{
    if (!p || p[0] != '/' || strlen(p) >= PATH_MAX)
        return TSDB_ERR_INVALID;
    for (const unsigned char *s = (const unsigned char *)p; *s; s++)
        if (*s < 0x20 || *s == 0x7f)
            return TSDB_ERR_INVALID;
    for (const char *c = p; *c;) {
        while (*c == '/')
            c++;
        size_t n = strcspn(c, "/");
        if ((n == 1 && c[0] == '.') || (n == 2 && c[0] == '.' && c[1] == '.'))
            return TSDB_ERR_INVALID;
        c += n;
    }
    return 0;
}

/* A valid path with repeated '/' collapsed and a trailing '/' dropped, as
 * realpath writes it: a request matches a volume without a syscall. */
static void path_norm(const char *p, char *out)
{
    size_t n = 0;
    for (; *p; p++)
        if (*p != '/' || n == 0 || out[n - 1] != '/')
            out[n++] = *p;
    if (n > 1 && out[n - 1] == '/')
        n--;
    out[n] = '\0';
}

/* a is b or lies under it (both canonical) */
static bool path_within(const char *a, const char *b)
{
    size_t n = strlen(b);
    return n == 1 || (strncmp(a, b, n) == 0 && (a[n] == '\0' || a[n] == '/'));
}

/* Line i (from 1) of VOLUMES, len bytes, NUL-terminated in place of its '\n'. A NUL inside is damage: lines are
 * found with memchr, never strchr, which would take it for the end of the line and of the file. */
static bool vol_line_ok(const char *line, size_t len, size_t i)
{
    unsigned check;
    int pos = 0;
    return len >= 10 && !memchr(line, '\0', len) && sscanf(line, "%8x %n", &check, &pos) == 1 && pos == 9 &&
           check == vol_check(line + 9, len - 9, i);
}

static int volumes_lock(int fd, short type)
{
    struct flock fl = {.l_type = type, .l_whence = SEEK_SET};
    int r;
    while ((r = fcntl(fd, F_OFD_SETLKW, &fl)) != 0 && errno == EINTR)
        ;
    return r == 0 ? 0 : TSDB_ERR_IO;
}

/* The paths in VOLUMES, read through fd under its lock, where nobody is
 * appending: anything but whole lines that check out is damage. An incomplete
 * last line (a tail with no newline at all) is an add that died in its write,
 * never acknowledged: with `cut` (the write lock, fd writable) it is cut off, as
 * tsdb_open does, so a torn tail does not stop a running writer and every later
 * add until a restart. */
static int volumes_parse(int fd, bool cut, bool sync, char ***out, size_t *n, off_t *size)
{
    *out = NULL;
    *n = 0;
    char *txt;
    size_t len;
    if (cut && sync && ondisk_file(fd, "VOLUMES@reload") != 0) /* an add that died before its sync: its line is a line now, or gone */
        return TSDB_ERR_IO;
    int rc = read_fd_all(fd, &txt, &len);
    if (rc)
        return rc;
    *size = (off_t)len;
    size_t cap = 0;
    for (char *line = txt, *next; rc == 0 && line < txt + len; line = next) { /* zeros are no end of file */
        if (!(next = memchr(line, '\n', len - (size_t)(line - txt))) && cut) {
            fprintf(stderr, "tsdb: %s: cutting a torn tail of %zu bytes\n", VOLUMES_FILE, len - (size_t)(line - txt));
            *size = (off_t)(line - txt);
            if (ftruncate(fd, *size) != 0 || (sync && tsdb_fdatasync(fd) != 0))
                rc = TSDB_ERR_IO;
            break;
        }
        if (!next) {
            fprintf(stderr, "tsdb: %s: line %zu is incomplete: open the database as a writer first, which cuts a "
                    "torn tail\n", VOLUMES_FILE, *n + 1);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        *next++ = '\0';
        if (!vol_line_ok(line, (size_t)(next - 1 - line), *n + 1)) {
            fprintf(stderr, "tsdb: %s: line %zu is damaged\n", VOLUMES_FILE, *n + 1);
            rc = TSDB_ERR_CORRUPT;
        } else if (*n == cap) {
            cap = cap ? cap * 2 : 16;
            char **p = realloc(*out, cap * sizeof *p);
            rc = p ? 0 : TSDB_ERR_NOMEM;
            if (p)
                *out = p;
        }
        if (rc == 0 && !((*out)[*n] = strdup(line + 9)))
            rc = TSDB_ERR_NOMEM;
        if (rc == 0)
            (*n)++;
    }
    free(txt);
    if (rc) {
        for (size_t i = 0; i < *n; i++)
            free((*out)[i]);
        free(*out);
        *out = NULL;
        *n = 0;
    }
    return rc;
}

static void paths_free(char **p, size_t n)
{
    for (size_t i = 0; i < n; i++)
        free(p[i]);
    free(p);
}

/* A name the engine of a volume would take for a file of its own beyond MANIFEST, SERIES and LOCK (an engine's,
 * checked apart) and META and FNO (an add's too: it makes FNO before META): its open replays a WAL segment, cuts what it reads as the torn tail of
 * STATES, RETENTION or CLASSES, runs an intent, opens a part, deletes a part's temporary, a retired part or
 * META.tmp. That exact name is written only by an engine making its own META (meta_write), never into a directory
 * before it is added, so it is a user's file; an add's own temporaries (META.tmp.HOST.PID.TID, which a concurrent
 * or crashed add of the same directory leaves) stay allowed. */
static bool engine_file_name(const char *name)
{
    static const char *const fixed[] = {"STATES", "RETENTION", "CLASSES", "LOSSY", "META.tmp", "CLOCK", "CLOCK.tmp",
                                        WAL_RELOG_FILE, WAL_RELOG_TMP, SESS_FILE, SESS_RELOG};
    for (size_t i = 0; i < sizeof fixed / sizeof *fixed; i++)
        if (strcmp(name, fixed[i]) == 0)
            return true;
    return wal_file_name(name) || wal_relog_name(name) || part_file_name(name) || part_tmp_name(name) ||
           intent_file_name(name) || sess_tmp_name(name) ||
           (strncmp(name, "retired_", 8) == 0 && part_file_name(name + 8)) ||
           /* R7: an .ec part, its temporary, a retired one, a settle's source */
           ec_file_name(name) || ec_tmp_name(name) || ec_retired_name(name) || settled_part_name(name);
}

/* The first file in the directory open at fd that engine_file_name takes for the engine's, into name; 0 when
 * there is none, or TSDB_ERR_IO. */
static int engine_file_find(int fd, char *name, size_t cap)
{
    name[0] = '\0';
    DIR *d = dir_open_own(fd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    while ((e = readdir(d)) != NULL)
        if (engine_file_name(e->d_name)) {
            snprintf(name, cap, "%s", e->d_name);
            break;
        }
    closedir(d);
    return 0;
}

/* ID and ROOT_ID hold one number, 16 hex digits and a newline. */
static bool id_whole(const char *txt, size_t len)
{
    return len == 17 && strspn(txt, "0123456789abcdef") == 16 && txt[16] == '\n';
}

/* The database's number, which every volume's ROOT_ID repeats. TSDB_ERR_NOTFOUND: no ID; TSDB_ERR_CORRUPT: it holds no number, as
 * one whose first sync failed does (it reads as zeros, and two databases with the "number" 0 would take each other's volumes). */
static int id_read(int dirfd, bool sync, const char *site, uint64_t *id)
{
    char *txt;
    size_t len;
    int rc = sync ? ondisk_name(dirfd, ID_FILE, site) : 0;
    if (rc == 0 && (rc = read_file_all(dirfd, ID_FILE, &txt, &len)) == 0) {
        if (id_whole(txt, len))
            *id = strtoull(txt, NULL, 16);
        else
            rc = TSDB_ERR_CORRUPT;
        free(txt);
    }
    return rc;
}

/* What a new volume's directory may hold: nothing of another database (its ID
 * or VOLUMES as a root, its ROOT_ID as a volume), no engine files without
 * our ROOT_ID, and no file the engine would take for its own (an operator's
 * STATES or wal_0000000000000001.log would be cut or replayed by the first
 * open); our ROOT_ID and META alone are a crashed add. Writes ROOT_ID;
 * META follows once the add knows the volume's number (volume_meta_write). */
static int volume_dir_prepare(const char *canon, uint64_t id, bool sync)
{
    int fd = open(canon, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    char stray[256];
    if (engine_file_find(fd, stray, sizeof stray) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    static const char *const root_files[] = {ID_FILE, VOLUMES_FILE};
    static const char *const eng_files[] = {"MANIFEST", "SERIES", "LOCK"};
    const char *why = NULL;
    for (size_t i = 0; !why && i < sizeof root_files / sizeof *root_files; i++)
        if (faccessat(fd, root_files[i], F_OK, AT_SYMLINK_NOFOLLOW) == 0)
            why = "is the root of a database";
    bool engine = false, meta = faccessat(fd, "META", F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    for (size_t i = 0; i < sizeof eng_files / sizeof *eng_files; i++)
        engine |= faccessat(fd, eng_files[i], F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    char *txt = NULL;
    size_t len;
    int rc = why || !sync ? 0 : ondisk_name(fd, ROOT_ID_FILE, "ROOT_ID");
    rc = rc || why ? rc : read_file_all(fd, ROOT_ID_FILE, &txt, &len);
    if (!why && rc == 0 && !id_whole(txt, len) && !engine && !meta) { /* an add that died while it wrote it: begun again */
        free(txt);
        rc = unlinkat(fd, ROOT_ID_FILE, 0) == 0 ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    bool ours = false;
    if (!why && rc == 0) {
        if (strtoull(txt, NULL, 16) != id)
            why = "is a volume of another database";
        else if (engine)
            why = "is a volume of this database already (under another path?)";
        ours = true;
        free(txt);
    } else if (!why && rc == TSDB_ERR_NOTFOUND) {
        rc = 0;
        if (engine || meta)
            why = "holds tsdb files of no database";
    }
    if (!why && rc == 0 && stray[0]) {
        fprintf(stderr, "tsdb: volume %s holds %s, a name the volume would take for a tsdb file of its own: not added\n",
                canon, stray);
        close(fd);
        return TSDB_ERR_INVALID;
    }
    if (!why && rc == 0 && !ours) {
        char buf[32];
        int n = snprintf(buf, sizeof buf, "%016" PRIx64 "\n", id);
        rc = append_file(fd, ROOT_ID_FILE, buf, (size_t)n, sync);
    }
    if (!why && rc == 0 && sync && tsdb_fsync(fd) != 0)
        rc = TSDB_ERR_IO;
    close(fd);
    if (why) {
        fprintf(stderr, "tsdb: volume %s %s: not added\n", canon, why);
        return TSDB_ERR_INVALID;
    }
    return rc;
}

/* The volume number META records ("volume=N" on a line of its own), -1 without one. */
static long meta_volume(const char *txt)
{
    for (const char *l = txt; *l; l = strchr(l, '\n') ? strchr(l, '\n') + 1 : l + strlen(l)) {
        if (strncmp(l, "volume=", 7) != 0)
            continue; /* another key, even one that ends in "volume=" */
        char *end;
        long v = strtol(l + 7, &end, 10);
        return end == l + 7 || *end != '\n' || v < 0 || v >= MAX_VOLUMES ? -1 : v;
    }
    return -1;
}

/* Whether META at fd is of our format: another one is refused by the engine's open, with a message naming both
 * versions, which a complaint about a missing volume number must not preempt. */
static bool meta_version_ok(int fd)
{
    char *txt;
    size_t len;
    if (read_file_all(fd, "META", &txt, &len) != 0)
        return true; /* the check that follows reports it */
    const char *l = strstr(txt, "version=");
    bool ok = l && atoi(l + 8) == FORMAT_VERSION;
    free(txt);
    return ok;
}

/* Checks that the META of the directory open at fd says it is volume `index`
 * (the VOLUMES line that named it; 0: the database directory). */
static int meta_check(int fd, const char *path, uint32_t index)
{
    char *txt;
    size_t len;
    int rc = read_file_all(fd, "META", &txt, &len);
    if (rc == TSDB_ERR_NOTFOUND)
        fprintf(stderr, "tsdb: %s has no META, but it is volume %u: the open fails\n", path, index);
    if (rc)
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_CORRUPT : rc;
    long v = meta_volume(txt);
    free(txt);
    if (v == (long)index)
        return 0;
    if (v < 0)
        fprintf(stderr, "tsdb: %s/META records no volume number, but it is volume %u: the open fails\n", path, index);
    else
        fprintf(stderr, "tsdb: %s/META says it is volume %ld, but %s names it as volume %u: the open fails\n", path,
                v, index ? VOLUMES_FILE : "the database", index);
    return TSDB_ERR_CORRUPT;
}

/* Writes the META of volume `index` at canon: the root's (the database's
 * partitioning, so readers can open the volume before any writer has) with its
 * own "volume=" line, atomically (tmp, fsync, rename, directory fsync), before
 * the VOLUMES line names the directory: ids carry the number. */
static int volume_meta_write(int rootfd, const char *canon, uint32_t index, bool sync)
{
    char *txt;
    size_t len;
    int rc = read_file_all(rootfd, "META", &txt, &len);
    bool root_feed = false;
    if (rc)
        return rc;
    /* The volume gets the root's META and a FNO of this format: a root of another format, or one that needs a feature
     * this release does not know, is not given a volume made by these rules (the open of the root refuses it too). */
    {
        char *vl = strstr(txt, "version="), unknown[96];
        unsigned feats;
        meta_requires_parse(txt, &feats, unknown, sizeof unknown);
        root_feed = feats & META_REQ_FEED;
        if ((vl ? atoi(vl + 8) : 0) != FORMAT_VERSION || unknown[0] || (feats & META_REQ_CLUSTER)) {
            fprintf(stderr, "tsdb: the root META says format %d%s%s: a volume is added only to a database of format "
                            "%d without unknown requirements\n", vl ? atoi(vl + 8) : 0, unknown[0] ? ", " : "",
                    unknown[0] ? "with requires=" : "", FORMAT_VERSION);
            free(txt);
            return TSDB_ERR_INVALID;
        }
    }
    char *buf = malloc(len + 160);
    if (!buf) {
        free(txt);
        return TSDB_ERR_NOMEM;
    }
    unsigned root_feats = 0;
    char root_unk[96] = "";
    meta_requires_parse(txt, &root_feats, root_unk, sizeof root_unk);
    size_t n = 0;
    for (char *l = txt, *next; *l; l = next) { /* every line but the root's volume number, uuids, and requires= */
        next = strchr(l, '\n');
        next = next ? next + 1 : l + strlen(l);
        if (strncmp(l, "volume=", 7) != 0 && strncmp(l, "vuuid=", 6) != 0 &&
            strncmp(l, "db_id=", 6) != 0 && strncmp(l, "requires=", 9) != 0) {
            memcpy(buf + n, l, (size_t)(next - l));
            n += (size_t)(next - l);
        }
    }
    free(txt);
    /* Drop per-volume words (lossy, lossyfilter) when creating a fresh volume directory (M6). */
    n += meta_requires_write(root_feats & ~(META_REQ_LOSSY | META_REQ_LOSSYFILTER), root_unk, buf + n, 160);
    int r = snprintf(buf + n, 32, "volume=%u\n", index);
    if (r > 0)
        n += (size_t)r < 32 ? (size_t)r : 31;
    char tmp[128];
    meta_tmp_make(tmp, sizeof tmp); /* our own: another add of this directory may be writing META right now */
    int fd = open(canon, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    /* the volume's FNO (fno.c), made and synced with its directory before META says the volume is there */
    if (fd >= 0 && !fno_file_intact(fd) && fno_create(fd, 1, sync) != 0) {
        int e = errno;
        close(fd);
        free(buf);
        errno = e;
        return TSDB_ERR_IO;
    }
    int mfd = fd < 0 ? -1 : openat(fd, tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    ssize_t wr = mfd < 0 ? -1 : write(mfd, buf, n);
    bool ok = wr == (ssize_t)n && (!sync || tsdb_fsync(mfd) == 0);
    int err = ok ? 0 : wr >= 0 && wr != (ssize_t)n ? ENOSPC : errno;
    if (mfd >= 0)
        close(mfd);
    if (ok && renameat(fd, tmp, fd, "META") != 0) {
        ok = false;
        err = errno;
    }
    if (!ok && mfd >= 0)
        unlinkat(fd, tmp, 0); /* or the volume's next open removes it */
    if (ok && sync && tsdb_fsync(fd) != 0) {
        ok = false;
        err = errno;
    }
    if (ok && fd >= 0 && root_feed) {
        /* The root has the feed on: the volume gets its FEEDSLOTS and FEED too (the word is in the META just
         * written), before the VOLUMES line names it, with the root's options, a feed_id of its own and seeded = 0
         * (design-cdc.md 2.7). Left whole when they are already intact (this runs again on a retry). If the root
         * has no FEED (an enable or disable in flight) the volume has the word only, and the open that follows
         * brings it to the root's state. */
        feed_cfg rc_cfg;
        if (feed_cfg_read(rootfd, &rc_cfg) == 0) {
            feed_opts fo = {rc_cfg.retention_s, rc_cfg.max_bytes, rc_cfg.min_free_pct};
            feed_cfg cfg;
            feed_cfg_defaults(&cfg, &fo);
            feed_dir fdir = {fd, NULL, sync};
            if (feed_dir_enable(&fdir, &cfg, 0) != 0) {
                ok = false;
                err = errno ? errno : EIO;
            }
        }
    }
    if (fd >= 0)
        close(fd);
    free(buf);
    errno = err;
    return ok ? 0 : TSDB_ERR_IO;
}

/* Under the write lock on fd: VOLUMES (a torn tail cut) and where canon
 * stands in it. *found: it is volume *index already; otherwise rc says
 * whether it may be added (not nested with the root or another volume). */
static int volumes_place(int fd, const char *root, const char *canon, bool sync, char ***paths, size_t *n, off_t *size,
                         bool *found, uint32_t *index)
{
    *found = false;
    int rc = volumes_parse(fd, true, sync, paths, n, size);
    for (size_t i = 0; rc == 0 && i < *n && !*found; i++)
        if (strcmp((*paths)[i], canon) == 0) {
            *index = (uint32_t)(i + 1);
            *found = true;
        }
    if (rc || *found)
        return rc;
    if (*n + 1 >= MAX_VOLUMES)
        return TSDB_ERR_INVALID;
    const char *why = path_within(canon, root) || path_within(root, canon) ? "the database directory" : NULL;
    for (size_t i = 0; !why && i < *n; i++)
        if (path_within(canon, (*paths)[i]) || path_within((*paths)[i], canon))
            why = (*paths)[i];
    if (why) {
        fprintf(stderr, "tsdb: volume %s is inside or contains %s: not added\n", canon, why);
        rc = TSDB_ERR_INVALID;
    }
    return rc;
}

/* The directory holding canon, synced, so that its entry is on disk before a
 * VOLUMES line names it (a line without its directory fails every open). */
static int sync_parent(const char *canon)
{
    char parent[PATH_MAX];
    size_t n = (size_t)(strrchr(canon, '/') - canon);
    snprintf(parent, sizeof parent, "%.*s", (int)(n ? n : 1), canon);
    int fd = open(parent, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    int rc = fd < 0 || tsdb_fsync(fd) != 0 ? TSDB_ERR_IO : 0;
    if (fd >= 0)
        close(fd);
    return rc;
}

/* The volume number the META of the directory at canon records, -1 without one (no META yet, or no number). */
static long dir_meta_volume(const char *canon)
{
    int fd = open(canon, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    char *txt;
    size_t len;
    long v = -1;
    if (read_file_all(fd, "META", &txt, &len) == 0) {
        v = meta_volume(txt);
        free(txt);
    }
    close(fd);
    return v;
}

/* 1: a and b are one directory (an NFS export mounted twice, a bind mount, a rename), 0: not, -1: cannot tell. */
static int same_dir(const char *a, const char *b)
{
    struct stat sa, sb;
    if (stat(a, &sa) != 0 || stat(b, &sb) != 0)
        return -1;
    return sa.st_dev == sb.st_dev && sa.st_ino == sb.st_ino;
}

/* Refuses to add canon when it is volume k already under another path (line k, `as`): the add would write its own
 * number into META, and every later open would fail on the mismatch. A line k that is another directory means a
 * crashed add whose number was taken since, which may go on. */
static int volume_taken(const char *canon, long k, const char *as)
{
    int same = same_dir(as, canon);
    if (same == 0)
        return 0;
    if (same > 0)
        fprintf(stderr, "tsdb: volume %s is volume %ld already, as %s: not added\n", canon, k, as);
    else
        fprintf(stderr, "tsdb: volume %s: its META says it is volume %ld, which is %s, and that cannot be checked: "
                        "not added\n", canon, k, as);
    return TSDB_ERR_INVALID;
}

/* Adds volume `path` to the database whose root directory (canonical `root`,
 * identifier `id`) is open at dirfd. *index is its number; a path that already
 * is a volume gives that one's number and changes nothing. A failed append may
 * leave a torn line: with `fail` (a writer's root engine) that is fail-stop.
 *
 * The write lock on VOLUMES is held only to read the list and to append: the
 * new directory (mkdir, realpath, ROOT_ID and META with their fsyncs) is made
 * between, on a file system that may be slow or hung, while a running writer
 * waits for that lock under its create_lock. So META carries the number the
 * list had room for when it was read; when another add appended a line since,
 * META is written again with the next number. META, ROOT_ID and the parent's
 * entry are durable before the line names the directory. A directory prepared
 * for an add that then fails is the same as a crashed add, which a later add
 * takes over, unless its META names a line that is this very directory under
 * another path: then it is that volume already, and the add is refused. */
static int volume_add(int dirfd, const char *root, uint64_t id, const char *path, bool sync, eng *fail,
                      uint32_t *index)
{
    int rc = path_valid(path);
    if (rc)
        return rc;
    int fd = openat(dirfd, VOLUMES_FILE, O_RDWR | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    char **paths = NULL, canon[PATH_MAX];
    size_t n = 0;
    off_t size = 0;
    bool made = false, found = false, prepared = false;
    if (!(made = mkdir(path, 0755) == 0) && errno != EEXIST)
        rc = TSDB_ERR_IO;
    else if (!realpath(path, canon))
        rc = TSDB_ERR_IO;
    else if (path_valid(canon) != 0) /* a symlink to a name with a newline */
        rc = TSDB_ERR_INVALID;
    while (rc == 0) {
        long k = dir_meta_volume(canon); /* before the lock: the new directory's file system */
        if ((rc = volumes_lock(fd, F_WRLCK)) != 0)
            break;
        rc = volumes_place(fd, root, canon, sync, &paths, &n, &size, &found, index);
        size_t n0 = n;
        if (volumes_lock(fd, F_UNLCK) != 0 && rc == 0)
            rc = TSDB_ERR_IO;
        if (rc == 0 && !found && k >= 1 && (size_t)k <= n0)
            rc = volume_taken(canon, k, paths[k - 1]); /* lines never change: checked without the lock */
        paths_free(paths, n);
        paths = NULL;
        n = 0;
        if (rc || found)
            break;
        if (!prepared) { /* refused or not, nothing was written into the directory before this */
            if (sync) /* made here, or by an add that died before it could say so */
                rc = made ? sync_parent(canon) : ondisk_parent(canon, "parent@volume");
            if (rc == 0)
                rc = volume_dir_prepare(canon, id, sync);
            if (rc)
                break;
            prepared = true;
        }
        /* Nothing relies on this META until the line names the directory: an error fails just the call. */
        if ((rc = volume_meta_write(dirfd, canon, (uint32_t)(n0 + 1), sync)) != 0)
            break;
        if ((rc = volumes_lock(fd, F_WRLCK)) != 0) /* held until close */
            break;
        rc = volumes_place(fd, root, canon, sync, &paths, &n, &size, &found, index);
        if (rc == 0 && found && dir_meta_volume(canon) != (long)*index)
            rc = volume_meta_write(dirfd, canon, *index, sync); /* an add of this path came between: its number */
        if (rc || found)
            break;
        bool again = n != n0;
        for (size_t i = n0; i < n && rc == 0; i++) /* lines added meanwhile: one may be this directory */
            if (same_dir(paths[i], canon) != 0) {
                volume_meta_write(dirfd, canon, (uint32_t)(i + 1), sync); /* put back what that add wrote */
                rc = volume_taken(canon, (long)(i + 1), paths[i]);
            }
        if (rc || !again)
            break;
        paths_free(paths, n); /* write META again, with the number after the new lines */
        paths = NULL;
        n = 0;
        if (volumes_lock(fd, F_UNLCK) != 0)
            rc = TSDB_ERR_IO;
    }
    if (rc == 0 && !found) {
        char line[PATH_MAX + 16];
        size_t len = strlen(canon);
        int w = snprintf(line, sizeof line, "%08x %s\n", vol_check(canon, len, n + 1), canon);
        ssize_t wr = write(fd, line, (size_t)w);
        bool ok = wr == w && (!sync || tsdb_fdatasync(fd) == 0);
        if (!ok) {
            int err = wr >= 0 && wr != w ? ENOSPC : errno;
            if (fail)
                eng_fail(fail, "append to " VOLUMES_FILE, err);
            rc = TSDB_ERR_IO;
        }
        if (rc == 0)
            *index = (uint32_t)(n + 1);
    }
    if (rc == 0 && sync) /* the file may be new, made by this add or by one that died before this sync */
        rc = fail ? eng_sync_dir(fail, VOLUMES_FILE) : ondisk_dir(dirfd, "dir-of-VOLUMES@add");
    if (rc && made)
        rmdir(path); /* refused: leave nothing behind (fails if files were written) */
    close(fd); /* and the lock */
    paths_free(paths, n);
    return rc;
}

static int vols_grow(tsdb *t)
{
    if (t->nvols < t->vols_cap)
        return 0;
    size_t cap = t->vols_cap ? t->vols_cap * 2 : 8;
    eng **v = realloc(t->vols, cap * sizeof *v);
    if (!v)
        return TSDB_ERR_NOMEM;
    t->vols = v;
    char **p = realloc(t->paths, cap * sizeof *p);
    if (!p)
        return TSDB_ERR_NOMEM;
    t->paths = p;
    if (t->cluster) {
        char **c = realloc(t->cnames, cap * sizeof *c);
        if (!c)
            return TSDB_ERR_NOMEM;
        t->cnames = c;
        uint8_t *r = realloc(t->crole, cap);
        if (!r)
            return TSDB_ERR_NOMEM;
        t->crole = r;
        memset(t->cnames + t->vols_cap, 0, (cap - t->vols_cap) * sizeof *c);
        memset(t->crole + t->vols_cap, 0, cap - t->vols_cap);
    }
    memset(t->vols + t->vols_cap, 0, (cap - t->vols_cap) * sizeof *v);
    memset(t->paths + t->vols_cap, 0, (cap - t->vols_cap) * sizeof *p);
    t->vols_cap = cap;
    return 0;
}

/* The checks an open makes of a volume's directory before the engine touches it: ROOT_ID names this database, and
 * META says the volume is number `index` (a directory without either is not this volume: a bare mount point, an
 * export that did not come back). tsdb_volume_reopen runs them too, before anything of the directory is repaired
 * or written. *meta_bad (when given): META names another number, or is missing. */
static int volume_dir_check(tsdb *t, const char *path, uint32_t index, bool *meta_bad)
{
    if (meta_bad)
        *meta_bad = false;
    int fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    char *txt;
    size_t len;
    int rc = read_file_all(fd, ROOT_ID_FILE, &txt, &len); /* on the disk since before the line that names the volume (volume_add) */
    if (rc == 0) {
        rc = strtoull(txt, NULL, 16) == t->id ? 0 : TSDB_ERR_INVALID; /* a volume of another database */
        free(txt);
    }
    if (rc == 0 && (rc = meta_check(fd, path, index)) == TSDB_ERR_CORRUPT && meta_bad)
        *meta_bad = true;
    close(fd);
    return rc;
}

/* A volume is brought to the root's state by its writer's open, before its WAL replay (feed.c): the wish for the
 * next eng_open_sched on this thread, which takes it as its first statement. */
static void volume_feed_want(tsdb *t)
{
    feed_opts fo;
    memset(&fo, 0, sizeof fo);
    pthread_rwlock_rdlock(&t->lock);
    eng *root = t->vols[0];
    bool on = atomic_load(&root->feed_on);
    if (on) {
        pthread_mutex_lock(&root->feed_lock);
        fo = (feed_opts){root->feed.retention_s, root->feed.max_bytes, root->feed.min_free_pct};
        pthread_mutex_unlock(&root->feed_lock);
    }
    pthread_rwlock_unlock(&t->lock);
    eng_set_open_feed_want(on ? 1 : 0, on ? &fo : NULL);
}
static void opts_with_tenants(tsdb *t, tsdb_options *o, tlist **hold, uint32_t *gen);
static void tenants_catch_up(tsdb *t, eng *e, uint32_t gen);

/* Opens volume `index` (line `index` of VOLUMES) at `path` (canonical, with our ROOT_ID) and lists it. Called
 * without t->lock: the open reads the volume's files, and a volume on a file system that hangs must not hold up
 * the lookups and creations in the volumes already open, which take the lock for reading. Callers open in line
 * order, one at a time (a writer under create_lock, a follower under layout_lock). Should two ever open one volume
 * at once, the first to list it wins and the other closes its copy. *meta_bad (when given): the open failed because
 * the volume's META names another number. */
static int volume_open(tsdb *t, const char *path, uint32_t index, bool *meta_bad)
{
    if (meta_bad)
        *meta_bad = false;
    pthread_rwlock_rdlock(&t->lock);
    bool listed = index < t->nvols;
    pthread_rwlock_unlock(&t->lock);
    if (listed)
        return 0;
    int rc = volume_dir_check(t, path, index, meta_bad); /* before the engine */
    if (rc)
        return rc;
    eng *e;
    tsdb_options o;
    tlist *hold;
    uint32_t tlgen;
    if (!t->opt.read_only)
        volume_feed_want(t); /* the wish is taken by the next eng_open_sched of this thread */
    opts_with_tenants(t, &o, &hold, &tlgen);
    tier_want(t->tier, index);
    rc = eng_open_sched(path, &o, t->sched, &e);
    tier_want(NULL, 0);
    tlist_unref(hold);
    if (rc != 0)
        return rc;
    pthread_mutex_lock(&t->set_mu); /* from the catch-up to the listing: a set in between would miss this volume */
    tenants_catch_up(t, e, tlgen);
    bool need_seed =
        !t->opt.read_only && !t->opt.follow && index > 0 && atomic_load(&e->feed_on) && !eng_jr(e) && !e->rp;
    if (need_seed) {
        /* F4: serialize with slot CREATE/DROP and seed ALL_VOLUMES slots BEFORE publishing `e` in t->vols,
         * so no write or live feed reader can observe the volume before FEED.seeded == 1. */
        feedslot_op_lock();
        eng *root = feed_volume_ref(t, 0);
        if (root) {
            rc = feedslot_seed_volume(root, e);
            feed_volume_unref(&root);
        }
    }
    char *p = rc == 0 ? strdup(path) : NULL;
    if (rc == 0 && !p)
        rc = TSDB_ERR_NOMEM;
    listed = false;
    pthread_rwlock_wrlock(&t->lock);
    if (rc == 0 && t->nvols == index && (rc = vols_grow(t)) == 0) {
        e->wait_fn = t->wait_fn; /* before anyone can write to it */
        e->wait_ctx = t->wait_ctx;
        e->test_precommit = t->test_precommit;
        e->test_precommit_arg = t->test_precommit_arg;
        t->vols[t->nvols] = e;
        t->paths[t->nvols] = p;
        t->nvols++;
        listed = true;
    } else if (rc == 0 && t->nvols < index) {
        rc = TSDB_ERR_INVALID; /* callers open in line order: never */
    }
    pthread_rwlock_unlock(&t->lock);
    if (need_seed)
        feedslot_op_unlock();
    pthread_mutex_unlock(&t->set_mu);
    if (!listed) { /* another thread listed it first, or we failed */
        eng_close(e);
        free(p);
    }
    return rc;
}

/* Reads the VOLUMES lines beyond what we have (followers call this
 * again to catch up with the writer, under layout_lock). Caller holds no t->lock: volume_open lists each volume
 * under it. */
static int load_layout(tsdb *t)
{
    bool writer = !t->opt.read_only;
    char *txt;
    size_t len;
    int rc = writer && t->opt.fsync ? ondisk_name(t->dirfd, VOLUMES_FILE, "VOLUMES") : 0;
    if (rc)
        return rc;
    rc = read_file_all(t->dirfd, VOLUMES_FILE, &txt, &len);
    if (rc == TSDB_ERR_NOTFOUND)
        rc = 0; /* no extra volumes */
    else if (rc)
        return rc;
    /* Lines are appended whole, one write and an fdatasync each, under the lock: only the last can be torn, and a
     * torn append holds no newline (its own is its last byte). So the tail after the good lines is cut only when it
     * has no newline at all; a line that ends in one and fails its check is damage (a NUL, a flipped bit, a newline
     * lost between two lines), whatever follows it: cutting there would drop the volumes from it on and hand their
     * numbers, which ids carry, to the next adds. Readers cannot cut, but fail on damage just as well. */
    size_t line_no = 0, good_end = 0;
    for (char *line = txt, *next; rc == 0 && line < txt + len; line = next) {
        next = memchr(line, '\n', len - (size_t)(line - txt));
        if (!next)
            break; /* still being written, or torn */
        *next++ = '\0';
        if (!vol_line_ok(line, (size_t)(next - 1 - line), line_no + 1)) {
            fprintf(stderr, "tsdb: %s: line %zu is damaged (not a torn append: it ends in a newline): the open "
                    "fails\n", VOLUMES_FILE, line_no + 1);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        good_end = (size_t)(next - txt);
        rc = volume_open(t, line + 9, (uint32_t)++line_no, NULL); /* nothing to do when already open */
    }
    size_t vols_cut = SIZE_MAX, vols_len = len;
    if (rc == 0 && writer && good_end < len)
        vols_cut = good_end;
    free(txt);
    if (rc)
        return rc;
    return vols_cut == SIZE_MAX ? 0 : cut_tail(t, VOLUMES_FILE, vols_cut, vols_len);
}

/* ------------------------------------------------------------- open/close */

/* The options an engine of this handle is opened with: the handle's own, and the tenant list as it is now (a copy of
 * the strings is made by the open; `hold` keeps them until then). */
static void opts_with_tenants(tsdb *t, tsdb_options *o, tlist **hold, uint32_t *gen)
{
    pthread_mutex_lock(&t->tl_mu);
    *hold = tlist_ref(t->tl);
    *gen = t->tlgen;
    pthread_mutex_unlock(&t->tl_mu);
    *o = t->opt;
    o->tenants = *hold ? (const char *const *)(*hold)->s : NULL;
    o->ntenants = *hold ? (*hold)->n : 0;
}

/* A list set while the engine was opening is not in its options: give it that one now. */
static void tenants_catch_up(tsdb *t, eng *e, uint32_t gen)
{
    pthread_mutex_lock(&t->tl_mu);
    tlist *cur = tlist_ref(t->tl);
    bool moved = t->tlgen != gen;
    pthread_mutex_unlock(&t->tl_mu);
    if (moved && cur)
        eng_set_tenants(e, (const char *const *)cur->s, cur->n);
    tlist_unref(cur);
}


int tsdb_open(const char *dir, const tsdb_options *opts, tsdb **out)
{
    *out = NULL;
    tsdb *t = calloc(1, sizeof *t);
    if (!t)
        return TSDB_ERR_NOMEM;
    if (opts)
        t->opt = *opts;
    else
        tsdb_options_init(&t->opt);
    if (t->opt.follow)
        t->opt.read_only = 1;
    pthread_mutex_init(&t->tl_mu, NULL);
    pthread_mutex_init(&t->set_mu, NULL);
    t->tlgen = 1;
    if (t->opt.stats >= 0 && tlist_make(t->opt.tenants, t->opt.ntenants, &t->tl) != 0)
        t->tl = NULL; /* more prefixes than a process can number: none are used */
    t->opt.tenants = NULL; /* the caller's strings are not ours past this call: engines get the list from tl */
    t->opt.ntenants = 0;
    pthread_rwlock_init(&t->lock, NULL);
    pthread_mutex_init(&t->create_lock, NULL);
    pthread_mutex_init(&t->layout_lock, NULL);
    pthread_mutex_init(&t->name_mu, NULL);
    pthread_mutex_init(&t->kept_mu, NULL);
    pthread_cond_init(&t->name_cv, NULL);
    t->dirfd = -1;
    if (t->opt.stats >= 0)
        t->reg = qreg_new(); /* NULL when out of memory: queries then go uncounted */
    t->sched = sched_new(t->opt.query_threads, t->opt.request_threads);
    if (!t->sched) {
        tsdb_close(t);
        return TSDB_ERR_NOMEM;
    }
    /* an existing database directory must be one (META says volume 0), not a volume of one: checked before its
     * engine replays or writes anything there */
    int rc = 0, mfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (mfd >= 0 && faccessat(mfd, "META", F_OK, AT_SYMLINK_NOFOLLOW) == 0 && meta_version_ok(mfd))
        rc = meta_check(mfd, dir, 0);
    if (mfd >= 0)
        close(mfd);
    if (rc == 0)
        rc = tier_open(dir, &t->opt, &t->tier); /* R7/R15: TIERS or TSDB_TEST_TIER, before any engine opens */
    if (rc) {
        tsdb_close(t);
        return rc;
    }
    eng *root;
    tsdb_options o;
    tlist *hold;
    uint32_t tlgen;
    opts_with_tenants(t, &o, &hold, &tlgen);
    tier_want(t->tier, 0);
    rc = eng_open_sched(dir, &o, t->sched, &root); /* creates the directory for a writer */
    tier_want(NULL, 0);
    tlist_unref(hold);
    if (rc) {
        tsdb_close(t);
        return rc;
    }
    char canon[PATH_MAX];
    t->dir = strdup(realpath(dir, canon) ? canon : dir);
    t->dirfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    t->vols = calloc(8, sizeof *t->vols);
    t->paths = calloc(8, sizeof *t->paths);
    t->vols_cap = 8;
    if (!t->dir || t->dirfd < 0 || !t->vols || !t->paths) {
        eng_close(root);
        tsdb_close(t);
        return TSDB_ERR_IO;
    }
    t->vols[0] = root;
    t->paths[0] = strdup(t->dir);
    t->nvols = 1;

    rc = id_read(t->dirfd, !t->opt.read_only && t->opt.fsync, "ID", &t->id);
    if (rc == TSDB_ERR_CORRUPT) {
        /* An add of a volume reads ID, whole and on the disk, before it appends a line: without a line nothing holds the number
         * yet, and this is a first open that died while it wrote it. It is written again. */
        struct stat st;
        if (fstatat(t->dirfd, VOLUMES_FILE, &st, 0) == 0 ? st.st_size > 0 : errno != ENOENT)
            fprintf(stderr, "tsdb: %s/%s holds no number (16 hex digits), but the database has volumes: it is damaged, and the open "
                    "fails. The file %s in the directory of any of its volumes is a copy of it\n", t->dir, ID_FILE, ROOT_ID_FILE);
        else
            rc = t->opt.read_only || unlinkat(t->dirfd, ID_FILE, 0) == 0 ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    if (rc == TSDB_ERR_NOTFOUND && !t->opt.read_only) {
        if (getrandom(&t->id, sizeof t->id, 0) != sizeof t->id)
            t->id = (uint64_t)time(NULL) ^ ((uint64_t)getpid() << 32);
        char buf[32];
        int n = snprintf(buf, sizeof buf, "%016" PRIx64 "\n", t->id);
        rc = append_file(t->dirfd, ID_FILE, buf, (size_t)n, t->opt.fsync);
    } else if (rc == TSDB_ERR_NOTFOUND) {
        rc = 0; /* read only, written by an older version or cut short in its first open: no volumes */
    }
    /* a writer may cut a torn tail of VOLUMES or TIERS: always under VOLUMES's OFD write lock (never while
     * tsdb-cli appends a volume or a tier store). Create VOLUMES only if TIERS exists without one. */
    int vfd = -1;
    if (rc == 0 && !t->opt.read_only) {
        vfd = openat(t->dirfd, VOLUMES_FILE, O_RDWR | O_CLOEXEC);
        if (vfd < 0 && errno == ENOENT && faccessat(t->dirfd, TIERS_FILE, F_OK, AT_SYMLINK_NOFOLLOW) == 0)
            vfd = openat(t->dirfd, VOLUMES_FILE, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (vfd < 0 && errno != ENOENT)
            rc = TSDB_ERR_IO;
    }
    if (rc == 0 && vfd >= 0)
        rc = volumes_lock(vfd, F_WRLCK);
    if (rc == 0)
        rc = load_layout(t);
    /* Load TIERS BEFORE reading db_id so an unlocked read-only open can never observe a newly appended TIERS
     * store without the db_id that was durably written to root META before it. Only cut torn tails when holding
     * VOLUMES's write lock (vfd >= 0). */
    size_t tier_stores = 0;
    if (rc == 0) {
        tiers_view tv;
        rc = tiers_load(t->dirfd, vfd >= 0, !t->opt.read_only && t->opt.fsync, &tv);
        if (rc == 0) {
            tier_stores = tv.nstores;
            tiers_view_free(&tv);
        }
    }
    if (rc == 0) {
        int drc = tiers_db_id_read(t->dirfd, &t->has_db_id, t->db_id);
        if (drc != 0 && drc != TSDB_ERR_NOTFOUND)
            rc = drc;
    }
    if (rc == 0 && tier_stores > 0 && !t->has_db_id) {
        fprintf(stderr, "tsdb: %s: %s lists %zu store(s) but root META has no db_id=: the open fails\n", t->dir,
                TIERS_FILE, tier_stores);
        rc = TSDB_ERR_CORRUPT;
    }
    struct stat vst;
    if (rc == 0 && vfd >= 0 && fstat(vfd, &vst) == 0)
        t->vols_seen = stamp_of(&vst); /* after a cut: what load_layout read */
    if (vfd >= 0)
        close(vfd);
    if (rc) {
        tsdb_close(t);
        return rc;
    }
    *out = t;
    return 0;
}

/* What a halted engine holds in memory and the storage may not have (ha.md 15.5 step 3): the names, then the rows, back in
 * their own segments. Nothing here changes what the engine knows, so it can be done again. */
static int volume_save(eng *old, const char *path, tsdb_volume_report *rep)
{
    old->saved = false;
    int rc = wal_verify_tail(old, path);
    if (rc == 1) {
        rep->wal_mismatch = 1;
        rc = 0;
    }
    /* The names before the rows: a log that names a series SERIES lacks does not open, and a server that dies between
     * the two would leave exactly that. */
    const bool late = eng_test_mutant == MUT_RELOG_LATEDICTS;
    if (rc == 0 && !late)
        rc = reval_dicts(old, path, &rep->series_repaired, &rep->states_repaired);
    /* async WAL: rows past wal_durable were acknowledged and exist only in memory, and the tail of the log matches
     * whatever the storage did: the open would drop them. Always carry them over. And once an attempt has begun to write
     * the log again, every later one does, matching tail or not: what the last one left may count (RELOG) and be damaged. */
    if (rc == 0 && (rep->wal_mismatch || (old->wal_enabled && old->opt.wal_sync_ms > 0) ||
                    (old->relogging && eng_test_mutant != MUT_RELOG_ONCE))) {
        old->relogging = true;
        rc = wal_relog(old, path, &rep->relogged_rows);
    }
    if (rc == 0 && late)
        rc = reval_dicts(old, path, &rep->series_repaired, &rep->states_repaired);
    old->saved = rc == 0;
    return rc;
}

bool eng_test_close_nosave;

/* A volume whose reopen failed is closed for good: what the attempt had not yet written goes into the log now, for the
 * next open. It cannot be flushed into parts: the attempt may have made parts of the same rows already. */
static int volume_save_last(tsdb *t, uint32_t vol)
{
    eng *e = t->vols[vol];
    if (!e || !atomic_load(&e->halted) || e->saved || eng_jr(e) || eng_test_mutant == MUT_HALT_NOSAVE ||
        eng_test_close_nosave)
        return 0;
    tsdb_volume_report rep;
    memset(&rep, 0, sizeof rep);
    int rc = vol ? volume_dir_check(t, t->paths[vol], vol, NULL) : 0; /* the root has no ROOT_ID (only tests halt it) */
    if (rc == 0)
        rc = volume_save(e, t->paths[vol], &rep);
    if (rc)
        fprintf(stderr, "tsdb: %s: closed after it could not be opened again, and what its memory held could not be written "
                        "(%s): the last writes may be missing\n", t->paths[vol], tsdb_strerror(rc));
    return rc;
}

int tsdb_close(tsdb *t)
{
    if (!t)
        return 0;
    int rc = 0;
    tier_quiesce(t->tier); /* R7: no settle runs on an engine being closed */
    for (size_t i = 0; i < t->nvols; i++) {
        int r = volume_save_last(t, (uint32_t)i);
        rc = rc ? rc : r;
    }
    for (size_t i = 0; i < t->nvols; i++) {
        int r = eng_close(t->vols[i]);
        rc = rc ? rc : r;
        free(t->paths[i]);
    }
    tier_put(t->tier); /* the engines gave theirs back; a retired engine still kept by a cut gives its own later */
    sched_free(t->sched); /* after the volumes: none of them runs a query now */
    qreg_close(t->reg);   /* threads that still hold a block keep the registry alive until they exit */
    tlist_unref(t->tl);
    pthread_mutex_destroy(&t->tl_mu);
    pthread_mutex_destroy(&t->set_mu);
    for (size_t i = 0; t->cnames && i < t->vols_cap; i++)
        free(t->cnames[i]);
    free(t->cnames);
    free(t->crole);
    free(t->vols);
    free(t->paths);
    free(t->meta_bad_path);
    free(t->dir);
    if (t->dirfd >= 0)
        close(t->dirfd);
    pthread_rwlock_destroy(&t->lock);
    pthread_mutex_destroy(&t->create_lock);
    pthread_mutex_destroy(&t->layout_lock);
    pthread_mutex_destroy(&t->name_mu);
    pthread_mutex_destroy(&t->kept_mu);
    pthread_cond_destroy(&t->name_cv);
    free(t->names_held);
    for (size_t i = 0; i < t->nkept; i++)
        free(t->kept_names[i]);
    free(t->kept_names);
    free(t);
    return rc;
}

/* ---------------------------------------------------------------- series */

/* The volume field of an id: -1 when no volume can have it (bits 48-63 set, or a zero field: a truncated id). */
static int64_t sid_volume(tsdb_sid id) { return id >> 48 || !(id >> 32) ? -1 : (int64_t)(id >> 32) - 1; }

/* References on an engine (ha.md 15.5 step 2). A caller that holds an `eng` outside t->lock holds a reference, so a
 * volume that is recovered (its engine replaced by a fresh open of the directory) is replaced only after every call
 * inside the old engine has returned: a late write of a stuck request lands before anything new is admitted. A
 * reference is taken under the read lock and refused once the engine is quiesced, which is set under the write lock:
 * so after tsdb_volume_quiesce returns, the count only falls. `route` and the loops over the volumes give theirs
 * back with EREF (a cleanup) or eng_unref. */
/* Whether a call is refused on the volume (TSDB_ERR_UNAVAILABLE): it is quiesced, or a settle's digest found it
 * DIVERGED (src/eckeep.h, D5; the digest thread sets it with no handle, so it is a flag of its own, read here). */
static bool eng_refused(eng *e)
{
    return atomic_load_explicit(&e->quiesced, memory_order_acquire) ||
           atomic_load_explicit(&e->diverged, memory_order_acquire);
}

static pthread_mutex_t idle_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t idle_cv;
static pthread_once_t idle_cv_once = PTHREAD_ONCE_INIT;
static void idle_cv_init(void) { tsdb_cond_init_mono(&idle_cv); }
static pthread_cond_t *idle_cv_get(void)
{
    pthread_once(&idle_cv_once, idle_cv_init);
    return &idle_cv;
}

static eng *eng_ref(eng *e)
{
    atomic_fetch_add_explicit(&e->refs, 1, memory_order_acq_rel);
    return e;
}

static void eng_unref(eng **ep)
{
    eng *e = *ep;
    if (e && atomic_fetch_sub_explicit(&e->refs, 1, memory_order_acq_rel) == 1 &&
        atomic_load_explicit(&e->quiesced, memory_order_acquire)) {
        pthread_mutex_lock(&idle_mu); /* a recovery waits for the count to reach 0 */
        pthread_cond_broadcast(idle_cv_get());
        pthread_mutex_unlock(&idle_mu);
    }
    *ep = NULL;
}
#define EREF __attribute__((cleanup(eng_unref)))

/* A request's cut (tsdb_query_multi) holds parts of an engine until the request ends: part_unref of an obsolete part
 * unlinks through the engine's directory, and cut_get tells engines by address. That is not a reference in `refs`:
 * a multi call stuck in another volume (an NFS server away for hours) must not keep this volume from being recovered.
 * tsdb_volume_reopen swaps the engine in without waiting for cuts and leaves the retired one to the drop of the
 * last cut. Taken by a series that runs inside the engine (it holds a reference), so the engine cannot be freed. */
/* names stay valid until tsdb_close */
static void eng_retire_now_t(tsdb *t, eng *old)
{
    eng_retire(old, &t->kept_mu, &t->kept_names, &t->nkept, &t->capkept);
}

static void eng_retire_now(eng *old)
{
    tsdb *t = old->retire_owner;
    atomic_fetch_sub_explicit(&t->ndeferred, 1, memory_order_relaxed);
    eng_retire_now_t(t, old);
}

void eng_cut_hold(eng *e)
{
    pthread_mutex_lock(&idle_mu);
    e->crefs++;
    pthread_mutex_unlock(&idle_mu);
}

void eng_cut_drop(eng *e)
{
    pthread_mutex_lock(&idle_mu); /* e is not touched after this unlock unless this drop was the one to retire it */
    bool retire = --e->crefs == 0 && e->retire_deferred;
    e->retire_deferred = false;
    pthread_mutex_unlock(&idle_mu);
    if (retire)
        eng_retire_now(e);
}

/* A name, type or class lookup (route_meta) is counted apart: it answers from the dictionaries, which a recovery does
 * not change before it swaps the engine, so tsdb_volume_idle does not wait for it (a steady stream of lookups kept
 * `refs` above 0 for as long as clients asked: recovery starved). Only the free of the old engine waits for
 * `mrefs`, after the swap, when no new lookup can reach it. */
static eng *eng_ref_meta(eng *e)
{
    atomic_fetch_add_explicit(&e->mrefs, 1, memory_order_acq_rel);
    return e;
}

static void eng_unref_meta(eng **ep)
{
    eng *e = *ep;
    if (e && atomic_fetch_sub_explicit(&e->mrefs, 1, memory_order_acq_rel) == 1 &&
        atomic_load_explicit(&e->quiesced, memory_order_acquire)) {
        pthread_mutex_lock(&idle_mu);
        pthread_cond_broadcast(idle_cv_get());
        pthread_mutex_unlock(&idle_mu);
    }
    *ep = NULL;
}
#define EREFM __attribute__((cleanup(eng_unref_meta)))

/* Why the last route of this thread failed, when it was not that the id does not exist: 0 or TSDB_ERR_UNAVAILABLE */
static __thread int route_rc;
static int route_fail(int dflt) { return route_rc ? route_rc : dflt; }

static bool route_now(tsdb *t, tsdb_sid id, eng **e, uint32_t *local, bool live, bool write)
{
    int64_t v = sid_volume(id);
    if (v < 0)
        return false;
    pthread_rwlock_rdlock(&t->lock);
    bool ok = (size_t)v < t->nvols;
    if (ok && !t->vols[v]) { /* a cluster volume this server does not hold (or no volume) */
        route_rc = t->cluster && t->cnames[v] ? TSDB_ERR_UNAVAILABLE : 0;
        ok = false;
    } else if (ok && live && eng_refused(t->vols[v])) {
        route_rc = TSDB_ERR_UNAVAILABLE;
        ok = false;
    } else if (ok) {
        ok = TSDB_SID_LOCAL(id) < eng_series_count(t->vols[v]);
        if (ok && live && write && tierfill_is_full(t->vols[v])) {
            tierfill_note_refusal(t->vols[v], (uint32_t)v);
            route_rc = TSDB_ERR_UNAVAILABLE;
            ok = false;
        }
    }
    if (ok) {
        *e = live ? eng_ref(t->vols[v]) : eng_ref_meta(t->vols[v]);
        *local = TSDB_SID_LOCAL(id);
    }
    pthread_rwlock_unlock(&t->lock);
    return ok;
}

/* The engine of volume v, NULL beyond the volumes (followers: after reading VOLUMES again when it changed). The
 * opens of new volumes take layout_lock, so of the threads that want one (tsdbd's workers) one opens it and the
 * others wait for it and find it listed; the volumes already open are found without it. */
static eng *volume_at(tsdb *t, size_t v, bool reload)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e = v < t->nvols ? t->vols[v] : NULL;
    pthread_rwlock_unlock(&t->lock);
    if (e || !reload)
        return e;
    pthread_mutex_lock(&t->layout_lock);
    struct stat st;
    if (fstatat(t->dirfd, VOLUMES_FILE, &st, 0) == 0) { /* stamped before the read: a later change is seen */
        pthread_rwlock_rdlock(&t->lock);
        e = v < t->nvols ? t->vols[v] : NULL; /* opened while we waited */
        bool changed = !stamp_same(&t->vols_seen, &st);
        pthread_rwlock_unlock(&t->lock);
        if (!e && changed) {
            int rc = load_layout(t); /* opens new volumes outside t->lock: one may be on a hung file system */
            pthread_rwlock_wrlock(&t->lock);
            if (rc == 0)
                t->vols_seen = stamp_of(&st);
            e = v < t->nvols ? t->vols[v] : NULL;
            pthread_rwlock_unlock(&t->lock);
        }
    }
    pthread_mutex_unlock(&t->layout_lock);
    return e;
}

/* Routes an id: its volume and local id, by its bits. A follower may be asked about a series or a volume its
 * writer created a moment ago, with no rows yet (nothing in MANIFEST or the WAL names it): it reads VOLUMES or
 * that volume's SERIES again when the file grew, and then the volume's parts, which may hold the series' rows. */
static bool route_opt(tsdb *t, tsdb_sid id, eng **e, uint32_t *local, bool live, bool write)
{
    route_rc = 0;
    tierfill_clear_last_refused();
    partcap_clear_last_refused();
    if (route_now(t, id, e, local, live, write))
        return true;
    int64_t v = sid_volume(id);
    if (!t->opt.read_only || v < 0)
        return false;
    eng *ve = volume_at(t, (size_t)v, true);
    if (!ve)
        return false;
    /* An error is for the refresh to report (follow_refresh): the records before the one that failed are loaded,
     * and the id may be among them. */
    (void)eng_series_reload(ve);
    if (!route_now(t, id, e, local, live, write))
        return false;
    eng_refresh(ve);
    return true;
}

/* The engine of a series for a call that reads or deletes (refused while quiesced/diverged), `route_write` for inserts,
 * appends and replaces (also refused when a tiered volume is FULL before ENOSPC, D7), `route_meta` for the
 * dictionaries (names, types, classes: stay available, from the engine in place), `route_q` for the queries, which
 * answer an unknown series with nothing but must not answer a quiesced one that way. */
static bool route(tsdb *t, tsdb_sid id, eng **e, uint32_t *local) { return route_opt(t, id, e, local, true, false); }
static bool route_write(tsdb *t, tsdb_sid id, eng **e, uint32_t *local) { return route_opt(t, id, e, local, true, true); }
static bool route_meta(tsdb *t, tsdb_sid id, eng **e, uint32_t *local) { return route_opt(t, id, e, local, false, false); }

__thread route_cache *cur_route;

void route_cache_release(route_cache *rc)
{
    if (!rc)
        return;
    if (rc->e)
        eng_unref(&rc->e);
    rc->cut = NULL;
    rc->cuts = NULL;
}

typedef struct eroute {
    eng *e;
    bool own;
} eroute;

static void eroute_put(eroute *er)
{
    if (!er->e)
        return;
    if (er->own)
        eng_unref(&er->e);
    else {
        cur_route->depth--;
        er->e = NULL;
    }
}
#define EROUTE __attribute__((cleanup(eroute_put)))

static bool route_q(tsdb *t, tsdb_sid id, eroute *er, uint32_t *local, int *rc)
{
    route_cache *cache = cur_route;
    int64_t v = sid_volume(id);
    if (cache && cache->t == t && v >= 0) {
        if (cache->e && cache->vol == (uint32_t)v && !eng_refused(cache->e)) {
            uint32_t loc = TSDB_SID_LOCAL(id);
            if (loc < eng_series_count(cache->e)) {
                er->e = cache->e;
                er->own = false;
                cache->depth++;
                *local = loc;
                return true;
            }
        }
        if (cache->depth == 0)
            route_cache_release(cache);
    }
    eng *e = NULL;
    bool ok = route_opt(t, id, &e, local, true, false);
    if (!ok) {
        if (route_rc)
            *rc = route_rc;
        return false;
    }
    if (cache && cache->t == t && cache->depth == 0 && v >= 0) {
        if (cache->e)
            route_cache_release(cache);
        cache->e = e;
        cache->vol = (uint32_t)v;
        cache->cut = NULL;
        cache->cuts = NULL;
        cache->depth = 1;
        er->e = e;
        er->own = false;
    } else {
        er->e = e;
        er->own = true;
    }
    return true;
}

/* A follower asked for a name its writer may have created a moment ago: SERIES of the volumes from `from` on,
 * each read only when it grew, without the write lock on the volume list. Returns how many volumes it read. */
static size_t reload_series(tsdb *t, size_t from)
{
    eng *e;
    size_t v = from;
    for (; (e = volume_at(t, v, false)) != NULL; v++)
        eng_series_reload(e);
    return v;
}

/* Finds name in the volumes' own dictionaries, always in volume order, so every call (tsdb_series,
 * tsdb_series_at with any path, tsdb_series_lookup) gives the same id. Names are unique in the whole database, but
 * a name in two volumes (a SERIES copied or edited by hand, damage) would otherwise get a different id from each
 * path asked for. When `hint` (the volume a creation names) comes after the volume the name was found in, it is
 * probed too, and a duplicate found there is reported, once per open.
 * A cluster volume whose engine is being swapped (a promotion, a demotion) has no engine in the table for a moment:
 * the name may be in it, so the answer is UNAVAILABLE, never NOTFOUND (a client would take the series for missing and
 * create it) and never a later volume's series of the same name. */
static int lookup_from(tsdb *t, const char *name, size_t hint, tsdb_sid *id)
{
    pthread_rwlock_rdlock(&t->lock);
    int rc = TSDB_ERR_NOTFOUND;
    size_t n = t->nvols, v;
    uint32_t local, other;
    for (v = 0; v < n && rc == TSDB_ERR_NOTFOUND; v++) {
        if (t->vols[v])
            rc = eng_series_lookup(t->vols[v], name, &local);
        else if (t->cluster && t->crole[v] == CVOL_SWAP)
            rc = TSDB_ERR_UNAVAILABLE;
        if (rc == 0)
            *id = TSDB_SID(v, local);
    }
    if (rc == 0 && hint >= v && hint < n && t->vols[hint] && eng_series_lookup(t->vols[hint], name, &other) == 0 &&
        !atomic_exchange(&t->dup_logged, true))
        fprintf(stderr, "tsdb: series \"%.200s\" is in volume %zu and in volume %zu; volume %zu's is used\n", name,
                v - 1, hint, v - 1);
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

int tsdb_series_lookup(tsdb *t, const char *name, tsdb_sid *id)
{
    if (!name || !*name)
        return TSDB_ERR_NOTFOUND;
    int rc = lookup_from(t, name, 0, id);
    if (rc == TSDB_ERR_NOTFOUND && t->opt.read_only) {
        /* The volumes open first: opening one added since may hang (its file system), and must not hide a name the
         * writer just created in one of these. */
        size_t n = reload_series(t, 0);
        rc = lookup_from(t, name, 0, id);
        if (rc == TSDB_ERR_NOTFOUND) {
            volume_at(t, SIZE_MAX, true); /* the volumes added since */
            reload_series(t, n);
            rc = lookup_from(t, name, 0, id);
        }
    }
    return rc == TSDB_ERR_INVALID ? TSDB_ERR_NOTFOUND : rc; /* a name too long to be one */
}

/* A writer opens the volumes added since it read VOLUMES (tsdb_volume_add_dir,
 * from tsdb-cli while tsdbd runs). Caller holds create_lock. */
static int reload_volumes(tsdb *t)
{
    int fd = openat(t->dirfd, VOLUMES_FILE, O_RDWR | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    char **paths = NULL;
    size_t n = 0;
    off_t size = -1;
    int rc = volumes_lock(fd, F_WRLCK); /* the writer cuts a torn tail, as at open */
    if (rc == 0)
        rc = volumes_parse(fd, true, t->opt.fsync, &paths, &n, &size);
    struct stat st = {0};
    if (size >= 0 && fstat(fd, &st) != 0) { /* after our cut, under the lock: what was parsed */
        rc = rc ? rc : TSDB_ERR_IO;
        size = -1;
    }
    close(fd);
    pthread_rwlock_rdlock(&t->lock);
    size_t open_vols = t->nvols; /* only we (create_lock) add volumes to a writer */
    for (size_t i = 0; rc == 0 && i + 1 < open_vols && i < n; i++)
        if (strcmp(paths[i], t->paths[i + 1]) != 0) {
            fprintf(stderr, "tsdb: %s: line %zu names %s, but volume %zu is %s\n", VOLUMES_FILE, i + 1, paths[i],
                    i + 1, t->paths[i + 1]);
            rc = TSDB_ERR_CORRUPT;
        }
    pthread_rwlock_unlock(&t->lock);
    if (rc == 0 && t->opt.fsync && n >= open_vols) /* the adder may have died before the file's name was durable */
        rc = ondisk_dir(t->dirfd, "dir-of-VOLUMES@reload");
    /* without the lock: a volume on a hung file system holds up only the requests that name it (create_lock) */
    bool meta_bad = false;
    size_t i = open_vols - 1;
    for (; rc == 0 && i < n; i++)
        if ((rc = volume_open(t, paths[i], (uint32_t)(i + 1), &meta_bad)) != 0)
            break;
    if (size >= 0 && (rc == 0 || rc == TSDB_ERR_CORRUPT)) { /* an I/O error is tried again */
        t->vols_seen = stamp_of(&st);
        t->vols_rc = rc;
        free(t->meta_bad_path);
        t->meta_bad_path = rc && meta_bad && i < n ? strdup(paths[i]) : NULL; /* NULL (no memory): kept as damage */
        t->meta_bad_index = (uint32_t)(i + 1);
    }
    paths_free(paths, n);
    return rc;
}

static bool volume_find(tsdb *t, const char *canon, uint32_t *vol)
{
    pthread_rwlock_rdlock(&t->lock);
    bool found = false;
    for (size_t v = 0; v < t->nvols && !found; v++)
        if (t->paths[v] && strcmp(t->paths[v], canon) == 0) {
            *vol = (uint32_t)v;
            found = true;
        }
    pthread_rwlock_unlock(&t->lock);
    return found;
}

/* Adds a volume to an open writer. Caller holds create_lock. */
static int volume_add_open(tsdb *t, const char *path, uint32_t *index)
{
    uint32_t idx = 0;
    int rc = volume_add(t->dirfd, t->dir, t->id, path, t->opt.fsync, t->vols[0], &idx);
    if (rc == 0)
        rc = reload_volumes(t); /* the lines before ours too, if tsdb-cli added some */
    if (rc == 0 && idx >= t->nvols)
        rc = TSDB_ERR_IO;
    if (rc == 0) {
        int64_t def = eng_retention_default(t->vols[0]);
        if (def > 0) {
            eng *e EREF = NULL;
            pthread_rwlock_rdlock(&t->lock);
            if (idx < t->nvols && t->vols[idx] && !eng_refused(t->vols[idx])) {
                e = t->vols[idx];
                eng_ref(e);
            }
            pthread_rwlock_unlock(&t->lock);
            if (e && e->ret_off == 0 && eng_retention_default(e) == 0)
                rc = eng_set_retention_all(e, def);
        }
    }
    if (rc == 0)
        *index = idx;
    return rc;
}

/* The volume a request names, as far as it can be found without create_lock:
 * as a string, then through realpath (a symlink to a volume). That touches the
 * file system at a path a client chose, which may hang (a dead NFS server), so
 * it must not hold up the creation of other series. 0: found, NOTFOUND: canon
 * (empty if realpath failed) is for volume_resolve. */
static int volume_lookup(tsdb *t, const char *path, char *norm, char *canon, uint32_t *vol)
{
    canon[0] = '\0';
    int rc = path_valid(path);
    if (rc)
        return rc;
    path_norm(path, norm);
    if (volume_find(t, norm, vol))
        return 0;
    if (!realpath(path, canon))
        canon[0] = '\0';
    return canon[0] && volume_find(t, canon, vol) ? 0 : TSDB_ERR_NOTFOUND;
}

/* The rest, under create_lock: a volume opened since the lookup, then the
 * lines added to VOLUMES since it was read; created only with create_volumes. */
static int volume_resolve(tsdb *t, const char *path, const char *norm, const char *canon, uint32_t *vol)
{
    if (volume_find(t, norm, vol) || (canon[0] && volume_find(t, canon, vol)))
        return 0;
    struct stat st;
    bool changed = fstatat(t->dirfd, VOLUMES_FILE, &st, 0) == 0 && !stamp_same(&t->vols_seen, &st);
    if (!changed && t->vols_rc) {
        /* A META that named another number may have been in the middle of an add of its directory under another
         * path, which puts the number back: read again once it does, without a word until then. */
        if (!t->meta_bad_path || dir_meta_volume(t->meta_bad_path) != (long)t->meta_bad_index)
            return t->vols_rc; /* damaged, and said so once */
        changed = true;
    }
    if (changed) {
        int rc = reload_volumes(t);
        if (rc)
            return rc;
        if (volume_find(t, norm, vol) || (canon[0] && volume_find(t, canon, vol)))
            return 0;
    }
    return t->opt.create_volumes ? volume_add_open(t, path, vol) : TSDB_ERR_NOTFOUND;
}

int tsdb_volume_add(tsdb *t, const char *path, uint32_t *index)
{
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (t->cluster)
        return TSDB_ERR_INVALID; /* a cluster node's volumes are numbered by the metadata group only (cvol.h) */
    if (eng_check(t->vols[0]))
        return TSDB_ERR_IO; /* VOLUMES takes no more lines */
    pthread_mutex_lock(&t->create_lock);
    int rc = volume_add_open(t, path, index);
    pthread_mutex_unlock(&t->create_lock);
    return rc;
}

/* ------------------------------------------------------------ the change feed */

/* The engines of a call, referenced, root first. Quiesced volumes (in recovery) are UNAVAILABLE. */
static int feed_engines(tsdb *t, eng ***out, bool **live, size_t *n)
{
    pthread_rwlock_rdlock(&t->lock);
    *n = t->nvols;
    eng **v = malloc(*n * sizeof *v);
    bool *lv = malloc(*n * sizeof *lv);
    if (v && lv) {
        memcpy(v, t->vols, *n * sizeof *v);
        for (size_t i = 0; i < *n; i++)
            if ((lv[i] = v[i] && !eng_refused(v[i])))
                eng_ref(v[i]);
    }
    pthread_rwlock_unlock(&t->lock);
    if (!v || !lv) {
        free(v);
        free(lv);
        return TSDB_ERR_NOMEM;
    }
    *out = v;
    *live = lv;
    return 0;
}

enum { FEED_OP_ENABLE, FEED_OP_DISABLE, FEED_OP_NEW_ID };

/* An operation on every volume, root first, under create_lock and the OFD write lock of VOLUMES for the whole call
 * (a `volume add` in another process copies the root's requires= into a new META: it must not run in between). */
static int feed_all(tsdb *t, int op, const feed_opts *o)
{
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    pthread_mutex_lock(&t->create_lock);
    int vfd = openat(t->dirfd, VOLUMES_FILE, O_RDWR | O_CLOEXEC);
    int rc = vfd < 0 && errno != ENOENT ? TSDB_ERR_IO : 0;
    if (rc == 0 && vfd >= 0)
        rc = volumes_lock(vfd, F_WRLCK);
    eng **v = NULL;
    bool *live = NULL;
    size_t n = 0;
    if (rc == 0)
        rc = feed_engines(t, &v, &live, &n);
    feed_opts fo = o ? *o : (feed_opts){0};
    for (size_t i = 0; rc == 0 && i < n; i++) {
        int r;
        if (!live[i]) {
            r = TSDB_ERR_UNAVAILABLE;
        } else if (op == FEED_OP_ENABLE) {
            r = eng_feed_enable(v[i], &fo);
            if (i == 0 && r == 0) { /* the others follow the root's options */
                pthread_mutex_lock(&v[0]->feed_lock);
                fo = (feed_opts){v[0]->feed.retention_s, v[0]->feed.max_bytes, v[0]->feed.min_free_pct};
                pthread_mutex_unlock(&v[0]->feed_lock);
            }
        } else if (op == FEED_OP_DISABLE) {
            r = eng_feed_disable(v[i]);
        } else {
            r = eng_feed_new_id(v[i]);
        }
        rc = r;
    }
    for (size_t i = 0; v && i < n; i++)
        if (live[i])
            eng_unref(&v[i]);
    free(v);
    free(live);
    if (vfd >= 0)
        close(vfd);
    pthread_mutex_unlock(&t->create_lock);
    return rc;
}

int tsdb_feed_enable(tsdb *t, const tsdb_feed_options *o)
{
    feed_opts fo = {0};
    if (o)
        fo = (feed_opts){o->retention_s, o->max_bytes, o->min_free_pct};
    return feed_all(t, FEED_OP_ENABLE, &fo);
}

int tsdb_feed_disable(tsdb *t) { return feed_all(t, FEED_OP_DISABLE, NULL); }
int tsdb_feed_new_id(tsdb *t) { return feed_all(t, FEED_OP_NEW_ID, NULL); }

int tsdb_feed_slot_create(tsdb *db, const tsdb_feed_slot_spec *spec, uint32_t flags, tsdb_feed_cursor *start,
                          size_t cap, size_t *nout)
{
    return feedslot_db_create(db, spec, flags, start, cap, nout);
}

int tsdb_feed_slot_advance(tsdb *db, const char *name, const tsdb_feed_cursor *cursors, size_t n, uint32_t flags)
{
    return feedslot_db_advance(db, name, cursors, n, flags, NULL);
}

int tsdb_feed_slot_drop(tsdb *db, const char *name) { return feedslot_db_drop(db, name); }

int tsdb_feed_slot_list(tsdb *db, tsdb_feed_slot_info **out, size_t *nout) { return feedslot_db_list(db, out, nout); }

void tsdb_feed_slot_list_free(tsdb_feed_slot_info *list, size_t n) { feedslot_db_list_free(list, n); }

int tsdb_feed_info_get(tsdb *t, uint32_t volume, tsdb_feed_info *out)
{
    memset(out, 0, sizeof *out);
    pthread_rwlock_rdlock(&t->lock);
    eng *e = volume < t->nvols ? t->vols[volume] : NULL;
    if (e)
        eng_ref(e);
    pthread_rwlock_unlock(&t->lock);
    if (!e)
        return TSDB_ERR_NOTFOUND;
    out->on = atomic_load(&e->feed_on);
    if (out->on) {
        pthread_mutex_lock(&e->feed_lock);
        out->feed_id = e->feed.feed_id;
        out->retention_s = e->feed.retention_s;
        out->min_free_pct = e->feed.min_free_pct;
        out->max_bytes = e->feed.max_bytes;
        out->floor_event = e->feed_floor_event;
        out->last_event = MAX(eng_feed_deliverable_fno(e), out->floor_event);
        /* a writer answers from the cleaner's index: the directory may be on a storage that is down */
        const bool scan = e->opt.read_only || e->opt.follow;
        for (size_t i = 0; i < e->nfidx && !scan; i++)
            out->retained_bytes += e->fidx[i].size;
        if (!scan) {
            out->retained_segments = e->nfidx;
            out->retained_bytes += e->feed_link_bytes;
        }
        pthread_mutex_unlock(&e->feed_lock);
        if (scan)
            feed_scan_retained(e->dirfd, &out->retained_segments, &out->retained_bytes);
    }
    eng_unref(&e);
    return 0;
}

eng *feed_volume_ref(tsdb *t, uint32_t volume)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e = volume < t->nvols ? t->vols[volume] : NULL;
    if (e && !eng_refused(e))
        eng_ref(e);
    else
        e = NULL;
    pthread_rwlock_unlock(&t->lock);
    return e;
}
void feed_volume_unref(eng **e) { eng_unref(e); }
bool feed_db_is_cluster(tsdb *t) { return t && t->cluster; }

int tsdb_volume_add_dir(const char *dir, const char *path, uint32_t *index)
{
    char root[PATH_MAX];
    if (!realpath(dir, root))
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    int dirfd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd < 0)
        return TSDB_ERR_IO;
    uint64_t id;
    int rc = id_read(dirfd, true, "ID@add", &id); /* NOTFOUND: not a database */
    if (rc == TSDB_ERR_CORRUPT)
        fprintf(stderr, "tsdb: %s/%s holds no number (16 hex digits): no volume is added. Open the database as a writer first: it "
                "writes the file again when there is no volume yet, and says what to do when there is\n", root, ID_FILE);
    else if (rc == 0)
        rc = volume_add(dirfd, root, id, path, true, NULL, index);
    close(dirfd);
    return rc;
}

/* ------------------------------------------------------------ local settled tier (R15) */

bool tiers_tsdb_db_id(const tsdb *t, uint8_t out[16])
{
    if (!t)
        return false;
    tsdb *m = (tsdb *)t;
    pthread_rwlock_rdlock(&m->lock);
    bool has = m->has_db_id;
    if (has && out)
        memcpy(out, m->db_id, 16);
    pthread_rwlock_unlock(&m->lock);
    return has;
}

#ifdef TSDB_EC
static inline int tier_add_mut(void)
{
#ifdef TSDB_TEST_HOOKS
    return tiers_test_mutant;
#else
    return 0;
#endif
}

/* Inspects an existing store candidate directory before initializing it.
 * - Empty (or only META.tmp from a crashed chunk_store_init2): ok, *adopt_out = false.
 * - Valid chunk store META bound to our db_id (not yet in TIERS) and no other files: ok, *adopt_out = true.
 * - Anything else (another db's store META, unbound/cluster META, or any other entry): refused with TSDB_ERR_INVALID. */
static int tier_dir_check(const char *canon, bool has_db_id, const uint8_t db_id[16], const tiers_view *tv,
                          bool *adopt_out, uint8_t sid_out[16])
{
    *adopt_out = false;
    int fd = open(canon, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    DIR *d = fdopendir(fd);
    if (!d) {
        close(fd);
        return TSDB_ERR_IO;
    }
    bool has_meta = false;
    char other[256] = "";
    struct dirent *e;
    errno = 0;
    while ((e = readdir(d)) != NULL) {
        if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0)
            continue;
        if (strcmp(e->d_name, "META") == 0) {
            has_meta = true;
        } else if (strcmp(e->d_name, "META.tmp") == 0) {
            /* crashed chunk_store_init2 temporary; unlinked on retry */
        } else if (!other[0]) {
            snprintf(other, sizeof other, "%s", e->d_name);
        }
    }
    int rerr = errno;
    closedir(d);
    if (rerr)
        return TSDB_ERR_IO;

    if (has_meta) {
        uint8_t exist_sid[16];
        chunk_store_owner ow = {0};
        int mrc = chunk_store_meta_read(canon, exist_sid, &ow);
        if (mrc == 0 && ow.db_set) {
            char have_hex[33];
            chunk_oid_hex(ow.db_id, have_hex);
            if (!has_db_id) {
                fprintf(stderr, "tsdb: tier add %s: store META belongs to database %s: refused\n", canon, have_hex);
                return TSDB_ERR_INVALID;
            }
            if (memcmp(ow.db_id, db_id, 16) != 0) {
                char want_hex[33];
                chunk_oid_hex(db_id, want_hex);
                fprintf(stderr, "tsdb: tier add %s: store META belongs to database %s, not %s: refused\n", canon,
                        have_hex, want_hex);
                return TSDB_ERR_INVALID;
            }
            bool known = false;
            for (size_t i = 0; i < tv->nseen_ids; i++)
                if (memcmp(tv->seen_ids[i], exist_sid, 16) == 0)
                    known = true;
            if (known) {
                fprintf(stderr, "tsdb: tier add %s: store is already recorded in TIERS: refused\n", canon);
                return TSDB_ERR_INVALID;
            }
            if (other[0]) {
                fprintf(stderr, "tsdb: tier add %s: directory is not empty (found %s): refused\n", canon, other);
                return TSDB_ERR_INVALID;
            }
            memcpy(sid_out, exist_sid, 16);
            *adopt_out = true;
            return 0;
        }
        if (mrc == 0) {
            fprintf(stderr, "tsdb: tier add %s: directory already holds a chunk store META (unbound or cluster): "
                            "refused\n", canon);
            return TSDB_ERR_INVALID;
        }
        fprintf(stderr, "tsdb: tier add %s: directory is not empty (found META): refused\n", canon);
        return TSDB_ERR_INVALID;
    }

    if (other[0]) {
        fprintf(stderr, "tsdb: tier add %s: directory is not empty (found %s): refused\n", canon, other);
        return TSDB_ERR_INVALID;
    }
    return 0;
}

static int sync_adopted_store(const char *canon)
{
    int dfd = open(canon, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0)
        return TSDB_ERR_IO;
    int mfd = openat(dfd, "META", O_RDONLY | O_CLOEXEC);
    int rc = 0;
    if (mfd < 0 || tsdb_fsync(mfd) != 0)
        rc = TSDB_ERR_IO;
    if (mfd >= 0)
        close(mfd);
    if (rc == 0 && tsdb_fsync(dfd) != 0)
        rc = TSDB_ERR_IO;
    close(dfd);
    return rc;
}

static int tier_add_impl(int rootfd, const char *root, bool sync, const char *path, const char *tier_class,
                         uint32_t flags, uint8_t db_id_out[16], bool *have_db_id)
{
    if (have_db_id)
        *have_db_id = false;
    if (flags & ~(TSDB_TIER_SINGLE_COPY | TSDB_TIER_ALLOW_SHARED_DEV))
        return TSDB_ERR_INVALID;
    uint8_t cls = 0;
    if (tiers_class_parse(tier_class, &cls) != 0) {
        fprintf(stderr, "tsdb: tier add: unknown class '%s' (expected nvme, ssd, hdd or unknown)\n",
                tier_class ? tier_class : "");
        return TSDB_ERR_INVALID;
    }
    if (path_valid(path) != 0)
        return TSDB_ERR_INVALID;

    /* Root META must be a local single-server database root (volume=0) of this format. */
    char *mtxt = NULL;
    size_t mlen = 0;
    int rc = read_file_all(rootfd, "META", &mtxt, &mlen);
    if (rc != 0)
        return rc;
    {
        char *vl = strstr(mtxt, "version="), unknown[96];
        unsigned feats;
        meta_requires_parse(mtxt, &feats, unknown, sizeof unknown);
        long vnum = meta_volume(mtxt);
        if ((vl ? atoi(vl + 8) : 0) != FORMAT_VERSION || unknown[0] ||
            (feats & (META_REQ_CLUSTER | META_REQ_REPLICA)) || vnum != 0) {
            fprintf(stderr, "tsdb: tier add: %s/META is not a local format %d database root: refused\n", root,
                    FORMAT_VERSION);
            free(mtxt);
            return TSDB_ERR_INVALID;
        }
        free(mtxt);
    }

    /* Reject obvious nesting with the root before creating any directory on disk. */
    char norm[PATH_MAX];
    path_norm(path, norm);
    if (path_within(norm, root) || path_within(root, norm)) {
        fprintf(stderr, "tsdb: tier add %s: overlaps database root %s: refused\n", norm, root);
        return TSDB_ERR_INVALID;
    }

    char canon[PATH_MAX];
    bool made = mkdir(path, 0755) == 0;
    if (!made && errno != EEXIST)
        return TSDB_ERR_IO;
    if (!realpath(path, canon)) {
        rc = TSDB_ERR_IO;
        goto fail_mkdir;
    }
    if (path_valid(canon) != 0) {
        rc = TSDB_ERR_INVALID;
        goto fail_mkdir;
    }
    struct stat st_new;
    if (stat(canon, &st_new) != 0) {
        rc = TSDB_ERR_IO;
        goto fail_mkdir;
    }
    if (!S_ISDIR(st_new.st_mode)) {
        fprintf(stderr, "tsdb: tier add %s: not a directory: refused\n", canon);
        rc = TSDB_ERR_INVALID;
        goto fail_mkdir;
    }

    int vfd = openat(rootfd, VOLUMES_FILE, O_RDWR | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    if (vfd < 0) {
        rc = TSDB_ERR_IO;
        goto fail_mkdir;
    }
    char **vpaths = NULL;
    size_t nv = 0;
    off_t vsize = 0;
    tiers_view tv;
    tiers_view_init(&tv);

    rc = volumes_lock(vfd, F_WRLCK);
    if (rc == 0)
        rc = volumes_parse(vfd, true, sync, &vpaths, &nv, &vsize);
    if (rc == 0)
        rc = tiers_load(rootfd, true, sync, &tv);
    bool has_db_id = false;
    uint8_t db_id[16];
    memset(db_id, 0, sizeof db_id);
    if (rc == 0)
        rc = tiers_db_id_read(rootfd, &has_db_id, db_id);

    /* Never mint a fresh db_id when TIERS already lists stores bound to a missing/lost db_id. */
    if (rc == 0 && tv.nstores > 0 && !has_db_id) {
        fprintf(stderr, "tsdb: tier add %s: %s already lists %zu store(s) but root META has no db_id=: refused\n",
                canon, TIERS_FILE, tv.nstores);
        rc = TSDB_ERR_CORRUPT;
    }

    if (rc == 0 && tv.nstores >= TIERS_STORES_MAX) {
        fprintf(stderr, "tsdb: tier add %s: database already has %d tier stores (maximum)\n", canon, TIERS_STORES_MAX);
        rc = TSDB_ERR_INVALID;
    }

    /* Path nesting and same-directory refusals against root, volumes and existing stores. */
    if (rc == 0 && (path_within(canon, root) || path_within(root, canon) || same_dir(canon, root) > 0)) {
        fprintf(stderr, "tsdb: tier add %s: overlaps database root %s: refused\n", canon, root);
        rc = TSDB_ERR_INVALID;
    }
    for (size_t i = 0; rc == 0 && i < nv; i++) {
        if (path_within(canon, vpaths[i]) || path_within(vpaths[i], canon) || same_dir(canon, vpaths[i]) > 0) {
            fprintf(stderr, "tsdb: tier add %s: overlaps volume %s: refused\n", canon, vpaths[i]);
            rc = TSDB_ERR_INVALID;
        }
    }
    for (size_t i = 0; rc == 0 && i < tv.nstores; i++) {
        if (tv.stores[i].state == TIERS_STATE_REMOVED)
            continue;
        if (path_within(canon, tv.stores[i].path) || path_within(tv.stores[i].path, canon) ||
            same_dir(canon, tv.stores[i].path) > 0) {
            fprintf(stderr, "tsdb: tier add %s: overlaps existing tier store %s: refused\n", canon, tv.stores[i].path);
            rc = TSDB_ERR_INVALID;
        }
    }

    /* Device (st_dev) isolation check (E58, D18) unless TSDB_TIER_ALLOW_SHARED_DEV is passed. */
    if (rc == 0 && !(flags & TSDB_TIER_ALLOW_SHARED_DEV) && tier_add_mut() != TIERS_MUT_SAMEDEV) {
        struct stat st_cmp;
        if (stat("/", &st_cmp) == 0 && st_new.st_dev == st_cmp.st_dev) {
            fprintf(stderr, "tsdb: tier add %s: is on the same device as /: refused (pass --allow-shared-device for "
                            "tests)\n", canon);
            rc = TSDB_ERR_INVALID;
        }
        if (rc == 0 && fstat(rootfd, &st_cmp) == 0 && st_new.st_dev == st_cmp.st_dev) {
            fprintf(stderr, "tsdb: tier add %s: is on the same device as database root %s: refused (pass "
                            "--allow-shared-device for tests)\n", canon, root);
            rc = TSDB_ERR_INVALID;
        }
        for (size_t i = 0; rc == 0 && i < nv; i++) {
            if (stat(vpaths[i], &st_cmp) == 0 && st_new.st_dev == st_cmp.st_dev) {
                fprintf(stderr, "tsdb: tier add %s: is on the same device as volume %s: refused (pass "
                                "--allow-shared-device for tests)\n", canon, vpaths[i]);
                rc = TSDB_ERR_INVALID;
            }
        }
        for (size_t i = 0; rc == 0 && i < tv.nstores; i++) {
            if (stat(tv.stores[i].path, &st_cmp) == 0 && st_new.st_dev == st_cmp.st_dev) {
                fprintf(stderr, "tsdb: tier add %s: is on the same device as tier store %s: refused (pass "
                                "--allow-shared-device for tests)\n", canon, tv.stores[i].path);
                rc = TSDB_ERR_INVALID;
            }
        }
    }

    /* Check directory contents (empty, or crashed add of this db, never non-empty or foreign db). */
    bool adopt = false;
    uint8_t sid[16];
    memset(sid, 0, sizeof sid);
    if (rc == 0)
        rc = tier_dir_check(canon, has_db_id, db_id, &tv, &adopt, sid);

    /* Step 1: ensure db_id in root META durably BEFORE initializing store or appending TIERS. */
    if (rc == 0)
        rc = tiers_db_id_ensure(rootfd, sync, db_id);
    if (rc == 0 && db_id_out)
        memcpy(db_id_out, db_id, 16);
    if (rc == 0 && have_db_id)
        *have_db_id = true;

    /* Step 2: initialize store META (bound to db_id) durably BEFORE TIERS records it. */
    if (rc == 0 && sync && tier_add_mut() != TIERS_MUT_NOSYNC)
        rc = made ? sync_parent(canon) : ondisk_parent(canon, "parent@store");
    if (rc == 0) {
        if (adopt) {
            if (sync && tier_add_mut() != TIERS_MUT_NOSYNC)
                rc = sync_adopted_store(canon);
        } else {
            chunk_store_owner ow = {0};
            if (tier_add_mut() != TIERS_MUT_NODBID) {
                ow.db_set = true;
                memcpy(ow.db_id, db_id, 16);
            }
            rc = chunk_store_init2(canon, NULL, ow.db_set ? &ow : NULL, sid);
        }
    }

    /* Step 3: append STORE record to TIERS under the VOLUMES OFD write lock (fdatasync + root dir fsync if new). */
    if (rc == 0)
        rc = tiers_append_store(rootfd, sync, sid, cls, (flags & TSDB_TIER_SINGLE_COPY) != 0, canon);

    tiers_view_free(&tv);
    paths_free(vpaths, nv);
    close(vfd); /* releases VOLUMES OFD lock */

fail_mkdir:
    if (rc != 0 && made)
        rmdir(path);
    return rc;
}
#endif /* TSDB_EC */

int tsdb_tier_add(tsdb *t, const char *path, const char *tier_class, uint32_t flags)
{
#ifndef TSDB_EC
    (void)t;
    (void)path;
    (void)tier_class;
    (void)flags;
    fprintf(stderr, "tsdb: tier add: not built with the erasure codec (TSDB_EC)\n");
    return TSDB_ERR_INVALID;
#else
    if (!t)
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (t->cluster) {
        fprintf(stderr, "tsdb: tier add: cluster handles do not use local tiers: refused\n");
        return TSDB_ERR_INVALID;
    }
    if (eng_check(t->vols[0]))
        return TSDB_ERR_IO;
    uint8_t db_id[16];
    bool have_db_id = false;
    pthread_mutex_lock(&t->create_lock);
    int rc = tier_add_impl(t->dirfd, t->dir, t->opt.fsync, path, tier_class, flags, db_id, &have_db_id);
    if (have_db_id) {
        pthread_rwlock_wrlock(&t->lock);
        t->has_db_id = true;
        memcpy(t->db_id, db_id, 16);
        pthread_rwlock_unlock(&t->lock);
    }
    pthread_mutex_unlock(&t->create_lock);
    return rc;
#endif
}

int tsdb_tier_add_dir(const char *dir, const char *path, const char *tier_class, uint32_t flags)
{
#ifndef TSDB_EC
    (void)dir;
    (void)path;
    (void)tier_class;
    (void)flags;
    fprintf(stderr, "tsdb: tier add: not built with the erasure codec (TSDB_EC)\n");
    return TSDB_ERR_INVALID;
#else
    if (!dir || !*dir)
        return TSDB_ERR_INVALID;
    char root[PATH_MAX];
    if (!realpath(dir, root))
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    int dirfd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd < 0)
        return TSDB_ERR_IO;
    int rc = tier_add_impl(dirfd, root, true, path, tier_class, flags, NULL, NULL);
    close(dirfd);
    return rc;
#endif
}

int tsdb_tier_set(tsdb *db, const tsdb_tier_settings *settings)
{
#ifndef TSDB_EC
    (void)db;
    (void)settings;
    fprintf(stderr, "tsdb: tier set: not built with the erasure codec (TSDB_EC)\n");
    return TSDB_ERR_INVALID;
#else
    if (!db || !settings)
        return TSDB_ERR_INVALID;
    if (db->opt.read_only || db->opt.follow)
        return TSDB_ERR_READONLY;
    if (db->cluster) {
        fprintf(stderr, "tsdb: tier set: cluster handles do not use local tiers: refused\n");
        return TSDB_ERR_INVALID;
    }
    if (eng_check(db->vols[0]))
        return TSDB_ERR_IO;
    const uint32_t valid_mask = TSDB_TIER_SET_REDUNDANCY | TSDB_TIER_SET_AFTER | TSDB_TIER_SET_HIGH_PCT |
                                TSDB_TIER_SET_YOUNG_HIGH_PCT | TSDB_TIER_SET_REBUILD_MB_S |
                                TSDB_TIER_SET_SCRUB_MB_S | TSDB_TIER_SET_SCRUB_DAYS;
    if (settings->set_mask == 0 || (settings->set_mask & ~valid_mask) != 0)
        return TSDB_ERR_INVALID;
    if (settings->volume != TIERS_VOL_ALL && settings->volume > 65534u)
        return TSDB_ERR_INVALID;
    if (settings->set_mask & TSDB_TIER_SET_REDUNDANCY) {
        if (settings->k < 1 || settings->k > CHUNK_K_MAX || settings->m > CHUNK_M_MAX)
            return TSDB_ERR_INVALID;
    }
    if ((settings->set_mask & TSDB_TIER_SET_AFTER) && settings->tier_after_s > (uint64_t)TIER_SECONDS_MAX)
        return TSDB_ERR_INVALID;
    if ((settings->set_mask & TSDB_TIER_SET_HIGH_PCT) &&
        (settings->tier_high_pct < 1u || settings->tier_high_pct > 100u))
        return TSDB_ERR_INVALID;
    if ((settings->set_mask & TSDB_TIER_SET_YOUNG_HIGH_PCT) &&
        (settings->young_high_pct < 1u || settings->young_high_pct > 100u))
        return TSDB_ERR_INVALID;
    if ((settings->set_mask & TSDB_TIER_SET_REBUILD_MB_S) &&
        (settings->rebuild_mb_s < 1u || settings->rebuild_mb_s > 100000u))
        return TSDB_ERR_INVALID;
    if ((settings->set_mask & TSDB_TIER_SET_SCRUB_MB_S) &&
        (settings->scrub_mb_s < 1u || settings->scrub_mb_s > 100000u))
        return TSDB_ERR_INVALID;
    if ((settings->set_mask & TSDB_TIER_SET_SCRUB_DAYS) && settings->scrub_days > 3650u)
        return TSDB_ERR_INVALID;

    bool vol_existed = faccessat(db->dirfd, VOLUMES_FILE, F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    int vfd = openat(db->dirfd, VOLUMES_FILE, O_RDWR | O_APPEND | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0644);
    if (vfd < 0)
        return TSDB_ERR_IO;
    char **vpaths = NULL;
    size_t nv = 0;
    off_t vsize = 0;
    tiers_view tv;
    tiers_view_init(&tv);
    int rc = volumes_lock(vfd, F_WRLCK);
    if (rc == 0)
        rc = volumes_parse(vfd, true, db->opt.fsync, &vpaths, &nv, &vsize);
    if (rc == 0)
        rc = tiers_load(db->dirfd, true, db->opt.fsync, &tv);
    bool has_db_id = false;
    uint8_t db_id[16];
    if (rc == 0) {
        if (tv.nstores == 0) {
            fprintf(stderr, "tsdb: tier set: %s has no tier stores; add stores first\n", db->dir);
            rc = TSDB_ERR_INVALID;
        } else {
            rc = tiers_db_id_read(db->dirfd, &has_db_id, db_id);
            if (rc == 0 && !has_db_id) {
                fprintf(stderr, "tsdb: tier set: %s/%s lists %zu store(s) but root META has no db_id=: refused\n",
                        db->dir, TIERS_FILE, tv.nstores);
                rc = TSDB_ERR_CORRUPT;
            }
        }
    }
    if (rc == 0 && settings->volume != TIERS_VOL_ALL && (size_t)settings->volume > nv) {
        fprintf(stderr, "tsdb: tier set: volume %u does not exist (database has %zu volume(s))\n", settings->volume,
                nv + 1);
        rc = TSDB_ERR_INVALID;
    }
    if (rc == 0 && (settings->set_mask & TSDB_TIER_SET_REDUNDANCY)) {
        bool all_sc = true;
        size_t elig_stores = 0;
        for (size_t i = 0; i < tv.nstores; i++) {
            uint8_t st = tv.stores[i].state;
            if (st == TIERS_STATE_REMOVED || st == TIERS_STATE_SHRINKING)
                continue;
            elig_stores++;
            if (!tv.stores[i].single_copy)
                all_sc = false;
        }
        if (elig_stores == 0)
            all_sc = false;
        if (settings->m == 0) {
            if (settings->k != 1 || !all_sc) {
                fprintf(stderr, "tsdb: tier set: %u+0 redundancy requires k = 1 and every store to be single-copy\n",
                        (unsigned)settings->k);
                rc = TSDB_ERR_INVALID;
            }
        } else if ((size_t)settings->k + (size_t)settings->m > elig_stores) {
            fprintf(stderr, "tsdb: tier set: redundancy %u+%u requires %u stores, only %zu configured\n",
                    (unsigned)settings->k, (unsigned)settings->m, (unsigned)(settings->k + settings->m), elig_stores);
            rc = TSDB_ERR_INVALID;
        }
    }
    if (rc == 0) {
        tiers_settings ts = {
            .set_mask = settings->set_mask,
            .k = settings->k,
            .m = settings->m,
            .tier_after_s = settings->tier_after_s,
            .tier_high_pct = settings->tier_high_pct,
            .young_high_pct = settings->young_high_pct,
            .rebuild_mb_s = settings->rebuild_mb_s,
            .scrub_mb_s = settings->scrub_mb_s,
            .scrub_days = settings->scrub_days,
        };
        rc = tiers_append_settings(db->dirfd, db->opt.fsync, settings->volume, &ts);
        if (rc == 0 && !vol_existed && db->opt.fsync && tsdb_fsync(db->dirfd) != 0)
            rc = TSDB_ERR_IO;
    }
    tiers_view_free(&tv);
    paths_free(vpaths, nv);
    close(vfd); /* releases VOLUMES OFD write lock */
    if (rc == 0 && db->tier)
        tierctl_wake(db->tier);
    return rc;
#endif
}

int tsdb_tier_lost(tsdb *db, const char *store, const char *replace_path, uint32_t flags)
{
#ifndef TSDB_EC
    (void)db;
    (void)store;
    (void)replace_path;
    (void)flags;
    fprintf(stderr, "tsdb: tier lost: not built with the erasure codec (TSDB_EC)\n");
    return TSDB_ERR_INVALID;
#else
    if (!db || !store || !*store)
        return TSDB_ERR_INVALID;
    if (db->opt.read_only)
        return TSDB_ERR_READONLY;
    if (db->cluster) {
        fprintf(stderr, "tsdb: tier lost: cluster handles do not use local tiers: refused\n");
        return TSDB_ERR_INVALID;
    }
    if (eng_check(db->vols[0]))
        return TSDB_ERR_IO;
    /* Do not hold db->create_lock across tierctl_lost_impl: TIERS is serialized by the VOLUMES OFD lock, and a dead
     * store path must never block series creation. replace_path == NULL performs --shrink (R15 D9). */
    int rc = tierctl_lost_impl(db->dirfd, db->dir, db->opt.fsync, store, replace_path, NULL, flags, NULL, NULL);
    if (rc == 0 && db->tier)
        tierctl_wake(db->tier);
    return rc;
#endif
}

int tsdb_tier_salvage(tsdb *db, int64_t partition, int all_partitions, int force)
{
#ifndef TSDB_EC
    (void)db;
    (void)partition;
    (void)all_partitions;
    (void)force;
    fprintf(stderr, "tsdb: tier salvage: not built with the erasure codec (TSDB_EC)\n");
    return TSDB_ERR_INVALID;
#else
    if (!db)
        return TSDB_ERR_INVALID;
    if (db->opt.read_only || db->opt.follow)
        return TSDB_ERR_READONLY;
    if (db->cluster) {
        fprintf(stderr, "tsdb: tier salvage: cluster handles do not use local tiers: refused\n");
        return TSDB_ERR_INVALID;
    }
    if (!db->tier || !tier_backend(db->tier)) {
        fprintf(stderr, "tsdb: tier salvage: database has no local tier configured\n");
        return TSDB_ERR_INVALID;
    }
    int rc = tiersalv_check_stores(db->tier, force != 0);
    if (rc != 0)
        return rc;

    pthread_rwlock_rdlock(&db->lock);
    size_t n = db->nvols;
    eng **v = malloc(n * sizeof *v);
    bool *live = malloc(n * sizeof *live);
    if (v && live) {
        memcpy(v, db->vols, n * sizeof *v);
        for (size_t i = 0; i < n; i++)
            if ((live[i] = v[i] && !eng_refused(v[i])))
                eng_ref(v[i]);
    }
    pthread_rwlock_unlock(&db->lock);
    if (!v || !live) {
        free(v);
        free(live);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < n; i++) {
        int r = live[i] ? tiersalv_eng(v[i], partition, all_partitions != 0, force != 0, NULL)
                        : v[i] ? TSDB_ERR_UNAVAILABLE : 0;
        if (rc == 0 && r != 0)
            rc = r;
        if (live[i])
            eng_unref(&v[i]);
    }
    free(v);
    free(live);
    return rc;
#endif
}

int tsdb_tier_status(tsdb *db, tsdb_tier_info *out)
{
    if (out)
        memset(out, 0, sizeof *out);
#ifndef TSDB_EC
    (void)db;
    fprintf(stderr, "tsdb: tier status: not built with the erasure codec (TSDB_EC)\n");
    return TSDB_ERR_INVALID;
#else
    if (!db || !out)
        return TSDB_ERR_INVALID;
    if (db->cluster) {
        fprintf(stderr, "tsdb: tier status: cluster handles do not use local tiers: refused\n");
        return TSDB_ERR_INVALID;
    }
    out->days_to_full = -1;
    tiers_view tv;
    tiers_view_init(&tv);
    int rc = tiers_load(db->dirfd, false, false, &tv);
    if (rc != 0) {
        tiers_view_free(&tv);
        return rc;
    }
    if (tv.nstores == 0) {
        tiers_view_free(&tv);
        return 0;
    }
    bool has_db_id = false;
    uint8_t db_id[16];
    memset(db_id, 0, sizeof db_id);
    rc = tiers_db_id_read(db->dirfd, &has_db_id, db_id);
    if (rc != 0 || !has_db_id) {
        tiers_view_free(&tv);
        return rc != 0 ? rc : TSDB_ERR_CORRUPT;
    }

    tsdb_tier_store_info *stores = calloc(tv.nstores, sizeof *stores);
    if (!stores) {
        tiers_view_free(&tv);
        return TSDB_ERR_NOMEM;
    }
    tierscrub_snapshot scrub_snap;
    bool have_scrub_snap = db->tier && tierscrub_get_snapshot(db->tier, &scrub_snap);
    chunk_backend *be = db->tier ? tier_backend(db->tier) : NULL;

    bool all_sc = true;
    size_t n_down = 0, n_lost = 0, n_replacing = 0, n_shrinking = 0, n_removed = 0;
    for (size_t i = 0; i < tv.nstores; i++) {
        const tiers_store *st = &tv.stores[i];
        tsdb_tier_store_info *si = &stores[i];
        const uint8_t *cur_id = st->state == TIERS_STATE_REPLACED_BY ? st->replaced_by : st->id;
        memcpy(si->id, cur_id, 16);
        si->cls = st->cls;
        si->single_copy = st->single_copy ? 1 : 0;
        si->state = st->state;
        if (st->path)
            snprintf(si->path, sizeof si->path, "%s", st->path);

        if (st->state == TIERS_STATE_REMOVED) {
            n_removed++;
            continue;
        }
        if (st->state == TIERS_STATE_SHRINKING) {
            n_shrinking++;
            continue;
        }
        if (!st->single_copy)
            all_sc = false;
        if (st->state == TIERS_STATE_LOST) {
            n_lost++;
            continue;
        }

        int be_idx = db->tier ? tierctl_slot_be_idx(db->tier, i) : -1;
        if (be && be_idx >= 0) {
            int bstate = chunk_be_store_state(be, be_idx);
            if (bstate == CHUNK_STORE_REPLACING) {
                n_replacing++;
            } else if (bstate != CHUNK_STORE_UP) {
                n_down++;
            }
            uint64_t used = 0, avail = 0, tot = 0;
            if (tierfill_store_bytes(db->tier, be_idx, &used, &avail, &tot) == 0)
                si->bytes = used;
            if (have_scrub_snap && be_idx < scrub_snap.nstores && scrub_snap.stores[be_idx].has_data) {
                uint64_t dmg = scrub_snap.stores[be_idx].damaged;
                uint64_t rep = scrub_snap.stores[be_idx].repaired;
                si->damaged_cells = dmg > rep ? dmg - rep : 0;
            } else if (!have_scrub_snap && bstate == CHUNK_STORE_UP && st->path) {
                /* Read-only tiers have no live scrubber; never do synchronous path I/O for non-UP stores. */
                tierscrub_store_stats ss;
                if (tierscrub_read_store_file(st->path, &ss) == 0 && ss.has_data)
                    si->damaged_cells = ss.damaged > ss.repaired ? ss.damaged - ss.repaired : 0;
            }
        } else if (be && !db->opt.read_only) {
            /* Live writer with a store not yet attached to backend: never block on synchronous path I/O (may be hung NFS). */
            if (st->state == TIERS_STATE_REPLACED_BY)
                n_replacing++;
            else
                n_down++;
        } else {
            uint8_t disk_id[16];
            chunk_store_owner ow;
            int mrc = st->path ? chunk_store_meta_read(st->path, disk_id, &ow) : TSDB_ERR_NOTFOUND;
            if (mrc != 0 || memcmp(disk_id, cur_id, 16) != 0 || !ow.db_set || memcmp(ow.db_id, db_id, 16) != 0) {
                n_down++;
            } else {
                if (st->state == TIERS_STATE_REPLACED_BY && tierctl_store_rebuilding(st->path))
                    n_replacing++;
                struct statvfs sv;
                if (statvfs(st->path, &sv) == 0 && sv.f_blocks > 0) {
                    uint64_t fr = sv.f_frsize ? (uint64_t)sv.f_frsize : (uint64_t)sv.f_bsize;
                    uint64_t used_blk = sv.f_blocks > sv.f_bfree ? (uint64_t)(sv.f_blocks - sv.f_bfree) : 0;
                    si->bytes = used_blk * fr;
                }
                tierscrub_store_stats ss;
                if (tierscrub_read_store_file(st->path, &ss) == 0 && ss.has_data)
                    si->damaged_cells = ss.damaged > ss.repaired ? ss.damaged - ss.repaired : 0;
            }
        }
    }

    size_t n_live = tv.nstores - n_removed;
    size_t n_non_shrinking = n_live - n_shrinking;
    if (n_non_shrinking == 0)
        all_sc = false;
    int gk = 0, gm = 0;
    bool active = false;
    if (n_live > 0) {
        if (tv.global.set_mask & TSDB_TIER_SET_REDUNDANCY) {
            gk = (int)tv.global.k;
            gm = (int)tv.global.m;
            active = true;
        } else if (tier_default_geom((int)n_non_shrinking, all_sc, &gk, &gm)) {
            active = true;
        }
    }
    bool underneath = active && all_sc && gm == 0;
    int min_m = gm;
    bool have_ec_vol = active && !underneath;
    size_t nvols = tsdb_volume_count(db);
    if (n_live > 0) {
        for (size_t v = 0; v < nvols; v++) {
            tiers_settings vs;
            tiers_view_settings_for(&tv, (uint32_t)v, &vs);
            int vm = (vs.set_mask & TSDB_TIER_SET_REDUNDANCY) ? (int)vs.m : gm;
            bool vact = (vs.set_mask & TSDB_TIER_SET_REDUNDANCY) ? true : active;
            if (!vact)
                continue;
            bool v_under = all_sc && vm == 0;
            if (!v_under) {
                if (!have_ec_vol || vm < min_m)
                    min_m = vm;
                have_ec_vol = true;
            }
        }
    }
    /* SHRINKING stores were LOST and still hold un-reencoded chunks until marked REMOVED, so they reduce margin
     * (matching tools/tsdb-cli.c:cmd_tier_status). */
    size_t n_unavail = n_down + n_lost + n_replacing + n_shrinking;
    out->nstores = tv.nstores;
    out->stores = stores;
    out->k = (uint16_t)gk;
    out->m = (uint16_t)gm;
    out->margin = have_ec_vol ? (int32_t)(min_m - (int)n_unavail) : 0;
    out->settles_waiting = db->tier ? ecsettle_tier_waiting_now(db->tier) : 0;
    out->days_to_full = -1;
    tiers_view_free(&tv);
    return 0;
#endif
}

void tsdb_tier_info_free(tsdb_tier_info *info)
{
    if (!info)
        return;
    free(info->stores);
    memset(info, 0, sizeof *info);
}

/* Holds name for one creation; waits while another creation holds it. Only creations in flight are held, a few
 * at a time, so a scan is enough. name_mu is a leaf: nothing else is taken under it, and nothing waits for I/O. */
static int name_reserve(tsdb *t, const char *name)
{
    pthread_mutex_lock(&t->name_mu);
    for (size_t i = 0; i < t->nheld;)
        if (strcmp(t->names_held[i], name) == 0) {
            pthread_cond_wait(&t->name_cv, &t->name_mu);
            i = 0; /* the list changed */
        } else {
            i++;
        }
    if (t->nheld == t->held_cap) {
        size_t cap = t->held_cap ? 2 * t->held_cap : 16;
        const char **a = realloc(t->names_held, cap * sizeof *a);
        if (!a) {
            pthread_mutex_unlock(&t->name_mu);
            return TSDB_ERR_NOMEM;
        }
        t->names_held = a;
        t->held_cap = cap;
    }
    t->names_held[t->nheld++] = name;
    pthread_mutex_unlock(&t->name_mu);
    return 0;
}

static void name_release(tsdb *t, const char *name)
{
    pthread_mutex_lock(&t->name_mu);
    for (size_t i = 0; i < t->nheld; i++)
        if (t->names_held[i] == name) {
            t->names_held[i] = t->names_held[--t->nheld];
            break;
        }
    pthread_cond_broadcast(&t->name_cv);
    pthread_mutex_unlock(&t->name_mu);
}

/* An existing series of the right type, flags, and (when non-NULL) initial lossy history. */
static int series_found(tsdb *t, int type, uint32_t flags, const tsdb_lossy *hist, size_t nhist, tsdb_sid id)
{
    if (type >= 0) {
        tsdb_type have;
        uint32_t hflags = 0;
        if (tsdb_series_type(t, id, &have) != 0 || (int)have != type || tsdb_series_flags(t, id, &hflags) != 0 ||
            hflags != flags)
            return TSDB_ERR_INVALID;
    }
    if (hist && nhist == 1 && hist[0].mode == TSDB_LOSSY_NONE) {
        tsdb_lossy got;
        size_t cnt = 0;
        if (tsdb_series_lossy_history(t, id, &got, 1, &cnt) != 0)
            return TSDB_ERR_INVALID;
        if (cnt > 0 && !(cnt == 1 && got.mode == TSDB_LOSSY_NONE && got.from_ts == hist[0].from_ts))
            return TSDB_ERR_INVALID;
    } else if (hist && nhist > 0) {
        tsdb_lossy stack_h[16];
        tsdb_lossy *got = nhist <= 16 ? stack_h : malloc(nhist * sizeof *got);
        if (!got)
            return TSDB_ERR_NOMEM;
        size_t cnt = 0;
        int rc = tsdb_series_lossy_history(t, id, got, nhist, &cnt);
        bool match = (rc == 0 && cnt == nhist);
        for (size_t i = 0; match && i < nhist; i++) {
            if (got[i].mode != hist[i].mode || got[i].from_ts != hist[i].from_ts) {
                match = false;
            } else if (hist[i].mode == TSDB_LOSSY_BOUND) {
                if (got[i].band != hist[i].band)
                    match = false;
            } else if (hist[i].mode == TSDB_LOSSY_DEADBAND || hist[i].mode == TSDB_LOSSY_SWINGDOOR) {
                if (got[i].band != hist[i].band || got[i].max_gap_ms != hist[i].max_gap_ms)
                    match = false;
            } else if (got[i].exp != hist[i].exp) {
                match = false;
            }
        }
        if (got != stack_h)
            free(got);
        if (!match)
            return TSDB_ERR_INVALID;
    }
    return 0;
}

static bool lossy_hist_is_plain(const tsdb_lossy *hist, size_t nhist)
{
    return !hist || nhist == 0 || (nhist == 1 && hist[0].mode == TSDB_LOSSY_NONE);
}

static bool lossy_hist_is_explicit_none(const tsdb_lossy *hist, size_t nhist)
{
    return hist && nhist == 1 && hist[0].mode == TSDB_LOSSY_NONE;
}

static int lossy_hist_validate(int eff_type, const tsdb_lossy *hist, size_t nhist)
{
    if (lossy_hist_is_plain(hist, nhist))
        return 0;
    if (nhist > TSDB_LOSSY_HISTORY_MAX)
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < nhist; i++) {
        quant_cfg qchk;
        if (hist[i].from_ts == INT64_MAX || (i > 0 && hist[i].from_ts <= hist[i - 1].from_ts) ||
            !lossy_from_api(eff_type, &hist[i], &qchk))
            return TSDB_ERR_INVALID;
    }
    return 0;
}

/* A cluster node (cvol.h): a series is made in the volume the request names by its cluster name, and looked up there
 * only (names are unique per volume); none in the root. A volume this server does not hold, or one being swapped, is
 * UNAVAILABLE. */
static int cvol_series_make(tsdb *t, const char *name, int type, uint32_t flags, const char *vname,
                            const tsdb_lossy *hist, size_t nhist, tsdb_sid *id)
{
    int eff_type = type < 0 ? TSDB_FLOAT32 : type;
    if (!name || !*name || (type >= 0 && !type_valid(type)) || !series_flags_valid(eff_type, flags) || !vname ||
        !*vname)
        return TSDB_ERR_INVALID; /* no volume named: the root holds no series */
    if (lossy_hist_validate(eff_type, hist, nhist) != 0)
        return TSDB_ERR_INVALID;
    uint32_t v;
    int rc = tsdb_cvol_find(t, vname, &v);
    if (rc)
        return rc;
    pthread_rwlock_rdlock(&t->lock);
    eng *e EREF = t->vols[v] && !eng_refused(t->vols[v])
                      ? eng_ref(t->vols[v]) : NULL;
    pthread_rwlock_unlock(&t->lock);
    if (!e)
        return TSDB_ERR_UNAVAILABLE;
    uint32_t local = 0;
    rc = eng_series_lookup(e, name, &local);
    if (rc == 0) {
        *id = TSDB_SID(v, local);
        return series_found(t, type, flags, hist, nhist, *id);
    }
    if (rc != TSDB_ERR_NOTFOUND && rc != TSDB_ERR_INVALID)
        return rc;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (!lossy_hist_is_plain(hist, nhist) ||
        (lossy_hist_is_explicit_none(hist, nhist) && (eff_type == TSDB_FLOAT32 || eff_type == TSDB_FLOAT64)))
        rc = eng_series_create_lossy_history(e, name, eff_type, flags, hist, nhist, &local);
    else
        rc = eng_series_ex(e, name, eff_type, (uint8_t)flags, &local);
    if (rc == 0)
        *id = TSDB_SID(v, local);
    return rc;
}

/* Ensures `requires=lossy` (and `lossyfilter` when `need_filter` is true) is persisted in volume `e`'s META
 * before the first LOSSY append, serialized with in-process and cross-process META edits via create_lock +
 * VOLUMES OFD WRLCK. Must be called outside flush_lock, series.append_lock, and lossy_lock. */
static bool lossy_hist_has_filter(const tsdb_lossy *hist, size_t nhist)
{
    for (size_t i = 0; hist && i < nhist; i++)
        if (hist[i].mode == TSDB_LOSSY_DEADBAND || hist[i].mode == TSDB_LOSSY_SWINGDOOR)
            return true;
    return false;
}

static int lossy_ensure_meta_ex(tsdb *t, eng *e, bool need_filter)
{
    bool ready = eng_lossy_meta_ready(e) && (!need_filter || eng_lossy_filter_meta_ready(e));
    if (LIKELY(ready))
        return 0;
    if (t->cluster)
        return need_filter ? eng_lossy_filter_require_meta(e) : eng_lossy_require_meta(e);
    pthread_mutex_lock(&t->create_lock);
    int rc = 0;
    if (!eng_lossy_meta_ready(e) || (need_filter && !eng_lossy_filter_meta_ready(e))) {
        int vfd = openat(t->dirfd, VOLUMES_FILE, O_RDWR | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
        if (vfd < 0) {
            rc = TSDB_ERR_IO;
        } else {
            rc = volumes_lock(vfd, F_WRLCK);
            if (rc == 0)
                rc = need_filter ? eng_lossy_filter_require_meta(e) : eng_lossy_require_meta(e);
            close(vfd); /* releases VOLUMES OFD write lock */
        }
    }
    pthread_mutex_unlock(&t->create_lock);
    return rc;
}

/* Gets or creates a series. type < 0: any existing type/flags, else created as
 * float32 with flags=0; otherwise an existing series must have this type and flags.
 * An existing name stays in the volume it was created in, whatever path is asked for. */
static int series_make(tsdb *t, const char *name, int type, uint32_t flags, const char *path, const tsdb_lossy *hist,
                       size_t nhist, tsdb_sid *id)
{
    if (t->cluster)
        return cvol_series_make(t, name, type, flags, path, hist, nhist, id);
    int eff_type = type < 0 ? TSDB_FLOAT32 : type;
    if (!name || !*name || (type >= 0 && !type_valid(type)) || !series_flags_valid(eff_type, flags))
        return TSDB_ERR_INVALID;
    if (lossy_hist_validate(eff_type, hist, nhist) != 0)
        return TSDB_ERR_INVALID;
    char norm[PATH_MAX], canon[PATH_MAX];
    uint32_t vol = 0;
    if (path && path_valid(path) == 0) { /* a path we know as given: no file system call */
        path_norm(path, norm);
        if (!volume_find(t, norm, &vol))
            vol = 0;
    }
    int rc = lookup_from(t, name, vol, id);
    if (rc == TSDB_ERR_NOTFOUND && t->opt.read_only)
        rc = tsdb_series_lookup(t, name, id); /* with a catch-up */
    if (rc == 0)
        return series_found(t, type, flags, hist, nhist, *id);
    if (rc != TSDB_ERR_NOTFOUND && rc != TSDB_ERR_INVALID) /* INVALID: a name too long, refused below */
        return rc;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    rc = 0;
    if (path && (rc = volume_lookup(t, path, norm, canon, &vol)) == 0)
        path = NULL; /* found: volumes are never removed */
    else if (rc == TSDB_ERR_NOTFOUND)
        rc = 0; /* maybe added since, or to be created: under the lock */
    if (rc)
        return rc;
    /* Every creation holds its name from this probe of every volume to the append, so no two volumes ever hold
     * one name. Only this writer creates series in its volumes, and a volume it has not opened has none yet. */
    if ((rc = name_reserve(t, name)) != 0)
        return rc;
    rc = lookup_from(t, name, path ? 0 : vol, id);
    if (rc == 0) {
        name_release(t, name);
        return series_found(t, type, flags, hist, nhist, *id);
    }
    rc = rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_INVALID ? 0 : rc; /* INVALID: the engine says why below */
    if (rc == 0 && path) {
        pthread_mutex_lock(&t->create_lock);
        rc = volume_resolve(t, path, norm, canon, &vol);
        pthread_mutex_unlock(&t->create_lock);
    }
    uint32_t local = 0;
    if (rc == 0) {
        pthread_rwlock_rdlock(&t->lock); /* an add may move the array */
        eng *e EREF = eng_refused(t->vols[vol]) ? NULL : eng_ref(t->vols[vol]);
        pthread_rwlock_unlock(&t->lock);
        if (!e) {
            rc = TSDB_ERR_UNAVAILABLE;
        } else if (!lossy_hist_is_plain(hist, nhist)) {
            if (e->opt.read_only || e->rp)
                rc = TSDB_ERR_READONLY;
            else if (e->leader_open && !e->rp && !eng_jr(e))
                rc = TSDB_ERR_UNAVAILABLE;
            else if ((rc = eng_check(e)) == 0 &&
                     (rc = lossy_ensure_meta_ex(t, e, lossy_hist_has_filter(hist, nhist))) == 0)
                rc = eng_series_create_lossy_history(e, name, eff_type, flags, hist, nhist, &local);
        } else if (lossy_hist_is_explicit_none(hist, nhist) && (eff_type == TSDB_FLOAT32 || eff_type == TSDB_FLOAT64)) {
            rc = eng_series_create_lossy_history(e, name, eff_type, flags, hist, nhist, &local);
        } else {
            rc = eng_series_ex(e, name, eff_type, (uint8_t)flags, &local); /* one append, in the volume */
        }
    }
    if (rc == 0)
        *id = TSDB_SID(vol, local);
    name_release(t, name);
    return rc;
}

int tsdb_series_at(tsdb *t, const char *name, const char *path, tsdb_sid *id)
{
    return series_make(t, name, -1, 0, path, NULL, 0, id);
}

int tsdb_series(tsdb *t, const char *name, tsdb_sid *id) { return series_make(t, name, -1, 0, NULL, NULL, 0, id); }

int tsdb_series_create(tsdb *t, const char *name, tsdb_type type, const char *path, tsdb_sid *id)
{
    return series_make(t, name, (int)type, 0, path, NULL, 0, id);
}

int tsdb_series_create_ex(tsdb *t, const char *name, tsdb_type type, const char *path, uint32_t flags, tsdb_sid *id)
{
    return series_make(t, name, (int)type, flags, path, NULL, 0, id);
}

int tsdb_series_create_lossy(tsdb *t, const char *name, tsdb_type type, const char *path, uint32_t flags,
                             const tsdb_lossy *lossy, tsdb_sid *id)
{
    return series_make(t, name, (int)type, flags, path, lossy, lossy ? 1 : 0, id);
}

int tsdb_series_create_lossy_history(tsdb *t, const char *name, tsdb_type type, const char *path, uint32_t flags,
                                     const tsdb_lossy *hist, size_t n, tsdb_sid *id)
{
    if (!hist || n == 0 || n > TSDB_LOSSY_HISTORY_MAX)
        return TSDB_ERR_INVALID;
    return series_make(t, name, (int)type, flags, path, hist, n, id);
}

static int cmp_u64_sid(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return x < y ? -1 : x > y ? 1 : 0;
}

int tsdb_series_set_lossy_multi(tsdb *t, const tsdb_sid *ids, size_t n, const tsdb_lossy *lossy,
                                int64_t *eff_from_ts, size_t *done)
{
    if (done)
        *done = 0;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (!ids || n == 0 || n > TSDB_LOSSY_MULTI_MAX || !lossy || lossy->from_ts == INT64_MAX)
        return TSDB_ERR_INVALID;
    /* Reject malformed ids (zero volume field or reserved high bits) before mutating anything. */
    for (size_t k = 0; k < n; k++)
        if (sid_volume(ids[k]) < 0)
            return TSDB_ERR_INVALID;
    /* P1: Reject duplicate series ids before recording anything. */
    if (n > 1) {
        tsdb_sid *sorted = malloc(n * sizeof *sorted);
        if (!sorted)
            return TSDB_ERR_NOMEM;
        memcpy(sorted, ids, n * sizeof *sorted);
        qsort(sorted, n, sizeof *sorted, cmp_u64_sid);
        bool dup = false;
        for (size_t i = 1; i < n; i++)
            if (sorted[i] == sorted[i - 1]) {
                dup = true;
                break;
            }
        free(sorted);
        if (dup)
            return TSDB_ERR_INVALID;
    }
    /* Run consecutive same-volume batches in list order (W13). */
    size_t completed = 0;
    size_t i = 0;
    while (i < n) {
        int64_t v0 = sid_volume(ids[i]);
        if (v0 < 0) {
            if (done)
                *done = completed;
            return completed > 0 ? TSDB_ERR_PARTIAL : TSDB_ERR_INVALID;
        }
        size_t j = i + 1;
        while (j < n && sid_volume(ids[j]) == v0)
            j++;
        size_t bn = j - i;
        eng *e EREF = NULL;
        uint32_t local0 = 0;
        if (!route(t, ids[i], &e, &local0)) {
            int rc = route_fail(TSDB_ERR_NOTFOUND);
            if (done)
                *done = completed;
            return completed > 0 ? TSDB_ERR_PARTIAL : rc;
        }
        uint32_t stack_sids[64];
        uint32_t *bsids = bn <= 64 ? stack_sids : malloc(bn * sizeof *bsids);
        if (!bsids) {
            if (done)
                *done = completed;
            return completed > 0 ? TSDB_ERR_PARTIAL : TSDB_ERR_NOMEM;
        }
        bool any_write = false;
        int rc = 0;
        for (size_t k = 0; k < bn; k++) {
            bsids[k] = TSDB_SID_LOCAL(ids[i + k]);
            bool nw = false;
            rc = eng_series_set_lossy_preflight(e, bsids[k], lossy, &nw, NULL);
            if (rc != 0)
                break;
            if (nw)
                any_write = true;
        }
        if (rc == 0 && any_write)
            rc = lossy_ensure_meta_ex(t, e, lossy_hist_has_filter(lossy, 1));
        size_t bdone = 0;
        if (rc == 0)
            rc = eng_series_set_lossy_batch(e, bsids, bn, lossy, eff_from_ts ? eff_from_ts + i : NULL, &bdone);
        if (bsids != stack_sids)
            free(bsids);
        completed += bdone;
        if (rc != 0) {
            if (done)
                *done = completed;
            if (rc == TSDB_ERR_INDETERMINATE)
                return TSDB_ERR_INDETERMINATE;
            return completed > 0 ? TSDB_ERR_PARTIAL : rc;
        }
        i = j;
    }
    if (done)
        *done = completed;
    return 0;
}

int tsdb_series_set_lossy(tsdb *t, tsdb_sid series, const tsdb_lossy *lossy, int64_t *eff_from_ts)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (!route(t, series, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND);
    bool need_write = false;
    int64_t noop_ft = INT64_MIN;
    int rc = eng_series_set_lossy_preflight(e, local, lossy, &need_write, &noop_ft);
    if (rc)
        return rc;
    if (!need_write) {
        if (eff_from_ts)
            *eff_from_ts = noop_ft;
        return 0;
    }
    rc = lossy_ensure_meta_ex(t, e, lossy_hist_has_filter(lossy, 1));
    if (rc)
        return rc;
    return eng_series_set_lossy(e, local, lossy, eff_from_ts);
}

int tsdb_series_lossy(tsdb *t, tsdb_sid series, tsdb_lossy *out)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (!route(t, series, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND);
    return eng_series_lossy_get(e, local, out);
}

int tsdb_series_lossy_history(tsdb *t, tsdb_sid series, tsdb_lossy *out, size_t cap, size_t *count)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (!route(t, series, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND);
    return eng_series_lossy_history(e, local, out, cap, count);
}

int tsdb_series_lossy_bound(tsdb *t, tsdb_sid series, int64_t start, int64_t end, double *max_abs, double *max_rel,
                            uint32_t *flags)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (!route(t, series, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND);
    return eng_series_lossy_bound(e, local, start, end, max_abs, max_rel, flags);
}

void lossy_note_qstats_sid_filter(tsdb *t, tsdb_sid series, int64_t start, int64_t end)
{
    if (!cur_qstats || cur_qstats_probe || start >= end)
        return;
    eng *e EREF = NULL;
    uint32_t local;
    if (!route(t, series, &e, &local))
        return;
    uint64_t fseq = atomic_load_explicit(&e->lossy_finer_seq, memory_order_acquire);
    lossy_note_qstats_filter(e, local, start, end, fseq);
}

int tsdb_requantize(const char *dir, const char *series_name, const tsdb_lossy *spec, uint32_t flags,
                    tsdb_requant_cb cb, void *ctx, tsdb_requant_stats *out)
{
    if (out)
        memset(out, 0, sizeof *out);
    if (!dir || !dir[0])
        return TSDB_ERR_INVALID;
    if (flags & ~(TSDB_REQUANT_DRY_RUN | TSDB_REQUANT_FORCE | TSDB_REQUANT_ALL))
        return TSDB_ERR_INVALID;
    bool has_name = series_name && series_name[0];
    bool all = (flags & TSDB_REQUANT_ALL) != 0;
    if (has_name == all)
        return TSDB_ERR_INVALID;
    if (spec && (spec->mode <= TSDB_LOSSY_NONE || spec->mode > TSDB_LOSSY_BOUND))
        return TSDB_ERR_INVALID;
    if (access(dir, F_OK) != 0)
        return TSDB_ERR_NOTFOUND;
    size_t dlen = strlen(dir);
    char *mpath = malloc(dlen + 6);
    if (!mpath)
        return TSDB_ERR_NOMEM;
    snprintf(mpath, dlen + 6, "%s/META", dir);
    bool has_meta = access(mpath, F_OK) == 0;
    free(mpath);
    if (!has_meta)
        return TSDB_ERR_NOTFOUND;

    tsdb_options o;
    tsdb_options_init(&o);
    o.read_only = 0; /* offline only: acquires exclusive writer LOCK, returns TSDB_ERR_LOCKED if busy */
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.stats = 0;
    tsdb *t = NULL;
    int rc = tsdb_open(dir, &o, &t);
    if (rc != 0)
        return rc;
    /* Stop any tier settle workers immediately: merge_threads=0 does not stop settles (src/settle.h:5). */
    tier_quiesce(t->tier);

    bool dry_run = (flags & TSDB_REQUANT_DRY_RUN) != 0;
    bool force = (flags & TSDB_REQUANT_FORCE) != 0;
    if (!dry_run) {
        rc = tsdb_flush(t);
        if (rc != 0) {
            tsdb_close(t);
            return rc;
        }
    }

    tsdb_requant_stats total = {0};
    if (has_name) {
        tsdb_sid sid;
        rc = tsdb_series_lookup(t, series_name, &sid);
        if (rc == 0) {
            eng *e EREF = NULL;
            uint32_t local = 0;
            if (!route(t, sid, &e, &local))
                rc = route_fail(TSDB_ERR_NOTFOUND);
            else
                rc = lossy_requantize_eng(e, local, false, spec, flags, cb, ctx, &total);
        }
    } else {
        /* Two-phase across all volumes: scan & enforce D19 guard on every volume BEFORE modifying any. */
        uint32_t nvols = tsdb_volume_count(t);
        requant_plan *plans = nvols ? calloc(nvols, sizeof *plans) : NULL;
        eng **vols = nvols ? calloc(nvols, sizeof *vols) : NULL;
        if (nvols && (!plans || !vols)) {
            free(plans);
            free(vols);
            tsdb_close(t);
            return TSDB_ERR_NOMEM;
        }
        for (uint32_t v = 0; v < nvols && rc == 0; v++) {
            pthread_rwlock_rdlock(&t->lock);
            eng *e = (v < t->nvols && t->vols[v]) ? t->vols[v] : NULL;
            if (e)
                eng_ref(e);
            pthread_rwlock_unlock(&t->lock);
            vols[v] = e;
            if (!e)
                continue;
            rc = lossy_requant_plan_build(e, 0, true, spec, flags, cb, ctx, &plans[v]);
            if (rc == 0) {
                total.series_considered += plans[v].stats.series_considered;
                total.series_skipped += plans[v].stats.series_skipped;
                total.series_guard_fail += plans[v].stats.series_guard_fail;
                total.ec_parts_skipped += plans[v].stats.ec_parts_skipped;
                if (dry_run) {
                    total.series_rewritten += plans[v].stats.series_rewritten;
                    total.parts_rewritten += plans[v].stats.parts_rewritten;
                    total.rows_rewritten += plans[v].stats.rows_rewritten;
                    total.bytes_before += plans[v].stats.bytes_before;
                    total.bytes_after += plans[v].stats.bytes_after;
                }
            }
        }
        if (rc == 0 && total.series_guard_fail > 0 && !force)
            rc = TSDB_ERR_INVALID;
        if (rc == 0 && !dry_run) {
            total.series_rewritten = 0;
            total.parts_rewritten = 0;
            total.rows_rewritten = 0;
            total.bytes_before = 0;
            total.bytes_after = 0;
            total.ec_parts_skipped = 0;
            for (uint32_t v = 0; v < nvols && rc == 0; v++) {
                if (!vols[v])
                    continue;
                tsdb_requant_stats vst = {0};
                rc = lossy_requant_plan_apply(vols[v], &plans[v], &vst);
                total.series_rewritten += vst.series_rewritten;
                total.parts_rewritten += vst.parts_rewritten;
                total.ec_parts_skipped += vst.ec_parts_skipped;
                total.rows_rewritten += vst.rows_rewritten;
                total.bytes_before += vst.bytes_before;
                total.bytes_after += vst.bytes_after;
            }
        }
        for (uint32_t v = 0; v < nvols; v++) {
            lossy_requant_plan_free(&plans[v]);
            if (vols[v])
                eng_unref(&vols[v]);
        }
        free(plans);
        free(vols);
    }
    int crc = tsdb_close(t);
    if (rc == 0 && crc != 0)
        rc = crc;
    if (out)
        *out = total;
    return rc;
}

static int vol_ref_lossy(tsdb *t, uint32_t volume, eng **out)
{
    *out = NULL;
    pthread_rwlock_rdlock(&t->lock);
    eng *e = NULL;
    if (volume < t->nvols && t->vols[volume]) {
        if (eng_refused(t->vols[volume])) {
            pthread_rwlock_unlock(&t->lock);
            return TSDB_ERR_UNAVAILABLE;
        }
        e = eng_ref(t->vols[volume]);
    }
    pthread_rwlock_unlock(&t->lock);
    if (!e)
        return TSDB_ERR_NOTFOUND;
    *out = e;
    return 0;
}

int tsdb_lossy_rule_add(tsdb *t, uint32_t volume, uint32_t sel_kind, const char *pattern, const tsdb_lossy *cfg,
                        uint32_t flags, uint64_t *rule_id)
{
    if (rule_id)
        *rule_id = 0;
    if (!t)
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    /* P5: validate volume-independent arguments once before touching any volume. */
    uint32_t norm_kind = 0;
    char norm_pat[TSDB_LOSSY_RULE_PAT_MAX];
    size_t norm_len = 0;
    quant_cfg qcfg;
    int vrc = eng_lossy_rule_validate(sel_kind, pattern, cfg, flags, &norm_kind, norm_pat, &norm_len, &qcfg);
    if (vrc != 0)
        return vrc;

    if (volume != TSDB_LOSSY_RULE_ALL_VOLUMES) {
        /* P2: 0 names the root volume (NOTFOUND on a cluster, whose volumes start at 1). */
        if (t->cluster && volume == 0)
            return TSDB_ERR_NOTFOUND;
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, volume, &e);
        if (rc != 0)
            return rc;
        rc = lossy_ensure_meta_ex(t, e, lossy_hist_has_filter(cfg, 1));
        if (rc != 0)
            return rc;
        return eng_lossy_rule_add(e, volume, sel_kind, pattern, cfg, flags, rule_id);
    }

    /* ALL_VOLUMES fan-out (P5: independent per volume, never rolled back). */
    size_t nvols = 0;
    pthread_rwlock_rdlock(&t->lock);
    nvols = t->nvols;
    pthread_rwlock_unlock(&t->lock);
    size_t ok = 0, tried = 0;
    int first_err = 0;
    bool any_indet = false;
    for (size_t v = (t->cluster ? 1 : 0); v < nvols; v++) {
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, (uint32_t)v, &e);
        if (rc == TSDB_ERR_NOTFOUND)
            continue;
        tried++;
        if (rc == 0)
            rc = lossy_ensure_meta_ex(t, e, lossy_hist_has_filter(cfg, 1));
        if (rc == 0)
            rc = eng_lossy_rule_add(e, (uint32_t)v, sel_kind, pattern, cfg, flags, NULL);
        if (rc == 0) {
            ok++;
        } else {
            if (rc == TSDB_ERR_INDETERMINATE)
                any_indet = true;
            if (first_err == 0)
                first_err = rc;
        }
    }
    if (tried == 0)
        return TSDB_ERR_NOTFOUND;
    if (first_err == 0)
        return 0;
    if (any_indet)
        return TSDB_ERR_INDETERMINATE;
    return ok > 0 ? TSDB_ERR_PARTIAL : first_err;
}

int tsdb_lossy_rule_drop(tsdb *t, uint32_t volume, uint64_t rule_id)
{
    if (!t || rule_id == 0 || volume == TSDB_LOSSY_RULE_ALL_VOLUMES)
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (t->cluster && volume == 0)
        return TSDB_ERR_NOTFOUND;
    eng *e EREF = NULL;
    int rc = vol_ref_lossy(t, volume, &e);
    if (rc != 0)
        return rc;
    return eng_lossy_rule_drop(e, rule_id);
}

int tsdb_lossy_rule_list(tsdb *t, uint32_t volume, tsdb_lossy_rule *out, size_t cap, size_t *count)
{
    if (!t || !count)
        return TSDB_ERR_INVALID;
    *count = 0;
    if (volume != TSDB_LOSSY_RULE_ALL_VOLUMES) {
        if (t->cluster && volume == 0)
            return TSDB_ERR_NOTFOUND;
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, volume, &e);
        if (rc != 0)
            return rc;
        return eng_lossy_rule_list(e, volume, out, cap, count);
    }
    size_t nvols = 0;
    pthread_rwlock_rdlock(&t->lock);
    nvols = t->nvols;
    pthread_rwlock_unlock(&t->lock);
    size_t total = 0;
    for (size_t v = (t->cluster ? 1 : 0); v < nvols; v++) {
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, (uint32_t)v, &e);
        if (rc == TSDB_ERR_NOTFOUND)
            continue;
        if (rc != 0)
            return rc;
        size_t vc = 0;
        size_t rem = (out && total < cap) ? (cap - total) : 0;
        rc = eng_lossy_rule_list(e, (uint32_t)v, rem ? out + total : NULL, rem, &vc);
        if (rc != 0)
            return rc;
        total += vc;
    }
    *count = total;
    return 0;
}

int tsdb_series_set_summary(tsdb *t, tsdb_sid id, const tsdb_summary_policy *policy)
{
    if (!t || !policy || sid_malformed(id))
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, id, &er, &local, &rc))
        return rc ? rc : TSDB_ERR_NOTFOUND;
    return eng_series_set_summary(er.e, local, policy);
}

int tsdb_series_summary(tsdb *t, tsdb_sid id, tsdb_summary_policy *out)
{
    if (!t || !out || sid_malformed(id))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, id, &er, &local, &rc))
        return rc ? rc : TSDB_ERR_NOTFOUND;
    return eng_series_summary_get(er.e, local, out);
}

int summary_db_locked_iv(tsdb *t, tsdb_sid id, int64_t *out)
{
    if (!t || !out || sid_malformed(id))
        return TSDB_ERR_INVALID;
    *out = 0;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, id, &er, &local, &rc))
        return rc ? rc : TSDB_ERR_NOTFOUND;
    *out = summary_locked_iv_ms(er.e, local);
    return 0;
}

int summary_db_validate_policy(tsdb *t, tsdb_sid id, const tsdb_summary_policy *pol, int64_t locked_iv)
{
    if (!t || !pol || sid_malformed(id))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, id, &er, &local, &rc))
        return rc ? rc : TSDB_ERR_NOTFOUND;
    int stype = eng_series_type(er.e, local);
    if (stype < 0)
        return TSDB_ERR_NOTFOUND;
    if (pol->summarize_after_ms > 0 || pol->interval_ms > 0) {
        if (!lossy_summary_pol_valid(stype, pol, er.e->partition_ms))
            return TSDB_ERR_INVALID;
    }
    if (locked_iv > 0) {
        tsdb_summary_policy probe = {lossy_summary_min_horizon_ms(), locked_iv};
        if (probe.summarize_after_ms < locked_iv)
            probe.summarize_after_ms = locked_iv;
        if (!lossy_summary_pol_valid(stype, &probe, er.e->partition_ms))
            return TSDB_ERR_INVALID;
    }
    int64_t cur_liv = summary_locked_iv_ms(er.e, local);
    int64_t want_iv = pol->interval_ms > 0 ? pol->interval_ms : locked_iv;
    if (cur_liv > 0 && want_iv > 0 && cur_liv != want_iv)
        return TSDB_ERR_INVALID;
    return 0;
}

int summary_db_export(tsdb *t, tsdb_sid id, int64_t from, int64_t to, bool *has_summary_out,
                      summary_export_cb sums_cb, slot_fn raw_fn, void *raw_ctx)
{
    if (!t || sid_malformed(id))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, id, &er, &local, &rc))
        return rc ? rc : TSDB_ERR_NOTFOUND;
    return eng_summary_export_series(er.e, local, from, to, has_summary_out, sums_cb, raw_fn, raw_ctx);
}

int summary_db_import(tsdb *t, tsdb_sid id, int64_t locked_iv, const granule *gs, size_t n)
{
    if (!t || sid_malformed(id))
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, id, &er, &local, &rc))
        return rc ? rc : TSDB_ERR_NOTFOUND;
    return eng_summary_import_granules(er.e, local, locked_iv, gs, n);
}

int tsdb_summary_rule_add(tsdb *t, uint32_t volume, uint32_t sel_kind, const char *pattern,
                          const tsdb_summary_policy *policy, uint32_t flags, uint64_t *rule_id)
{
    if (!t || !policy || (flags & ~TSDB_LOSSY_RULE_EXISTING) != 0)
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (volume != TSDB_LOSSY_RULE_ALL_VOLUMES) {
        if (t->cluster && volume == 0)
            return TSDB_ERR_NOTFOUND;
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, volume, &e);
        if (rc != 0)
            return rc;
        return eng_summary_rule_add(e, volume, sel_kind, pattern, policy, flags, rule_id);
    }
    /* P5: validate volume-independent args once, then apply per volume. */
    uint32_t nk = 0;
    char npat[TSDB_LOSSY_RULE_PAT_MAX];
    size_t nlen = 0;
    int vrc = eng_summary_rule_validate(sel_kind, pattern, policy, flags, policy->interval_ms, &nk, npat, &nlen);
    if (vrc != 0)
        return vrc;
    size_t nvols = 0;
    pthread_rwlock_rdlock(&t->lock);
    nvols = t->nvols;
    pthread_rwlock_unlock(&t->lock);
    size_t ok_cnt = 0, err_cnt = 0;
    int first_err = 0;
    for (size_t v = (t->cluster ? 1 : 0); v < nvols; v++) {
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, (uint32_t)v, &e);
        if (rc == TSDB_ERR_NOTFOUND)
            continue;
        if (rc == 0)
            rc = eng_summary_rule_add(e, (uint32_t)v, sel_kind, pattern, policy, flags, NULL);
        if (rc == 0) {
            ok_cnt++;
        } else {
            if (err_cnt == 0)
                first_err = rc;
            err_cnt++;
        }
    }
    if (err_cnt == 0)
        return 0;
    if (ok_cnt == 0)
        return first_err ? first_err : TSDB_ERR_NOTFOUND;
    return TSDB_ERR_PARTIAL;
}

int tsdb_summary_rule_drop(tsdb *t, uint32_t volume, uint64_t rule_id)
{
    if (!t || rule_id == 0 || volume == TSDB_LOSSY_RULE_ALL_VOLUMES)
        return TSDB_ERR_INVALID;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (t->cluster && volume == 0)
        return TSDB_ERR_NOTFOUND;
    eng *e EREF = NULL;
    int rc = vol_ref_lossy(t, volume, &e);
    if (rc != 0)
        return rc;
    return eng_summary_rule_drop(e, rule_id);
}

int tsdb_summary_rule_list(tsdb *t, uint32_t volume, tsdb_summary_rule *out, size_t cap, size_t *count)
{
    if (!t || !count)
        return TSDB_ERR_INVALID;
    *count = 0;
    if (volume != TSDB_LOSSY_RULE_ALL_VOLUMES) {
        if (t->cluster && volume == 0)
            return TSDB_ERR_NOTFOUND;
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, volume, &e);
        if (rc != 0)
            return rc;
        return eng_summary_rule_list(e, volume, out, cap, count);
    }
    size_t nvols = 0;
    pthread_rwlock_rdlock(&t->lock);
    nvols = t->nvols;
    pthread_rwlock_unlock(&t->lock);
    size_t total = 0;
    for (size_t v = (t->cluster ? 1 : 0); v < nvols; v++) {
        eng *e EREF = NULL;
        int rc = vol_ref_lossy(t, (uint32_t)v, &e);
        if (rc == TSDB_ERR_NOTFOUND)
            continue;
        if (rc != 0)
            return rc;
        size_t vc = 0;
        size_t rem = (out && total < cap) ? (cap - total) : 0;
        rc = eng_summary_rule_list(e, (uint32_t)v, rem ? out + total : NULL, rem, &vc);
        if (rc != 0)
            return rc;
        total += vc;
    }
    *count = total;
    return 0;
}

uint32_t tsdb_volume_series_count(tsdb *t, uint32_t volume)
{
    pthread_rwlock_rdlock(&t->lock);
    uint32_t n = volume < t->nvols && t->vols[volume] ? eng_series_count(t->vols[volume]) : 0;
    pthread_rwlock_unlock(&t->lock);
    return n;
}

uint64_t tsdb_series_count(tsdb *t)
{
    pthread_rwlock_rdlock(&t->lock);
    uint64_t n = 0;
    for (size_t v = 0; v < t->nvols; v++)
        n += t->vols[v] ? eng_series_count(t->vols[v]) : 0;
    pthread_rwlock_unlock(&t->lock);
    return n;
}

int tsdb_series_foreach(tsdb *t, int (*fn)(void *ctx, tsdb_sid id), void *ctx)
{
    if (!fn)
        return TSDB_ERR_INVALID;
    /* the counts as the walk reaches each volume: series created meanwhile may be left out */
    for (uint32_t v = 0; v < tsdb_volume_count(t); v++) {
        uint32_t n = tsdb_volume_series_count(t, v);
        for (uint32_t l = 0; l < n; l++) {
            int rc = fn(ctx, TSDB_SID(v, l));
            if (rc)
                return rc;
        }
    }
    return 0;
}

int tsdb_abi_version(void) { return TSDB_ABI_VERSION; }

const char *tsdb_series_name(tsdb *t, tsdb_sid id)
{
    eng *e EREFM = NULL;
    uint32_t local;
    return route_meta(t, id, &e, &local) ? eng_series_name(e, local) : NULL;
}

int tsdb_series_type(tsdb *t, tsdb_sid id, tsdb_type *type)
{
    eng *e EREFM = NULL;
    uint32_t local;
    if (!route_meta(t, id, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND); /* UNAVAILABLE: a cluster volume held elsewhere, or being swapped */
    int ty = eng_series_type(e, local);
    if (ty < 0)
        return TSDB_ERR_NOTFOUND;
    *type = (tsdb_type)ty;
    return 0;
}

int tsdb_series_flags(tsdb *t, tsdb_sid id, uint32_t *flags)
{
    if (!flags)
        return TSDB_ERR_INVALID;
    eng *e EREFM = NULL;
    uint32_t local;
    if (!route_meta(t, id, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND);
    if (eng_series_type(e, local) < 0)
        return TSDB_ERR_NOTFOUND;
    *flags = eng_series_flags(e, local);
    return 0;
}

int tsdb_series_class(tsdb *t, tsdb_sid id, int *cls)
{
    eng *e EREFM = NULL;
    uint32_t local;
    return route_meta(t, id, &e, &local) ? eng_series_class(e, local, cls) : route_fail(TSDB_ERR_NOTFOUND);
}

/* tests/test_damage.c: cls_observe on every part of the root volume, as the merge thread does on an idle partition */
int tsdb_test_observe(tsdb *t)
{
    size_t n = 0;
    part **ps = db_snapshot(t->vols[0], INT64_MIN, INT64_MAX, &n);
    int rc = ps || !n ? 0 : TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < n; i++)
        rc = cls_observe(t->vols[0], ps[i]);
    db_release(ps, n);
    return rc;
}

int tsdb_test_class_switch(tsdb *t, tsdb_sid id, int cls, const int64_t *at)
{
    eng *e EREF = NULL;
    uint32_t local;
    return route(t, id, &e, &local) ? eng_class_switch(e, local, cls, at) : route_fail(TSDB_ERR_NOTFOUND);
}

void tsdb_test_precommit(tsdb *t, void (*fn)(void *), void *arg)
{
    pthread_rwlock_wrlock(&t->lock); /* volume_open copies it to volumes added later */
    t->test_precommit = fn;
    t->test_precommit_arg = arg;
    for (size_t i = 0; i < t->nvols; i++) {
        if (!t->vols[i])
            continue;
        t->vols[i]->test_precommit_arg = arg;
        t->vols[i]->test_precommit = fn;
    }
    pthread_rwlock_unlock(&t->lock);
}

uint64_t tsdb_test_fence_wakeups(tsdb *t)
{
    uint64_t n = 0;
    pthread_rwlock_rdlock(&t->lock);
    for (size_t i = 0; i < t->nvols; i++) {
        if (!t->vols[i])
            continue;
        pthread_mutex_lock(&t->vols[i]->buf_lock);
        n += t->vols[i]->lw_wakeups;
        pthread_mutex_unlock(&t->vols[i]->buf_lock);
    }
    pthread_rwlock_unlock(&t->lock);
    return n;
}

/* ------------------------------------------------------- volume recovery */

int tsdb_volume_quiesce(tsdb *t, size_t vol)
{
    pthread_rwlock_wrlock(&t->lock); /* after this no reader of the lock can still be about to take a reference */
    int rc = vol < t->nvols && t->vols[vol] ? 0 : TSDB_ERR_INVALID;
    if (rc == 0)
        atomic_store_explicit(&t->vols[vol]->quiesced, true, memory_order_release);
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

int tsdb_volume_resume(tsdb *t, size_t vol)
{
    pthread_rwlock_wrlock(&t->lock);
    int rc = vol < t->nvols && t->vols[vol] ? 0 : TSDB_ERR_INVALID;
    /* a reopen that failed has stopped this engine for good, and its log may be gone: only a reopen helps */
    if (rc == 0 && atomic_load(&t->vols[vol]->halted) && eng_test_mutant != MUT_HALT_RESUME)
        rc = TSDB_ERR_INVALID;
    if (rc == 0)
        atomic_store_explicit(&t->vols[vol]->quiesced, false, memory_order_release);
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

/* R8 (r8i reports it in tsdbd): the engine's own DIVERGED flag, which a settle's digest sets (src/eckeep.c, later the
 * durable DIVERGED file of src/ecdiverge.h). Read under the read lock: a recovery swaps the engine under the write
 * lock and carries the flag to the new one. */
int tsdb_volume_diverged(tsdb *t, size_t vol)
{
    pthread_rwlock_rdlock(&t->lock);
    int rc = vol < t->nvols && t->vols[vol]
                 ? atomic_load_explicit(&t->vols[vol]->diverged, memory_order_acquire) ? 1 : 0
                 : TSDB_ERR_INVALID;
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

bool tierfill_vol_full(tsdb *t, uint32_t vol, int64_t *since_ms_out)
{
    if (since_ms_out)
        *since_ms_out = 0;
    if (!t)
        return false;
    pthread_rwlock_rdlock(&t->lock);
    bool full = false;
    if (vol < t->nvols && t->vols[vol] && tierfill_is_full(t->vols[vol])) {
        full = true;
        if (since_ms_out && t->vols[vol]->ecstate)
            *since_ms_out = atomic_load_explicit(&t->vols[vol]->ecstate->fill.since_ms, memory_order_acquire);
    }
    pthread_rwlock_unlock(&t->lock);
    return full;
}

uint64_t tierfill_vol_refusals(tsdb *t, uint32_t vol)
{
    if (!t)
        return 0;
    pthread_rwlock_rdlock(&t->lock);
    uint64_t n = 0;
    if (vol < t->nvols && t->vols[vol] && t->vols[vol]->ecstate)
        n = atomic_load_explicit(&t->vols[vol]->ecstate->fill.refusals, memory_order_relaxed);
    pthread_rwlock_unlock(&t->lock);
    return n;
}

int tsdb_volume_idle(tsdb *t, size_t vol, int timeout_ms)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e = vol < t->nvols ? t->vols[vol] : NULL;
    pthread_rwlock_unlock(&t->lock);
    if (!e)
        return TSDB_ERR_INVALID;
    struct timespec until;
    if (timeout_ms >= 0)
        tsdb_cond_deadline_ms(&until, timeout_ms);
    int rc = 0;
    pthread_cond_t *cv = idle_cv_get();
    pthread_mutex_lock(&idle_mu);
    while (rc == 0 && atomic_load_explicit(&e->refs, memory_order_acquire) > 0) {
        if (timeout_ms < 0)
            pthread_cond_wait(cv, &idle_mu);
        else if (pthread_cond_timedwait(cv, &idle_mu, &until) == ETIMEDOUT &&
                 atomic_load_explicit(&e->refs, memory_order_acquire) > 0)
            rc = 1;
    }
    pthread_mutex_unlock(&idle_mu);
    return rc;
}

/* tests (tests/test_recover.c): fn(arg, 0) runs in tsdb_volume_reopen once its checks passed, before it halts the old
 * engine, and fn(arg, 1) when the new engine is open (its threads run), and a held reference on a series' engine (what a name or type lookup holds between its route and its use). */
static void (*test_reopen_hook)(void *, int phase);
static void *test_reopen_hook_arg;
void tsdb_test_reopen_hook(void (*fn)(void *, int phase), void *arg)
{
    test_reopen_hook_arg = arg;
    test_reopen_hook = fn;
}

typedef struct meta_hold {
    eng *e;
    uint32_t local;
} meta_hold;

void *tsdb_test_meta_hold(tsdb *t, tsdb_sid id)
{
    meta_hold *h = calloc(1, sizeof *h);
    if (h && !route_meta(t, id, &h->e, &h->local)) {
        free(h);
        h = NULL;
    }
    return h;
}

/* tests (tests/test_keep.c): the engine of volume vol, unreferenced (the handle keeps it while it is open) */
eng *tsdb_test_engine(tsdb *t, uint32_t vol)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e = vol < t->nvols ? t->vols[vol] : NULL;
    pthread_rwlock_unlock(&t->lock);
    return e;
}

int tsdb_test_meta_use(void *hold) /* what tsdb_series_type does with the engine */
{
    meta_hold *h = hold;
    return eng_series_type(h->e, h->local);
}

void tsdb_test_meta_release(void *hold)
{
    meta_hold *h = hold;
    eng_unref_meta(&h->e);
    free(h);
}

/* The capacity of the arrays the active memtable holds for series id (0: none), for tests/test_failstop.c */
size_t mt_test_cap(const memtable *m, uint32_t local);
size_t tsdb_test_mem_cap(tsdb *t, tsdb_sid id)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (!route(t, id, &e, &local))
        return 0;
    pthread_mutex_lock(&e->buf_lock);
    size_t cap = mt_test_cap(e->active, local);
    pthread_mutex_unlock(&e->buf_lock);
    return cap;
}

int tsdb_test_deferred_retires(tsdb *t) { return atomic_load_explicit(&t->ndeferred, memory_order_relaxed); }

size_t tsdb_test_kept_names(tsdb *t)
{
    pthread_mutex_lock(&t->kept_mu);
    size_t n = t->nkept;
    pthread_mutex_unlock(&t->kept_mu);
    return n;
}

int tsdb_volume_reopen(tsdb *t, size_t vol, tsdb_volume_report *report)
{
    tsdb_volume_report none, *rep = report ? report : &none;
    memset(rep, 0, sizeof *rep);
    if (vol == 0 || t->opt.read_only)
        return TSDB_ERR_INVALID; /* the root is not recovered in the process: tsdbd exits */
    pthread_rwlock_rdlock(&t->lock);
    eng *old = vol < t->nvols ? t->vols[vol] : NULL;
    char *path = old ? strdup(t->paths[vol]) : NULL;
    pthread_rwlock_unlock(&t->lock);
    if (!old || !path) {
        free(path);
        return old ? TSDB_ERR_NOMEM : TSDB_ERR_INVALID;
    }
    if (!atomic_load_explicit(&old->quiesced, memory_order_acquire) ||
        atomic_load_explicit(&old->refs, memory_order_acquire) != 0) {
        free(path);
        return TSDB_ERR_INVALID; /* quiesce, then wait until idle: no call is inside the old engine */
    }
    if (test_reopen_hook)
        test_reopen_hook(test_reopen_hook_arg, 0); /* tests: a late route_meta caller takes its reference here */
    /* The checks of every open, before anything of the directory is repaired or written: a bare mount point or a
     * restore that came back empty must not be adopted (reval_dicts and wal_relog would fill it, and the open write
     * a META with volume=0). Nothing has changed yet: the volume stays quiesced and the caller can try again. */
    int crc = volume_dir_check(t, path, (uint32_t)vol, NULL);
    if (crc) {
        free(path);
        return crc == TSDB_ERR_INVALID ? TSDB_ERR_CORRUPT : crc; /* INVALID is "not idle" above */
    }
    eng_halt(old);
    /* ha.md 15.5 step 3 and 4: compare the memory of the halted engine with the storage, before the open reads it.
     * Nothing here changes what the old engine knows, so a failed attempt can be repeated. */
    reval_part *exp = NULL;
    size_t nexp = 0;
    int rc = reval_capture(old, &exp, &nexp);
    if (rc == 0)
        rc = volume_save(old, path, rep);
    eng *e = NULL;
    reval_check chk = {.x = exp, .nx = nexp};
    uint32_t tlgen = 0;
    if (rc == 0) { /* the parts are compared inside the open, before the new engine's merge threads start */
        tsdb_options o;
        tlist *hold;
        volume_feed_want(t); /* the root's state, as at the first open of the volume */
        opts_with_tenants(t, &o, &hold, &tlgen);
        tier_want(t->tier, (uint32_t)vol);
        rc = eng_reopen(old, path, &o, t->sched, &e, reval_check_open, &chk);
        tier_want(NULL, 0);
        tlist_unref(hold);
    }
    free(path);
    if (rc) {
        free(exp);
        return rc; /* the old engine stays, halted and quiesced: try again */
    }
    if (test_reopen_hook)
        test_reopen_hook(test_reopen_hook_arg, 1); /* tests: the new engine's merges get time to run */
    rep->lost_parts = chk.lost;
    rep->lost_part_rows = chk.lost_rows;
    reval_logs(old, e, &rep->lost_log_bytes);
    free(exp);
    rep->diverged = rep->lost_parts != 0 || rep->lost_log_bytes != 0;
    if (rep->diverged) /* refused until an operator accepts the loss (tsdb_volume_resume) */
        atomic_store_explicit(&e->quiesced, true, memory_order_release);
    /* a settle's digest that did not match refuses the volume until an operator clears it (src/ecdiverge.h, D5, R8
     * D8): the new engine reads the DIVERGED file too, and the flag is carried over all the same (a reader, or a
     * record whose write failed, has the flag without the file); the new engine would otherwise serve the .ec part
     * until its own digest of it, which waits while a store is down. eng_halt joined
 the old engine's digest thread, so its flag is final. */
    if (atomic_load_explicit(&old->diverged, memory_order_acquire))
        atomic_store_explicit(&e->diverged, true, memory_order_release);
    /* eng_reopen already adopted old's handed-out name pointers before starting e's threads */
    pthread_mutex_lock(&t->set_mu); /* from the catch-up to the swap: a list set in between would miss e */
    tenants_catch_up(t, e, tlgen);
    pthread_rwlock_wrlock(&t->lock);
    e->wait_fn = t->wait_fn; /* before anyone can write to it */
    e->wait_ctx = t->wait_ctx;
    e->test_precommit = t->test_precommit;
    e->test_precommit_arg = t->test_precommit_arg;
    t->vols[vol] = e;
    pthread_rwlock_unlock(&t->lock);
    pthread_mutex_unlock(&t->set_mu);
    /* A name or type lookup (route_meta) takes its reference on a quiesced engine, and may have done so after the
     * check at the top: nothing new can reach the old engine now, so wait for those to give theirs back (eng_unref
     * wakes us: it is quiesced) before eng_retire frees it. */
    pthread_mutex_lock(&idle_mu);
    while (atomic_load_explicit(&old->refs, memory_order_acquire) > 0 ||
           atomic_load_explicit(&old->mrefs, memory_order_acquire) > 0)
        pthread_cond_wait(idle_cv_get(), &idle_mu);
    pthread_mutex_unlock(&idle_mu);
    /* cuts of a multi call still running keep the old engine: its last cut retires it (eng_cut_drop). Decided under
     * idle_mu, where the count changes. */
    pthread_mutex_lock(&idle_mu);
    bool defer = old->crefs > 0;
    if (defer) {
        old->retire_owner = t;
        old->retire_deferred = true;
        atomic_fetch_add_explicit(&t->ndeferred, 1, memory_order_relaxed);
    }
    pthread_mutex_unlock(&idle_mu);
    if (!defer)
        eng_retire_now_t(t, old);
    return 0;
}

void tsdb_set_abandon_flag(const volatile int *flag)
{
    cur_abandon = flag;
}

void tsdb_set_write_wait_hook(tsdb *t, void (*on_wait)(void *ctx, int delta), void *ctx)
{
    pthread_rwlock_wrlock(&t->lock); /* volume_open copies it under the same lock as it lists a volume */
    t->wait_fn = on_wait;
    t->wait_ctx = ctx;
    for (size_t i = 0; i < t->nvols; i++) { /* waits read it under buf_lock, and keep what they counted with */
        if (!t->vols[i])
            continue;
        pthread_mutex_lock(&t->vols[i]->buf_lock);
        t->vols[i]->wait_fn = on_wait;
        t->vols[i]->wait_ctx = ctx;
        pthread_mutex_unlock(&t->vols[i]->buf_lock);
    }
    pthread_rwlock_unlock(&t->lock);
}

/* Test hook on the series and state dictionaries of every open volume (series_dict.test_fault). */
void tsdb_test_dict_fault(tsdb *t, int (*fn)(void *arg, int point, const char *name), void *arg)
{
    pthread_rwlock_rdlock(&t->lock);
    for (size_t i = 0; i < t->nvols; i++) {
        if (!t->vols[i])
            continue;
        series_dict *ds[2] = {&t->vols[i]->series, &t->vols[i]->states};
        for (int k = 0; k < 2; k++) {
            __atomic_store_n(&ds[k]->test_fault_arg, arg, __ATOMIC_RELEASE);
            __atomic_store_n(&ds[k]->test_fault, fn, __ATOMIC_RELEASE);
        }
    }
    pthread_rwlock_unlock(&t->lock);
}

/* Volume 0's latest-table hook (tests/test_latest.c): called with LH_* at the points ltab.c names. */
void tsdb_test_latest_hook(tsdb *t, void (*fn)(void *, int), void *arg)
{
    __atomic_store_n(&t->vols[0]->lt_hook_arg, arg, __ATOMIC_RELAXED);
    __atomic_store_n(&t->vols[0]->lt_hook, fn, __ATOMIC_RELEASE);
}

/* Whether volume 0's latest table is held by a writer (tests: the hook's LH_LF_FREE must find it free). Called from the
 * writer's own thread, a try-read on a lock it holds for writing is refused as well. */
bool tsdb_test_latest_wr_held(tsdb *t)
{
    ltab *lt = t->vols[0]->lt;
    if (!lt)
        return false;
    if (pthread_rwlock_tryrdlock(&lt->rw) != 0)
        return true;
    pthread_rwlock_unlock(&lt->rw);
    return false;
}

void tsdb_test_midplace(tsdb *t, void (*fn)(void *), void *arg)
{
    for (size_t i = 0; i < t->nvols; i++) {
        if (!t->vols[i])
            continue;
        t->vols[i]->test_midplace_arg = arg;
        t->vols[i]->test_midplace = fn;
    }
}

/* The latest table of volume 0 (tests): counters {answered from the table, searched, floor reads, fills stored, fills
 * refused, unknown entries now}; false when the volume has no table. */
bool tsdb_test_latest_stats(tsdb *t, uint64_t out[6])
{
    return latest_stats(t->vols[0], out);
}

void tsdb_test_wal_state(tsdb *t, size_t *nwtail, uint64_t *removed, uint64_t *removed_synced)
{
    eng *e = t->vols[0];
    pthread_mutex_lock(&e->lock);
    *nwtail = e->nwtail + (e->wtail_all_seq != 0);
    *removed = atomic_load(&e->wal_removed);
    *removed_synced = atomic_load(&e->wal_removed_synced);
    pthread_mutex_unlock(&e->lock);
}

/* Every granule of the first volume's parts: i is its index in its part (0 starts a part). */
void tsdb_test_granules(tsdb *t, void (*fn)(void *ctx, int cls, uint32_t i, const tsdb_test_granule *g), void *ctx)
{
    eng *e = t->vols[0];
    size_t n;
    part **ps = db_snapshot(e, INT64_MIN, INT64_MAX, &n);
    for (size_t k = 0; ps && k < n; k++)
        for (uint32_t i = 0; i < ps[k]->ng; i++) {
            granule g;
            gx_load(ps[k], i, GW_TIME | GW_SERIES, &g);
            tsdb_test_granule tg = {g.series, g.count, g.ts_min, g.ts_max, ps[k]->grows};
            fn(ctx, partition_class(e, ps[k]->partition), i, &tg);
        }
    if (ps)
        db_release(ps, n);
}

/* test hook (tests/test_settle_oracle.c, R7): flags (eng_test_mark_ec's) the parts of every open volume that pick
 * names, nothing on disk; returns how many turned settled (a part a merge holds, or one already marked, is not counted). */
size_t tsdb_test_mark_ec(tsdb *t, unsigned flags,
                         bool (*pick)(void *ctx, uint32_t vol, int64_t partition, uint32_t level, uint64_t rows),
                         void *ctx)
{
    size_t marked = 0;
    for (size_t v = 0; v < t->nvols; v++) {
        eng *e = t->vols[v];
        size_t n;
        part **ps;
        if (!e || !(ps = db_snapshot(e, INT64_MIN, INT64_MAX, &n)))
            continue;
        for (size_t k = 0; k < n; k++)
            if (pick(ctx, (uint32_t)v, ps[k]->partition, ps[k]->level, ps[k]->rows)) {
                bool was = atomic_load_explicit(&ps[k]->ec, memory_order_acquire) != NULL;
                if (eng_test_mark_ec(e, ps[k], flags) == 0 && !was &&
                    atomic_load_explicit(&ps[k]->ec, memory_order_acquire))
                    marked++; /* a part that turned settled now: marking one again counts nothing */
            }
        db_release(ps, n);
    }
    return marked;
}

/* test hook (tests/test_settle_oracle.c, stage 3): settles for real, with eng_settle, the parts of every open volume
 * that pick names, the picked parts of one key in one call; *settled: how many turned .ec. Returns 0, or the first
 * result of eng_settle that is not 0 or NOTFOUND (nothing of that key was left to settle). */
int tsdb_test_settle(tsdb *t, bool (*pick)(void *ctx, uint32_t vol, int64_t partition, uint32_t level, uint64_t rows),
                     void *ctx, size_t *settled)
{
    int first = 0;
    *settled = 0;
    for (size_t v = 0; v < t->nvols; v++) {
        eng *e = t->vols[v];
        size_t n;
        part **ps;
        if (!e || !(ps = db_snapshot(e, INT64_MIN, INT64_MAX, &n)))
            continue;
        part **sel = malloc((n ? n : 1) * sizeof *sel);
        bool *done = calloc(n ? n : 1, sizeof *done);
        if (!sel || !done) {
            free(sel), free(done), db_release(ps, n);
            return TSDB_ERR_NOMEM;
        }
        for (size_t k = 0; k < n; k++) {
            if (done[k])
                continue;
            size_t m = 0;
            for (size_t j = k; j < n; j++)
                if (!done[j] && ps[j]->partition == ps[k]->partition) {
                    done[j] = true;
                    if (pick(ctx, (uint32_t)v, ps[j]->partition, ps[j]->level, ps[j]->rows))
                        sel[m++] = ps[j];
                }
            size_t s = 0;
            int rc = m ? eng_settle(e, ps[k]->partition, sel, m, &s) : 0;
            *settled += s;
            if (rc && rc != TSDB_ERR_NOTFOUND && !first)
                first = rc;
        }
        free(sel), free(done);
        db_release(ps, n);
    }
    return first;
}

int tsdb_test_reencode(tsdb *t, bool suffix_only, size_t *reencoded)
{
    int first = 0;
    if (reencoded)
        *reencoded = 0;
    for (size_t v = 0; v < t->nvols; v++) {
        eng *e = t->vols[v];
        size_t n;
        part **ps;
        if (!e || !(ps = db_snapshot(e, INT64_MIN, INT64_MAX, &n)))
            continue;
        for (size_t a = 0; a < n;) {
            size_t b = a + 1;
            int64_t key = ps[a]->partition;
            while (b < n && ps[b]->partition == key)
                b++;
            size_t lo = a;
            if (suffix_only && b - lo >= 3)
                lo++; /* leave oldest part below so tombstones hiding older rows are exercised */
            bool has_ec = false, has_mark = false;
            for (size_t i = lo; i < b; i++) {
                struct ecpart *ep = atomic_load(&ps[i]->ec);
                has_ec |= ep != NULL && !ep->test_mark;
                has_mark |= ep != NULL && ep->test_mark;
            }
            if (has_ec && !has_mark && b - lo >= 2) {
                size_t take = b - lo > MAX_MERGE_PARTS ? MAX_MERGE_PARTS : b - lo;
                size_t got = 0;
                int rc = eng_reencode(e, key, ps + lo, take, &got);
                if (rc == 0 && got && reencoded)
                    (*reencoded)++;
                else if (rc && rc != TSDB_ERR_NOTFOUND && !first)
                    first = rc;
            }
            a = b;
        }
        db_release(ps, n);
    }
    return first;
}

/* test hook (tests/test_settle_oracle.c): the cache's count of granules read again as whole cells (their RAW bytes
 * failed the crc: a damaged chunk was met); drop: empty the cache and close its objects first, so the next queries
 * read the chunks */
uint64_t tsdb_test_ec_retries(tsdb *t, bool drop)
{
    eccache_counters c = {0};
    if (t->tier) {
        if (drop)
            eccache_test_drop(t->tier);
        eccache_get_counters(t->tier, &c);
    }
    return c.retries;
}

/* ---------------------------------------------------------------- states */

static int state_get(tsdb *t, tsdb_sid series, const char *name, bool create, uint32_t *code)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (!name || !*name)
        return TSDB_ERR_INVALID;
    if (!route(t, series, &e, &local))
        return route_fail(TSDB_ERR_NOTFOUND);
    if (create && t->opt.read_only)
        create = false;
    return eng_state(e, name, create, code);
}

int tsdb_state(tsdb *t, tsdb_sid series, const char *name, uint32_t *code)
{
    return state_get(t, series, name, true, code);
}

int tsdb_state_lookup(tsdb *t, tsdb_sid series, const char *name, uint32_t *code)
{
    return state_get(t, series, name, false, code);
}

const char *tsdb_state_name(tsdb *t, tsdb_sid series, uint32_t code)
{
    eng *e EREFM = NULL;
    uint32_t local;
    return route_meta(t, series, &e, &local) ? eng_state_name(e, code) : NULL;
}

const char *tsdb_series_path(tsdb *t, tsdb_sid id)
{
    eng *e EREFM = NULL;
    uint32_t local;
    if (!route_meta(t, id, &e, &local))
        return NULL;
    pthread_rwlock_rdlock(&t->lock);
    const char *p = t->paths[TSDB_SID_VOLUME(id)];
    pthread_rwlock_unlock(&t->lock);
    return p;
}

/* ---------------------------------------------------------------- writes */

typedef struct vals_buf {
    const void *slots;
    void *heap;
    size_t heap_bytes;
    bool scratch;
} vals_buf;

static void vals_release(vals_buf *b)
{
    if (b->scratch) {
        vals_scratch_put();
        b->scratch = false;
    } else if (b->heap) {
        tsdb_free_big(b->heap, b->heap_bytes);
        b->heap = NULL;
    }
}

/* A column as slots of its type: the caller's array when it already is one
 * (no nulls, not bool), else a converted copy in the thread's scratch (or heap). */
static int vals_import(const tsdb_values *in, size_t n, vals_buf *out)
{
    memset(out, 0, sizeof *out);
    if (!in || !type_valid(in->type) || (n && !in->values))
        return TSDB_ERR_INVALID;
    if (!in->valid && in->type != TSDB_BOOL) {
        out->slots = in->values;
        return 0;
    }
    size_t w = type_width(in->type);
    if (n > SIZE_MAX / w)
        return TSDB_ERR_NOMEM;
    size_t bytes = n ? n * w : 1;
    uint8_t *o = vals_scratch_take(bytes);
    if (o) {
        out->scratch = true;
    } else {
        o = malloc(bytes);
        if (!o)
            return TSDB_ERR_NOMEM;
        out->heap = o;
        out->heap_bytes = bytes;
    }
    uint64_t null = type_null(in->type);
    for (size_t i = 0; i < n; i++) {
        uint64_t x = in->type == TSDB_BOOL ? ((const uint8_t *)in->values)[i] != 0 : slot_get(in->values, w, i);
        if (in->valid && !((in->valid[i >> 3] >> (i & 7)) & 1))
            x = null;
        slot_put(o, w, i, x);
    }
    out->slots = o;
    return 0;
}

static int insert_series_slots(tsdb *t, int type, tsdb_sid series, const int64_t *ts, const void *v, size_t n,
                               uint32_t write_flags)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    return route_write(t, series, &e, &local) ? eng_insert_series_ex(e, type, local, ts, v, n, write_flags)
                                              : route_fail(TSDB_ERR_INVALID);
}

/* Rows of several series: split by volume, local ids, each volume written on
 * its own (a batch that spans volumes is durable per volume). The narrowed ids
 * and the split go in the thread's grow-only buffers (eng_insert_scratch): a
 * malloc per batch made every large insert fault its pages in again. */
static int insert_slots(tsdb *t, int type, const tsdb_sid *series, const int64_t *ts, const void *values, size_t n,
                        uint32_t write_flags)
{
    tierfill_clear_last_refused();
    partcap_clear_last_refused();
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if ((write_flags & ~(uint32_t)TSDB_WRITE_EXACT) != 0)
        return TSDB_ERR_INVALID;
    if (n && (!series || !ts || !values))
        return TSDB_ERR_INVALID;
    size_t w = type_width(type);
    uint32_t *ls = eng_insert_scratch(0, n * sizeof *ls);
    if (!ls)
        return TSDB_ERR_NOMEM;
    /* Run the single-volume narrowing pass before acquiring t->lock so O(N) work never holds
     * the handle rwlock (P-33). */
    bool one = true; /* every row in one volume: the engine takes it as it is, with the ids narrowed */
    int64_t v0 = 0;
    uint32_t top = 0;
    if (n) {
        /* the usual batch, every row in the first row's volume: one pass that vectorizes, then one check */
        uint64_t hi = series[0] >> 32, diff = 0;
        for (size_t i = 0; i < n; i++) {
            ls[i] = TSDB_SID_LOCAL(series[i]);
            top = ls[i] > top ? ls[i] : top;
            diff |= (series[i] >> 32) ^ hi;
        }
        v0 = sid_volume(series[0]);
        one = diff == 0;
    }
    if (one) {
        if (n && v0 < 0)
            return TSDB_ERR_INVALID;
        pthread_rwlock_rdlock(&t->lock);
        size_t nv = t->nvols;
        size_t vi = n ? (size_t)v0 : 0;
        if (n && vi >= nv) {
            pthread_rwlock_unlock(&t->lock);
            return TSDB_ERR_INVALID;
        }
        if (n && !t->vols[vi]) {
            bool held_elsewhere = t->cluster && t->cnames[vi];
            pthread_rwlock_unlock(&t->lock);
            return held_elsewhere ? TSDB_ERR_UNAVAILABLE : TSDB_ERR_INVALID;
        }
        if (n && top >= eng_series_count(t->vols[vi])) {
            pthread_rwlock_unlock(&t->lock);
            return TSDB_ERR_INVALID;
        }
        eng *e EREF = vi < nv ? t->vols[vi] : NULL;
        if (!e) {
            pthread_rwlock_unlock(&t->lock);
            return 0;
        }
        if (eng_refused(e)) {
            e = NULL, route_rc = TSDB_ERR_UNAVAILABLE;
        } else if (tierfill_is_full(e)) {
            tierfill_note_refusal(e, (uint32_t)vi);
            e = NULL, route_rc = TSDB_ERR_UNAVAILABLE;
        } else {
            eng_ref(e);
        }
        pthread_rwlock_unlock(&t->lock);
        return e ? eng_insert_ex(e, type, ls, ts, values, n, write_flags) : TSDB_ERR_UNAVAILABLE;
    }
    /* Multi-volume batch (!one, n >= 2): count rows and max local id per volume outside t->lock,
     * briefly lock t->lock only to validate touched volumes and take eng_ref()s, then unlock
     * immediately before running the O(N) scatter passes and eng_insert() calls. */
    size_t nv = 0;
    size_t cnt_s[65], pos_s[64];
    uint32_t max_loc_s[64], touched_s[64];
    eng *vols_s[64];
    size_t *cnt = NULL, *pos = NULL;
    uint32_t *max_loc = NULL, *touched = NULL;
    eng **vols = NULL;
    size_t ntouched = 0, nrefd = 0;
    int rc = 0;
    for (;;) {
        pthread_rwlock_rdlock(&t->lock);
        nv = t->nvols;
        pthread_rwlock_unlock(&t->lock);
        if (nv <= 64) {
            cnt = cnt_s;
            max_loc = max_loc_s;
            touched = touched_s;
            vols = vols_s;
            pos = pos_s;
            memset(cnt, 0, (nv + 1) * sizeof *cnt);
            if (nv)
                memset(vols, 0, nv * sizeof *vols);
        } else {
            cnt = calloc(nv + 1, sizeof *cnt);
            max_loc = malloc(nv * sizeof *max_loc);
            touched = malloc(nv * sizeof *touched);
            vols = calloc(nv, sizeof *vols);
            pos = malloc(nv * sizeof *pos);
            if (!cnt || !max_loc || !touched || !vols || !pos) {
                rc = TSDB_ERR_NOMEM;
                goto cleanup;
            }
        }
        ntouched = 0;
        bool saw_oob = false;
        for (size_t i = 0; i < n; i++) {
            int64_t v = sid_volume(series[i]);
            if (v < 0) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            if ((size_t)v >= nv) {
                saw_oob = true;
                break;
            }
            uint32_t loc = TSDB_SID_LOCAL(series[i]);
            if (cnt[v + 1] == 0) {
                touched[ntouched++] = (uint32_t)v;
                max_loc[v] = loc;
            } else if (loc > max_loc[v]) {
                max_loc[v] = loc;
            }
            cnt[v + 1]++;
        }
        if (rc != 0)
            goto cleanup;
        pthread_rwlock_rdlock(&t->lock);
        if (saw_oob && t->nvols > nv) {
            /* A volume was added concurrently while we counted; retry with the larger nv. */
            pthread_rwlock_unlock(&t->lock);
            if (nv > 64) {
                free(cnt);
                free(max_loc);
                free(touched);
                free(vols);
                free(pos);
                cnt = NULL, max_loc = NULL, touched = NULL, vols = NULL, pos = NULL;
            }
            continue;
        }
        /* every id first: an unknown one fails the whole batch before any volume writes a row */
        for (size_t ti = 0; ti < ntouched; ti++) {
            uint32_t v = touched[ti];
            if (!t->vols[v]) {
                rc = (t->cluster && t->cnames[v]) ? TSDB_ERR_UNAVAILABLE : TSDB_ERR_INVALID;
                break;
            }
            if (max_loc[v] >= eng_series_count(t->vols[v])) {
                rc = TSDB_ERR_INVALID;
                break;
            }
        }
        if (rc == 0 && saw_oob)
            rc = TSDB_ERR_INVALID;
        /* a reference on every volume that has rows; one quiesced, or a cluster volume held here as a replica
         * (it takes records only), refuses the call before any volume is written */
        if (rc == 0) {
            for (size_t ti = 0; ti < ntouched; ti++) {
                uint32_t v = touched[ti];
                eng *e = t->vols[v];
                if (t->crole && t->crole[v] == CVOL_REPLICA) {
                    rc = TSDB_ERR_READONLY;
                    break;
                }
                if (eng_refused(e)) {
                    rc = TSDB_ERR_UNAVAILABLE;
                    break;
                }
                if (tierfill_is_full(e)) {
                    tierfill_note_refusal(e, v);
                    rc = TSDB_ERR_UNAVAILABLE;
                    break;
                }
                vols[v] = eng_ref(e);
                nrefd = ti + 1;
            }
        }
        pthread_rwlock_unlock(&t->lock);
        break;
    }
    if (rc != 0)
        goto cleanup;
    int64_t *lt = eng_insert_scratch(1, n * sizeof *lt);
    uint8_t *lv = eng_insert_scratch(2, n * w);
    if (!lt || !lv) {
        rc = TSDB_ERR_NOMEM;
        goto cleanup;
    }
    for (size_t v = 1; v <= nv; v++)
        cnt[v] += cnt[v - 1];
    memcpy(pos, cnt, nv * sizeof *pos);
    for (size_t i = 0; i < n; i++) { /* stable: later rows stay later */
        size_t o = pos[TSDB_SID_VOLUME(series[i])]++;
        ls[o] = TSDB_SID_LOCAL(series[i]);
        lt[o] = ts[i];
        memcpy(lv + o * w, (const uint8_t *)values + i * w, w);
    }
    /* Pre-check per-partition part-count cap across every touched volume before writing to any volume.
     * Once all touched volumes pass, skip the redundant per-engine cap check inside the loop so a concurrent
     * flush on volume k cannot turn a partially-written multi-volume batch into UNAVAILABLE ("not applied"). */
    for (size_t ti = 0; rc == 0 && ti < ntouched; ti++) {
        uint32_t v = touched[ti];
        rc = eng_check_part_cap(vols[v], ls + cnt[v], 0, lt + cnt[v], cnt[v + 1] - cnt[v], -1, 0);
    }
    if (rc == 0 && partcap_test_after_precheck)
        partcap_test_after_precheck(partcap_test_after_precheck_arg);
    if (rc == 0) {
        bool prev_skip = partcap_set_skip(true);
        bool applied = false; /* a volume of the batch has its rows */
        for (size_t v = 0; rc == 0 && v < nv; v++)
            if (vols[v]) {
                rc = eng_insert_ex(vols[v], type, ls + cnt[v], lt + cnt[v], lv + cnt[v] * w, cnt[v + 1] - cnt[v],
                                   write_flags);
                applied |= rc == 0;
            }
        partcap_set_skip(prev_skip);
        /* Two cluster volumes led here are written one after the other, and the second leader may refuse by then (its
         * lease lapsed, a transfer drains it, it was deposed, the disk is full). UNAVAILABLE and READONLY (which tsdbd
         * turns into MOVED) tell the client "nothing was written, send it again", and a client did: the increments of a
         * counter in the first volume then counted twice (Specular D-24). The outcome is unknown instead. An error that
         * no retry changes (a row below a summary's horizon) keeps its code: the client must learn why. */
        if (applied && t->cluster && eng_test_mutant != MUT_SPLIT_REFUSED &&
            (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_READONLY || rc == TSDB_ERR_ABANDONED))
            rc = TSDB_ERR_INDETERMINATE;
    }
cleanup:
    for (size_t ti = 0; ti < nrefd; ti++)
        eng_unref(&vols[touched[ti]]);
    if (nv > 64) {
        free(cnt);
        free(max_loc);
        free(touched);
        free(vols);
        free(pos);
    }
    return rc;
}

int tsdb_insert_series(tsdb *t, tsdb_sid series, const int64_t *ts, const float *values, size_t n)
{
    return insert_series_slots(t, TSDB_FLOAT32, series, ts, values, n, 0);
}

int tsdb_append(tsdb *t, tsdb_sid series, int64_t ts, float value)
{
    return insert_series_slots(t, TSDB_FLOAT32, series, &ts, &value, 1, 0);
}

int tsdb_insert(tsdb *t, const tsdb_sid *series, const int64_t *ts, const float *values, size_t n)
{
    return insert_slots(t, TSDB_FLOAT32, series, ts, values, n, 0);
}

int tsdb_insert_values_ex(tsdb *t, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values, size_t n,
                          uint32_t write_flags)
{
    vals_buf vb;
    int rc = vals_import(values, n, &vb);
    if (rc == 0)
        rc = insert_slots(t, values->type, series, ts, vb.slots, n, write_flags);
    vals_release(&vb);
    return rc;
}

int tsdb_insert_values(tsdb *t, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values, size_t n)
{
    return tsdb_insert_values_ex(t, series, ts, values, n, 0);
}

int tsdb_insert_series_values_ex(tsdb *t, tsdb_sid series, const int64_t *ts, const tsdb_values *values, size_t n,
                                 uint32_t write_flags)
{
    vals_buf vb;
    int rc = vals_import(values, n, &vb);
    if (rc == 0)
        rc = insert_series_slots(t, values->type, series, ts, vb.slots, n, write_flags);
    vals_release(&vb);
    return rc;
}

int tsdb_insert_series_values(tsdb *t, tsdb_sid series, const int64_t *ts, const tsdb_values *values, size_t n)
{
    return tsdb_insert_series_values_ex(t, series, ts, values, n, 0);
}

int tsdb_counter_add(tsdb *t, tsdb_sid series, int64_t ts, int64_t delta)
{
    if (delta == INT64_MIN)
        return TSDB_ERR_INVALID;
    return insert_series_slots(t, TSDB_COUNTER, series, &ts, &delta, 1, 0);
}

int tsdb_counter_add_batch(tsdb *t, tsdb_sid series, const int64_t *ts, const int64_t *deltas, size_t n)
{
    if (n && (!ts || !deltas))
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < n; i++) {
        if (deltas[i] == INT64_MIN)
            return TSDB_ERR_INVALID;
    }
    return insert_series_slots(t, TSDB_COUNTER, series, ts, deltas, n, 0);
}

int tsdb_counter_total(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t *out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    *out = 0;
    tsdb_type ty;
    int rc = tsdb_series_type(t, series, &ty);
    if (rc != 0)
        return rc;
    if (ty != TSDB_COUNTER)
        return TSDB_ERR_INVALID;
    tsdb_bucket *b = NULL;
    size_t nb = 0;
    rc = tsdb_query_agg(t, series, start, end, 0, &b, &nb);
    if (rc == 0)
        *out = nb ? b[0].isum : 0;
    free(b);
    return rc;
}

/* ---------------------------------------------------- deletes, retention */

int tsdb_delete_range(tsdb *t, tsdb_sid series, int64_t start, int64_t end)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    return route(t, series, &e, &local) ? eng_delete_range(e, local, start, end) : route_fail(TSDB_ERR_INVALID);
}

int tsdb_replace_range_ex(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const int64_t *ts,
                          const tsdb_values *values, size_t n, uint32_t write_flags)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if ((write_flags & ~(uint32_t)TSDB_WRITE_EXACT) != 0)
        return TSDB_ERR_INVALID;
    /* n == 0 is a pure delete (eng_delete_range): must pass while FULL (D7). */
    if (!(n == 0 ? route(t, series, &e, &local) : route_write(t, series, &e, &local)))
        return route_fail(TSDB_ERR_INVALID);
    if (n == 0)
        return eng_delete_range(e, local, start, end);
    vals_buf vb;
    int rc = vals_import(values, n, &vb);
    if (rc == 0)
        rc = eng_replace_range_ex(e, values->type, local, start, end, ts, vb.slots, n, write_flags);
    vals_release(&vb);
    return rc;
}

int tsdb_replace_range(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const int64_t *ts,
                       const tsdb_values *values, size_t n)
{
    return tsdb_replace_range_ex(t, series, start, end, ts, values, n, 0);
}

int tsdb_set_retention(tsdb *t, tsdb_sid series, int64_t limit_ms)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    return route(t, series, &e, &local) ? eng_set_retention(e, local, limit_ms) : route_fail(TSDB_ERR_NOTFOUND);
}

int tsdb_set_retention_all(tsdb *t, int64_t limit_ms)
{
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (limit_ms < 0)
        return TSDB_ERR_INVALID;
    pthread_rwlock_rdlock(&t->lock);
    size_t n = t->nvols;
    eng **v = malloc(n * sizeof *v);
    bool *live = malloc(n * sizeof *live);
    if (v && live) {
        memcpy(v, t->vols, n * sizeof *v);
        for (size_t i = 0; i < n; i++)
            if ((live[i] = v[i] && !eng_refused(v[i])))
                eng_ref(v[i]);
    }
    pthread_rwlock_unlock(&t->lock);
    if (!v || !live) {
        free(v);
        free(live);
        return TSDB_ERR_NOMEM;
    }
    int rc = 0;
    for (size_t i = 0; i < n; i++) {
        int r = live[i] ? eng_set_retention_all(v[i], limit_ms) : v[i] ? TSDB_ERR_UNAVAILABLE : 0;
        rc = rc ? rc : r;
        if (live[i])
            eng_unref(&v[i]);
    }
    free(v);
    free(live);
    return rc;
}

int cvol_set_retention_all(tsdb *t, uint32_t number, int64_t limit_ms)
{
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (limit_ms < 0)
        return TSDB_ERR_INVALID;
    eng *e EREF = NULL;
    if (t->cluster) {
        e = tsdb_cvol_ref(t, number);
        if (!e)
            return TSDB_ERR_UNAVAILABLE;
    } else {
        pthread_rwlock_rdlock(&t->lock);
        if (number >= t->nvols) {
            pthread_rwlock_unlock(&t->lock);
            return TSDB_ERR_NOTFOUND;
        }
        e = t->vols[number];
        if (!e || eng_refused(e) || atomic_load_explicit(&e->quiesced, memory_order_acquire))
            e = NULL;
        if (e)
            eng_ref(e);
        pthread_rwlock_unlock(&t->lock);
        if (!e)
            return TSDB_ERR_UNAVAILABLE;
    }
    return eng_set_retention_all(e, limit_ms);
}

int tsdb_set_retention_multi(tsdb *t, const tsdb_sid *series, size_t n, int64_t limit_ms)
{
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    if (limit_ms < 0 || (n > 0 && !series))
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < n; i++) {
        eng *e EREF = NULL;
        uint32_t local;
        if (!route(t, series[i], &e, &local) || eng_series_type(e, local) < 0)
            return route_fail(TSDB_ERR_NOTFOUND);
        if (e->opt.read_only || e->rp)
            return TSDB_ERR_READONLY;
    }
    for (size_t i = 0; i < n; i++) {
        eng *e EREF = NULL;
        uint32_t local;
        if (!route(t, series[i], &e, &local))
            return route_fail(TSDB_ERR_NOTFOUND);
        int rc = eng_set_retention(e, local, limit_ms);
        if (rc)
            return rc;
    }
    return 0;
}

int tsdb_get_retention(tsdb *t, tsdb_sid series, int64_t *limit_ms)
{
    eng *e EREF = NULL;
    uint32_t local;
    if (!route(t, series, &e, &local) || eng_series_type(e, local) < 0)
        return route_fail(TSDB_ERR_NOTFOUND);
    *limit_ms = eng_retention(e, local);
    return 0;
}

int tsdb_get_retention_default(tsdb *t, int64_t *limit_ms)
{
    if (!t || !limit_ms)
        return TSDB_ERR_INVALID;
    eng *e EREF = NULL;
    pthread_rwlock_rdlock(&t->lock);
    if (!t->cluster && t->nvols > 0 && t->vols[0] && !eng_refused(t->vols[0])) {
        e = t->vols[0];
        eng_ref(e);
    } else {
        for (size_t i = 1; i < t->nvols; i++) {
            if (t->vols[i] && !eng_refused(t->vols[i])) {
                e = t->vols[i];
                eng_ref(e);
                break;
            }
        }
    }
    pthread_rwlock_unlock(&t->lock);
    *limit_ms = e ? eng_retention_default(e) : 0;
    return 0;
}

/* Runs fn on every volume; the first error wins. */
static int each(tsdb *t, int (*fn)(eng *))
{
    pthread_rwlock_rdlock(&t->lock);
    size_t n = t->nvols;
    eng **v = malloc(n * sizeof *v);
    bool *live = malloc(n * sizeof *live);
    if (v && live) {
        memcpy(v, t->vols, n * sizeof *v);
        for (size_t i = 0; i < n; i++)
            if ((live[i] = v[i] && !eng_refused(v[i])))
                eng_ref(v[i]);
    }
    pthread_rwlock_unlock(&t->lock);
    if (!v || !live) {
        free(v);
        free(live);
        return TSDB_ERR_NOMEM;
    }
    int rc = 0;
    for (size_t i = 0; i < n; i++) {
        int r = live[i] ? fn(v[i]) : v[i] ? TSDB_ERR_UNAVAILABLE : 0; /* a volume in recovery is not flushed or merged now */
        rc = rc ? rc : r;
        if (live[i])
            eng_unref(&v[i]);
    }
    free(v);
    free(live);
    return rc;
}

int tsdb_commit(tsdb *t) { return each(t, eng_commit); }

int tsdb_failed(tsdb *t, char *msg, size_t len)
{
    if (msg && len)
        msg[0] = '\0';
    pthread_rwlock_rdlock(&t->lock);
    int rc = 0;
    for (size_t i = 0; i < t->nvols && rc == 0; i++)
        rc = t->vols[i] ? eng_failed_msg(t->vols[i], msg, len) : 0;
    pthread_rwlock_unlock(&t->lock);
    return rc;
}
int tsdb_volume_failed(tsdb *t, uint32_t volume, char *msg, size_t len)
{
    if (msg && len)
        msg[0] = '\0';
    pthread_rwlock_rdlock(&t->lock);
    int rc = volume < t->nvols && t->vols[volume] ? eng_failed_msg(t->vols[volume], msg, len) : TSDB_ERR_INVALID;
    pthread_rwlock_unlock(&t->lock);
    return rc;
}
int tsdb_flush(tsdb *t) { return each(t, eng_flush); }
int tsdb_optimize(tsdb *t) { return each(t, eng_optimize); }

int tsdb_refresh(tsdb *t)
{
    int rc = each(t, eng_refresh);
    if (t->opt.read_only) { /* the volumes open first, as in tsdb_series_lookup */
        size_t n = reload_series(t, 0);
        volume_at(t, SIZE_MAX, true);
        reload_series(t, n);
    }
    return rc;
}

static int64_t drop_ts;
static pthread_mutex_t drop_lock = PTHREAD_MUTEX_INITIALIZER;
static int drop_one(eng *e) { return eng_drop_before(e, drop_ts); }

int tsdb_drop_before(tsdb *t, int64_t ts)
{
    pthread_mutex_lock(&drop_lock);
    drop_ts = ts;
    int rc = each(t, drop_one);
    pthread_mutex_unlock(&drop_lock);
    return rc;
}

/* --------------------------------------------------------------- queries */

__thread qstats *cur_qstats;
__thread bool cur_qstats_probe;
__thread uint32_t cur_qopt_flags;
__thread const tsdb_value_filter *cur_vfilter; /* the value filter of the calling thread's active query, or NULL */

/* A query's flags and filter for the engine below, and what an outer query had set: the engine's entries read them on
 * the calling thread (the filter once, vf_resolve; helpers get the resolved one). */
typedef struct qopt_scope {
    uint32_t flags;
    const tsdb_value_filter *vf;
} qopt_scope;

static qopt_scope qopt_enter(uint32_t flags, const tsdb_value_filter *vf)
{
    qopt_scope s = {cur_qopt_flags, cur_vfilter};
    cur_qopt_flags = flags;
    cur_vfilter = vf && vf->kind != TSDB_FILTER_NONE ? vf : NULL;
    return s;
}

static void qopt_leave(qopt_scope s)
{
    cur_qopt_flags = s.flags;
    cur_vfilter = s.vf;
}

static bool qopts_ok(const tsdb_query_opts *o) { return !o || (!(o->flags & ~TSDB_QOPT_APPROXIMATE) && vf_valid(&o->filter)); }
static __thread tsdb_query_stats last_stats;
static __thread uint64_t last_young_bytes;

/* One query's statistics. Queries built on others (points on raw, _ex on
 * plain) are counted once, by the outermost call. */
static void qs_begin(tsdb *t, qrun *r)
{
    r->outer = cur_qstats == NULL;
    if (!r->outer)
        return;
    r->reg = t->reg;
    r->sid = 0;
    memset(&r->q, 0, sizeof r->q);
    cur_qstats = &r->q;
    sched_group_begin(t->sched, &r->g, 0);
    clock_gettime(CLOCK_MONOTONIC, &r->t0);
}

void query_run_begin(tsdb *t, qrun *r, int cap)
{
    r->outer = true;
    r->reg = t->reg;
    r->sid = 0;
    memset(&r->q, 0, sizeof r->q);
    cur_qstats = &r->q;
    sched_group_begin(t->sched, &r->g, cap);
    clock_gettime(CLOCK_MONOTONIC, &r->t0);
}

sched *query_sched(tsdb *t) { return t->sched; }

void query_note_series(tsdb *t, tsdb_sid id)
{
    if (t->reg)
        qreg_hot_note(t->reg, id);
}

static void qs_end(qrun *r, int type, uint64_t result_rows)
{
    if (!r->outer)
        return;
    cur_qstats = NULL;
    sched_group_end(&r->g);
    struct timespec t1;
    clock_gettime(CLOCK_MONOTONIC, &t1);
    tsdb_query_stats *s = &last_stats;
    s->elapsed_s = (double)(t1.tv_sec - r->t0.tv_sec) + (double)(t1.tv_nsec - r->t0.tv_nsec) * 1e-9;
    s->rows_decoded = atomic_load(&r->q.rows_decoded);
    s->rows_from_stats = atomic_load(&r->q.rows_from_stats);
    s->memtable_rows = atomic_load(&r->q.memtable_rows);
    s->rows = s->rows_decoded + s->rows_from_stats + s->memtable_rows;
    s->bytes = s->rows * (8 + (type >= 0 ? type_width(type) : 4));
    s->bytes_read = atomic_load(&r->q.bytes_read);
    last_young_bytes = atomic_load(&r->q.young_bytes_read);
    s->parts = atomic_load(&r->q.parts);
    s->granules = atomic_load(&r->q.granules);
    s->granules_from_stats = atomic_load(&r->q.granules_from_stats);
    s->rows_from_summary = atomic_load(&r->q.rows_from_summary);
    s->granules_from_summary = atomic_load(&r->q.granules_from_summary);
    s->result_rows = result_rows;
    uint64_t ab = atomic_load(&r->q.lossy_abs_bits);
    uint64_t rb = atomic_load(&r->q.lossy_rel_bits);
    memcpy(&s->max_abs_error, &ab, 8);
    memcpy(&s->max_rel_error, &rb, 8);
    s->lossy_flags = (uint32_t)atomic_load(&r->q.lossy_flags);
    s->lossy_pad_ = 0;
    if (r->reg) { /* the handle's totals: a few stores into this thread's own block (stats.c) */
        uint64_t v[QC_N] = {[QC_QUERIES] = 1,
                            [QC_ROWS_DECODED] = s->rows_decoded,
                            [QC_ROWS_STATS] = s->rows_from_stats,
                            [QC_ROWS_MEM] = s->memtable_rows,
                            [QC_BYTES_READ] = s->bytes_read,
                            [QC_PARTS] = s->parts,
                            [QC_GRANULES] = s->granules,
                            [QC_GRANULES_STATS] = s->granules_from_stats,
                            [QC_RESULT_ROWS] = result_rows,
                            [QC_NS] = (uint64_t)((double)s->elapsed_s * 1e9)};
        qreg_add(r->reg, v, r->sid);
    }
}

void query_run_end(qrun *r, int type, uint64_t result_rows) { qs_end(r, type, result_rows); }

void tsdb_last_query_stats(tsdb_query_stats *out) { *out = last_stats; }

uint64_t eng_last_query_young_bytes(void) { return last_young_bytes; }

void query_stats_forget(void)
{
    memset(&last_stats, 0, sizeof last_stats);
    last_young_bytes = 0;
}

uint64_t eng_volume_lossy_series(tsdb *t, uint32_t vol)
{
    if (!t)
        return 0;
    pthread_rwlock_rdlock(&t->lock);
    eng *e EREF = (vol < t->nvols && t->vols[vol]) ? eng_ref(t->vols[vol]) : NULL;
    pthread_rwlock_unlock(&t->lock);
    return e ? eng_lossy_series_count(e) : 0;
}

int tsdb_query_totals_get(tsdb *t, tsdb_query_totals *out)
{
    memset(out, 0, sizeof *out);
    uint64_t v[QC_N] = {0};
    if (t->reg)
        qreg_totals(t->reg, v);
    out->queries = v[QC_QUERIES];
    out->rows_decoded = v[QC_ROWS_DECODED];
    out->rows_from_stats = v[QC_ROWS_STATS];
    out->rows_from_memtable = v[QC_ROWS_MEM];
    out->bytes_read = v[QC_BYTES_READ];
    out->parts = v[QC_PARTS];
    out->granules = v[QC_GRANULES];
    out->granules_from_stats = v[QC_GRANULES_STATS];
    out->result_rows = v[QC_RESULT_ROWS];
    out->query_ns = v[QC_NS];
    return 0;
}

/* float32 rows to a tsdb_raw_fn: the slots are the floats */
typedef struct f32_out {
    tsdb_raw_fn fn;
    void *ctx;
    uint64_t rows;
} f32_out;

static int f32_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    f32_out *o = arg;
    o->rows += n;
    return o->fn(o->ctx, ts, v, n);
}

int tsdb_query_raw_ex(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                      tsdb_raw_fn fn, void *ctx)
{
    if (!qopts_ok(opts))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    f32_out o = {fn, ctx, 0};
    qopt_scope qo = qopt_enter(opts ? opts->flags : 0, opts ? &opts->filter : NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0;
    if (rc == 0 && route_q(t, series, &er, &local, &rc)) {
        if (eng_series_type(er.e, local) != TSDB_FLOAT32)
            rc = TSDB_ERR_INVALID; /* tsdb_query_values reads every type */
        else
            rc = eng_query_raw_ex(er.e, local, start, end, opts && opts->order == TSDB_DESC, opts ? opts->limit : 0,
                                  f32_cb, &o);
    }
    qopt_leave(qo);
    qs_end(&qr, TSDB_FLOAT32, o.rows);
    return rc;
}

int tsdb_query_raw(tsdb *t, tsdb_sid series, int64_t start, int64_t end, tsdb_raw_fn fn, void *ctx)
{
    return tsdb_query_raw_ex(t, series, start, end, NULL, fn, ctx);
}

static int collect_cb(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    tsdb_points *p = ctx;
    if (p->n + n > p->cap) {
        size_t cap = MAX(MAX(p->cap * 2, p->n + n), (size_t)1024);
        int64_t *t2 = realloc(p->ts, cap * sizeof *t2);
        if (!t2)
            return 1;
        p->ts = t2;
        float *v2 = realloc(p->values, cap * sizeof *v2);
        if (!v2)
            return 1;
        p->values = v2;
        p->cap = cap;
    }
    memcpy(p->ts + p->n, ts, n * sizeof *ts);
    memcpy(p->values + p->n, v, n * sizeof *v);
    p->n += n;
    return 0;
}

int tsdb_query_points_ex(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                         tsdb_points *out)
{
    memset(out, 0, sizeof *out);
    int rc = tsdb_query_raw_ex(t, series, start, end, opts, collect_cb, out);
    if (rc == TSDB_ERR_STOPPED)
        rc = TSDB_ERR_NOMEM; /* collect_cb only stops when it cannot allocate */
    if (rc)
        tsdb_points_free(out);
    return rc;
}

int tsdb_query_points(tsdb *t, tsdb_sid series, int64_t start, int64_t end, tsdb_points *out)
{
    return tsdb_query_points_ex(t, series, start, end, NULL, out);
}

/* Slots to the caller's columns: a validity bitmap when a chunk holds nulls,
 * bools as bytes. */
typedef struct vals_out {
    tsdb_values_fn fn;
    void *ctx;
    int type;
    uint8_t *valid, *bytes;
    size_t cap;
    uint64_t rows;
} vals_out;

static int vals_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    vals_out *o = arg;
    o->rows += n;
    if (n > o->cap) {
        size_t cap = MAX(n, o->cap * 2);
        uint8_t *va = realloc(o->valid, (cap + 7) / 8);
        if (!va)
            return 1;
        o->valid = va;
        uint8_t *b = realloc(o->bytes, cap);
        if (!b)
            return 1;
        o->bytes = b;
        o->cap = cap;
    }
    size_t w = type_width(o->type);
    uint64_t null = type_null(o->type);
    bool nulls = false;
    memset(o->valid, 0, (n + 7) / 8);
    for (size_t i = 0; i < n; i++) {
        uint64_t x = slot_get(v, w, i);
        bool known = x != null;
        o->valid[i >> 3] |= (uint8_t)(known << (i & 7));
        nulls |= !known;
        if (o->type == TSDB_BOOL)
            o->bytes[i] = x == 1;
    }
    tsdb_values col = {(tsdb_type)o->type, o->type == TSDB_BOOL ? (const void *)o->bytes : v, nulls ? o->valid : NULL};
    return o->fn(o->ctx, ts, &col, n);
}

int tsdb_query_values(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                      tsdb_values_fn fn, void *ctx)
{
    if (!qopts_ok(opts))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    vals_out o = {fn, ctx, -1, NULL, NULL, 0, 0};
    qopt_scope qo = qopt_enter(opts ? opts->flags : 0, opts ? &opts->filter : NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0;
    if (rc == 0 && route_q(t, series, &er, &local, &rc) && (o.type = eng_series_type(er.e, local)) >= 0)
        rc = eng_query_raw_ex(er.e, local, start, end, opts && opts->order == TSDB_DESC, opts ? opts->limit : 0, vals_cb,
                              &o);
    qopt_leave(qo);
    qs_end(&qr, o.type, o.rows);
    free(o.valid);
    free(o.bytes);
    return rc;
}

/* ---- the latest row (latest.c) ----
 * The ids are routed, sorted by (engine, local id) and cut into chunks of one engine: a chunk is answered from one
 * cut of its engine, on the query scheduler's threads. */
#define LATEST_CHUNK 4096
typedef struct latest_item {
    eng *e;
    uint32_t local;
    uint32_t idx; /* position in the caller's arrays */
    uint64_t finer_seq;
} latest_item;

typedef struct latest_job {
    const latest_item *it;
    size_t nchunks;
    const size_t *cstart; /* chunk c: items [cstart[c], cstart[c + 1]) */
    const int64_t *ends;
    int64_t end;
    bool with_nulls;
    tsdb_latest_result *out;
    atomic_size_t next;
    atomic_int rc;
    atomic_int cold_err;
} latest_job;

static int cmp_latest_item(const void *a, const void *b)
{
    const latest_item *x = a, *y = b;
    if (x->e != y->e)
        return (uintptr_t)x->e < (uintptr_t)y->e ? -1 : 1;
    return (x->local > y->local) - (x->local < y->local);
}

static void latest_fill(tsdb_latest_result *o, const latest_row *r)
{
    memset(o, 0, sizeof *o);
    o->status = r->status;
    o->kind = r->kind;
    o->type = r->status ? 0 : r->type;
    if (r->status || r->kind == TSDB_LATEST_NONE)
        return;
    o->ts = r->ts;
    if (r->kind != TSDB_LATEST_VALUE)
        return;
    switch (r->type) {
    case TSDB_FLOAT32: { uint32_t b = (uint32_t)r->slot; memcpy(&o->v.f32, &b, 4); break; }
    case TSDB_FLOAT64: memcpy(&o->v.f64, &r->slot, 8); break;
    case TSDB_INT64:
    case TSDB_COUNTER: o->v.i64 = (int64_t)r->slot; break;
    case TSDB_BOOL: o->v.b = (uint8_t)(r->slot == 1); break;
    default: o->v.state = (uint32_t)r->slot; break;
    }
}

static void latest_worker(void *arg, int idx)
{
    (void)idx;
    latest_job *j = arg;
    eccache_clear_thread_err();
    uint32_t *local = NULL;
    int64_t *ends = NULL;
    latest_row *rows = NULL;
    size_t cap = 0;
    size_t c;
    while ((c = atomic_fetch_add(&j->next, 1)) < j->nchunks) {
        if (atomic_load(&j->rc))
            break;
        size_t a = j->cstart[c], n = j->cstart[c + 1] - a;
        int rc = 0;
        if (n > cap) {
            uint32_t *nl = realloc(local, n * sizeof *nl);
            if (nl)
                local = nl;
            int64_t *ne = j->ends ? realloc(ends, n * sizeof *ne) : NULL;
            if (ne)
                ends = ne;
            latest_row *nr = realloc(rows, n * sizeof *nr);
            if (nr)
                rows = nr;
            if (!nl || !nr || (j->ends && !ne))
                rc = TSDB_ERR_NOMEM;
            else
                cap = n;
        }
        for (size_t i = 0; rc == 0 && i < n; i++) {
            local[i] = j->it[a + i].local;
            if (ends)
                ends[i] = j->ends[j->it[a + i].idx];
        }
        if (rc == 0)
            rc = eng_latest(j->it[a].e, local, n, ends, j->end, j->with_nulls, rows);
        for (size_t i = 0; rc == 0 && i < n; i++)
            latest_fill(&j->out[j->it[a + i].idx], &rows[i]);
        if (rc)
            atomic_store(&j->rc, rc);
    }
    {
        int ce = eccache_take_thread_err();
        if (ce != 0)
            atomic_store(&j->cold_err, ce);
    }
    free(local);
    free(ends);
    free(rows);
}

typedef struct lvol_ent {
    uint32_t vol;
    eng *e;       /* eng_ref held once while non-NULL */
    uint32_t cnt; /* eng_series_count(e) */
    int rc;       /* 0 or TSDB_ERR_UNAVAILABLE */
    bool used;
    bool refreshed; /* follower reloaded and found a new series on this volume */
} lvol_ent;

typedef struct lvol_map {
    lvol_ent *e;
    size_t cap, nused;
    bool heap;
} lvol_map;

static lvol_ent *lvol_find(lvol_map *vm, uint32_t vol, bool insert)
{
    if (insert && (vm->nused + 1) * 2 > vm->cap) {
        size_t ncap = vm->cap * 2;
        lvol_ent *ne = calloc(ncap, sizeof *ne);
        if (!ne)
            return NULL;
        for (size_t i = 0; i < vm->cap; i++) {
            if (!vm->e[i].used)
                continue;
            size_t h = (size_t)(vm->e[i].vol * 2654435761u) & (ncap - 1);
            while (ne[h].used)
                h = (h + 1) & (ncap - 1);
            ne[h] = vm->e[i];
        }
        if (vm->heap)
            free(vm->e);
        vm->e = ne;
        vm->cap = ncap;
        vm->heap = true;
    }
    size_t mask = vm->cap - 1;
    size_t h = (size_t)(vol * 2654435761u) & mask;
    while (vm->e[h].used) {
        if (vm->e[h].vol == vol)
            return &vm->e[h];
        h = (h + 1) & mask;
    }
    if (!insert)
        return NULL;
    vm->e[h] = (lvol_ent){.vol = vol, .used = true};
    vm->nused++;
    return &vm->e[h];
}

static int miss_push(size_t **miss, size_t *nmiss, size_t *cap, size_t idx)
{
    if (*nmiss == *cap) {
        size_t nc = *cap ? *cap * 2 : 64;
        size_t *nm = realloc(*miss, nc * sizeof *nm);
        if (!nm)
            return TSDB_ERR_NOMEM;
        *miss = nm;
        *cap = nc;
    }
    (*miss)[(*nmiss)++] = idx;
    return 0;
}

int tsdb_latest(tsdb *t, const tsdb_sid *ids, size_t n, const tsdb_latest_opts *opts, tsdb_latest_result *out)
{
    if (n > (size_t)1 << 20)
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < n; i++) {
        memset(&out[i], 0, sizeof out[i]);
        out[i].status = TSDB_ERR_NOTFOUND;
        out[i].kind = TSDB_LATEST_NONE;
    }
    if (n == 0) {
        if (!cur_qstats)
            query_stats_forget();
        return 0;
    }
    latest_item *it = malloc(n * sizeof *it);
    size_t *cstart = malloc((n + 2) * sizeof *cstart);
    if (!it || !cstart) {
        free(it);
        free(cstart);
        return TSDB_ERR_NOMEM;
    }
    lvol_ent stack_vm[64];
    memset(stack_vm, 0, sizeof stack_vm);
    lvol_map vm = {.e = stack_vm, .cap = 64, .nused = 0, .heap = false};
    size_t *miss = NULL, nmiss = 0, miss_cap = 0;
    bool ro = t->opt.read_only;
    int rc = 0;
    size_t m = 0;

    /* Single read-lock pass: resolve and eng_ref once per distinct volume instead of per ID. */
    pthread_rwlock_rdlock(&t->lock);
    size_t nv = t->nvols;
    uint32_t last_vol = UINT32_MAX;
    lvol_ent *last_ent = NULL;
    for (size_t i = 0; i < n; i++) {
        int64_t v = sid_volume(ids[i]);
        if (v < 0)
            continue;
        if ((size_t)v >= nv) {
            if (ro && (rc = miss_push(&miss, &nmiss, &miss_cap, i)) != 0)
                break;
            continue;
        }
        uint32_t vu = (uint32_t)v;
        lvol_ent *ent = (vu == last_vol) ? last_ent : lvol_find(&vm, vu, false);
        if (!ent) {
            ent = lvol_find(&vm, vu, true);
            if (!ent) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            eng *ve = t->vols[v];
            if (!ve) {
                ent->rc = (t->cluster && t->cnames[v]) ? TSDB_ERR_UNAVAILABLE : 0;
            } else if (eng_refused(ve)) {
                ent->rc = TSDB_ERR_UNAVAILABLE;
            } else {
                ent->e = eng_ref(ve);
                ent->cnt = eng_series_count(ve);
            }
        }
        last_vol = vu;
        last_ent = ent;
        if (ent->e) {
            uint32_t local = TSDB_SID_LOCAL(ids[i]);
            if (local < ent->cnt) {
                it[m++] = (latest_item){ent->e, local, (uint32_t)i, 0};
            } else if (ro && (rc = miss_push(&miss, &nmiss, &miss_cap, i)) != 0) {
                break;
            }
        } else if (ent->rc) {
            out[i].status = ent->rc; /* a quiesced volume: UNAVAILABLE, not NOTFOUND (ha.md 15.5) */
        } else if (ro && (rc = miss_push(&miss, &nmiss, &miss_cap, i)) != 0) {
            break;
        }
    }
    pthread_rwlock_unlock(&t->lock);

    /* Follower catch-up for any missed IDs: reload each distinct missed volume once, then re-resolve under one lock. */
    if (rc == 0 && nmiss) {
        uint64_t seen[1024] = {0}; /* sid_volume() returns 0..65534 (< 65536) */
        for (size_t k = 0; k < nmiss; k++) {
            uint32_t vu = (uint32_t)sid_volume(ids[miss[k]]);
            if (vu >= 65536)
                continue;
            uint64_t bit = (uint64_t)1 << (vu & 63);
            if (seen[vu >> 6] & bit)
                continue;
            seen[vu >> 6] |= bit;
            eng *ve = volume_at(t, vu, true);
            if (ve)
                (void)eng_series_reload(ve);
        }
        pthread_rwlock_rdlock(&t->lock);
        nv = t->nvols;
        for (size_t k = 0; k < nmiss; k++) {
            size_t idx = miss[k];
            int64_t v = sid_volume(ids[idx]);
            if (v < 0 || (size_t)v >= nv)
                continue;
            uint32_t vu = (uint32_t)v;
            lvol_ent *ent = lvol_find(&vm, vu, true);
            if (!ent) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            if (!ent->e) {
                eng *ve = t->vols[v];
                if (!ve) {
                    ent->rc = (t->cluster && t->cnames[v]) ? TSDB_ERR_UNAVAILABLE : 0;
                } else if (eng_refused(ve)) {
                    ent->rc = TSDB_ERR_UNAVAILABLE;
                } else {
                    ent->e = eng_ref(ve);
                    ent->cnt = eng_series_count(ve);
                }
            } else {
                ent->cnt = eng_series_count(ent->e);
            }
            if (ent->e) {
                uint32_t local = TSDB_SID_LOCAL(ids[idx]);
                if (local < ent->cnt) {
                    it[m++] = (latest_item){ent->e, local, (uint32_t)idx, 0};
                    ent->refreshed = true;
                }
            } else if (ent->rc) {
                out[idx].status = ent->rc;
            }
        }
        pthread_rwlock_unlock(&t->lock);
        for (size_t k = 0; rc == 0 && k < vm.cap; k++)
            if (vm.e[k].used && vm.e[k].refreshed && vm.e[k].e)
                eng_refresh(vm.e[k].e);
    }
    free(miss);

    if (rc == 0 && m) {
        qsort(it, m, sizeof *it, cmp_latest_item);
        size_t nc = 0;
        for (size_t i = 0; i < m; i++) {
            if (i == 0 || it[i].e != it[i - 1].e || (i - cstart[nc - 1]) >= LATEST_CHUNK)
                cstart[nc++] = i;
            /* W15: capture lossy_finer_seq before latest_worker runs. */
            if (i == 0 || it[i].e != it[i - 1].e)
                it[i].finer_seq = atomic_load_explicit(&it[i].e->lossy_finer_seq, memory_order_acquire);
            else
                it[i].finer_seq = it[i - 1].finer_seq;
        }
        cstart[nc] = m;
        if (nc) {
            latest_job j = {.it = it, .nchunks = nc, .cstart = cstart, .ends = opts ? opts->ends : NULL,
                            .end = opts && !opts->ends ? opts->end : TSDB_TS_MAX, .with_nulls = opts && opts->with_nulls,
                            .out = out};
            atomic_init(&j.next, 0);
            atomic_init(&j.rc, 0);
            atomic_init(&j.cold_err, 0);
            qrun qr;
            qs_begin(t, &qr);
            int want = opts && opts->threads > 0 ? opts->threads : 1 << 20; /* the group's cap clamps it */
            if ((size_t)want > nc)
                want = (int)nc;
            sched_run(t->sched, want, latest_worker, &j);
            rc = atomic_load(&j.rc);
            int ce = atomic_load(&j.cold_err);
            if (ce != 0)
                eccache_note_thread_err(ce);
            /* A2/A3: compute lossy bounds on calling thread after worker jobs join. */
            if (rc == 0) {
                for (size_t i = 0; i < m; i++) {
                    const tsdb_latest_result *lr = &out[it[i].idx];
                    if (lr->status != 0)
                        continue;
                    int64_t qend = opts && opts->ends ? opts->ends[it[i].idx] : (opts ? opts->end : TSDB_TS_MAX);
                    if (lr->kind == TSDB_LATEST_VALUE && lr->ts < INT64_MAX) {
                        lossy_note_qstats(it[i].e, it[i].local, lr->ts, lr->ts + 1, it[i].finer_seq);
                        int64_t fend = qend > lr->ts ? qend : lr->ts + 1;
                        lossy_note_qstats_filter(it[i].e, it[i].local, lr->ts, fend, it[i].finer_seq);
                    } else if (lr->kind == TSDB_LATEST_NONE) {
                        lossy_note_qstats_filter(it[i].e, it[i].local, TSDB_TS_MIN, qend, it[i].finer_seq);
                    } else if (lr->kind == TSDB_LATEST_NULL && lr->ts < INT64_MAX) {
                        int64_t fend = qend > lr->ts ? qend : lr->ts + 1;
                        lossy_note_qstats_filter(it[i].e, it[i].local, lr->ts, fend, it[i].finer_seq);
                    }
                }
            }
            qs_end(&qr, -1, m);
        }
    } else if (rc == 0 && m == 0 && !cur_qstats) {
        query_stats_forget(); /* A4b: empty/all-notfound latest call resets last_stats to 0 */
    }
    for (size_t k = 0; k < vm.cap; k++)
        if (vm.e[k].used && vm.e[k].e)
            eng_unref(&vm.e[k].e);
    if (vm.heap)
        free(vm.e);
    free(it);
    free(cstart);
    return rc;
}

/* LTTB's points newest first, or only the first `limit` of them: the engine sends them in the order asked for
 * (newest first is a backwards read when every point is kept, else a ring of at most min(limit, threshold)
 * chosen points), and this cuts them to the limit. */
typedef struct lttb_limit {
    vals_out *o;
    size_t limit, sent;
    bool stopped; /* by the caller's callback, not by the limit */
} lttb_limit;

static int lttb_limit_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    lttb_limit *l = arg;
    size_t m = l->limit ? MIN(n, l->limit - l->sent) : n;
    l->sent += m;
    if (m && vals_cb(l->o, ts, v, m)) {
        l->stopped = true;
        return 1;
    }
    return l->limit && l->sent >= l->limit;
}

int tsdb_query_lttb_ex(tsdb *t, tsdb_sid series, int64_t start, int64_t end, size_t threshold,
                       const tsdb_query_opts *opts, tsdb_values_fn fn, void *ctx)
{
    if (threshold < 3 || !qopts_ok(opts))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    vals_out o = {fn, ctx, -1, NULL, NULL, 0, 0};
    lttb_limit l = {.o = &o, .limit = opts ? opts->limit : 0};
    bool desc = opts && opts->order == TSDB_DESC;
    qopt_scope qo = qopt_enter(opts ? opts->flags : 0, opts ? &opts->filter : NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0;
    if (rc == 0 && route_q(t, series, &er, &local, &rc) && (o.type = eng_series_type(er.e, local)) >= 0) {
        rc = eng_query_lttb(er.e, local, start, end, threshold, desc, l.limit, l.limit ? lttb_limit_cb : vals_cb,
                            l.limit ? (void *)&l : &o);
        if (rc == TSDB_ERR_STOPPED && l.limit && l.sent >= l.limit && !l.stopped)
            rc = 0; /* stopped at the limit */
    }
    qopt_leave(qo);
    qs_end(&qr, o.type, o.rows);
    free(o.valid);
    free(o.bytes);
    return rc;
}

int tsdb_query_lttb(tsdb *t, tsdb_sid series, int64_t start, int64_t end, size_t threshold, tsdb_values_fn fn,
                    void *ctx)
{
    return tsdb_query_lttb_ex(t, series, start, end, threshold, NULL, fn, ctx);
}

/* Aggregates, calendar groups and bounds: one router. The engine applies order and limit, computing only
 * about the buckets it returns (bucket_windows in src/query.c). */
static int query_group(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const bucketer *bk,
                       const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout)
{
    if (!qopts_ok(opts)) {
        *out = NULL;
        *nout = 0;
        return TSDB_ERR_INVALID;
    }
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    qopt_scope qo = qopt_enter(opts ? opts->flags : 0, opts ? &opts->filter : NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0, type = -1;
    if (rc == 0 && route_q(t, series, &er, &local, &rc)) {
        type = eng_series_type(er.e, local);
        rc = eng_query_group(er.e, local, start, end, bk, opts && opts->order == TSDB_DESC, opts ? opts->limit : 0,
                             out, nout);
    }
    qopt_leave(qo);
    qs_end(&qr, type, *nout);
    return rc;
}

int tsdb_query_agg_ex(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                      const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (interval_ms < 0)
        return TSDB_ERR_INVALID;
    bucketer bk = {.kind = interval_ms ? BK_FIXED : BK_ONE, .start = start, .interval = interval_ms};
    return query_group(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_agg(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms, tsdb_bucket **out,
                   size_t *nout)
{
    return tsdb_query_agg_ex(t, series, start, end, interval_ms, NULL, out, nout);
}

int tsdb_query_group_ex(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                        const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    bucketer bk;
    int rc = bucketer_init(&bk, start, group); /* NULL: one bucket */
    return rc ? rc : query_group(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_group(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                     tsdb_bucket **out, size_t *nout)
{
    return tsdb_query_group_ex(t, series, start, end, group, NULL, out, nout);
}

/* Time-weighted averages: one router for the interval, group and bounds forms. */
static int query_twa(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const bucketer *bk,
                     const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout)
{
    eroute er EROUTE = {0};
    uint32_t local;
    tsdb_twa_opts def = {0};
    if (!opts)
        opts = &def;
    if (opts->flags & ~TSDB_QOPT_APPROXIMATE) {
        *out = NULL;
        *nout = 0;
        return TSDB_ERR_INVALID;
    }
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    qopt_scope qo = qopt_enter(opts->flags, NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0, type = -1;
    if (rc == 0 && route_q(t, series, &er, &local, &rc)) {
        type = eng_series_type(er.e, local);
        rc = eng_query_twa(er.e, local, start, end, bk, opts, out, nout);
    }
    qopt_leave(qo);
    qs_end(&qr, type, *nout);
    return rc;
}

int tsdb_query_twa(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                   const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (interval_ms < 0)
        return TSDB_ERR_INVALID;
    bucketer bk = {.kind = interval_ms ? BK_FIXED : BK_ONE, .start = start, .interval = interval_ms};
    return query_twa(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_twa_group(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                         const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    bucketer bk;
    int rc = bucketer_init(&bk, start, group);
    return rc ? rc : query_twa(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_twa_bounds(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                          const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout)
{
    void *o;
    int rc = query_bounds_of(t, TSDB_MULTI_TWA, series, start, end, bounds, n, false, NULL, opts, &o, nout);
    *out = o;
    return rc;
}

int tsdb_query_bounds(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                      const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout)
{
    void *o;
    int rc = query_bounds_of(t, TSDB_MULTI_BUCKETS, series, start, end, bounds, n, false, opts, NULL, &o, nout);
    *out = o;
    return rc;
}

/* The spread: one router for the interval, group and bounds forms, like query_twa. */
static int query_spread(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const bucketer *bk,
                        const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout)
{
    if (!qopts_ok(opts)) {
        *out = NULL;
        *nout = 0;
        return TSDB_ERR_INVALID;
    }
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    qopt_scope qo = qopt_enter(opts ? opts->flags : 0, opts ? &opts->filter : NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0, type = -1;
    if (rc == 0 && route_q(t, series, &er, &local, &rc)) {
        type = eng_series_type(er.e, local);
        rc = eng_query_spread(er.e, local, start, end, bk, opts && opts->order == TSDB_DESC, opts ? opts->limit : 0,
                              out, nout);
    }
    qopt_leave(qo);
    qs_end(&qr, type, *nout);
    return rc;
}

int tsdb_query_spread(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                      const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (interval_ms < 0)
        return TSDB_ERR_INVALID;
    bucketer bk = {.kind = interval_ms ? BK_FIXED : BK_ONE, .start = start, .interval = interval_ms};
    return query_spread(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_spread_group(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                            const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    bucketer bk;
    int rc = bucketer_init(&bk, start, group);
    return rc ? rc : query_spread(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_spread_bounds(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds,
                             size_t n, const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout)
{
    void *o;
    int rc = query_bounds_of(t, TSDB_MULTI_SPREAD, series, start, end, bounds, n, false, opts, NULL, &o, nout);
    *out = o;
    return rc;
}

/* The first and last values: one router for the interval, group and bounds forms, like query_spread. */
static int query_first_last(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const bucketer *bk,
                            const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout)
{
    if (!qopts_ok(opts)) {
        *out = NULL;
        *nout = 0;
        return TSDB_ERR_INVALID;
    }
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    qopt_scope qo = qopt_enter(opts ? opts->flags : 0, opts ? &opts->filter : NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0, type = -1;
    if (rc == 0 && route_q(t, series, &er, &local, &rc)) {
        type = eng_series_type(er.e, local);
        rc = eng_query_first_last(er.e, local, start, end, bk, opts && opts->order == TSDB_DESC,
                                  opts ? opts->limit : 0, out, nout);
    }
    qopt_leave(qo);
    qs_end(&qr, type, *nout);
    return rc;
}

int tsdb_query_first_last(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                          const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (interval_ms < 0)
        return TSDB_ERR_INVALID;
    bucketer bk = {.kind = interval_ms ? BK_FIXED : BK_ONE, .start = start, .interval = interval_ms};
    return query_first_last(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_first_last_group(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                                const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    bucketer bk;
    int rc = bucketer_init(&bk, start, group);
    return rc ? rc : query_first_last(t, series, start, end, &bk, opts, out, nout);
}

int tsdb_query_first_last_bounds(tsdb *t, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds,
                                 size_t n, const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout)
{
    void *o;
    int rc = query_bounds_of(t, TSDB_MULTI_FIRST_LAST, series, start, end, bounds, n, false, opts, NULL, &o, nout);
    *out = o;
    return rc;
}

/* The engine names the type of the values it is about to send (PREVIOUS and NEAREST the series', the curves float64). */
int tsdb_query_resample(tsdb *t, tsdb_sid series, int64_t start, int64_t end, int64_t step_ms,
                        const tsdb_resample_opts *opts, tsdb_values_fn fn, void *ctx)
{
    tsdb_resample_opts def = {0};
    if (!opts)
        opts = &def;
    if (step_ms < 0 || opts->max_gap_ms < 0 || (int)opts->method < TSDB_RESAMPLE_PREVIOUS ||
        (int)opts->method > TSDB_RESAMPLE_AKIMA || (opts->flags & ~TSDB_QOPT_APPROXIMATE))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    qrun qr;
    qs_begin(t, &qr);
    qr.sid = series; /* a candidate for the hot-reads list */
    vals_out o = {fn, ctx, -1, NULL, NULL, 0, 0};
    qopt_scope qo = qopt_enter(opts->flags, NULL);
    int rc = sid_malformed(series) ? TSDB_ERR_INVALID : 0;
    if (rc == 0 && route_q(t, series, &er, &local, &rc) && (o.type = eng_series_type(er.e, local)) >= 0) {
        if (opts->method >= TSDB_RESAMPLE_LINEAR)
            rc = o.type == TSDB_BOOL || o.type == TSDB_STATE ? TSDB_ERR_INVALID : (o.type = TSDB_FLOAT64, 0);
        if (rc == 0)
            rc = eng_query_resample(er.e, local, start, end, step_ms, opts, vals_cb, &o);
    }
    qopt_leave(qo);
    qs_end(&qr, o.type, o.rows);
    free(o.valid);
    free(o.bytes);
    return rc;
}

int query_filter_ok(tsdb *t, tsdb_sid series, const tsdb_query_opts *o)
{
    if (!o || o->filter.kind == TSDB_FILTER_NONE || vf_test_mutant == VF_MUT_EMPTY) /* planted: no rows, no check */
        return 0;
    if (!qopts_ok(o))
        return TSDB_ERR_INVALID;
    eroute er EROUTE = {0};
    uint32_t local;
    int rc = 0;
    if (!route_q(t, series, &er, &local, &rc))
        return rc;
    int type = eng_series_type(er.e, local);
    vfilter f;
    const vfilter *use;
    return type < 0 ? 0 : vf_resolve(&o->filter, type, &f, &use);
}

int query_bounds_of(tsdb *t, int kind, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                    bool checked, const tsdb_query_opts *opts, const tsdb_twa_opts *twa, void **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    bucketer bk;
    int rc = bounds ? bucketer_bounds(&bk, bounds, n, checked) : TSDB_ERR_INVALID;
    if (rc)
        return rc;
    if (start < bounds[0]) /* rows (TWA: segments) before the first bound belong to no bucket */
        start = bounds[0];
    if (kind == TSDB_MULTI_TWA) {
        tsdb_twa_bucket *o = NULL;
        rc = query_twa(t, series, start, end, &bk, twa, &o, nout);
        *out = o;
    } else if (kind == TSDB_MULTI_SPREAD) {
        tsdb_spread_bucket *o = NULL;
        rc = query_spread(t, series, start, end, &bk, opts, &o, nout);
        *out = o;
    } else if (kind == TSDB_MULTI_FIRST_LAST) {
        tsdb_first_last_bucket *o = NULL;
        rc = query_first_last(t, series, start, end, &bk, opts, &o, nout);
        *out = o;
    } else {
        tsdb_bucket *o = NULL;
        rc = query_group(t, series, start, end, &bk, opts, &o, nout);
        *out = o;
    }
    return rc;
}

/* ----------------------------------------------------------- inspection */

int tsdb_get_stats(tsdb *t, tsdb_stats *st)
{
    memset(st, 0, sizeof *st);
    pthread_rwlock_rdlock(&t->lock);
    for (size_t i = 0; i < t->nvols; i++) {
        tsdb_stats s;
        if (!t->vols[i])
            continue;
        eng_get_stats(t->vols[i], &s);
        st->parts += s.parts;
        st->partitions += s.partitions;
        st->rows += s.rows;
        st->bytes += s.bytes;
        st->merges += s.merges;
        st->merged_rows += s.merged_rows;
        st->passthrough_granules += s.passthrough_granules;
        st->memtable_rows += s.memtable_rows;
        st->broken_parts += s.broken_parts;
        st->follow_errors += s.follow_errors;
    }
    pthread_rwlock_unlock(&t->lock);
    return 0;
}

/* The per-volume inspections take a meta reference and let go of the read lock before they walk the engine: the
 * walk takes db->lock, and a repld volume thread takes the read lock (tsdb_cvol_ref) under its mutex, which a writer
 * holding buf_lock waits for, under db->lock (tsan: test_cluster writerfail, whose failed volume tsdbd's failwatch
 * inspects). A meta reference keeps the engine from being freed without holding up tsdb_volume_idle: these answer for
 * a failed or quiesced volume too. */
int tsdb_get_volume_stats(tsdb *t, uint32_t volume, tsdb_volume_stats *st)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e EREFM = volume < t->nvols && t->vols[volume] ? eng_ref_meta(t->vols[volume]) : NULL;
    pthread_rwlock_unlock(&t->lock);
    return e ? eng_get_volume_stats(e, st) : TSDB_ERR_INVALID;
}

int tsdb_get_latest_stats(tsdb *t, uint32_t volume, tsdb_latest_stats *st)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e EREFM = volume < t->nvols && t->vols[volume] ? eng_ref_meta(t->vols[volume]) : NULL;
    pthread_rwlock_unlock(&t->lock);
    if (!e)
        return TSDB_ERR_INVALID;
    latest_info(e, st);
    return 0;
}

int tsdb_stats_settle(tsdb *t, int timeout_ms)
{
    pthread_rwlock_rdlock(&t->lock);
    size_t n = t->nvols;
    eng **es = malloc((n ? n : 1) * sizeof *es);
    for (size_t i = 0; es && i < n; i++)
        es[i] = t->vols[i] ? eng_ref(t->vols[i]) : NULL;
    pthread_rwlock_unlock(&t->lock);
    if (!es)
        return TSDB_ERR_NOMEM;
    int rc = 0;
    for (size_t i = 0; i < n; i++) {
        int r = rc || !es[i] ? 0 : stats_settle(es[i], timeout_ms);
        rc = rc ? rc : r;
        eng_unref(&es[i]);
    }
    free(es);
    return rc;
}

/* Per-series numbers (stats.c sscx_run). Chunks of at most 256 ids in request order; within a chunk the ids of a
 * volume are sorted, so each part's runs are met in order. The probes of every chunk are charged to one budget:
 * once it is spent the call stops at a chunk boundary and says how far it got (the caller asks again). */
#define SSTATS_CHUNK 256
#define SSTATS_MAX_IDS 65536
#define SSTATS_BUDGET 100000000ull
atomic_uint_fast64_t sstats_budget = SSTATS_BUDGET;

typedef struct sskey {
    uint64_t id;
    size_t at; /* index in the chunk */
} sskey;

static int sskey_cmp(const void *a, const void *b)
{
    const sskey *x = a, *y = b;
    return (x->id > y->id) - (x->id < y->id);
}

int tsdb_series_stats(tsdb *t, const tsdb_sid *ids, size_t n, int flags, tsdb_series_stat *out, size_t *done)
{
    if (!done)
        return TSDB_ERR_INVALID;
    *done = 0;
    if ((flags & ~TSDB_SSTAT_REQ_RESIDENT) || n > SSTATS_MAX_IDS || (n && (!ids || !out)) ||
        ((flags & TSDB_SSTAT_REQ_RESIDENT) && n > 1024)) /* a mincore per (part, series): not for a bulk request */
        return TSDB_ERR_INVALID;
    bool resident = flags & TSDB_SSTAT_REQ_RESIDENT;
    uint64_t probes = 0;
    while (*done < n && (*done == 0 || probes < atomic_load_explicit(&sstats_budget, memory_order_relaxed))) {
        size_t m = MIN((size_t)SSTATS_CHUNK, n - *done);
        const tsdb_sid *cid = ids + *done;
        tsdb_series_stat *cout = out + *done;
        sskey keys[SSTATS_CHUNK];
        for (size_t i = 0; i < m; i++)
            keys[i] = (sskey){cid[i], i};
        qsort(keys, m, sizeof keys[0], sskey_cmp); /* by id: the ids of one volume are together, ascending */
        for (size_t i = 0; i < m;) {
            int64_t vol = sid_volume(keys[i].id);
            size_t j = i;
            while (j < m && sid_volume(keys[j].id) == vol)
                j++;
            eng *e EREFM = NULL;
            uint32_t cnt = 0;
            if (vol >= 0) {
                pthread_rwlock_rdlock(&t->lock);
                if ((size_t)vol < t->nvols && t->vols[vol]) {
                    e = eng_ref_meta(t->vols[vol]);
                    cnt = eng_series_count(e);
                }
                pthread_rwlock_unlock(&t->lock);
                if (t->opt.read_only) {
                    if (!e && volume_at(t, (size_t)vol, true)) {
                        pthread_rwlock_rdlock(&t->lock);
                        if ((size_t)vol < t->nvols && t->vols[vol]) {
                            e = eng_ref_meta(t->vols[vol]);
                            cnt = eng_series_count(e);
                        }
                        pthread_rwlock_unlock(&t->lock);
                    }
                    if (e && TSDB_SID_LOCAL(keys[j - 1].id) >= cnt) {
                        uint32_t old_cnt = cnt;
                        (void)eng_series_reload(e);
                        cnt = eng_series_count(e);
                        if (cnt > old_cnt) {
                            for (size_t q = i; q < j; q++) {
                                uint32_t loc = TSDB_SID_LOCAL(keys[q].id);
                                if (loc >= old_cnt && loc < cnt) {
                                    eng_refresh(e);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            uint32_t locals[SSTATS_CHUNK];
            size_t at[SSTATS_CHUNK], k = 0;
            size_t dup[SSTATS_CHUNK][2], nd = 0, first_at = 0; /* [to, from]: a repeat gets the first's record */
            for (size_t q = i; q < j; q++) {
                if (q > i && keys[q].id == keys[q - 1].id) {
                    /* a repeated id is answered once: it would repeat the same scan, and the cost bound counts
                     * the work done, not the ids asked for */
                    dup[nd][0] = keys[q].at;
                    dup[nd++][1] = first_at;
                    continue;
                }
                first_at = keys[q].at;
                uint32_t local = TSDB_SID_LOCAL(keys[q].id);
                if (e && local < cnt) {
                    locals[k] = local;
                    at[k++] = keys[q].at;
                } else {
                    memset(&cout[keys[q].at], 0, sizeof cout[0]);
                    cout[keys[q].at].status = TSDB_ERR_NOTFOUND;
                }
            }
            if (k) {
                tsdb_series_stat res[SSTATS_CHUNK];
                sscx *x = sscx_open(e);
                if (!x)
                    return TSDB_ERR_NOMEM;
                sscx_run(x, locals, k, res, &probes, resident);
                sscx_close(x);
                for (size_t q = 0; q < k; q++)
                    cout[at[q]] = res[q];
            }
            for (size_t q = 0; q < nd; q++) /* after the first's record is in place (also a NOTFOUND one) */
                cout[dup[q][0]] = cout[dup[q][1]];
            i = j;
        }
        *done += m;
    }
    if (*done && t->opt.stats >= 0) { /* what the hot lists know of these series (0 when they are in none) */
        hagg *ar = hagg_new(), *aw = hagg_new();
        if (ar && aw) {
            if (t->reg)
                qreg_hot_collect(t->reg, ar);
            pthread_rwlock_rdlock(&t->lock);
            for (size_t v = 0; v < t->nvols; v++)
                if (t->vols[v])
                    eng_hot_collect(t->vols[v], aw, NULL, (uint64_t)(v + 1) << 32);
            pthread_rwlock_unlock(&t->lock);
            for (size_t i = 0; i < *done; i++)
                if (out[i].status == 0) {
                    out[i].reads_est = hagg_estimate(ar, ids[i], &out[i].reads_err);
                    out[i].writes_est = hagg_estimate(aw, ids[i], &out[i].writes_err);
                }
        }
        hagg_free(ar);
        hagg_free(aw);
    }
    return 0;
}

/* ---- tenants and hot lists (stats_tenant.c, stats_hot.c) ---- */

int tsdb_set_tenants(tsdb *t, const char *const *prefixes, size_t n)
{
    if (t->opt.stats < 0)
        return 0;
    tlist *nl;
    int rc = tlist_make(prefixes, n, &nl);
    if (rc)
        return rc;
    /* Swap and push under set_mu: another set cannot free nl while it is read here, nor push its list first. */
    pthread_mutex_lock(&t->set_mu);
    pthread_mutex_lock(&t->tl_mu);
    tlist *old = t->tl;
    t->tl = nl;
    t->tlgen++;
    pthread_mutex_unlock(&t->tl_mu);
    pthread_rwlock_rdlock(&t->lock);
    for (size_t i = 0; i < t->nvols; i++)
        if (t->vols[i])
            eng_set_tenants(t->vols[i], (const char *const *)nl->s, nl->n);
    pthread_rwlock_unlock(&t->lock);
    pthread_mutex_unlock(&t->set_mu);
    tlist_unref(old);
    return 0;
}

int tsdb_tenant_prefix(tsdb *t, size_t i, char *out, size_t cap)
{
    int rc = TSDB_ERR_NOTFOUND;
    pthread_mutex_lock(&t->tl_mu);
    if (t->tl && i < t->tl->n) {
        size_t len = t->tl->len[i];
        if (cap && out) {
            memcpy(out, t->tl->s[i], MIN(len, cap - 1));
            out[MIN(len, cap - 1)] = 0;
        }
        rc = (int)len;
    }
    pthread_mutex_unlock(&t->tl_mu);
    return rc;
}

_Static_assert(offsetof(tsdb_tenant_stats, resident_bytes) == offsetof(tsdb_tenant_stats, series) + 16 * sizeof(uint64_t),
               "the engine fills the counters from series to resident_bytes in order");

int tsdb_tenant_stats_get(tsdb *t, const char *prefix, uint32_t volume, tsdb_tenant_stats *out)
{
    memset(out, 0, sizeof *out);
    if (t->opt.stats < 0)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&t->tl_mu);
    tlist *tl = tlist_ref(t->tl);
    uint32_t gen = t->tlgen;
    pthread_mutex_unlock(&t->tl_mu);
    uint32_t no = 0;
    int rc = 0;
    if (prefix && (!tl || (rc = tlist_find(tl, prefix, &no)) != 0))
        rc = TSDB_ERR_NOTFOUND;
    if (rc == 0) {
        uint64_t sum[17] = {0};
        bool one = volume != TSDB_TENANT_VOLUME_SUM;
        for (size_t v = one ? volume : 0; rc == 0; v++) {
            uint64_t x[17], stale;
            uint32_t fl;
            /* a reference, not the read lock across the fill, which takes db->lock: tsdb_get_volume_stats says why */
            pthread_rwlock_rdlock(&t->lock);
            bool past = v >= t->nvols;
            eng *e EREFM = !past && t->vols[v] ? eng_ref_meta(t->vols[v]) : NULL;
            pthread_rwlock_unlock(&t->lock);
            if (one && !e)
                rc = TSDB_ERR_INVALID;
            if (past || rc)
                break;
            if (!e)
                continue;
            if ((rc = eng_tenant_fill(e, no, x, &fl, &stale)) != 0)
                break;
            for (int i = 0; i < 17; i++)
                sum[i] += x[i];
            out->flags |= fl;
            out->stale_s = MAX(out->stale_s, stale);
            if (one)
                break;
        }
        if (rc == 0)
            memcpy(&out->series, sum, sizeof sum);
    }
    out->generation = gen;
    out->list_hash = tl ? tl->hash : 0;
    tlist_unref(tl);
    return rc;
}

int tsdb_hot_series(tsdb *t, int kind, tsdb_hot *out, size_t k, size_t *n, uint64_t *threshold)
{
    *n = 0;
    if (threshold)
        *threshold = 0;
    if (t->opt.stats < 0 || kind < TSDB_HOT_READS || kind > TSDB_HOT_BYTES_PER_ROW || k > SS_K || (k && !out))
        return TSDB_ERR_INVALID;
    hagg *a = hagg_new();
    if (!a)
        return TSDB_ERR_NOMEM;
    if (kind == TSDB_HOT_READS) {
        if (t->reg)
            qreg_hot_collect(t->reg, a);
    } else {
        pthread_rwlock_rdlock(&t->lock);
        for (size_t v = 0; v < t->nvols; v++)
            if (t->vols[v])
                eng_hot_collect(t->vols[v], kind == TSDB_HOT_WRITES ? a : NULL, kind == TSDB_HOT_BYTES_PER_ROW ? a : NULL,
                            (uint64_t)(v + 1) << 32);
        pthread_rwlock_unlock(&t->lock);
    }
    int rc = hagg_top(a, out, k, n, threshold);
    hagg_free(a);
    return rc;
}

int tsdb_foreach_part(tsdb *t, void (*fn)(void *ctx, const tsdb_part_info *info), void *ctx)
{
    pthread_rwlock_rdlock(&t->lock);
    int rc = 0;
    for (size_t i = 0; i < t->nvols && rc == 0; i++)
        rc = t->vols[i] ? eng_foreach_part(t->vols[i], fn, ctx) : 0;
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

uint32_t tsdb_volume_count(tsdb *t)
{
    pthread_rwlock_rdlock(&t->lock);
    uint32_t n = (uint32_t)t->nvols;
    pthread_rwlock_unlock(&t->lock);
    return n;
}

const char *tsdb_volume_path(tsdb *t, uint32_t index)
{
    pthread_rwlock_rdlock(&t->lock);
    const char *p = index < t->nvols ? t->paths[index] : NULL;
    pthread_rwlock_unlock(&t->lock);
    return p;
}

/* ------------------------------------------------------------ cluster volumes (cvol.h) */

void (*tsdb_cvol_test_replace_hook)(void *arg);
void *tsdb_cvol_test_replace_arg;

static int vols_reserve(tsdb *t, size_t n)
{
    while (t->vols_cap < n) {
        size_t keep = t->nvols;
        t->nvols = t->vols_cap; /* vols_grow grows a full table */
        int rc = vols_grow(t);
        t->nvols = keep;
        if (rc)
            return rc;
    }
    return 0;
}

int tsdb_cvol_mode(tsdb *t)
{
    if (t->opt.read_only)
        return TSDB_ERR_READONLY;
    pthread_rwlock_wrlock(&t->lock);
    int rc = 0;
    for (size_t v = 1; v < t->nvols; v++) {
        fprintf(stderr, "tsdb: %s: VOLUMES lists volume %zu at %s; a cluster node's volumes come from the metadata "
                        "group only (a node of the 0.10.0 preview is initialised again, not upgraded)\n",
                t->dir, v, t->paths[v] ? t->paths[v] : "?");
        rc = TSDB_ERR_INVALID;
    }
    uint32_t ns = eng_series_count(t->vols[0]);
    if (ns) {
        fprintf(stderr, "tsdb: %s: the root holds %u series; a cluster node keeps series in cluster volumes only "
                        "(a node of the 0.10.0 preview is initialised again, not upgraded)\n", t->dir, ns);
        rc = TSDB_ERR_INVALID;
    }
    if (rc == 0 && !t->cluster) {
        t->cnames = calloc(t->vols_cap, sizeof *t->cnames);
        t->crole = calloc(t->vols_cap, 1);
        if (!t->cnames || !t->crole) {
            free(t->cnames);
            free(t->crole);
            t->cnames = NULL;
            t->crole = NULL;
            rc = TSDB_ERR_NOMEM;
        } else {
            t->cluster = true;
        }
    }
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

int tsdb_cvol_declare(tsdb *t, uint32_t number, const char *name)
{
    if (!t->cluster || number == 0 || number >= MAX_VOLUMES || !name || !*name || strlen(name) > 255)
        return TSDB_ERR_INVALID;
    char *dup = strdup(name);
    if (!dup)
        return TSDB_ERR_NOMEM;
    pthread_rwlock_wrlock(&t->lock);
    int rc = vols_reserve(t, (size_t)number + 1);
    for (size_t v = 1; rc == 0 && v < t->nvols; v++)
        if (v != number && t->cnames[v] && strcmp(t->cnames[v], name) == 0)
            rc = TSDB_ERR_INVALID; /* the metadata group never gives one name twice */
    if (rc == 0 && t->cnames[number] && strcmp(t->cnames[number], name) != 0)
        rc = TSDB_ERR_INVALID; /* names never change */
    if (rc == 0 && !t->cnames[number]) {
        t->cnames[number] = dup;
        dup = NULL;
        if (t->nvols <= number)
            t->nvols = (size_t)number + 1;
    }
    pthread_rwlock_unlock(&t->lock);
    free(dup);
    return rc;
}

int tsdb_cvol_find(tsdb *t, const char *name, uint32_t *number)
{
    if (!t->cluster || !name)
        return TSDB_ERR_NOTFOUND;
    pthread_rwlock_rdlock(&t->lock);
    int rc = TSDB_ERR_NOTFOUND;
    for (size_t v = 1; v < t->nvols && rc; v++)
        if (t->cnames[v] && strcmp(t->cnames[v], name) == 0) {
            *number = (uint32_t)v;
            rc = 0;
        }
    pthread_rwlock_unlock(&t->lock);
    return rc;
}

int tsdb_cvol_role(tsdb *t, uint32_t number)
{
    pthread_rwlock_rdlock(&t->lock);
    int r = t->cluster && number < t->nvols && t->vols[number] ? t->crole[number] : CVOL_NONE;
    pthread_rwlock_unlock(&t->lock);
    return r;
}

eng *tsdb_cvol_ref(tsdb *t, uint32_t number)
{
    pthread_rwlock_rdlock(&t->lock);
    eng *e = t->cluster && number < t->nvols ? t->vols[number] : NULL;
    if (e && atomic_load_explicit(&e->quiesced, memory_order_acquire))
        e = NULL;
    if (e)
        eng_ref(e);
    pthread_rwlock_unlock(&t->lock);
    return e;
}

void tsdb_cvol_unref(eng **e) { eng_unref(e); }

/* Lists e as volume `number` unless another engine is there (then 0 and e is not listed: the caller closes it). */
static bool cvol_list(tsdb *t, uint32_t number, eng *e, char *path, int role, int expect)
{
    pthread_rwlock_wrlock(&t->lock);
    bool listed = number < t->nvols && !t->vols[number] && t->crole[number] == expect;
    if (listed) {
        e->wait_fn = t->wait_fn; /* before anyone can write to it */
        e->wait_ctx = t->wait_ctx;
        e->test_precommit = t->test_precommit;
        e->test_precommit_arg = t->test_precommit_arg;
        t->vols[number] = e;
        if (path) {
            free(t->paths[number]);
            t->paths[number] = path;
        }
        t->crole[number] = (uint8_t)role;
    }
    pthread_rwlock_unlock(&t->lock);
    return listed;
}

int tsdb_cvol_open(tsdb *t, uint32_t number, const char *dir, bool replica, uint64_t floor)
{
    pthread_rwlock_rdlock(&t->lock);
    bool ok = t->cluster && number < t->nvols && t->cnames[number] && !t->vols[number] && t->crole[number] == CVOL_NONE;
    pthread_rwlock_unlock(&t->lock);
    if (!ok || !dir)
        return TSDB_ERR_INVALID;
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    char *txt;
    size_t len;
    int rc = read_file_all(dfd, "META", &txt, &len);
    close(dfd);
    if (rc)
        return rc;
    long mv = meta_volume(txt);
    free(txt);
    if (mv != (long)number) { /* the number is inside the ids clients keep: one directory, one number */
        fprintf(stderr, "tsdb: %s/META says volume=%ld, but the metadata group holds it as volume %u: not opened\n",
                dir, mv, number);
        return TSDB_ERR_CORRUPT;
    }
    char *p = strdup(dir);
    if (!p)
        return TSDB_ERR_NOMEM;
    tsdb_options o;
    tlist *hold;
    uint32_t tlgen;
    opts_with_tenants(t, &o, &hold, &tlgen);
    eng *e = NULL;
    meta_cluster_open_allow(true);
    tier_want(t->tier, number); /* R7: r7-tier refuses a tier on a cluster volume (D1) */
    eng_set_open_cvol_num_want(number); /* before any WAL replay, flusher or merge thread starts */
    if (replica) {
        rc = eng_open_replica(dir, &o, floor, &e);
    } else {
        eng_set_open_feed_want(-1, NULL); /* H2: cluster volume opens its feed iff its own META+FEED enable it */
        rc = eng_open_sched(dir, &o, t->sched, &e);
    }
    eng_set_open_cvol_num_want(0);
    tier_want(NULL, 0);
    meta_cluster_open_allow(false);
    tlist_unref(hold);
    if (rc) {
        free(p);
        return rc;
    }
    pthread_mutex_lock(&t->set_mu); /* from the catch-up to the listing: a set in between would miss it */
    tenants_catch_up(t, e, tlgen);
    bool listed = cvol_list(t, number, e, p, replica ? CVOL_REPLICA : CVOL_WRITER, CVOL_NONE);
    pthread_mutex_unlock(&t->set_mu);
    if (!listed) {
        eng_close(e);
        free(p);
        return TSDB_ERR_INVALID;
    }
    return 0;
}

/* The name strings of an engine about to be closed by someone else's call (replica_promote's eng_close): with
 * `retiring` set the close keeps them, and these pointers go to kept_names once it has run. */
static void names_snapshot(series_dict *d, char ***v, size_t *n, size_t *cap)
{
    if (!d->file)
        return;
    pthread_mutex_lock(&d->lock);
    uint32_t cnt = atomic_load(&d->count);
    if (*n + cnt > *cap) {
        size_t nc = *n + cnt;
        char **x = realloc(*v, (nc ? nc : 1) * sizeof *x);
        if (!x) {
            pthread_mutex_unlock(&d->lock);
            return; /* the strings are never freed: a leak of a few bytes, not a dangling name */
        }
        *v = x;
        *cap = nc;
    }
    for (uint32_t i = 0; i < cnt; i++)
        (*v)[(*n)++] = d->names[i];
    pthread_mutex_unlock(&d->lock);
}

int tsdb_cvol_replace(tsdb *t, uint32_t number, int (*fn)(void *ctx, eng **old, eng **neu), void *ctx, int role)
{
    /* Out of the table first: a request that routes here now finds a declared volume without an engine and gets
     * UNAVAILABLE, a name or type lookup included (route_meta would otherwise keep taking references on a
     * quiesced engine, and the swap could wait for ever). */
    pthread_rwlock_wrlock(&t->lock);
    eng *old = t->cluster && number < t->nvols ? t->vols[number] : NULL;
    bool was_q = old && atomic_load_explicit(&old->quiesced, memory_order_acquire);
    int old_role = old ? t->crole[number] : CVOL_NONE;
    if (old) {
        atomic_store_explicit(&old->quiesced, true, memory_order_release);
        t->vols[number] = NULL;
        t->crole[number] = CVOL_SWAP; /* no tsdb_cvol_open lists into the empty slot meanwhile */
    }
    pthread_rwlock_unlock(&t->lock);
    if (!old)
        return TSDB_ERR_INVALID;
    if (tsdb_cvol_test_replace_hook)
        tsdb_cvol_test_replace_hook(tsdb_cvol_test_replace_arg);
    /* Every call inside, every lookup, and every multi call's cut (it holds parts of the engine; eng_cut_drop does not
     * signal, hence the timed wait) */
    pthread_mutex_lock(&idle_mu);
    while (atomic_load_explicit(&old->refs, memory_order_acquire) > 0 ||
           atomic_load_explicit(&old->mrefs, memory_order_acquire) > 0 || old->crefs > 0) {
        tsdb_cond_timedwait_ms(idle_cv_get(), &idle_mu, 10);
    }
    pthread_mutex_unlock(&idle_mu);
    char **names = NULL;
    size_t nn = 0, cap = 0;
    names_snapshot(&old->series, &names, &nn, &cap);
    names_snapshot(&old->states, &names, &nn, &cap);
    old->retiring = true; /* its close writes nothing and keeps the names: tsdb_series_name pointers outlive it */
    /* DIVERGED (src/eckeep.h, D5) lasts until an operator clears it (src/ecdiverge.h): the new engine inherits it. The

     * digest thread is stopped first so the flag is final (fn closes old); should old go on below, its settled_ files
     * stay held until the next open digests them. */
    eckeep_eng_stop(old);
    bool was_div = atomic_load_explicit(&old->diverged, memory_order_acquire);
    eng *o = old, *neu = NULL;
    meta_cluster_open_allow(true);
    /* the engine fn opens (a promotion, a demotion) attaches to the tier as tsdb_cvol_open's does: an ec volume's META
     * says requires=tier, and without the wish its reopen is refused (r8f, test_cluster ecbasic) */
    tier_want(t->tier, number);
    eng_set_open_cvol_num_want(number);
    int rc = fn(ctx, &o, &neu);
    eng_set_open_cvol_num_want(0);
    tier_want(NULL, 0);
    meta_cluster_open_allow(false);
    if (o) { /* not closed: the old engine goes on */
        old->retiring = false;
        free(names);
        if (neu)
            eng_close(neu); /* fn's contract says never; nothing listed it */
        pthread_rwlock_wrlock(&t->lock);
        t->vols[number] = old;
        t->crole[number] = (uint8_t)old_role;
        atomic_store_explicit(&old->quiesced, was_q, memory_order_release);
        pthread_rwlock_unlock(&t->lock);
        return rc ? rc : TSDB_ERR_INVALID;
    }
    pthread_mutex_lock(&t->kept_mu);
    if (t->nkept + nn > t->capkept) {
        size_t nc = (t->nkept + nn) * 2;
        char **x = realloc(t->kept_names, nc * sizeof *x);
        if (x) {
            t->kept_names = x;
            t->capkept = nc;
        }
    }
    for (size_t i = 0; i < nn && t->nkept < t->capkept; i++) /* without room: leaked, never dangling */
        t->kept_names[t->nkept++] = names[i];
    pthread_mutex_unlock(&t->kept_mu);
    free(names);
    if (!neu) {
        pthread_rwlock_wrlock(&t->lock);
        t->crole[number] = CVOL_NONE;
        pthread_rwlock_unlock(&t->lock);
        return rc ? rc : TSDB_ERR_IO;
    }
    pthread_mutex_lock(&t->tl_mu);
    uint32_t gen = t->tlgen + 1; /* not the current one: the catch-up pushes the list (fn opened without it) */
    pthread_mutex_unlock(&t->tl_mu);
    if (was_div)
        atomic_store_explicit(&neu->diverged, true, memory_order_release);
    pthread_mutex_lock(&t->set_mu);
    tenants_catch_up(t, neu, gen);
    bool listed = cvol_list(t, number, neu, NULL, role, CVOL_SWAP);
    pthread_mutex_unlock(&t->set_mu);
    if (!listed) { /* never: the slot is CVOL_SWAP, which only this call lists into */
        eng_close(neu);
        return TSDB_ERR_INVALID;
    }
    return rc;
}

static int cvol_promote_fn(void *ctx, eng **old, eng **neu)
{
    return replica_promote(old, *(const uint64_t *)ctx, neu);
}

int tsdb_cvol_promote(tsdb *t, uint32_t number, uint64_t epoch_pos)
{
    if (tsdb_cvol_role(t, number) != CVOL_REPLICA)
        return TSDB_ERR_INVALID;
    return tsdb_cvol_replace(t, number, cvol_promote_fn, &epoch_pos, CVOL_WRITER);
}

/* The FNO of a cluster volume's new directory (tsdbd's manager makes it whole in a tmp directory before the rename,
 * server/cvol.c): META then says the current format, and a volume of it without FNO is damage at open. */
int tsdb_cvol_fno_create(const char *dir)
{
    int fd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = !fno_file_intact(fd) && fno_create(fd, 1, true) != 0 ? TSDB_ERR_IO : 0;
    close(fd);
    return rc;
}

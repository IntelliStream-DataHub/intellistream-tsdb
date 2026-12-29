/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The disk side of the cluster volume manager (server/cvolfs.h; the rules are in the header of server/cvol.c).
 *
 * A new v<N> is made in <root>/v<N>.tmp: META (the root's format lines, volume=N, volume_uuid=, cluster=,
 * requires=cluster,replica), REPL (replfile_create: both slots hold the record's rid, generation 0 and no nonce, synced,
 * and the directory synced) and FNO, then the directory is synced, renamed to v<N> and the root synced. A crash leaves
 * v<N>.tmp or v<N>, never half of one: nothing in a tmp directory was ever relied on, so the next make removes it.
 *
 * REPL is read and written through src/replfile.c, whose identity fields are filled from what this manager knows:
 * volume_uuid and cluster_uuid from the record, node from the cluster thread's push, incarnation from this server run
 * (a random draw at cvol_start: the thread has no access to NODE's incarnation, and REPL only says which run saved
 * last), rid from the record, open_gen and open_nonce from this module. fence, led, floor, log_start and the history
 * stay as they are: nothing uses them before the replica driver is wired (r3a), so a torn load, whose values are
 * "unsure" (replfile.h), costs nothing here but the skip of a belt in the open generation, which replfile does.
 */
#define _GNU_SOURCE
#include "cvolfs.h"
#include "cvolset.h"
#include "meta.h"
#include "snapinst.h"
#include "statever.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include "../client/tsdb_crypto.h"
#include "../src/cvol.h"
#include "../src/disk.h"
#include "../src/internal.h"
#include "../src/ondisk.h"
#include "../src/replfile.h"
#include "tsdb.h"

int cvolfs_test_mutant;

void cvolfs_say(const char *fmt, ...)
{
    char line[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(line, sizeof line, fmt, ap);
    va_end(ap);
    fprintf(stderr, "tsdbd: volumes: %s\n", line);
}
#define say cvolfs_say

static void hex16(const uint8_t *b, char *out)
{
    for (int i = 0; i < 16; i++)
        snprintf(out + 2 * i, 3, "%02x", b[i]);
}

static int sync_dir(const char *d)
{
    int fd = open(d, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    int rc = fsync(fd);
    close(fd);
    return rc;
}

/* a new file in `dir`, whole: written, fsynced; the caller syncs the directory */
static int write_new(const char *dir, const char *name, const char *txt)
{
    char p[4300];
    if ((size_t)snprintf(p, sizeof p, "%s/%s", dir, name) >= sizeof p) {
        errno = ENAMETOOLONG; /* never a cut name: that would be another file */
        return -1;
    }
    /* always a new inode: a file a failed write or sync left may have had its pages dropped */
    if (unlink(p) != 0 && errno != ENOENT)
        return -1;
    int fd = open(p, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0)
        return -1;
    size_t len = strlen(txt);
    int rc = write(fd, txt, len) == (ssize_t)len && fsync(fd) == 0 ? 0 : -1;
    if (close(fd) != 0)
        rc = -1;
    return rc;
}

/* Read-only check of <dir>/META's version= line against FORMAT_VERSION.
 * Returns 1 if version= is present and != FORMAT_VERSION (setting *got_ver), 0 otherwise. */
static int meta_file_other_version(const char *dir, int *got_ver)
{
    char p[4200], buf[4096];
    if ((size_t)snprintf(p, sizeof p, "%s/META", dir) >= sizeof p)
        return 0;
    int fd = open(p, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return 0;
    ssize_t n = read(fd, buf, sizeof buf - 1);
    close(fd);
    if (n <= 0)
        return 0;
    buf[n] = '\0';
    for (char *l = buf; *l;) {
        char *e = strchr(l, '\n');
        size_t ll = e ? (size_t)(e - l) : strlen(l);
        if (ll > 8 && strncmp(l, "version=", 8) == 0 && l[8] >= '0' && l[8] <= '9') {
            char *end = NULL;
            errno = 0;
            long v = strtol(l + 8, &end, 10);
            if (errno == 0 && end && (size_t)(end - l) == ll && v >= 0 && v <= INT_MAX && v != FORMAT_VERSION) {
                if (got_ver)
                    *got_ver = (int)v;
                return 1;
            }
            return 0;
        }
        l = e ? e + 1 : l + ll;
    }
    return 0;
}

/* the root's format lines (version, partition_ms, granule_rows, partition_classes), so every volume has its layout */
static int root_format(const char *root, char *out, size_t cap)
{
    int bad_ver = 0;
    if (meta_file_other_version(root, &bad_ver)) {
        say("%s/META: disk format version %d, this build reads %d — " STATEVER_WINDOW_MSG,
            root, bad_ver, FORMAT_VERSION);
        return -1;
    }
    char p[4200], buf[4096];
    if ((size_t)snprintf(p, sizeof p, "%s/META", root) >= sizeof p)
        return -1;
    int fd = open(p, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    ssize_t n = read(fd, buf, sizeof buf - 1);
    close(fd);
    if (n <= 0)
        return -1;
    buf[n] = 0;
    size_t o = 0;
    static const char *keys[] = {"version=", "partition_ms=", "granule_rows=", "partition_classes="};
    for (char *l = buf; *l;) {
        char *e = strchr(l, '\n');
        size_t ll = e ? (size_t)(e - l) : strlen(l);
        for (size_t k = 0; k < sizeof keys / sizeof keys[0]; k++)
            if (!strncmp(l, keys[k], strlen(keys[k])) && o + ll + 2 < cap) {
                memcpy(out + o, l, ll);
                o += ll;
                out[o++] = '\n';
            }
        l = e ? e + 1 : l + ll;
    }
    out[o] = 0;
    return strstr(out, "version=") ? 0 : -1;
}

static void fill_state(struct replfile_state *st, const struct cvolfs_rec *r)
{
    memset(st, 0, sizeof *st);
    memcpy(st->volume_uuid, r->uuid, 16);
    memcpy(st->cluster_uuid, r->cluster, 16);
    st->node = r->node;
    st->incarnation = r->incarnation;
    st->rid = r->rid;
}

#define CVOLFS_BASE_BPS 65536.0 /* 64 KiB/s per replica so idle volumes spread evenly across disks (E51) */

int cvolfs_disk_scannable(const struct cvolfs_disk *d, int log_on_hdd)
{
    if (!d || !d->present || !d->path[0])
        return 0;
    if (d->state != META_STORE_UP && !(d->state == META_STORE_DOWN && d->recovering))
        return 0;
    if (d->disk_class == DISK_CLASS_NVME || d->disk_class == DISK_CLASS_SSD)
        return 1;
    if (log_on_hdd && d->disk_class == DISK_CLASS_HDD)
        return 1;
    return 0;
}

static const char *store_state_str(uint8_t st)
{
    switch (st) {
    case META_STORE_UP: return "up";
    case META_STORE_DOWN: return "down";
    case META_STORE_OUT: return "out";
    case META_STORE_DESTROYED: return "destroyed";
    default: return "unknown";
    }
}

static int class_rank(int cls)
{
    if (cls == DISK_CLASS_NVME)
        return 0;
    if (cls == DISK_CLASS_SSD)
        return 1;
    return 2;
}

static double disk_fill_pct(const struct cvolfs_disk *d, int *known)
{
    uint64_t sz = 0, used = 0;
    if (d->have_usage && d->size_bytes > 0) {
        sz = d->size_bytes;
        used = d->used_bytes;
    } else {
        struct statvfs sv;
        if (statvfs(d->path, &sv) == 0 && sv.f_blocks > 0) {
            uint64_t unit = sv.f_frsize ? (uint64_t)sv.f_frsize : (uint64_t)sv.f_bsize;
            sz = (uint64_t)sv.f_blocks * unit;
            uint64_t avail = (uint64_t)sv.f_bavail * unit;
            used = sz > avail ? sz - avail : 0;
        }
    }
    if (sz == 0) {
        *known = 0;
        return 0.0;
    }
    *known = 1;
    return ((double)used * 100.0) / (double)sz;
}

int cvolfs_pick_disk(const struct cvolfs_disk *disks, int ndisks, uint32_t young_move_pct, int log_on_hdd)
{
    if (!disks || ndisks <= 0)
        return -1;
    int has_fast_up = 0;
    for (int i = 0; i < ndisks; i++) {
        const struct cvolfs_disk *d = &disks[i];
        if (d->present && d->state == META_STORE_UP && d->path[0] &&
            (d->disk_class == DISK_CLASS_NVME || d->disk_class == DISK_CLASS_SSD)) {
            has_fast_up = 1;
            break;
        }
    }
    if (!has_fast_up && !log_on_hdd)
        return -1;

    uint32_t mark = young_move_pct ? young_move_pct : 80u;
    int elig[META_DISKS_MAX];
    int below[META_DISKS_MAX];
    double fill[META_DISKS_MAX];
    double score[META_DISKS_MAX];
    int nelig = 0, nbelow = 0;

    for (int i = 0; i < ndisks && nelig < META_DISKS_MAX; i++) {
        const struct cvolfs_disk *d = &disks[i];
        if (!d->present || d->state != META_STORE_UP || !d->path[0])
            continue;
        if (has_fast_up) {
            if (d->disk_class != DISK_CLASS_NVME && d->disk_class != DISK_CLASS_SSD)
                continue;
        } else {
            if (d->disk_class != DISK_CLASS_HDD)
                continue;
        }
        int known = 0;
        double pct = disk_fill_pct(d, &known);
        int ok = !known || pct < (double)mark;
        elig[nelig] = i;
        below[nelig] = ok;
        fill[nelig] = pct;
        score[nelig] = (double)d->nreplicas * CVOLFS_BASE_BPS + (d->wal_bps > 0.0 ? d->wal_bps : 0.0);
        if (ok)
            nbelow++;
        nelig++;
    }
    if (nelig == 0)
        return -1;
    if (cvolfs_test_mutant == CVOLFS_MUT_FIRSTDISK)
        return elig[0]; /* planted: ignore E51 balance/fill/class rules and always choose disk 0 */

    /* E51 / §15.3: never place a new log replica on a disk whose projected use is at or above young_move_pct
     * (a brand-new empty v<N> adds 0 initial bytes; callers with a non-zero estimate fold it into used_bytes). */
    if (nbelow == 0) {
        say("all %d eligible disk(s) are at or above young_move_pct (%" PRIu32 "%%): refusing new replica placement",
            nelig, mark);
        return -1;
    }

    int best_k = -1;
    for (int k = 0; k < nelig; k++) {
        if (!below[k])
            continue;
        if (best_k < 0) {
            best_k = k;
            continue;
        }
        int idx = elig[k], bidx = elig[best_k];
        /* Primary E51 criterion: fewest replicas weighted by 1-hour WAL bytes/s. */
        if (score[k] + 1e-6 < score[best_k]) {
            best_k = k;
            continue;
        }
        if (score[best_k] + 1e-6 < score[k])
            continue;
        /* Tie-break 1 (E51): nvme before ssd. */
        int cr = class_rank(disks[idx].disk_class), bcr = class_rank(disks[bidx].disk_class);
        if (cr != bcr) {
            if (cr < bcr)
                best_k = k;
            continue;
        }
        /* Tie-break 2: lower fill %. */
        if (fill[k] + 1e-6 < fill[best_k])
            best_k = k;
    }
    return best_k >= 0 ? elig[best_k] : -1;
}

int cvolfs_clean_tmp(const char *root, uint32_t number)
{
    char tmp[4300];
    if ((size_t)snprintf(tmp, sizeof tmp, "%s/v%" PRIu32 ".tmp", root, number) >= sizeof tmp) {
        say("volume %" PRIu32 ": the path of %s is too long", number, root);
        return -1;
    }
    /* a crash may have left a tmp directory: every file in it (META, REPL, FNO and their tmps, whatever step the
     * crash came at), then itself; nothing in it was ever relied on */
    DIR *d = opendir(tmp);
    if (!d) {
        if (errno == ENOENT)
            return 0;
        say("volume %" PRIu32 ": cannot read the leftover %s: %s", number, tmp, strerror(errno));
        return -1;
    }
    for (struct dirent *e; (errno = 0, e = readdir(d));) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        char f[4600];
        snprintf(f, sizeof f, "%s/%s", tmp, e->d_name);
        if (unlink(f) != 0 && errno != ENOENT)
            break; /* rmdir names it below */
        errno = 0;
    }
    if (errno) { /* a readdir error is an error, never the end of the directory */
        say("volume %" PRIu32 ": cannot read the leftover %s: %s", number, tmp, strerror(errno));
        closedir(d);
        return -1;
    }
    (void)fsync(dirfd(d)); /* flush unlinks (and crashfs saved entries) before rmdir */
    closedir(d);
    if (rmdir(tmp) != 0 && errno != ENOENT) {
        say("volume %" PRIu32 ": cannot remove the leftover %s: %s", number, tmp, strerror(errno));
        return -1;
    }
    return 0;
}

/* makes <disk_root>/v<N> whole (reading root format lines from <meta_root>/META); 0 or -1 with a line said */
static int make_dir(const char *meta_root, const char *disk_root, const struct cvolfs_rec *r, const char *vdir)
{
    char tmp[4300], meta[4096], u[33], c[33];
    if ((size_t)snprintf(tmp, sizeof tmp, "%s.tmp", vdir) >= sizeof tmp) {
        say("volume %" PRIu32 ": the path of %s is too long", r->number, vdir);
        return -1;
    }
    if (cvolfs_clean_tmp(disk_root, r->number) != 0)
        return -1;
    if (root_format(meta_root, meta, sizeof meta - 256) != 0) {
        say("volume %" PRIu32 ": cannot read the format lines of %s/META", r->number, meta_root);
        return -1;
    }
    if (r->rid == 0) {
        say("volume %" PRIu32 ": the record has no replica instance id", r->number);
        return -1;
    }
    hex16(r->uuid, u);
    hex16(r->cluster, c);
    size_t o = strlen(meta);
    snprintf(meta + o, sizeof meta - o, "volume=%" PRIu32 "\nvolume_uuid=%s\ncluster=%s\nrequires=cluster,replica\n",
             r->number, u, c);
    int dfd = -1, ok = mkdir(tmp, 0755) == 0 && write_new(tmp, "META", meta) == 0;
    if (ok) {
        struct replfile_state st;
        struct replfile *rf = NULL;
        fill_state(&st, r);
        dfd = open(tmp, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        /* generation 0, no nonce: the first open (cvolfs_prepare) saves generation 1 */
        int rc = dfd < 0 ? TSDB_ERR_IO : replfile_create(dfd, &st, true, &rf);
        if (rc != 0)
            errno = rc == TSDB_ERR_IO ? (errno ? errno : EIO) : EINVAL, ok = 0;
        replfile_close(rf);
        if (dfd >= 0)
            close(dfd);
    }
    if (ok) {
        int mfd = open(meta_root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (mfd >= 0) {
            feed_cfg rcfg;
            int frc = feed_cfg_read(mfd, &rcfg);
            if (frc == 0) {
                feed_opts fo = {rcfg.retention_s, rcfg.max_bytes, rcfg.min_free_pct};
                feed_cfg vcfg;
                feed_cfg_defaults(&vcfg, &fo);
                vcfg.feed_id = feed_cluster_id_from_uuid(r->uuid);
                vcfg.seeded = 1;
                int tfd = open(tmp, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
                if (tfd >= 0) {
                    feed_dir fdir = {tfd, NULL, true};
                    if (feed_dir_enable_cluster(&fdir, &vcfg, 0) != 0)
                        ok = 0;
                    close(tfd);
                } else {
                    ok = 0;
                }
            } else if (frc != TSDB_ERR_NOTFOUND) {
                say("volume %" PRIu32 ": cannot read %s/FEED (%s)", r->number, meta_root, tsdb_strerror(frc));
                ok = 0;
            }
            close(mfd);
        }
    }
    if (!ok || tsdb_cvol_fno_create(tmp) != 0 || sync_dir(tmp) != 0 || rename(tmp, vdir) != 0 ||
        (cvolfs_test_mutant != CVOLFS_MUT_NODIRSYNC && sync_dir(disk_root) != 0)) {
        say("volume %" PRIu32 ": cannot make %s: %s", r->number, vdir, strerror(errno));
        return -1;
    }
    say("volume %" PRIu32 " (%s): made %s, replica %016" PRIx64, r->number, r->name, vdir, r->rid);
    return 0;
}

int cvolfs_prepare_disks(const char *meta_root, const struct cvolfs_disk *disks, int ndisks,
                         const struct cvolfs_rec *r, struct cvolfs_open *out)
{
    if (!meta_root || !disks || ndisks <= 0 || !r || !out)
        return -1;
    int scan[META_DISKS_MAX], found[META_DISKS_MAX], found_down[META_DISKS_MAX];
    int nscan = 0, nfound = 0, nfound_down = 0;
    int is_scan[META_DISKS_MAX];
    int nlim = ndisks < META_DISKS_MAX ? ndisks : META_DISKS_MAX;
    for (int i = 0; i < nlim; i++) {
        is_scan[i] = cvolfs_disk_scannable(&disks[i], r->log_on_hdd);
        if (is_scan[i])
            scan[nscan++] = i;
    }

    char vdir[4200];
    /* Pass 1a: finish/undo snapshot install leftovers, log any fault evidence dirs, and locate v<N> on UP scannable disks. */
    for (int s = 0; s < nscan; s++) {
        int idx = scan[s];
        const char *root = disks[idx].path;
        if ((size_t)snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, root, r->number) >= sizeof vdir) {
            say("volume %" PRIu32 ": the path of %s is too long", r->number, root);
            return -1;
        }
        if (snapinst_leftovers(root, r->number) != 0)
            return -1;
        cvolset_log_fault_dir(root, r->number);
        struct stat sb;
        if (lstat(vdir, &sb) == 0) {
            found[nfound++] = idx;
        } else if (errno != ENOENT) {
            say("volume %" PRIu32 ": cannot look at %s: %s", r->number, vdir, strerror(errno));
            return -1;
        }
    }

    /* Pass 1b: also probe non-UP / non-scannable configured disks with a path so a v<N> sitting on a DOWN disk is
     * never invisible (would otherwise trigger a misleading missing-disk refusal on another disk or create a duplicate
     * on open_gen == 0 / pending reset). */
    for (int i = 0; i < nlim; i++) {
        if (is_scan[i] || !disks[i].path[0])
            continue;
        /* R13 r13-dev: an OUT or DESTROYED disk is retired from hosting replicas; ignore any leftover v<N> on it so
         * the server can create/open the rebuilt replica on another UP fast disk without a duplicate-directory error. */
        if (disks[i].state == META_STORE_OUT || disks[i].state == META_STORE_DESTROYED)
            continue;
        if ((size_t)snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, disks[i].path, r->number) >= sizeof vdir)
            continue;
        struct stat sb;
        if (lstat(vdir, &sb) == 0)
            found_down[nfound_down++] = i;
    }

    /* Pass 2: duplicate v<N> across two disks refuses the volume naming both paths (D14). */
    if (nfound + nfound_down >= 2 && cvolfs_test_mutant != CVOLFS_MUT_DUPOK) {
        int a = nfound > 0 ? found[0] : found_down[0];
        int b = nfound >= 2 ? found[1] : nfound == 1 ? found_down[0] : found_down[1];
        say("volume %" PRIu32 ": duplicate replica directories found at %s/v%" PRIu32 " and %s/v%" PRIu32
            ": the volume is not opened", r->number, disks[a].path, r->number, disks[b].path, r->number);
        return -1;
    }
    if (nfound == 0 && nfound_down > 0) {
        const struct cvolfs_disk *dd = &disks[found_down[0]];
        /* R13 r13-dev: if a single UP disk became ineligible for log replicas (e.g. `disk class ... hdd` while another
         * UP fast disk exists) and a REPLICA_RESET changed this server's rid, let cvolset_prepare set aside the old
         * v<N> (different rid) so Pass 3 can create the fresh reset replica on a surviving UP fast disk. */
        int cleared_ineligible = 0;
        if (nfound_down == 1 && dd->state == META_STORE_UP && nscan > 0) {
            if (cvolset_prepare(dd->path, r->number, r) != 0)
                return -1;
            if ((size_t)snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, dd->path, r->number) < sizeof vdir) {
                struct stat sb;
                if (lstat(vdir, &sb) != 0 && errno == ENOENT)
                    cleared_ineligible = 1;
            }
        }
        if (!cleared_ineligible) {
            if (out)
                memcpy(out->store_id, dd->store_id, 16);
            say("volume %" PRIu32 ": existing replica directory %s/v%" PRIu32
                " is on a non-UP or ineligible disk (state=%s, class=%s): refusing to open or make a copy elsewhere",
                r->number, dd->path, r->number, store_state_str(dd->state), disk_class_name(dd->disk_class));
            return TSDB_ERR_UNAVAILABLE;
        }
    }
    if (nscan == 0) {
        say("volume %" PRIu32 ": no UP eligible disk available (log_on_hdd=%u): the volume is not opened", r->number,
            (unsigned)r->log_on_hdd);
        return TSDB_ERR_UNAVAILABLE;
    }

    /* Pass 3: reconcile existing v<N> (set aside stale/lost on the same disk) or pick a disk and make v<N>. */
    int target = -1;
    if (nfound >= 1) {
        target = found[0];
        if (cvolset_prepare(disks[target].path, r->number, r) != 0)
            return -1;
        snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, disks[target].path, r->number);
        for (int s = 0; s < nscan; s++) {
            if (cvolfs_clean_tmp(disks[scan[s]].path, r->number) != 0)
                return -1;
        }
        struct stat sb;
        if (stat(vdir, &sb) != 0) {
            if (errno != ENOENT) {
                say("volume %" PRIu32 ": cannot look at %s: %s", r->number, vdir, strerror(errno));
                return -1;
            }
            /* cvolset_prepare set aside the old replica (stale/lost): pick the best disk via E51 for the fresh one.
             * Callers exclude r->number from disks[].nreplicas, so pass disks directly without decrementing. */
            int picked = cvolfs_pick_disk(disks, ndisks, r->young_move_pct, r->log_on_hdd);
            if (picked < 0) {
                say("volume %" PRIu32 ": no eligible disk to make fresh v%" PRIu32 ": the volume is not opened",
                    r->number, r->number);
                return -1;
            }
            target = picked;
            snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, disks[target].path, r->number);
            if (make_dir(meta_root, disks[target].path, r, vdir) != 0)
                return -1;
        }
    } else {
        if (cvolset_prepare(disks[scan[0]].path, r->number, r) != 0)
            return -1; /* open_gen > 0 refusal (naming tsdb cluster replica reset) or CVS_RESET consumption */
        for (int s = 0; s < nscan; s++) {
            if (cvolfs_clean_tmp(disks[scan[s]].path, r->number) != 0)
                return -1;
        }
        target = cvolfs_pick_disk(disks, ndisks, r->young_move_pct, r->log_on_hdd);
        if (target < 0) {
            say("volume %" PRIu32 ": no eligible disk to make v%" PRIu32 ": the volume is not opened", r->number,
                r->number);
            return -1;
        }
        if ((size_t)snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, disks[target].path, r->number) >= sizeof vdir) {
            say("volume %" PRIu32 ": the path of %s is too long", r->number, disks[target].path);
            return -1;
        }
        if (make_dir(meta_root, disks[target].path, r, vdir) != 0)
            return -1;
    }

    int bad_meta_ver = 0;
    if (meta_file_other_version(vdir, &bad_meta_ver)) {
        say("volume %" PRIu32 ": %s/META: disk format version %d, this build reads %d — " STATEVER_WINDOW_MSG,
            r->number, vdir, bad_meta_ver, FORMAT_VERSION);
        return TSDB_ERR_CORRUPT;
    }
    {
        char rpath[4224];
        unsigned rgot = 0, rwant = 0;
        if ((size_t)snprintf(rpath, sizeof rpath, "%s/%s", vdir, REPLFILE_NAME) < sizeof rpath &&
            replfile_check_version(rpath, &rgot, &rwant)) {
            say("volume %" PRIu32 ": %s: version %u, this build reads %u — " STATEVER_WINDOW_MSG,
                r->number, rpath, rgot, rwant);
            return TSDB_ERR_CORRUPT;
        }
    }
    /* The process that renamed v<N> into place may have died before it synced the disk's root: the group knows this copy
     * by its rid, and what it acknowledges from here on must not go with the name. */
    if (cvolfs_test_mutant != CVOLFS_MUT_NODIRSYNC && ondisk_parent(vdir, "parent@vN") != 0)
        return -1;
    int dfd = open(vdir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0) {
        say("volume %" PRIu32 ": cannot open %s: %s: the volume is not opened", r->number, vdir, strerror(errno));
        return -1;
    }
    struct replfile *rf = NULL;
    struct replfile_state st;
    bool torn = false;
    int lr = replfile_load(dfd, &rf, &st, &torn);
    close(dfd);
    if (lr != 0) {
        /* a directory made by this manager always has its REPL (made whole before the rename), so one without is
         * damage, and so is one with no valid slot (replfile_load says so too) */
        say("volume %" PRIu32 ": %s/REPL %s: the volume is not opened", r->number, vdir,
            lr == TSDB_ERR_NOTFOUND ? "is missing" : lr == TSDB_ERR_CORRUPT ? "has no valid slot" : "cannot be read");
        return lr == TSDB_ERR_CORRUPT ? TSDB_ERR_CORRUPT : -1;
    }
    int rc = -1;
    uint64_t draw = 0;
#ifdef TSDB_TEST_HOOKS
    {
        const char *dm = getenv("TSDB_DISKS_MUTANT");
        if (dm && strcmp(dm, "adoptlogdir") == 0 && r->open_gen == 0 &&
            memcmp(st.volume_uuid, r->uuid, 16) == 0 && memcmp(st.cluster_uuid, r->cluster, 16) == 0 &&
            st.node != r->node) {
            /* planted adoptlogdir: carry over OLD's v<N> directory in place instead of setting aside as .stale-<rid> */
            st.node = r->node;
            st.rid = r->rid;
        }
    }
#endif
    if (memcmp(st.volume_uuid, r->uuid, 16) || memcmp(st.cluster_uuid, r->cluster, 16) || st.node != r->node) {
        say("volume %" PRIu32 ": %s/REPL belongs to another volume, cluster or node (node %" PRIu32 ", this server is %"
            PRIu32 "): not opened", r->number, vdir, st.node, r->node);
        goto out;
    }
    /* a torn load added a belt to open_gen (replfile_load): the checks below are about what the slot held */
    uint64_t raw = st.open_gen - (torn ? REPLFILE_OPEN_GEN_BELT : 0);
    if (torn) {
        say("volume %" PRIu32 ": %s/REPL was damaged (a torn save or rot): its fence, led and log start are not "
            "trusted, the open generation skips ahead", r->number, vdir);
        if (cvolfs_test_mutant == CVOLFS_MUT_TRUSTUNSURE)
            st.open_gen -= REPLFILE_OPEN_GEN_BELT;
    }
    uint64_t rid = st.rid, gen = st.open_gen, nonce = st.open_nonce;
    if (cvolfs_test_mutant == CVOLFS_MUT_SAMERID) /* a new instance at every open: replfile_save refuses it */
        rid = r->rid ^ (uint64_t)getpid() ^ 1;
    if (rid != r->rid) {
        say("volume %" PRIu32 ": %s holds replica %016" PRIx64 ", the metadata group names %016" PRIx64
            " for this server: another instance of the directory, not opened",
            r->number, vdir, rid, r->rid);
        if (cvolfs_test_mutant != CVOLFS_MUT_SAMERID)
            goto out;
        st.rid = rid;
    }
    /* The older slot of the current copy holds the open before the newest save: raw = rec - 1 (rot of the slot at rec),
     * rec - 1 - belt (the save of rec followed a torn load) or at least rec (a save after rec the group never heard of,
     * or a later save of the same open). Anything else is an older copy, whose slot rot has only made the belt hide.
     * A copy exactly one open behind with a damaged newest slot looks like rot of the current one: it is let in, and
     * reported unsure. */
    uint64_t rec = r->open_gen;
    bool back1 = rec >= 1 && raw == rec - 1;
    bool back1belt = rec >= 1 + REPLFILE_OPEN_GEN_BELT && raw == rec - 1 - REPLFILE_OPEN_GEN_BELT;
    if (raw < rec && !(torn && (back1 || back1belt || cvolfs_test_mutant == CVOLFS_MUT_TORNSTALE))) {
        say("volume %" PRIu32 ": %s is at open generation %" PRIu64 ", below the %" PRIu64
            " the metadata group recorded: an older copy of the directory, not opened",
            r->number, vdir, raw, rec);
        goto out;
    }
    /* the test switch's copy one open behind shows this directory's own last open, nonce included */
    uint64_t rec_nonce = r->stale_first && raw == rec ? nonce : r->open_nonce;
    if (raw == rec && rec > 0 && nonce != rec_nonce && cvolfs_test_mutant != CVOLFS_MUT_REPLNONCE) {
        say("volume %" PRIu32 ": %s saved open generation %" PRIu64 " in another open than the one the metadata group"
            " recorded (nonce %016" PRIx64 ", recorded %016" PRIx64 "): an older copy of the directory, not opened",
            r->number, vdir, raw, nonce, rec_nonce);
        goto out;
    }
    if (gen < rec) /* the belt did not reach the record (back1belt): the report must be above it */
        gen = rec;
    while (draw == 0 && tsdb_random(&draw, sizeof draw) == 0)
        ; /* 0 is a REPL's without one */
    st.open_gen = gen + 1;
    st.open_nonce = cvolfs_test_mutant == CVOLFS_MUT_NONONCE ? 0 : draw;
    st.incarnation = r->incarnation;
    if (draw == 0 || (rc = replfile_save(rf, &st)) != 0) {
        /* fail-stop for the volume: nothing about the file is known, the handle is dropped and never retried */
        say("volume %" PRIu32 ": cannot save open generation %" PRIu64 " in %s/REPL (%s): the volume is not opened",
            r->number, gen + 1, vdir, draw ? tsdb_strerror(rc) : "no randomness");
        rc = -1;
        goto out;
    }
    out->rid = st.rid;
    out->gen = gen + 1;
    out->nonce = draw;
    out->unsure = st.unsure;
    snprintf(out->disk_root, sizeof out->disk_root, "%s", disks[target].path);
    memcpy(out->store_id, disks[target].store_id, 16);
    rc = 0;
out:
    replfile_close(rf);
    replfile_state_free(&st);
    return rc;
}

int cvolfs_prepare(const char *root, const struct cvolfs_rec *r, struct cvolfs_open *out)
{
    if (!root || !r || !out)
        return -1;
    struct cvolfs_disk d;
    memset(&d, 0, sizeof d);
    snprintf(d.path, sizeof d.path, "%s", root);
    d.disk_class = DISK_CLASS_SSD;
    d.state = META_STORE_UP;
    d.present = 1;
    return cvolfs_prepare_disks(root, &d, 1, r, out);
}

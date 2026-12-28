/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * What a start may rely on (src/ondisk.c): three lives of one directory.
 *
 *   1. A process writes to a file and dies before it synced it ("kill"), or because the sync failed ("eio").
 *   2. The next one opens the directory, tells what it found there (an id, a limit, a fence, the next log number) and
 *      builds on it. All it writes is synced, so all of it is acknowledged. Then the power fails.
 *   3. Whatever the second one told must still be so.
 *
 * The page cache is what makes this go wrong: the second life reads the first one's bytes there whether or not the disk
 * ever got them. crashfs keeps that difference from one process to the next (CRASHFS_STATE), so a file that the second life
 * did not sync, or whose lost pages it did not throw away, is cut back at its end. After a failed sync only the pages of that
 * sync are lost (CRASHFS_LIE=pages), as with a real kernel: what a later write makes dirty again does reach the disk.
 *
 * Or the first process dies BESIDE the second one: a command line tool that added a volume, a user or a tier store while the
 * server had the files open. The second life starts it then (other_dies) and goes on with what it finds in the files that it
 * reads again.
 *
 * A case is one place that settles a file or a directory before it relies on it. Beside them: an intent under a power loss at
 * every step of the open that rolls it forward; a sync that fails in the open itself (it is refused, naming the file, and the
 * next one shows the disk); a replica's log of which the disk kept a later page and lost an earlier one; opens that must sync
 * nothing (read only, fsync = 0), TIERS included; an ID that holds no number.
 *
 *   test_ondisk [--mutant M] [--only CASE] [scratch dir]     (needs build/libcrashfs.so beside the binary)
 *
 * M is a value of TSDB_ONDISK_MUTANT: nosync, nodrop, skip:SITE (the one call that was forgotten) or nowalanew. The run then
 * fails, with a line "ondisk: ... noticed" for the case that is there to see it. Six sites have no case here: parent@vN is
 * test_cvolfs's, raft test_cluster killpower's, and docs/tasks/ondisk-start.md says why state, parent@state, disk and
 * TIERS@append have none.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "internal.h"
#include "chunk.h"
#include "ecdiverge.h"
#include "ecgcmk.h"
#include "feed.h"
#include "marker.h"
#include "ppos.h"
#include "replica.h"
#include "replfile.h"
#include "tier.h"
#include "tierctl.h"
#include "tiers.h"
#include "users.h"
#include "tsdb_crypto.h"

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "scratch.h"
#include "watchdog.h"

#define DAY 86400000LL
#define T0 (20000 * DAY)

static char SELF[PATH_MAX], SHIM[PATH_MAX + 32], S[PATH_MAX];
static const char *MUT, *ONLY;
static int failures;

/* In a child: a step that has to work. The parent shows the child's stderr when it ends otherwise than it should. */
#define NEED(c)                                                                                                        \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: life %d needs %s (errno %s)\n", __FILE__, __LINE__, life, #c, strerror(errno));     \
            exit(3);                                                                                                   \
        }                                                                                                              \
    } while (0)

enum { NOTHING = 9 }; /* a life that only takes the state over, for the power loss at its end */
static int life; /* 0 the setup, 1 the one that dies, 2 the one that builds on it, 3 the one after the power loss */
static FILE *told;
static const char *ROOT; /* of the life that runs */

/* A case (the table is below the cases). */
static const struct kase {
    const char *name;
    void (*fn)(const char *dir);
    const char *file, *on; /* what the first life was writing: CRASHFS_EIO_ONLY and _ON; NULL: it just ends */
    const char *skip;      /* the site that settles it (skip:SITE) */
    bool kill, eio;
    bool more;         /* what is told may only grow: a number, first on its line */
    const char *slots; /* a file of two slots: run_slots */
    bool beside;       /* the first life runs and dies while the second one does: other_dies */
} *THIS;

/* The next write or sync that the case names is the one that is never done, or that fails. */
static void arm(void)
{
    if (life == 1)
        raise(SIGUSR2);
}

static void options(tsdb_options *o)
{
    tsdb_options_init(o);
    o->merge_threads = 0;
    o->wal_sync_ms = 0;
    o->stats = -1;
    o->create_volumes = 1;
    o->wal_max_batch_rows = 3000; /* more rows than that go straight to parts */
}

static tsdb *db_open(const char *dir)
{
    tsdb_options o;
    options(&o);
    tsdb *t = NULL;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    NEED(tsdb_open(p, &o, &t) == 0);
    return t;
}

static int count_row(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    (void)ts, (void)v;
    *(size_t *)ctx += n;
    return 0;
}

/* Tells which id the series `name` has and how many rows; -1 when it is not there. */
static void tell_series(tsdb *t, const char *name)
{
    tsdb_sid id = 0;
    size_t n = 0;
    int rc = tsdb_series_lookup(t, name, &id);
    if (rc == 0)
        rc = tsdb_query_raw(t, id, INT64_MIN + 1, INT64_MAX - 1, count_row, &n);
    fprintf(told, "series %s: rc %d, id %" PRIx64 ", %zu rows\n", name, rc, (uint64_t)id, n);
}

extern char **environ;

/* Life 2 of a case marked `beside`: the other process comes, writes, and dies in the write or sync that the case names. */
static void other_dies(void)
{
    void (*give)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "crashfs_give");
    void (*take)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "crashfs_take");
    const char *mode = getenv("TSDB_ONDISK_OTHER");
    NEED(give && take && mode);
    static char m[64], f[64], o[64], out[PATH_MAX];
    snprintf(m, sizeof m, "CRASHFS_MODE=%s", mode);
    snprintf(f, sizeof f, "CRASHFS_EIO_ONLY=%s", THIS->file);
    snprintf(o, sizeof o, "CRASHFS_EIO_ON=%s", THIS->on);
    snprintf(out, sizeof out, "%s.told1", ROOT);
    size_t n = 0, k = 0;
    while (environ[n])
        n++;
    char **env = calloc(n + 4, sizeof *env);
    NEED(env);
    for (size_t i = 0; i < n; i++) /* it does not lose the power at its end, and the planted bug is in this process */
        if (strncmp(environ[i], "CRASHFS_AT_EXIT=", 16) != 0 && strncmp(environ[i], "TSDB_ONDISK_MUTANT=", 19) != 0)
            env[k++] = environ[i];
    env[k++] = m, env[k++] = f, env[k++] = o;
    char *argv[] = {"test_ondisk", "--life", "1", (char *)THIS->name, (char *)ROOT, out, NULL};
    pid_t pid = 0;
    int st = -1;
    give(); /* from here to take() this process touches no file */
    int rc = posix_spawn(&pid, SELF, NULL, NULL, argv, env);
    if (rc == 0 && waitpid(pid, &st, 0) != pid)
        rc = errno;
    if (rc != 0 || !WIFEXITED(st) || WEXITSTATUS(st) != (strcmp(mode, "kill") ? 0 : 98)) {
        fprintf(stderr, "the process beside this one: %s, status 0x%x\n", strerror(rc), (unsigned)st);
        _exit(3);
    }
    take();
    free(env);
}

/* ------------------------------------------------------------ cases on a whole database */

static void c_series(const char *dir)
{
    tsdb *t = db_open(dir);
    tsdb_sid id = 0;
    if (life == 0) {
        NEED(tsdb_series_create(t, "old", TSDB_FLOAT32, NULL, &id) == 0 && tsdb_append(t, id, T0, 1) == 0);
        NEED(tsdb_close(t) == 0);
        return;
    }
    if (life == 1) {
        arm();
        (void)tsdb_series_create(t, "new", TSDB_FLOAT32, NULL, &id);
        return;
    }
    if (life == 2)
        NEED(tsdb_series_create(t, "new", TSDB_FLOAT32, NULL, &id) == 0 && tsdb_append(t, id, T0, 1) == 0);
    tell_series(t, "new");
}

static void c_states(const char *dir)
{
    tsdb *t = db_open(dir);
    tsdb_sid id = 0;
    uint32_t code = 0;
    if (life == 0) {
        NEED(tsdb_series_create(t, "s", TSDB_STATE, NULL, &id) == 0 && tsdb_state(t, id, "idle", &code) == 0);
        NEED(tsdb_close(t) == 0);
        return;
    }
    NEED(tsdb_series_lookup(t, "s", &id) == 0);
    if (life == 1) {
        arm();
        (void)tsdb_state(t, id, "running", &code);
        return;
    }
    if (life == 2) {
        NEED(tsdb_state(t, id, "running", &code) == 0);
        int64_t ts = T0;
        tsdb_values v = {.type = TSDB_STATE, .values = &code};
        NEED(tsdb_insert_series_values(t, id, &ts, &v, 1) == 0); /* the row holds the code, not the name */
    } else {
        code = 0;
        (void)tsdb_state_lookup(t, id, "running", &code);
    }
    fprintf(told, "state running is code %u\n", code);
}

static void c_retention(const char *dir)
{
    tsdb *t = db_open(dir);
    tsdb_sid id = 0;
    int64_t ms = 0;
    if (life == 0) {
        NEED(tsdb_series_create(t, "s", TSDB_FLOAT32, NULL, &id) == 0 && tsdb_set_retention(t, id, 9000 * DAY) == 0 &&
             tsdb_close(t) == 0);
        return;
    }
    NEED(tsdb_series_lookup(t, "s", &id) == 0);
    if (life == 1) {
        arm();
        (void)tsdb_set_retention(t, id, 30 * DAY);
        return;
    }
    NEED(tsdb_get_retention(t, id, &ms) == 0);
    fprintf(told, "retention %" PRId64 "\n", ms);
}

/* a slow series' rows go into long partitions, named after the class that CLASSES holds */
static void c_classes(const char *dir)
{
    enum { N = 6000 };
    tsdb *t = db_open(dir);
    tsdb_sid id = 0;
    if (life == 0)
        NEED(tsdb_close(t) == 0);
    if (life == 0)
        return;
    if (life == 1) /* new to this process: one that an open finds without a class keeps the shortest */
        NEED(tsdb_series_create(t, "s", TSDB_FLOAT32, NULL, &id) == 0);
    NEED(tsdb_series_lookup(t, "s", &id) == 0);
    if (life < 3) {
        static int64_t ts[N];
        static float v[N];
        for (int i = 0; i < N; i++)
            ts[i] = T0 - 400 * DAY + i * 3600000LL, v[i] = (float)i;
        arm();
        int rc = tsdb_insert_series(t, id, ts, v, N); /* a row an hour: it gives the series a class, written down first */
        if (life == 1)
            return;
        NEED(rc == 0);
    }
    int cls = -1;
    NEED(tsdb_series_class(t, id, &cls) == 0);
    fprintf(told, "class %d\n", cls);
    tell_series(t, "s");
}

static void c_lossy(const char *dir)
{
    tsdb *t = db_open(dir);
    tsdb_sid id = 0;
    tsdb_lossy l = {.mode = TSDB_LOSSY_STEP10, .exp = 3, .from_ts = INT64_MIN};
    if (life == 0) {
        NEED(tsdb_series_create_lossy(t, "x", TSDB_FLOAT32, NULL, 0, &l, &id) == 0 &&
             tsdb_series_create(t, "s", TSDB_FLOAT32, NULL, &id) == 0 && tsdb_close(t) == 0);
        return;
    }
    NEED(tsdb_series_lookup(t, "s", &id) == 0);
    if (life == 1) {
        l.exp = 1;
        arm();
        (void)tsdb_series_set_lossy(t, id, &l, NULL);
        return;
    }
    memset(&l, 0, sizeof l);
    NEED(tsdb_series_lossy(t, id, &l) == 0);
    fprintf(told, "lossy mode %d, exp %d\n", (int)l.mode, (int)l.exp);
}

/* A volume's series: its rows are found again only while the list names the volume. */
static void volume_rows(tsdb *t, const char *dir)
{
    char vol[PATH_MAX];
    snprintf(vol, sizeof vol, "%s/vol", dir);
    tsdb_sid id = 0;
    if (life == 2)
        NEED(tsdb_series_create(t, "v", TSDB_FLOAT32, vol, &id) == 0 && tsdb_append(t, id, T0, 1) == 0);
    tell_series(t, "v");
}

static void c_volumes(const char *dir) /* and ROOT_ID: the case names the file */
{
    char vol[PATH_MAX];
    snprintf(vol, sizeof vol, "%s/vol", dir);
    tsdb *t = db_open(dir);
    uint32_t v;
    if (life == 0) {
        NEED(tsdb_close(t) == 0);
        return;
    }
    if (life == 1) {
        arm();
        (void)tsdb_volume_add(t, vol, &v);
        return;
    }
    volume_rows(t, dir);
}

/* The add of a volume by a process that has not the database open, as the command line tool does it. */
static void add_volume(const char *dir, const char *vol)
{
    char p[PATH_MAX], v[PATH_MAX];
    uint32_t index;
    snprintf(p, sizeof p, "%s/db", dir);
    snprintf(v, sizeof v, "%s/%s", dir, vol);
    arm();
    int rc = tsdb_volume_add_dir(p, v, &index);
    NEED(life == 1 || rc == 0);
}

/* What `name` below dir holds, up to its first newline. */
static const char *line_of(const char *dir, const char *name)
{
    static char b[2][PATH_MAX];
    static int i;
    char p[PATH_MAX], *l = b[i++ % 2];
    snprintf(p, sizeof p, "%s/%s", dir, name);
    FILE *f = fopen(p, "r");
    size_t n = f ? fread(l, 1, PATH_MAX - 1, f) : 0;
    l[n] = '\0';
    if (f)
        fclose(f);
    char *e = strchr(l, '\n');
    if (!e)
        return n ? "(no whole line)" : f ? "(empty)" : "(no file)";
    *e = '\0';
    return l;
}

static void setup_db(const char *dir)
{
    NEED(tsdb_close(db_open(dir)) == 0);
}

/* `volume add` beside a server that then writes to the volume. */
static void c_volbeside(const char *dir)
{
    if (life == 0) {
        setup_db(dir);
        return;
    }
    if (life == 1) {
        add_volume(dir, "vol");
        return;
    }
    tsdb *t = db_open(dir);
    if (life == 2)
        other_dies();
    volume_rows(t, dir);
}

/* `volume add` again, after one that died before it synced VOLUMES's name. */
static void c_addname(const char *dir)
{
    if (life == 0) {
        setup_db(dir);
        return;
    }
    if (life < 3)
        add_volume(dir, "vol");
    if (life > 1)
        fprintf(told, "VOLUMES names %s\n", strstr(line_of(dir, "db/VOLUMES"), "vol") ? "it" : "nothing");
}

/* The volume's directory, made by one who died there. In a directory of its own: the database's open syncs its parent. */
static void c_volparent(const char *dir)
{
    char p[PATH_MAX];
    if (life == 0) {
        setup_db(dir);
        snprintf(p, sizeof p, "%s/sub", dir);
        NEED(mkdir(p, 0755) == 0);
    }
    snprintf(p, sizeof p, "%s/sub/vol", dir);
    if (life == 1)
        NEED(mkdir(p, 0755) == 0);
    if (life == 2)
        add_volume(dir, "sub/vol");
    if (life > 1)
        fprintf(told, "the volume holds the id %s\n", line_of(dir, "sub/vol/ROOT_ID"));
}

/* `volume add` to a database whose first open died while it wrote ID: the volume takes a copy of the number. */
static void c_idadd(const char *dir)
{
    if (life == 0)
        return;
    if (life == 1) {
        arm();
        (void)db_open(dir);
        return;
    }
    if (life == 2)
        add_volume(dir, "vol");
    fprintf(told, "ID %s, ROOT_ID %s\n", line_of(dir, "db/ID"), line_of(dir, "vol/ROOT_ID"));
}

static void c_id(const char *dir)
{
    if (life == 0)
        return;
    if (life == 1) {
        tsdb_options o;
        options(&o);
        tsdb *t = NULL;
        char p[PATH_MAX];
        snprintf(p, sizeof p, "%s/db", dir);
        arm();
        (void)tsdb_open(p, &o, &t);
        return;
    }
    tsdb *t = db_open(dir);
    NEED(strlen(line_of(dir, "db/ID")) == 16); /* not what a failed sync left: every volume takes a copy of it */
    volume_rows(t, dir);
}

/* An ID that holds no number. Not a life after a death: what an open and an add answer. */
static void c_badid(const char *dir)
{
    char p[PATH_MAX], id[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    snprintf(id, sizeof id, "%s/db/ID", dir);
    tsdb_options o;
    options(&o);
    tsdb *t = NULL;
    uint32_t v;
    if (life == 0) {
        setup_db(dir);
        return;
    }
    NEED(truncate(id, 5) == 0);
    fprintf(told, "add %d;", tsdb_volume_add_dir(p, "/nowhere/vol", &v));
    o.read_only = true; /* no volume holds the number yet: a reader goes on without one, a writer makes one */
    int rc = tsdb_open(p, &o, &t);
    fprintf(told, " reader %d, ID %s;", rc, line_of(dir, "db/ID"));
    if (rc == 0)
        tsdb_close(t);
    o.read_only = false;
    rc = tsdb_open(p, &o, &t);
    fprintf(told, " writer %d, ID of %zu;", rc, strlen(line_of(dir, "db/ID")));
    if (rc == 0)
        tsdb_close(t);
    life = 2, add_volume(dir, "vol");
    NEED(truncate(id, 5) == 0);
    for (int ro = 1; ro >= 0; ro--) {
        o.read_only = ro;
        rc = tsdb_open(p, &o, &t);
        fprintf(told, " with a volume %d;", rc);
        if (rc == 0)
            tsdb_close(t);
    }
}

/* The database's own directory: made by a process that got no further. */
static void c_newroot(const char *dir)
{
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    if (life == 1)
        NEED(mkdir(p, 0755) == 0);
    else if (life > 1)
        c_series(dir);
}

/* VOLUMES appears beside a running writer, from an adder that died before it synced the directory. */
static void c_volname(const char *dir)
{
    char a[PATH_MAX], b[PATH_MAX], vol[PATH_MAX];
    snprintf(vol, sizeof vol, "%s/vol", dir);
    snprintf(a, sizeof a, "%s/db/VOLUMES", dir);
    snprintf(b, sizeof b, "%s/db/aside", dir);
    if (life == 1)
        return;
    tsdb *t = db_open(dir);
    if (life == 0) {
        uint32_t v;
        NEED(tsdb_volume_add(t, vol, &v) == 0 && tsdb_close(t) == 0 && rename(a, b) == 0);
        return;
    }
    if (life == 2)
        NEED(rename(b, a) == 0);
    volume_rows(t, dir);
}

#ifdef TSDB_EC
static void add_store(const char *dir, const char *store)
{
    char p[PATH_MAX], s[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    snprintf(s, sizeof s, "%s/%s", dir, store);
    arm();
    int rc = tsdb_tier_add_dir(p, s, "ssd", TSDB_TIER_ALLOW_SHARED_DEV | TSDB_TIER_SINGLE_COPY);
    NEED(life == 1 || rc == 0);
}

static void tell_stores(const char *dir)
{
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    int fd = open(p, O_RDONLY | O_DIRECTORY);
    tiers_view v;
    NEED(fd >= 0 && tiers_load(fd, false, false, &v) == 0);
    fprintf(told, "%zu stores\n", v.nstores);
}

/* Until the tier's thread took over the new setting: it looks at TIERS once a second. */
static void await_after(const tier_settings *live, uint64_t after)
{
    for (int i = 0; i < 6000 && atomic_load(&live->tier_after_s) != after; i++)
        usleep(10000);
    NEED(atomic_load(&live->tier_after_s) == after);
}

static void c_tiers(const char *dir)
{
    if (life == 1) {
        add_store(dir, "store");
        return;
    }
    tsdb *t = db_open(dir);
    if (life == 0) {
        NEED(tsdb_close(t) == 0);
        return;
    }
    tell_stores(dir);
}

/* A setting written beside a server, which takes it over while it runs. Appended without VOLUMES's lock, which the server's
 * thread could hold while other_dies stops it. */
static void c_tierbeside(const char *dir)
{
    enum { AFTER = 7777 };
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    if (life == 0) {
        setup_db(dir);
        add_store(dir, "tstore");
        setup_db(dir);
        return;
    }
    if (life == 1) {
        int fd = open(p, O_RDONLY | O_DIRECTORY);
        tiers_settings s = {.set_mask = TSDB_TIER_SET_AFTER, .tier_after_s = AFTER};
        arm();
        NEED(fd >= 0);
        (void)tiers_append_settings(fd, true, TIERS_VOL_ALL, &s);
        return;
    }
    tsdb *t = db_open(dir);
    const tier_settings *live = tier_eng_settings(tsdb_test_engine(t, 0));
    NEED(live);
    if (life == 2) {
        other_dies();
        await_after(live, AFTER);
    }
    fprintf(told, "a part settles after %" PRIu64 " s\n", (uint64_t)live->tier_after_s);
}

/* The store's directory, made by one who died there; in a directory of its own, as c_volparent's. */
static void c_storeparent(const char *dir)
{
    char p[PATH_MAX];
    if (life == 0) {
        setup_db(dir);
        snprintf(p, sizeof p, "%s/sub", dir);
        NEED(mkdir(p, 0755) == 0);
    }
    snprintf(p, sizeof p, "%s/sub/tstore", dir);
    if (life == 1)
        NEED(mkdir(p, 0755) == 0);
    if (life == 2)
        add_store(dir, "sub/tstore");
    if (life > 1)
        fprintf(told, "the store is %s\n", access(p, F_OK) == 0 ? "there" : "gone");
}

/* A second `tier add`, after a first one that died before it synced TIERS's name. */
static void c_tiername(const char *dir)
{
    if (life == 0) { /* what the first add would sync the directory for before TIERS: a VOLUMES, a db_id */
        setup_db(dir);
        add_volume(dir, "vol");
        char p[PATH_MAX];
        uint8_t id[16];
        snprintf(p, sizeof p, "%s/db", dir);
        int fd = open(p, O_RDONLY | O_DIRECTORY);
        NEED(fd >= 0 && tiers_db_id_ensure(fd, true, id) == 0);
        close(fd);
        return;
    }
    if (life < 3)
        add_store(dir, life == 1 ? "tstore1" : "tstore2");
    if (life > 1)
        tell_stores(dir);
}
#endif

/* ------------------------------------------------------------ cases on one volume's engine */

static int64_t clock_at;
static int64_t test_clock(void *arg) { return (void)arg, clock_at; }

static eng *vol_open(const char *dir)
{
    tsdb_options o;
    options(&o);
    o.create_volumes = 0;
    if (clock_at)
        o.clock_ms = test_clock;
    eng *db = NULL;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    meta_cluster_open_allow(true);
    NEED(eng_open(p, &o, &db) == 0);
    return db;
}

static void vol_rows(eng *db, int64_t at, int n)
{
    uint32_t s;
    NEED(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    for (int i = 0; i < n; i++) {
        int64_t ts = at + i;
        float v = 1;
        NEED(eng_insert_series(db, TSDB_FLOAT32, s, &ts, &v, 1) == 0);
    }
}

/* Two slots, the older one overwritten: only the slot that is on the disk may be taken for the newest, or the next store
 * goes over the last good one, and a store that the power loss tears leaves none. (run_slots) */
static void c_fno(const char *dir)
{
    eng *db = vol_open(dir);
    if (life == 0)
        return; /* as the first open made it: one slot */
    if (life < 3) {
        vol_rows(db, T0 + life * DAY, 10);
        arm();
        int rc = eng_flush(db);
        if (life == 1)
            return;
        NEED(rc == 0);
    }
    fprintf(told, "open\n");
}

static void c_clock(const char *dir)
{
    clock_at = T0;
    eng *db = vol_open(dir);
    if (life == 0)
        return;
    if (life < 3) {
        clock_at = T0 + life * DAY;
        NEED(eng_now_ms(db) > T0);
        arm();
        int rc = eng_close(db); /* stores the last now it gave out */
        if (life == 1)
            return;
        NEED(rc == 0);
    }
    fprintf(told, "open\n");
}

static const uint8_t OID[16] = {7, 7, 7, 7, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};

#ifdef TSDB_EC
/* a volume of an erasure-coded cluster, as its manager makes it (no tier: none of these cases settles) */
static void ec_volume(const char *dir)
{
    eng_close(vol_open(dir));
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    int fd = open(p, O_RDONLY | O_DIRECTORY);
    NEED(fd >= 0 && meta_require(fd, true, META_REQ_CLUSTER | META_REQ_EC) == 0);
    close(fd);
    snprintf(p, sizeof p, "%s/db/META", dir);
    FILE *f = fopen(p, "a");
    NEED(f && fputs("volume_uuid=5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a\n", f) >= 0 && fclose(f) == 0);
}

static void c_diverged(const char *dir)
{
    if (life == 0) {
        ec_volume(dir);
        return;
    }
    eng *db = vol_open(dir);
    if (life == 1) {
        arm();
        (void)ec_diverge(db, 0, OID, EC_DIV_TEST);
        return;
    }
    fprintf(told, "diverged: %d\n", (int)atomic_load(&db->diverged));
}

/* PPOS: a flush of many partitions appends more than a page; the next one's records then lie behind the lost page */
static void day_rows(eng *db, int64_t first, int days)
{
    int64_t ts[500];
    float v[500] = {0};
    uint32_t s;
    for (int i = 0; i < days; i++)
        ts[i] = first + i * DAY;
    NEED(days <= 500 && eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    NEED(eng_insert_series(db, TSDB_FLOAT32, s, ts, v, (size_t)days) == 0);
}

static void c_ppos(const char *dir)
{
    uint32_t s;
    if (life == 0) {
        ec_volume(dir);
        eng *db = vol_open(dir);
        NEED(eng_series(db, "s", TSDB_FLOAT32, &s) == 0 && eng_close(db) == 0);
        db = vol_open(dir); /* a series found without a class has a partition a day */
        day_rows(db, T0 - 1000 * DAY, 400); /* as many as keep the file from being written anew at the next open */
        NEED(eng_close(db) == 0);
        return;
    }
    eng *db = vol_open(dir);
    if (life == 1) {
        day_rows(db, T0 - 300 * DAY, 300);
        arm();
        (void)eng_flush(db);
        return;
    }
    if (life == 2)
        NEED(eng_flush(db) == 0);
    fprintf(told, "%zu parts\n", db->nparts);
    for (size_t i = 0; i < db->nparts; i++) {
        uint64_t pos = 0;
        int rc = ppos_of(db, db->parts[i]->name, &pos);
        fprintf(told, "%s: rc %d, position %" PRIu64 "\n", db->parts[i]->name, rc, pos);
    }
}

static void c_gcmk(const char *dir)
{
    if (life == 0) {
        ec_volume(dir);
        return;
    }
    eng *db = vol_open(dir);
    if (life == 1) {
        mk m = {.type = MK_GC, .span = 1};
        m.u.gc = (mk_gc){.reason = MK_GC_RETIRED, .noids = 1, .oids = OID};
        arm();
        (void)ecgcmk_apply(db, 10, &m);
        return;
    }
    fprintf(told, "pending deletes: %zu\n", ecgcmk_pending_count(db));
}
#endif

static void feed_on(const char *dir)
{
    tsdb *t = db_open(dir);
    tsdb_feed_options fo = {0};
    NEED(tsdb_feed_enable(t, &fo) == 0 && tsdb_close(t) == 0);
}

static void c_feedslots(const char *dir)
{
    if (life == 0) {
        feed_on(dir);
        return;
    }
    eng *db = vol_open(dir);
    if (life == 1) {
        arm();
        (void)fslots_set_floor(db, 1000, 0);
        return;
    }
    fprintf(told, "the feed begins at %" PRIu64 "\n", db->feed_floor_event);
}

/* The feed's copy of a segment that the first life left unsynced: what the open puts under the name fwal_ is whole. */
static void c_fwal(const char *dir)
{
    if (life == 0) {
        feed_on(dir);
        return;
    }
    eng *db = vol_open(dir);
    if (life == 1) {
        uint32_t s;
        int64_t ts = T0;
        float v = 1;
        NEED(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
        arm();
        (void)eng_insert_series(db, TSDB_FLOAT32, s, &ts, &v, 1);
        return;
    }
    size_t recs = 0;
    for (uint64_t q = 1; q < 64; q++) {
        char name[64];
        snprintf(name, sizeof name, "fwal_%016" PRIx64 ".log", q);
        uint8_t *b;
        size_t len, pos = 0, r;
        if (faccessat(db->dirfd, name, F_OK, 0) != 0 || read_file(db->dirfd, name, &b, &len) != 0)
            continue;
        wal_rec wr;
        while ((r = wal_record(b + pos, len - pos, q, pos, &wr)) != 0)
            pos += r, recs++;
        free(b);
    }
    fprintf(told, "%zu records in the feed's segments\n", recs);
}

/* ------------------------------------------------------------ files of tsdbd */

static void c_repl(const char *dir)
{
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    if (life == 0)
        NEED(mkdir(p, 0755) == 0);
    int fd = open(p, O_RDONLY | O_DIRECTORY);
    struct replfile *rf;
    struct replfile_state st = {.node = 1, .open_gen = 1, .fence = 1, .led = 1};
    bool torn;
    NEED(fd >= 0);
    if (life == 0) {
        NEED(replfile_create(fd, &st, true, &rf) == 0);
        return;
    }
    NEED(replfile_load(fd, &rf, &st, &torn) == 0);
    if (life == 1) {
        st.fence = 9;
        arm();
        (void)replfile_save(rf, &st);
        return;
    }
    fprintf(told, "fence %" PRIu64 ", torn %d\n", st.fence, (int)torn);
}

static chunk_store *store_of(const char *dir)
{
    chunk_store *st = NULL;
    NEED(chunk_store_open(dir, NULL, &st) == 0);
    return st;
}

static void c_epoch(const char *dir)
{
    if (life == 0) {
        uint8_t id[16];
        NEED(chunk_store_init(dir, NULL, id) == 0 && chunk_store_raise(store_of(dir), 3, 2) == 0);
        return;
    }
    chunk_store *st = store_of(dir);
    if (life == 1) {
        arm();
        (void)chunk_store_raise(st, 3, 7);
        return;
    }
    fprintf(told, "fence %" PRIu64 "\n", chunk_store_epoch(st, 3));
}

static int count_chunk(void *ctx, const chunk_listed *c) { return (void)c, ++*(int *)ctx, 0; }

static void c_chunk(const char *dir) /* its name, or that of the first volume's directory */
{
    static uint8_t bytes[400];
    chunk_ident id = {.volume = 3, .pos = 0};
    memcpy(id.oid, OID, 16);
    chunk_geom g = {.k = 2, .m = 1, .cell = 50, .len = 300};
    if (life == 0) {
        uint8_t sid[16];
        NEED(chunk_store_init(dir, NULL, sid) == 0);
        if (!strcmp(ONLY, "storedir")) /* life 1 makes s3 itself */
            return;
        NEED(chunk_store_raise(store_of(dir), 3, 1) == 0);
        return;
    }
    chunk_store *st = store_of(dir);
    if (life == 1) {
        arm();
        (void)chunk_store_put(st, &id, &g, 1, bytes, NULL);
        return;
    }
    if (life == 2 && !strcmp(ONLY, "storedir")) /* a store that has the directory puts into it and syncs that only */
        NEED(chunk_store_put(st, &id, &g, 1, bytes, NULL) == 0);
    int n = 0;
    int rc = chunk_store_list(st, 3, true, count_chunk, &n);
    fprintf(told, "%d chunks\n", rc == TSDB_ERR_NOTFOUND ? 0 : n);
}

static void c_users(const char *dir)
{
    users us;
    user_verifier v = {.iterations = ITER_MIN, .salt_len = SALT_MIN};
    NEED(users_open(&us, dir, true) == 0);
    if (life == 0) {
        NEED(users_create(&us, 0, "root", USER_SUPERUSER, &v, NULL) == 0);
        return;
    }
    if (life == 1) {
        arm();
        (void)users_create(&us, 0, "alice", 0, &v, NULL);
        return;
    }
    fprintf(told, "alice is %s\n", users_find(&us, "alice") ? "a user" : "nobody");
}

/* `user add` beside a server, whose next look at USERS lets the user in. */
static void c_userbeside(const char *dir)
{
    if (life != 2) {
        c_users(dir);
        return;
    }
    users us;
    NEED(users_open(&us, dir, true) == 0);
    other_dies();
    NEED(users_reload(&us) == 0);
    fprintf(told, "alice is %s\n", users_find(&us, "alice") ? "a user" : "nobody");
}

/* ------------------------------------------------------------ a replica's log */

/* one record of `n` rows (n x 20 bytes and a head) whose first number is fno, as a leader sends it */
static size_t rows_record(uint8_t *b, uint32_t n, uint64_t fno, uint64_t seq, uint64_t off)
{
    size_t size = WAL_HDR + (size_t)n * WAL_ROW;
    uint32_t w = n | (uint32_t)WAL_KIND_ROWS << 28, id = 0;
    int64_t cms = T0;
    memset(b, 0, size);
    memcpy(b, &w, 4);
    memcpy(b + 16, &fno, 8);
    memcpy(b + 24, &cms, 8);
    for (uint32_t i = 0; i < n; i++) {
        int64_t ts = T0 + (int64_t)(fno + i) * 1000;
        memcpy(b + WAL_HDR + (size_t)i * WAL_ROW, &id, 4);
        memcpy(b + WAL_HDR + (size_t)i * WAL_ROW + 4, &ts, 8);
    }
    wal_reseal(b, seq, off);
    return size;
}

static void c_replica(const char *dir)
{
    enum { ROWS = 1000 }; /* about five pages a record */
    static uint8_t b[WAL_HDR + ROWS * WAL_ROW];
    if (life == 0) {
        eng *db = vol_open(dir);
        uint32_t s;
        NEED(eng_series(db, "s", TSDB_FLOAT32, &s) == 0 && eng_close(db) == 0);
        char p[PATH_MAX];
        snprintf(p, sizeof p, "%s/db/META", dir);
        FILE *f = fopen(p, "a");
        NEED(f && fputs("requires=replica\n", f) >= 0 && fclose(f) == 0);
        return;
    }
    tsdb_options o;
    options(&o);
    eng *db = NULL;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    NEED(eng_open_replica(p, &o, 0, &db) == 0);
    if (life == 1) {
        uint64_t seq = db->wal_seq ? db->wal_seq : 1, off = 0;
        for (int i = 0; i < 4; i++) {
            size_t n = rows_record(b, ROWS, 1 + (uint64_t)i * ROWS, seq, off);
            NEED(replica_append(db, seq, off, b, n) == 0);
            off += n;
            if (i == 0)
                NEED(replica_sync(db) == 0); /* the first is acknowledged */
            if (i == 2) {
                arm();
                (void)replica_sync(db);
                if (!strcmp(ONLY, "replicahole")) { /* the pages of the fourth were written later, and got through */
                    char seg[PATH_MAX + 64];
                    snprintf(seg, sizeof seg, "%s/wal_%016" PRIx64 ".log", p, seq);
                    int fd = open(seg, O_RDWR);
                    n = rows_record(b, ROWS, 1 + 3 * ROWS, seq, off);
                    NEED(fd >= 0 && pwrite(fd, b, n, (off_t)off) == (ssize_t)n && fdatasync(fd) == 0);
                }
                return;
            }
        }
    }
    fprintf(told, "%" PRIu64 " is durable\n", replica_durable_end(db));
}

/* ------------------------------------------------------------ the table */

static const struct kase cases[] = {
    {"series", c_series, "SERIES", "fdatasync", "SERIES", true, true, false, NULL, false},
    {"states", c_states, "STATES", "fdatasync", "STATES", true, true, false, NULL, false},
    {"retention", c_retention, "RETENTION", "fdatasync", "RETENTION", true, true, false, NULL, false},
    {"classes", c_classes, "CLASSES", "fdatasync", "CLASSES", true, true, false, NULL, false},
    {"lossy", c_lossy, "LOSSY", "fdatasync", "LOSSY", true, true, false, NULL, false},
    {"volumes", c_volumes, "VOLUMES", "fdatasync", "VOLUMES", true, true, false, NULL, false},
    {"rootid", c_volumes, "ROOT_ID", "fdatasync", "ROOT_ID", true, true, false, NULL, false},
    {"id", c_id, "ID", "fdatasync", "ID", true, true, false, NULL, false},
    {"idadd", c_idadd, "ID", "fdatasync", "ID@add", true, false, false, NULL, false},
    {"newroot", c_newroot, NULL, NULL, "parent", true, false, false, NULL, false},
    {"volname", c_volname, NULL, NULL, "dir-of-VOLUMES@reload", true, false, false, NULL, false},
    {"volbeside", c_volbeside, "VOLUMES", "fdatasync", "VOLUMES@reload", true, true, false, NULL, true},
    {"addname", c_addname, "db", "fsync", "dir-of-VOLUMES@add", true, false, false, NULL, false},
    {"volparent", c_volparent, NULL, NULL, "parent@volume", true, false, false, NULL, false},
#ifdef TSDB_EC
    {"tierbeside", c_tierbeside, "TIERS", "fdatasync", "TIERS@poll", true, false, false, NULL, true},
    {"storeparent", c_storeparent, NULL, NULL, "parent@store", true, false, false, NULL, false},
    {"tiername", c_tiername, "db", "fsync", "dir-of-TIERS", true, false, false, NULL, false},
    {"tiers", c_tiers, "TIERS", "fdatasync", "TIERS", true, true, false, NULL, false},
    {"diverged", c_diverged, "DIVERGED", "fdatasync", "DIVERGED", true, true, false, NULL, false},
    {"ppos", c_ppos, "PPOS", "fdatasync", "PPOS", true, true, false, NULL, false},
    {"gcmk", c_gcmk, "GCMK", "fdatasync", "GCMK", true, true, false, NULL, false},
#endif
    {"fno", c_fno, "FNO", "fdatasync", "FNO", true, true, false, "db/FNO", false},
    {"clock", c_clock, "CLOCK", "fdatasync", "CLOCK", true, true, false, "db/CLOCK", false},
    {"feedslots", c_feedslots, "FEEDSLOTS", "fdatasync", "FEEDSLOTS", true, true, false, NULL, false},
    {"fwal", c_fwal, "wal_", "fdatasync", "wal_0000000000000001.log", true, true, false, NULL, false},
    {"repl", c_repl, "REPL", "fdatasync", "REPL", true, true, false, NULL, false},
    {"epoch", c_epoch, "EPOCH", "fdatasync", "EPOCH", true, true, false, NULL, false},
    {"chunk", c_chunk, "s3", "fsync", "chunks", true, false, false, NULL, false},
    {"storedir", c_chunk, "store", "fsync", "store", true, false, false, NULL, false},
    {"users", c_users, "USERS", "fdatasync", "USERS", true, true, false, NULL, false},
    {"userbeside", c_userbeside, "USERS", "fdatasync", "USERS@tail", true, true, false, NULL, true},
    {"replica", c_replica, "wal_", "fdatasync", "wal_0000000000000001.log", true, true, true, NULL, false},
    {"replicahole", c_replica, "wal_", "fdatasync", "wal_0000000000000001.log", false, true, true, NULL, false},
};
#define NCASES (sizeof cases / sizeof *cases)

/* ------------------------------------------------------------ lives */

static char errfile[PATH_MAX];

/* Runs life `n` of `name` in `root`/store. env: "NAME=value" ..., NULL. The exit status, -1 for a signal. */
static int run_life(const char *root, const char *name, int n, const char *const *env)
{
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        char san[512], num[16], out[PATH_MAX + 16];
        const char *had = getenv("ASAN_OPTIONS");
        snprintf(san, sizeof san, "%s:verify_asan_link_order=0:detect_leaks=0", had ? had : "");
        setenv("ASAN_OPTIONS", san, 1);
        /* a life closes nothing, so an engine thread that ended by itself (the feed's cleaner, once a sync failed the engine)
         * is never joined: TSan calls that a leak and ends the life with 66, if the thread was done in time. Races count. */
        had = getenv("TSAN_OPTIONS");
        snprintf(san, sizeof san, "%s report_thread_leaks=0", had ? had : "");
        setenv("TSAN_OPTIONS", san, 1);
        if (n == 0 || n == 1)
            unsetenv("TSDB_ONDISK_MUTANT"); /* the bug is in the start that comes after the death */
        for (size_t i = 0; env[i]; i++)
            putenv((char *)env[i]);
        snprintf(num, sizeof num, "%d", n);
        snprintf(out, sizeof out, "%s.told%d", root, n);
        int null = open("/dev/null", O_WRONLY), err = open(errfile, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (null < 0 || err < 0 || dup2(null, 1) < 0 || dup2(err, 2) < 0)
            _exit(126);
        execl(SELF, "test_ondisk", "--life", num, name, root, out, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

/* The environment of a life on the tree `root`: the shim, the state that goes from life to life, and what `more` adds. */
struct shim_env {
    char preload[PATH_MAX + 64], root[PATH_MAX + 32], state[PATH_MAX + 32], mark[PATH_MAX + 32], only[64], on[32];
    const char *v[16];
};

static const char *const *shim_env(struct shim_env *e, const char *root, const char *only, const char *on,
                                   const char *const *more)
{
    size_t n = 0;
    snprintf(e->preload, sizeof e->preload, "LD_PRELOAD=%s", SHIM);
    snprintf(e->root, sizeof e->root, "CRASHFS_ROOT=%s", root);
    snprintf(e->state, sizeof e->state, "CRASHFS_STATE=%s.state", root);
    snprintf(e->mark, sizeof e->mark, "CRASHFS_MARK=%s.mark", root);
    e->v[n++] = e->preload, e->v[n++] = e->root, e->v[n++] = e->state, e->v[n++] = e->mark;
    e->v[n++] = "CRASHFS_LIE=pages";
    if (only) {
        snprintf(e->only, sizeof e->only, "CRASHFS_EIO_ONLY=%s", only);
        e->v[n++] = e->only;
    }
    if (on) {
        snprintf(e->on, sizeof e->on, "CRASHFS_EIO_ON=%s", on);
        e->v[n++] = e->on;
    }
    bool prob = false;
    for (; *more; more++) {
        prob |= !strncmp(*more, "CRASHFS_PROB=", 13);
        e->v[n++] = *more;
    }
    if (!prob)
        e->v[n++] = "CRASHFS_PROB=0";
    e->v[n] = NULL;
    return e->v;
}

static void sh(const char *fmt, const char *a)
{
    char cmd[3 * PATH_MAX];
    snprintf(cmd, sizeof cmd, fmt, a, a, a);
    if (system(cmd) != 0)
        fprintf(stderr, "command failed: %s\n", cmd);
}

static bool exists(const char *root, const char *suffix)
{
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s%s", root, suffix);
    return access(p, F_OK) == 0;
}

static void slurp(const char *root, const char *suffix, char *out, size_t cap)
{
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s%s", root, suffix);
    FILE *f = fopen(p, "r");
    size_t n = f ? fread(out, 1, cap - 1, f) : 0;
    out[n] = '\0';
    if (f)
        fclose(f);
}

/* A failure of the case `c`: with a planted bug it is what the run is for. `why` on one line. */
static void failed(const char *c, const char *how, const char *why)
{
    printf("ondisk: %s after %s: %s%s%s\n", c, how, why, MUT ? ": noticed " : "", MUT ? MUT : "");
    failures++;
    if (MUT)
        return;
    char err[8192];
    slurp(errfile, "", err, sizeof err);
    fprintf(stderr, "%s", err);
}

static void begin(char *root, size_t cap, const char *name, const char *how)
{
    if (snprintf(root, cap, "%s/%s-%s", S, name, how) >= (int)cap) {
        fprintf(stderr, "test_ondisk: %s is too long\n", S);
        exit(1);
    }
    snprintf(errfile, sizeof errfile, "%s.err", root);
    sh("rm -rf '%s' '%s'.*; mkdir -p '%s/store'", root);
}

static const char *const none[] = {NULL};
static const char *const m_kill[] = {"CRASHFS_MODE=kill", NULL};
static const char *const m_eio[] = {"CRASHFS_MODE=eio", NULL};
static const char *const m_loss[] = {"CRASHFS_AT_EXIT=1", NULL};

/* The setup and the first life. true: it died as it should have. */
static bool first_lives(const char *root, const char *name, const char *file, const char *on, bool eio, bool beside,
                        const char *how)
{
    struct shim_env e;
    if (run_life(root, name, 0, none) != 0) {
        failed(name, how, "the setup failed");
        return false;
    }
    if (beside) /* the second life starts it */
        return true;
    int rc = run_life(root, name, 1, shim_env(&e, root, file, on, !file ? none : eio ? m_eio : m_kill));
    if (rc != (file && !eio ? 98 : 0) || (file && eio && !exists(root, ".mark"))) {
        char why[128];
        snprintf(why, sizeof why, "the first life ended with %d, not in the %s of %s", rc, on ? on : "end",
                 file ? file : "it");
        failed(name, how, why);
        return false;
    }
    return true;
}

static void run_slots(const struct kase *c, bool eio);

static void run_case(const struct kase *c, bool eio)
{
    if (c->slots) {
        run_slots(c, eio);
        return;
    }
    const char *how = eio ? "eio" : "kill";
    char root[PATH_MAX - 64], was[4096], is[4096], why[9000];
    struct shim_env e;
    begin(root, sizeof root, c->name, how);
    if (!first_lives(root, c->name, c->file, c->on, eio, c->beside, how))
        return;
    const char *const with[] = {m_loss[0], eio ? "TSDB_ONDISK_OTHER=eio" : "TSDB_ONDISK_OTHER=kill", NULL};
    int rc = run_life(root, c->name, 2, shim_env(&e, root, NULL, NULL, with));
    slurp(root, ".told2", was, sizeof was);
    if (rc != 0 || !was[0] || (c->beside && eio && !exists(root, ".mark"))) {
        snprintf(why, sizeof why, "the second life ended with %d", rc);
        failed(c->name, how, why);
        return;
    }
    rc = run_life(root, c->name, 3, none);
    slurp(root, ".told3", is, sizeof is);
    if (rc != 0 || (c->more ? strtoull(is, NULL, 10) < strtoull(was, NULL, 10) : strcmp(was, is) != 0)) {
        for (char *p = was; (p = strchr(p, '\n'));)
            *p = ';';
        for (char *p = is; (p = strchr(p, '\n'));)
            *p = ';';
        snprintf(why, sizeof why, "the second life told \"%s\", after the power loss it is \"%s\" (status %d)", was, is,
                 rc);
        failed(c->name, how, why);
        return;
    }
    if (!MUT)
        sh("rm -rf '%s' '%s'.*", root);
}

/* The first 512 bytes of each slot (4 KiB apart) of `file`; 0 where the file ends before them. */
static bool read_slots(const char *root, const char *file, uint8_t b[2][512])
{
    char p[2 * PATH_MAX];
    snprintf(p, sizeof p, "%s/store/%s", root, file);
    int fd = open(p, O_RDONLY);
    memset(b, 0, 2 * 512);
    bool ok = fd >= 0 && pread(fd, b[0], 512, 0) >= 0 && pread(fd, b[1], 512, 4096) >= 0;
    if (fd >= 0)
        close(fd);
    return ok;
}

/* Two slots, the older one overwritten: a store that a power loss tears must leave a good one. The first slot that the
 * second life writes is compared with what the disk had: one good slot there has to be untouched. */
static void run_slots(const struct kase *c, bool eio)
{
    const char *how = eio ? "eio" : "kill";
    static const char *const m_store[] = {"CRASHFS_MODE=kill", "CRASHFS_PROB=1", NULL};
    char root[PATH_MAX - 64];
    uint8_t disk[2][512], now[2][512];
    static const uint8_t zero[512];
    struct shim_env e;
    for (int pass = 0; pass < 2; pass++) {
        begin(root, sizeof root, c->name, how);
        if (!first_lives(root, c->name, c->file, c->on, eio, false, how))
            return;
        int rc = pass ? run_life(root, c->name, 2, shim_env(&e, root, c->file, c->on, m_store))
                      : run_life(root, c->name, NOTHING, shim_env(&e, root, NULL, NULL, m_loss));
        if (rc != (pass ? 98 : 0) || !read_slots(root, c->slots, pass ? now : disk)) {
            failed(c->name, how, "the second life stored nothing");
            return;
        }
    }
    int good = 0, left = 0;
    for (int i = 0; i < 2; i++) {
        bool on_disk = memcmp(disk[i], zero, 512) != 0;
        good += on_disk;
        left += on_disk && !memcmp(disk[i], now[i], 512);
    }
    if (!good || !left)
        failed(c->name, how, "the next store goes over the only slot that the disk has");
    else if (!MUT)
        sh("rm -rf '%s' '%s'.*", root);
}

/* ------------------------------------------------------------ an intent, rolled forward by an open that loses the power */

enum { IDAYS = 4, IROWS = 4000 };

static void c_intent(const char *dir)
{
    tsdb_options o;
    options(&o);
    o.partition_classes = 0;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    tsdb *t = NULL;
    tsdb_sid id = 0;
    int rc = tsdb_open(p, &o, &t);
    if (life == 2)
        return; /* whatever it got to: nobody was told */
    NEED(rc == 0);
    if (life == 0) {
        NEED(tsdb_series_create(t, "s", TSDB_FLOAT32, NULL, &id) == 0 && tsdb_close(t) == 0);
        return;
    }
    NEED(tsdb_series_lookup(t, "s", &id) == 0);
    if (life == 1) {
        static int64_t ts[IDAYS * IROWS];
        static float v[IDAYS * IROWS];
        for (int i = 0; i < IDAYS * IROWS; i++)
            ts[i] = T0 + i / IROWS * DAY + i % IROWS * 1000, v[i] = (float)i;
        arm();
        (void)tsdb_insert_series(t, id, ts, v, IDAYS * IROWS);
        return;
    }
    size_t n = 0;
    NEED(tsdb_query_raw(t, id, INT64_MIN + 1, INT64_MAX - 1, count_row, &n) == 0);
    fprintf(told, "%zu rows\n", n);
}

static void run_intents(void)
{
    char root[PATH_MAX - 64], is[256], why[512], w[48], sd[48];
    int losses = 0, whole = 0;
    for (int seed = 1; seed <= 6; seed++)
        for (int k = 0;; k++) {
            struct shim_env e;
            begin(root, sizeof root, "intent", "kill");
            if (!first_lives(root, "intent", "txn_", "fdatasync", false, false, "kill"))
                return;
            snprintf(w, sizeof w, "CRASHFS_WARMUP=%d", k);
            snprintf(sd, sizeof sd, "CRASHFS_SEED=%d", seed * 100 + k);
            const char *const more[] = {"CRASHFS_PROB=1", w, "CRASHFS_TEAR=1", sd, NULL};
            int rc = run_life(root, "intent", 2, shim_env(&e, root, NULL, NULL, more));
            if (rc != 99 && rc != 0) {
                snprintf(why, sizeof why, "the open that rolls it forward ended with %d at step %d", rc, k);
                failed("intent", "kill", why);
                return;
            }
            losses += rc == 99;
            int rc3 = run_life(root, "intent", 3, none);
            slurp(root, ".told3", is, sizeof is);
            long n = strtol(is, NULL, 10);
            whole += n > 0;
            if (rc3 != 0 || (n != 0 && n != IDAYS * IROWS)) {
                snprintf(why, sizeof why,
                         "a power loss at step %d (seed %d) of the open left %ld of %d rows of one insert (status %d)", k,
                         seed * 100 + k, n, IDAYS * IROWS, rc3);
                failed("intent", "kill", why);
                return;
            }
            if (rc == 0)
                break; /* fewer steps than that */
        }
    printf("  intent: %d power losses in the open that rolls it forward, the insert whole after %d of them, gone after "
           "the others\n", losses, whole);
    sh("rm -rf '%s' '%s'.*", root);
}

/* ------------------------------------------------------------ the open whose own sync fails; opens that sync nothing */

/* readonly and nofsync: the database has a tier. Its store lies outside of what the shim watches: a chunk store always syncs. */
static void c_open(const char *dir)
{
    const bool tier = strcmp(ONLY, "refused") != 0;
    if (life == 0 || life == 1 || life == 3) {
        c_series(dir);
#ifdef TSDB_EC
        if (life == 0 && tier) {
            add_store(dir, "tstore");
            setup_db(dir);
        }
#endif
        return;
    }
    tsdb_options o;
    options(&o);
    o.read_only = !strcmp(ONLY, "readonly");
    o.fsync = strcmp(ONLY, "nofsync") != 0;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/db", dir);
    tsdb *t = NULL;
    raise(SIGUSR2); /* the next sync (of SERIES, or of anything) fails */
    int rc = tsdb_open(p, &o, &t);
#ifdef TSDB_EC
    if (rc == 0 && tier && !o.read_only) { /* and a TIERS that grows while it runs is read, not synced */
        int fd = open(p, O_RDONLY | O_DIRECTORY);
        tiers_settings s = {.set_mask = TSDB_TIER_SET_AFTER, .tier_after_s = 7777};
        NEED(fd >= 0 && tiers_append_settings(fd, false, TIERS_VOL_ALL, &s) == 0);
        await_after(tier_eng_settings(tsdb_test_engine(t, 0)), 7777);
    }
#else
    (void)tier;
#endif
    fprintf(told, "%d\n", rc);
}

static void run_badid(void)
{
    char root[PATH_MAX - 64], is[4096], err[8192], want[512];
    begin(root, sizeof root, "badid", "kill");
    int rc = run_life(root, "badid", 0, none);
    if (rc == 0)
        rc = run_life(root, "badid", 2, none);
    slurp(root, ".told2", is, sizeof is);
    slurp(errfile, "", err, sizeof err);
    snprintf(want, sizeof want, "add %d; reader 0, ID (no whole line); writer 0, ID of 16; with a volume %d; with a volume %d;",
             TSDB_ERR_CORRUPT, TSDB_ERR_CORRUPT, TSDB_ERR_CORRUPT);
    if (rc != 0 || strcmp(is, want) != 0 || !strstr(err, "store/db/ID holds no number")) {
        char why[5200];
        snprintf(why, sizeof why, "it told \"%s\" and not \"%s\" (status %d)", is, want, rc);
        failed("badid", "damage", why);
        return;
    }
    sh("rm -rf '%s' '%s'.*", root);
}

static void run_opens(const char *name, const char *file, const char *on)
{
    char root[PATH_MAX - 64], is[4096], err[8192], why[512];
    struct shim_env e;
    begin(root, sizeof root, name, "kill");
    if (!first_lives(root, name, "SERIES", "fdatasync", false, false, "kill"))
        return;
    unlink(errfile);
    const bool refuse = !strcmp(name, "refused");
    char below[PATH_MAX];
    snprintf(below, sizeof below, "CRASHFS_EIO_DIR=%s/store/db", root);
    const char *const with[] = {m_eio[0], refuse ? NULL : below, NULL};
    int rc = run_life(root, name, 2, shim_env(&e, root, file, on, with));
    slurp(root, ".told2", is, sizeof is);
    slurp(errfile, "", err, sizeof err);
    int got = atoi(is);
    const bool tried = exists(root, ".mark");
    if (rc != 0 || got != (refuse ? TSDB_ERR_IO : 0) || tried != refuse || (refuse && !strstr(err, "store/db/SERIES"))) {
        snprintf(why, sizeof why, "the open answered %d (status %d), a sync %s", got, rc, tried ? "failed" : "was never tried");
        failed(name, "kill", why);
        return;
    }
    if (refuse) { /* the failed sync dropped the pages: the next start finds what the disk has, and goes on */
        rc = run_life(root, name, 3, shim_env(&e, root, NULL, NULL, m_loss));
        slurp(root, ".told3", is, sizeof is);
        if (rc != 0 || strncmp(is, "series new: rc -", 16) != 0) {
            snprintf(why, sizeof why, "the open after it ended with %d and told \"%.80s\"", rc, is);
            failed(name, "kill", why);
            return;
        }
    }
    sh("rm -rf '%s' '%s'.*", root);
}

static int life_main(char **argv)
{
    char dir[PATH_MAX];
    life = atoi(argv[2]);
    ONLY = argv[3];
    ROOT = argv[4];
    snprintf(dir, sizeof dir, "%s/store", ROOT);
    if (!realpath("/proc/self/exe", SELF))
        return 125;
    if (!(told = fopen(argv[5], "w")))
        return 125;
    void (*fn)(const char *) = !strcmp(ONLY, "intent") ? c_intent : !strcmp(ONLY, "badid") ? c_badid : c_open;
    for (size_t i = 0; i < NCASES; i++)
        if (!strcmp(cases[i].name, ONLY))
            THIS = &cases[i], fn = THIS->fn;
    if (life != NOTHING)
        fn(dir);
    fclose(told);
    return 0; /* nothing is closed: it ends as a killed process does, but for the shim, which takes stock at the exit */
}

int main(int argc, char **argv)
{
    if (argc == 6 && !strcmp(argv[1], "--life"))
        exit(life_main(argv));
#ifdef __APPLE__
    printf("test_ondisk: skipped (crashfs is Linux only)\n");
    return 0;
#endif
    const char *base = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            MUT = argv[++i];
        else if (!strcmp(argv[i], "--only") && i + 1 < argc)
            ONLY = argv[++i];
        else
            base = argv[i];
    }
    th_watchdog("test_ondisk", 600);
    if (!realpath("/proc/self/exe", SELF)) {
        perror("realpath");
        return 1;
    }
    snprintf(SHIM, sizeof SHIM, "%s", SELF);
    char *slash = strrchr(SHIM, '/');
    snprintf(slash + 1, sizeof SHIM - (size_t)(slash + 1 - SHIM), "libcrashfs.so");
    if (access(SHIM, R_OK) != 0) {
        fprintf(stderr, "test_ondisk: %s is missing (make it first)\n", SHIM);
        return 1;
    }
    if (!realpath(scratch_make(base, "test_ondisk"), S)) {
        perror("realpath");
        return 1;
    }
    if (MUT)
        setenv("TSDB_ONDISK_MUTANT", MUT, 1);
    size_t ran = 0;
    const char *skip = MUT && !strncmp(MUT, "skip:", 5) ? MUT + 5 : NULL;
    for (size_t i = 0; i < NCASES; i++) {
        const struct kase *c = &cases[i];
        if ((ONLY && strcmp(ONLY, c->name) != 0) || (skip && strcmp(skip, c->skip) != 0))
            continue;
        if (c->kill)
            run_case(c, false), ran++;
        if (c->eio)
            run_case(c, true), ran++;
    }
    if ((!ONLY || !strcmp(ONLY, "intent")) && (!skip || strstr(skip, "txn_")))
        run_intents(), ran++;
    if (!skip && (!ONLY || !strcmp(ONLY, "refused")))
        run_opens("refused", "SERIES", "fdatasync"), ran++;
    if (!skip && (!ONLY || !strcmp(ONLY, "readonly")))
        run_opens("readonly", NULL, "fdatasync"), ran++;
    if (!skip && (!ONLY || !strcmp(ONLY, "nofsync")))
        run_opens("nofsync", NULL, "fdatasync"), ran++;
    if (!skip && (!ONLY || !strcmp(ONLY, "badid")))
        run_badid(), ran++;
    if (!ran) {
        fprintf(stderr, "test_ondisk: no such case\n");
        return 2;
    }
    scratch_done(MUT ? 0 : failures);
    if (failures) {
        printf("test_ondisk: %d failures\n", failures);
        return 1;
    }
    printf("test_ondisk: %zu runs OK\n", ran);
    return 0;
}

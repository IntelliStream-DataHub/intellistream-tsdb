/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for N1 NFS storage domain polish (mountinfo auto-discovery, domain Prometheus metrics)
 * and shared NFS mode (src/shlock.c OFD locks/slots/ledger/CLAIM/G2/volumes.cache/poisoning,
 * META requires=nfs-ha, jr_commit ledger hook, and end-to-end 3-node --mode shared cluster
 * with planned handoff, domain maint, rollback/ack-divergence, relocate, and SIGKILL failover).
 *
 * Usage:
 *   TSDBD=./build/tsdbd TSDB_CLI=./build/tsdb ./build/test_shlock [scratch_dir]
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <inttypes.h>
#include <limits.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "feed.h"
#include "internal.h"
#include "shlock.h"
#include "tsdb.h"
#include "tsdb_client.h"

static char g_root[1024];
static char g_tsdbd[1024];
static char g_cli[1024];
static pid_t g_pids[8];
static int g_npids;

static void cleanup_pids(void)
{
    for (int i = 0; i < g_npids; i++) {
        if (g_pids[i] > 0) {
            kill(g_pids[i], SIGKILL);
            waitpid(g_pids[i], NULL, 0);
            g_pids[i] = 0;
        }
    }
}

static int rm_cb(const char *p, const struct stat *st, int t, struct FTW *f)
{
    (void)st;
    (void)t;
    (void)f;
    return remove(p);
}

static void rm_rf(const char *p)
{
    if (p && p[0])
        nftw(p, rm_cb, 32, FTW_DEPTH | FTW_PHYS);
}

#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "test_shlock: FAIL at %s:%d: %s\n", __FILE__, __LINE__, #cond);                            \
            exit(1);                                                                                                   \
        }                                                                                                              \
    } while (0)

static void mk_dir(const char *p)
{
    CHECK(mkdir(p, 0755) == 0 || errno == EEXIST);
}

static uint64_t mono_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void sleep_ms(int ms)
{
    struct timespec ts = {ms / 1000, (long)(ms % 1000) * 1000000L};
    nanosleep(&ts, NULL);
}

static int read_port_file_all(const char *path, int timeout_ms, int *port, int *mport, int *pport)
{
    for (int i = 0; i < timeout_ms / 20; i++) {
        FILE *f = fopen(path, "r");
        if (f) {
            int p = 0, pid = 0, mp = 0, pp = 0;
            int got = fscanf(f, "%d %d %d %d", &p, &pid, &mp, &pp);
            fclose(f);
            if (got >= 2 && p > 0) {
                if (port)
                    *port = p;
                if (mport)
                    *mport = got >= 3 ? mp : 0;
                if (pport)
                    *pport = got >= 4 ? pp : 0;
                return 0;
            }
        }
        sleep_ms(20);
    }
    return -1;
}

static int run_cli(const char *const argv[], char *out, size_t cap)
{
    int pfd[2];
    CHECK(pipe(pfd) == 0);
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        close(pfd[0]);
        dup2(pfd[1], STDOUT_FILENO);
        dup2(pfd[1], STDERR_FILENO);
        close(pfd[1]);
        execv(argv[0], (char *const *)argv);
        _exit(127);
    }
    close(pfd[1]);
    size_t len = 0;
    if (out && cap > 1) {
        ssize_t r;
        while ((r = read(pfd[0], out + len, cap - 1 - len)) > 0)
            len += (size_t)r;
        out[len] = '\0';
    } else {
        char sink[256];
        while (read(pfd[0], sink, sizeof sink) > 0) {
        }
    }
    close(pfd[0]);
    int st = 0;
    waitpid(pid, &st, 0);
    return WIFEXITED(st) ? WEXITSTATUS(st) : 128;
}

static int http_get(int port, const char *req_path, char *out, size_t cap)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_port = htons((uint16_t)port);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        close(fd);
        return -1;
    }
    char req[256];
    int n = snprintf(req, sizeof req, "GET %s HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n", req_path);
    if (write(fd, req, (size_t)n) != n) {
        close(fd);
        return -1;
    }
    size_t len = 0;
    ssize_t r;
    while (len + 1 < cap && (r = read(fd, out + len, cap - 1 - len)) > 0)
        len += (size_t)r;
    out[len] = '\0';
    close(fd);
    return (int)len;
}

/* ---- Test 1: shlock OFD fencing, G2 epoch check, CLAIM, poisoning, rollback, volumes.cache ---- */

static void test_shlock_unit(void)
{
    char vdir[PATH_MAX], sdir[PATH_MAX];
    snprintf(vdir, sizeof vdir, "%s/unit_vol", g_root);
    snprintf(sdir, sizeof sdir, "%s/unit_state", g_root);
    mk_dir(vdir);
    mk_dir(sdir);

    uint8_t uuid1[16], uuid2[16];
    for (int i = 0; i < 16; i++) {
        uuid1[i] = (uint8_t)(0x10 + i);
        uuid2[i] = (uint8_t)(0x20 + i);
    }

    /* Try acquire before LOCK exists -> NOTFOUND (never creates LOCK). */
    struct shlock_grant *g1 = NULL, *g2 = NULL;
    CHECK(shlock_try_acquire(vdir, uuid1, &g1) == TSDB_ERR_NOTFOUND);

    /* Create LOCK: idempotent for same uuid, refuses different uuid. */
    CHECK(shlock_create(vdir, uuid1) == 0);
    CHECK(shlock_create(vdir, uuid1) == 0);
    CHECK(shlock_create(vdir, uuid2) == TSDB_ERR_CORRUPT);

    /* Acquire with wrong uuid fails; correct uuid succeeds. */
    CHECK(shlock_try_acquire(vdir, uuid2, &g1) == TSDB_ERR_CORRUPT);
    CHECK(shlock_try_acquire(vdir, uuid1, &g1) == 0 && g1 != NULL);

    /* Second open description in SAME process MUST be refused (real F_OFD_SETLK, not POSIX F_SETLK). */
    CHECK(shlock_try_acquire(vdir, uuid1, &g2) == TSDB_ERR_LOCKED && g2 == NULL);

    /* Claim epoch 5 cleanly. */
    uint64_t hi = 0;
    bool div = false;
    CHECK(shlock_claim(g1, 5, 1, "127.0.0.1:9001", 0, 64, 64, 0, INT64_MIN, NULL, &hi, &div) == 0);
    CHECK(!div);
    CHECK(shlock_vcache_raise(sdir, 1, uuid1, 5) == 0);
    uint64_t vc = 0;
    CHECK(shlock_vcache_get(sdir, 1, &vc) == 0 && vc == 5);

    /* MANIFEST.5 must exist. */
    char mpath[PATH_MAX + 32];
    snprintf(mpath, sizeof mpath, "%s/MANIFEST.5", vdir);
    CHECK(access(mpath, F_OK) == 0);

    /* Heartbeat alternates slots; read barrier succeeds. */
    int s_before = g1->active_slot;
    CHECK(shlock_heartbeat(g1) == 0);
    CHECK(g1->active_slot == 1 - s_before);
    uint64_t t_arr = mono_ns();
    CHECK(shlock_read_barrier(g1, t_arr) == 0);
    /* Ack gate continuity check: fresh write passes; stale gap fails; slow in-flight fails. */
    uint64_t now = mono_ns();
    uint64_t fg = atomic_load(&g1->fence_gen);
    CHECK(shlock_ack_ok(g1, now, now + 1000000ULL, fg, 10000));
    CHECK(!shlock_ack_ok(g1, now, now + 2500000000ULL, fg, 10000)); /* >= lease/5 */
    CHECK(!shlock_ack_ok(g1, now + 9000000000ULL, now + 9001000000ULL, fg, 10000)); /* >= lease - margin */
    CHECK(!shlock_ack_ok(g1, now, now + 1000000ULL, fg - 1, 10000)); /* fence_gen changed */

    /* M24 clock-gate check (--read-barrier off fallback): passes while fresh, fails when stale or fenced. */
    CHECK(shlock_clock_gate_ok(g1, 10000));
    uint64_t saved_done = atomic_load(&g1->last_fenced_done_ns);
    atomic_store(&g1->last_fenced_done_ns, saved_done > 15000000000ULL ? saved_done - 15000000000ULL : 1ULL);
    CHECK(!shlock_clock_gate_ok(g1, 10000));
    atomic_store(&g1->last_fenced_done_ns, saved_done);
    CHECK(shlock_clock_gate_ok(g1, 10000));

    /* Append ledger records and verify positions advance. */
    uint8_t dummy[16] = {1, 2, 3, 4};
    CHECK(shlock_ledger_append(g1, SHLED_COMMIT, dummy, sizeof dummy) == 0);
    struct shlock_pos pos_after;
    shlock_get_pos(g1, &pos_after);
    CHECK(pos_after.ledger_gen >= 2 && pos_after.ledger_off > 144);

    /* CLAIM back-channel (M5): single read-back or withdrawn does NOT trigger release; advancing poll_ctr DOES. */
    struct shlock_claim_rec cr;
    memset(&cr, 0, sizeof cr);
    memcpy(cr.uuid, uuid1, 16);
    cr.granted_epoch = 7;
    cr.node_id = 2;
    cr.meta_index = 42;
    cr.poll_ctr = 1;
    cr.withdrawn = 0;
    CHECK(shlock_claim_write(vdir, &cr) == 0);
    bool should_rel = false;
    struct shlock_claim_rec got;
    CHECK(shlock_recheck(g1, &should_rel, &got) == 0);
    CHECK(!should_rel && got.granted_epoch == 7 && got.poll_ctr == 1);
    /* Withdrawn does not trigger release. */
    cr.poll_ctr = 2;
    cr.withdrawn = 1;
    CHECK(shlock_claim_write(vdir, &cr) == 0);
    CHECK(shlock_recheck(g1, &should_rel, &got) == 0 && !should_rel);
    /* Active advancing counter across two read-backs triggers release. */
    cr.poll_ctr = 3;
    cr.withdrawn = 0;
    CHECK(shlock_claim_write(vdir, &cr) == 0);
    CHECK(shlock_recheck(g1, &should_rel, &got) == 0 && !should_rel);
    cr.poll_ctr = 4;
    CHECK(shlock_claim_write(vdir, &cr) == 0);
    CHECK(shlock_recheck(g1, &should_rel, &got) == 0 && should_rel);

    /* Poisoning via shlock_abandon (D7): fd stays reserved, pwrite fails, lock released for next claimant. */
    int old_lockfd = g1->lockfd;
    shlock_abandon(g1);
    CHECK(atomic_load(&g1->fenced));
    CHECK(pwrite(old_lockfd, "x", 1, 0) < 0); /* poisoned to read-only pipe end */
    int probe_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
    CHECK(probe_fd >= 0 && probe_fd != old_lockfd); /* fd number stayed reserved! */
    close(probe_fd);
    shlock_free(g1);
    g1 = NULL;

    /* Next claimant acquires lock: G2 MUST refuse epoch 5 (<= storage epoch 5) and epoch 4! */
    CHECK(shlock_try_acquire(vdir, uuid1, &g2) == 0);
    CHECK(shlock_claim(g2, 5, 2, "127.0.0.1:9002", 0, 64, 64, 0, INT64_MIN, NULL, &hi, &div) == SHLOCK_ERR_STALE_EPOCH);
    CHECK(hi == 5);
    /* G2 MUST also refuse epoch 6 if local volumes.cache holds epoch 8! */
    CHECK(shlock_claim(g2, 6, 2, "127.0.0.1:9002", 8, 64, 64, 0, INT64_MIN, NULL, &hi, &div) == SHLOCK_ERR_STALE_EPOCH);
    CHECK(hi == 8);
    /* Rollback detection: expected ledger_off ahead of storage sets diverged_out = true;
     * also verify shlock_pos_rolled_back catches total WAL disappearance (actual->wal_seg == 0). */
    struct shlock_pos w_exp = {0}, w_act = {0};
    w_exp.wal_seg = 1;
    w_exp.wal_off = 64;
    CHECK(shlock_pos_rolled_back(&w_act, &w_exp));
    struct shlock_pos rolled_exp = pos_after;
    rolled_exp.ledger_off += 4096;
    CHECK(shlock_claim(g2, 7, 2, "127.0.0.1:9002", 5, 64, 64, 0, INT64_MIN, &rolled_exp, &hi, &div) == 0);
    CHECK(div == true);

    CHECK(shlock_release_clean(g2, 0) == 0);
    shlock_free(g2);

    /* Mountinfo NFS auto-discovery: nfs, nfs4, octal \040 spaces, longest nested prefix, ignore nfsd/ext4/tmpfs. */
    char mpath_info[PATH_MAX];
    snprintf(mpath_info, sizeof mpath_info, "%s/fake_mountinfo", g_root);
    FILE *mf = fopen(mpath_info, "w");
    CHECK(mf != NULL);
    fprintf(mf,
            "21 1 0:20 / / rw,relatime - ext4 /dev/sda1 rw\n"
            "22 21 0:21 / /proc/fs/nfsd rw - nfsd nfsd rw\n"
            "23 21 0:22 / /tmp rw - tmpfs tmpfs rw\n"
            "24 21 0:40 / /mnt/nfs rw,relatime shared:1 - nfs4 192.0.2.10:/export rw\n"
            "25 24 0:41 / /mnt/nfs/sub rw,relatime - nfs 192.0.2.11:/sub rw\n"
            "26 21 0:42 / /mnt/my\\040share rw,relatime - nfs4 192.0.2.12:/space rw\n");
    fclose(mf);
    char mpt[PATH_MAX];
    CHECK(shlock_discover_nfs_mount("/var/lib/tsdb", mpath_info, mpt, sizeof mpt) == 0);
    CHECK(shlock_discover_nfs_mount("/proc/fs/nfsd/v1", mpath_info, mpt, sizeof mpt) == 0);
    CHECK(shlock_discover_nfs_mount("/tmp/v1", mpath_info, mpt, sizeof mpt) == 0);
    CHECK(shlock_discover_nfs_mount("/mnt/nfs/vol1", mpath_info, mpt, sizeof mpt) == 1 && strcmp(mpt, "/mnt/nfs") == 0);
    CHECK(shlock_discover_nfs_mount("/mnt/nfs/sub/vol2", mpath_info, mpt, sizeof mpt) == 1 &&
          strcmp(mpt, "/mnt/nfs/sub") == 0);
    CHECK(shlock_discover_nfs_mount("/mnt/my share/vol3", mpath_info, mpt, sizeof mpt) == 1 &&
          strcmp(mpt, "/mnt/my share") == 0);
    CHECK(shlock_discover_nfs_mount("/mnt/nfs_other/vol4", mpath_info, mpt, sizeof mpt) == 0);

    printf("  shlock unit (OFD, G2, CLAIM, poison, rollback, vcache, M24 clock gate, mountinfo): ok\n");
}

/* ---- Test 2: META requires=nfs-ha + engine jr_commit ledger hook ---- */

static void test_nfsha_meta_and_engine(void)
{
    char vdir[PATH_MAX];
    snprintf(vdir, sizeof vdir, "%s/nfsha_vol", g_root);
    uint8_t vuuid[16] = {1}, cuuid[16] = {2};
    CHECK(shlock_prepare_vol_dir(vdir, 1, vuuid, cuuid) == 0);

    /* Plain standalone writer open MUST be refused because META has requires=nfs-ha. */
    eng *e_refused = NULL;
    tsdb_options o = {0};
    CHECK(eng_open(vdir, &o, &e_refused) == TSDB_ERR_INVALID && e_refused == NULL);

    /* Acquire OFD lock, claim epoch 1, open with meta_nfsha_open_allow, attach grant, write rows & verify ledger! */
    struct shlock_grant *g = NULL;
    CHECK(shlock_try_acquire(vdir, vuuid, &g) == 0);
    CHECK(shlock_claim(g, 1, 1, "127.0.0.1:9001", 0, 64, 64, 0, INT64_MIN, NULL, NULL, NULL) == 0);

    struct shlock_pos p0;
    shlock_get_pos(g, &p0);

    meta_nfsha_open_allow(true);
    meta_nfsha_open_grant(g);
    eng *e = NULL;
    int rc = eng_open(vdir, &o, &e);
    meta_nfsha_open_allow(false);
    CHECK(rc == 0 && e != NULL);

    uint32_t sid = 0, fast_sid = 0;
    CHECK(eng_series(e, "sensor.temp", TSDB_FLOAT64, &sid) == 0);
    CHECK(eng_series(e, "sensor.fast", TSDB_FLOAT64, &fast_sid) == 0);
    uint32_t sids[4] = {sid, sid, sid, sid};
    int64_t ts[4] = {1000, 2000, 3000, 4000};
    double vals[4] = {21.5, 22.0, 22.5, 23.0};
    CHECK(eng_insert(e, TSDB_FLOAT64, sids, ts, vals, 4) == 0);
    /* Slow-rate series (60 s cadence, >= 64 rows) gets a longer partition class so CLASSES is created & OFD-locked. */
    uint32_t ssids[128];
    int64_t sts[128];
    double svals[128];
    for (int i = 0; i < 128; i++) {
        ssids[i] = fast_sid;
        sts[i] = 1000000LL + (int64_t)i * 60000LL;
        svals[i] = (double)i * 0.1;
    }
    CHECK(eng_insert(e, TSDB_FLOAT64, ssids, sts, svals, 128) == 0);
    CHECK(eng_flush(e) == 0);
    CHECK(eng_set_retention(e, sid, 86400000LL) == 0);

    /* MUST-FIX 1 (F1) regression: RETENTION and CLASSES MUST hold real OFD write locks on their
     * lazily opened engine fds — external F_OFD_SETLK contention on separate fds MUST return TSDB_ERR_LOCKED! */
    {
        char rpath[PATH_MAX + 32], cpath[PATH_MAX + 32];
        snprintf(rpath, sizeof rpath, "%s/RETENTION", vdir);
        snprintf(cpath, sizeof cpath, "%s/CLASSES", vdir);
        int rfd = open(rpath, O_RDWR | O_CLOEXEC);
        CHECK(rfd >= 0);
        CHECK(shlock_ofd_lock_fd(rfd) == TSDB_ERR_LOCKED);
        close(rfd);
        int cfd = open(cpath, O_RDWR | O_CLOEXEC);
        CHECK(cfd >= 0);
        CHECK(shlock_ofd_lock_fd(cfd) == TSDB_ERR_LOCKED);
        close(cfd);
    }

    /* jr_commit(JR_FLUSHED) must have appended a ledger record into LOCK! */
    struct shlock_pos p1;
    shlock_get_pos(g, &p1);
    CHECK(p1.ledger_gen > p0.ledger_gen || p1.ledger_off > p0.ledger_off);

    eng_close(e);
    CHECK(shlock_release_clean(g, 0) == 0);
    shlock_free(g);

    /* F5/D7 abort-rule regression test: eng_shlock_abandon() must fail-stop engine (hands_off=true) AND poison
     * the engine's actual open fds so eng_close() does NOT flush dirty memtable rows or touch MANIFEST. */
    char vdir2[PATH_MAX];
    snprintf(vdir2, sizeof vdir2, "%s/nfsha_abort", g_root);
    uint8_t vuuid2[16] = {9};
    CHECK(shlock_prepare_vol_dir(vdir2, 2, vuuid2, cuuid) == 0);
    struct shlock_grant *ga = NULL;
    CHECK(shlock_try_acquire(vdir2, vuuid2, &ga) == 0);
    CHECK(shlock_claim(ga, 1, 1, "127.0.0.1:9001", 0, 64, 64, 0, INT64_MIN, NULL, NULL, NULL) == 0);
    meta_nfsha_open_allow(true);
    eng *ea = NULL;
    rc = eng_open(vdir2, &o, &ea);
    meta_nfsha_open_allow(false);
    CHECK(rc == 0 && ea != NULL);
    CHECK(eng_shlock_attach(ea, ga) == 0);
    uint32_t sid2 = 0;
    CHECK(eng_series(ea, "sensor.abort", TSDB_FLOAT64, &sid2) == 0);
    /* Write directly into memtable without syncing/flushing to disk (simulating in-memory dirty state). */
    int64_t ts2 = 5000;
    double val2 = 99.0;
    CHECK(eng_insert(ea, TSDB_FLOAT64, &sid2, &ts2, &val2, 1) == 0);
    int eng_series_fd = ea->series.fd;
    int eng_wal_fd = ea->wal_fd;
    char man_path[PATH_MAX + 32];
    snprintf(man_path, sizeof man_path, "%s/MANIFEST", vdir2);
    struct stat mst_before = {0}, mst_after = {0};
    int had_man = stat(man_path, &mst_before);
    eng_shlock_abandon(ea, ga);
    CHECK(eng_hands_off(ea));
    if (eng_series_fd >= 0)
        CHECK(pwrite(eng_series_fd, "x", 1, 0) < 0);
    if (eng_wal_fd >= 0)
        CHECK(pwrite(eng_wal_fd, "x", 1, 0) < 0);
    /* eng_close must NOT rewrite MANIFEST or flush a new part after abandon. */
    eng_close(ea);
    shlock_free(ga);
    CHECK(stat(man_path, &mst_after) == had_man);
    if (had_man == 0)
        CHECK(mst_after.st_ino == mst_before.st_ino && mst_after.st_size == mst_before.st_size);
    /* Verify zero .part files were flushed to disk by the abandoned eng_close(). */
    {
        DIR *dp = opendir(vdir2);
        CHECK(dp != NULL);
        int parts_on_disk = 0;
        struct dirent *de;
        while ((de = readdir(dp)) != NULL) {
            size_t nl = strlen(de->d_name);
            if (nl > 5 && strcmp(de->d_name + nl - 5, ".part") == 0)
                parts_on_disk++;
        }
        closedir(dp);
        CHECK(parts_on_disk == 0);
    }
    /* Reopen at epoch 2: WAL replay recovers cleanly! */
    struct shlock_grant *gb = NULL;
    CHECK(shlock_try_acquire(vdir2, vuuid2, &gb) == 0);
    CHECK(shlock_claim(gb, 2, 1, "127.0.0.1:9001", 0, 64, 64, 0, INT64_MIN, NULL, NULL, NULL) == 0);
    meta_nfsha_open_allow(true);
    eng *eb = NULL;
    rc = eng_open(vdir2, &o, &eb);
    meta_nfsha_open_allow(false);
    CHECK(rc == 0 && eb != NULL);
    eng_close(eb);
    CHECK(shlock_release_clean(gb, 0) == 0);
    shlock_free(gb);

    printf("  META requires=nfs-ha, jr_commit ledger hook & F5/D7 abort-rule: ok\n");
}

/* ---- Test 3: N1 storage domain metrics on live tsdbd ---- */

static void test_n1_domain_metrics(void)
{
    char dbdir[PATH_MAX], domdir[PATH_MAX], v1dir[PATH_MAX], pf[2048];
    snprintf(dbdir, sizeof dbdir, "%s/n1_db", g_root);
    snprintf(domdir, sizeof domdir, "%s/n1_dom", g_root);
    snprintf(v1dir, sizeof v1dir, "%s/n1_dom/vol1", g_root);
    snprintf(pf, sizeof pf, "%s/n1.port", g_root);
    mk_dir(dbdir);
    mk_dir(domdir);
    mk_dir(v1dir);

    /* Initialize DB and add volume under domdir. */
    tsdb *db = NULL;
    tsdb_options o = {0};
    CHECK(tsdb_open(dbdir, &o, &db) == 0);
    uint32_t vidx = 0;
    CHECK(tsdb_volume_add(db, v1dir, &vidx) == 0 && vidx == 1);
    tsdb_close(db);

    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        int dn = open("/dev/null", O_WRONLY);
        if (dn >= 0) {
            dup2(dn, STDOUT_FILENO);
            dup2(dn, STDERR_FILENO);
            close(dn);
        }
        execl(g_tsdbd, g_tsdbd, "--dir", dbdir, "--listen", "127.0.0.1", "--port", "0", "--port-file", pf,
              "--metrics-bind", "127.0.0.1", "--metrics-port", "auto", "--io", "epoll", "--no-auth",
              "--health-domain", domdir, (char *)NULL);
        _exit(127);
    }
    g_pids[g_npids++] = pid;

    int port = 0, mport = 0;
    CHECK(read_port_file_all(pf, 5000, &port, &mport, NULL) == 0 && port > 0 && mport > 0);
    sleep_ms(300);

    char *body = calloc(1, 256 * 1024);
    CHECK(body != NULL);
    int n = http_get(mport, "/metrics", body, 256 * 1024);
    CHECK(n > 0);
    CHECK(strstr(body, "tsdb_storage_domain_state{domain=\"") != NULL);
    CHECK(strstr(body, "tsdb_storage_domain_full{domain=\"") != NULL);
    CHECK(strstr(body, "tsdb_storage_domain_probes_total{domain=\"") != NULL);
    CHECK(strstr(body, "tsdb_storage_domain_outages_total{domain=\"") != NULL);
    CHECK(strstr(body, "tsdb_storage_domain_probe_latency_seconds{domain=\"") != NULL);
    CHECK(strstr(body, "tsdb_storage_domain_stuck_seconds{domain=\"") != NULL);
    free(body);

    kill(pid, SIGTERM);
    int st = 0;
    CHECK(waitpid(pid, &st, 0) == pid);
    g_pids[--g_npids] = 0;
    printf("  N1 storage domain Prometheus metrics: ok\n");
}

/* ---- Test 4: End-to-end 3-node --mode shared cluster ---- */

struct cl_node {
    pid_t pid;
    int cport, pport;
    char dir[PATH_MAX], state[PATH_MAX], pf[PATH_MAX], ppf[PATH_MAX], log[PATH_MAX];
};

static void start_shared_node(struct cl_node *nd, int idx, const char *secret, const char *domdir)
{
    snprintf(nd->dir, sizeof nd->dir, "%s/sh_n%d_dir", g_root, idx);
    snprintf(nd->state, sizeof nd->state, "%s/sh_n%d_state", g_root, idx);
    snprintf(nd->pf, sizeof nd->pf, "%s/sh_n%d.port", g_root, idx);
    snprintf(nd->ppf, sizeof nd->ppf, "%s/sh_n%d.port.peer", g_root, idx);
    snprintf(nd->log, sizeof nd->log, "%s/sh_n%d.log", g_root, idx);
    mk_dir(nd->dir);
    mk_dir(nd->state);
    unlink(nd->pf);
    unlink(nd->ppf);

    char dspec[PATH_MAX + 8];
    snprintf(dspec, sizeof dspec, "%s:ssd", nd->dir);
    const char *dinit[] = {g_cli, "disk", "init", dspec, NULL};
    CHECK(run_cli(dinit, NULL, 0) == 0);

    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        int lfd = open(nd->log, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (lfd >= 0) {
            dup2(lfd, STDOUT_FILENO);
            dup2(lfd, STDERR_FILENO);
            close(lfd);
        }
        execl(g_tsdbd, g_tsdbd, "--dir", nd->dir, "--state-dir", nd->state, "--listen", "127.0.0.1", "--port", "0",
              "--port-file", nd->pf, "--cluster", "--role", "compute,coordinator", "--allow-shared-device",
              "--cluster-secret-file", secret, "--peer-listen", "127.0.0.1", "--peer-port", "0", "--advertise",
              "127.0.0.1", "--io", "epoll", "--no-auth", "--health-domain", domdir, (char *)NULL);
        _exit(127);
    }
    nd->pid = pid;
    g_pids[g_npids++] = pid;
    CHECK(read_port_file_all(nd->pf, 10000, &nd->cport, NULL, &nd->pport) == 0 && nd->cport > 0 && nd->pport > 0);
}

static void restart_shared_node(struct cl_node *nd, const char *secret, const char *domdir)
{
    unlink(nd->pf);
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        int lfd = open(nd->log, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (lfd >= 0) {
            dup2(lfd, STDOUT_FILENO);
            dup2(lfd, STDERR_FILENO);
            close(lfd);
        }
        char pport_s[32], padv[64];
        snprintf(pport_s, sizeof pport_s, "%d", nd->pport);
        snprintf(padv, sizeof padv, "127.0.0.1:%d", nd->pport);
        execl(g_tsdbd, g_tsdbd, "--dir", nd->dir, "--state-dir", nd->state, "--listen", "127.0.0.1", "--port", "0",
              "--port-file", nd->pf, "--cluster", "--role", "compute,coordinator", "--allow-shared-device",
              "--cluster-secret-file", secret, "--peer-listen", "127.0.0.1", "--peer-port", pport_s, "--advertise",
              "127.0.0.1", "--io", "epoll", "--no-auth", "--health-domain", domdir, (char *)NULL);
        _exit(127);
    }
    nd->pid = pid;
    g_pids[g_npids++] = pid;
    CHECK(read_port_file_all(nd->pf, 10000, &nd->cport, NULL, &nd->pport) == 0 && nd->cport > 0 && nd->pport > 0);
}

struct qcnt {
    int n;
    double last;
};

static int qcnt_cb(void *ctx, const int64_t *ts, const float *val, size_t n)
{
    (void)ts;
    struct qcnt *q = ctx;
    if (n > 0) {
        q->n += (int)n;
        q->last = (double)val[n - 1];
    }
    return 0;
}

static int query_count_on(int port, tsdb_sid sid, double *last_val)
{
    tsdbc *cl = NULL;
    if (tsdbc_connect("127.0.0.1", port, &cl) != 0)
        return -1;
    tsdbc_set_retry(cl, 0);
    struct qcnt q = {0, 0.0};
    int rc = tsdbc_query_raw(cl, sid, 0, 1000000, qcnt_cb, &q);
    tsdbc_close(cl);
    if (rc != 0)
        return rc < 0 ? rc : -1;
    if (q.n > 0 && last_val)
        *last_val = q.last;
    return q.n;
}

static void test_shared_cluster_e2e(void)
{
    char secret[PATH_MAX], domdir[PATH_MAX], svol[PATH_MAX], svol1[PATH_MAX], badvol[PATH_MAX];
    snprintf(secret, sizeof secret, "%s/sh.secret", g_root);
    snprintf(domdir, sizeof domdir, "%s/sh_nfs", g_root);
    snprintf(svol, sizeof svol, "%s/sh_nfs/s0", g_root);
    snprintf(svol1, sizeof svol1, "%s/sh_nfs/s1", g_root);
    snprintf(badvol, sizeof badvol, "%s/sh_nfs/bad_noexp", g_root);
    mk_dir(domdir);
    mk_dir(svol);
    mk_dir(svol1);
    mk_dir(badvol);

    char out[4096];
    const char *sec_cmd[] = {g_cli, "cluster", "secret", secret, NULL};
    CHECK(run_cli(sec_cmd, out, sizeof out) == 0);

    struct cl_node nodes[3];
    memset(nodes, 0, sizeof nodes);
    for (int i = 0; i < 3; i++)
        start_shared_node(&nodes[i], i + 1, secret, domdir);

    char p0[64], p1[64], p2[64];
    snprintf(p0, sizeof p0, "127.0.0.1:%d", nodes[0].pport);
    snprintf(p1, sizeof p1, "127.0.0.1:%d", nodes[1].pport);
    snprintf(p2, sizeof p2, "127.0.0.1:%d", nodes[2].pport);

    /* Init cluster in --mode shared with fast lease-s=2 for test speed. */
    const char *init_cmd[] = {g_cli, "cluster", "init", p0, "--mode", "shared", "--lease-s", "2",
                              "--node-timeout-ms", "1500", "--secret-file", secret, NULL};
    int rc = run_cli(init_cmd, out, sizeof out);
    if (rc != 0)
        fprintf(stderr, "init failed: %s\n", out);
    CHECK(rc == 0);

    const char *add1[] = {g_cli, "cluster", "node", "add", p0, p1, "--secret-file", secret, NULL};
    const char *add2[] = {g_cli, "cluster", "node", "add", p0, p2, "--secret-file", secret, NULL};
    CHECK(run_cli(add1, out, sizeof out) == 0);
    CHECK(run_cli(add2, out, sizeof out) == 0);
    /* Wait until both node 2 and node 3 are promoted to Raft voters so killing node 2 keeps quorum (2/3). */
    bool voters_ready = false;
    for (int tries = 0; tries < 100 && !voters_ready; tries++) {
        FILE *lf = fopen(nodes[0].log, "r");
        if (lf) {
            char lbuf[16384];
            size_t n = fread(lbuf, 1, sizeof lbuf - 1, lf);
            fclose(lf);
            lbuf[n] = '\0';
            if (strstr(lbuf, "promotes node 2 to a voter") && strstr(lbuf, "promotes node 3 to a voter"))
                voters_ready = true;
        }
        if (!voters_ready)
            sleep_ms(100);
    }
    CHECK(voters_ready);

    /* Pre-validation regression (MUST-FIX 6): volume add --shared without --export MUST fail WITHOUT mutating disk! */
    const char *bad_vadd[] = {g_cli, "cluster", "volume", "add", p0, "badv", "--shared", badvol, "--group", "nfs1",
                              "--secret-file", secret, NULL};
    CHECK(run_cli(bad_vadd, out, sizeof out) != 0);
    char bad_meta[PATH_MAX + 32];
    snprintf(bad_meta, sizeof bad_meta, "%s/META", badvol);
    CHECK(access(bad_meta, F_OK) != 0);

    /* Add two shared volumes s0 (vol 1) and s1 (vol 2) in the SAME domain group nfs1 across all 3 candidates. */
    const char *vadd[] = {g_cli, "cluster", "volume", "add", p0, "s0", "--shared", svol, "--export",
                          "nfs1:/export/s0", "--group", "nfs1", "--candidates", "3", "--secret-file", secret, NULL};
    rc = run_cli(vadd, out, sizeof out);
    if (rc != 0)
        fprintf(stderr, "volume add --shared s0 failed: %s\n", out);
    CHECK(rc == 0);

    const char *vadd1[] = {g_cli, "cluster", "volume", "add", p0, "s1", "--shared", svol1, "--export",
                           "nfs1:/export/s1", "--group", "nfs1", "--candidates", "3", "--secret-file", secret, NULL};
    rc = run_cli(vadd1, out, sizeof out);
    if (rc != 0)
        fprintf(stderr, "volume add --shared s1 failed: %s\n", out);
    CHECK(rc == 0);

    /* Wait for node 1 to acquire OFD lock and open s0 & s1, then create series & insert rows! */
    tsdb_sid sid = 0, sid_s1 = 0;
    bool created = false;
    for (int tries = 0; tries < 60 && !created; tries++) {
        tsdbc *cl = NULL;
        if (tsdbc_connect("127.0.0.1", nodes[0].cport, &cl) == 0) {
            tsdbc_set_retry(cl, 0);
            if (tsdbc_series_at(cl, "plant.p1", "s0", &sid) == 0 &&
                tsdbc_series_at(cl, "plant.p2", "s1", &sid_s1) == 0) {
                tsdb_sid sids[3] = {sid, sid, sid};
                int64_t ts[3] = {1000, 2000, 3000};
                float vals[3] = {10.0f, 20.0f, 30.0f};
                int64_t ts1 = 1500;
                float val1 = 77.0f;
                if (tsdbc_insert(cl, sids, ts, vals, 3) == 0 && tsdbc_insert(cl, &sid_s1, &ts1, &val1, 1) == 0)
                    created = true;
            }
            tsdbc_close(cl);
        }
        if (!created)
            sleep_ms(100);
    }
    CHECK(created && sid != 0 && sid_s1 != 0);

    double lv = 0;
    CHECK(query_count_on(nodes[0].cport, sid, &lv) == 3 && lv == 30.0);
    CHECK(query_count_on(nodes[0].cport, sid_s1, &lv) == 1 && lv == 77.0);

    /* Verify QUERY_LATEST and QUERY_MULTI succeed through the shared-mode read barrier (MUST-FIX 3). */
    {
        tsdbc *cl = NULL;
        CHECK(tsdbc_connect("127.0.0.1", nodes[0].cport, &cl) == 0);
        tsdb_latest_result lr;
        memset(&lr, 0, sizeof lr);
        CHECK(tsdbc_latest(cl, &sid, 1, NULL, &lr) == 0 && lr.status == 0 && lr.ts == 3000 && lr.v.f32 == 30.0f);
        tsdb_multi_query mq;
        memset(&mq, 0, sizeof mq);
        mq.kind = TSDB_MULTI_VALUES;
        mq.start = 0;
        mq.end = 1000000;
        tsdb_series_result *mres = NULL;
        CHECK(tsdbc_query_multi_collect(cl, &mq, &sid, 1, NULL, &mres) == 0 && mres && mres[0].status == 0 &&
              mres[0].n == 3);
        tsdbc_series_results_free(mres, 1);
        tsdbc_close(cl);
    }

    /* Planned handoff: move volume 1 (s0) using --to syntax and volume 2 (s1) to node 2 (non-Raft-leader owner). */
    const char *mv12[] = {g_cli, "cluster", "volume", "move", p0, "1", "--to", "2", "--secret-file", secret, NULL};
    rc = run_cli(mv12, out, sizeof out);
    if (rc != 0)
        fprintf(stderr, "volume move 1 --to 2 failed: %s\n", out);
    CHECK(rc == 0);
    const char *mv22[] = {g_cli, "cluster", "volume", "move", p0, "2", "2", "--secret-file", secret, NULL};
    CHECK(run_cli(mv22, out, sizeof out) == 0);

    /* Wait for node 2 to claim OFD lock on both s0 and s1, read rows, and accept a new row on s0. */
    bool moved = false;
    for (int tries = 0; tries < 60 && !moved; tries++) {
        if (query_count_on(nodes[1].cport, sid, &lv) == 3 && lv == 30.0 &&
            query_count_on(nodes[1].cport, sid_s1, &lv) == 1 && lv == 77.0) {
            tsdbc *cl = NULL;
            if (tsdbc_connect("127.0.0.1", nodes[1].cport, &cl) == 0) {
                int64_t ts = 4000;
                float v = 40.0f;
                if (tsdbc_insert(cl, &sid, &ts, &v, 1) == 0)
                    moved = true;
                tsdbc_close(cl);
            }
        }
        if (!moved)
            sleep_ms(100);
    }
    CHECK(moved);
    CHECK(query_count_on(nodes[1].cport, sid, &lv) == 4 && lv == 40.0);

    /* Domain maintenance mode: on -> refuses reads/writes; off -> resumes. */
    const char *maint_on[] = {g_cli, "cluster", "domain", "maint", p0, "nfs1", "on", "--secret-file", secret, NULL};
    const char *maint_off[] = {g_cli, "cluster", "domain", "maint", p0, "nfs1", "off", "--secret-file", secret, NULL};
    CHECK(run_cli(maint_on, out, sizeof out) == 0);
    bool saw_maint = false;
    for (int tries = 0; tries < 30 && !saw_maint; tries++) {
        if (query_count_on(nodes[1].cport, sid, NULL) == TSDB_ERR_UNAVAILABLE)
            saw_maint = true;
        else
            sleep_ms(100);
    }
    CHECK(saw_maint);
    CHECK(run_cli(maint_off, out, sizeof out) == 0);
    bool resumed = false;
    for (int tries = 0; tries < 30 && !resumed; tries++) {
        if (query_count_on(nodes[1].cport, sid, &lv) == 4)
            resumed = true;
        else
            sleep_ms(100);
    }
    CHECK(resumed);

    /* Domain rolled-back + per-volume ack-divergence (MUST-FIX 7):
     * Both s0 (vol 1) and s1 (vol 2) live in nfs1 and are owned by node 2 (non-Raft-leader).
     * Acking vol 1 MUST clear ONLY vol 1 on node 2 while vol 2 STAYS UNAVAILABLE until acked! */
    const char *rb[] = {g_cli, "cluster", "domain", "rolled-back", p0, "nfs1", "--secret-file", secret, NULL};
    const char *ack1[] = {g_cli, "cluster", "volume", "ack-divergence", p0, "1", "--secret-file", secret, NULL};
    const char *ack2[] = {g_cli, "cluster", "volume", "ack-divergence", p0, "2", "--secret-file", secret, NULL};
    CHECK(run_cli(rb, out, sizeof out) == 0);
    bool saw_div = false;
    for (int tries = 0; tries < 30 && !saw_div; tries++) {
        if (query_count_on(nodes[1].cport, sid, NULL) == TSDB_ERR_UNAVAILABLE &&
            query_count_on(nodes[1].cport, sid_s1, NULL) == TSDB_ERR_UNAVAILABLE)
            saw_div = true;
        else
            sleep_ms(100);
    }
    CHECK(saw_div);
    CHECK(run_cli(ack1, out, sizeof out) == 0);
    int ack1_reset = (strstr(out, "domain nfs1 reset to normal") != NULL);
    bool acked1_ok = false;
    for (int tries = 0; tries < 40 && !acked1_ok; tries++) {
        if (query_count_on(nodes[1].cport, sid, &lv) == 4 && lv == 40.0)
            acked1_ok = true;
        else
            sleep_ms(100);
    }
    CHECK(acked1_ok);
    /* Volume 2 MUST remain unavailable (per-volume isolation)! */
    CHECK(query_count_on(nodes[1].cport, sid_s1, NULL) == TSDB_ERR_UNAVAILABLE);
    CHECK(run_cli(ack2, out, sizeof out) == 0);
    int ack2_reset = (strstr(out, "domain nfs1 reset to normal") != NULL);
    /* Domain nfs1 MUST have been reset back to normal by ack2 (or ack1 if vol 2 had not yet heartbeated fault). */
    CHECK(ack1_reset || ack2_reset);
    bool acked2_ok = false;
    for (int tries = 0; tries < 40 && !acked2_ok; tries++) {
        if (query_count_on(nodes[1].cport, sid_s1, &lv) == 1 && lv == 77.0)
            acked2_ok = true;
        else
            sleep_ms(100);
    }
    CHECK(acked2_ok);

    /* Standalone DB adoption regression (MUST-FIX 6): real space-delimited VOLUMES + META volume=N. */
    char sadb[PATH_MAX], savol[PATH_MAX];
    snprintf(sadb, sizeof sadb, "%s/standalone_db", g_root);
    snprintf(savol, sizeof savol, "%s/sh_nfs/adopted_v5", g_root);
    mk_dir(sadb);
    mk_dir(savol);
    tsdb_sid adopted_sid = 0;
    {
        tsdb *db = NULL;
        tsdb_options o = {0};
        CHECK(tsdb_open(sadb, &o, &db) == 0);
        uint32_t vidx = 0;
        CHECK(tsdb_volume_add(db, savol, &vidx) == 0 && vidx == 1);
        /* Add a second volume so we get volume=2, or adopt volume 1 into cluster as explicit number 3?
         * Note: standalone vol 1 has META volume=1 which collides with cluster vol 1; create 2 dummy vols so savol is vol 3! */
        tsdb_close(db);
    }
    /* Recreate standalone DB where savol is volume 3 (distinct from cluster volumes 1 and 2). */
    rm_rf(sadb);
    rm_rf(savol);
    mk_dir(sadb);
    mk_dir(savol);
    char dummy1[PATH_MAX], dummy2[PATH_MAX];
    snprintf(dummy1, sizeof dummy1, "%s/sa_d1", g_root);
    snprintf(dummy2, sizeof dummy2, "%s/sa_d2", g_root);
    mk_dir(dummy1);
    mk_dir(dummy2);
    {
        tsdb *db = NULL;
        tsdb_options o = {0};
        CHECK(tsdb_open(sadb, &o, &db) == 0);
        uint32_t v1 = 0, v2 = 0, v3 = 0;
        CHECK(tsdb_volume_add(db, dummy1, &v1) == 0 && v1 == 1);
        CHECK(tsdb_volume_add(db, dummy2, &v2) == 0 && v2 == 2);
        CHECK(tsdb_volume_add(db, savol, &v3) == 0 && v3 == 3);
        CHECK(tsdb_series_at(db, "adopted.metric", savol, &adopted_sid) == 0);
        int64_t ats[2] = {10000, 20000};
        float avals[2] = {123.5f, 456.5f};
        tsdb_sid asids[2] = {adopted_sid, adopted_sid};
        CHECK(tsdb_insert(db, asids, ats, avals, 2) == 0);
        CHECK(tsdb_flush(db) == 0);
        tsdb_close(db);
        /* Remove dummy1 & dummy2 from sadb/VOLUMES so adopt only adopts savol (volume 3). */
        char vfile[PATH_MAX + 32];
        snprintf(vfile, sizeof vfile, "%s/VOLUMES", sadb);
        FILE *vf = fopen(vfile, "w");
        CHECK(vf != NULL);
        fprintf(vf, "%08x %s\n", 3u, savol);
        fclose(vf);
    }
    const char *adopt_cmd[] = {g_cli, "cluster", "adopt", p0, sadb, "--group", "nfs1", "--export", "nfs1:/export/v3",
                               "--candidates", "3", "--secret-file", secret, NULL};
    rc = run_cli(adopt_cmd, out, sizeof out);
    if (rc != 0)
        fprintf(stderr, "cluster adopt failed: %s\n", out);
    CHECK(rc == 0);
    /* Wait for adopted volume 3 to open on node 1 and serve the pre-existing rows! */
    bool adopted_ok = false;
    for (int tries = 0; tries < 60 && !adopted_ok; tries++) {
        for (int idx = 0; idx < 3; idx++) {
            if (query_count_on(nodes[idx].cport, adopted_sid, &lv) == 2 && lv == 456.5) {
                adopted_ok = true;
                break;
            }
        }
        if (!adopted_ok)
            sleep_ms(100);
    }
    CHECK(adopted_ok);

    /* Volume relocate export string, and verify malformed `volume move --to 2 --cancel` is rejected (SHOULD-FIX 5). */
    const char *bad_mv[] = {g_cli, "cluster", "volume", "move", p0, "1", "--to", "2", "--cancel", "--secret-file",
                            secret, NULL};
    CHECK(run_cli(bad_mv, out, sizeof out) != 0);
    const char *reloc[] = {g_cli, "cluster", "volume", "relocate", p0, "1", "nfs2:/export/s0", "--secret-file", secret,
                           NULL};
    CHECK(run_cli(reloc, out, sizeof out) == 0);

    /* Kill owner (node 2) with SIGKILL -> automatic lease failover to node 1 or node 3! */
    kill(nodes[1].pid, SIGKILL);
    waitpid(nodes[1].pid, NULL, 0);
    nodes[1].pid = 0;

    int surv_idx = -1;
    for (int tries = 0; tries < 80 && surv_idx < 0; tries++) {
        for (int idx = 0; idx < 3; idx += 2) {
            if (query_count_on(nodes[idx].cport, sid, &lv) == 4 && lv == 40.0) {
                surv_idx = idx;
                break;
            }
        }
        if (surv_idx < 0)
            sleep_ms(150);
    }
    CHECK(surv_idx >= 0);

    /* MUST-FIX 3 + MUST-FIX 5 + SHOULD-FIX 1 regression:
     * Stop the other surviving Raft voter so ONLY surv_idx (1/3 voters = NO Raft quorum, NO Raft lease) runs.
     * 1) Wait past the Raft read lease and verify QUERY_LATEST and QUERY_MULTI still succeed (no lguard!).
     * 2) Restart surv_idx cleanly while Raft quorum stays DOWN -> verify M18 reserved-epoch (E+1) self-claim
     *    opens s0 from persisted meta/copy, serves reads + read-only SERIES lookup + existing-series writes,
     *    while blocking new SERIES creation and SET_RETENTION with TSDB_ERR_UNAVAILABLE! */
    int other_idx = surv_idx == 0 ? 2 : 0;
    kill(nodes[other_idx].pid, SIGTERM);
    waitpid(nodes[other_idx].pid, NULL, 0);
    nodes[other_idx].pid = 0;
    sleep_ms(2600); /* past default 2000 ms Raft metadata read lease */

    {
        tsdbc *cl = NULL;
        CHECK(tsdbc_connect("127.0.0.1", nodes[surv_idx].cport, &cl) == 0);
        tsdbc_set_retry(cl, 0);
        tsdb_latest_result lr;
        memset(&lr, 0, sizeof lr);
        CHECK(tsdbc_latest(cl, &sid, 1, NULL, &lr) == 0 && lr.status == 0 && lr.ts == 4000 && lr.v.f32 == 40.0f);
        tsdb_multi_query mq;
        memset(&mq, 0, sizeof mq);
        mq.kind = TSDB_MULTI_VALUES;
        mq.start = 0;
        mq.end = 1000000;
        tsdb_series_result *mres = NULL;
        CHECK(tsdbc_query_multi_collect(cl, &mq, &sid, 1, NULL, &mres) == 0 && mres && mres[0].status == 0 &&
              mres[0].n == 4);
        tsdbc_series_results_free(mres, 1);
        tsdbc_close(cl);
    }

    /* Restart surv_idx while 2/3 Raft voters remain dead -> M18 quorumless self-claim at E+1! */
    kill(nodes[surv_idx].pid, SIGTERM);
    waitpid(nodes[surv_idx].pid, NULL, 0);
    nodes[surv_idx].pid = 0;
    restart_shared_node(&nodes[surv_idx], secret, domdir);

    bool self_claimed_ok = false;
    for (int tries = 0; tries < 60 && !self_claimed_ok; tries++) {
        if (query_count_on(nodes[surv_idx].cport, sid, &lv) == 4 && lv == 40.0)
            self_claimed_ok = true;
        else
            sleep_ms(100);
    }
    CHECK(self_claimed_ok);
    {
        tsdbc *cl = NULL;
        CHECK(tsdbc_connect("127.0.0.1", nodes[surv_idx].cport, &cl) == 0);
        tsdbc_set_retry(cl, 0);
        /* Read-only SERIES lookup (create=0) MUST succeed during M18 self-claim (SHOULD-FIX 1). */
        tsdb_sid found_sid = 0;
        CHECK(tsdbc_series(cl, "plant.p1", 0, &found_sid) == 0 && found_sid == sid);
        /* Existing-series insert MUST succeed during M18 self-claim. */
        int64_t ts5 = 5000;
        float v5 = 50.0f;
        CHECK(tsdbc_insert(cl, &sid, &ts5, &v5, 1) == 0);
        /* New series creation AND SET_RETENTION MUST be refused with TSDB_ERR_UNAVAILABLE during M18 self-claim. */
        tsdb_sid new_sid = 0;
        CHECK(tsdbc_series_at(cl, "plant.blocked_m18", "s0", &new_sid) == TSDB_ERR_UNAVAILABLE);
        CHECK(tsdbc_set_retention(cl, sid, 86400000LL) == TSDB_ERR_UNAVAILABLE);
        tsdbc_close(cl);
    }
    CHECK(query_count_on(nodes[surv_idx].cport, sid, &lv) == 5 && lv == 50.0);

    printf("  3-node --mode shared cluster (pre-val, R/W, latest/multi w/o lease, move --to, maint, per-vol ack, adopt, relocate, SIGKILL failover, M18 quorumless self-claim): ok\n");
}

int main(int argc, char **argv)
{
    const char *base = argc > 1 ? argv[1] : "/tmp";
    snprintf(g_root, sizeof g_root, "%s/test_shlock.%d", base, (int)getpid());
    mk_dir(g_root);
    atexit(cleanup_pids);

    const char *e_tsdbd = getenv("TSDBD");
    const char *e_cli = getenv("TSDB_CLI");
    snprintf(g_tsdbd, sizeof g_tsdbd, "%s", (e_tsdbd && e_tsdbd[0]) ? e_tsdbd : "./build/tsdbd");
    snprintf(g_cli, sizeof g_cli, "%s", (e_cli && e_cli[0]) ? e_cli : "./build/tsdb");

    test_shlock_unit();
    test_nfsha_meta_and_engine();
    test_n1_domain_metrics();
    test_shared_cluster_e2e();

    cleanup_pids();
    rm_rf(g_root);
    printf("test_shlock: OK\n");
    return 0;
}

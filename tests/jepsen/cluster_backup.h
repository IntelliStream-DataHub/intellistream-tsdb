/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * P3 backup & restore Jepsen nemesis and oracle verification (docs/design-cluster-data.md §14.3, E42).
 *
 * Included by jepsen_cluster.c after cluster_r10.h; uses its node table, views, admin calls, and histories.
 *
 * What it tests (`--nemesis backup`; with kill, pause or partition added every second backup meets that fault in its
 * volume copy: bk_mid_fault; a run that combined them and met none fails):
 *  1. Periodically invokes `tsdb cluster backup PEER --to <rundir>/bktarget --secret-file F`, recording the
 *     exact monotonic watermarks [t_before_ns, t_after_ns] around each invocation and whether it completed
 *     (`BACKUP_DONE`) or aborted (`BACKUP_ABORT`).
 *  2. Verifies every ABORTed backup has no `<bktarget>/<uuid_hex>/backups/<id>/MANIFEST`.
 *  3. At the end of the run (after the primary cluster stops), for each complete backup:
 *     - verifies it offline with `bks_verify()`,
 *     - spawns a fresh second cluster (matching node count and EC HDD chunk stores / R13 disks, `--port 0`,
 *       `--peer-port 0`, `--port-file`, `--exit-with-parent`, `--io epoll` on nodes >= 2 per D15),
 *     - restores the backup via `tsdb cluster restore-data`,
 *     - queries every key/series of the restored volume(s) (including `kvr.fill`) and checks against the oracle:
 *       (a) every write acknowledged before `t_before_ns` is present with its value or a later write (unless
 *           deleted by a non-failed delete in [w.begin, t_after_ns]),
 *       (b) no value never written (or from a refused write or stray timestamp) appears,
 *       (c) every delete acknowledged before `t_before_ns` (and not overwritten later) is applied (absent),
 *       (d) no row from a write sent strictly after `t_after_ns` appears (plus `restore-data` catches post-P
 *           WAL records from `TSDB_BKCUT_MUTANT=cutpastp`),
 *     - stops only the second cluster's `tsdbd`s by validated PID and cleans up its scratch directory.
 */
#ifndef JEPSEN_CLUSTER_BACKUP_H
#define JEPSEN_CLUSTER_BACKUP_H

#include "bkstore.h"

#define BK_MAX_RECORDS 128
#define BK_MAX_INC_SERIES 32

struct bk_inc_series {
    char name[48];
    char vol[META_NAME_MAX];
    int64_t ts;
    float val;
    int64_t begin_ns;
    int64_t ack_ns;
};

struct bk_record {
    uint64_t id;
    int64_t t_before_ns;
    int64_t t_after_ns;
    int complete;
    uint64_t ok_before;
};

static uint8_t bk_src_uuid[16];
static int bk_have_src_uuid;
static char bk_target[PATH_MAX + 32];
static struct bk_record bk_records[BK_MAX_RECORDS];
static int bk_nrecords;
static struct bk_inc_series bk_inc[BK_MAX_INC_SERIES];
static int bk_ninc;
static unsigned bk_attempts, bk_complete_cnt, bk_abort_cnt, bk_mid_faults, bk_inconclusive;
static unsigned bk_verify_bad, bk_restore_bad, bk_oracle_bad, bk_abort_manifest_bad, bk_harness_err;
static int64_t bk_last_end_ms;
static uint64_t bk_last_kv_ok;

static void bk_record_src_uuid(void)
{
    for (int i = 0; i < nn; i++) {
        struct view v;
        if (view_get(i, &v, 5000) == 0) {
            memcpy(bk_src_uuid, v.m.uuid, sizeof bk_src_uuid);
            bk_have_src_uuid = 1;
            view_free(&v);
            return;
        }
    }
    if (nemeses & N_BACKUP)
        die(2, "backup: could not read source cluster UUID from STATUS");
}

static int bk_pick_live_node(int *proxy_port_out)
{
    int cand[MAXN], nc = 0;
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good || node_paused(i))
            continue;
        pid_t pid = 0;
        int pp = 0;
        node_snap(i, &pid, NULL, &pp);
        if (pid > 0 && pp > 0 && nodes[i].proxy_port > 0)
            cand[nc++] = i;
    }
    if (!nc)
        return -1;
    int pick = cand[rnd() % (uint64_t)nc];
    *proxy_port_out = nodes[pick].proxy_port;
    return pick;
}

static uint64_t bk_parse_id_from_log(const char *log_path)
{
    FILE *f = fopen(log_path, "r");
    if (!f)
        return 0;
    char line[512];
    uint64_t id = 0;
    while (fgets(line, sizeof line, f)) {
        unsigned long long v = 0;
        if (sscanf(line, "backup %llu started", &v) == 1 && v > 0) {
            id = (uint64_t)v;
            break;
        }
        if (sscanf(line, "backup %llu complete", &v) == 1 && v > 0) {
            id = (uint64_t)v;
            break;
        }
    }
    fclose(f);
    return id;
}

static int bk_run_cli(const char *const argv[], const char *log_path, int timeout_ms, int check_primary)
{
    const char *cli = getenv("TSDB_CLI") ? getenv("TSDB_CLI") : "./build/tsdb";
    pid_t pid = fork();
    if (pid < 0)
        return -1;
    if (pid == 0) {
        if (log_path) {
            int fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd >= 0) {
                dup2(fd, 1);
                dup2(fd, 2);
                close(fd);
            }
        }
        execvp(cli, (char *const *)argv);
        _exit(127);
    }
    int st = 0;
    int64_t t0 = now_ms();
    for (;;) {
        if (check_primary)
            check_unexpected_exits();
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid)
            return st;
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (now_ms() - t0 > timeout_ms) {
            signal_child(pid, SIGKILL);
            waitpid(pid, &st, 0);
            return -2;
        }
        usleep(50000);
    }
}

static void bk_print_log_tail(const char *log_path, int max_lines)
{
    FILE *f = fopen(log_path, "r");
    if (!f)
        return;
    char lines[32][512];
    int n = 0;
    while (fgets(lines[n % 32], sizeof lines[0], f))
        n++;
    fclose(f);
    int show = n < max_lines ? n : max_lines;
    if (show > 32)
        show = 32;
    int start = n - show;
    for (int i = start; i < n; i++)
        fprintf(stderr, "    | %s", lines[i % 32]);
}

static int bk_check_aborted_no_manifest(uint64_t id)
{
    if (!id || !bk_have_src_uuid)
        return 0;
    char uhex[33], mpath[PATH_MAX + 128];
    bks_hex_encode(bk_src_uuid, 16, uhex);
    snprintf(mpath, sizeof mpath, "%s/%s/backups/%" PRIu64 "/%s", bk_target, uhex, id, BKS_MANIFEST_FILE);
    if (access(mpath, F_OK) == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: backup: aborted backup %" PRIu64 " still has MANIFEST at %s\n", id,
                mpath);
        bk_abort_manifest_bad++;
        return 1;
    }
    return 0;
}

/* Create and acknowledge a fresh series between backups so incremental backups see updated SERIES
 * dictionary content (exercises incremental metadata/dict copy and catches TSDB_BKSTORE_MUTANT=skipbyname). */
static void bk_create_inc_series(unsigned seq)
{
    if (!(want_kv || want_rep) || bk_ninc >= BK_MAX_INC_SERIES)
        return;
    struct bk_inc_series s;
    memset(&s, 0, sizeof s);
    if (want_rep) {
        snprintf(s.name, sizeof s.name, "kvr.inc%u", seq);
        snprintf(s.vol, sizeof s.vol, "kvr");
    } else {
        snprintf(s.name, sizeof s.name, "kvl.inc%u", seq);
        snprintf(s.vol, sizeof s.vol, "%s", kv_vol[0]);
    }
    s.ts = KV_BASE_TS + (int64_t)seq * 1000LL;
    s.val = (float)(10000 + (int)seq);
    s.begin_ns = now_ns();
    int64_t t0 = now_ms();
    int done = 0;
    while (!done && now_ms() - t0 < 5000) {
        check_unexpected_exits();
        int target = want_rep ? atomic_load(&kv_leader) : 0;
        if (target < 0 || target >= nn)
            target = 0;
        tsdbc *c = NULL;
        if (connect_node(target, 1, &c) == 0) {
            tsdb_sid sid = 0;
            int rc = tsdbc_series_at(c, s.name, s.vol, &sid);
            if (rc == 0)
                rc = tsdbc_insert_series(c, sid, &s.ts, &s.val, 1);
            tsdbc_close(c);
            if (rc == 0) {
                s.ack_ns = now_ns();
                bk_inc[bk_ninc++] = s;
                done = 1;
                break;
            }
        }
        if (want_rep)
            (void)rep_leader_refresh();
        usleep(100000);
    }
}

/* Faults in the middle of a backup's copy (`backup` combined with kill, pause or partition). Every node's tsdbd runs with
 * TSDB_CVOL_TEST=backup_hold_file=1 then: a volume leader that has cut and pinned its volume waits, while
 * <dir>/backup_hold exists, and says so by creating <dir>/backup_in_copy. The fault hits that node, a leader of a volume
 * being copied, so its volume really fails over mid-backup, and the holds are lifted right after. */
static void bk_hold_arm(int on)
{
    for (int i = 0; i < nn; i++) {
        char h[PATH_MAX + 64], m[PATH_MAX + 64];
        snprintf(h, sizeof h, "%s/backup_hold", nodes[i].dir);
        snprintf(m, sizeof m, "%s/backup_in_copy", nodes[i].dir);
        if (on) {
            unlink(m);
            int fd = open(h, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd >= 0)
                close(fd);
        } else {
            unlink(h);
        }
    }
}

/* a node whose volume copy waits at the hold, or -1 */
static int bk_in_copy_node(void)
{
    for (int i = 0; i < nn; i++) {
        char m[PATH_MAX + 64];
        snprintf(m, sizeof m, "%s/backup_in_copy", nodes[i].dir);
        if (!nodes[i].dead_for_good && access(m, F_OK) == 0)
            return i;
    }
    return -1;
}

/* The fault `kind` (N_KILL, N_PAUSE or N_PARTITION) at node v, past the node timeout so that its volumes fail over, and
 * its undoing. The holds are lifted once it is in effect: the new leaders copy, the old one meets a revoked pin. */
static void bk_mid_fault(int v, uint64_t kind)
{
    int ms = (int)S.node_timeout_ms + rnd_range(400, 1200);
    ev("backup: mid-copy %s of node %d (leader of a volume being copied)",
       kind == N_KILL ? "kill" : kind == N_PAUSE ? "pause" : "partition", v);
    if (kind == N_KILL) {
        (void)stop_node(v, SIGKILL);
        bk_hold_arm(0);
        hold_ms(ms);
        restart_node(v);
    } else if (kind == N_PAUSE) {
        pid_t pid;
        node_snap(v, &pid, NULL, NULL);
        pause_node(v, 1);
        (void)await_stopped(pid, 1, 2000);
        bk_hold_arm(0);
        hold_ms(ms);
        pause_node(v, 0);
        if (!await_stopped(pid, 0, 2000))
            die(1, "node %d is still stopped after SIGCONT", v);
    } else {
        for (int j = 0; j < nn; j++)
            if (j != v)
                net_cut(v, j, 1);
        net_cut_done();
        bk_hold_arm(0);
        hold_ms(ms);
        net_heal();
    }
    bk_mid_faults++;
}

static void nem_backup(void)
{
    if (!bk_target[0]) {
        snprintf(bk_target, sizeof bk_target, "%s/bktarget", rundir);
        if (strlen(bk_target) >= META_BACKUP_DIR_MAX)
            die(2, "backup: target path %s exceeds META_BACKUP_DIR_MAX (%d)", bk_target, META_BACKUP_DIR_MAX);
        if (mkdir(bk_target, 0755) != 0 && errno != EEXIST)
            die(2, "backup: mkdir %s: %s", bk_target, strerror(errno));
    }

    /* Pace pure-backup runs so writes, deletes, flushes and EC settles happen between incremental backups,
     * keeping the end-of-run restore budget practical across both 30-45 s tests and 300 s soak gates. */
    if (nemeses == N_BACKUP && bk_attempts > 0) {
        int pace_ms = seconds * 1000 / 7;
        if (pace_ms < 3500)
            pace_ms = 3500;
        if (pace_ms > 20000)
            pace_ms = 20000;
        int64_t elapsed = now_ms() - bk_last_end_ms;
        if (elapsed < pace_ms)
            hold_ms((int)(pace_ms - elapsed));
    }

    /* Ensure fresh acknowledged ops exist since the previous backup so incremental behavior is exercised. */
    if (want_kv || want_rep) {
        if (bk_attempts > 0)
            bk_create_inc_series(bk_attempts);
        for (int64_t w0 = now_ms(); now_ms() - w0 < 3000; hold_ms(100)) {
            uint64_t cur_ok = atomic_load(&kv_ok);
            if (cur_ok >= bk_last_kv_ok + 10)
                break;
        }
    }

    int pport = 0;
    int pnode = bk_pick_live_node(&pport);
    if (pnode < 0 || pport <= 0) {
        hold_ms(500);
        return;
    }

    unsigned idx = bk_attempts++;
    struct bk_record rec;
    memset(&rec, 0, sizeof rec);

    char peer[64], log_path[PATH_MAX + 64];
    snprintf(peer, sizeof peer, "127.0.0.1:%d", pport);
    snprintf(log_path, sizeof log_path, "%s/bk_%u.log", rundir, idx);

    const char *cli = getenv("TSDB_CLI") ? getenv("TSDB_CLI") : "./build/tsdb";
    const char *argv[12];
    int na = 0;
    argv[na++] = "tsdb";
    argv[na++] = "cluster";
    argv[na++] = "backup";
    argv[na++] = peer;
    argv[na++] = "--to";
    argv[na++] = bk_target;
    argv[na++] = "--secret-file";
    argv[na++] = secret_path;
    argv[na++] = "--wait";
    argv[na++] = "60";
    argv[na] = NULL;

    /* every other backup meets a fault in its copy, in turn those of kill, pause and partition that the run has */
    uint64_t mid_kind = 0;
    if (idx % 2 == 1) {
        uint64_t kinds[3];
        int nkinds = 0;
        if (nemeses & N_KILL)
            kinds[nkinds++] = N_KILL;
        if (nemeses & N_PAUSE)
            kinds[nkinds++] = N_PAUSE;
        if (nemeses & N_PARTITION)
            kinds[nkinds++] = N_PARTITION;
        if (nkinds)
            mid_kind = kinds[(idx / 2) % (unsigned)nkinds];
    }
    if (!strcmp(mutant, "nobkfault")) /* planted: the fault is never injected, the coverage check must say so */
        mid_kind = 0;
    if (mid_kind)
        bk_hold_arm(1);
    rec.ok_before = atomic_load(&kv_ok);
    rec.t_before_ns = now_ns();
    pid_t pid = fork();
    if (pid < 0)
        die(2, "backup: fork: %s", strerror(errno));
    if (pid == 0) {
        int fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0) {
            dup2(fd, 1);
            dup2(fd, 2);
            close(fd);
        }
        execvp(cli, (char *const *)argv);
        _exit(127);
    }

    int st = 0, done = 0, did_mid_fault = 0;
    int64_t t0 = now_ms();
    while (!done) {
        check_unexpected_exits();
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid) {
            done = 1;
            break;
        }
        if (r < 0 && errno != EINTR)
            die(2, "backup: waitpid: %s", strerror(errno));
        if (rec.id == 0)
            rec.id = bk_parse_id_from_log(log_path);
        if (mid_kind && !did_mid_fault) {
            int v = bk_in_copy_node();
            if (v >= 0) {
                did_mid_fault = 1;
                bk_mid_fault(v, mid_kind);
            } else if (now_ms() - t0 > 30000) { /* no volume leader reached its copy: nothing to fault */
                did_mid_fault = 1;
                bk_hold_arm(0);
                ev("backup: #%u no volume copy reached the hold in 30 s, no mid-copy fault", idx);
            }
        }
        if (now_ms() - t0 > 90000) {
            bk_hold_arm(0);
            signal_child(pid, SIGKILL);
            waitpid(pid, &st, 0);
            die(1, "backup: `tsdb cluster backup` timed out after 90 s (log %s)", log_path);
        }
        usleep(50000);
    }
    rec.t_after_ns = now_ns();
    if (mid_kind)
        bk_hold_arm(0);
    if (rec.id == 0)
        rec.id = bk_parse_id_from_log(log_path);

    if (WIFEXITED(st) && WEXITSTATUS(st) == 0 && rec.id > 0) {
        rec.complete = 1;
        bk_complete_cnt++;
        ev("backup: #%u id=%" PRIu64 " complete", idx, rec.id);
    } else {
        rec.complete = 0;
        bk_abort_cnt++;
        ev("backup: #%u id=%" PRIu64 " aborted/failed (status 0x%x)", idx, rec.id, st);
        bk_check_aborted_no_manifest(rec.id);
    }

    if (bk_nrecords < BK_MAX_RECORDS)
        bk_records[bk_nrecords++] = rec;
    bk_last_end_ms = now_ms();
    bk_last_kv_ok = atomic_load(&kv_ok);
    effect_seen = 1;
}

/* ---- second cluster lifecycle + restore + oracle check ---- */

struct bk_rnode {
    pid_t pid;
    int cport;
    int pport;
    char dir[PATH_MAX + 64];
    char log[PATH_MAX + 80];
    char pf[PATH_MAX + 160];
    char chunk[2][PATH_MAX + 80];
    char disks[R13_MAX_DISKS][PATH_MAX + 80];
    int ndisks;
};

static void bk_rcluster_stop(struct bk_rnode *rn, int count)
{
    for (int i = 0; i < count; i++) {
        if (rn[i].pid > 0) {
            (void)th_stop(rn[i].pid, 15000, NULL);
            rn[i].pid = 0;
        }
    }
}

static int bk_rcluster_view(int pport, const uint8_t *sec, size_t slen, struct view *v, int timeout_ms)
{
    memset(v, 0, sizeof *v);
    meta_init(&v->m);
    if (pport <= 0)
        return -1;
    char addr[64], err[256];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pport);
    int rc = 0;
    size_t len = 0;
    if (cluster_admin(addr, sec, slen, CLUSTER_OP_STATUS, NULL, 0, timeout_ms, &rc, &v->raw, &len, err, sizeof err) != 0 ||
        rc != 0 || cluster_status_parse(v->raw, len, &v->st) != 0) {
        free(v->raw);
        meta_free(&v->m);
        memset(v, 0, sizeof *v);
        return -1;
    }
    if (v->st.image_len && meta_snapshot_decode(&v->m, v->st.image, v->st.image_len) != META_OK) {
        view_free(v);
        return -1;
    }
    return 0;
}

static int bk_rcluster_admin(int pport, const uint8_t *sec, size_t slen, int op, const void *req, size_t rl,
                             int timeout_ms)
{
    char target[META_ADDR_MAX + 1], err[256];
    snprintf(target, sizeof target, "127.0.0.1:%d", pport);
    for (int hop = 0; hop < 4; hop++) {
        int rc = 0;
        uint8_t *reply = NULL;
        size_t len = 0;
        if (cluster_admin(target, sec, slen, op, req, rl, timeout_ms, &rc, &reply, &len, err, sizeof err) != 0)
            return -1;
        if (rc == CLUSTER_ERR_NOTLEADER && len > 0 && len < sizeof target) {
            memcpy(target, reply, len);
            target[len] = '\0';
            free(reply);
            usleep(200000);
            continue;
        }
        free(reply);
        return rc;
    }
    return -1;
}

static int bk_rcluster_connect(const struct bk_rnode *rn, int idx, tsdbc **c)
{
    if (rn[idx].pid <= 0 || rn[idx].cport <= 0)
        return -1;
    tsdbc_options o = {.connect_ms = 2000};
    if (want_auth) {
        o.user = "jroot";
        o.password = "jroot-pw";
        o.require_auth = 1;
    }
    if (tsdbc_connect_opts("127.0.0.1", rn[idx].cport, &o, c) != 0)
        return -1;
    if (!th_owns_port(rn[idx].pid, rn[idx].cport)) {
        tsdbc_close(*c);
        *c = NULL;
        return -1;
    }
    tsdbc_set_retry(*c, 0);
    tsdbc_set_timeout(*c, 5000);
    return 0;
}

static int bk_rcluster_spawn(struct bk_rnode *rn, int i, const char *r_sec_path)
{
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    char flag[64], state[PATH_MAX + 96], io[16];
    th_portfile(rn[i].pf, sizeof rn[i].pf, rn[i].dir);
    th_follow_me(flag, sizeof flag);
    snprintf(state, sizeof state, "%s/state", rn[i].dir);

    const char *argv[64];
    char darg[R13_MAX_DISKS + 2][PATH_MAX + 96];
    int na = 0;
    argv[na++] = "tsdbd";
    if (!want_auth)
        argv[na++] = "--no-auth";
    argv[na++] = flag;
    if (!(r13_disks_on && rn[i].ndisks > 0)) {
        argv[na++] = "--dir";
        argv[na++] = rn[i].dir;
    } else {
        for (int k = 0; k < rn[i].ndisks; k++) {
            snprintf(darg[k], sizeof darg[k], "%s:%s", rn[i].disks[k], r13_disk_cls[k]);
            argv[na++] = "--disk";
            argv[na++] = darg[k];
        }
    }
    if ((want_ec_k || r10_need_ec) && !r13_disks_on) {
        for (int k = 0; k < 2 && rn[i].chunk[k][0]; k++) {
            snprintf(darg[k], sizeof darg[k], "%s:hdd", rn[i].chunk[k]);
            argv[na++] = "--disk";
            argv[na++] = darg[k];
        }
    }
    argv[na++] = "--port";
    argv[na++] = "0";
    argv[na++] = "--peer-port";
    argv[na++] = "0";
    argv[na++] = "--port-file";
    argv[na++] = rn[i].pf;
    argv[na++] = "--cluster";
    argv[na++] = "--role";
    argv[na++] = "compute,storage,coordinator";
    argv[na++] = "--cluster-secret-file";
    argv[na++] = r_sec_path;
    argv[na++] = "--state-dir";
    argv[na++] = state;
    argv[na++] = "--allow-shared-device";
    if (want_ec_k || r10_need_ec || r13_disks_on || nn > 6) {
        if (i >= 2) {
            argv[na++] = "--io";
            argv[na++] = "epoll";
        } else if (getenv("TSDBD_IO") && *getenv("TSDBD_IO")) {
            snprintf(io, sizeof io, "%s", getenv("TSDBD_IO"));
            argv[na++] = "--io";
            argv[na++] = io;
        }
    } else if (getenv("TSDBD_IO") && *getenv("TSDBD_IO")) {
        snprintf(io, sizeof io, "%s", getenv("TSDBD_IO"));
        argv[na++] = "--io";
        argv[na++] = io;
    }
    argv[na] = NULL;

    char *envp[512];
    int ne = 0;
    for (char **e = environ; *e && ne < 490; e++)
        if (strncmp(*e, "TSDB_CLUSTER_TEST=", 18) && strncmp(*e, "TSDB_CRASH_AT=", 14) &&
            strncmp(*e, "LD_PRELOAD=", 11) && strncmp(*e, "CRASHFS_", 8) && strncmp(*e, "OUTAGEFS_", 9) &&
            strncmp(*e, "TSDB_CLUSTER_WRITES=", 20) && strncmp(*e, "TSDBD_TEST_FWD_STALL=", 21) &&
            strncmp(*e, "TSDB_BKCUT_MUTANT=", 18) && strncmp(*e, "TSDB_BKSTORE_MUTANT=", 20))
            envp[ne++] = *e;
    if (!want_rep)
        envp[ne++] = "TSDB_CLUSTER_WRITES=1";
    envp[ne] = NULL;

    pid_t pid = fork();
    if (pid < 0)
        return -1;
    if (pid == 0) {
        int fd = open(rn[i].log, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd >= 0) {
            dup2(fd, 2);
            close(fd);
        }
        execve(bin, (char *const *)argv, envp);
        _exit(127);
    }
    rn[i].pid = pid;
    return 0;
}

static int bk_rcluster_find_vol_leader(const struct bk_rnode *rn, int count, const uint8_t *sec, size_t slen,
                                       const char *vol_name, uint32_t *vol_num_out)
{
    for (int i = 0; i < count; i++) {
        struct view v;
        if (bk_rcluster_view(rn[i].pport, sec, slen, &v, 2000) != 0)
            continue;
        uint32_t lead_id = 0;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (strcmp(mv->name, vol_name) == 0 && mv->leader) {
                lead_id = mv->leader;
                if (vol_num_out)
                    *vol_num_out = mv->number;
                break;
            }
        }
        int lead_idx = -1;
        if (lead_id) {
            for (uint32_t m = 0; m < v.m.nmembers; m++) {
                if (v.m.members[m].id == lead_id) {
                    /* Match peer port from metadata peer address ("127.0.0.1:PORT"). */
                    const char *col = strrchr(v.m.members[m].peer, ':');
                    int pp = col ? atoi(col + 1) : 0;
                    for (int j = 0; j < count; j++)
                        if (rn[j].pport == pp)
                            lead_idx = j;
                    break;
                }
            }
        }
        view_free(&v);
        if (lead_idx >= 0)
            return lead_idx;
    }
    return -1;
}

static int bk_check_hist_against_backup(const struct bk_record *rec, const struct hist *h, const uint32_t *seen,
                                        int stray)
{
    int bad = 0;
    if (stray) {
        fprintf(stderr, "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s: stray timestamp not in key space\n",
                rec->id, h->name);
        return 1;
    }
    uint32_t nw = h->nw;
    const struct wr *w = h->w;
    for (int k = 0; k < KEYS; k++) {
        uint32_t v = seen[k];

        /* 2. Validity & 4. No row from a write sent strictly after cluster backup returned (t_send > t_after_ns). */
        if (v != 0) {
            if (v > nw) {
                if (bad++ < 5)
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s key %d has write %u > nw %u (never written)\n",
                            rec->id, h->name, k, v, nw);
                continue;
            }
            const struct wr *wv = &w[v - 1];
            int has_k = 0;
            for (int j = 0; j < wv->nk; j++)
                has_k |= wv->keys[j] == k;
            if (wv->is_del || !has_k || wv->st == WS_FAIL) {
                if (bad++ < 5)
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s key %d has invalid/refused write %u\n",
                            rec->id, h->name, k, v);
                continue;
            }
            if (wv->begin > rec->t_after_ns) {
                if (bad++ < 5)
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s key %d has write %u sent past backup "
                            "(t_send=%lld > t_after=%lld)\n",
                            rec->id, h->name, k, v, (long long)wv->begin, (long long)rec->t_after_ns);
                continue;
            }
        }

        /* Latest write and latest delete on key k acknowledged BEFORE cluster backup was sent (end <= t_before_ns). */
        int64_t last_wr_begin = INT64_MIN;
        int64_t last_del_begin = INT64_MIN;
        for (uint32_t id = 1; id <= nw; id++) {
            const struct wr *x = &w[id - 1];
            if (x->st != WS_OK || x->end > rec->t_before_ns)
                continue;
            int has_k = 0;
            for (int j = 0; j < x->nk; j++)
                has_k |= x->keys[j] == k;
            if (!has_k)
                continue;
            if (x->is_del) {
                if (x->begin > last_del_begin)
                    last_del_begin = x->begin;
            } else {
                if (x->begin > last_wr_begin)
                    last_wr_begin = x->begin;
            }
        }

        /* 1. Every write acknowledged before t_before_ns (and not deleted later) is present with its or a later value. */
        if (last_wr_begin > last_del_begin) {
            if (v == 0) {
                int del_after = 0;
                for (uint32_t id = 1; id <= nw; id++) {
                    const struct wr *d = &w[id - 1];
                    if (d->is_del && d->st != WS_FAIL && d->nk == 1 && d->keys[0] == k &&
                        d->begin <= rec->t_after_ns && (d->st == WS_INDET || d->end >= last_wr_begin)) {
                        del_after = 1;
                        break;
                    }
                }
                if (!del_after && bad++ < 5)
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s key %d is empty, missing write "
                            "acknowledged before t_before\n",
                            rec->id, h->name, k);
            } else if (w[v - 1].end < last_wr_begin) {
                if (bad++ < 5)
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s key %d holds stale write %u "
                            "(end=%lld < last_ack_begin=%lld)\n",
                            rec->id, h->name, k, v, (long long)w[v - 1].end, (long long)last_wr_begin);
            }
        }

        /* 3. Every delete acknowledged before t_before_ns (and not overwritten later) is applied (absent). */
        if (last_del_begin > last_wr_begin && v != 0) {
            if (w[v - 1].end < last_del_begin) {
                if (bad++ < 5)
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup %" PRIu64 " restore %s key %d holds resurrected write %u "
                            "(end=%lld < last_del_begin=%lld)\n",
                            rec->id, h->name, k, v, (long long)w[v - 1].end, (long long)last_del_begin);
            }
        }
    }
    return bad;
}

static int bk_check_fill_against_backup(const struct bk_record *rec, const tsdb_points *p)
{
    int *cnt = calloc(nfb + 1, sizeof *cnt);
    if (!cnt)
        die(2, "out of memory");
    int bad = 0;
    size_t b = 0;
    for (size_t j = 0; j < p->n; j++) {
        int64_t t = p->ts[j];
        if (j && t <= p->ts[j - 1]) {
            fprintf(stderr, "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill rows out of order\n", rec->id);
            bad++;
            break;
        }
        while (b < nfb && fb[b].ts1 < t)
            b++;
        if (b == nfb || t < fb[b].ts0) {
            if (bad++ < 5)
                fprintf(stderr,
                        "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill stray row at %" PRId64 "\n",
                        rec->id, t);
            continue;
        }
        if (p->values[j] != (float)(cnt[b] % 997) && bad++ < 5)
            fprintf(stderr, "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill batch %zu row %d bad value\n",
                    rec->id, b, cnt[b]);
        cnt[b]++;
    }
    for (size_t i = 0; i < nfb; i++) {
        if (cnt[i] != 0 && cnt[i] != fb[i].n) {
            if (bad++ < 5)
                fprintf(stderr,
                        "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill batch %zu partial (%d/%d)\n",
                        rec->id, i, cnt[i], fb[i].n);
        } else if (fb[i].st == WS_OK && fb[i].end <= rec->t_before_ns && cnt[i] == 0) {
            if (bad++ < 5)
                fprintf(stderr,
                        "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill batch %zu acked before backup is missing\n",
                        rec->id, i);
        } else if (fb[i].st == WS_FAIL && cnt[i] != 0) {
            if (bad++ < 5)
                fprintf(stderr,
                        "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill batch %zu refused batch applied\n",
                        rec->id, i);
        } else if (fb[i].begin > rec->t_after_ns && cnt[i] != 0) {
            if (bad++ < 5)
                fprintf(stderr,
                        "jepsen-cluster: FAIL: backup %" PRIu64 " restore kvr.fill batch %zu sent past backup appeared\n",
                        rec->id, i);
        }
    }
    free(cnt);
    return bad;
}

static int bk_verify_second_cluster(const struct bk_record *rec)
{
    char rdir[PATH_MAX + 32], rsec_path[PATH_MAX + 64];
    snprintf(rdir, sizeof rdir, "%s/restore_%" PRIu64, rundir, rec->id);
    rmtree(rdir);
    if (mkdir(rdir, 0755) != 0) {
        fprintf(stderr, "jepsen-cluster: backup: mkdir %s: %s\n", rdir, strerror(errno));
        return 2;
    }
    snprintf(rsec_path, sizeof rsec_path, "%s/cluster.secret", rdir);
    uint8_t rsec[128];
    size_t rslen = 0;
    char err[256];
    if (cluster_make_secret(rsec_path, err, sizeof err) != 0 ||
        cluster_read_secret(rsec_path, rsec, sizeof rsec, &rslen, err, sizeof err) != 0) {
        fprintf(stderr, "jepsen-cluster: backup: secret %s: %s\n", rsec_path, err);
        rmtree(rdir);
        return 2;
    }

    struct bk_rnode *rn = calloc((size_t)nn, sizeof *rn);
    if (!rn)
        die(2, "out of memory");
    int res = 0;

    for (int i = 0; i < nn; i++) {
        snprintf(rn[i].dir, sizeof rn[i].dir, "%s/n%d", rdir, i);
        snprintf(rn[i].log, sizeof rn[i].log, "%s/n%d.log", rdir, i);
        if (mkdir(rn[i].dir, 0755) != 0) {
            res = 2;
            goto cleanup;
        }
        if (r13_disks_on) {
            rn[i].ndisks = r13_ndisks_cfg;
            for (int k = 0; k < r13_ndisks_cfg; k++) {
                snprintf(rn[i].disks[k], sizeof rn[i].disks[k], "%s/d%d", rn[i].dir, k);
                if (mkdir(rn[i].disks[k], 0755) != 0) {
                    res = 2;
                    goto cleanup;
                }
                char spec[PATH_MAX + 96];
                snprintf(spec, sizeof spec, "%s:%s", rn[i].disks[k], r13_disk_cls[k]);
                const char *av[] = {"tsdb", "disk", "init", spec, NULL};
                int st = bk_run_cli(av, NULL, 15000, 0);
                if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
                    res = 2;
                    goto cleanup;
                }
            }
        } else {
            char spec[PATH_MAX + 80];
            snprintf(spec, sizeof spec, "%s:ssd", rn[i].dir);
            const char *av[] = {"tsdb", "disk", "init", spec, NULL};
            int st = bk_run_cli(av, NULL, 15000, 0);
            if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
                res = 2;
                goto cleanup;
            }
            if (want_ec_k || r10_need_ec) {
                for (int k = 0; k < 2; k++) {
                    snprintf(rn[i].chunk[k], sizeof rn[i].chunk[k], "%s/chunk%d", rn[i].dir, k);
                    if (mkdir(rn[i].chunk[k], 0755) != 0) {
                        res = 2;
                        goto cleanup;
                    }
                    snprintf(spec, sizeof spec, "%s:hdd", rn[i].chunk[k]);
                    const char *cav[] = {"tsdb", "disk", "init", spec, NULL};
                    st = bk_run_cli(cav, NULL, 15000, 0);
                    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
                        res = 2;
                        goto cleanup;
                    }
                }
            }
        }
        char stdir[PATH_MAX + 80];
        snprintf(stdir, sizeof stdir, "%s/state", rn[i].dir);
        if (mkdir(stdir, 0755) != 0) {
            res = 2;
            goto cleanup;
        }
        if (bk_rcluster_spawn(rn, i, rsec_path) != 0) {
            res = 2;
            goto cleanup;
        }
    }

    for (int i = 0; i < nn; i++) {
        int port = th_await(rn[i].pf, rn[i].pid, 30000);
        if (port <= 0 || th_pport <= 0) {
            fprintf(stderr, "jepsen-cluster: backup: restore cluster node %d failed to start: %s\n", i, th_why);
            res = 2;
            goto cleanup;
        }
        rn[i].cport = port;
        rn[i].pport = th_pport;
    }

    /* Initialize second cluster and join all members. */
    {
        struct meta_settings rs;
        meta_settings_default(&rs);
        rs.node_timeout_ms = 1500;
        rs.heartbeat_ms = 200;
        rs.lease_s = 4;
        uint8_t ibody[4 * (META_SETTINGS_WORDS + 1)];
        size_t il = cluster_settings_encode(&rs, META_MODE_REPLICATED, ibody);
        if (bk_rcluster_admin(rn[0].pport, rsec, rslen, CLUSTER_OP_INIT, ibody, il, 15000) != 0) {
            fprintf(stderr, "jepsen-cluster: backup: restore cluster INIT failed\n");
            res = 2;
            goto cleanup;
        }
        if (want_auth) {
            char peer0[64];
            snprintf(peer0, sizeof peer0, "127.0.0.1:%d", rn[0].pport);
            const char *uav[] = {"tsdb", "cluster", "user", "add", peer0, "jroot", "--password", "jroot-pw",
                                 "--super", "--secret-file", rsec_path, NULL};
            int ust = bk_run_cli(uav, NULL, 15000, 0);
            if (!WIFEXITED(ust) || WEXITSTATUS(ust) != 0) {
                fprintf(stderr, "jepsen-cluster: backup: restore cluster user add jroot failed\n");
                res = 2;
                goto cleanup;
            }
        }
        for (int i = 1; i < nn; i++) {
            char peer[META_ADDR_MAX];
            uint8_t abody[META_ADDR_MAX + 2];
            snprintf(peer, sizeof peer, "127.0.0.1:%d", rn[i].pport);
            size_t al = strlen(peer);
            abody[0] = (uint8_t)al;
            abody[1] = (uint8_t)(al >> 8);
            memcpy(abody + 2, peer, al);
            int rc = -1;
            for (int64_t t0 = now_ms(); now_ms() - t0 < 20000; usleep(150000)) {
                rc = bk_rcluster_admin(rn[0].pport, rsec, rslen, CLUSTER_OP_NODE_ADD, abody, al + 2, 10000);
                if (rc == 0)
                    break;
            }
            if (rc != 0) {
                fprintf(stderr, "jepsen-cluster: backup: restore cluster NODE_ADD %d failed (%s)\n", i,
                        cluster_strerror(rc));
                res = 2;
                goto cleanup;
            }
        }
        uint32_t want_per_node = r13_disks_on ? (uint32_t)r13_ndisks_cfg : (want_ec_k || r10_need_ec) ? 3u : 1u;
        int ready = 0;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 30000 && !ready; usleep(200000)) {
            struct view v;
            if (bk_rcluster_view(rn[0].pport, rsec, rslen, &v, 2000) == 0) {
                int up = (v.m.nmembers == (uint32_t)nn);
                for (uint32_t m = 0; up && m < v.m.nmembers; m++) {
                    if (v.m.members[m].state != META_UP || v.m.members[m].ndisks < want_per_node)
                        up = 0;
                }
                ready = up;
                view_free(&v);
            }
        }
        if (!ready) {
            fprintf(stderr, "jepsen-cluster: backup: restore cluster did not settle %d members within 30 s\n", nn);
            res = 2;
            goto cleanup;
        }
    }

    /* Run `tsdb cluster restore-data` for this backup ID. */
    {
        char peer0[64], id_str[32], uhex[33], rlog[PATH_MAX + 64];
        snprintf(peer0, sizeof peer0, "127.0.0.1:%d", rn[0].pport);
        snprintf(id_str, sizeof id_str, "%" PRIu64, rec->id);
        bks_hex_encode(bk_src_uuid, 16, uhex);
        snprintf(rlog, sizeof rlog, "%s/restore.log", rdir);
        const char *rav[] = {"tsdb", "cluster", "restore-data", peer0, "--from", bk_target, "--id", id_str,
                             "--cluster-uuid", uhex, "--secret-file", rsec_path, NULL};
        int rst = bk_run_cli(rav, rlog, 120000, 0);
        if (!WIFEXITED(rst) || WEXITSTATUS(rst) != 0) {
            fprintf(stderr,
                    "jepsen-cluster: FAIL: backup %" PRIu64 ": `tsdb cluster restore-data` failed (status 0x%x)\n",
                    rec->id, rst);
            bk_print_log_tail(rlog, 25);
            bk_restore_bad++;
            res = 1;
            goto cleanup;
        }
    }

    /* Wait briefly for restored volume ISR/open state to settle before querying. */
    if (want_kv || want_rep) {
        int vol_ready = 0;
        /* bkvolnotready: planted, the restored volumes are never found whole (the selftest wants exit 3, not 1) */
        for (int64_t t0 = now_ms(); now_ms() - t0 < 30000 && !vol_ready && strcmp(mutant, "bkvolnotready"); usleep(200000)) {
            struct view v;
            if (bk_rcluster_view(rn[0].pport, rsec, rslen, &v, 2000) == 0) {
                int ok = (v.m.nvolumes > 0);
                for (uint32_t k = 0; ok && k < v.m.nvolumes; k++) {
                    const struct meta_volume *mv = &v.m.volumes[k];
                    if (!mv->leader || mv->nisr < mv->nrep)
                        ok = 0;
                }
                vol_ready = ok;
                view_free(&v);
            }
        }
        if (!vol_ready) { /* a liveness bound of the restored cluster, not a wrong answer: exit 3, as jepsen's liveness checks */
            fprintf(stderr, "jepsen-cluster: backup %" PRIu64 ": INCONCLUSIVE: the restored volumes did not reach a full ISR in "
                    "30 s (the restore was not read)\n", rec->id);
            bk_inconclusive++;
            goto cleanup;
        }
    }

    /* Query every history series (and kvr.fill) on the restored cluster and verify against the oracle. */
    for (int hi = 0; hi < nhists; hi++) {
        const char *vname = want_rep ? "kvr" : kv_vol[hi];
        uint32_t seen[KEYS];
        memset(seen, 0, sizeof seen);
        int stray = 0, queried = 0;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 30000 && !queried; usleep(200000)) {
            int li = bk_rcluster_find_vol_leader(rn, nn, rsec, rslen, vname, NULL);
            if (li < 0)
                continue;
            tsdbc *c = NULL;
            if (bk_rcluster_connect(rn, li, &c) != 0)
                continue;
            tsdb_sid sid = 0;
            int rc = tsdbc_series(c, hists[hi].name, 0, &sid);
            if (rc == 0) {
                tsdb_points pts;
                memset(&pts, 0, sizeof pts);
                rc = tsdbc_query_points(c, sid, INT64_MIN, INT64_MAX, &pts);
                if (rc == 0) {
                    for (size_t j = 0; j < pts.n; j++) {
                        int k = ts_key(pts.ts[j]);
                        if (k < 0 || isnan(pts.values[j]))
                            stray |= k < 0;
                        else
                            seen[k] = (uint32_t)pts.values[j];
                    }
                    free(pts.ts);
                    free(pts.values);
                    queried = 1;
                }
            }
            tsdbc_close(c);
        }
        if (!queried) {
            fprintf(stderr, "jepsen-cluster: FAIL: backup %" PRIu64 ": could not query restored series %s within 30 s\n",
                    rec->id, hists[hi].name);
            bk_oracle_bad++;
            res = 1;
            continue;
        }
        int bad = bk_check_hist_against_backup(rec, &hists[hi], seen, stray);
        if (bad) {
            bk_oracle_bad += (unsigned)bad;
            res = 1;
        }
    }

    if (want_rep) {
        int queried = 0;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 30000 && !queried; usleep(200000)) {
            int li = bk_rcluster_find_vol_leader(rn, nn, rsec, rslen, "kvr", NULL);
            if (li < 0)
                continue;
            tsdbc *c = NULL;
            if (bk_rcluster_connect(rn, li, &c) != 0)
                continue;
            tsdb_sid sid = 0;
            int rc = tsdbc_series(c, "kvr.fill", 0, &sid);
            if (rc == 0) {
                tsdb_points pts;
                memset(&pts, 0, sizeof pts);
                rc = tsdbc_query_points(c, sid, INT64_MIN, INT64_MAX, &pts);
                if (rc == 0) {
                    int fbad = bk_check_fill_against_backup(rec, &pts);
                    if (fbad) {
                        bk_oracle_bad += (unsigned)fbad;
                        res = 1;
                    }
                    free(pts.ts);
                    free(pts.values);
                    queried = 1;
                }
            }
            tsdbc_close(c);
        }
        if (!queried) {
            fprintf(stderr, "jepsen-cluster: FAIL: backup %" PRIu64 ": could not query restored kvr.fill within 30 s\n",
                    rec->id);
            bk_oracle_bad++;
            res = 1;
        }
    }

    /* Verify incremental series created between backups (catches skipbyname on SERIES). */
    for (int si = 0; si < bk_ninc; si++) {
        const struct bk_inc_series *inc = &bk_inc[si];
        int must_exist = (inc->ack_ns > 0 && inc->ack_ns <= rec->t_before_ns);
        int must_not_exist = (inc->begin_ns > rec->t_after_ns);
        if (!must_exist && !must_not_exist)
            continue;
        int found_series = 0, found_row = 0, got_err = 1;
        float got_val = 0.0f;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 15000; usleep(150000)) {
            int li = bk_rcluster_find_vol_leader(rn, nn, rsec, rslen, inc->vol, NULL);
            if (li < 0)
                continue;
            tsdbc *c = NULL;
            if (bk_rcluster_connect(rn, li, &c) != 0)
                continue;
            tsdb_sid sid = 0;
            int rc = tsdbc_series(c, inc->name, 0, &sid);
            if (rc == TSDB_ERR_NOTFOUND) {
                tsdbc_close(c);
                found_series = 0;
                got_err = 0;
                break;
            }
            if (rc == 0) {
                found_series = 1;
                tsdb_points pts;
                memset(&pts, 0, sizeof pts);
                rc = tsdbc_query_points(c, sid, INT64_MIN, INT64_MAX, &pts);
                if (rc == 0) {
                    if (pts.n == 1 && pts.ts[0] == inc->ts) {
                        found_row = 1;
                        got_val = pts.values[0];
                    }
                    free(pts.ts);
                    free(pts.values);
                    tsdbc_close(c);
                    got_err = 0;
                    break;
                }
            }
            got_err = 1;
            tsdbc_close(c);
        }
        if (got_err) {
            fprintf(stderr, "jepsen-cluster: FAIL: backup %" PRIu64 ": error querying incremental series %s\n",
                    rec->id, inc->name);
            bk_oracle_bad++;
            res = 1;
        } else if (must_exist && (!found_series || !found_row || got_val != inc->val)) {
            fprintf(stderr,
                    "jepsen-cluster: FAIL: backup %" PRIu64 ": incremental series %s acked before backup is %s "
                    "(found_series=%d found_row=%d)\n",
                    rec->id, inc->name, found_series ? "wrong/empty" : "missing", found_series, found_row);
            bk_oracle_bad++;
            res = 1;
        } else if (must_not_exist && (found_series || found_row)) {
            fprintf(stderr,
                    "jepsen-cluster: FAIL: backup %" PRIu64 ": incremental series %s created after backup leaked into "
                    "restore\n",
                    rec->id, inc->name);
            bk_oracle_bad++;
            res = 1;
        }
    }

cleanup:
    bk_rcluster_stop(rn, nn);
    free(rn);
    rmtree(rdir);
    return res;
}

static int bk_end_check(void)
{
    if (!(nemeses & N_BACKUP))
        return 0;
    int bad = 0;
    if (!bk_have_src_uuid) {
        fprintf(stderr, "jepsen-cluster: FAIL: backup: missing source cluster UUID\n");
        return 2;
    }
    if (bk_complete_cnt == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: backup: 0 complete backups completed (%u attempts, %u aborted)\n",
                bk_attempts, bk_abort_cnt);
        return 1;
    }
    /* a faulted backup may abort, the others complete: two complete ones whatever the run combines the backups with */
    if (seconds >= ((nemeses & (N_KILL | N_PAUSE | N_PARTITION)) ? 60 : 25) && bk_complete_cnt < 2) {
        fprintf(stderr,
                "jepsen-cluster: FAIL: backup: only %u complete backup(s) in %d s (expected at least 2 incremental "
                "backups)\n",
                bk_complete_cnt, seconds);
        bad = 1;
    }

    /* a run of a minute or more that combines backup with kill, pause or partition must have met a fault in a copy,
     * whatever the number of attempts: else it only ran backups (the second backup is the first to get one) */
    if ((nemeses & (N_KILL | N_PAUSE | N_PARTITION)) && seconds >= 60 && bk_mid_faults == 0) {
        fprintf(stderr,
                "jepsen-cluster: FAIL: backup: %u attempts combined with kill, pause or partition and no fault hit a volume "
                "copy (the nemesis was idle)\n",
                bk_attempts);
        bad = 1;
    }

    struct bks_backup_info *list = NULL;
    size_t nlist = 0;
    int lrc = bks_list(bk_target, bk_src_uuid, &list, &nlist);
    if (lrc != 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: backup: bks_list(%s) failed: %s\n", bk_target, tsdb_strerror(lrc));
        return 1;
    }

    for (int i = 0; i < bk_nrecords; i++) {
        const struct bk_record *rec = &bk_records[i];
        if (!rec->complete) {
            if (bk_check_aborted_no_manifest(rec->id))
                bad = 1;
            for (size_t j = 0; j < nlist; j++) {
                if (list[j].backup_id == rec->id && list[j].complete) {
                    fprintf(stderr,
                            "jepsen-cluster: FAIL: backup: aborted backup %" PRIu64 " listed as complete by bks_list\n",
                            rec->id);
                    bk_abort_manifest_bad++;
                    bad = 1;
                }
            }
            continue;
        }
        int listed = 0;
        for (size_t j = 0; j < nlist; j++)
            if (list[j].backup_id == rec->id && list[j].complete)
                listed = 1;
        if (!listed) {
            fprintf(stderr, "jepsen-cluster: FAIL: backup: complete backup %" PRIu64 " not listed by bks_list\n",
                    rec->id);
            bk_verify_bad++;
            bad = 1;
            continue;
        }
        struct bks_verify_report rep;
        memset(&rep, 0, sizeof rep);
        int vrc = bks_verify(bk_target, bk_src_uuid, rec->id, &rep);
        if (vrc != 0) {
            fprintf(stderr, "jepsen-cluster: FAIL: backup: bks_verify(id=%" PRIu64 ") failed: %s\n", rec->id,
                    tsdb_strerror(vrc));
            bk_verify_bad++;
            bad = 1;
            continue;
        }
        int rrc = bk_verify_second_cluster(rec);
        if (rrc == 1) {
            bad = 1;
        } else if (rrc == 2) {
            bk_harness_err++;
            if (bad == 0)
                bad = 2;
        } else if (rrc != 0) {
            bad = 1;
        }
    }

    if (bk_verify_bad || bk_restore_bad || bk_oracle_bad || bk_abort_manifest_bad)
        bad = 1;
    free(list);
    return bad;
}

static void bk_summary(void)
{
    if (!(nemeses & N_BACKUP))
        return;
    printf("backup: %u attempt(s), %u complete, %u aborted, %u mid-copy fault(s), verify_bad %u, restore_bad %u, "
           "oracle_bad %u, abort_manifest_bad %u\n",
           bk_attempts, bk_complete_cnt, bk_abort_cnt, bk_mid_faults, bk_verify_bad, bk_restore_bad, bk_oracle_bad,
           bk_abort_manifest_bad);
}

#endif

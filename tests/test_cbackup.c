/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The Raft leader's side of a cluster backup (server/cbackup.c) alone, for the orders of events that a real cluster shows
 * only within a few milliseconds (the end-to-end tests are test_cluster backup, backup2 and backupconv).
 *
 * The test is the cluster around it: the cl_* functions of cluster_int.h below are a metadata group of one state, whose
 * proposals stay in `props` until commit() applies them through the real meta_apply, a clock that moves only when told,
 * and a log of the commands and answers sent. The target is a real directory, its worker thread the real one.
 */
#include <inttypes.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "cbackup.h"
#include "cluster.h"
#include "cluster_int.h"
#include "meta.h"
#include "tsdb.h"
#include "../src/bkstore.h"

#define MS 1000000ULL
#define SEC 1000000000ULL

static int fails;
static const char *cur = "";
#define CHECK(c, ...)                                                                                                  \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s %s:%d: ", cur, __FILE__, __LINE__);                                               \
            fprintf(stderr, __VA_ARGS__);                                                                              \
            fputc('\n', stderr);                                                                                       \
            fails++;                                                                                                   \
        }                                                                                                              \
    } while (0)

/* ---- the cluster around cbackup.c ---- */

static struct meta_state sm;
static int leading;
static uint64_t term = 5, idx, now_ns = 1000 * SEC;
static uint32_t self_id = 1;

static struct {
    uint8_t *p;
    size_t n;
    uint64_t conn; /* 0: nobody waits for it */
    char ok[128];
} props[64];
static unsigned nprops;

static struct {
    uint64_t conn;
    int32_t rc;
    uint8_t body[4096];
    size_t n;
} answer; /* the last one */
static unsigned nanswers;

static struct {
    uint32_t to;
    struct cluster_volcmd c;
} cmds[256];
static unsigned ncmds;

void cl_say(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    printf("    ");
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
}

uint64_t cl_now_ns(void) { return now_ns; }
uint64_t cl_wall_ms(void) { return 1700000000000ULL + now_ns / MS; }
uint32_t cl_self(void) { return self_id; }
int cl_leading(void) { return leading; }
uint64_t cl_term(void) { return term; }
const char *cl_leader_peer(void) { return ""; }
const struct meta_state *cl_meta(void) { return &sm; }
int cl_mutant_donebeforeall(void) { return 0; }
const struct cluster_copy *cluster_copy_get(void) { return NULL; }
void cluster_copy_put(const struct cluster_copy *c) { (void)c; }

int cl_heard_fresh(uint32_t id, uint64_t now)
{
    (void)now;
    const struct meta_member *mb = meta_member(&sm, id);
    return mb && mb->state == META_UP;
}

int cl_propose_reply(struct meta_entry *e, uint64_t conn, uint32_t reqid, uint32_t member, const char *ok_text)
{
    (void)reqid;
    (void)member;
    if (!leading || nprops == sizeof props / sizeof props[0])
        return CLUSTER_ERR_RETRY;
    meta_entry_finish(e);
    props[nprops].p = malloc(e->len);
    memcpy(props[nprops].p, e->buf, e->len);
    props[nprops].n = e->len;
    props[nprops].conn = conn;
    snprintf(props[nprops].ok, sizeof props[nprops].ok, "%s", ok_text ? ok_text : "");
    nprops++;
    return 0;
}

int cl_propose(struct meta_entry *e) { return cl_propose_reply(e, 0, 0, 0, NULL); }

void cl_admin_reply(uint64_t conn, uint32_t reqid, int32_t rc, const void *body, size_t len)
{
    (void)reqid;
    answer.conn = conn;
    answer.rc = rc;
    answer.n = len < sizeof answer.body ? len : sizeof answer.body;
    if (answer.n)
        memcpy(answer.body, body, answer.n);
    nanswers++;
}

int cl_volcmd_send(uint32_t node, const struct cluster_volcmd *c)
{
    if (ncmds < sizeof cmds / sizeof cmds[0]) {
        cmds[ncmds].to = node;
        cmds[ncmds].c = *c;
        ncmds++;
    }
    return 0;
}

static int apply(const uint8_t *p, size_t n)
{
    int res[8] = {0};
    int rc = meta_apply(&sm, ++idx, term, p, n, res, 8);
    return rc != META_OK ? rc : res[0];
}

/* the group commits everything proposed so far */
static void commit(void)
{
    unsigned n = nprops;
    nprops = 0;
    for (unsigned i = 0; i < n; i++) {
        int rc = apply(props[i].p, props[i].n);
        free(props[i].p);
        if (props[i].conn)
            cl_admin_reply(props[i].conn, 0, rc, props[i].ok, strlen(props[i].ok));
    }
}

/* a leader change loses them */
static void lose(void)
{
    for (unsigned i = 0; i < nprops; i++)
        free(props[i].p);
    nprops = 0;
}

/* a later leader's first entry is applied: this state has everything of the terms before */
static void lead(uint64_t t)
{
    term = t;
    leading = 1;
    meta_apply_other(&sm, ++idx, term, NULL, 0);
}

/* stops leading: what cluster.c calls at the change of the role, before any duty runs */
static void depose_role(void)
{
    leading = 0;
    term++;
    cbackup_on_role();
}

static void depose(void)
{
    depose_role();
    cbackup_duty(now_ns);
}

static int apply_op(struct meta_entry *e)
{
    meta_entry_finish(e);
    int rc = apply(e->buf, e->len);
    meta_entry_free(e);
    return rc;
}

static const uint8_t UUID[16] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

/* Three members and `nvols` volumes (1..nvols) of three replicas, all led by node 2; this server is node 1. */
static void fresh_state(uint32_t nvols)
{
    lose();
    meta_free(&sm);
    meta_init(&sm);
    idx = 0;
    term = 5;
    leading = 1;
    nanswers = ncmds = 0;
    struct meta_settings s;
    meta_settings_default(&s);
    for (uint32_t i = 1; i <= 3; i++) {
        struct meta_member mb = {.id = i, .state = META_UP, .incarnation = 1, .flags = META_MF_ALL};
        snprintf(mb.addr, sizeof mb.addr, "127.0.0.1:%" PRIu32, 10000 + i);
        snprintf(mb.peer, sizeof mb.peer, "127.0.0.1:%" PRIu32, 20000 + i);
        mb.ident[0] = (uint8_t)i;
        struct meta_entry e;
        meta_entry_init(&e);
        if (i == 1)
            meta_op_init(&e, UUID, &s, &mb, META_MODE_REPLICATED, META_LEVEL);
        else
            meta_op_member_add(&e, &mb);
        int rc = apply_op(&e);
        CHECK(rc == META_OK, "member %" PRIu32 ": %s", i, meta_strerror(rc));
    }
    for (uint32_t v = 1; v <= nvols; v++) {
        struct meta_volume_add a;
        memset(&a, 0, sizeof a);
        a.number = v;
        snprintf(a.name, sizeof a.name, "vol%" PRIu32, v);
        a.uuid[0] = (uint8_t)(v + 1);
        a.kind = META_VOL_REPLICATED;
        a.min_isr = 2;
        a.n = 3;
        for (uint32_t i = 0; i < 3; i++) {
            a.nodes[i] = 1 + (i + 1) % 3;
            a.rid[i] = v * 100 + i + 1;
        }
        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_volume_add(&e, &a);
        int rc = apply_op(&e);
        CHECK(rc == META_OK, "volume %" PRIu32 ": %s", v, meta_strerror(rc));
    }
    for (uint32_t i = 0; i < sm.nvolumes; i++)
        sm.volumes[i].leader = 2;
}

static void set_leader(uint32_t vol, uint32_t node)
{
    for (uint32_t i = 0; i < sm.nvolumes; i++)
        if (sm.volumes[i].number == vol) {
            sm.volumes[i].leader = node;
            sm.volumes[i].epoch++;
        }
}

static void start_backup(uint64_t id, const char *dir, uint32_t nvols)
{
    uint32_t v[8];
    for (uint32_t i = 0; i < nvols; i++)
        v[i] = i + 1;
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_backup_start(&e, id, dir, v, nvols, 1700000000000ULL);
    int rc = apply_op(&e);
    CHECK(rc == META_OK, "BACKUP_START %" PRIu64 ": %s", id, meta_strerror(rc));
}

static void tick(uint64_t ns)
{
    now_ns += ns;
    cbackup_duty(now_ns);
}

static int has_manifest(const char *dir, uint64_t id)
{
    struct bks_backup_info *l = NULL;
    size_t n = 0;
    int rc = bks_list(dir, UUID, &l, &n), found = 0;
    CHECK(rc == 0 || rc == TSDB_ERR_NOTFOUND, "bks_list: %d", rc);
    for (size_t i = 0; rc == 0 && i < n; i++)
        if (l[i].backup_id == id && l[i].complete)
            found = 1;
    free(l);
    return found;
}

static struct cbackup_status status(void)
{
    struct cbackup_status st;
    memset(&st, 0, sizeof st);
    unsigned before = nanswers;
    cbackup_admin_status(9, 0, NULL, 0);
    CHECK(nanswers == before + 1 && answer.rc == 0, "status: rc %d", (int)answer.rc);
    CHECK(cbackup_status_decode(answer.body, answer.n, &st) == 0, "status does not decode");
    return st;
}

static uint8_t vol_state(uint32_t vol, uint32_t *node)
{
    struct cbackup_status st = status();
    uint8_t s = 255;
    for (uint32_t i = 0; i < st.nvols; i++)
        if (st.vols[i].volume == vol) {
            s = st.vols[i].state;
            if (node)
                *node = st.vols[i].node;
        }
    cbackup_status_free(&st);
    return s;
}

/* duty rounds until `cond`, at most 30 s (the worker thread does file I/O in between); false when it never came */
#define AWAIT(cond)                                                                                                    \
    ({                                                                                                                 \
        int ok_ = 0;                                                                                                   \
        for (int i_ = 0; i_ < 30000 && !(ok_ = (cond)); i_++) {                                                        \
            usleep(1000);                                                                                              \
            tick(MS);                                                                                                  \
        }                                                                                                              \
        ok_;                                                                                                           \
    })

static void vmsg(uint32_t from, uint8_t kind, uint32_t vol, uint64_t id, uint64_t p, int32_t rc, uint64_t steps)
{
    struct cluster_vmsg m;
    memset(&m, 0, sizeof m);
    m.kind = kind;
    m.volume = vol;
    m.epoch = id;
    m.durable = p;
    m.start = kind == CL_VMSG_BACKUP_RESULT ? (uint64_t)(int64_t)rc : 0;
    m.rid = steps;
    cbackup_on_vmsg(from, &m);
}

static void begin(const char *name)
{
    cur = name;
    printf("%s\n", name);
    cbackup_start();
}

/* ---- the finalizer held right before its MANIFEST ---- */

#ifdef TSDB_TEST_HOOKS
static atomic_int fin_hold, fin_at;
static void fin_wait(void)
{
    atomic_store(&fin_at, 1);
    while (atomic_load(&fin_hold))
        usleep(1000);
}
#endif

/* ---- cases ---- */

/* The operator's abort is taken by a new Raft leader before its first duty round adopted the running backup, and commits
 * late. Adopting the backup must not forget the abort: all volumes are copied (here: there are none), so the leader would
 * go on to finish it and write a MANIFEST for a backup the operator is told is aborted. */
static void case_abort_before_adopt(const char *dir)
{
    begin("abort_before_adopt");
    fresh_state(0);
    start_backup(100, dir, 0); /* by an earlier leader: this one has no request of its own for it */
    cbackup_admin_abort(7, 0, NULL, 0);
    CHECK(nprops == 1 && nanswers == 0, "abort: %u proposals, %u answers before it commits", nprops, nanswers);
    for (int i = 0; i < 300; i++) { /* ample for a scan and a finish of nothing: without the fix DONE is proposed in ms */
        usleep(1000);
        tick(MS);
    }
    CHECK(!has_manifest(dir, 100), "a MANIFEST was written for backup 100 after `backup abort` was taken");
    CHECK(nprops == 1, "%u proposals beside the abort", nprops - 1);
    commit();
    CHECK(answer.conn == 7 && answer.rc == 0, "the abort was answered %d", (int)answer.rc);
    tick(MS);
    struct cbackup_status st = status();
    CHECK(st.active_id == 0 && st.last_abort_id == 100, "status after the abort: active %" PRIu64 " last abort %" PRIu64,
          st.active_id, st.last_abort_id);
    cbackup_status_free(&st);
    /* and the next backup is not taken for the aborted one */
    start_backup(101, dir, 0);
    CHECK(AWAIT(nprops == 1), "backup 101 after an aborted one does not finish");
    commit();
    CHECK(sm.last_backup_id == 101 && has_manifest(dir, 101), "backup 101 is not complete");
    cbackup_stop();
}

/* The abort is an entry of the former term in the new leader's log, not applied yet: nothing is resumed before it is. */
static void case_abort_in_log(const char *dir)
{
    begin("abort_in_log");
    fresh_state(0);
    start_backup(110, dir, 0);
    cbackup_admin_abort(7, 0, NULL, 0);
    /* this server is elected again, with that entry in its log: the state is still that of term 5 */
    leading = 0;
    cbackup_duty(now_ns);
    term = 7;
    leading = 1;
    for (int i = 0; i < 300; i++) {
        usleep(1000);
        tick(MS);
    }
    CHECK(!has_manifest(dir, 110), "a MANIFEST was written while an abort of the former term stood in the log");
    commit();
    lead(7);
    tick(MS);
    CHECK(sm.backup_id == 0 && nprops == 0 && !has_manifest(dir, 110), "backup 110 went on after its abort");
    cbackup_stop();
}

/* An abort that is lost with its leader's term does not stop the backup for good. */
static void case_abort_lost(const char *dir)
{
    begin("abort_lost");
    fresh_state(0);
    start_backup(120, dir, 0);
    cbackup_admin_abort(7, 0, NULL, 0);
    lose();
    depose();
    lead(9);
    struct cbackup_status st = status();
    CHECK(st.active_id == 120 && st.last_abort_id == 0,
          "status calls the running backup %" PRIu64 " the last aborted one (%" PRIu64 ")", st.active_id, st.last_abort_id);
    cbackup_status_free(&st);
    CHECK(AWAIT(nprops == 1), "the backup whose abort was lost does not go on");
    commit();
    CHECK(sm.last_backup_id == 120 && has_manifest(dir, 120), "backup 120 is not complete");
    /* nor is it called aborted once another backup is the last one */
    tick(MS);
    start_backup(121, dir, 0);
    CHECK(AWAIT(nprops == 1), "backup 121 does not finish");
    commit();
    st = status();
    CHECK(st.last_backup_id == 121 && st.last_abort_id == 0, "last backup %" PRIu64 ", last abort %" PRIu64
          " (a complete backup)", st.last_backup_id, st.last_abort_id);
    cbackup_status_free(&st);
    cbackup_stop();
}

#ifdef TSDB_TEST_HOOKS
/* A server that stops leading while its finalizer runs writes no MANIFEST any more: the next leader may have been told to
 * abort. Elected again meanwhile, it refuses an abort until that finalizer has ended. */
static void case_deposed_finalizer(const char *dir)
{
    begin("deposed_finalizer");
    fresh_state(0);
    cbackup_test_pre_manifest = fin_wait;
    atomic_store(&fin_at, 0);
    atomic_store(&fin_hold, 1);
    start_backup(130, dir, 0);
    CHECK(AWAIT(atomic_load(&fin_at)), "the finalizer never came to its MANIFEST");
    cbackup_admin_abort(7, 0, NULL, 0);
    CHECK(answer.rc == CLUSTER_ERR_RETRY && nprops == 0, "an abort during the finish was taken (rc %d)", (int)answer.rc);
    depose();
    lead(11);
    tick(MS); /* adopts the backup again */
    cbackup_admin_abort(8, 0, NULL, 0);
    CHECK(answer.conn == 8 && answer.rc == CLUSTER_ERR_RETRY && nprops == 0,
          "elected again while the old finalizer runs: an abort was taken (rc %d, %u proposals)", (int)answer.rc, nprops);
    depose();
    atomic_store(&fin_hold, 0);
    usleep(1000);
    /* the finalizer ends and hands its result over; a file list of the target shows what it did */
    for (int i = 0; i < 300; i++) {
        usleep(1000);
        tick(MS);
    }
    CHECK(!has_manifest(dir, 130), "a deposed Raft leader wrote the MANIFEST of backup 130");
    /* the leader of now finishes it */
    lead(13);
    CHECK(AWAIT(nprops == 1), "backup 130 does not finish under the next leader");
    commit();
    CHECK(sm.last_backup_id == 130 && has_manifest(dir, 130), "backup 130 is not complete");
    cbackup_test_pre_manifest = NULL;
    cbackup_stop();
}
#endif

#ifdef TSDB_TEST_HOOKS
/* The same with one change of the role and no duty between it and the finalizer's last look (the duty comes every 100 ms,
 * and the next leader can take an abort before that). */
static void case_deposed_at_once(const char *dir)
{
    begin("deposed_at_once");
    fresh_state(0);
    cbackup_test_pre_manifest = fin_wait;
    atomic_store(&fin_at, 0);
    atomic_store(&fin_hold, 1);
    start_backup(132, dir, 0);
    CHECK(AWAIT(atomic_load(&fin_at)), "the finalizer never came to its MANIFEST");
    depose_role();
    atomic_store(&fin_hold, 0);
    cbackup_stop(); /* joins the finalizer: it has made up its mind */
    CHECK(!has_manifest(dir, 132), "a server that had just stopped leading wrote the MANIFEST of backup 132");
    cbackup_test_pre_manifest = NULL;
}

/* The leadership goes between the MANIFEST and the duty that takes the finalizer's result: the server knows all the same
 * that it wrote it, and refuses an abort when it leads again. */
static void case_manifest_then_deposed(const char *dir)
{
    begin("manifest_then_deposed");
    fresh_state(0);
    cbackup_test_pre_manifest = fin_wait;
    atomic_store(&fin_at, 0);
    atomic_store(&fin_hold, 1);
    start_backup(133, dir, 0);
    CHECK(AWAIT(atomic_load(&fin_at)), "the finalizer never came to its MANIFEST");
    atomic_store(&fin_hold, 0);
    for (int i = 0; i < 30000 && !has_manifest(dir, 133); i++) /* no duty meanwhile */
        usleep(1000);
    CHECK(has_manifest(dir, 133), "no MANIFEST of backup 133");
    depose_role();
    for (int i = 0; i < 300; i++) { /* a follower's duties take the result */
        usleep(1000);
        tick(MS);
    }
    lead(17);
    cbackup_admin_abort(9, 0, NULL, 0); /* before any duty of the new term */
    CHECK(answer.conn == 9 && answer.rc == CLUSTER_ERR_RETRY && nprops == 0,
          "an abort of a backup whose MANIFEST this server wrote was taken (rc %d, %u proposals)", (int)answer.rc, nprops);
    cbackup_test_pre_manifest = NULL;
    CHECK(AWAIT(nprops == 1), "backup 133 does not finish after the change of term");
    commit();
    CHECK(sm.last_backup_id == 133, "backup 133 is not complete");
    cbackup_stop();
}
#endif

/* A leader that has written MANIFEST, lost its BACKUP_DONE with its term and leads again refuses an abort also before it has
 * adopted the backup again: the backup is complete on the target. */
static void case_abort_after_manifest(const char *dir)
{
    begin("abort_after_manifest");
    fresh_state(0);
    start_backup(135, dir, 0);
    CHECK(AWAIT(nprops == 1), "backup 135 does not finish");
    CHECK(has_manifest(dir, 135), "BACKUP_DONE was proposed without a MANIFEST");
    lose();
    depose();
    lead(15);
    cbackup_admin_abort(9, 0, NULL, 0); /* before any duty */
    CHECK(answer.conn == 9 && answer.rc == CLUSTER_ERR_RETRY && nprops == 0,
          "an abort of a backup whose MANIFEST this server wrote was taken (rc %d, %u proposals)", (int)answer.rc, nprops);
    CHECK(AWAIT(nprops == 1), "backup 135 does not finish after the change of term");
    commit();
    CHECK(sm.last_backup_id == 135, "backup 135 is not complete");
    cbackup_stop();
}

static const struct cluster_volcmd *last_cmd(uint32_t *to)
{
    if (!ncmds)
        return NULL;
    *to = cmds[ncmds - 1].to;
    return &cmds[ncmds - 1].c;
}

/* The files of volume 1 were swept between two Raft leaders. Node 2 and node 3 may both hold a cached "copied" of before:
 * whichever gets the volume, at whatever attempt, must be told to copy again. */
static void case_fresh_every_attempt(const char *dir)
{
    begin("fresh_every_attempt");
    fresh_state(1);
    start_backup(140, dir, 1);
    CHECK(AWAIT(ncmds == 1), "volume 1 was not dispatched");
    uint32_t to = 0, node = 0;
    const struct cluster_volcmd *c = last_cmd(&to);
    CHECK(c && to == 2 && (c->arg & CL_VOLCMD_BACKUP_FRESH), "the first command after the scan does not say copy again");

    /* its answer to the former Raft leader is still on its way: not a result of this command */
    vmsg(2, CL_VMSG_BACKUP_RESULT, 1, 140, 0, 0, 4711);
    CHECK(vol_state(1, &node) == CBACKUP_VOL_COPYING && node == 2, "a \"copied\" of before the scan was believed");
    tick(2 * SEC + MS);
    c = last_cmd(&to);
    CHECK(ncmds == 2 && to == 2 && (c->arg & CL_VOLCMD_BACKUP_FRESH), "the command sent again (no PIN yet) lost the bit");

    /* node 2 starts over: from here on "copied" is true, and a command that said "again" once more would undo it */
    vmsg(2, CL_VMSG_BACKUP_PIN, 1, 140, 50, 0, 1);
    commit();
    tick(2 * SEC + MS);
    c = last_cmd(&to);
    CHECK(ncmds == 3 && to == 2 && !(c->arg & CL_VOLCMD_BACKUP_FRESH), "the bit stays after the PIN of the attempt");

    /* it fails, and node 3, which copied the volume for the former leader, leads it now */
    vmsg(2, CL_VMSG_BACKUP_RESULT, 1, 140, 0, TSDB_ERR_IO, 0);
    set_leader(1, 3);
    unsigned n0 = ncmds;
    for (int i = 0; i < 20 && ncmds == n0; i++) {
        tick(SEC);
        commit();
    }
    c = last_cmd(&to);
    CHECK(ncmds > n0 && to == 3, "the second attempt did not go to node 3");
    CHECK(c->arg & CL_VOLCMD_BACKUP_FRESH,
          "the second attempt does not tell node 3 to copy again: it answers from its cache, the files are gone");
    vmsg(3, CL_VMSG_BACKUP_PIN, 1, 140, 60, 0, 1);
    commit();
    vmsg(3, CL_VMSG_BACKUP_RESULT, 1, 140, 0, 0, 4711);
    CHECK(vol_state(1, NULL) == CBACKUP_VOL_DONE, "the result after the PIN was not taken");
    lose();
    cbackup_stop();
}

/* A replayed PIN takes a pending volume only from the volume's leader of now and only when no unpin is owed: a worker that
 * was replaced (stuck, or no longer the writer) must not get it back while the new leader's turn is still to come. */
static void case_pin_adoption(const char *dir)
{
    begin("pin_adoption");
    fresh_state(2);
    start_backup(150, dir, 2);
    /* node 2 leads both and copies one at a time: volume 1 runs, volume 2 waits */
    CHECK(AWAIT(ncmds == 1), "nothing was dispatched");
    uint32_t to = 0, node = 0;
    const struct cluster_volcmd *c = last_cmd(&to);
    CHECK(c->volume == 1 && vol_state(2, NULL) == CBACKUP_VOL_PENDING, "volume 2 does not wait for volume 1");
    vmsg(2, CL_VMSG_BACKUP_PIN, 1, 150, 50, 0, 1);
    commit();

    /* volume 2 is pending, no unpin owed: node 3 does not lead it */
    vmsg(3, CL_VMSG_BACKUP_PIN, 2, 150, 10, 0, 1);
    CHECK(vol_state(2, NULL) == CBACKUP_VOL_PENDING, "the PIN of a node that does not lead the volume took it");
    CHECK(nprops == 0, "a pin of that node was proposed");
    /* the volume's leader may announce itself (it copies for the former Raft leader) */
    set_leader(2, 3);
    vmsg(3, CL_VMSG_BACKUP_PIN, 2, 150, 20, 0, 1);
    CHECK(vol_state(2, &node) == CBACKUP_VOL_COPYING && node == 3, "the PIN of the volume's leader was not adopted");

    /* volume 1 moves to node 3, node 2's copy stands still for 10 s: replaced, and the unpin is owed */
    set_leader(1, 3);
    for (int i = 0; i < 40 && vol_state(1, NULL) == CBACKUP_VOL_COPYING; i++)
        tick(500 * MS);
    CHECK(vol_state(1, NULL) == CBACKUP_VOL_PENDING, "the silent worker of a moved volume was not replaced");
    /* the old worker wakes up and repeats its PIN; then the volume moves back to it: still owed, still not its */
    vmsg(2, CL_VMSG_BACKUP_PIN, 1, 150, 50, 0, 2);
    CHECK(vol_state(1, NULL) == CBACKUP_VOL_PENDING, "the PIN of the replaced worker took the volume back");
    set_leader(1, 2);
    vmsg(2, CL_VMSG_BACKUP_PIN, 1, 150, 50, 0, 3);
    CHECK(vol_state(1, NULL) == CBACKUP_VOL_PENDING, "a PIN took a volume whose unpin is owed");
    set_leader(1, 3);
    lose();
    cbackup_stop();
}

int main(int argc, char **argv)
{
    const char *scratch = argc > 1 ? argv[1] : "/tmp";
    char root[512], dir[600];
    snprintf(root, sizeof root, "%s/test_cbackup.%d", scratch, (int)getpid());
    if (mkdir(root, 0755) != 0) {
        perror(root);
        return 1;
    }
    meta_init(&sm);
    static const struct {
        const char *name;
        void (*fn)(const char *);
    } cases[] = {
        {"abort_before_adopt", case_abort_before_adopt},
        {"abort_in_log", case_abort_in_log},
        {"abort_lost", case_abort_lost},
        {"abort_after_manifest", case_abort_after_manifest},
#ifdef TSDB_TEST_HOOKS
        {"deposed_finalizer", case_deposed_finalizer},
        {"deposed_at_once", case_deposed_at_once},
        {"manifest_then_deposed", case_manifest_then_deposed},
#endif
        {"fresh_every_attempt", case_fresh_every_attempt},
        {"pin_adoption", case_pin_adoption},
    };
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
        snprintf(dir, sizeof dir, "%s/%s", root, cases[i].name);
        if (mkdir(dir, 0755) != 0) {
            perror(dir);
            return 1;
        }
        cases[i].fn(dir);
    }
    lose();
    meta_free(&sm);
    char cmd[700];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
    if (system(cmd) != 0)
        fprintf(stderr, "could not remove %s\n", root);
    if (fails)
        printf("test_cbackup: %d FAILED\n", fails);
    else
        printf("test_cbackup: ALL PASSED\n");
    return fails != 0;
}

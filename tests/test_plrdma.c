/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The verbs transport (server/plrdma.[ch]) under peerlink, over the fake fabric of tests/plr_fake.h (docs/design-rdma.md
 * §8): two pools (two tsdbd) on one fabric, a connection each, numbers exchanged as rd-upgrade will exchange them
 * (encoded and decoded), the link threads of two peerlinks on the transports with a tests/pl_fake.h pair as each
 * connection's TCP anchor. Every case ends with the pools whole (every slot back, none lost), no queue pair left and no
 * violation of the fake (a buffer posted twice, a slot taken back while the NIC holds it, a queue pair destroyed
 * undrained, numbers that are not the peer's, a SEND without a posted receive).
 *
 * Two hosts on real verbs (--verbs-listen, --verbs-dial, --tcp): below, at "two hosts".
 *
 * Cases: basic (frames both ways, many slots each, small credit windows, so both sides run out of credits with frames
 * queued), pause (a paused link that only PINGs for 10 x dead_ms is not counted dead), storm (an idle link sends no
 * stream of CREDITs), written (a frame posted and then flushed by a failed queue pair is WRITTEN), qperr (a send that
 * fails mid-stream ends the connection on both sides; the next connection carries on), pool (memlock, a failed
 * registration, a pool with room for two connections, the bounds of the slots), ep (the endpoint's encoding), asym
 * (two pools with other slot sizes, data and control slots: the peer's numbers rule what is sent), anchor (a byte on
 * the anchor ends the connection on both sides), wakeup (with PINGs far apart, a completion that lands between a poll
 * of the CQ and the arm must not wait for the next timer), errors (a device, a queue pair and its connect that fail;
 * a drain that never finishes keeps its slots out of the pool). The rigs' fabric flushes a failed queue pair
 * asynchronously, one work request per queue and tick, as an HCA does. gorestart, gofail and peerlook: what a dialer
 * on RDMA counts when its acceptor ends (a restart never, a failed upgrade always), which the anchor decides before the
 * acceptor's drain.
 *
 * --mutant NAME plants a bug of plrdma.h's list; each must fail this test.
 */
#include <arpa/inet.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "compat.h"
#include "compat_triple.h"
#include "peerlink.h"
#include "plcheck.h"
#include "tsdb_crypto.h"
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-function" /* test_peerlink uses the rest of the fake */
#include "pl_fake.h"
#pragma GCC diagnostic pop
#include "plr_fake.h"
#include "plrdma.h"

static int failures;
#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "%s:%d: FAILED: %s\n", __FILE__, __LINE__, #cond);                                         \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static int quick;

static uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull;
}

#define WAIT_FOR(cond, ms)                                                                                             \
    ({                                                                                                                 \
        uint64_t t_end_ = now_ms() + (ms);                                                                             \
        int ok_ = 0;                                                                                                   \
        while (!(ok_ = !!(cond)) && now_ms() < t_end_)                                                                 \
            usleep(2000);                                                                                              \
        ok_;                                                                                                           \
    })

static const uint8_t SECRET[32] = "plrdma test secret 0123456789ab";

struct node {
    uint32_t id;
    struct peerlink *pl;
    _Atomic uint64_t in, next, bad;
    _Atomic int ups, downs, written, unwritten, sent_gen2;
    _Atomic uint64_t sent_token;
    /* two hosts (--verbs-listen, --verbs-dial): the bench's phase as its frames say it */
    _Atomic int bench, ended;
    _Atomic uint64_t bn, bsize, bdone, replied;
    uint64_t b_t0, b_t1, b_cpu0, b_cpu1; /* the receiver's: written by the link thread before bdone moves */
    uint64_t r_ns, r_cpu;                /* the sender's copy of the receiver's, before replied moves */
};

static void fill(uint8_t *b, size_t len, uint64_t i)
{
    uint64_t x = i * 0x9e3779b97f4a7c15ull + len;
    memcpy(b, &i, 8);
    for (size_t k = 8; k < len; k++) {
        x = x * 6364136223846793005ull + 1442695040888963407ull;
        b[k] = (uint8_t)(x >> 56);
    }
}

static void hosts_frame(struct node *nd, uint8_t type, const uint8_t *p, size_t n);

static void on_frame(void *arg, struct plink *l, uint8_t type, const uint8_t *p, size_t n)
{
    struct node *nd = arg;
    (void)l;
    if (type >= 2 && type <= 4) {
        hosts_frame(nd, type, p, n);
        return;
    }
    if (type == 1 && atomic_load(&nd->bench)) {
        hosts_frame(nd, type, p, n);
        return;
    }
    if (type != 1 || n < 8) {
        atomic_fetch_add(&nd->bad, 1);
        return;
    }
    uint64_t i;
    memcpy(&i, p, 8);
    uint8_t *want = malloc(n);
    fill(want, n, i);
    if (i != atomic_load(&nd->next) || memcmp(want, p, n) != 0)
        atomic_fetch_add(&nd->bad, 1);
    free(want);
    atomic_store(&nd->next, i + 1);
    atomic_fetch_add(&nd->in, 1);
}

static void on_link(void *arg, struct plink *l, int up)
{
    struct node *nd = arg;
    (void)l;
    atomic_fetch_add(up ? &nd->ups : &nd->downs, 1);
}

static void on_sent(void *arg, struct plink *l, uint64_t token, uint64_t gen, int written)
{
    struct node *nd = arg;
    (void)l;
    if (gen >= 2)
        atomic_fetch_add(&nd->sent_gen2, 1);
    atomic_fetch_add(written ? &nd->written : &nd->unwritten, 1);
    atomic_store(&nd->sent_token, token * 2 + (uint64_t)!!written);
}

static struct node *node_new(uint32_t id, uint32_t ping_ms, uint32_t dead_ms)
{
    struct node *nd = calloc(1, sizeof *nd);
    nd->id = id;
    struct pl_cfg c;
    memset(&c, 0, sizeof c);
    c.self.id = id;
    memset(c.self.uuid, 0x5a, 16);
    memset(c.self.ident, 0xB0 + (int)id, 16);
    c.secret = SECRET;
    c.secret_len = 32;
    c.arg = nd;
    c.on_link = on_link;
    c.on_frame = on_frame;
    c.on_sent = on_sent;
    c.ping_ms = ping_ms;
    c.dead_ms = dead_ms;
    c.backoff_min_ms = 20;
    c.backoff_max_ms = 200;
    nd->pl = peerlink_new(&c);
    if (!nd->pl) {
        fprintf(stderr, "peerlink_new failed\n");
        exit(2);
    }
    return nd;
}

/* ------------------------------------------------------------------------------------------------- a rig */

struct rig {
    struct pfk_fab *f;
    struct plr_pool *pa, *pb;
    struct node *a, *b;
    struct plf_pair *anchor;
    struct pl_transport *ta, *tb;
    struct pl_transport *xa, *xb; /* the anchor's ends, which ta and tb own */
    uint32_t qa, qb; /* the queue pairs' numbers */
};

static _Atomic int early_frees; /* slots the pools took back while the fake's NIC held them */

static void on_free(void *arg, const void *slot, size_t n)
{
    if (pfk_owned(arg, slot, n)) {
        fprintf(stderr, "plr_fake: VIOLATION: a slot back in the pool while a work request holds it\n");
        atomic_fetch_add(&early_frees, 1);
    }
}

static struct plr_pool_cfg small_cfg(void)
{
    struct plr_pool_cfg c = PLR_POOL_CFG_DEFAULT;
    c.pool_bytes = 1 << 20;
    c.slot = 4096;
    c.data_slots = 4;
    c.ctl_slots = 4;
    c.send_slots = 8;
    c.rnr_retry = 0;
    return c;
}

/* cb: b's configuration (NULL: a's) */
static void pools_open(struct rig *r, const struct plr_pool_cfg *cb)
{
    char err[256];
    struct plr_pool_cfg c = small_cfg();
    r->f = pfk_new();
    r->f->slow_flush = 1;
    r->pa = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    r->pb = plr_pool_open(&pfk_ops, cb ? cb : &c, err, sizeof err);
    if (!r->pa || !r->pb) {
        fprintf(stderr, "pool: %s\n", err);
        exit(2);
    }
    plr_pool_test_on_free(r->pa, on_free, r->f);
    plr_pool_test_on_free(r->pb, on_free, r->f);
}

/* a connection of (a, b, LOG) on the fabric, as an upgrade would make it: endpoints through their encoding */
static void attach(struct rig *r)
{
    char err[256];
    struct plr_conn *ca = plr_conn_new(r->pa, err, sizeof err), *cb = ca ? plr_conn_new(r->pb, err, sizeof err) : NULL;
    if (!ca || !cb) {
        fprintf(stderr, "conn: %s\n", err);
        exit(2);
    }
    struct plr_ep ea, eb, da, db;
    uint8_t wa[PLR_EP_LEN], wb[PLR_EP_LEN];
    plr_conn_ep(ca, &ea);
    plr_conn_ep(cb, &eb);
    plr_ep_encode(&ea, wa);
    plr_ep_encode(&eb, wb);
    CHECK(plr_ep_decode(&da, wa, sizeof wa) == 0 && plr_ep_decode(&db, wb, sizeof wb) == 0);
    r->qa = ea.qpn;
    r->qb = eb.qpn;
    CHECK(plr_conn_start(cb, &da, err, sizeof err) == 0);
    CHECK(plr_conn_start(ca, &db, err, sizeof err) == 0);
    struct pl_transport *xa, *xb;
    r->anchor = plf_new(65536, &xa, &xb);
    r->xa = xa;
    r->xb = xb;
    r->ta = plr_conn_transport(ca, xa);
    r->tb = plr_conn_transport(cb, xb);
    int up_a = atomic_load(&r->a->ups), up_b = atomic_load(&r->b->ups);
    CHECK(peerlink_test_attach(r->a->pl, r->b->id, PL_KIND_LOG, 0, (const uint8_t *)"rdma", 4, r->ta) == 0);
    CHECK(peerlink_test_attach(r->b->pl, r->a->id, PL_KIND_LOG, 1, (const uint8_t *)"rdma", 4, r->tb) == 0);
    CHECK(WAIT_FOR(atomic_load(&r->a->ups) > up_a && atomic_load(&r->b->ups) > up_b, 3000));
}

static void rig_up_cfg(struct rig *r, uint32_t ping_ms, uint32_t dead_ms, const struct plr_pool_cfg *cb)
{
    memset(r, 0, sizeof *r);
    pools_open(r, cb);
    r->a = node_new(1, ping_ms, dead_ms);
    r->b = node_new(2, ping_ms, dead_ms);
    attach(r);
}

static void rig_up(struct rig *r, uint32_t ping_ms, uint32_t dead_ms) { rig_up_cfg(r, ping_ms, dead_ms, NULL); }

/* both peerlinks closed (every connection drained), then the end checks */
static void rig_down(struct rig *r, const char *name)
{
    peerlink_free(r->b->pl);
    peerlink_free(r->a->pl);
    struct plr_pool_stats sa, sb;
    plr_pool_stats(r->pa, &sa);
    plr_pool_stats(r->pb, &sb);
    int qps = pfk_live_qps(r->f), v = atomic_load(&r->f->violations), ef = atomic_load(&early_frees);
    printf("  %s: pools %u/%u and %u/%u free, lost %u %u, conns %u %u, queue pairs left %d, violations %d + %d, "
           "RNR %ld\n",
           name, (unsigned)sa.free, (unsigned)sa.slots, (unsigned)sb.free, (unsigned)sb.slots, (unsigned)sa.lost,
           (unsigned)sb.lost, (unsigned)sa.conns, (unsigned)sb.conns, qps, v, ef, r->f->rnr);
    CHECK(sa.free == sa.slots && sb.free == sb.slots && sa.lost == 0 && sb.lost == 0);
    CHECK(sa.conns == 0 && sb.conns == 0 && qps == 0);
    CHECK(v == 0 && ef == 0);
    plr_pool_close(r->pa);
    plr_pool_close(r->pb);
    pfk_free(r->f);
    if (r->anchor)
        plf_put(r->anchor);
    free(r->a);
    free(r->b);
    atomic_store(&early_frees, 0);
}

static struct plink *link_of(struct node *nd, uint32_t peer)
{
    struct plink *l = NULL;
    WAIT_FOR((l = peerlink_find(nd->pl, peer, PL_KIND_LOG)) != NULL && plink_up(l), 3000);
    return l;
}

static void send_frames(struct plink *l, uint64_t *next, int n, uint64_t *rs)
{
    for (int i = 0; i < n; i++) {
        *rs ^= *rs << 13, *rs ^= *rs >> 7, *rs ^= *rs << 17;
        size_t len = 8 + *rs % 9000;
        if (i % 61 == 0)
            len = 8 + 200000; /* fifty slots of it */
        uint8_t *b = malloc(len);
        fill(b, len, (*next)++);
        int rc = plink_send(l, 1, b, len, 5000);
        free(b);
        CHECK(rc == PL_OK);
        if (rc != PL_OK)
            return; /* one line is enough: the link is gone or held back for good */
    }
}

/* ------------------------------------------------------------------------------------------------- cases */

static void test_basic(void)
{
    struct rig r;
    rig_up(&r, 100, 2000);
    struct plink *la = link_of(r.a, 2), *lb = link_of(r.b, 1);
    CHECK(la && lb);
    if (la && lb) {
        int n = quick ? 300 : 1500;
        uint64_t na = 0, nb = 0, s1 = 7, s2 = 11;
        send_frames(la, &na, n, &s1); /* both ways at once: both sides run out of credits with frames queued */
        send_frames(lb, &nb, n, &s2);
        CHECK(WAIT_FOR(atomic_load(&r.a->in) == (uint64_t)n && atomic_load(&r.b->in) == (uint64_t)n, 20000));
        struct plr_conn_stats sa, sb;
        plr_conn_stats(r.ta, &sa);
        plr_conn_stats(r.tb, &sb);
        printf("  basic: %" PRIu64 " and %" PRIu64 " frames in, bad %" PRIu64 " %" PRIu64 ", downs %d %d; messages out "
               "%" PRIu64 " %" PRIu64 ", credits out %" PRIu64 " %" PRIu64 ", stalls %" PRIu64 " %" PRIu64 "\n",
               atomic_load(&r.a->in), atomic_load(&r.b->in), atomic_load(&r.a->bad), atomic_load(&r.b->bad),
               atomic_load(&r.a->downs), atomic_load(&r.b->downs), sa.msgs_out, sb.msgs_out, sa.credit_out,
               sb.credit_out, sa.stalls, sb.stalls);
        CHECK(atomic_load(&r.a->bad) == 0 && atomic_load(&r.b->bad) == 0);
        CHECK(atomic_load(&r.a->downs) == 0 && atomic_load(&r.b->downs) == 0);
        CHECK(sa.stalls > 0 && sb.stalls > 0); /* the windows were small enough to be used up */
    }
    rig_down(&r, "basic");
}

/* A pool closed under its connections stays: they go on, and the close after them works (TSan: a server that stopped beside
 * a hung disk closed the pools and left the links' threads to hand slots back into freed memory). */
static void test_poolbusy(void)
{
    struct rig r;
    rig_up(&r, 100, 2000);
    struct plink *la = link_of(r.a, 2), *lb = link_of(r.b, 1);
    CHECK(la && lb);
    plr_pool_close(r.pa);
    plr_pool_close(r.pb);
    if (la && lb) {
        uint64_t na = 0, nb = 0, s1 = 7, s2 = 11;
        send_frames(la, &na, 100, &s1);
        send_frames(lb, &nb, 100, &s2);
        CHECK(WAIT_FOR(atomic_load(&r.a->in) == 100 && atomic_load(&r.b->in) == 100, 20000));
        CHECK(atomic_load(&r.a->bad) == 0 && atomic_load(&r.b->bad) == 0);
    }
    rig_down(&r, "poolbusy"); /* closes the pools for good */
    printf("  poolbusy: ok\n");
}

/* b reads nothing; a sends until held back. For 10 x dead_ms neither side counts the other dead: b PINGs on data
 * credits a returns by CREDIT, on control credits b posts again although paused. Then everything arrives. */
static void test_pause(void)
{
    struct rig r;
    uint32_t dead = 200;
    rig_up(&r, 40, dead);
    struct plink *la = link_of(r.a, 2), *lb = link_of(r.b, 1);
    CHECK(la && lb);
    if (la && lb) {
        plink_pause(lb, 1);
        uint64_t next = 0, rs = 5;
        int n = 40;
        send_frames(la, &next, n, &rs);
        usleep(10 * dead * 1000);
        struct plr_conn_stats sa, sb;
        plr_conn_stats(r.ta, &sa);
        plr_conn_stats(r.tb, &sb);
        printf("  pause: after %u ms paused: downs %d %d, frames in %" PRIu64 ", credits out %" PRIu64 " %" PRIu64
               ", stalls of a %" PRIu64 "\n",
               10 * dead, atomic_load(&r.a->downs), atomic_load(&r.b->downs), atomic_load(&r.b->in), sa.credit_out,
               sb.credit_out, sa.stalls);
        CHECK(atomic_load(&r.a->downs) == 0 && atomic_load(&r.b->downs) == 0);
        CHECK(sa.credit_out > 4); /* more CREDITs than control slots: they were posted again while paused */
        plink_pause(lb, 0);
        CHECK(WAIT_FOR(atomic_load(&r.b->in) == (uint64_t)n, 10000));
        CHECK(atomic_load(&r.b->bad) == 0);
    }
    rig_down(&r, "pause");
}

/* after traffic, an idle link: CREDITs only where data credits were owed, never a stream of them */
static void test_storm(void)
{
    struct rig r;
    rig_up(&r, 50, 2000);
    struct plink *la = link_of(r.a, 2);
    CHECK(la != NULL);
    if (la) {
        uint64_t next = 0, rs = 3;
        send_frames(la, &next, 50, &rs);
        CHECK(WAIT_FOR(atomic_load(&r.b->in) == 50, 10000));
        usleep(300000);
        struct plr_conn_stats a0, b0, a1, b1;
        plr_conn_stats(r.ta, &a0);
        plr_conn_stats(r.tb, &b0);
        usleep(1000000);
        plr_conn_stats(r.ta, &a1);
        plr_conn_stats(r.tb, &b1);
        uint64_t d = a1.credit_out - a0.credit_out + b1.credit_out - b0.credit_out;
        printf("  storm: CREDITs in an idle second %" PRIu64 " (PINGs every 50 ms)\n", d);
        CHECK(d <= 100);
    }
    rig_down(&r, "storm");
}

/* a frame posted while the NIC is held, then the queue pair fails: its sends are flushed, and it is WRITTEN (D5) */
static void test_written(void)
{
    struct rig r;
    rig_up(&r, 100, 2000);
    struct plink *la = link_of(r.a, 2);
    CHECK(la != NULL);
    if (la) {
        uint64_t next = 0, rs = 1;
        send_frames(la, &next, 5, &rs);
        CHECK(WAIT_FOR(atomic_load(&r.b->in) == 5, 5000));
        /* every data credit back before the NIC is held: else b's CREDIT may be what the hold keeps, the frame stays
         * in peerlink's buffer, and NEVER_WRITTEN would be right */
        struct plr_conn_stats s0;
        CHECK(WAIT_FOR((plr_conn_stats(r.ta, &s0), s0.credits == small_cfg().data_slots), 3000));
        atomic_store(&r.f->hold, 1);
        uint8_t b[300];
        fill(b, sizeof b, next++);
        int downs = atomic_load(&r.a->downs);
        plr_conn_stats(r.ta, &s0);
        CHECK(plink_sendv(la, 0, 1, NULL, 0, b, sizeof b, 1000, 1, 77, 0) == PL_OK);
        /* the frame itself taken by the transport (a CREDIT or a PING posted meanwhile carries fewer bytes) */
        struct plr_conn_stats s1;
        CHECK(WAIT_FOR((plr_conn_stats(r.ta, &s1), s1.bytes_out >= s0.bytes_out + sizeof b), 3000));
        CHECK(pfk_sq_posted(r.f, r.qa) > 0);
        pfk_fail_qp(r.f, r.qa);
        atomic_store(&r.f->hold, 0);
        CHECK(WAIT_FOR(atomic_load(&r.a->sent_token) / 2 == 77, 5000));
        uint64_t st = atomic_load(&r.a->sent_token);
        printf("  written: a frame posted, then flushed: on_sent %s, downs of a %d\n",
               st / 2 != 77 ? "never" : st & 1 ? "WRITTEN" : "NEVER_WRITTEN", atomic_load(&r.a->downs) - downs);
        CHECK(st == 77 * 2 + 1);
        CHECK(WAIT_FOR(atomic_load(&r.a->downs) > downs && atomic_load(&r.b->downs) > 0, 3000));
    }
    rig_down(&r, "written");
}

/* the 40th send after now fails mid-stream: both sides go down (the anchor's end tells the other), and a new
 * connection carries on from there */
static void test_qperr(void)
{
    struct rig r;
    rig_up(&r, 100, 2000);
    struct plink *la = link_of(r.a, 2);
    CHECK(la != NULL);
    if (la) {
        pthread_mutex_lock(&r.f->mu);
        r.f->err_send_at = r.f->sends + 40;
        pthread_mutex_unlock(&r.f->mu);
        uint64_t next = 0, rs = 9;
        for (int i = 0; i < 30; i++) { /* until the link goes: PL_E_DOWN or a full queue afterwards */
            uint8_t *b = malloc(20000);
            fill(b, 20000, next);
            if (plink_send(la, 1, b, 20000, 200) == PL_OK)
                next++;
            free(b);
        }
        (void)rs;
        CHECK(WAIT_FOR(atomic_load(&r.a->downs) > 0 && atomic_load(&r.b->downs) > 0, 5000));
        uint64_t got = atomic_load(&r.b->in);
        printf("  qperr: down on both sides after a failed send; %" PRIu64 " frames arrived of %" PRIu64
               " queued, bad %" PRIu64 "\n",
               got, next, atomic_load(&r.b->bad));
        CHECK(atomic_load(&r.b->bad) == 0);
        /* the next connection (the redial upgrades again): the frames after the last one that arrived */
        WAIT_FOR(0, 100);
        plf_put(r.anchor);
        attach(&r);
        la = link_of(r.a, 2);
        CHECK(la != NULL);
        if (la) {
            atomic_store(&r.b->next, got);
            uint64_t n2 = got, s = 4;
            send_frames(la, &n2, 100, &s);
            CHECK(WAIT_FOR(atomic_load(&r.b->in) == got + 100, 10000));
            CHECK(atomic_load(&r.b->bad) == 0);
        }
    }
    rig_down(&r, "qperr");
}

/* b's pool has smaller slots, more data and more control slots than a's: each side sends what the peer's numbers allow
 * (a message no longer than the peer's slot, as many DATA as the peer has data slots), both ways, then an idle link */
static void test_asym(void)
{
    struct plr_pool_cfg cb = small_cfg();
    cb.slot = 2048;
    cb.data_slots = 6;
    cb.ctl_slots = 5;
    struct rig r;
    rig_up_cfg(&r, 50, 2000, &cb);
    struct plink *la = link_of(r.a, 2), *lb = link_of(r.b, 1);
    CHECK(la && lb);
    if (la && lb) {
        int n = quick ? 200 : 800;
        uint64_t na = 0, nb = 0, s1 = 17, s2 = 19;
        send_frames(la, &na, n, &s1);
        send_frames(lb, &nb, n, &s2);
        CHECK(WAIT_FOR(atomic_load(&r.a->in) == (uint64_t)n && atomic_load(&r.b->in) == (uint64_t)n, 20000));
        usleep(300000);
        struct plr_conn_stats a0, b0, a1, b1;
        plr_conn_stats(r.ta, &a0);
        plr_conn_stats(r.tb, &b0);
        usleep(1000000);
        plr_conn_stats(r.ta, &a1);
        plr_conn_stats(r.tb, &b1);
        uint64_t d = a1.credit_out - a0.credit_out + b1.credit_out - b0.credit_out;
        printf("  asym: %" PRIu64 " and %" PRIu64 " frames in, bad %" PRIu64 " %" PRIu64 ", downs %d %d, credits held "
               "%" PRIu64 " %" PRIu64 ", CREDITs in an idle second %" PRIu64 "\n",
               atomic_load(&r.a->in), atomic_load(&r.b->in), atomic_load(&r.a->bad), atomic_load(&r.b->bad),
               atomic_load(&r.a->downs), atomic_load(&r.b->downs), a1.credits, b1.credits, d);
        CHECK(atomic_load(&r.a->bad) == 0 && atomic_load(&r.b->bad) == 0);
        CHECK(atomic_load(&r.a->downs) == 0 && atomic_load(&r.b->downs) == 0);
        CHECK(a1.credits == cb.data_slots && b1.credits == small_cfg().data_slots); /* each the peer's data slots */
        CHECK(d <= 100);
    }
    rig_down(&r, "asym");
}

/* a byte on the anchor (which carries none once the link is on RDMA) ends the connection on both sides */
static void test_anchor(void)
{
    struct rig r;
    rig_up(&r, 100, 2000);
    struct plink *la = link_of(r.a, 2);
    CHECK(la != NULL);
    if (la) {
        int da = atomic_load(&r.a->downs), db = atomic_load(&r.b->downs);
        /* on a's end of the anchor: the byte arrives at b's */
        struct iovec v = {(void *)"x", 1};
        CHECK(r.xa->ops->writev(r.xa, &v, 1) == 1);
        CHECK(WAIT_FOR(atomic_load(&r.b->downs) > db && atomic_load(&r.a->downs) > da, 3000));
        printf("  anchor: a byte on the anchor: downs of a %d, of b %d\n", atomic_load(&r.a->downs) - da,
               atomic_load(&r.b->downs) - db);
    }
    rig_down(&r, "anchor");
}

/* PINGs 10 s apart: nothing but a completion's event wakes the link threads. Frames of two messages each, and every
 * completion made while its queue pair is not armed shows only at the arm, without an event (the fake's arm_race): the
 * second message of a frame lands that way, and poll_fds must look once more after arming or it waits for a timer. */
static void test_wakeup(void)
{
    struct rig r;
    rig_up(&r, 10000, 60000);
    struct plink *la = link_of(r.a, 2);
    CHECK(la != NULL);
    if (la) {
        pthread_mutex_lock(&r.f->mu);
        r.f->arm_race = 1;
        pthread_mutex_unlock(&r.f->mu);
        uint64_t next = 0, worst = 0;
        int n = quick ? 60 : 200, late = 0;
        for (int i = 0; i < n && !late; i++) {
            uint8_t b[6000]; /* two messages of a 4 KiB slot */
            fill(b, sizeof b, next++);
            uint64_t t0 = now_ms();
            CHECK(plink_send(la, 1, b, sizeof b, 5000) == PL_OK);
            if (!WAIT_FOR(atomic_load(&r.b->in) == next, 3000))
                late = 1;
            uint64_t dt = now_ms() - t0;
            worst = dt > worst ? dt : worst;
            usleep(2000);
        }
        printf("  wakeup: %" PRIu64 " single frames, the slowest delivered in %" PRIu64 " ms%s\n", next, worst,
               late ? " (one waited for a timer: a lost wakeup)" : "");
        CHECK(!late);
        pthread_mutex_lock(&r.f->mu);
        r.f->arm_race = 0;
        pthread_mutex_unlock(&r.f->mu);
    }
    rig_down(&r, "wakeup");
}

/* the error paths of a connection's setup, and a drain that never finishes */
static void test_errors(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg c = small_cfg();
    f->fail_dev = 1;
    struct plr_pool *p = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    printf("  errors: no device: %s\n", p ? "opened" : err);
    CHECK(!p);
    if (p)
        plr_pool_close(p);
    f->fail_dev = 0;
    p = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    CHECK(p != NULL);
    if (!p) {
        pfk_free(f);
        return;
    }
    struct plr_pool_stats st;
    /* no queue pair: the slots the connection took go back */
    f->fail_qp_new = 1;
    struct plr_conn *x = plr_conn_new(p, err, sizeof err);
    printf("  errors: no queue pair: %s\n", x ? "made" : err);
    CHECK(!x);
    f->fail_qp_new = 0;
    plr_pool_stats(p, &st);
    CHECK(st.free == st.slots && st.conns == 0 && pfk_live_qps(f) == 0);
    /* the connect fails: the caller frees a queue pair that never reached RTS */
    x = plr_conn_new(p, err, sizeof err);
    struct plr_conn *y = x ? plr_conn_new(p, err, sizeof err) : NULL;
    CHECK(x && y);
    if (x && y) {
        struct plr_ep ex, ey;
        plr_conn_ep(x, &ex);
        plr_conn_ep(y, &ey);
        f->fail_rts = 1;
        int rc = plr_conn_start(x, &ey, err, sizeof err);
        printf("  errors: the connect refused: %s\n", rc ? err : "connected");
        CHECK(rc < 0);
        f->fail_rts = 0;
        plr_conn_free(x);
        plr_conn_free(y);
        plr_pool_stats(p, &st);
        CHECK(st.free == st.slots && st.lost == 0 && st.conns == 0 && pfk_live_qps(f) == 0);
    }
    /* a drain that never finishes: the queue pair goes, its slots stay out of the pool for good */
    x = plr_conn_new(p, err, sizeof err);
    CHECK(x != NULL);
    if (x) {
        int d0 = plrdma_drain_ms;
        plrdma_drain_ms = 200;
        pthread_mutex_lock(&f->mu);
        f->no_flush = 1;
        pthread_mutex_unlock(&f->mu);
        plr_conn_free(x);
        plrdma_drain_ms = d0;
        pthread_mutex_lock(&f->mu);
        f->no_flush = 0;
        pthread_mutex_unlock(&f->mu);
        uint32_t per = c.data_slots + c.ctl_slots + c.send_slots;
        plr_pool_stats(p, &st);
        printf("  errors: a drain that never finished: %u slots lost, %u/%u free, queue pairs left %d\n",
               (unsigned)st.lost, (unsigned)st.free, (unsigned)st.slots, pfk_live_qps(f));
        CHECK(st.lost == per && st.free == st.slots - per && st.conns == 0 && pfk_live_qps(f) == 0);
    }
    plr_pool_close(p);
    CHECK(atomic_load(&f->violations) == 0);
    pfk_free(f);
}

static void test_pool(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg c = small_cfg();
    /* the memlock limit named, before anything is registered */
    struct rlimit rl0, rl;
    CHECK(getrlimit(RLIMIT_MEMLOCK, &rl0) == 0);
    rl = rl0;
    rl.rlim_cur = 512 * 1024;
    int lowered = setrlimit(RLIMIT_MEMLOCK, &rl) == 0;
    struct plr_pool *p = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    printf("  pool: with RLIMIT_MEMLOCK 512 KiB and a 1 MiB pool: %s\n", p ? "opened" : err);
    CHECK(!lowered || (!p && strstr(err, "RLIMIT_MEMLOCK") && strstr(err, "1024 KiB")));
    if (p)
        plr_pool_close(p);
    CHECK(setrlimit(RLIMIT_MEMLOCK, &rl0) == 0 || !lowered);
    /* a registration that fails */
    f->fail_reg = 1;
    p = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    printf("  pool: registration refused: %s\n", p ? "opened" : err);
    CHECK(!p && strstr(err, "registering"));
    f->fail_reg = 0;
    /* control slots below 4 (a credit storm), above 255 (one header byte), and more slots than a ring counts */
    static const uint16_t bad[][2] = {{4, 1}, {4, 3}, {4, 256}, {65532, 4}};
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++) {
        struct plr_pool_cfg b = c;
        b.data_slots = bad[i][0];
        b.ctl_slots = bad[i][1];
        b.slot = 1024;
        b.pool_bytes = (size_t)b.slot * (b.data_slots + b.ctl_slots + b.send_slots);
        p = plr_pool_open(&pfk_ops, &b, err, sizeof err);
        printf("  pool: %u data and %u control slots: %s\n", (unsigned)b.data_slots, (unsigned)b.ctl_slots,
               p ? "opened" : err);
        CHECK(!p && strstr(err, "control slots must be"));
        if (p)
            plr_pool_close(p);
    }
    /* room for two connections: the third is refused with a line, and fits once one is gone */
    c.pool_bytes = (size_t)2 * 16 * c.slot;
    p = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    CHECK(p != NULL);
    if (p) {
        struct plr_conn *x = plr_conn_new(p, err, sizeof err), *y = plr_conn_new(p, err, sizeof err);
        struct plr_conn *z = plr_conn_new(p, err, sizeof err);
        printf("  pool: a third connection in a pool for two: %s\n", z ? "made" : err);
        CHECK(x && y && !z && strstr(err, "free slots"));
        plr_conn_free(y);
        z = plr_conn_new(p, err, sizeof err);
        CHECK(z != NULL);
        plr_conn_free(x);
        plr_conn_free(z);
        struct plr_pool_stats st;
        plr_pool_stats(p, &st);
        CHECK(st.free == st.slots && st.conns == 0);
        plr_pool_close(p);
    }
    /* PLR_POOL_CFG_DEFAULT (64 MiB, 32 KiB x 12/4/16 = 1 MiB/QP) must yield 64 QPs per design-rdma.md;
     * verify both the default geometry and runtime capacity inside a 4 MiB slice (fits 8 MiB RLIMIT_MEMLOCK). */
    {
        struct plr_pool_cfg d = PLR_POOL_CFG_DEFAULT;
        size_t per_qp = (size_t)d.slot * ((size_t)d.data_slots + d.ctl_slots + d.send_slots);
        CHECK(per_qp == ((size_t)1 << 20));
        CHECK(d.pool_bytes / per_qp == 64);
        d.pool_bytes = (size_t)4 << 20;
        d.rnr_retry = 0;
        struct plr_pool *dp = plr_pool_open(&pfk_ops, &d, err, sizeof err);
        CHECK(dp != NULL);
        if (dp) {
            struct plr_conn *cs[4];
            int opened = 0;
            for (int i = 0; i < 4; i++) {
                cs[i] = plr_conn_new(dp, err, sizeof err);
                if (!cs[i])
                    break;
                opened++;
            }
            CHECK(opened == 4);
            struct plr_conn *extra = plr_conn_new(dp, err, sizeof err);
            CHECK(extra == NULL);
            for (int i = 0; i < opened; i++)
                plr_conn_free(cs[i]);
            struct plr_pool_stats st;
            plr_pool_stats(dp, &st);
            CHECK(st.free == st.slots && st.conns == 0);
            plr_pool_close(dp);
        }
    }
    /* Non-2-MiB-multiple pool >= 2 MiB (3 MiB): verifies 2 MiB alignment on Linux, mmap_bytes unmap,
     * TSDB_RDMA_HUGETLB=0 opt-out, and HugeTLB -> THP fallback retry when reg() fails on HugeTLB. */
    {
        struct plr_pool_cfg d = PLR_POOL_CFG_DEFAULT;
        d.pool_bytes = (size_t)3 << 20;
        d.rnr_retry = 0;
        struct plr_pool *dp = plr_pool_open(&pfk_ops, &d, err, sizeof err);
        CHECK(dp != NULL);
        if (dp) {
#ifdef __linux__
            CHECK(f->mrs[0] != NULL && (((uintptr_t)f->mrs[0]->p & (((size_t)2 << 20) - 1)) == 0));
#endif
            struct plr_conn *x = plr_conn_new(dp, err, sizeof err);
            CHECK(x != NULL);
            if (x)
                plr_conn_free(x);
            struct plr_pool_stats st;
            plr_pool_stats(dp, &st);
            CHECK(st.free == st.slots && st.conns == 0);
            plr_pool_close(dp);
        }
#if defined(__linux__) && defined(TSDB_TEST_HOOKS)
        extern int plrdma_test_fake_hugetlb;
        /* Simulate HugeTLB mapping whose first reg() fails: must unmap and retry on THP. */
        plrdma_test_fake_hugetlb = 1;
        f->fail_reg_once = 1;
        dp = plr_pool_open(&pfk_ops, &d, err, sizeof err);
        CHECK(dp != NULL && f->fail_reg_once == 0);
        if (dp)
            plr_pool_close(dp);
        /* With TSDB_RDMA_HUGETLB=0, HugeTLB is skipped so a single reg failure is not retried. */
        setenv("TSDB_RDMA_HUGETLB", "0", 1);
        f->fail_reg_once = 1;
        dp = plr_pool_open(&pfk_ops, &d, err, sizeof err);
        CHECK(dp == NULL && f->fail_reg_once == 0);
        unsetenv("TSDB_RDMA_HUGETLB");
        plrdma_test_fake_hugetlb = 0;
#endif
    }
    CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0);
    pfk_free(f);
}

static void test_ep(void)
{
    struct pl_rdma_status rs;
    peerlink_rdma_status(&rs);
#ifdef TSDB_RDMA
    CHECK(rs.compiled == 1);
#else
    CHECK(rs.compiled == 0);
#endif
#ifdef TSDB_RDMA_CM
    CHECK(rs.cm_compiled == 1);
#else
    CHECK(rs.cm_compiled == 0);
#endif
    struct plr_ep e = {0}, d;
    e.lid = 21;
    for (int i = 0; i < 16; i++)
        e.gid[i] = (uint8_t)(0xf0 + i);
    e.qpn = 0x123456;
    e.psn = 0xabcdef;
    e.mtu = 5;
    e.link_layer = PLR_LL_IB;
    e.port = 1;
    e.slot = 32768;
    e.data = 12;
    e.ctl = 4;
    uint8_t w[PLR_EP_LEN];
    plr_ep_encode(&e, w);
    CHECK(plr_ep_decode(&d, w, sizeof w) == 0);
    CHECK(d.lid == e.lid && !memcmp(d.gid, e.gid, 16) && d.qpn == e.qpn && d.psn == e.psn && d.mtu == 5 &&
          d.link_layer == PLR_LL_IB && d.port == 1 && d.slot == 32768 && d.data == 12 && d.ctl == 4);
    CHECK(plr_ep_decode(&d, w, sizeof w - 1) < 0);
    uint8_t x[PLR_EP_LEN];
    static const int offs[] = {0, 1, 2, 25, 33, 34, 36};
    for (size_t i = 0; i < sizeof offs / sizeof offs[0]; i++) {
        memcpy(x, w, sizeof w);
        if (offs[i] == 34 || offs[i] == 36)
            x[offs[i]] = x[offs[i] + 1] = 0; /* no credits */
        else if (offs[i] == 33)
            memset(x + 30, 0, 4); /* no slot */
        else
            x[offs[i]] = 0xff; /* another version, an MTU or link layer no port has, a QPN above 2^24 */
        CHECK(plr_ep_decode(&d, x, sizeof x) < 0);
    }
    /* a peer's control slots below 4 or above 255, and data and control slots above what a ring counts */
    static const uint16_t bad[][2] = {{12, 3}, {12, 1}, {12, 256}, {65535, 4}};
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++) {
        struct plr_ep b = e;
        b.data = bad[i][0];
        b.ctl = bad[i][1];
        plr_ep_encode(&b, x);
        CHECK(plr_ep_decode(&d, x, sizeof x) < 0);
    }
    /* CM flag in plr_ep and unknown flag rejection */
    e.flags = PLR_EP_F_CM;
    plr_ep_encode(&e, w);
    CHECK(plr_ep_decode(&d, w, sizeof w) == 0 && d.flags == PLR_EP_F_CM);
    w[38] = 0x80;
    CHECK(plr_ep_decode(&d, w, sizeof w) < 0);
    /* plr_cm_addr encode / decode */
    struct plr_cm_addr a4 = {.af = 4, .port = 4242, .ip = {127, 0, 0, 1}}, da;
    uint8_t ca[PLR_CM_ADDR_LEN];
    plr_cm_addr_encode(&a4, ca);
    CHECK(plr_cm_addr_decode(&da, ca, sizeof ca) == 0 && da.af == 4 && da.port == 4242 &&
          memcmp(da.ip, a4.ip, 16) == 0);
    CHECK(plr_cm_addr_decode(&da, ca, sizeof ca - 1) < 0);
    ca[0] = 9;
    CHECK(plr_cm_addr_decode(&da, ca, sizeof ca) < 0); /* bad af */
    plr_cm_addr_encode(&a4, ca);
    ca[2] = ca[3] = 0;
    CHECK(plr_cm_addr_decode(&da, ca, sizeof ca) < 0); /* port 0 */
    plr_cm_addr_encode(&a4, ca);
    ca[10] = 1;
    CHECK(plr_cm_addr_decode(&da, ca, sizeof ca) < 0); /* non-zero IPv4 tail */
    struct plr_cm_addr a6 = {.af = 6, .port = 9999, .ip = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}};
    plr_cm_addr_encode(&a6, ca);
    CHECK(plr_cm_addr_decode(&da, ca, sizeof ca) == 0 && da.af == 6 && da.port == 9999 &&
          memcmp(da.ip, a6.ip, 16) == 0);
}

/* ------------------------------------------------------------------------------------------------- upgrade cases */

static struct node *node_new_rdma(uint32_t id, uint32_t ping_ms, uint32_t dead_ms, int check,
                                  const struct pl_rdma_cfg *rcfg)
{
    struct node *nd = calloc(1, sizeof *nd);
    nd->id = id;
    struct pl_cfg c;
    memset(&c, 0, sizeof c);
    c.self.id = id;
    memset(c.self.uuid, 0x5a, 16);
    memset(c.self.ident, 0xB0 + (int)id, 16);
    c.secret = SECRET;
    c.secret_len = 32;
    c.arg = nd;
    c.on_link = on_link;
    c.on_frame = on_frame;
    c.on_sent = on_sent;
    c.ping_ms = ping_ms;
    c.dead_ms = dead_ms;
    c.backoff_min_ms = 20;
    c.backoff_max_ms = 100;
    c.check = check;
    if (rcfg) {
        c.has_rdma = 1;
        c.rdma = *rcfg;
    }
    nd->pl = peerlink_new(&c);
    if (!nd->pl) {
        fprintf(stderr, "peerlink_new failed\n");
        exit(2);
    }
    return nd;
}

static struct pl_rdma_cfg fast_rcfg(struct plr_pool *pool, int mode)
{
    struct pl_rdma_cfg rc;
    memset(&rc, 0, sizeof rc);
    rc.mode = mode;
    if (pool) {
        rc.pools[0] = pool;
        rc.npools = 1;
    }
    rc.offer_timeout_ms = 250;
    rc.accept_timeout_ms = 500;
    rc.stable_ms = 1500;
    rc.backoff_min_ms = 600;
    rc.backoff_max_ms = 2400;
    rc.retry_ms = 200;
    return rc;
}

static void check_pools_clean(struct pfk_fab *f, struct plr_pool *pa, struct plr_pool *pb, const char *name)
{
    struct plr_pool_stats sa = {0}, sb = {0};
    if (pa)
        plr_pool_stats(pa, &sa);
    if (pb)
        plr_pool_stats(pb, &sb);
    int qps = pfk_live_qps(f), v = atomic_load(&f->violations), ef = atomic_load(&early_frees);
    int cml = atomic_load(&f->cm_live);
    printf("  %s: pools %u/%u and %u/%u free, lost %u %u, conns %u %u, qps %d, cm_live %d, violations %d+%d\n", name,
           (unsigned)sa.free, (unsigned)sa.slots, (unsigned)sb.free, (unsigned)sb.slots, (unsigned)sa.lost,
           (unsigned)sb.lost, (unsigned)sa.conns, (unsigned)sb.conns, qps, cml, v, ef);
    CHECK(sa.free == sa.slots && sb.free == sb.slots && sa.lost == 0 && sb.lost == 0);
    CHECK(sa.conns == 0 && sb.conns == 0 && qps == 0 && cml == 0 && v == 0 && ef == 0);
    atomic_store(&early_frees, 0);
}

/* Full TCP-to-verbs upgrade happy path: SL, poll_us, gauges, STATUS text, bidirectional traffic, clean close. */
static void test_upgrade(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rca.sl[PL_KIND_LOG] = 5;
    rcb.sl[PL_KIND_LOG] = 5;
    rca.poll_us = 20;
    rcb.poll_us = 20;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    CHECK(port > 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(lb != NULL);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
    struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
    CHECK(la != NULL);
    if (la && lb) {
        CHECK(plink_is_rdma(la) && plink_is_rdma(lb));
        CHECK(!strcmp(plink_transport(la), "rdma") && !strcmp(plink_transport(lb), "rdma"));
        CHECK(f->last_sl == 5);
        uint64_t tr[PL_NKINDS][2];
        peerlink_up_by_transport(tr);
        CHECK(tr[PL_KIND_LOG][1] >= 2);
        char stbuf[1024];
        CHECK(peerlink_links_status(stbuf, sizeof stbuf) == 0 && strstr(stbuf, "rdma 2") != NULL);
        uint64_t na = 0, nb = 0, s1 = 13, s2 = 29;
        int n = quick ? 100 : 400;
        send_frames(la, &na, n, &s1);
        send_frames(lb, &nb, n, &s2);
        CHECK(WAIT_FOR(atomic_load(&a->in) == (uint64_t)n && atomic_load(&b->in) == (uint64_t)n, 15000));
        CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);
        CHECK(atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1);
        CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    }
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "upgrade");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* Late READY arriving after dialer timeout: dialer ABORTs, both settle on TCP, late READY discarded.
 * Also catches PL_MUT_RDMA_SETTLEREADY: acceptor settling on READY instead of GO breaks when ABORT arrives on TCP. */
static void test_lateready(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    /* Case 1: acceptor delays READY past dialer's timeout */
    __atomic_store_n(&peerlink_test_rdma_hold_ready_ms, 300, __ATOMIC_RELAXED);
    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.offer_timeout_ms = 120;
    rcb.retry_ms = UINT64_MAX;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
    struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
    CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
    if (la && lb) {
        uint64_t na = 0, nb = 0, s1 = 1, s2 = 2;
        send_frames(la, &na, 20, &s1);
        send_frames(lb, &nb, 20, &s2);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 20 && atomic_load(&b->in) == 20, 5000));
        CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);
        CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    }
    __atomic_store_n(&peerlink_test_rdma_hold_ready_ms, 0, __ATOMIC_RELAXED);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* Case 2: READY posted on QP while fabric is held so READY is in flight when dialer times out and sends ABORT */
    rca = fast_rcfg(pa, PL_RDMA_AUTO);
    rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.offer_timeout_ms = 120;
    rcb.retry_ms = UINT64_MAX;
    a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    /* Hold the fabric the instant HELLO is delivered (send #1), so acceptor posts READY while fabric holds it */
    pthread_mutex_lock(&f->mu);
    f->hold_after_sends = f->sends + 1;
    pthread_mutex_unlock(&f->mu);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(atomic_load(&f->hold) == 1, 3000));
    /* Wait for dialer's 120 ms timeout to abort and settle on TCP while READY sits in acceptor's sq */
    CHECK(WAIT_FOR(plink_up(lb) && !plink_is_rdma(lb), 3000));
    pthread_mutex_lock(&f->mu);
    f->hold_after_sends = 0;
    pthread_mutex_unlock(&f->mu);
    atomic_store(&f->hold, 0);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 3000));
    la = peerlink_find(a->pl, 2, PL_KIND_LOG);
    CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
    if (la && lb) {
        uint64_t na = 0, nb = 0, s1 = 3, s2 = 4;
        send_frames(la, &na, 20, &s1);
        send_frames(lb, &nb, 20, &s2);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 20 && atomic_load(&b->in) == 20, 5000));
        CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0 && atomic_load(&a->downs) == 0 &&
              atomic_load(&b->downs) == 0);
    }
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "lateready");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* ABORT after ACCEPT before HELLO, and HELLO posted then fallback: next TCP frames verify seq untouched (PL_CHECK_FULL).
 * Catches PL_MUT_RDMA_SEQBUMP. */
static void test_abortseq(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    static const int checks[] = {PL_CHECK_FULL, PL_CHECK_HEADER};
    for (size_t ci = 0; ci < sizeof checks / sizeof checks[0]; ci++) {
        for (int sub = 0; sub < 2; sub++) {
            __atomic_store_n(&peerlink_test_rdma_abort_before_hello, (sub == 0), __ATOMIC_RELAXED);
            __atomic_store_n(&peerlink_test_rdma_fail_after_hello, (sub == 1), __ATOMIC_RELAXED);
            struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
            rcb.retry_ms = UINT64_MAX;
            struct node *a = node_new_rdma(1, 100, 2000, checks[ci], &rca);
            struct node *b = node_new_rdma(2, 100, 2000, checks[ci], &rcb);
            int port = peerlink_listen(a->pl, 0);
            char addr[64];
            snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
            struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
            CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
            struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
            CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
            if (la && lb) {
                uint64_t na = 0, nb = 0, s1 = 10 + (uint64_t)sub, s2 = 20 + (uint64_t)sub;
                send_frames(la, &na, 30, &s1);
                send_frames(lb, &nb, 30, &s2);
                CHECK(WAIT_FOR(atomic_load(&a->in) == 30 && atomic_load(&b->in) == 30, 5000));
                CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0 && atomic_load(&a->downs) == 0 &&
                      atomic_load(&b->downs) == 0);
            }
            __atomic_store_n(&peerlink_test_rdma_abort_before_hello, 0, __ATOMIC_RELAXED);
            __atomic_store_n(&peerlink_test_rdma_fail_after_hello, 0, __ATOMIC_RELAXED);
            peerlink_free(b->pl);
            peerlink_free(a->pl);
            free(a);
            free(b);
        }
    }
    check_pools_clean(f, pa, pb, "abortseq");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* GO lost to QP error (3rd fabric send fails), and acceptor 4 s timeout when dialer sends neither GO nor ABORT. */
static void test_golost(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    /* Part A: 3rd send (HELLO=1, READY=2, GO=3) fails on QP -> drops, redials, succeeds on next connection */
    pthread_mutex_lock(&f->mu);
    f->err_send_at = f->sends + 3;
    pthread_mutex_unlock(&f->mu);
    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    /* Wait for dialer to drop once (after GO failed) and come back up on RDMA on its 2nd connection */
    struct plink *la = NULL;
    CHECK(WAIT_FOR(atomic_load(&b->downs) >= 1 && plink_up(lb) && plink_is_rdma(lb) &&
                       (la = peerlink_find(a->pl, 2, PL_KIND_LOG)) != NULL && plink_is_rdma(la),
                   8000));
    CHECK(la != NULL && plink_is_rdma(la));
    if (la && lb) {
        uint64_t na = 0, s1 = 7;
        send_frames(lb, &na, 20, &s1);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 20, 5000));
        CHECK(atomic_load(&a->bad) == 0);
    }
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* Part B: acceptor timeout (accept_timeout_ms = 250) when dialer sends neither GO nor ABORT */
    __atomic_store_n(&peerlink_test_rdma_skip_go, 1, __ATOMIC_RELAXED);
    rca = fast_rcfg(pa, PL_RDMA_AUTO);
    rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rca.accept_timeout_ms = 250;
    rcb.offer_timeout_ms = 5000;
    a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    uint64_t offers0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    /* Acceptor closes after 250 ms -> dialer sees TCP EOF and redials -> a 2nd offer is sent! */
    CHECK(WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) >= offers0 + 2, 4000));
    CHECK(atomic_load(&a->ups) == 0 && atomic_load(&b->ups) == 0);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    __atomic_store_n(&peerlink_test_rdma_skip_go, 0, __ATOMIC_RELAXED);
    free(a);
    free(b);

    check_pools_clean(f, pa, pb, "golost");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* Subnet mismatch decline, not_built / off / kind declines (final for connection), and mode=on refusing fallback. */
static void test_declines(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    /* pb on a DIFFERENT IB subnet prefix (fe80::42 vs fe80::0) */
    memset(f->gid_prefix, 0, 8);
    f->gid_prefix[0] = 0xfe;
    f->gid_prefix[1] = 0x80;
    f->gid_prefix[7] = 0x42;
    f->use_gid_prefix = 1;
    struct plr_pool *pb_sub = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    f->use_gid_prefix = 0;
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb_sub, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    uint64_t fb0[PL_RDMA_FB_MAX], fb1[PL_RDMA_FB_MAX];
    peerlink_rdma_fallbacks(fb0);

    /* 1. Subnet mismatch */
    struct pl_rdma_cfg rca = fast_rcfg(pb_sub, PL_RDMA_AUTO), rcb = fast_rcfg(pa, PL_RDMA_AUTO);
    rcb.retry_ms = UINT64_MAX;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1, 3000));
    CHECK(!plink_is_rdma(lb));
    peerlink_rdma_fallbacks(fb1);
    CHECK(fb1[PL_RDMA_FB_SUBNET] > fb0[PL_RDMA_FB_SUBNET]);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* 1b. Multi-device dialer rotates pools on subnet decline (SF-1) */
    rca = fast_rcfg(pb_sub, PL_RDMA_AUTO);
    rcb = fast_rcfg(pa, PL_RDMA_AUTO);
    rcb.pools[1] = pb_sub;
    rcb.npools = 2;
    rcb.retry_ms = 60;
    a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 4000));
    CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* 1c. Timeout RDMA_ABORT racing with acceptor RDMA_DECLINE keeps settled TCP alive (MF-1) */
    f->fail_rts = 1;
    rca = fast_rcfg(pa, PL_RDMA_AUTO);
    rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.offer_timeout_ms = 80;
    rcb.retry_ms = 60;
    a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 3000));
    struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
    CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
    if (la) {
        /* Pause acceptor so dialer's live re-offer and its timeout ABORT arrive pipelined on TCP */
        plink_pause(la, 1);
        uint64_t off_before = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
        CHECK(WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) > off_before, 3000));
        usleep(160000); /* > offer_timeout_ms (80 ms): dialer sent RDMA_ABORT and returned to UP_IDLE */
        plink_pause(la, 0);
        uint64_t na = 0, nb = 0, s1 = 51, s2 = 52;
        send_frames(la, &na, 15, &s1);
        send_frames(lb, &nb, 15, &s2);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 15 && atomic_load(&b->in) == 15, 5000));
        CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);
        CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    }
    f->fail_rts = 0;
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* 2. Final declines: not_built, off, kind -> settle on TCP and never re-offer even with retry_ms = 50 */
    for (int d = 0; d < 3; d++) {
        peerlink_rdma_fallbacks(fb0);
        rca = fast_rcfg(d == 2 ? pb : NULL, d == 1 ? PL_RDMA_OFF : PL_RDMA_AUTO);
        if (d == 0)
            rca.test_not_built = 1;
        if (d == 2)
            rca.kinds = 1u << PL_KIND_BULK; /* excludes LOG */
        rcb = fast_rcfg(pa, PL_RDMA_AUTO);
        rcb.retry_ms = 50;
        a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
        b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
        port = peerlink_listen(a->pl, 0);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        uint64_t off0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
        lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1, 3000));
        CHECK(!plink_is_rdma(lb));
        usleep(200000); /* 4 x retry_ms: final decline must NOT re-offer */
        uint64_t off1 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
        CHECK(off1 == off0 + 1);
        peerlink_rdma_fallbacks(fb1);
        int want_fb = d == 0 ? PL_RDMA_FB_NOT_BUILT : d == 1 ? PL_RDMA_FB_OFF : PL_RDMA_FB_KIND;
        CHECK(fb1[want_fb] > fb0[want_fb]);
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    /* 3. mode=on refuses TCP fallback on dialer */
    rca = fast_rcfg(NULL, PL_RDMA_OFF);
    rcb = fast_rcfg(pa, PL_RDMA_ON);
    a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    uint64_t off0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) >= off0 + 2, 3000));
    CHECK(!plink_up(lb) && atomic_load(&b->ups) == 0);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* 3b. mode=on dialer does NOT enter 60 s TCP-stay backoff after 3 failures: recovers as soon as fabric heals (MF-3a) */
    f->fail_rts = 1;
    rca = fast_rcfg(pa, PL_RDMA_ON);
    rcb = fast_rcfg(pb, PL_RDMA_ON);
    rcb.backoff_min_ms = 60000;
    rcb.backoff_max_ms = 60000;
    a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    off0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) >= off0 + 4, 4000));
    CHECK(!plink_up(lb) && atomic_load(&a->ups) == 0 && atomic_load(&b->ups) == 0);
    f->fail_rts = 0;
    CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 4000));
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    /* 3c. mode=on acceptor refuses a mode=off dialer instead of settling on TCP (MF-3b) */
    rca = fast_rcfg(pa, PL_RDMA_ON);
    rcb = fast_rcfg(NULL, PL_RDMA_OFF);
    a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    usleep(250000);
    CHECK(atomic_load(&a->ups) == 0);
    CHECK(!plink_is_rdma(lb));
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);

    check_pools_clean(f, pa, pb, "declines");
    plr_pool_close(pa);
    plr_pool_close(pb_sub);
    plr_pool_close(pb);
    pfk_free(f);
}

/* Bad MAC or nonce on RDMA_HELLO / RDMA_READY must never settle on RDMA. Catches PL_MUT_RDMA_NOAUTH. */
static void test_badauth(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    for (int mode = 1; mode <= 4; mode++) {
        __atomic_store_n(&peerlink_test_rdma_bad_auth, mode, __ATOMIC_RELAXED);
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rcb.offer_timeout_ms = 200;
        rcb.retry_ms = UINT64_MAX;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        /* For bad READY (2,4), dialer aborts to TCP immediately; for bad HELLO (1,3), acceptor drops connection */
        usleep(350000);
        CHECK(!plink_is_rdma(lb));
        struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
        CHECK(!la || !plink_is_rdma(la));
        __atomic_store_n(&peerlink_test_rdma_bad_auth, 0, __ATOMIC_RELAXED);
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }
    check_pools_clean(f, pa, pb, "badauth");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* Backoff after 3 consecutive failures, then live-link re-offer after retry_s with NO on_link change!
 * Catches PL_MUT_RDMA_NOBACKOFF. */
static void test_backoff(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.retry_ms = 80;
    rcb.backoff_min_ms = 700;
    rcb.backoff_max_ms = 2800;
    rcb.stable_ms = 500;
    f->fail_rts = 1; /* every offer fails */
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    uint64_t off0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    /* Wait for 3 failed offers (1 initial + 2 live re-offers at 80 ms each -> triggers 700 ms backoff) */
    CHECK(WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) >= off0 + 3, 4000));
    CHECK(plink_up(lb) && !plink_is_rdma(lb));
    uint64_t off_bo = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    /* During backoff (700 ms, while retry_ms is only 80 ms), NO new offers may be sent! */
    usleep(350000);
    uint64_t off_mid = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    printf("  backoff: offers before backoff %" PRIu64 ", after 350 ms wait %" PRIu64 "\n", off_bo - off0, off_mid - off0);
    CHECK(off_mid == off_bo);
    /* Send frames on the live TCP link before re-offer succeeds */
    uint64_t na = 0, s1 = 41;
    send_frames(lb, &na, 15, &s1);
    CHECK(WAIT_FOR(atomic_load(&a->in) == 15, 3000));
    /* Clear fault: once backoff expires, live re-offer upgrades to RDMA with ZERO on_link churn! */
    f->fail_rts = 0;
    struct plink *la = NULL;
    CHECK(WAIT_FOR(plink_is_rdma(lb) && (la = peerlink_find(a->pl, 2, PL_KIND_LOG)) != NULL && plink_is_rdma(la), 4000));
    CHECK(la != NULL && plink_is_rdma(la));
    CHECK(atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1);
    CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    /* Send more frames on the upgraded RDMA link: exact sequence continuity! */
    send_frames(lb, &na, 25, &s1);
    CHECK(WAIT_FOR(atomic_load(&a->in) == 40, 5000));
    CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);

    /* Wait past stable_ms (500 ms) so rdma_fails resets from 3 back to 0, then verify loop wakes and applies reset */
    usleep(650000);
    send_frames(lb, &na, 1, &s1);
    CHECK(WAIT_FOR(atomic_load(&a->in) == 41, 3000));

    /* Drop the stable connection once: must not count as an early failure and reconnects immediately on RDMA
     * (proving stable_ms reset rdma_fails from 3 to 0, so no backoff triggers). */
    {
        int d0 = atomic_load(&b->downs), u0 = atomic_load(&b->ups);
        pfk_fail_qp(f, 0);
        CHECK(WAIT_FOR(atomic_load(&b->downs) > d0 && atomic_load(&b->ups) > u0 && plink_up(lb), 5000));
        CHECK(plink_is_rdma(lb));
    }

    /* Verify 3 fresh early QP failures (within stable_ms) from 0: k=0,1 reconnect directly on RDMA (no backoff),
     * and k=2 hits 3 failures and triggers backoff so the next connection settles on TCP immediately! */
    for (int k = 0; k < 3; k++) {
        int d0 = atomic_load(&b->downs);
        int u0 = atomic_load(&b->ups);
        pfk_fail_qp(f, 0);
        CHECK(WAIT_FOR(atomic_load(&b->downs) > d0 && atomic_load(&b->ups) > u0 && plink_up(lb), 5000));
        if (k < 2)
            CHECK(plink_is_rdma(lb));
    }
    /* After 3 early QP failures, the 4th connection settles on TCP immediately without offering! */
    CHECK(!plink_is_rdma(lb));

    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "backoff");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* The accepting side's queue pair fails (a path that drops its large frames, a flapping port) while the dialer's does
 * not: the acceptor ends the connection and closes its TCP anchor. The dialer must count that as a QP failure like one
 * of its own and, after three in a row, stay on TCP (design-rdma.md 5.3): it must not take the bare anchor EOF for a
 * peer restart and redial on RDMA for ever (catches the missing failure report in rd_close). */
static void test_backoff_acceptor(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err); /* the acceptor's: lid 7 */
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.retry_ms = 80;
    rcb.backoff_min_ms = 60000;
    rcb.backoff_max_ms = 600000;
    rca.stable_ms = rcb.stable_ms = 60000;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    int settles = 0;
    for (int k = 0; k < 8; k++) {
        /* settled on RDMA on both sides, or on TCP: the backoff took */
        int up = 0;
        for (int ms = 0; ms < 5000 && !up; ms += 5) {
            struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
            up = plink_up(lb) && (!plink_is_rdma(lb) || (la && plink_is_rdma(la)));
            if (!up)
                usleep(5000);
        }
        CHECK(up);
        if (!plink_is_rdma(lb))
            break;
        settles++;
        int d0 = atomic_load(&b->downs);
        /* the acceptor's send fails: only its queue pairs (lid 7) go to the error state */
        pthread_mutex_lock(&f->mu);
        for (int i = 0; i < PFK_QPS; i++)
            if (f->qp[i].used && f->qp[i].state == 1 && f->qp[i].d->port.lid == 7)
                pfk_qp_err_locked(&f->qp[i]);
        pthread_mutex_unlock(&f->mu);
        CHECK(WAIT_FOR(atomic_load(&b->downs) > d0, 3000));
    }
    printf("  backoff_acceptor: %d RDMA settles before the link stayed on TCP (link now %s)\n", settles,
           plink_is_rdma(lb) ? "rdma" : "tcp");
    CHECK(settles == 3);
    CHECK(plink_up(lb) && !plink_is_rdma(lb));
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* Clean peer restarts (TCP anchor EOF/RST) within stable_ms must NOT count as QP errors and must NOT trigger RDMA
 * backoff to TCP. Also verifies rd_read() returns credits mid-burst on D=16 connections without stalling. */
static void test_peer_closed(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    pc.slot = 16384u;
    pc.pool_bytes = 256u * 16384u;
    pc.data_slots = 16;
    pc.send_slots = 16;
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rca.stable_ms = 60000;
    rcb.stable_ms = 60000;
    /* a failure the dialer counts keeps the link on TCP for this long: well past the wait for RDMA below, so that a
     * restart counted as a failure (the exemption of a bare EOF gone) shows as a link that never comes back */
    rcb.backoff_min_ms = 60000;
    rcb.backoff_max_ms = 600000;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);

    /* 4 rapid peer restarts within stable_ms (above the 3-failure backoff threshold): dialer must stay on RDMA. */
    for (int k = 0; k < 4; k++) {
        CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb), 4000));
        int d0 = atomic_load(&b->downs);
        peerlink_free(a->pl);
        free(a);
        CHECK(WAIT_FOR(atomic_load(&b->downs) > d0, 4000));
        rca = fast_rcfg(pa, PL_RDMA_AUTO);
        rca.stable_ms = 60000;
        a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        port = peerlink_listen(a->pl, 0);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        plink_set_addr(lb, addr);
    }
    CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb), 4000));

    /* Verify credits flow mid-burst without stalling when streaming 200 frames on D=16. */
    uint64_t na = 0, s1 = 19;
    send_frames(lb, &na, 200, &s1);
    CHECK(WAIT_FOR(atomic_load(&a->in) == 200, 5000));
    CHECK(atomic_load(&a->bad) == 0);

    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "peer_closed");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* ----------------------------------------------------------------------------------------------- the dialer's count */

/* An acceptor's link thread stopped between the drain of its queue pair and the close of its TCP connection (the
 * last step of a stop, conn_run's end and rd_close): its pool's slots go back there (pool_give, after the drain), and
 * the hook holds it until the dialer has gone down. Whatever the dialer counts is then decided by what the anchor said
 * before the drain: the window that a loaded machine opens by chance (CI, 2026-12) held open on purpose. It also
 * lets the fabric go on (a hold of the test's), so the dialer's sends run into the drained queue pair. */
static struct {
    _Atomic int armed, fired;
    struct pfk_fab *f;
    struct node *b;
    int d0;
} gstop;

static void on_free_stop(void *arg, const void *slot, size_t n)
{
    on_free(arg, slot, n);
    if (!atomic_exchange(&gstop.armed, 0))
        return;
    atomic_store(&gstop.f->hold, 0);
    atomic_store(&gstop.fired, WAIT_FOR(atomic_load(&gstop.b->downs) > gstop.d0, 10000) ? 1 : 2);
}

static uint64_t fb_qp_errors(void)
{
    uint64_t fb[PL_RDMA_FB_MAX];
    peerlink_rdma_fallbacks(fb);
    return fb[PL_RDMA_FB_QP_ERROR];
}

/* the pool of test_peer_closed: 16 data slots, so that no CREDIT goes before an upgrade's READY or GO (the fabric's
 * hold_nth counts sends of a queue pair) */
static struct plr_pool_cfg go_cfg(void)
{
    struct plr_pool_cfg pc = small_cfg();
    pc.slot = 16384u;
    pc.pool_bytes = 256u * 16384u;
    pc.data_slots = 16;
    pc.send_slots = 16;
    return pc;
}

static struct pl_rdma_cfg go_rcfg(struct plr_pool *pool, int dialer)
{
    struct pl_rdma_cfg rc = fast_rcfg(pool, PL_RDMA_AUTO);
    rc.stable_ms = 60000;
    rc.accept_timeout_ms = 60000; /* an acceptor held in UP_A_WAIT_GO must not give up by itself */
    rc.offer_timeout_ms = 10000;  /* nor a dialer whose HELLO the fabric holds while the test thread is slow */
    if (dialer) {
        /* one failure counted would keep the link on TCP past every wait below */
        rc.backoff_min_ms = 60000;
        rc.backoff_max_ms = 600000;
    }
    return rc;
}

/* Clean restarts of the acceptor never count as queue pair failures on the dialer, wherever the restart finds the
 * upgrade: (A) the acceptor in UP_A_WAIT_GO (the dialer got READY, sent GO and runs on RDMA, its GO not delivered
 * yet), (B) both settled on RDMA. Each restart is stopped between the acceptor's drain and the close of its TCP
 * connection, and the dialer's next send (GO, a PING) fails on the drained queue pair before that close: the dialer
 * must have the EOF on its anchor by then. Four of them, one above the backoff's three, and the count of
 * PL_RDMA_FB_QP_ERROR must not move. Before the fix, (A) counted every restart (the CI failure of peerclosed, in 0.3 to
 * 0.7% of loaded runs: catches gonoeof) and so did (B) (closenoeof). */
static void test_go_restart(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = go_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err); /* the acceptor's: lid 7 */
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free_stop, f);
    plr_pool_test_on_free(pb, on_free, f);
    gstop.f = f;

    struct pl_rdma_cfg rca = go_rcfg(pa, 0), rcb = go_rcfg(pb, 1);
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    gstop.b = b;
    struct plink *lb = NULL;
    for (int phase = 0; phase < 2; phase++) {
        /* (A): the fabric stops once the acceptor's queue pair has sent its READY, so GO waits in the dialer's */
        pthread_mutex_lock(&f->mu);
        f->hold_lid = phase == 0 ? 7 : 0;
        f->hold_nth = 1;
        pthread_mutex_unlock(&f->mu);
        for (int k = 0; k < 4; k++) {
            int port = peerlink_listen(a->pl, 0);
            CHECK(port > 0);
            char addr[64];
            snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
            if (!lb)
                lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
            else
                plink_set_addr(lb, addr);
            CHECK(lb != NULL);
            if (!lb)
                break;
            struct plink *la = NULL;
            if (phase == 0) {
                CHECK(WAIT_FOR(atomic_load(&f->hold) && plink_up(lb) && plink_is_rdma(lb), 5000));
                la = peerlink_find(a->pl, 2, PL_KIND_LOG);
                CHECK(!la || !plink_up(la)); /* the acceptor still waits for GO */
            } else {
                CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb) && (la = peerlink_find(a->pl, 2, PL_KIND_LOG)) &&
                                   plink_up(la) && plink_is_rdma(la),
                               5000));
            }
            uint64_t q0 = fb_qp_errors();
            gstop.d0 = atomic_load(&b->downs);
            atomic_store(&gstop.fired, 0);
            atomic_store(&gstop.armed, 1);
            peerlink_free(a->pl);
            free(a);
            CHECK(atomic_load(&gstop.fired) == 1);
            CHECK(atomic_load(&b->downs) > gstop.d0);
            uint64_t q1 = fb_qp_errors();
            printf("  go_restart: %s, restart %d: QP_ERROR fallbacks %" PRIu64 " -> %" PRIu64 "\n",
                   phase == 0 ? "acceptor in UP_A_WAIT_GO" : "settled", k + 1, q0, q1);
            CHECK(q1 == q0);
            atomic_store(&gstop.armed, 0);
            rca = go_rcfg(pa, 0);
            a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        }
        if (phase == 0) {
            /* the last restart's new acceptor: let its upgrade through, then (B) starts from a settled link */
            pthread_mutex_lock(&f->mu);
            f->hold_lid = 0;
            pthread_mutex_unlock(&f->mu);
            atomic_store(&f->hold, 0);
        }
    }
    /* the dialer comes back on RDMA once more and carries frames */
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    if (lb) {
        plink_set_addr(lb, addr);
        CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb), 5000));
        uint64_t na = 0, s1 = 23;
        send_frames(lb, &na, 50, &s1);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 50, 5000));
        CHECK(atomic_load(&a->bad) == 0);
    }
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "go_restart");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* An upgrade that fails at the acceptor in UP_A_WAIT_GO, with the dialer on RDMA already, counts on the dialer, and
 * after three in a row the dialer stays on TCP (design-rdma.md 5.3), however it failed: (fabric) the acceptor's queue
 * pair fails, the dialer's GO with it, and the acceptor's TCP connection stays open (catches errasexit); (badgo) a
 * frame on the queue pair that is not GO, and (timeout) no GO in time (accept_timeout_ms): the acceptor ends the
 * connection with the failure byte, before its drain, while the fabric holds every send of the dialer, so that the
 * dialer learns it from its anchor alone (catches gonobyte; an EOF there is a restart, which test_go_restart wants
 * uncounted); (qpthentimeout) the acceptor's queue pair fails first (its upgrade transport cleaned up, the state
 * still UP_A_WAIT_GO) and the wait for GO then times out, while every send of the dialer stays held: the byte must
 * go out without the upgrade transport too. */
static void go_fail_run(const char *name, int mode)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = go_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err); /* the acceptor's: lid 7 */
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err); /* the dialer's: lid 8 */
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);
    /* the hold: after the acceptor's READY (fabric, timeout: GO waits), after the dialer's GO (badgo: what the dialer
     * sends next waits) */
    pthread_mutex_lock(&f->mu);
    f->hold_lid = mode == 1 ? 8 : 7;
    f->hold_nth = mode == 1 ? 2 : 1;
    pthread_mutex_unlock(&f->mu);
    if (mode == 1)
        __atomic_store_n(&peerlink_test_rdma_bad_auth, 5, __ATOMIC_RELAXED);
    struct pl_rdma_cfg rca = go_rcfg(pa, 0), rcb = go_rcfg(pb, 1);
    if (mode == 2 || mode == 3)
        rca.accept_timeout_ms = 1000;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    uint64_t q0 = fb_qp_errors();
    int d0 = atomic_load(&b->downs);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    int rounds = 0;
    for (int k = 0; k < 8; k++) {
        /* an upgrade held by the fabric, or the dialer settled on TCP: the backoff took */
        CHECK(WAIT_FOR(atomic_load(&f->hold) || (plink_up(lb) && !plink_is_rdma(lb)), 8000));
        if (!atomic_load(&f->hold))
            break;
        rounds++;
        if (mode == 0 || mode == 3) {
            /* the dialer runs on RDMA once it has READY: then the acceptor's queue pair fails (lid 7 only) */
            CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb), 5000));
            pthread_mutex_lock(&f->mu);
            for (int i = 0; i < PFK_QPS; i++)
                if (f->qp[i].used && f->qp[i].state == 1 && f->qp[i].d->port.lid == 7)
                    pfk_qp_err_locked(&f->qp[i]);
            pthread_mutex_unlock(&f->mu);
            if (mode == 3) /* the dialer's sends stay held: it learns of the failure from its anchor alone */
                CHECK(WAIT_FOR(atomic_load(&b->downs) > d0, 5000));
            atomic_store(&f->hold, 0);
            CHECK(WAIT_FOR(atomic_load(&b->downs) > d0, 5000));
            d0 = atomic_load(&b->downs);
        } else {
            CHECK(WAIT_FOR(atomic_load(&b->downs) > d0, 5000));
            d0 = atomic_load(&b->downs);
            atomic_store(&f->hold, 0);
        }
    }
    uint64_t q1 = fb_qp_errors();
    printf("  go_fail %s: %d upgrades on RDMA failed at the acceptor, QP_ERROR fallbacks +%" PRIu64
           ", the link now %s\n",
           name, rounds, q1 - q0, lb && plink_up(lb) ? (plink_is_rdma(lb) ? "rdma" : "tcp") : "down");
    CHECK(rounds == 3 && q1 - q0 == 3);
    CHECK(lb && plink_up(lb) && !plink_is_rdma(lb));
    struct plink *la = NULL;
    CHECK(WAIT_FOR((la = peerlink_find(a->pl, 2, PL_KIND_LOG)) != NULL && plink_up(la) && !plink_is_rdma(la), 5000));
    pthread_mutex_lock(&f->mu);
    f->hold_lid = 0;
    pthread_mutex_unlock(&f->mu);
    atomic_store(&f->hold, 0);
    __atomic_store_n(&peerlink_test_rdma_bad_auth, 0, __ATOMIC_RELAXED);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, name);
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

static void test_go_fail(void)
{
    go_fail_run("fabric", 0);
    go_fail_run("badgo", 1);
    go_fail_run("timeout", 2);
    go_fail_run("qpthentimeout", 3);
}

/* Fallback after a failed RDMA connection must drop the old connection's send queue. Catches PL_MUT_RDMA_KEEPQUEUE. */
static void test_keepqueue(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.retry_ms = UINT64_MAX;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb) && atomic_load(&a->ups) == 1, 5000));
    struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
    CHECK(la != NULL);
    if (la && lb) {
        /* Pause acceptor and fill dialer's wb (> WB_HIGH) + l->qh with tracked frames so frames sit in l->qh */
        plink_pause(la, 1);
        uint8_t *buf = malloc(128 << 10);
        int queued = 0;
        for (int i = 0; i < 20; i++) {
            fill(buf, 128 << 10, (uint64_t)i);
            if (plink_sendv(lb, 0, 1, NULL, 0, buf, 128 << 10, 50, 1, (uint64_t)(100 + i), 0) == PL_OK)
                queued++;
        }
        free(buf);
        CHECK(queued > 0 && plink_queued(lb) > 0);
        /* Fail the QP and disable RDMA on reconnect so dialer falls back to TCP */
        f->fail_rts = 1;
        pfk_fail_qp(f, 0);
        plink_pause(la, 0);
        CHECK(WAIT_FOR(atomic_load(&b->downs) >= 1 && atomic_load(&b->ups) >= 2 && plink_up(lb), 6000));
        CHECK(!plink_is_rdma(lb));
        /* Every tracked frame must have been reported on gen 1 (none leaked onto gen 2), with queued frames unwritten */
        CHECK(WAIT_FOR(atomic_load(&b->written) + atomic_load(&b->unwritten) == queued, 3000));
        usleep(100000);
        printf("  keepqueue: %d queued, written %d, unwritten %d, gen2 %d\n", queued, atomic_load(&b->written),
               atomic_load(&b->unwritten), atomic_load(&b->sent_gen2));
        CHECK(atomic_load(&b->unwritten) > 0);
        CHECK(atomic_load(&b->sent_gen2) == 0);
    }
    f->fail_rts = 0;
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "keepqueue");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

static int fake_ipoib_lo(const char *ifname)
{
    return (!strcmp(ifname, "lo") || !strcmp(ifname, "lo0")) ? 32 : 1;
}

/* IPoIB refusal (design-rdma.md §5.3, D12): listener address check and dial check refuse ARPHRD_INFINIBAND (32)
 * naming the interface unless allow_ipoib is enabled. Catches PL_MUT_NOIPOIB. */
static void test_ipoib(void)
{
    char err[256] = "";
    peerlink_set_allow_ipoib(0);
    __atomic_store_n(&peerlink_test_iftype, fake_ipoib_lo, __ATOMIC_RELAXED);
    CHECK(peerlink_check_ipoib_addr("127.0.0.1", err, sizeof err) == -1);
    printf("  ipoib: addr check refused: %s\n", err);
    CHECK(strstr(err, "lo") != NULL && strstr(err, "allow_ipoib") != NULL);
    CHECK(peerlink_check_ipoib_addr("127.0.0.1:4201", err, sizeof err) == -1);
    CHECK(peerlink_check_ipoib_addr("localhost", err, sizeof err) == -1);
    CHECK(peerlink_check_ipoib_addr("localhost:4201", err, sizeof err) == -1);
    CHECK(peerlink_check_ipoib_addr("fe80::1%lo", err, sizeof err) == -1);
    CHECK(peerlink_check_ipoib_addr("[fe80::1%lo]:4201", err, sizeof err) == -1);

    /* Dial to 127.0.0.1 must also be refused while lo reports ARPHRD_INFINIBAND (32) */
    struct node *a = node_new(1, 100, 2000), *b = node_new(2, 100, 2000);
    int port = peerlink_listen(a->pl, 0);
    CHECK(port > 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    usleep(250000);
    CHECK(!plink_up(lb) && atomic_load(&b->ups) == 0);

    /* With allow_ipoib=1, both the addr check and dialing succeed */
    peerlink_set_allow_ipoib(1);
    CHECK(peerlink_check_ipoib_addr("127.0.0.1", err, sizeof err) == 0);
    CHECK(peerlink_check_ipoib_addr("127.0.0.1:4201", err, sizeof err) == 0);
    CHECK(peerlink_check_ipoib_addr("localhost:4201", err, sizeof err) == 0);
    CHECK(peerlink_check_ipoib_addr("[fe80::1%lo]:4201", err, sizeof err) == 0);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&b->ups) == 1, 3000));

    peerlink_set_allow_ipoib(0);
    __atomic_store_n(&peerlink_test_iftype, NULL, __ATOMIC_RELAXED);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    free(a);
    free(b);
}

/* Raw handshake helper for MF-2 wire test: connects to a listener with PL_CAP_RDMA_TRY. */
static void test_hmac(const char *label, const uint8_t *tr, size_t trlen, uint8_t out[32])
{
    uint8_t kb[64] = {0}, pad[64], ih[32];
    memcpy(kb, SECRET, sizeof SECRET);
    tsdb_sha256 s;
    for (int i = 0; i < 64; i++)
        pad[i] = kb[i] ^ 0x36;
    tsdb_sha256_init(&s);
    tsdb_sha256_update(&s, pad, 64);
    tsdb_sha256_update(&s, label, strlen(label));
    tsdb_sha256_update(&s, tr, trlen);
    tsdb_sha256_final(&s, ih);
    for (int i = 0; i < 64; i++)
        pad[i] = kb[i] ^ 0x5c;
    tsdb_sha256_init(&s);
    tsdb_sha256_update(&s, pad, 64);
    tsdb_sha256_update(&s, ih, 32);
    tsdb_sha256_final(&s, out);
}

static int raw_send_all(int fd, const void *p, size_t n)
{
    const uint8_t *b = p;
    while (n) {
        ssize_t w = send(fd, b, n, MSG_NOSIGNAL);
        if (w <= 0)
            return -1;
        b += w;
        n -= (size_t)w;
    }
    return 0;
}

static int raw_recv_all(int fd, void *p, size_t n)
{
    uint8_t *b = p;
    while (n) {
        struct pollfd pf = {fd, POLLIN, 0};
        if (poll(&pf, 1, 3000) != 1)
            return -1;
        ssize_t r = recv(fd, b, n, 0);
        if (r <= 0)
            return -1;
        b += r;
        n -= (size_t)r;
    }
    return 0;
}

static int raw_dial_try_rdma(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        close(fd);
        return -1;
    }
    tsdb_nosigpipe(fd);
    /* F_HELLO: magic(4) ver(1) id(4) uuid(16) ident(16) nc(32) advlen(2) kind(1) checks(1) caps(1) + triple(12) + bl(2) = 92 bytes */
    uint8_t hello[92];
    memset(hello, 0, sizeof hello);
    uint32_t magic = PL_CL_MAGIC, id = 2;
    uint32_t cd = TSDB_COMPAT_DISK, cm = TSDB_COMPAT_META, cp = TSDB_COMPAT_PEER;
    memcpy(hello, &magic, 4);
    hello[4] = PL_CL_VERSION;
    memcpy(hello + 5, &id, 4);
    memset(hello + 9, 0x5a, 16);
    memset(hello + 25, 0xB2, 16);
    hello[75] = PL_KIND_LOG;
    hello[76] = (uint8_t)pl_check_offer(PL_CHECK_NONE);
    hello[77] = (uint8_t)(PL_CAP_RDMA | PL_CAP_RDMA_TRY);
    memcpy(hello + 78, &cd, 4);
    memcpy(hello + 82, &cm, 4);
    memcpy(hello + 86, &cp, 4);
    /* hello[90..91] = build_len 0 */
    uint8_t hdr[5] = {(uint8_t)(sizeof hello + 1), 0, 0, 0, 1};
    if (raw_send_all(fd, hdr, 5) != 0 || raw_send_all(fd, hello, sizeof hello) != 0) {
        close(fd);
        return -1;
    }
    uint8_t ah[5], abody[256];
    if (raw_recv_all(fd, ah, 5) != 0 || ah[4] != 2) {
        close(fd);
        return -1;
    }
    uint32_t alen = (uint32_t)ah[0] | ((uint32_t)ah[1] << 8) | ((uint32_t)ah[2] << 16) | ((uint32_t)ah[3] << 24);
    if (alen < 33 || alen - 1 > sizeof abody || raw_recv_all(fd, abody, alen - 1) != 0) {
        close(fd);
        return -1;
    }
    uint8_t tr[512], mac[32];
    size_t hlen = sizeof hello;
    memcpy(tr, hello, hlen);
    memcpy(tr + hlen, abody, alen - 1);
    test_hmac("tsdb-link-c", tr, hlen + alen - 1, mac);
    uint8_t fh[5] = {33, 0, 0, 0, 3};
    if (raw_send_all(fd, fh, 5) != 0 || raw_send_all(fd, mac, 32) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* Non-upgrade TCP frames arriving before settle or mid-upgrade must be rejected (MF-2). */
static void test_upframes(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    CHECK(pa && pb);
    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO);
    rca.offer_timeout_ms = 2000;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    int port = peerlink_listen(a->pl, 0);
    CHECK(port > 0);

    /* Case 1: user frame while acceptor is in UP_A_WAIT_OFFER (!settled) must be rejected without on_frame */
    int fd = raw_dial_try_rdma(port);
    CHECK(fd >= 0);
    if (fd >= 0) {
        uint8_t payload[16] = {0};
        uint64_t seq = 0;
        uint8_t *fr = NULL;
        size_t fl = pl_frame_encode(PL_CHECK_NONE, 0, &seq, 0, 1, payload, sizeof payload, &fr);
        CHECK(fl > 0 && raw_send_all(fd, fr, fl) == 0);
        free(fr);
        struct pollfd pf = {fd, POLLIN, 0};
        CHECK(poll(&pf, 1, 2000) == 1);
        uint8_t b;
        CHECK(recv(fd, &b, 1, 0) <= 0); /* acceptor closed connection */
        close(fd);
        CHECK(atomic_load(&a->in) == 0 && atomic_load(&a->ups) == 0);
    }

    /* Case 2: user frame on TCP after RDMA_OFFER / RDMA_ACCEPT (UP_A_WAIT_HELLO) must also be rejected */
    fd = raw_dial_try_rdma(port);
    CHECK(fd >= 0);
    if (fd >= 0) {
        struct plr_conn *tmpc = plr_conn_new(pb, err, sizeof err);
        CHECK(tmpc != NULL);
        if (tmpc) {
            struct plr_ep ep;
            plr_conn_ep(tmpc, &ep);
            uint8_t op[PLR_EP_LEN + 8];
            plr_ep_encode(&ep, op);
            memset(op + PLR_EP_LEN, 0x11, 8);
            uint8_t ohdr[5] = {(uint8_t)(1 + sizeof op), 0, 0, 0, PLT_RDMA_OFFER};
            CHECK(raw_send_all(fd, ohdr, 5) == 0 && raw_send_all(fd, op, sizeof op) == 0);
            /* Read RDMA_ACCEPT */
            uint8_t ah[5], ab[PLR_EP_LEN];
            CHECK(raw_recv_all(fd, ah, 5) == 0 && ah[4] == PLT_RDMA_ACCEPT && raw_recv_all(fd, ab, sizeof ab) == 0);
            /* Now send illegal user frame on TCP while acceptor is in UP_A_WAIT_HELLO */
            uint8_t payload[16] = {0};
            uint64_t seq = 1;
            uint8_t *fr = NULL;
            size_t fl = pl_frame_encode(PL_CHECK_NONE, 0, &seq, 0, 1, payload, sizeof payload, &fr);
            CHECK(fl > 0 && raw_send_all(fd, fr, fl) == 0);
            free(fr);
            struct pollfd pf = {fd, POLLIN, 0};
            CHECK(poll(&pf, 1, 2000) == 1);
            uint8_t b;
            CHECK(recv(fd, &b, 1, 0) <= 0);
            plr_conn_free(tmpc);
        }
        close(fd);
        CHECK(atomic_load(&a->in) == 0 && atomic_load(&a->ups) == 0);
    }

    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "upframes");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
}

/* TSDB_PLRDMA_TEST fault-injection hooks: qperr=N and qperr_file=PATH force live QPs to error mid-stream with
 * unsignalled sends and receives in flight, draining cleanly back to the pool and triggering TCP backoff/recovery. */
static void test_testhook(void)
{
    const char *orig_env = getenv("TSDB_PLRDMA_TEST");
    char *saved_env = orig_env ? strdup(orig_env) : NULL;
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
#ifndef TSDB_TEST_HOOKS
    /* Release build (TSDB_TEST_HOOKS=0): TSDB_PLRDMA_TEST must be completely ignored. */
    setenv("TSDB_PLRDMA_TEST", "rnr_retry=99,slot=999,ctl=999,qperr=abc", 1);
    struct plr_pool *p = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    CHECK(p != NULL);
    if (p)
        plr_pool_close(p);
    printf("  testhook: release build ignores TSDB_PLRDMA_TEST (ok)\n");
#else
    /* Case 0: valid overrides and strict bounds/wraparound/non-numeric/path-truncation rejection */
    setenv("TSDB_PLRDMA_TEST", "rnr_retry=0,slot=8192,data=6,ctl=5,send=10", 1);
    struct plr_pool *pov = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    CHECK(pov != NULL);
    if (pov) {
        struct plr_pool_stats st;
        plr_pool_stats(pov, &st);
        CHECK(st.slots == pc.pool_bytes / 8192);
        plr_pool_close(pov);
    }
    static const char *const bad_envs[] = {
        "rnr_retry=8",
        "rnr_retry=256",
        "rnr_retry=abc",
        "rnr_retry=-1",
        "rnr_retry=",
        "slot=512",
        "slot=4097",
        "slot=33554432",
        "slot=4294971392",
        "slot=abc",
        "data=0",
        "data=65536",
        "data=65537",
        "data=abc",
        "ctl=3",
        "ctl=256",
        "ctl=65540",
        "ctl=abc",
        "send=1",
        "send=65536",
        "send=65538",
        "send=abc",
        "qperr=abc",
        "qperr=-1",
        "qperr=",
        "qperr=99999999999999999999999999",
    };
    for (size_t i = 0; i < sizeof bad_envs / sizeof bad_envs[0]; i++) {
        setenv("TSDB_PLRDMA_TEST", bad_envs[i], 1);
        errno = 0;
        struct plr_pool *pb_bad = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
        CHECK(!pb_bad && errno == EINVAL);
        if (pb_bad)
            plr_pool_close(pb_bad);
    }
    /* Overlong qperr_file path (>= PATH_MAX) must be rejected cleanly rather than truncated before unlink() */
    char *long_env = malloc(PATH_MAX + 64);
    CHECK(long_env != NULL);
    if (long_env) {
        memcpy(long_env, "qperr_file=/", 12);
        memset(long_env + 12, 'a', PATH_MAX);
        long_env[12 + PATH_MAX] = '\0';
        setenv("TSDB_PLRDMA_TEST", long_env, 1);
        errno = 0;
        struct plr_pool *pb_long = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
        CHECK(!pb_long && errno == EINVAL);
        if (pb_long)
            plr_pool_close(pb_long);
        free(long_env);
    }
    unsetenv("TSDB_PLRDMA_TEST");

    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);

    /* Case 1: qperr_file trigger consumes the file, forces QP error, drains cleanly, and redials */
    char trig[128];
    snprintf(trig, sizeof trig, "/tmp/tsdb_plrdma_qperr_%d", (int)getpid());
    unlink(trig);
    char envbuf[160];
    snprintf(envbuf, sizeof envbuf, "qperr_file=%s,rnr_retry=0", trig);
    setenv("TSDB_PLRDMA_TEST", envbuf, 1);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    unsetenv("TSDB_PLRDMA_TEST");
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.retry_ms = 200;
    struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    int port = peerlink_listen(a->pl, 0);
    CHECK(port > 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(lb && WAIT_FOR(plink_up(lb) && plink_is_rdma(lb), 5000));
    int fd = open(trig, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0);
    if (fd >= 0)
        close(fd);
    uint64_t next = 0;
    int d0 = atomic_load(&b->downs);
    for (int i = 0; i < 40 && atomic_load(&b->downs) == d0; i++) {
        uint8_t buf[512];
        fill(buf, sizeof buf, next++);
        (void)plink_send(lb, 1, buf, sizeof buf, 50);
        usleep(5000);
    }
    CHECK(WAIT_FOR(access(trig, F_OK) != 0, 3000));
    CHECK(WAIT_FOR(atomic_load(&b->downs) > d0, 3000));
    CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb), 5000)); /* recovered back to RDMA on redial */
    unlink(trig);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "testhook-file");
    plr_pool_close(pb);
    free(a);
    free(b);

    /* Case 2: qperr=3 forces repeated QP errors -> 3 failures hit backoff -> link falls back to TCP cleanly */
    setenv("TSDB_PLRDMA_TEST", "qperr=3,rnr_retry=0", 1);
    pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    unsetenv("TSDB_PLRDMA_TEST");
    CHECK(pb != NULL);
    plr_pool_test_on_free(pb, on_free, f);
    rca = fast_rcfg(pa, PL_RDMA_AUTO);
    rcb = fast_rcfg(pb, PL_RDMA_AUTO);
    rcb.stable_ms = 60000;
    rcb.backoff_min_ms = 5000;
    rcb.retry_ms = UINT64_MAX;
    a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
    b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
    port = peerlink_listen(a->pl, 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    uint64_t t0 = now_ms();
    int fell_back_tcp = 0;
    while (now_ms() - t0 < 10000) {
        if (plink_up(lb) && !plink_is_rdma(lb)) {
            fell_back_tcp = 1;
            break;
        }
        uint8_t buf[512];
        fill(buf, sizeof buf, next++);
        (void)plink_send(lb, 1, buf, sizeof buf, 20);
        usleep(5000);
    }
    CHECK(fell_back_tcp);
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "testhook-every");
    plr_pool_close(pa);
    plr_pool_close(pb);
    free(a);
    free(b);
#endif
    pfk_free(f);
    if (saved_env) {
        setenv("TSDB_PLRDMA_TEST", saved_env, 1);
        free(saved_env);
    } else {
        unsetenv("TSDB_PLRDMA_TEST");
    }
}


/* ------------------------------------------------------------------------------------------------- Option C (rdma_cm) */

/* Full Option C (rdma_cm) upgrade across all check modes (none/header/full), cm_addr IPv4 tail-byte hygiene,
 * SL, poll_us, bidirectional traffic, and Option C/D mismatch fallback in both directions. */
static void test_cm_upgrade(void)
{
    char err[256];
    /* 0. plr_cm_addr_encode zeroes IPv4 tail bytes [4..15]; plr_cm_addr_decode rejects non-zero IPv4 tail bytes */
    {
        struct plr_cm_addr a = {0}, b = {0};
        uint8_t wire[PLR_CM_ADDR_LEN];
        a.af = 4;
        a.port = 12345;
        a.ip[0] = 10;
        a.ip[3] = 1;
        memset(a.ip + 4, 0xee, 12); /* stale IPv6 tail bytes */
        plr_cm_addr_encode(&a, wire);
        CHECK(plr_cm_addr_decode(&b, wire, sizeof wire) == 0);
        CHECK(b.af == 4 && b.port == 12345 && b.ip[0] == 10 && b.ip[3] == 1);
        for (int i = 4; i < 16; i++)
            CHECK(b.ip[i] == 0);
        wire[19] = 1; /* non-zero tail byte in IPv4 address */
        errno = 0;
        CHECK(plr_cm_addr_decode(&b, wire, sizeof wire) < 0 && errno == EPROTO);
    }

    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(pfk_cm_ops.verbs, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(pfk_cm_ops.verbs, &pc, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);
    struct plr_cm_listener *lisa = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
    struct plr_cm_listener *lisb = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
    CHECK(lisa && lisb);

    /* 1. Happy path across all check modes: none, header, full */
    static const int checks[] = {PL_CHECK_NONE, PL_CHECK_HEADER, PL_CHECK_FULL};
    for (size_t ci = 0; ci < sizeof checks / sizeof checks[0]; ci++) {
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = 1;
        rca.cm_ops = &pfk_cm_ops;
        rca.cm_lis = lisa;
        rca.sl[PL_KIND_LOG] = 3;
        rca.poll_us = 10;
        rcb.cm = 1;
        rcb.cm_ops = &pfk_cm_ops;
        rcb.cm_lis = lisb;
        rcb.sl[PL_KIND_LOG] = 3;
        rcb.poll_us = 10;
        struct node *a = node_new_rdma(1, 100, 2000, checks[ci], &rca);
        struct node *b = node_new_rdma(2, 100, 2000, checks[ci], &rcb);
        int port = peerlink_listen(a->pl, 0);
        CHECK(port > 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(lb != NULL);
        CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
        struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
        CHECK(la != NULL);
        if (la && lb) {
            CHECK(plink_is_rdma(la) && plink_is_rdma(lb));
            CHECK(!strcmp(plink_transport(la), "rdma") && !strcmp(plink_transport(lb), "rdma"));
            CHECK(atomic_load(&f->last_sl) == 3);
            CHECK(plr_cm_listener_rejected(lisa) == 0);
            uint64_t na = 0, nb = 0, s1 = 17 + ci, s2 = 31 + ci;
            int n = (ci == 2 && !quick) ? 300 : 50;
            send_frames(la, &na, n, &s1);
            send_frames(lb, &nb, n, &s2);
            CHECK(WAIT_FOR(atomic_load(&a->in) == (uint64_t)n && atomic_load(&b->in) == (uint64_t)n, 15000));
            CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);
            CHECK(atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1);
            CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
        }
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    /* 2. Option C/D mismatch in both directions -> clean final PL_RDMA_DECL_OFF decline and immediate TCP settle */
    for (int dir = 0; dir < 2; dir++) {
        /* dir=0: dialer cm=1, acceptor cm=0; dir=1: dialer cm=0, acceptor cm=1 */
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = (dir == 1);
        rca.cm_ops = rca.cm ? &pfk_cm_ops : NULL;
        rca.cm_lis = rca.cm ? lisa : NULL;
        rcb.cm = (dir == 0);
        rcb.cm_ops = rcb.cm ? &pfk_cm_ops : NULL;
        rcb.cm_lis = rcb.cm ? lisb : NULL;
        rcb.retry_ms = 50; /* final decline must NOT re-offer */
        uint64_t fb0[PL_RDMA_FB_MAX], fb1[PL_RDMA_FB_MAX];
        peerlink_rdma_fallbacks(fb0);
        uint64_t offers0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
        int port = peerlink_listen(a->pl, 0);
        CHECK(port > 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(lb != NULL);
        CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
        struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
        CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
        peerlink_rdma_fallbacks(fb1);
        CHECK(fb1[PL_RDMA_FB_OFF] > fb0[PL_RDMA_FB_OFF]);
        usleep(120000); /* > 2 * retry_ms: final decline suppresses re-offers */
        CHECK(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) == offers0 + 1);
        if (la && lb) {
            uint64_t na = 0, nb = 0, s1 = 41 + (uint64_t)dir, s2 = 53 + (uint64_t)dir;
            send_frames(la, &na, 10, &s1);
            send_frames(lb, &nb, 10, &s2);
            CHECK(WAIT_FOR(atomic_load(&a->in) == 10 && atomic_load(&b->in) == 10, 5000));
            CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);
        }
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    plr_cm_listener_close(lisa);
    plr_cm_listener_close(lisb);
    check_pools_clean(f, pa, pb, "cmupgrade");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* Helper: dial a CM listener directly with arbitrary private_data and wait for REJECTED (or timeout). */
static int cm_direct_probe(const struct plr_cm_ops *ops, struct plr_pool *pool, const struct plr_cm_addr *dst,
                           const void *pd, uint8_t pd_len)
{
    char err[256];
    struct plr_cm_id *id = ops->dial(dst, 2000, err, sizeof err);
    if (!id)
        return -1;
    struct plr_conn *conn = NULL;
    uint64_t dl = now_ms() + 2000;
    int result = -1;
    while (now_ms() < dl) {
        int fd = conn ? plr_conn_cm_fd(conn) : ops->fd(id);
        struct pollfd pf = {fd, POLLIN, 0};
        if (poll(&pf, 1, 50) <= 0)
            continue;
        int ev = PLR_CM_EV_NONE;
        if (conn) {
            ev = plr_conn_cm_poll(conn);
        } else {
            struct plr_cm_ev cev;
            int r = ops->next_event(id, &cev);
            ev = r < 0 ? -1 : r == 0 ? PLR_CM_EV_NONE : cev.type;
        }
        if (ev == PLR_CM_EV_ADDR_RESOLVED) {
            if (ops->resolve_route(id, 2000) != 0)
                break;
        } else if (ev == PLR_CM_EV_ROUTE_RESOLVED) {
            struct plr_ep ep;
            plr_pool_ep(pool, PLR_EP_F_CM, &ep);
            conn = plr_conn_new_cm(pool, ops, id, &ep, 0, err, sizeof err);
            if (!conn)
                break;
            id = NULL;
            if (plr_conn_cm_connect(conn, pd, pd_len, err, sizeof err) != 0)
                break;
        } else if (ev == PLR_CM_EV_REJECTED || ev == PLR_CM_EV_ESTABLISHED || ev == PLR_CM_EV_ERR) {
            result = ev;
            break;
        }
    }
    if (conn)
        plr_conn_free(conn);
    else if (id)
        ops->destroy(id);
    return result;
}

/* Unauthorized CM connections (bad tag, bad nonce, empty/short private_data, bad magic) must be rejected BEFORE
 * rdma_accept. Also tests tampered private_data during peerlink upgrade. Catches PLR_MUT_CM_NOAUTH (cmnoauth). */
static void test_cm_badauth(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(pfk_cm_ops.verbs, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(pfk_cm_ops.verbs, &pc, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);
    struct plr_cm_listener *lis = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
    CHECK(lis != NULL);

    /* Part A: direct unauthorized probes against a listener with an active pending token */
    uint8_t good_tag[32];
    memset(good_tag, 0xAB, sizeof good_tag);
    uint64_t good_nonce = 0x1122334455667788ull;
    struct plr_cm_token *tok = plr_cm_expect(lis, good_nonce, good_tag, NULL, NULL);
    CHECK(tok != NULL);
    struct plr_cm_addr laddr;
    plr_cm_listener_addr(lis, &laddr);
    laddr.af = 4;
    laddr.ip[0] = 127;
    laddr.ip[3] = 1;

    uint8_t pd[64];
    uint32_t magic = PLR_CM_PD_MAGIC;
    for (int sub = 0; sub < 6; sub++) {
        memset(pd, 0, sizeof pd);
        for (int i = 0; i < 4; i++)
            pd[i] = (uint8_t)(magic >> (8 * i));
        for (int i = 0; i < 8; i++)
            pd[4 + i] = (uint8_t)(good_nonce >> (8 * i));
        memcpy(pd + 12, good_tag, 32);
        uint8_t plen = PLR_CM_PD_LEN;
        if (sub == 0)
            pd[12] ^= 0x01; /* 1-bit flipped HMAC tag */
        else if (sub == 1)
            pd[4] ^= 0x01; /* wrong nonce */
        else if (sub == 2)
            plen = 0; /* empty private_data */
        else if (sub == 3)
            pd[0] ^= 0x01; /* wrong magic */
        else if (sub == 4)
            plen = PLR_CM_PD_LEN - 1; /* 43-byte truncated private_data */
        else
            plen = PLR_CM_PD_MAX + 1; /* 57-byte oversize private_data (valid 44-byte HMAC prefix) */
        uint64_t rej0 = plr_cm_listener_rejected(lis);
        int ev = cm_direct_probe(&pfk_cm_ops, pb, &laddr, plen ? pd : NULL, plen);
        printf("  cmbadauth direct[%d] (len=%u): ev=%d rejected=%" PRIu64 "\n", sub, (unsigned)plen, ev,
               plr_cm_listener_rejected(lis) - rej0);
        CHECK(ev == PLR_CM_EV_REJECTED);
        CHECK(plr_cm_listener_rejected(lis) == rej0 + 1);
        CHECK(plr_cm_take(lis, tok) == NULL); /* pending token must still be unclaimed */
    }
    plr_cm_cancel(lis, tok);

    /* Part B: peerlink CM upgrade with tampered private_data (1=bad tag, 2=bad nonce, 3=empty) -> rejected, TCP */
    for (int bp = 1; bp <= 3; bp++) {
        __atomic_store_n(&peerlink_test_rdma_cm_bad_pd, bp, __ATOMIC_RELAXED);
        uint64_t rej0 = plr_cm_listener_rejected(lis);
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = 1;
        rca.cm_ops = &pfk_cm_ops;
        rca.cm_lis = lis;
        rcb.cm = 1;
        rcb.cm_ops = &pfk_cm_ops;
        rcb.retry_ms = UINT64_MAX;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
        struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
        CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
        CHECK(plr_cm_listener_rejected(lis) > rej0);
        if (la && lb) {
            uint64_t na = 0, s1 = 77 + (uint64_t)bp;
            send_frames(lb, &na, 10, &s1);
            CHECK(WAIT_FOR(atomic_load(&a->in) == 10, 5000));
            CHECK(atomic_load(&a->bad) == 0);
        }
        __atomic_store_n(&peerlink_test_rdma_cm_bad_pd, 0, __ATOMIC_RELAXED);
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    plr_cm_listener_close(lis);
    check_pools_clean(f, pa, pb, "cmbadauth");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* CM listener failure, dial/addr/route/connect/accept errors, fallback to TCP in auto mode, backoff & live re-offer,
 * mode=on refusal, and NO_RDMA=1 clean refusal. Catches PL_MUT_RDMA_CM_NOFALLBACK (cmnofallback). */
static void test_cm_fallback(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool_cfg pc = small_cfg();
    struct plr_pool *pa = plr_pool_open(pfk_cm_ops.verbs, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(pfk_cm_ops.verbs, &pc, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);

    /* 1. Listener creation failure */
    atomic_store(&f->fail_cm_listen, 1);
    struct plr_cm_listener *bad_lis = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
    CHECK(bad_lis == NULL && strstr(err, "listen failed") != NULL);
    atomic_store(&f->fail_cm_listen, 0);

    /* 2. Acceptor missing CM listener (cm_lis == NULL) -> auto falls back cleanly to TCP */
    {
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = 1;
        rca.cm_ops = &pfk_cm_ops;
        rca.cm_lis = NULL;
        rcb.cm = 1;
        rcb.cm_ops = &pfk_cm_ops;
        rcb.retry_ms = UINT64_MAX;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
        CHECK(!plink_is_rdma(lb));
        uint64_t na = 0, s1 = 101;
        send_frames(lb, &na, 10, &s1);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 10, 5000));
        CHECK(atomic_load(&a->bad) == 0);
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    struct plr_cm_listener *lis = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
    CHECK(lis != NULL);

    /* 3. CM dial / addr / route / connect / accept failures -> clean TCP fallback in auto mode */
    for (int kind = 0; kind < 5; kind++) {
        atomic_store(&f->fail_cm_dial, kind == 0);
        atomic_store(&f->fail_cm_addr, kind == 1);
        atomic_store(&f->fail_cm_route, kind == 2);
        atomic_store(&f->fail_cm_connect, kind == 3);
        atomic_store(&f->fail_cm_accept, kind == 4);
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = 1;
        rca.cm_ops = &pfk_cm_ops;
        rca.cm_lis = lis;
        rcb.cm = 1;
        rcb.cm_ops = &pfk_cm_ops;
        rcb.retry_ms = UINT64_MAX;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 5000));
        struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
        CHECK(la != NULL && !plink_is_rdma(la) && !plink_is_rdma(lb));
        if (la && lb) {
            uint64_t na = 0, s1 = 200 + (uint64_t)kind;
            send_frames(lb, &na, 10, &s1);
            CHECK(WAIT_FOR(atomic_load(&a->in) == 10, 5000));
            CHECK(atomic_load(&a->bad) == 0);
        }
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }
    atomic_store(&f->fail_cm_dial, 0);
    atomic_store(&f->fail_cm_addr, 0);
    atomic_store(&f->fail_cm_route, 0);
    atomic_store(&f->fail_cm_connect, 0);
    atomic_store(&f->fail_cm_accept, 0);

    /* 4. Live re-offer heals onto CM after transient dial failure with ZERO on_link churn */
    {
        atomic_store(&f->fail_cm_dial, 1);
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = 1;
        rca.cm_ops = &pfk_cm_ops;
        rca.cm_lis = lis;
        rcb.cm = 1;
        rcb.cm_ops = &pfk_cm_ops;
        rcb.retry_ms = 80;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(plink_up(lb) && !plink_is_rdma(lb), 5000));
        uint64_t na = 0, s1 = 301;
        send_frames(lb, &na, 5, &s1);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 5, 3000));
        atomic_store(&f->fail_cm_dial, 0);
        CHECK(WAIT_FOR(plink_is_rdma(lb), 4000));
        CHECK(atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1 && atomic_load(&a->downs) == 0 &&
              atomic_load(&b->downs) == 0);
        send_frames(lb, &na, 10, &s1);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 15, 5000));
        CHECK(atomic_load(&a->bad) == 0);
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    /* 5. mode=on refuses fallback on CM dial failure, then upgrades once CM heals */
    {
        atomic_store(&f->fail_cm_dial, 1);
        struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_ON), rcb = fast_rcfg(pb, PL_RDMA_ON);
        rca.cm = 1;
        rca.cm_ops = &pfk_cm_ops;
        rca.cm_lis = lis;
        rcb.cm = 1;
        rcb.cm_ops = &pfk_cm_ops;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        uint64_t off0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) >= off0 + 2, 3000));
        CHECK(!plink_up(lb) && atomic_load(&a->ups) == 0 && atomic_load(&b->ups) == 0);
        atomic_store(&f->fail_cm_dial, 0);
        CHECK(WAIT_FOR(plink_up(lb) && plink_is_rdma(lb) && atomic_load(&a->ups) == 1, 4000));
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);
    }

    /* 6. Missing cm_ops (NO_RDMA=1 / missing librdmacm): auto falls back to TCP, on refuses, plrdma_cm() clean */
    {
        struct pl_rdma_cfg rca = fast_rcfg(NULL, PL_RDMA_AUTO), rcb = fast_rcfg(pb, PL_RDMA_AUTO);
        rca.cm = 1;
        rcb.cm = 1;
        rcb.cm_ops = NULL;
        struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_NONE, &rca);
        struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_NONE, &rcb);
        int port = peerlink_listen(a->pl, 0);
        char addr[64];
        snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
        struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
        CHECK(WAIT_FOR(plink_up(lb) && !plink_is_rdma(lb), 3000));
        peerlink_free(b->pl);
        peerlink_free(a->pl);
        free(a);
        free(b);

        /* plrdma_cm() behavior in NO_RDMA=1 vs TSDB_RDMA_CM builds */
        errno = 0;
        const struct plr_cm_ops *real_cm = plrdma_cm(err, sizeof err);
#ifndef TSDB_RDMA_CM
        printf("  cmfallback NO_RDMA_CM: %s\n", err);
        CHECK(real_cm == NULL && errno == ENOSYS && strstr(err, "not in this build") != NULL);
#else
        printf("  cmfallback TSDB_RDMA_CM: %s\n", real_cm ? real_cm->name : err);
        CHECK(real_cm != NULL || (errno == ENOSYS && strstr(err, "RDMA") != NULL));
#endif
    }

    plr_cm_listener_close(lis);
    check_pools_clean(f, pa, pb, "cmfallback");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* Real-hardware rdma_cm self-test (--cm-self [DEV[:PORT]]): opens real plrdma_cm(), upgrades a peerlink over
 * real rdma_cm hardware (IB, RoCE, or iWARP), verifies unauthorized direct CM probe is rejected before rdma_accept,
 * transfers bidirectional frames, and checks both pools drain cleanly. */
static int cm_self_run(const char *dev_spec)
{
    char err[256];
    const struct plr_cm_ops *cm_ops = plrdma_cm(err, sizeof err);
    if (!cm_ops) {
        fprintf(stderr, "cm-self: %s\n", err);
        return 2;
    }
    char dev[64] = "";
    int dport = 0;
    if (dev_spec && *dev_spec) {
        const char *col = strchr(dev_spec, ':');
        size_t nl = col ? (size_t)(col - dev_spec) : strlen(dev_spec);
        if (nl >= sizeof dev)
            return 2;
        memcpy(dev, dev_spec, nl);
        dev[nl] = 0;
        if (col)
            dport = atoi(col + 1);
    }
    struct plr_pool_cfg pc = PLR_POOL_CFG_DEFAULT;
    pc.dev = dev[0] ? dev : NULL;
    pc.port = dport;
    pc.pool_bytes = (size_t)2 << 20; /* 2 MiB x 2 pools = 4 MiB, fits within 8 MiB RLIMIT_MEMLOCK */
    pc.rnr_retry = 0;
    struct plr_pool *pa = plr_pool_open(cm_ops->verbs, &pc, err, sizeof err);
    struct plr_pool *pb = pa ? plr_pool_open(cm_ops->verbs, &pc, err, sizeof err) : NULL;
    if (!pa || !pb) {
        fprintf(stderr, "cm-self: pool: %s\n", err);
        if (pa)
            plr_pool_close(pa);
        return 2;
    }
    const struct plr_port *pp = plr_pool_port(pa);
    struct plr_cm_addr bind = {0};
    bind.af = pp->cm_af ? pp->cm_af : 4;
    struct plr_cm_listener *lis = plr_cm_listen(cm_ops, &bind, err, sizeof err);
    if (!lis) {
        fprintf(stderr, "cm-self: listen: %s\n", err);
        plr_pool_close(pa);
        plr_pool_close(pb);
        return 2;
    }
    struct plr_cm_addr laddr;
    plr_cm_listener_addr(lis, &laddr);
    if (pp->cm_af) {
        laddr.af = pp->cm_af;
        memcpy(laddr.ip, pp->cm_ip, 16);
    }
    printf("cm-self: device %s port %u link_layer %s cm_port %u\n", dev[0] ? dev : "(auto)", (unsigned)pp->port,
           pp->link_layer == PLR_LL_IB ? "IB" : "ETH", (unsigned)laddr.port);

    /* 1. Verify an unauthorized direct CM connection with bad private_data is rejected on real hardware! */
    if (laddr.af) {
        uint8_t bad_pd[PLR_CM_PD_LEN];
        memset(bad_pd, 0x55, sizeof bad_pd);
        int ev = cm_direct_probe(cm_ops, pb, &laddr, bad_pd, sizeof bad_pd);
        printf("cm-self: unauthorized probe ev=%d rejected=%" PRIu64 "\n", ev, plr_cm_listener_rejected(lis));
        CHECK(ev == PLR_CM_EV_REJECTED);
        CHECK(plr_cm_listener_rejected(lis) >= 1);
    }

    /* 2. Full peerlink CM upgrade with PL_RDMA_ON and bidirectional traffic */
    struct pl_rdma_cfg rca = {0}, rcb = {0};
    rca.mode = PL_RDMA_ON;
    rca.pools[0] = pa;
    rca.npools = 1;
    rca.cm = 1;
    rca.cm_ops = cm_ops;
    rca.cm_lis = lis;
    rcb.mode = PL_RDMA_ON;
    rcb.pools[0] = pb;
    rcb.npools = 1;
    rcb.cm = 1;
    rcb.cm_ops = cm_ops;
    struct node *a = node_new_rdma(1, 200, 5000, PL_CHECK_FULL, &rca);
    struct node *b = node_new_rdma(2, 200, 5000, PL_CHECK_FULL, &rcb);
    int port = peerlink_listen(a->pl, 0);
    CHECK(port > 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *lb = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    CHECK(lb != NULL);
    CHECK(WAIT_FOR(plink_up(lb) && atomic_load(&a->ups) == 1 && atomic_load(&b->ups) == 1, 8000));
    struct plink *la = peerlink_find(a->pl, 2, PL_KIND_LOG);
    CHECK(la != NULL && plink_is_rdma(la) && plink_is_rdma(lb));
    if (la && lb && plink_is_rdma(la) && plink_is_rdma(lb)) {
        uint64_t na = 0, nb = 0, s1 = 41, s2 = 43;
        int n = 200;
        send_frames(la, &na, n, &s1);
        send_frames(lb, &nb, n, &s2);
        CHECK(WAIT_FOR(atomic_load(&a->in) == (uint64_t)n && atomic_load(&b->in) == (uint64_t)n, 15000));
        printf("cm-self: frames %" PRIu64 " / %" PRIu64 ", bad %" PRIu64 " / %" PRIu64 ", downs %d / %d\n",
               atomic_load(&a->in), atomic_load(&b->in), atomic_load(&a->bad), atomic_load(&b->bad),
               atomic_load(&a->downs), atomic_load(&b->downs));
        CHECK(atomic_load(&a->bad) == 0 && atomic_load(&b->bad) == 0);
        CHECK(atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    }
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    plr_cm_listener_close(lis);
    struct plr_pool_stats sa, sb;
    plr_pool_stats(pa, &sa);
    plr_pool_stats(pb, &sb);
    printf("cm-self: pools %u/%u and %u/%u free, lost %u %u, conns %u %u\n", (unsigned)sa.free, (unsigned)sa.slots,
           (unsigned)sb.free, (unsigned)sb.slots, (unsigned)sa.lost, (unsigned)sb.lost, (unsigned)sa.conns,
           (unsigned)sb.conns);
    CHECK(sa.free == sa.slots && sb.free == sb.slots && sa.lost == 0 && sb.lost == 0 && sa.conns == 0 && sb.conns == 0);
    plr_pool_close(pa);
    plr_pool_close(pb);
    free(a);
    free(b);
    printf("test_plrdma cm-self: %s (%d failures)\n", failures ? "FAILED" : "ok", failures);
    return failures ? 1 : 0;
}

/* ------------------------------------------------------------------------------------------------- two hosts */
/*
 * --verbs-listen ADDR --port-file F on one host, --verbs-dial ADDR:PORT on the other: the transport on real verbs
 * (docs/design-rdma.md §3, "verbs under peerlink"). ADDR is an Ethernet address of the hosts: the TCP connection
 * carries the two endpoints (as rd-upgrade's OFFER and ACCEPT will) and then stays as the connection's anchor, never
 * another byte. --tcp (the dialer's): the same link on that TCP connection itself, for the comparison; --log: a log
 * link, which compresses every frame (zstd-1), instead of a bulk link (unthrottled here), which does not. The listener
 * binds port 0 and writes "PORT PID" to F (atomically); it serves one session and exits.
 * A session: `check` (frames of random sizes both ways at once, every byte compared, both sides out of credits with
 * frames queued), then the dialer's bench: per frame size (--sizes), a BEGIN frame, N frames one way (--bytes in
 * all), the receiver's DONE with its elapsed time and CPU; Gbit/s from the sender's clock (BEGIN to DONE), CPU s/GB of
 * each process (getrusage: every thread), then END. Each pool must be whole after the link closed.
 */
static uint64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static uint64_t cpu_ns(void)
{
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    return ((uint64_t)ru.ru_utime.tv_sec + (uint64_t)ru.ru_stime.tv_sec) * 1000000000ull +
           ((uint64_t)ru.ru_utime.tv_usec + (uint64_t)ru.ru_stime.tv_usec) * 1000ull;
}

/* BEGIN (2): size, count; DONE (3): elapsed ns, cpu ns; END (4). Type 1 in a bench: the frame's number first. */
static void hosts_frame(struct node *nd, uint8_t type, const uint8_t *p, size_t n)
{
    uint64_t a = 0, b = 0;
    if (type != 4 && type != 1 && n != 16) {
        atomic_fetch_add(&nd->bad, 1);
        return;
    }
    if (type == 2 || type == 3) {
        memcpy(&a, p, 8);
        memcpy(&b, p + 8, 8);
    }
    switch (type) {
    case 1: {
        uint64_t i = 0;
        if (n >= 8)
            memcpy(&i, p, 8);
        if (n != atomic_load(&nd->bsize) || i != atomic_load(&nd->next))
            atomic_fetch_add(&nd->bad, 1);
        atomic_store(&nd->next, i + 1);
        if (atomic_fetch_add(&nd->in, 1) + 1 == atomic_load(&nd->bn)) {
            nd->b_t1 = now_ns();
            nd->b_cpu1 = cpu_ns();
            atomic_fetch_add(&nd->bdone, 1);
        }
        break;
    }
    case 2:
        nd->b_t0 = now_ns();
        nd->b_cpu0 = cpu_ns();
        atomic_store(&nd->bsize, a);
        atomic_store(&nd->bn, b);
        atomic_store(&nd->next, 0);
        atomic_store(&nd->in, 0);
        atomic_store(&nd->bench, 1);
        break;
    case 3:
        nd->r_ns = a;
        nd->r_cpu = b;
        atomic_fetch_add(&nd->replied, 1);
        break;
    case 4:
        atomic_store(&nd->ended, 1);
        break;
    }
}

/* the anchor: a plain socket (peerlink's own TCP transport is not exported) */
struct ttcp {
    struct pl_transport t;
    int fd;
};
static ssize_t ttcp_read(struct pl_transport *t, void *p, size_t n)
{
    return recv(((struct ttcp *)t)->fd, p, n, MSG_DONTWAIT);
}
static ssize_t ttcp_writev(struct pl_transport *t, const struct iovec *iov, int n)
{
    struct msghdr m;
    memset(&m, 0, sizeof m);
    m.msg_iov = (struct iovec *)iov;
    m.msg_iovlen = (size_t)n;
    return sendmsg(((struct ttcp *)t)->fd, &m, MSG_DONTWAIT | MSG_NOSIGNAL);
}
static int ttcp_poll_fds(struct pl_transport *t, int want, struct pollfd *pf, int *ready)
{
    pf[0].fd = ((struct ttcp *)t)->fd;
    pf[0].events = (short)(((want & PL_TR_IN) ? POLLIN : 0) | ((want & PL_TR_OUT) ? POLLOUT : 0));
    pf[0].revents = 0;
    *ready = 0;
    return 1;
}
static int ttcp_poll_ready(struct pl_transport *t, const struct pollfd *pf, int k)
{
    (void)t;
    int r = 0;
    if (k > 0 && (pf[0].revents & (POLLIN | POLLHUP | POLLERR)))
        r |= PL_TR_IN;
    if (k > 0 && (pf[0].revents & POLLOUT))
        r |= PL_TR_OUT;
    return r;
}
static void ttcp_close(struct pl_transport *t)
{
    close(((struct ttcp *)t)->fd);
    free(t);
}
static const struct pl_tr_ops ttcp_ops = {"tcp", ttcp_read, ttcp_writev, ttcp_poll_fds, ttcp_poll_ready, ttcp_close};

static struct pl_transport *ttcp_new(int fd)
{
    struct ttcp *t = calloc(1, sizeof *t);
    if (!t)
        exit(2);
    t->t.ops = &ttcp_ops;
    t->fd = fd;
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
    return &t->t;
}

/* plr_conn_peer_closed, the dialer's question at the end of a link on RDMA (a restart, or a failure to count?), when
 * a send of its own failed on the peer's drained queue pair before its link thread polled the anchor: the peer said
 * its end on the anchor before the drain, (eof) an EOF: an exit, not counted (catches nolook: it went by what the
 * link thread had read, nothing); (byte) the failure byte: counted; (none) nothing, the anchor open: a failure of the
 * fabric, counted (catches errasexit). */
static void peerlook_one(const char *name, int how)
{
    char err[256];
    struct plr_pool_cfg pc = small_cfg();
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    CHECK(pa && pb);
    if (!pa || !pb)
        exit(2);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);
    struct plr_conn *ca = plr_conn_new(pa, err, sizeof err), *cb = ca ? plr_conn_new(pb, err, sizeof err) : NULL;
    int sv[2];
    if (!ca || !cb || socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) {
        fprintf(stderr, "peerlook: %s\n", err);
        exit(2);
    }
    struct plr_ep ea, eb;
    plr_conn_ep(ca, &ea);
    plr_conn_ep(cb, &eb);
    CHECK(plr_conn_start(cb, &ea, err, sizeof err) == 0);
    CHECK(plr_conn_start(ca, &eb, err, sizeof err) == 0);
    struct pl_transport *ta = plr_conn_transport(ca, ttcp_new(sv[0])), *tb = plr_conn_transport(cb, ttcp_new(sv[1]));
    /* b ends: its word on the anchor first, then its queue pair to the error state (rd_close's order) */
    if (how == 0)
        CHECK(shutdown(sv[1], SHUT_WR) == 0);
    else if (how == 1)
        CHECK(write(sv[1], "", 1) == 1);
    pfk_fail_qp(f, eb.qpn);
    /* a sends and its send fails there; a's reads see the error, and nothing of a has looked at the anchor */
    uint8_t buf[256];
    memset(buf, 7, sizeof buf);
    struct iovec v = {buf, 100};
    CHECK(ta->ops->writev(ta, &v, 1) == 100);
    ssize_t r = -1;
    int e = EAGAIN;
    for (uint64_t end = now_ms() + 5000; now_ms() < end; usleep(1000)) {
        r = ta->ops->read(ta, buf, sizeof buf);
        e = errno;
        if (r >= 0 || e != EAGAIN)
            break;
    }
    int closed = plr_conn_peer_closed(ta);
    printf("  peerlook %s: a's read %zd (%s), plr_conn_peer_closed %d\n", name, r, r < 0 ? strerror(e) : "-", closed);
    CHECK(r < 0 && e == EIO);
    CHECK(closed == (how == 0));
    ta->ops->close(ta);
    tb->ops->close(tb);
    struct plr_pool_stats sa, sb;
    plr_pool_stats(pa, &sa);
    plr_pool_stats(pb, &sb);
    CHECK(sa.free == sa.slots && sb.free == sb.slots && sa.lost == 0 && sb.lost == 0);
    CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0 && atomic_load(&early_frees) == 0);
    atomic_store(&early_frees, 0);
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

static void test_peerlook(void)
{
    peerlook_one("eof", 0);
    peerlook_one("byte", 1);
    peerlook_one("none", 2);
}

static int full_io(int fd, void *p, size_t n, int wr)
{
    for (size_t k = 0; k < n;) {
        ssize_t r = wr ? send(fd, (uint8_t *)p + k, n - k, MSG_NOSIGNAL) : recv(fd, (uint8_t *)p + k, n - k, 0);
        if (r <= 0)
            return -1;
        k += (size_t)r;
    }
    return 0;
}

static int parse_addr(const char *s, struct sockaddr_in *sa, int need_port)
{
    char host[64];
    const char *c = strrchr(s, ':');
    size_t hl = c ? (size_t)(c - s) : strlen(s);
    if (hl >= sizeof host || (need_port && !c))
        return -1;
    memcpy(host, s, hl);
    host[hl] = 0;
    memset(sa, 0, sizeof *sa);
    sa->sin_family = AF_INET;
    sa->sin_port = htons(c ? (uint16_t)atoi(c + 1) : 0);
    return inet_pton(AF_INET, host, &sa->sin_addr) == 1 ? 0 : -1;
}

struct hosts_opt {
    const char *listen, *dial, *port_file, *dev, *sizes;
    int tcp, kind;
    uint64_t bytes;
    struct plr_pool_cfg cfg;
};

static void hosts_bench(struct node *nd, struct plink *l, struct pl_transport *t, const struct hosts_opt *o)
{
    char sizes[256];
    snprintf(sizes, sizeof sizes, "%s", o->sizes);
    for (char *sv = NULL, *tok = strtok_r(sizes, ",", &sv); tok; tok = strtok_r(NULL, ",", &sv)) {
        uint64_t size = strtoull(tok, NULL, 0), count = o->bytes / size;
        if (size < 8 || size > PL_FRAME_MAX)
            continue;
        if (count > 4000000)
            count = 4000000;
        if (count < 100)
            count = 100;
        uint8_t *b = malloc(size);
        fill(b, size, 0);
        struct plr_conn_stats s0, s1;
        memset(&s0, 0, sizeof s0);
        memset(&s1, 0, sizeof s1);
        if (!o->tcp)
            plr_conn_stats(t, &s0);
        uint64_t rep = atomic_load(&nd->replied), t0 = now_ns(), c0 = cpu_ns(), hdr[2] = {size, count};
        int rc = plink_send(l, 2, hdr, 16, 10000);
        for (uint64_t i = 0; rc == PL_OK && i < count; i++) {
            memcpy(b, &i, 8);
            rc = plink_send(l, 1, b, size, 10000);
        }
        free(b);
        CHECK(rc == PL_OK && WAIT_FOR(atomic_load(&nd->replied) > rep, 120000));
        uint64_t ns = now_ns() - t0, c = cpu_ns() - c0;
        if (!o->tcp)
            plr_conn_stats(t, &s1);
        double gb = (double)size * (double)count / 1e9;
        printf("bench %s %s %" PRIu64 ": %.2f Gbit/s, CPU s/GB sender %.3f receiver %.3f (%" PRIu64 " frames; receiver "
               "%.2f Gbit/s; messages %" PRIu64 ", credits in %" PRIu64 ", stalls %" PRIu64 ")\n",
               o->tcp ? "tcp" : "verbs", o->kind == PL_KIND_BULK ? "bulk" : "log", size, gb * 8 / ((double)ns / 1e9), (double)c / 1e9 / gb,
               (double)nd->r_cpu / 1e9 / gb, count, gb * 8 / ((double)nd->r_ns / 1e9), s1.msgs_out - s0.msgs_out,
               s1.credit_in - s0.credit_in, s1.stalls - s0.stalls);
        if (rc != PL_OK)
            return;
    }
}

static int hosts_run(const struct hosts_opt *o)
{
    int dialer = o->dial != NULL, fd = -1;
    struct sockaddr_in sa;
    if (parse_addr(dialer ? o->dial : o->listen, &sa, dialer) < 0) {
        fprintf(stderr, "bad address %s\n", dialer ? o->dial : o->listen);
        return 2;
    }
    if (dialer) {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        if (connect(fd, (struct sockaddr *)&sa, sizeof sa) < 0) {
            perror("connect");
            return 2;
        }
    } else {
        int ls = socket(AF_INET, SOCK_STREAM, 0);
        socklen_t sl = sizeof sa;
        if (bind(ls, (struct sockaddr *)&sa, sizeof sa) < 0 || listen(ls, 1) < 0 ||
            getsockname(ls, (struct sockaddr *)&sa, &sl) < 0) {
            perror("listen");
            return 2;
        }
        if (o->port_file) {
            char tmp[512];
            snprintf(tmp, sizeof tmp, "%s.tmp", o->port_file);
            FILE *f = fopen(tmp, "w");
            if (!f || fprintf(f, "%u %d\n", (unsigned)ntohs(sa.sin_port), (int)getpid()) < 0 || fclose(f) != 0 ||
                rename(tmp, o->port_file) < 0) {
                perror("port file");
                return 2;
            }
        }
        printf("PORT %u\n", (unsigned)ntohs(sa.sin_port));
        struct pollfd pf = {ls, POLLIN, 0};
        if (poll(&pf, 1, 120000) != 1 || (fd = accept(ls, NULL, NULL)) < 0) {
            fprintf(stderr, "no dialer within 120 s\n");
            return 2;
        }
        close(ls);
    }
    tsdb_nosigpipe(fd); /* where MSG_NOSIGNAL is 0 (src/compat.h) */
    uint8_t mode[2] = {(uint8_t)o->tcp, (uint8_t)o->kind}; /* the dialer's */
    if (full_io(fd, mode, 2, dialer) < 0 || (mode[1] != PL_KIND_LOG && mode[1] != PL_KIND_BULK)) {
        fprintf(stderr, "handshake: the peer went\n");
        return 2;
    }
    struct hosts_opt oo = *o;
    oo.tcp = mode[0];
    oo.kind = mode[1];
    o = &oo;
    struct plr_pool *pool = NULL;
    struct pl_transport *t;
    if (o->tcp) {
        t = ttcp_new(fd);
    } else {
        char err[256];
        const struct plr_ops *ops = plrdma_verbs(err, sizeof err);
        struct plr_pool_cfg c = o->cfg;
        c.dev = o->dev;
        pool = ops ? plr_pool_open(ops, &c, err, sizeof err) : NULL;
        struct plr_conn *conn = pool ? plr_conn_new(pool, err, sizeof err) : NULL;
        if (!conn) {
            fprintf(stderr, "verbs: %s\n", err);
            return 2;
        }
        struct plr_ep me, peer;
        uint8_t w[PLR_EP_LEN], r[PLR_EP_LEN];
        plr_conn_ep(conn, &me);
        plr_ep_encode(&me, w);
        if (full_io(fd, w, sizeof w, 1) < 0 || full_io(fd, r, sizeof r, 0) < 0 || plr_ep_decode(&peer, r, sizeof r) < 0) {
            fprintf(stderr, "endpoint exchange failed\n");
            return 2;
        }
        if (plr_conn_start(conn, &peer, err, sizeof err) < 0) {
            fprintf(stderr, "start: %s\n", err);
            return 2;
        }
        printf("verbs: lid %u qpn %u mtu %u -> lid %u qpn %u; slot %u, credits %u + %u\n", (unsigned)me.lid,
               (unsigned)me.qpn, (unsigned)me.mtu, (unsigned)peer.lid, (unsigned)peer.qpn, (unsigned)peer.slot,
               (unsigned)peer.data, (unsigned)peer.ctl);
        t = plr_conn_transport(conn, ttcp_new(fd));
    }
    uint32_t self = dialer ? 1 : 2, other = dialer ? 2 : 1;
    struct node *nd = node_new(self, 200, 5000);
    peerlink_set_bulk_rate(nd->pl, PL_RATE_UNLIMITED);
    CHECK(peerlink_test_attach(nd->pl, other, o->kind, dialer, (const uint8_t *)"host", 4, t) == 0);
    struct plink *l = NULL;
    WAIT_FOR((l = peerlink_find(nd->pl, other, o->kind)) != NULL && plink_up(l), 3000);
    CHECK(l != NULL);
    if (l) {
        int n = 2000; /* not --quick: the two sides must agree */
        uint64_t next = 0, rs = dialer ? 7 : 11;
        uint64_t c0 = cpu_ns(), t0 = now_ns();
        send_frames(l, &next, n, &rs);
        CHECK(WAIT_FOR(atomic_load(&nd->in) == (uint64_t)n, 60000));
        printf("check %s: %" PRIu64 " frames in, bad %" PRIu64 ", downs %d (%.0f ms, CPU %.0f ms)\n",
               o->tcp ? "tcp" : "verbs", atomic_load(&nd->in), atomic_load(&nd->bad), atomic_load(&nd->downs),
               (double)(now_ns() - t0) / 1e6, (double)(cpu_ns() - c0) / 1e6);
        CHECK(atomic_load(&nd->bad) == 0 && atomic_load(&nd->downs) == 0);
        if (dialer) {
            /* the listener's DONE of its check first: a BEGIN before it has counted would reset its count */
            CHECK(WAIT_FOR(atomic_load(&nd->replied) > 0, 60000));
            hosts_bench(nd, l, t, o);
            CHECK(plink_send(l, 4, NULL, 0, 10000) == PL_OK);
            CHECK(WAIT_FOR(atomic_load(&nd->downs) > 0, 30000)); /* the listener closes */
        } else {
            uint64_t z[2] = {0, 0}, done = 0;
            CHECK(plink_send(l, 3, z, 16, 10000) == PL_OK);
            while (!atomic_load(&nd->ended) && atomic_load(&nd->downs) == 0) {
                if (atomic_load(&nd->bdone) > done) {
                    done = atomic_load(&nd->bdone);
                    uint64_t r[2] = {nd->b_t1 - nd->b_t0, nd->b_cpu1 - nd->b_cpu0};
                    CHECK(plink_send(l, 3, r, 16, 10000) == PL_OK);
                }
                usleep(200);
            }
            CHECK(atomic_load(&nd->ended));
            CHECK(atomic_load(&nd->bad) == 0);
        }
    }
    peerlink_free(nd->pl);
    if (pool) {
        struct plr_pool_stats st;
        plr_pool_stats(pool, &st);
        printf("pool: %u/%u slots free, %u lost, %u connections\n", (unsigned)st.free, (unsigned)st.slots,
               (unsigned)st.lost, (unsigned)st.conns);
        CHECK(st.free == st.slots && st.lost == 0 && st.conns == 0);
        plr_pool_close(pool);
    }
    free(nd);
    printf("test_plrdma %s: %s (%d failures)\n", dialer ? "dial" : "listen", failures ? "FAILED" : "ok", failures);
    return failures ? 1 : 0;
}

/* Batched WR posting and conditional CQ arming (P-38): wrap pfk_ops with post_send_batch/post_recv_batch and
 * counters, verify multi-slot sends/receives hit batched doorbells, partial batch failure preserves D5 byte count
 * and drains cleanly, and rd_poll_fds skips arm() when already ready. */
static _Atomic uint64_t b_send_calls, b_send_wrs, b_recv_calls, b_recv_wrs, b_arm_calls;
static _Atomic int b_fail_send_after;

static int b_arm(struct plr_qp *q)
{
    atomic_fetch_add(&b_arm_calls, 1);
    return pfk_arm(q);
}

static int b_post_send_batch(struct plr_qp *q, const struct plr_send_wr *wrs, int count)
{
    atomic_fetch_add(&b_send_calls, 1);
    atomic_fetch_add(&b_send_wrs, (uint64_t)count);
    int lim = atomic_load(&b_fail_send_after);
    for (int i = 0; i < count; i++) {
        if (lim > 0 && i == lim) {
            errno = EIO;
            return i;
        }
        if (pfk_post_send(q, wrs[i].id, wrs[i].p, wrs[i].n, wrs[i].lkey, wrs[i].signaled) < 0)
            return i;
    }
    return count;
}

static int b_post_recv_batch(struct plr_qp *q, const struct plr_recv_wr *wrs, int count)
{
    atomic_fetch_add(&b_recv_calls, 1);
    atomic_fetch_add(&b_recv_wrs, (uint64_t)count);
    for (int i = 0; i < count; i++) {
        if (pfk_post_recv(q, wrs[i].id, wrs[i].p, wrs[i].n, wrs[i].lkey) < 0)
            return i;
    }
    return count;
}

static const struct plr_ops pfk_batch_ops = {
    "fake-batch",   pfk_dev_open,      pfk_dev_close, pfk_reg,        pfk_dereg,          pfk_qp_new,
    pfk_qp_rts,     pfk_qp_err,        pfk_qp_free,   pfk_fd,         b_arm,              pfk_take_events,
    pfk_poll,       pfk_post_send,     pfk_post_recv, b_post_send_batch, b_post_recv_batch};

static void test_batch(void)
{
    atomic_store(&b_send_calls, 0);
    atomic_store(&b_send_wrs, 0);
    atomic_store(&b_recv_calls, 0);
    atomic_store(&b_recv_wrs, 0);
    atomic_store(&b_arm_calls, 0);
    atomic_store(&b_fail_send_after, 0);
    char err[256];
    struct plr_pool_cfg c = small_cfg();
    c.data_slots = 8;
    c.send_slots = 12;
    struct rig r;
    memset(&r, 0, sizeof r);
    r.f = pfk_new();
    r.f->slow_flush = 1;
    r.pa = plr_pool_open(&pfk_batch_ops, &c, err, sizeof err);
    r.pb = plr_pool_open(&pfk_batch_ops, &c, err, sizeof err);
    CHECK(r.pa && r.pb);
    if (!r.pa || !r.pb) {
        pfk_free(r.f);
        return;
    }
    plr_pool_test_on_free(r.pa, on_free, r.f);
    plr_pool_test_on_free(r.pb, on_free, r.f);
    r.a = node_new(1, 100, 2000);
    r.b = node_new(2, 100, 2000);
    attach(&r);
    struct plink *la = link_of(r.a, 2), *lb = link_of(r.b, 1);
    CHECK(la && lb);
    if (la && lb) {
        int n = quick ? 80 : 200;
        uint64_t na = 0, nb = 0, s1 = 31, s2 = 37;
        send_frames(la, &na, n, &s1);
        send_frames(lb, &nb, n, &s2);
        CHECK(WAIT_FOR(atomic_load(&r.a->in) == (uint64_t)n && atomic_load(&r.b->in) == (uint64_t)n, 20000));
        uint64_t sc = atomic_load(&b_send_calls), sw = atomic_load(&b_send_wrs);
        uint64_t rc = atomic_load(&b_recv_calls), rw = atomic_load(&b_recv_wrs);
        printf("  batch: send batches %" PRIu64 " (%" PRIu64 " WRs), recv batches %" PRIu64 " (%" PRIu64 " WRs)\n", sc,
               sw, rc, rw);
        CHECK(atomic_load(&r.a->bad) == 0 && atomic_load(&r.b->bad) == 0);
        CHECK(atomic_load(&r.a->downs) == 0 && atomic_load(&r.b->downs) == 0);
        CHECK(sc > 0 && sw > sc);
        CHECK(rc > 0 && rw > rc);
    }
    rig_down(&r, "batch-link");

    /* Conditional CQ arming + partial post_send_batch failure */
    struct pfk_fab *f = pfk_new();
    f->slow_flush = 1;
    struct plr_pool *pa = plr_pool_open(&pfk_batch_ops, &c, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_batch_ops, &c, err, sizeof err);
    CHECK(pa && pb);
    if (pa && pb) {
        plr_pool_test_on_free(pa, on_free, f);
        plr_pool_test_on_free(pb, on_free, f);
        struct plr_conn *ca = plr_conn_new(pa, err, sizeof err), *cb = plr_conn_new(pb, err, sizeof err);
        CHECK(ca && cb);
        if (ca && cb) {
            struct plr_ep ea, eb;
            plr_conn_ep(ca, &ea);
            plr_conn_ep(cb, &eb);
            CHECK(plr_conn_start(ca, &eb, err, sizeof err) == 0);
            CHECK(plr_conn_start(cb, &ea, err, sizeof err) == 0);
            struct pl_transport *ta = plr_conn_transport(ca, NULL);
            struct pl_transport *tb = plr_conn_transport(cb, NULL);
            /* ready != 0 (PL_TR_OUT available) must NOT call arm() */
            struct pollfd pf[PL_TR_POLL_MAX];
            int ready = 0;
            uint64_t a0 = atomic_load(&b_arm_calls);
            CHECK(ta->ops->poll_fds(ta, PL_TR_OUT, pf, &ready) >= 1 && (ready & PL_TR_OUT));
            CHECK(atomic_load(&b_arm_calls) == a0);
            /* ready == 0 (PL_TR_IN with nothing received) MUST call arm() */
            CHECK(ta->ops->poll_fds(ta, PL_TR_IN, pf, &ready) >= 1 && ready == 0);
            CHECK(atomic_load(&b_arm_calls) == a0 + 1);
            /* Partial post_send_batch failure after 2 of 4 slots: writev returns exactly 2 * room bytes */
            uint32_t room = c.slot - PLR_HDR;
            uint8_t *buf = calloc(4, room);
            struct iovec iov = {buf, (size_t)4 * room};
            atomic_store(&b_fail_send_after, 2);
            ssize_t w = ta->ops->writev(ta, &iov, 1);
            atomic_store(&b_fail_send_after, 0);
            CHECK(w == (ssize_t)(2 * room));
            CHECK(ta->ops->writev(ta, &iov, 1) < 0 && errno == EIO);
            free(buf);
            ta->ops->close(ta);
            tb->ops->close(tb);
        }
        struct plr_pool_stats sa, sb;
        plr_pool_stats(pa, &sa);
        plr_pool_stats(pb, &sb);
        CHECK(sa.free == sa.slots && sb.free == sb.slots && sa.lost == 0 && sb.lost == 0);
        plr_pool_close(pa);
        plr_pool_close(pb);
    }
    CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0 && atomic_load(&early_frees) == 0);
    pfk_free(f);
    atomic_store(&early_frees, 0);
}

static long pfk_delivered_count(struct pfk_fab *f)
{
    pthread_mutex_lock(&f->mu);
    long d = f->delivered;
    pthread_mutex_unlock(&f->mu);
    return d;
}

static void test_inline_and_poll(void)
{
    static const uint32_t caps[] = {256u, 128u, 0u};
    for (size_t ci = 0; ci < sizeof caps / sizeof caps[0]; ci++) {
        char err[256];
        struct pfk_fab *f = pfk_new();
        f->max_inline_data = caps[ci];
        struct plr_pool_cfg c = small_cfg();
        struct plr_pool *pa = plr_pool_open(&pfk_ops, &c, err, sizeof err);
        struct plr_pool *pb = plr_pool_open(&pfk_ops, &c, err, sizeof err);
        CHECK(pa && pb);
        if (pa && pb) {
            struct plr_conn *ca = plr_conn_new(pa, err, sizeof err), *cb = plr_conn_new(pb, err, sizeof err);
            CHECK(ca && cb);
            if (ca && cb) {
                struct plr_ep ea, eb;
                plr_conn_ep(ca, &ea);
                plr_conn_ep(cb, &eb);
                CHECK(plr_conn_start(ca, &eb, err, sizeof err) == 0);
                CHECK(plr_conn_start(cb, &ea, err, sizeof err) == 0);
                struct pl_transport *ta = plr_conn_transport(ca, NULL);
                struct pl_transport *tb = plr_conn_transport(cb, NULL);

                /* Short message: 32 B payload -> 40 B wire frame. Also verifies single ibv_poll_cq on rd_read. */
                uint8_t msg[512], out[4096];
                memset(msg, 0x5a, sizeof msg);
                struct iovec iv = {msg, 32};
                CHECK(ta->ops->writev(ta, &iv, 1) == 32);
                CHECK(WAIT_FOR(pfk_delivered_count(f) >= 1, 2000));
                pthread_mutex_lock(&f->mu);
                long pc0 = f->poll_calls;
                pthread_mutex_unlock(&f->mu);
                ssize_t got = tb->ops->read(tb, out, sizeof out);
                pthread_mutex_lock(&f->mu);
                long pc1 = f->poll_calls;
                long inl1 = f->inline_sends, non1 = f->non_inline_sends;
                pthread_mutex_unlock(&f->mu);
                CHECK(got == 32 && memcmp(out, msg, 32) == 0);
                CHECK(pc1 - pc0 == 1); /* 1 CQE -> single poll(), no redundant second poll() in rd_read */
                if (caps[ci] >= 40)
                    CHECK(inl1 >= 1 && non1 == 0);
                else
                    CHECK(inl1 == 0 && non1 >= 1);

                /* Boundary sends: 248 B (+8 = 256) and 249 B (+8 = 257). Check counts before tb sends MSG_CREDIT. */
                iv = (struct iovec){msg, 248};
                CHECK(ta->ops->writev(ta, &iv, 1) == 248);
                iv = (struct iovec){msg, 249};
                CHECK(ta->ops->writev(ta, &iv, 1) == 249);
                CHECK(WAIT_FOR(pfk_delivered_count(f) >= 3, 2000));
                pthread_mutex_lock(&f->mu);
                long inl2 = f->inline_sends, non2 = f->non_inline_sends;
                pthread_mutex_unlock(&f->mu);
                if (caps[ci] == 256u) {
                    CHECK(inl2 == 2 && non2 == 1);
                } else if (caps[ci] == 128u) {
                    CHECK(inl2 == 1 && non2 == 2);
                } else {
                    CHECK(inl2 == 0 && non2 == 3);
                }
                size_t total = 0;
                for (int tries = 0; total < 248 + 249 && tries < 200; tries++) {
                    ssize_t r = tb->ops->read(tb, out + total, sizeof out - total);
                    if (r > 0)
                        total += (size_t)r;
                    else
                        usleep(1000);
                }
                CHECK(total == 248 + 249);
                /* Reading 2+ slots triggers an 8-byte MSG_CREDIT send, which must also be inline when cap >= 8. */
                pthread_mutex_lock(&f->mu);
                long inl_after = f->inline_sends, non_after = f->non_inline_sends;
                pthread_mutex_unlock(&f->mu);
                if (caps[ci] >= PLR_HDR)
                    CHECK(inl_after == inl2 + 1 && non_after == non2);
                else
                    CHECK(inl_after == 0 && non_after == non2 + 1);
                ta->ops->close(ta);
                tb->ops->close(tb);
                pthread_mutex_lock(&f->mu);
                long zs = f->zero_sends, inl3 = f->inline_sends;
                pthread_mutex_unlock(&f->mu);
                /* Drain markers (n == 0) must be posted and NEVER counted as inline sends. */
                CHECK(zs >= 2 && inl3 == inl_after);
            }
            plr_pool_close(pa);
            plr_pool_close(pb);
        }
        CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0);
        pfk_free(f);
    }
}

struct mt_tx_arg {
    struct pl_transport *t;
    int msgs;
    int errs;
};

static void *mt_tx_worker(void *p)
{
    struct mt_tx_arg *a = p;
    uint8_t buf[64];
    for (int i = 0; i < a->msgs; i++) {
        memset(buf, (uint8_t)(i & 0xff), sizeof buf);
        size_t off = 0;
        while (off < sizeof buf) {
            struct iovec iv = {buf + off, sizeof buf - off};
            ssize_t w = a->t->ops->writev(a->t, &iv, 1);
            if (w > 0)
                off += (size_t)w;
            else if (w < 0 && errno == EAGAIN)
                usleep(50);
            else {
                a->errs++;
                return NULL;
            }
        }
    }
    return NULL;
}

static void test_sized_windows(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg c = small_cfg();
    c.slot = 2048;
    c.data_slots = 12;
    c.ctl_slots = 4;
    c.send_slots = 16;
    c.pool_bytes = (size_t)96 * c.slot; /* fits 1x (24+4+24 = 52) + 1x fallback (12+4+16 = 32), leaving 12 */
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    CHECK(pa && pb);
    if (pa && pb) {
        struct plr_conn *c1 = plr_conn_new_sized(pa, 24, 0, 24, err, sizeof err);
        CHECK(c1 != NULL);
        struct plr_ep e1;
        if (c1) {
            plr_conn_ep(c1, &e1);
            CHECK(e1.data == 24 && e1.ctl == 4);
        }
        struct plr_pool_stats st;
        plr_pool_stats(pa, &st);
        CHECK(st.free == 96 - 52);

        /* Second bulk request sees only 44 free slots (< 52): must gracefully fall back to 12+4+16 = 32! */
        struct plr_conn *c2 = plr_conn_new_sized(pa, 24, 0, 24, err, sizeof err);
        CHECK(c2 != NULL);
        struct plr_ep e2;
        if (c2) {
            plr_conn_ep(c2, &e2);
            CHECK(e2.data == 12 && e2.ctl == 4);
        }
        plr_pool_stats(pa, &st);
        CHECK(st.free == 96 - 52 - 32);

        /* Pair c1 (24+4+24) with peer default (12+4+16) and stress concurrent MT worker TX + event-loop RX/poll/arm */
        struct plr_conn *p1 = plr_conn_new(pb, err, sizeof err);
        CHECK(p1 != NULL);
        if (c1 && p1) {
            struct plr_ep ep1;
            plr_conn_ep(p1, &ep1);
            CHECK(plr_conn_start(c1, &ep1, err, sizeof err) == 0);
            CHECK(plr_conn_start(p1, &e1, err, sizeof err) == 0);
            plr_conn_enable_mt(c1);
            struct pl_transport *ta = plr_conn_transport(c1, NULL);
            struct pl_transport *tb = plr_conn_transport(p1, NULL);

            /* Concurrent TX from worker thread + RX/poll_try/arm on main thread (c1), peer echoes on tb */
            struct mt_tx_arg wa = {.t = ta, .msgs = quick ? 80 : 200};
            pthread_t th;
            CHECK(pthread_create(&th, NULL, mt_tx_worker, &wa) == 0);
            size_t want_bytes = (size_t)wa.msgs * 64;
            size_t got_b = 0, got_a = 0;
            uint8_t rb[1024];
            for (int iter = 0; (got_b < want_bytes || got_a < want_bytes) && iter < 50000; iter++) {
                /* Peer reads from c1 and echoes back to c1 */
                if (got_b < want_bytes) {
                    ssize_t r = tb->ops->read(tb, rb, sizeof rb);
                    if (r > 0) {
                        got_b += (size_t)r;
                        size_t off = 0;
                        while (off < (size_t)r) {
                            struct iovec iv = {rb + off, (size_t)r - off};
                            ssize_t w = tb->ops->writev(tb, &iv, 1);
                            if (w > 0)
                                off += (size_t)w;
                            else
                                usleep(50);
                        }
                    }
                }
                /* Main thread polls, arms, and reads c1 concurrently with mt_tx_worker calling writev(ta) */
                int rm = plr_conn_poll_try(c1, PL_TR_IN);
                CHECK(rm >= 0);
                if (rm & PL_TR_IN) {
                    ssize_t r = ta->ops->read(ta, rb, sizeof rb);
                    if (r > 0)
                        got_a += (size_t)r;
                } else if ((iter & 7) == 0) {
                    CHECK(plr_conn_arm(c1, PL_TR_IN) >= 0);
                    (void)plr_conn_take_events(c1);
                } else {
                    usleep(50);
                }
            }
            pthread_join(th, NULL);
            CHECK(wa.errs == 0 && got_b == want_bytes && got_a == want_bytes);
            ta->ops->close(ta);
            tb->ops->close(tb);
            c1 = NULL;
            p1 = NULL;
        }
        if (c1)
            plr_conn_free(c1);
        if (c2)
            plr_conn_free(c2);
        if (p1)
            plr_conn_free(p1);
        plr_pool_stats(pa, &st);
        CHECK(st.free == 96 && st.lost == 0);
        plr_pool_stats(pb, &st);
        CHECK(st.free == 96 && st.lost == 0);
        plr_pool_close(pa);
        plr_pool_close(pb);
    }
    CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0);
    pfk_free(f);

    /* Non-CM plr_conn_new_sized must fall back gracefully when requested slots exceed pool->nslots,
     * while CM plr_conn_new_cm_sized must reject with ENOBUFS rather than silently posting fewer receives. */
    f = pfk_new();
    struct plr_pool_cfg ctiny = small_cfg();
    ctiny.slot = 1024;
    ctiny.data_slots = 12;
    ctiny.ctl_slots = 4;
    ctiny.send_slots = 16;
    ctiny.pool_bytes = (size_t)48 * ctiny.slot; /* 48 slots: fits default 32, smaller than requested 52 */
    struct plr_pool *ptiny = plr_pool_open(&pfk_ops, &ctiny, err, sizeof err);
    CHECK(ptiny != NULL);
    if (ptiny) {
        struct plr_conn *cfall = plr_conn_new_sized(ptiny, 24, 0, 24, err, sizeof err);
        CHECK(cfall != NULL);
        if (cfall) {
            struct plr_ep ef;
            plr_conn_ep(cfall, &ef);
            CHECK(ef.data == 12 && ef.ctl == 4);
            plr_conn_free(cfall);
        }
        struct plr_cm_addr baddr = {.af = 4, .port = 0};
        struct plr_cm_id *cid = pfk_cm_ops.listen(&baddr, &baddr, err, sizeof err);
        CHECK(cid != NULL);
        if (cid) {
            struct plr_ep peer = {0};
            plr_pool_ep_sized(ptiny, PLR_EP_F_CM, 12, 4, 16, &peer);
            errno = 0;
            struct plr_conn *ccm = plr_conn_new_cm_sized(ptiny, &pfk_cm_ops, cid, &peer, 0, 24, 0, 24, NULL, err, sizeof err);
            CHECK(ccm == NULL && errno == ENOBUFS);
            if (ccm)
                plr_conn_free(ccm);
            else
                pfk_cm_ops.destroy(cid);
        }
        plr_pool_close(ptiny);
    }
    CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0);
    pfk_free(f);

    /* 8-node 64 MiB capacity headroom test (min_conns=56): 28 bulk links opened first must NOT starve 28 latency links */
    f = pfk_new();
    struct plr_pool_cfg c64 = small_cfg();
    c64.slot = 1024;
    c64.data_slots = 12;
    c64.ctl_slots = 4;
    c64.send_slots = 16;
    c64.pool_bytes = (size_t)2048 * c64.slot; /* same 2048-slot ratio as default 64 MiB / 32 KiB */
    c64.min_conns = 56;
    struct plr_pool *p64 = plr_pool_open(&pfk_ops, &c64, err, sizeof err);
    CHECK(p64 != NULL);
    if (p64) {
        struct plr_conn *cs[56];
        memset(cs, 0, sizeof cs);
        int bulk_wide = 0, bulk_def = 0, lat_ok = 0;
        for (int i = 0; i < 28; i++) {
            cs[i] = plr_conn_new_sized(p64, 24, 0, 24, err, sizeof err);
            CHECK(cs[i] != NULL);
            if (cs[i]) {
                struct plr_ep ep;
                plr_conn_ep(cs[i], &ep);
                if (ep.data == 24)
                    bulk_wide++;
                else if (ep.data == 12)
                    bulk_def++;
            }
        }
        for (int i = 28; i < 56; i++) {
            cs[i] = plr_conn_new(p64, err, sizeof err);
            CHECK(cs[i] != NULL);
            if (cs[i])
                lat_ok++;
        }
        CHECK(bulk_wide == 12 && bulk_def == 16 && lat_ok == 28);
        for (int i = 0; i < 56; i++)
            if (cs[i])
                plr_conn_free(cs[i]);
        /* Same 8-node 64 MiB reserve check on the CM path: 28 concurrent bulk reserves BEFORE any CM QP take
         * must still leave room for all 28 latency links (12 wide + 16 default + 28 latency = 56). */
        uint32_t cm_res[56];
        memset(cm_res, 0, sizeof cm_res);
        int cm_wide = 0, cm_def = 0, cm_lat = 0;
        for (int i = 0; i < 28; i++) {
            uint16_t rd = 0, rk = 0, rs = 0;
            cm_res[i] = plr_pool_reserve_slots(p64, 24, 0, 24, &rd, &rk, &rs);
            CHECK(cm_res[i] > 0);
            if (rd == 24 && rs == 24)
                cm_wide++;
            else if (rd == 12 && rs == 16)
                cm_def++;
        }
        for (int i = 28; i < 56; i++) {
            uint16_t rd = 0, rk = 0, rs = 0;
            cm_res[i] = plr_pool_reserve_slots(p64, 0, 0, 0, &rd, &rk, &rs);
            CHECK(cm_res[i] == 32 && rd == 12 && rs == 16);
            if (cm_res[i] == 32)
                cm_lat++;
        }
        CHECK(cm_wide == 12 && cm_def == 16 && cm_lat == 28);
        /* Verify consuming one reservation via plr_conn_new_cm_sized zeroes its token and frees cleanly */
        struct plr_cm_addr cm_ba = {.af = 4, .port = 0};
        struct plr_cm_id *cm_id = pfk_cm_ops.listen(&cm_ba, &cm_ba, err, sizeof err);
        CHECK(cm_id != NULL);
        if (cm_id) {
            struct plr_ep peer = {0};
            plr_pool_ep_sized(p64, PLR_EP_F_CM, 24, 4, 24, &peer);
            struct plr_conn *cm_c = plr_conn_new_cm_sized(p64, &pfk_cm_ops, cm_id, &peer, 0, 24, 0, 24, &cm_res[0], err, sizeof err);
            CHECK(cm_c != NULL && cm_res[0] == 0);
            if (cm_c)
                plr_conn_free(cm_c);
            else
                pfk_cm_ops.destroy(cm_id);
        }
        for (int i = 0; i < 56; i++)
            plr_pool_unreserve_slots(p64, cm_res[i]);
        struct plr_pool_stats st64;
        plr_pool_stats(p64, &st64);
        CHECK(st64.free == 2048 && st64.lost == 0);
        plr_pool_close(p64);
    }
    CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0);
    pfk_free(f);

    /* End-to-end peerlink per-kind sizing (both direct verbs and rdma_cm Option C) */
    for (int cm = 0; cm <= 1; cm++) {
        f = pfk_new();
        f->slow_flush = 1;
        struct plr_pool_cfg cp = small_cfg();
        cp.slot = 2048;
        cp.data_slots = 12;
        cp.ctl_slots = 4;
        cp.send_slots = 16;
        cp.pool_bytes = (size_t)256 * cp.slot;
        struct plr_pool *pl_a = plr_pool_open(&pfk_ops, &cp, err, sizeof err);
        struct plr_pool *pl_b = plr_pool_open(&pfk_ops, &cp, err, sizeof err);
        CHECK(pl_a && pl_b);
        struct plr_cm_listener *la_cm = NULL, *lb_cm = NULL;
        if (cm) {
            la_cm = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
            lb_cm = plr_cm_listen(&pfk_cm_ops, NULL, err, sizeof err);
            CHECK(la_cm && lb_cm);
        }
        if (pl_a && pl_b && (!cm || (la_cm && lb_cm))) {
            struct pl_rdma_cfg rca = fast_rcfg(pl_a, PL_RDMA_ON);
            struct pl_rdma_cfg rcb = fast_rcfg(pl_b, PL_RDMA_ON);
            rca.data_slots[PL_KIND_BULK] = 24;
            rca.send_slots[PL_KIND_BULK] = 24;
            rcb.data_slots[PL_KIND_BULK] = 24;
            rcb.send_slots[PL_KIND_BULK] = 24;
            if (cm) {
                rca.cm = rcb.cm = 1;
                rca.cm_ops = rcb.cm_ops = &pfk_cm_ops;
                rca.cm_lis = la_cm;
                rcb.cm_lis = lb_cm;
            }
            struct node *a = node_new_rdma(1, 100, 2000, PL_CHECK_FULL, &rca);
            struct node *b = node_new_rdma(2, 100, 2000, PL_CHECK_FULL, &rcb);
            int port = peerlink_listen(a->pl, 0);
            char addr[64];
            snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
            struct plink *l_bulk = peerlink_dial(b->pl, 1, addr, PL_KIND_BULK);
            struct plink *l_log = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
            CHECK(l_bulk && l_log);
            CHECK(WAIT_FOR(plink_is_rdma(l_bulk) && plink_is_rdma(l_log), 5000));
            struct plr_pool_stats sta, stb;
            plr_pool_stats(pl_a, &sta);
            plr_pool_stats(pl_b, &stb);
            /* BULK took 24+4+24=52 slots, LOG took 12+4+16=32 slots -> 84 slots used per side */
            CHECK(sta.slots - sta.free == 84 && stb.slots - stb.free == 84);
            uint64_t na = 0, s1 = 41;
            send_frames(l_bulk, &na, 30, &s1);
            CHECK(WAIT_FOR(atomic_load(&a->in) == 30, 5000));
            send_frames(l_log, &na, 30, &s1);
            CHECK(WAIT_FOR(atomic_load(&a->in) == 60, 5000));
            CHECK(atomic_load(&a->bad) == 0);
            peerlink_free(b->pl);
            peerlink_free(a->pl);
            free(b);
            free(a);
        }
        plr_cm_listener_close(la_cm);
        plr_cm_listener_close(lb_cm);
        if (pl_a)
            plr_pool_close(pl_a);
        if (pl_b)
            plr_pool_close(pl_b);
        CHECK(pfk_live_qps(f) == 0 && atomic_load(&f->violations) == 0);
        pfk_free(f);
    }
}

/* ------------------------------------------------------------------------------------------------- shares */

static struct plr_pool_cfg shape_cfg(uint32_t mb)
{
    /* the slots per connection and in the pool of a pool of `mb` MiB, in slots of 1 KiB: the memlock limit of a test
     * machine is 8 MiB, and nothing is sent here */
    struct plr_pool_cfg c = PLR_POOL_CFG_DEFAULT;
    plr_pool_shape(mb, &c);
    c.rnr_retry = 0;
    c.pool_bytes = c.pool_bytes / c.slot * 1024;
    c.slot = 1024;
    return c;
}

/* Every link of a cluster gets a queue pair, whatever order they come up in: 2 links of each of 8 kinds to every other
 * server. Before plr_pool_expect the first links took the pool of a cluster of 7 servers and the logs' links, the last
 * to come up, were refused for ever. */
static void test_share(void)
{
    static const struct {
        uint32_t mb, peers;
        int fits; /* every link, at some window */
    } t[] = {{64, 2, 1}, {64, 4, 1}, {64, 6, 1}, {64, 7, 1}, {128, 6, 1}, {256, 3, 1}, {256, 6, 1}, {1, 4, 1}, {1, 6, 0}};
    char err[256];
    for (size_t i = 0; i < sizeof t / sizeof t[0]; i++)
        for (int cm = 0; cm <= 1; cm++) {
            struct pfk_fab *f = pfk_new();
            struct plr_pool_cfg c = shape_cfg(t[i].mb);
            struct plr_pool *p = plr_pool_open(&pfk_ops, &c, err, sizeof err);
            CHECK(p != NULL);
            if (!p) {
                pfk_free(f);
                continue;
            }
            uint32_t want = t[i].peers * 16;
            struct plr_pool_plan pn;
            uint32_t fits = plr_pool_expect(p, want, 16, &pn);
            CHECK((fits == want) == t[i].fits);
            if (!t[i].fits) { /* what the operator is told to set holds them */
                uint32_t mb = plr_pool_mb_for(want);
                struct plr_pool_cfg c2 = shape_cfg(mb);
                CHECK(mb >= 64 && c2.pool_bytes / c2.slot / (2 + c2.ctl_slots + 2) >= want);
                want = fits;
            }
            uint16_t bulk_d = t[i].mb >= 64 && t[i].mb < 256 ? 24 : 0;
            struct plr_conn *cs[112] = {0};
            uint32_t res[112] = {0}, got = 0, wide = 0, least = 65535;
            for (uint32_t k = 0; k < want; k++) {
                uint16_t ask = k < want / 2 ? bulk_d : 0, d = 0, kk = 0, s = 0; /* the wide windows ask first */
                if (cm) {
                    res[k] = plr_pool_reserve_slots(p, ask, 0, ask, &d, &kk, &s);
                    got += res[k] > 0;
                } else {
                    cs[k] = plr_conn_new_sized(p, ask, 0, ask, err, sizeof err);
                    if (cs[k]) {
                        struct plr_ep e;
                        plr_conn_ep(cs[k], &e);
                        d = e.data;
                        got++;
                    }
                }
                wide += d == 24;
                if (d && d < least)
                    least = d;
            }
            printf("  share: %u MiB, %u other servers%s: %u of %u links, at least %u of %u data slots, %u wide\n",
                   (unsigned)t[i].mb, (unsigned)t[i].peers, cm ? " (cm)" : "", (unsigned)got, (unsigned)want,
                   (unsigned)least, (unsigned)c.data_slots, (unsigned)wide);
            CHECK(got == want && least >= pn.data);
            if (t[i].mb == 64 && t[i].peers == 2)
                CHECK(wide == want / 2 && least == 12); /* a small cluster loses nothing */
            for (uint32_t k = 0; k < want; k++) {
                if (cs[k])
                    plr_conn_free(cs[k]);
                plr_pool_unreserve_slots(p, res[k]);
            }
            struct plr_pool_stats st;
            plr_pool_stats(p, &st);
            CHECK(st.free == st.slots && st.conns == 0);
            plr_pool_close(p);
            pfk_free(f);
        }
}

/* a stream in one direction: messages of random lengths in, whatever comes out checked */
struct pat {
    uint64_t out, in, x;
    int bad;
};

static uint8_t pat_at(uint64_t i) { return (uint8_t)(i * 131 + (i >> 8) * 7 + 3); }

static int pat_send(struct pat *p, struct pl_transport *from)
{
    uint8_t b[6000];
    p->x = p->x * 6364136223846793005ull + 1442695040888963407ull;
    size_t n = 1 + (size_t)(p->x >> 40) % sizeof b;
    for (size_t i = 0; i < n; i++)
        b[i] = pat_at(p->out + i);
    struct iovec iv = {b, n};
    ssize_t w = from->ops->writev(from, &iv, 1);
    if (w > 0)
        p->out += (uint64_t)w;
    else if (w == 0 || errno != EAGAIN)
        p->bad++;
    return w > 0;
}

static int pat_recv(struct pat *p, struct pl_transport *to)
{
    uint8_t b[6000];
    ssize_t r = to->ops->read(to, b, sizeof b);
    for (ssize_t i = 0; i < r; i++)
        p->bad += b[i] != pat_at(p->in + (uint64_t)i);
    if (r > 0)
        p->in += (uint64_t)r;
    else if (r == 0 || errno != EAGAIN)
        p->bad++;
    /* as the link's thread does before it waits: credits that found the send ring full go out here */
    struct pollfd pf[PL_TR_POLL_MAX];
    int ready = 0;
    (void)to->ops->poll_fds(to, PL_TR_IN, pf, &ready);
    return r > 0;
}

/* everything sent has arrived, in both directions; 0 when nothing moves for 5 s */
static int pat_drain(struct pat *ab, struct pat *ba, struct pl_transport *ta, struct pl_transport *tb)
{
    uint64_t last = now_ms();
    while ((ab->in < ab->out || ba->in < ba->out) && now_ms() < last + 5000)
        if (pat_recv(ab, tb) | pat_recv(ba, ta))
            last = now_ms();
    return ab->in == ab->out && ba->in == ba->out;
}

/* A connection that took more than its share gives slots back while bytes flow both ways, until the connections still
 * to come fit; the stream stays whole, no send finds an empty ring, no slot goes back under a work request, and the
 * smaller window goes on carrying a stream in one direction (its credits come back). */
static void test_shrink(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg c = small_cfg();
    c.slot = 2048;
    c.data_slots = 12;
    c.ctl_slots = 4;
    c.send_slots = 16;
    c.pool_bytes = (size_t)96 * c.slot;
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);
    struct plr_pool_plan pn;
    CHECK(plr_pool_expect(pa, 2, 0, &pn) == 2 && pn.data == 12);
    struct plr_conn *ca = plr_conn_new_sized(pa, 24, 0, 24, err, sizeof err);
    struct plr_conn *cb = plr_conn_new_sized(pb, 24, 0, 24, err, sizeof err);
    CHECK(ca && cb);
    struct plr_ep ea, eb;
    plr_conn_ep(ca, &ea);
    plr_conn_ep(cb, &eb);
    CHECK(ea.data == 24);
    CHECK(plr_conn_start(ca, &eb, err, sizeof err) == 0 && plr_conn_start(cb, &ea, err, sizeof err) == 0);
    struct pl_transport *ta = plr_conn_transport(ca, NULL), *tb = plr_conn_transport(cb, NULL);
    struct pat ab = {.x = 11}, ba = {.x = 29};
    for (int i = 0; i < 200; i++) {
        pat_send(&ab, ta);
        pat_send(&ba, tb);
        pat_recv(&ab, tb);
        pat_recv(&ba, ta);
    }
    CHECK(pat_drain(&ab, &ba, ta, tb));
    struct plr_conn_stats cst;
    CHECK(WAIT_FOR((pat_recv(&ab, tb), pat_recv(&ba, ta), plr_conn_stats(ta, &cst), cst.credits >= 16), 5000));
    plr_conn_ep(ca, &ea);
    CHECK(ea.data == 24); /* nobody is missing anything: it keeps its window */
    /* four more servers: 5 connections of 16 slots are missing, 44 slots are free */
    CHECK(plr_pool_expect(pa, 6, 0, &pn) == 6 && pn.data + pn.ctl + pn.send == 16);
    struct plr_pool_stats st;
    uint64_t end = now_ms() + 20000;
    do {
        pat_send(&ba, tb);
        usleep(300); /* there when `a` reads below */
        atomic_store(&f->hold, 1); /* the NIC stands still: the sends that fill the ring of `a` are in flight */
        for (int i = 0; i < 12; i++)
            pat_send(&ab, ta);
        pat_recv(&ba, ta);
        atomic_store(&f->hold, 0);
        while (pat_recv(&ab, tb))
            ;
        plr_pool_stats(pa, &st);
    } while (st.free < 80 && now_ms() < end && !ab.bad && !ba.bad);
    plr_conn_ep(ca, &ea);
    printf("  shrink: %u of 96 slots free, the connection's window now %u data slots (share %u), %" PRIu64 " and %" PRIu64
           " bytes\n",
           (unsigned)st.free, (unsigned)ea.data, (unsigned)pn.data, ab.in, ba.in);
    CHECK(st.free == 80 && ea.data == pn.data && st.conns == 1);
    /* the five fit now; the sixth has the smallest window or nothing */
    struct plr_conn *more[5] = {0};
    for (int i = 0; i < 5; i++) {
        more[i] = plr_conn_new_sized(pa, 24, 0, 24, err, sizeof err);
        CHECK(more[i] != NULL);
    }
    /* only one way now: the credits of the smaller window travel in CREDIT messages of their own */
    uint64_t in0 = ba.in, last = now_ms();
    while (ba.in < in0 + (quick ? 400000u : 4000000u) && !ba.bad && now_ms() < last + 5000)
        if (pat_send(&ba, tb) | pat_recv(&ba, ta))
            last = now_ms();
    CHECK(ba.in >= in0 + (quick ? 400000u : 4000000u));
    CHECK(pat_drain(&ab, &ba, ta, tb) && !ab.bad && !ba.bad);
    /* The window to its end, again and again, with nobody reading: `b` stops where its credits do, and every message it had
     * credit for finds a posted receive. The stream above sends one and reads one, so a credit returned for a slot that went
     * back to the pool (the bug shrinkcredit) showed only where the reader happened to fall behind: it survived under TSan. */
    for (int r = 0; r < 50 && !ba.bad; r++) {
        for (uint64_t moved = now_ms(); now_ms() < moved + 5 && !ba.bad;) /* a full send ring drains: more may go */
            if (pat_send(&ba, tb))
                moved = now_ms();
        while (pat_recv(&ba, ta))
            ;
    }
    CHECK(pat_drain(&ab, &ba, ta, tb) && !ab.bad && !ba.bad);
    for (int i = 0; i < 5; i++)
        if (more[i])
            plr_conn_free(more[i]);
    ta->ops->close(ta);
    tb->ops->close(tb);
    check_pools_clean(f, pa, pb, "shrink");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
}

/* Two links hold a whole pool and are idle; the cluster grows and a third is dialed (mode on: RDMA or nothing). The
 * open links shrink on their PINGs alone, neither goes down, and the third comes up on RDMA. */
static void test_grow(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg c = small_cfg();
    c.slot = 2048;
    c.data_slots = 12;
    c.ctl_slots = 4;
    c.send_slots = 16;
    c.pool_bytes = (size_t)64 * c.slot;
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    CHECK(pa && pb);
    plr_pool_test_on_free(pa, on_free, f);
    plr_pool_test_on_free(pb, on_free, f);
    struct plr_pool_plan pn;
    plr_pool_expect(pa, 2, 0, &pn);
    plr_pool_expect(pb, 2, 0, &pn);
    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_ON), rcb = fast_rcfg(pb, PL_RDMA_ON);
    struct node *a = node_new_rdma(1, 20, 5000, PL_CHECK_NONE, &rca);
    struct node *b = node_new_rdma(2, 20, 5000, PL_CHECK_NONE, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *l1 = peerlink_dial(b->pl, 1, addr, PL_KIND_FWD), *l2 = peerlink_dial(b->pl, 1, addr, PL_KIND_CHUNK);
    CHECK(WAIT_FOR(plink_is_rdma(l1) && plink_is_rdma(l2) && atomic_load(&a->ups) == 2, 10000));
    struct plr_pool_stats st;
    plr_pool_stats(pa, &st);
    CHECK(st.free == 0);
    plr_pool_expect(pa, 4, 0, &pn);
    plr_pool_expect(pb, 4, 0, &pn);
    struct plink *l3 = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    int up = WAIT_FOR(plink_is_rdma(l3) && atomic_load(&a->ups) == 3, 10000);
    plr_pool_stats(pa, &st);
    printf("  grow: the third link is %s, %u of 64 slots free, %d links went down\n", up ? "up on rdma" : "not up",
           (unsigned)st.free, atomic_load(&a->downs) + atomic_load(&b->downs));
    CHECK(up && atomic_load(&a->downs) == 0 && atomic_load(&b->downs) == 0);
    uint64_t n = 0, s1 = 43;
    if (up) {
        send_frames(l3, &n, 50, &s1);
        CHECK(WAIT_FOR(atomic_load(&a->in) == 50, 5000) && atomic_load(&a->bad) == 0);
    }
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "grow");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

/* Mode on and a peer whose pool is full: the link is tried again at the growing gap of any failed dial (20 ms doubled
 * to 100 here), not at the shortest one after every handshake, the log says it once, and the link comes up as soon as
 * the pool has room. In a cluster of 7 servers the refused links came 20 times a second and wrote 150 MB of log. */
static void test_refused(void)
{
    char err[256];
    struct pfk_fab *f = pfk_new();
    struct plr_pool_cfg c = small_cfg(), one = small_cfg();
    one.pool_bytes = (size_t)16 * one.slot;
    struct plr_pool *pa = plr_pool_open(&pfk_ops, &one, err, sizeof err); /* room for one connection */
    struct plr_pool *pb = plr_pool_open(&pfk_ops, &c, err, sizeof err);
    CHECK(pa && pb);
    struct pl_rdma_cfg rca = fast_rcfg(pa, PL_RDMA_ON), rcb = fast_rcfg(pb, PL_RDMA_ON);
    struct node *a = node_new_rdma(1, 100, 5000, PL_CHECK_NONE, &rca);
    struct node *b = node_new_rdma(2, 100, 5000, PL_CHECK_NONE, &rcb);
    int port = peerlink_listen(a->pl, 0);
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    struct plink *l1 = peerlink_dial(b->pl, 1, addr, PL_KIND_CHUNK);
    CHECK(WAIT_FOR(plink_is_rdma(l1) && atomic_load(&a->ups) == 1, 10000));
    FILE *log = tmpfile();
    CHECK(log != NULL);
    fflush(stderr);
    int keep = dup(2);
    if (log && keep >= 0)
        dup2(fileno(log), 2);
    uint64_t o0 = __atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED);
    struct plink *l2 = peerlink_dial(b->pl, 1, addr, PL_KIND_LOG);
    int seen = WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) > o0, 10000);
    uint64_t t0 = now_ms();
    seen = seen && WAIT_FOR(__atomic_load_n(&peerlink_test_rdma_offers, __ATOMIC_RELAXED) >= o0 + 12, 30000);
    uint64_t took = now_ms() - t0;
    if (log && keep >= 0) {
        fflush(stderr);
        dup2(keep, 2);
    }
    if (keep >= 0)
        close(keep);
    int lines = 0;
    char ln[1024];
    if (log) {
        rewind(log);
        while (fgets(ln, sizeof ln, log)) {
            if (!lines++)
                printf("  refused: %s", ln);
        }
        fclose(log);
    }
    printf("  refused: 11 more attempts in %" PRIu64 " ms, %d lines of log\n", took, lines);
    /* 11 gaps of at least half of 20, 40, 80, 100, 100...: 470 ms, however fast the machine; a slow one takes longer */
    CHECK(seen && took >= 450);
    CHECK(lines >= 2 && lines <= 4); /* the cause and what became of the link, on either side */
    CHECK(!plink_up(l2) && plink_is_rdma(l1) && atomic_load(&a->downs) == 0);
    plink_stop(l1);
    CHECK(WAIT_FOR(plink_is_rdma(l2), 10000));
    peerlink_free(b->pl);
    peerlink_free(a->pl);
    check_pools_clean(f, pa, pb, "refused");
    plr_pool_close(pa);
    plr_pool_close(pb);
    pfk_free(f);
    free(a);
    free(b);
}

static const struct {
    const char *name;
    int m;
    int is_pl; /* 1: peerlink_mutant, 0: plrdma_mutant */
} mutants[] = {{"writtencqe", PLR_MUT_WRITTENCQE, 0},   {"noctl", PLR_MUT_NOCTL, 0},
               {"ctlstorm", PLR_MUT_CTLSTORM, 0},       {"pausectl", PLR_MUT_PAUSECTL, 0},
               {"nodrain", PLR_MUT_NODRAIN, 0},         {"unsigearly", PLR_MUT_UNSIGEARLY, 0},
               {"nocredit", PLR_MUT_NOCREDIT, 0},       {"splitoff", PLR_MUT_SPLITOFF, 0},
               {"room", PLR_MUT_ROOM, 0},               {"crown", PLR_MUT_CROWN, 0},
               {"norecvmark", PLR_MUT_NORECVMARK, 0},   {"norearm", PLR_MUT_NOREARM, 0},
               {"anchorbyte", PLR_MUT_ANCHORBYTE, 0},   {"settleready", PL_MUT_RDMA_SETTLEREADY, 1},
               {"noauth", PL_MUT_RDMA_NOAUTH, 1},       {"keepqueue", PL_MUT_RDMA_KEEPQUEUE, 1},
               {"seqbump", PL_MUT_RDMA_SEQBUMP, 1},     {"nobackoff", PL_MUT_RDMA_NOBACKOFF, 1},
               {"noipoib", PL_MUT_NOIPOIB, 1},          {"cmnoauth", PLR_MUT_CM_NOAUTH, 0},
               {"cmnofallback", PL_MUT_RDMA_CM_NOFALLBACK, 1}, {"nofailbyte", PLR_MUT_NOFAILBYTE, 0},
               {"failbytealways", PLR_MUT_FAILBYTEALWAYS, 0}, {"closenoeof", PLR_MUT_CLOSENOEOF, 0},
               {"nolook", PLR_MUT_NOLOOK, 0},           {"errasexit", PLR_MUT_ERRASEXIT, 0},
               {"noheadroom", PLR_MUT_NOHEADROOM, 0},
               {"noshare", PLR_MUT_NOSHARE, 0},         {"noshrink", PLR_MUT_NOSHRINK, 0},
               {"shrinkcredit", PLR_MUT_SHRINKCREDIT, 0}, {"shrinklive", PLR_MUT_SHRINKLIVE, 0},
               {"oldquarter", PLR_MUT_OLDQUARTER, 0},   {"eagerredial", PL_MUT_RDMA_EAGERREDIAL, 1},
               {"sayall", PL_MUT_RDMA_SAYALL, 1},
               {"gonoeof", PL_MUT_RDMA_GONOEOF, 1},     {"gonobyte", PL_MUT_RDMA_GONOBYTE, 1}};

int main(int argc, char **argv)
{
    const char *only = NULL;
    int cm_self = 0;
    const char *cm_self_dev = NULL;
    struct hosts_opt ho;
    memset(&ho, 0, sizeof ho);
    ho.cfg = (struct plr_pool_cfg)PLR_POOL_CFG_DEFAULT;
    ho.cfg.pool_bytes = (size_t)4 << 20; /* the test servers' memlock is 8 MB */
    ho.cfg.rnr_retry = 0; /* a SEND that finds no posted receive fails the queue pair: the credit rule on real verbs */
    ho.sizes = "4096,16384,65536,262144,1048576,4194304";
    ho.bytes = (uint64_t)4 << 30;
    ho.kind = PL_KIND_BULK; /* frames as they are: the bulk link does not compress */
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--quick"))
            quick = 1;
        else if (!strcmp(argv[i], "--cm-self")) {
            cm_self = 1;
            if (i + 1 < argc && argv[i + 1][0] != '-')
                cm_self_dev = argv[++i];
        } else if (!strcmp(argv[i], "--verbs-listen") && i + 1 < argc)
            ho.listen = argv[++i];
        else if (!strcmp(argv[i], "--verbs-dial") && i + 1 < argc)
            ho.dial = argv[++i];
        else if (!strcmp(argv[i], "--port-file") && i + 1 < argc)
            ho.port_file = argv[++i];
        else if (!strcmp(argv[i], "--dev") && i + 1 < argc)
            ho.dev = argv[++i];
        else if (!strcmp(argv[i], "--sizes") && i + 1 < argc)
            ho.sizes = argv[++i];
        else if (!strcmp(argv[i], "--bytes") && i + 1 < argc)
            ho.bytes = strtoull(argv[++i], NULL, 0);
        else if (!strcmp(argv[i], "--tcp"))
            ho.tcp = 1;
        else if (!strcmp(argv[i], "--log"))
            ho.kind = PL_KIND_LOG; /* zstd-1 on every frame, as the log link does */
        else if (!strcmp(argv[i], "--slot") && i + 1 < argc)
            ho.cfg.slot = (uint32_t)strtoul(argv[++i], NULL, 0);
        else if (!strcmp(argv[i], "--credits") && i + 1 < argc)
            ho.cfg.data_slots = (uint16_t)strtoul(argv[++i], NULL, 0);
        else if (!strcmp(argv[i], "--send-slots") && i + 1 < argc)
            ho.cfg.send_slots = (uint16_t)strtoul(argv[++i], NULL, 0);
        else if (!strcmp(argv[i], "--rnr-retry") && i + 1 < argc)
            ho.cfg.rnr_retry = (uint8_t)strtoul(argv[++i], NULL, 0);
        else if (!strcmp(argv[i], "--only") && i + 1 < argc)
            only = argv[++i];
        else if (!strcmp(argv[i], "--mutant") && i + 1 < argc) {
            const char *m = argv[++i];
            size_t k = 0;
            while (k < sizeof mutants / sizeof mutants[0] && strcmp(mutants[k].name, m))
                k++;
            if (k == sizeof mutants / sizeof mutants[0]) {
                fprintf(stderr, "unknown mutant %s\n", m);
                return 2;
            }
            if (mutants[k].is_pl)
                peerlink_mutant = mutants[k].m;
            else
                plrdma_mutant = mutants[k].m;
            printf("MUTANT %s\n", m);
        } /* else: the scratch directory, unused */
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (cm_self)
        return cm_self_run(cm_self_dev);
    if (ho.listen || ho.dial)
        return hosts_run(&ho);
    static const struct {
        const char *name;
        void (*fn)(void);
    } cases[] = {{"ep", test_ep},             {"pool", test_pool},         {"basic", test_basic}, {"poolbusy", test_poolbusy},
                 {"pause", test_pause},       {"storm", test_storm},       {"written", test_written},
                 {"qperr", test_qperr},       {"asym", test_asym},         {"anchor", test_anchor},
                 {"wakeup", test_wakeup},     {"errors", test_errors},     {"upgrade", test_upgrade},
                 {"lateready", test_lateready}, {"abortseq", test_abortseq}, {"golost", test_golost},
                 {"declines", test_declines}, {"badauth", test_badauth},   {"backoff", test_backoff},
                 {"peerclosed", test_peer_closed}, {"gorestart", test_go_restart}, {"gofail", test_go_fail},
                 {"peerlook", test_peerlook},  {"backoffacc", test_backoff_acceptor},
                 {"keepqueue", test_keepqueue}, {"ipoib", test_ipoib},     {"upframes", test_upframes},
                 {"testhook", test_testhook}, {"batch", test_batch},
                 {"inlinepoll", test_inline_and_poll}, {"sizedmt", test_sized_windows},
                 {"cmupgrade", test_cm_upgrade}, {"cmbadauth", test_cm_badauth}, {"cmfallback", test_cm_fallback},
                 {"share", test_share},       {"shrink", test_shrink},     {"grow", test_grow},
                 {"refused", test_refused}};
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
        if (only && !strstr(only, cases[i].name))
            continue;
        printf("%s\n", cases[i].name);
        cases[i].fn();
        if (failures && (plrdma_mutant || peerlink_mutant))
            break; /* caught: the rest would only take longer */
    }
    printf("test_plrdma: %s (%d failures)\n", failures ? "FAILED" : "ok", failures);
    return failures ? 1 : 0;
}

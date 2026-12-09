/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Forwarding links, the transport half (fwd.h has the design). Three tables with sharded locks: the members and
 * their dialed links (under nodes_rw), the frames this node sent that are in flight (by frame id, sharded across
 * FWD_TAB_SHARDS mutexes), and the query streams this node answers (by connection and frame id, sharded across
 * FWD_TAB_SHARDS mutexes/conds). The links' threads only look up, copy and enqueue; a pool of dispatcher threads
 * (sharded by (peer, kind) so every link and frame preserves strict FIFO event order) delivers the inbox in
 * parallel across peers, and one manager thread times out frames past their deadline.
 *
 * Order of events per frame: SENT is enqueued under its frame shard's mu, where the frame's state changes, so a
 * TIMEOUT or LOST, decided under the same shard lock, always follows it into the same dispatcher shard; a reply is
 * read by the thread that wrote the frame, after its SENT, and goes to the same dispatcher shard. Whoever takes a
 * frame out of the table (reply, last chunk, LOST, TIMEOUT, NEVER_WRITTEN) is the only one to tell of its end.
 *
 * The inbox never blocks a link's thread: an event always goes in, and a link whose event took its kind's inbox past
 * the bound is paused (plink_pause: it stops reading, TCP pushes back on the peer, keepalive goes on both ways) until
 * the dispatchers have drained the inbox to half the bound. The bound is soft by what the paused links had already read.
 *
 * Checks that are backstops (no test can reach them while the rest is right, so no test fails without them): a reply
 * from another connection's generation (on_frame; a connection's replies are read on its own thread, after its
 * frames' SENT), on_sent for another link (tokens are per instance), strm_find's gen (a stream goes with its link's
 * down, before the next connection's first frame is read).
 *
 * Lock order (strict DAG):
 *   nodes_rw > pl->mu / l->mu (fwd_set_members dials under nodes_rw write lock; never acquires shard locks).
 *   esh[s].mu > dsh[d].qmu (enq_ctl under esh[s].mu preserves SENT before LOST/TIMEOUT).
 *   esh[s].mu > dl_mu (arm under esh[s].mu; mgr_main drops dl_mu before scanning esh[]).
 *   ssh[s].mu, dsh[d].qmu, pz_mu, dl_mu are leaves (plink_pause is lock-free atomic).
 */
#include "fwd.h"
#include "fwdreq.h"
#include "tsdb_protocol.h"

#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

int fwd_mutant;

#define NB 1024 /* hash buckets of the frame and stream tables */
#define FWD_TAB_SHARDS 64u
#define FWD_SHARD_BUCKETS (NB / FWD_TAB_SHARDS)
#define FWD_DISP_MIN 2u
#define FWD_DISP_MAX 8u
#define MS 1000000ull

static uint64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static void put64(uint8_t *p, uint64_t v)
{
    for (int i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}

static uint64_t le64(const uint8_t *p)
{
    uint64_t v = 0;
    for (int i = 7; i >= 0; i--)
        v = v << 8 | p[i];
    return v;
}

static unsigned hb(uint64_t id) { return (unsigned)((id * 0x9E3779B97F4A7C15ull) >> 54) & (NB - 1); }
static unsigned shard_idx(uint64_t id) { return hb(id) & (FWD_TAB_SHARDS - 1); }
static unsigned shard_bkt(uint64_t id) { return hb(id) >> 6; }

/* ------------------------------------------------------------------ wire */

uint64_t fwd_id_check(uint64_t x)
{
    x ^= 0x6677645f69645f63ull; /* "fwd_id_c": the word of id 0 is not 0 */
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdull;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ull;
    x ^= x >> 33;
    return x;
}

void fwd_wire_head(uint8_t out[FWD_HDR], uint64_t frame_id)
{
    put64(out, frame_id);
    put64(out + 8, fwd_id_check(frame_id));
}

int fwd_wire_decode(int kind, uint8_t type, const uint8_t *p, size_t n, struct fwd_wire *w)
{
    memset(w, 0, sizeof *w);
    if (n < FWD_HDR)
        return -1;
    w->frame_id = le64(p);
    if (fwd_mutant != FWD_MUT_NOIDCHECK && le64(p + 8) != fwd_id_check(w->frame_id))
        return FWD_E_IDCHECK;
    w->body = p + FWD_HDR;
    w->n = n - FWD_HDR;
    if (kind == PL_KIND_FWD)
        return type == FWD_T_REQ || type == FWD_T_REP ? 0 : -1;
    if (kind != PL_KIND_FWDQ)
        return -1;
    switch (type) {
    case FWDQ_T_REQ:
        return 0;
    case FWDQ_T_CHUNK:
        if (w->n < 1 || (p[FWD_HDR] & ~1u) || w->n - 1 > FWD_CHUNK_MAX)
            return -1;
        w->last = p[FWD_HDR] & 1;
        w->body = p + FWD_HDR + 1;
        w->n = n - FWD_HDR - 1;
        return 0;
    case FWDQ_T_CANCEL:
        if (n != FWD_HDR)
            return -1;
        w->body = NULL;
        return 0;
    case FWDQ_T_CREDIT:
        if (n != FWD_HDR + 4)
            return -1;
        w->chunks = (uint32_t)p[FWD_HDR] | (uint32_t)p[FWD_HDR + 1] << 8 | (uint32_t)p[FWD_HDR + 2] << 16 |
                    (uint32_t)p[FWD_HDR + 3] << 24;
        w->body = NULL;
        w->n = 0;
        return 0;
    default:
        return -1;
    }
}

size_t fwd_wire_credit(uint8_t out[FWD_CREDIT_LEN], uint64_t frame_id, uint32_t chunks)
{
    fwd_wire_head(out, frame_id);
    for (int i = 0; i < 4; i++)
        out[FWD_HDR + i] = (uint8_t)(chunks >> (8 * i));
    return FWD_CREDIT_LEN;
}

/* ------------------------------------------------------------------ state */

struct ent { /* a frame this node sent, in flight */
    struct ent *next;
    uint64_t frame_id, gen, deadline;
    uint64_t span; /* FWDQ: the caller's deadline span, armed again after each chunk while the owner holds credit */
    uint64_t owed; /* FWDQ: chunks the owner may still send (credit granted, not yet used) */
    uint32_t peer;
    int kind, written;
    struct plink *l;
};

struct strm { /* a query this node answers */
    struct strm *next;
    struct plink *l;
    uint64_t gen, frame_id, credit;
};

struct node {
    uint32_t id;
    char peer[128];
    struct plink *lk[2]; /* FWD, FWDQ */
};

struct evq {
    struct evq *next;
    struct fwd_ev ev;
    size_t cost; /* counted against the inbox of kind slot k (0: a control event, not counted) */
    int k;
    uint8_t data[];
};

struct ent_shard {
    pthread_mutex_t mu;
    struct ent *b[FWD_SHARD_BUCKETS];
    size_t nent;
};

struct strm_shard {
    pthread_mutex_t mu;
    pthread_cond_t ccv; /* credit came, a stream went, or closing */
    int cwaiters;       /* threads waiting on ccv (under mu) */
    struct strm *b[FWD_SHARD_BUCKETS];
};

struct disp_shard {
    struct fwd *f;
    pthread_mutex_t qmu;
    pthread_cond_t qcv;
    int waiting; /* disp_main is sleeping on qcv (under qmu) */
    struct evq *qh, *qt;
    pthread_t thr;
    int ok;
};

struct fwd {
    struct fwd_cfg cfg;
    struct peerlink *pl;

    pthread_rwlock_t nodes_rw;
    struct node *nodes;
    uint32_t nn, ncap;

    struct ent_shard esh[FWD_TAB_SHARDS];
    struct strm_shard ssh[FWD_TAB_SHARDS];

    pthread_mutex_t dl_mu;
    pthread_cond_t mcv; /* the manager's: dl_min went down, or closing */
    uint64_t dl_min;    /* the earliest deadline of a written frame (0: none; may be early) */

    pthread_mutex_t pz_mu;
    pthread_cond_t rcv; /* room in an inbox (FWD_MUT_INBOXWAIT only) */
    _Atomic size_t qbytes[2];
    _Atomic int npz_any[2]; /* non-zero while pz[k] holds paused links (Dekker-paired with qbytes[k]) */
    struct plink **pz[2];   /* the links paused for the inbox of each kind slot (under pz_mu) */
    uint32_t npz[2], cpz[2];

    struct disp_shard dsh[FWD_DISP_MAX];
    uint32_t ndisp;

    union {
        _Atomic int closing;
        uint64_t closing_word_;
    };
    pthread_t mgr;
    int mgr_ok;
    struct fwd_stats st;
};

#define ST(f, x) __atomic_add_fetch(&(f)->st.x, 1, __ATOMIC_RELAXED)

static void cond_init_mono(pthread_cond_t *cv)
{
    pthread_condattr_t ca;
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    pthread_cond_init(cv, &ca);
    pthread_condattr_destroy(&ca);
}

static struct timespec ts_at(uint64_t ns)
{
    return (struct timespec){(time_t)(ns / 1000000000ull), (long)(ns % 1000000000ull)};
}

static int kslot(int kind) { return kind == PL_KIND_FWDQ; }
static size_t inbox_cap(const struct fwd *f) { return f->cfg.inbox_bytes ? f->cfg.inbox_bytes : FWD_INBOX_BYTES; }
uint32_t fwd_credit0(const struct fwd *f) { return f && f->cfg.credit ? f->cfg.credit : FWD_CREDIT_DEFAULT; }
static uint64_t credit0(const struct fwd *f) { return fwd_credit0(f); }

static uint32_t choose_ndisp(uint32_t req)
{
    if (req > 0)
        return req > FWD_DISP_MAX ? FWD_DISP_MAX : req;
    long nc = sysconf(_SC_NPROCESSORS_ONLN);
    uint32_t n = nc > 0 ? (uint32_t)(nc / 4) : FWD_DISP_MIN;
    if (n < FWD_DISP_MIN)
        n = FWD_DISP_MIN;
    if (n > FWD_DISP_MAX)
        n = FWD_DISP_MAX;
    return n;
}

static uint32_t disp_shard_of(const struct fwd *f, uint32_t peer, int kind)
{
    uint64_t key = ((uint64_t)peer << 1) | (uint64_t)kslot(kind);
    return (uint32_t)(key % f->ndisp);
}

/* A written frame's deadline is set or moved; safe under esh[s].mu (esh[s].mu > dl_mu). */
static void arm(struct fwd *f, uint64_t dl)
{
    if (!dl)
        return;
    pthread_mutex_lock(&f->dl_mu);
    if (!f->dl_min || dl < f->dl_min) {
        f->dl_min = dl;
        pthread_cond_signal(&f->mcv);
    }
    pthread_mutex_unlock(&f->dl_mu);
}
static int link_kind(struct plink *l) { return plink_kind(l) == PL_KIND_FWDQ ? PL_KIND_FWDQ : PL_KIND_FWD; }

/* ------------------------------------------------------------------ the inbox */

/* A control event (no payload): never waits, never counted. */
static void enq_ctl(struct fwd *f, const struct fwd_ev *ev)
{
    struct evq *e = calloc(1, sizeof *e);
    if (!e)
        abort();
    e->ev = *ev;
    struct disp_shard *sh = &f->dsh[disp_shard_of(f, ev->peer, ev->kind)];
    pthread_mutex_lock(&sh->qmu);
    if (sh->qt)
        sh->qt->next = e;
    else
        sh->qh = e;
    sh->qt = e;
    if (sh->waiting)
        pthread_cond_signal(&sh->qcv);
    pthread_mutex_unlock(&sh->qmu);
}

/* f->pz_mu held: link l stops being read until its kind's inbox has drained (disp_main) */
static void pause_link(struct fwd *f, int k, struct plink *l)
{
    for (uint32_t i = 0; i < f->npz[k]; i++)
        if (f->pz[k][i] == l)
            return;
    if (f->npz[k] == f->cpz[k]) {
        uint32_t cap = f->cpz[k] ? f->cpz[k] * 2 : 8;
        struct plink **nz = realloc(f->pz[k], cap * sizeof *nz);
        if (!nz)
            abort();
        f->pz[k] = nz, f->cpz[k] = cap;
    }
    f->pz[k][f->npz[k]++] = l;
    plink_pause(l, 1);
}

/* f->pz_mu held: resume every link paused for kind slot k */
static void unpause_links_locked(struct fwd *f, int k)
{
    for (uint32_t i = 0; i < f->npz[k]; i++)
        plink_pause(f->pz[k][i], 0);
    f->npz[k] = 0;
    atomic_store_explicit(&f->npz_any[k], 0, memory_order_release);
}

/* An event with a body (copied), read on link l: always goes in (never waits: the link's thread must go on with its
 * keepalive), and past the inbox's bound pauses l. Dropped only when fwd_free has begun. */
static void enq_data(struct fwd *f, struct plink *l, const struct fwd_ev *ev, const uint8_t *p, size_t n)
{
    struct evq *e = malloc(sizeof *e + n);
    if (!e)
        abort();
    e->next = NULL;
    e->ev = *ev;
    if (n)
        memcpy(e->data, p, n);
    e->ev.p = e->data;
    e->ev.n = n;
    int k = kslot(ev->kind);
    size_t cost = n + sizeof *e;
    e->k = k;
    e->cost = cost;
    size_t cap = inbox_cap(f);
    if (fwd_mutant == FWD_MUT_INBOXWAIT) { /* the planted bug: the link's thread waits for room, its keepalive stops */
        pthread_mutex_lock(&f->pz_mu);
        while (!atomic_load(&f->closing)) {
            size_t qb = atomic_load_explicit(&f->qbytes[k], memory_order_acquire);
            if (!qb || qb + cost <= cap)
                break;
            pthread_cond_wait(&f->rcv, &f->pz_mu);
        }
        pthread_mutex_unlock(&f->pz_mu);
    }
    if (atomic_load(&f->closing) ||
        (fwd_mutant == FWD_MUT_INBOXDROP && atomic_load_explicit(&f->qbytes[k], memory_order_acquire) &&
         atomic_load_explicit(&f->qbytes[k], memory_order_acquire) + cost > cap)) {
        free(e);
        return;
    }
    size_t qnow = atomic_fetch_add_explicit(&f->qbytes[k], cost, memory_order_seq_cst) + cost;
    struct disp_shard *sh = &f->dsh[disp_shard_of(f, ev->peer, ev->kind)];
    pthread_mutex_lock(&sh->qmu);
    if (sh->qt)
        sh->qt->next = e;
    else
        sh->qh = e;
    sh->qt = e;
    if (sh->waiting)
        pthread_cond_signal(&sh->qcv);
    pthread_mutex_unlock(&sh->qmu);
    /* e may already be dequeued and freed by disp_main() once sh->qmu is released; use local k only. */
    if (qnow > cap && fwd_mutant != FWD_MUT_INBOXWAIT) {
        pthread_mutex_lock(&f->pz_mu);
        if (atomic_load_explicit(&f->qbytes[k], memory_order_seq_cst) > cap) {
            pause_link(f, k, l);
            atomic_store_explicit(&f->npz_any[k], 1, memory_order_seq_cst);
            if (atomic_load_explicit(&f->qbytes[k], memory_order_seq_cst) <= cap / 2)
                unpause_links_locked(f, k);
        }
        pthread_mutex_unlock(&f->pz_mu);
    }
}

static void *disp_main(void *arg)
{
    struct disp_shard *sh = arg;
    struct fwd *f = sh->f;
    size_t half = inbox_cap(f) / 2;
    pthread_mutex_lock(&sh->qmu);
    for (;;) {
        while (!sh->qh && !atomic_load(&f->closing)) {
            sh->waiting = 1;
            pthread_cond_wait(&sh->qcv, &sh->qmu);
            sh->waiting = 0;
        }
        if (!sh->qh || atomic_load(&f->closing))
            break; /* fwd_free has begun: nothing more is delivered */
        struct evq *e = sh->qh;
        sh->qh = e->next;
        if (!sh->qh)
            sh->qt = NULL;
        pthread_mutex_unlock(&sh->qmu);
        if (f->cfg.on_event)
            f->cfg.on_event(f->cfg.arg, &e->ev);
        if (e->cost) {
            size_t after = atomic_fetch_sub_explicit(&f->qbytes[e->k], e->cost, memory_order_seq_cst) - e->cost;
            if (fwd_mutant == FWD_MUT_INBOXWAIT) {
                pthread_mutex_lock(&f->pz_mu);
                pthread_cond_broadcast(&f->rcv);
                pthread_mutex_unlock(&f->pz_mu);
            } else if (after <= half && atomic_load_explicit(&f->npz_any[e->k], memory_order_seq_cst)) {
                pthread_mutex_lock(&f->pz_mu);
                if (f->npz[e->k] && atomic_load_explicit(&f->qbytes[e->k], memory_order_seq_cst) <= half)
                    unpause_links_locked(f, e->k);
                pthread_mutex_unlock(&f->pz_mu);
            }
        }
        free(e);
        pthread_mutex_lock(&sh->qmu);
    }
    pthread_mutex_unlock(&sh->qmu);
    return NULL;
}

/* ------------------------------------------------------------------ tables (shard lock held) */

static struct ent **ent_find(struct ent_shard *es, uint64_t id)
{
    struct ent **pp = &es->b[shard_bkt(id)];
    while (*pp && (*pp)->frame_id != id)
        pp = &(*pp)->next;
    return pp;
}

static struct ent *ent_take(struct ent_shard *es, struct ent **pp)
{
    struct ent *e = *pp;
    *pp = e->next;
    es->nent--;
    return e;
}

static struct strm **strm_find(struct strm_shard *ss, struct plink *l, uint64_t gen, uint64_t id)
{
    struct strm **pp = &ss->b[shard_bkt(id)];
    while (*pp && !((*pp)->frame_id == id && (*pp)->l == l && (*pp)->gen == gen))
        pp = &(*pp)->next;
    return pp;
}

static struct node *node_of(struct fwd *f, uint32_t id)
{
    for (uint32_t i = 0; i < f->nn; i++)
        if (f->nodes[i].id == id)
            return &f->nodes[i];
    return NULL;
}

static int is_dialed(struct fwd *f, struct plink *l)
{
    int found = 0;
    pthread_rwlock_rdlock(&f->nodes_rw);
    for (uint32_t i = 0; i < f->nn; i++)
        if (f->nodes[i].lk[0] == l || f->nodes[i].lk[1] == l) {
            found = 1;
            break;
        }
    pthread_rwlock_unlock(&f->nodes_rw);
    return found;
}

/* ------------------------------------------------------------------ the links' callbacks */

static void on_link(void *arg, struct plink *l, int up)
{
    struct fwd *f = arg;
    uint64_t gen = plink_gen(l);
    uint32_t peer = plink_peer(l);
    if (!up) {
        /* frames written on this connection and not answered: indeterminate; streams answered on it: gone */
        for (unsigned s = 0; s < FWD_TAB_SHARDS; s++) {
            struct ent_shard *es = &f->esh[s];
            pthread_mutex_lock(&es->mu);
            for (unsigned b = 0; b < FWD_SHARD_BUCKETS; b++)
                for (struct ent **pp = &es->b[b]; *pp;) {
                    struct ent *e = *pp;
                    if (e->l == l && e->gen == gen && e->written) {
                        ent_take(es, pp);
                        ST(f, lost);
                        enq_ctl(f, &(struct fwd_ev){.type = FWD_EV_LOST, .kind = e->kind, .peer = e->peer, .gen = gen,
                                                    .frame_id = e->frame_id});
                        free(e);
                    } else {
                        pp = &e->next;
                    }
                }
            pthread_mutex_unlock(&es->mu);
        }
        for (unsigned s = 0; s < FWD_TAB_SHARDS; s++) {
            struct strm_shard *ss = &f->ssh[s];
            int removed = 0;
            pthread_mutex_lock(&ss->mu);
            for (unsigned b = 0; b < FWD_SHARD_BUCKETS; b++)
                for (struct strm **pp = &ss->b[b]; *pp;) {
                    struct strm *st = *pp;
                    if (st->l == l && st->gen == gen) {
                        *pp = st->next;
                        free(st);
                        removed = 1;
                    } else {
                        pp = &st->next;
                    }
                }
            if (removed && ss->cwaiters > 0)
                pthread_cond_broadcast(&ss->ccv);
            pthread_mutex_unlock(&ss->mu);
        }
    }
    struct fwd_ev ev = {.type = FWD_EV_LINK, .kind = link_kind(l), .peer = peer, .gen = gen, .up = up,
                        .dialed = is_dialed(f, l)};
    enq_ctl(f, &ev);
}

static void on_sent(void *arg, struct plink *l, uint64_t token, uint64_t gen, int written)
{
    struct fwd *f = arg;
    struct ent_shard *es = &f->esh[shard_idx(token)];
    pthread_mutex_lock(&es->mu);
    struct ent **pp = ent_find(es, token);
    struct ent *e = *pp;
    if (e && e->l == l && !e->written) {
        struct fwd_ev ev = {.type = FWD_EV_SENT, .kind = e->kind, .peer = e->peer, .gen = gen, .frame_id = token,
                            .outcome = written ? FWD_WRITTEN : FWD_NEVER_WRITTEN};
        if (written) {
            e->written = 1;
            e->gen = gen;
            if (e->kind == PL_KIND_FWDQ)
                e->owed = credit0(f);
            arm(f, e->deadline);
            ST(f, written);
        } else {
            free(ent_take(es, pp));
            ST(f, never_written);
        }
        enq_ctl(f, &ev);
    }
    pthread_mutex_unlock(&es->mu);
}

static void on_frame_in(struct fwd *f, struct plink *l, uint8_t type, const uint8_t *p, size_t n);

_Atomic uint64_t fwd_test_flip_reply;

static void on_frame(void *arg, struct plink *l, uint8_t type, const uint8_t *p, size_t n)
{
    struct fwd *f = arg;
    uint64_t x = atomic_load(&fwd_test_flip_reply);
    if (x && type != FWD_T_REQ && n >= FWD_HDR && atomic_compare_exchange_strong(&fwd_test_flip_reply, &x, 0)) {
        uint8_t *c = malloc(n); /* the test's flip, planted where a flipped bit of the wire would arrive */
        if (!c)
            abort();
        memcpy(c, p, n);
        for (int i = 0; i < 8; i++)
            c[i] ^= (uint8_t)(x >> (8 * i));
        on_frame_in(f, l, type, c, n);
        free(c);
        return;
    }
    on_frame_in(f, l, type, p, n);
}

static void on_frame_in(struct fwd *f, struct plink *l, uint8_t type, const uint8_t *p, size_t n)
{
    int kind = link_kind(l);
    struct fwd_wire w;
    int drc = fwd_wire_decode(kind, type, p, n, &w);
    if (drc == FWD_E_IDCHECK) { /* a flipped frame id (the link's frame check is off): no frame of it is trusted */
        ST(f, refused);
        plink_reset(l);
        return;
    }
    if (drc != 0) {
        ST(f, dropped); /* a peer of this version never sends it; nothing it could mean is lost by dropping it */
        return;
    }
    uint64_t gen = plink_gen(l);
    uint32_t peer = plink_peer(l);
    struct fwd_ev ev = {.kind = kind, .peer = peer, .gen = gen, .frame_id = w.frame_id};
    if (type == FWD_T_REQ) { /* == FWDQ_T_REQ */
        if (kind == PL_KIND_FWDQ) {
            struct strm *s = calloc(1, sizeof *s);
            if (!s)
                abort();
            s->l = l, s->gen = gen, s->frame_id = w.frame_id;
            s->credit = credit0(f);
            struct strm_shard *ss = &f->ssh[shard_idx(w.frame_id)];
            pthread_mutex_lock(&ss->mu);
            struct strm **pp = strm_find(ss, l, gen, w.frame_id);
            if (*pp) { /* the same frame again on one connection: one stream */
                (*pp)->credit = s->credit;
                free(s);
            } else {
                unsigned bk = shard_bkt(w.frame_id);
                s->next = ss->b[bk];
                ss->b[bk] = s;
            }
            pthread_mutex_unlock(&ss->mu);
        }
        ST(f, requests);
        ev.type = FWD_EV_REQUEST;
        ev.from = (struct fwd_from){l, gen, peer, kind};
        enq_data(f, l, &ev, w.body, w.n);
        return;
    }
    if (kind == PL_KIND_FWDQ && type == FWDQ_T_CANCEL) { /* the entry gave the query up: its stream goes */
        struct strm_shard *ss = &f->ssh[shard_idx(w.frame_id)];
        pthread_mutex_lock(&ss->mu);
        struct strm **pp = strm_find(ss, l, gen, w.frame_id);
        if (*pp) {
            struct strm *s = *pp;
            *pp = s->next;
            free(s);
            if (ss->cwaiters > 0)
                pthread_cond_broadcast(&ss->ccv);
        }
        pthread_mutex_unlock(&ss->mu);
        ST(f, cancels);
        return;
    }
    if (kind == PL_KIND_FWDQ && type == FWDQ_T_CREDIT) {
        struct strm_shard *ss = &f->ssh[shard_idx(w.frame_id)];
        pthread_mutex_lock(&ss->mu);
        struct strm *s = *strm_find(ss, l, gen, w.frame_id);
        if (s) {
            s->credit += w.chunks;
            if (ss->cwaiters > 0)
                pthread_cond_broadcast(&ss->ccv);
        }
        pthread_mutex_unlock(&ss->mu);
        ST(f, credits);
        return;
    }
    /* a reply (REP or CHUNK): only for a frame in flight that was written on this very connection */
    struct ent_shard *es = &f->esh[shard_idx(w.frame_id)];
    pthread_mutex_lock(&es->mu);
    struct ent **pp = ent_find(es, w.frame_id);
    struct ent *e = *pp;
    if (!e || e->l != l || e->gen != gen || !e->written || e->kind != kind) {
        pthread_mutex_unlock(&es->mu);
        ST(f, dropped);
        return;
    }
    if (kind == PL_KIND_FWDQ && !e->owed && fwd_mutant != FWD_MUT_NOCREDITCHECK) {
        /* a chunk beyond the credit we granted: an honest owner spends a credit before each chunk (fwd_chunk), and
         * we count a grant before we send it (fwd_credit), so owed covers every chunk in flight. Taken, it would pile
         * up in the inbox and in the relay's queue behind a slow client without bound. The frame is lost (written:
         * indeterminate, as when the link goes) and the connection ends, as for a frame id that fails its check */
        ent_take(es, pp);
        ST(f, lost);
        ST(f, refused);
        enq_ctl(f, &(struct fwd_ev){.type = FWD_EV_LOST, .kind = kind, .peer = e->peer, .gen = gen,
                                    .frame_id = e->frame_id});
        pthread_mutex_unlock(&es->mu);
        free(e);
        plink_reset_gen(l, gen);
        return;
    }
    int done = kind == PL_KIND_FWD || w.last;
    if (done) {
        free(ent_take(es, pp));
    } else {
        /* the stream is answering: while the owner holds credit it owes the next chunk within the span again; with
         * none (our reader is slow) nothing is owed and only fwd_cancel ends the frame */
        e->owed = e->owed ? e->owed - 1 : 0;
        e->deadline = e->span && e->owed ? now_ns() + e->span : 0;
        arm(f, e->deadline);
    }
    pthread_mutex_unlock(&es->mu);
    ev.type = kind == PL_KIND_FWD ? FWD_EV_REPLY : FWD_EV_CHUNK;
    ev.last = done;
    if (kind == PL_KIND_FWD)
        ST(f, replies);
    else
        ST(f, chunks);
    enq_data(f, l, &ev, w.body, w.n);
}

/* ------------------------------------------------------------------ the manager: deadlines */

static void *mgr_main(void *arg)
{
    struct fwd *f = arg;
    pthread_mutex_lock(&f->dl_mu);
    while (!atomic_load(&f->closing)) {
        uint64_t now = now_ns();
        if (!f->dl_min) {
            pthread_cond_wait(&f->mcv, &f->dl_mu);
            continue;
        }
        if (f->dl_min > now) {
            struct timespec ts = ts_at(f->dl_min);
            pthread_cond_timedwait(&f->mcv, &f->dl_mu, &ts);
            continue;
        }
        /* Clear dl_min before dropping dl_mu so any concurrent arm() sets a fresh dl_min we merge with scan_min. */
        f->dl_min = 0;
        pthread_mutex_unlock(&f->dl_mu);
        uint64_t min = 0;
        for (unsigned s = 0; s < FWD_TAB_SHARDS; s++) {
            struct ent_shard *es = &f->esh[s];
            pthread_mutex_lock(&es->mu);
            for (unsigned b = 0; b < FWD_SHARD_BUCKETS; b++)
                for (struct ent **pp = &es->b[b]; *pp;) {
                    struct ent *e = *pp;
                    if (e->written && e->deadline && e->deadline <= now) {
                        ent_take(es, pp);
                        ST(f, timeouts);
                        enq_ctl(f, &(struct fwd_ev){.type = FWD_EV_TIMEOUT, .kind = e->kind, .peer = e->peer,
                                                    .gen = e->gen, .frame_id = e->frame_id});
                        if (fwd_mutant == FWD_MUT_LATECLOSE)
                            plink_reset(e->l); /* the planted bug: a late reply ends the link */
                        free(e);
                        continue;
                    }
                    if (e->written && e->deadline && (!min || e->deadline < min))
                        min = e->deadline;
                    pp = &e->next;
                }
            pthread_mutex_unlock(&es->mu);
        }
        pthread_mutex_lock(&f->dl_mu);
        if (min && (!f->dl_min || min < f->dl_min))
            f->dl_min = min;
    }
    pthread_mutex_unlock(&f->dl_mu);
    return NULL;
}

/* ------------------------------------------------------------------ API */

struct fwd *fwd_new(const struct fwd_cfg *cfg)
{
    struct fwd *f = calloc(1, sizeof *f);
    if (!f)
        return NULL;
    f->cfg = *cfg;
    f->cfg.secret = NULL; /* the peerlink keeps its copy */
    f->ndisp = choose_ndisp(cfg->dispatchers);
#if defined(__linux__) && defined(__GLIBC__)
    {
        pthread_rwlockattr_t rwa;
        if (pthread_rwlockattr_init(&rwa) == 0) {
            (void)pthread_rwlockattr_setkind_np(&rwa, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
            if (pthread_rwlock_init(&f->nodes_rw, &rwa) != 0)
                pthread_rwlock_init(&f->nodes_rw, NULL);
            pthread_rwlockattr_destroy(&rwa);
        } else {
            pthread_rwlock_init(&f->nodes_rw, NULL);
        }
    }
#else
    pthread_rwlock_init(&f->nodes_rw, NULL);
#endif
    pthread_mutex_init(&f->dl_mu, NULL);
    cond_init_mono(&f->mcv);
    pthread_mutex_init(&f->pz_mu, NULL);
    pthread_cond_init(&f->rcv, NULL);
    for (unsigned s = 0; s < FWD_TAB_SHARDS; s++) {
        pthread_mutex_init(&f->esh[s].mu, NULL);
        pthread_mutex_init(&f->ssh[s].mu, NULL);
        cond_init_mono(&f->ssh[s].ccv);
    }
    for (uint32_t d = 0; d < f->ndisp; d++) {
        f->dsh[d].f = f;
        pthread_mutex_init(&f->dsh[d].qmu, NULL);
        pthread_cond_init(&f->dsh[d].qcv, NULL);
    }
    struct pl_cfg pc = {.self = cfg->self, .secret = cfg->secret, .secret_len = cfg->secret_len, .arg = f,
                        .on_link = on_link, .on_frame = on_frame, .on_sent = on_sent,
                        .queue_bytes = cfg->queue_bytes, .ping_ms = cfg->ping_ms, .dead_ms = cfg->dead_ms,
                        .backoff_min_ms = cfg->backoff_min_ms, .backoff_max_ms = cfg->backoff_max_ms,
                        .hs_ms = cfg->hs_ms, .sock_buf = cfg->sock_buf};
    snprintf(pc.advertise, sizeof pc.advertise, "%s", cfg->advertise);
    int all_disp = 1;
    for (uint32_t d = 0; d < f->ndisp; d++) {
        if (pthread_create(&f->dsh[d].thr, NULL, disp_main, &f->dsh[d]) == 0)
            f->dsh[d].ok = 1;
        else
            all_disp = 0;
    }
    if (pthread_create(&f->mgr, NULL, mgr_main, f) == 0)
        f->mgr_ok = 1;
    f->pl = all_disp && f->mgr_ok ? peerlink_new(&pc) : NULL;
    if (!f->pl) {
        fwd_free(f);
        return NULL;
    }
    return f;
}

struct peerlink *fwd_peerlink(struct fwd *f) { return f->pl; }
uint32_t fwd_dispatchers(const struct fwd *f) { return f ? f->ndisp : 0; }

void fwd_free(struct fwd *f)
{
    if (!f)
        return;
    atomic_store(&f->closing, 1);
    pthread_mutex_lock(&f->dl_mu);
    pthread_cond_broadcast(&f->mcv);
    pthread_mutex_unlock(&f->dl_mu);
    pthread_mutex_lock(&f->pz_mu);
    pthread_cond_broadcast(&f->rcv);
    pthread_mutex_unlock(&f->pz_mu);
    for (uint32_t d = 0; d < f->ndisp; d++) {
        pthread_mutex_lock(&f->dsh[d].qmu);
        pthread_cond_broadcast(&f->dsh[d].qcv);
        pthread_mutex_unlock(&f->dsh[d].qmu);
    }
    for (unsigned s = 0; s < FWD_TAB_SHARDS; s++) {
        pthread_mutex_lock(&f->ssh[s].mu);
        pthread_cond_broadcast(&f->ssh[s].ccv);
        pthread_mutex_unlock(&f->ssh[s].mu);
    }
    if (f->pl)
        peerlink_free(f->pl); /* its callbacks still find the tables; link threads waiting for room have left */
    if (f->mgr_ok)
        pthread_join(f->mgr, NULL);
    for (uint32_t d = 0; d < f->ndisp; d++)
        if (f->dsh[d].ok)
            pthread_join(f->dsh[d].thr, NULL);
    for (uint32_t d = 0; d < f->ndisp; d++) {
        for (struct evq *e = f->dsh[d].qh; e;) {
            struct evq *nx = e->next;
            free(e);
            e = nx;
        }
        pthread_mutex_destroy(&f->dsh[d].qmu);
        pthread_cond_destroy(&f->dsh[d].qcv);
    }
    for (unsigned s = 0; s < FWD_TAB_SHARDS; s++) {
        for (unsigned b = 0; b < FWD_SHARD_BUCKETS; b++) {
            for (struct ent *e = f->esh[s].b[b]; e;) {
                struct ent *nx = e->next;
                free(e);
                e = nx;
            }
            for (struct strm *st = f->ssh[s].b[b]; st;) {
                struct strm *nx = st->next;
                free(st);
                st = nx;
            }
        }
        pthread_mutex_destroy(&f->esh[s].mu);
        pthread_mutex_destroy(&f->ssh[s].mu);
        pthread_cond_destroy(&f->ssh[s].ccv);
    }
    free(f->nodes);
    free(f->pz[0]);
    free(f->pz[1]);
    pthread_rwlock_destroy(&f->nodes_rw);
    pthread_mutex_destroy(&f->dl_mu);
    pthread_cond_destroy(&f->mcv);
    pthread_mutex_destroy(&f->pz_mu);
    pthread_cond_destroy(&f->rcv);
    free(f);
}

void fwd_set_members(struct fwd *f, const struct fwd_member *m, uint32_t n)
{
    pthread_rwlock_wrlock(&f->nodes_rw);
    if (atomic_load(&f->closing)) {
        pthread_rwlock_unlock(&f->nodes_rw);
        return;
    }
    uint8_t *seen = calloc((size_t)f->nn + n + 1, 1); /* each of the n may be a new node */
    if (!seen)
        abort();
    for (uint32_t i = 0; i < n; i++) {
        if (!m[i].id || m[i].id == f->cfg.self.id || !m[i].peer[0])
            continue;
        struct node *nd = node_of(f, m[i].id);
        if (nd) {
            seen[nd - f->nodes] = 1;
            for (int k = 0; k < 2; k++) /* a dial that failed (no thread, no pipe) is tried again */
                if (!nd->lk[k])
                    nd->lk[k] = peerlink_dial(f->pl, nd->id, m[i].peer, k ? PL_KIND_FWDQ : PL_KIND_FWD);
            if (strcmp(nd->peer, m[i].peer) != 0) { /* back on another peer port: dialed there */
                snprintf(nd->peer, sizeof nd->peer, "%s", m[i].peer);
                for (int k = 0; k < 2; k++)
                    if (nd->lk[k])
                        plink_set_addr(nd->lk[k], nd->peer);
            }
            continue;
        }
        if (f->nn == f->ncap) {
            uint32_t cap = f->ncap ? f->ncap * 2 : 8;
            struct node *nn = realloc(f->nodes, cap * sizeof *nn);
            if (!nn)
                abort();
            f->nodes = nn, f->ncap = cap;
        }
        nd = &f->nodes[f->nn];
        memset(nd, 0, sizeof *nd);
        nd->id = m[i].id;
        snprintf(nd->peer, sizeof nd->peer, "%s", m[i].peer);
        nd->lk[0] = peerlink_dial(f->pl, nd->id, nd->peer, PL_KIND_FWD);
        nd->lk[1] = peerlink_dial(f->pl, nd->id, nd->peer, PL_KIND_FWDQ);
        seen[f->nn] = 1;
        f->nn++;
    }
    /* members gone: their links stop (and stay valid: frames in flight on them end as LOST) */
    uint32_t w = 0;
    for (uint32_t i = 0; i < f->nn; i++) {
        if (seen[i]) {
            f->nodes[w++] = f->nodes[i];
            continue;
        }
        for (int k = 0; k < 2; k++)
            if (f->nodes[i].lk[k])
                plink_stop(f->nodes[i].lk[k]);
    }
    f->nn = w;
    free(seen);
    pthread_rwlock_unlock(&f->nodes_rw);
}

int fwd_link_up(struct fwd *f, uint32_t peer, int kind)
{
    pthread_rwlock_rdlock(&f->nodes_rw);
    struct node *nd = node_of(f, peer);
    struct plink *l = nd ? nd->lk[kslot(kind)] : NULL;
    pthread_rwlock_unlock(&f->nodes_rw);
    return l && plink_up(l);
}

static int pl_err(int rc)
{
    switch (rc) {
    case PL_OK:
        return FWD_OK;
    case PL_E_FULL:
        return FWD_E_FULL;
    case PL_E_TOOBIG:
        return FWD_E_TOOBIG;
    case PL_E_CLOSED:
        return FWD_E_CLOSED;
    case PL_E_INVALID:
        return FWD_E_INVALID;
    default:
        return FWD_E_DOWN;
    }
}

int fwd_sendv(struct fwd *f, uint32_t peer, int kind, const void *hdr, size_t hn, const void *p, size_t n,
              uint64_t frame_id, uint64_t deadline_ns)
{
    if ((kind != PL_KIND_FWD && kind != PL_KIND_FWDQ) || (!hdr && hn) || (!p && n) || hn > FWD_HDR_EXTRA_MAX)
        return FWD_E_INVALID;
    if (n > FWD_MSG_MAX || hn > FWD_MSG_MAX - n)
        return FWD_E_TOOBIG;
    if (atomic_load(&f->closing))
        return FWD_E_CLOSED;
    pthread_rwlock_rdlock(&f->nodes_rw);
    struct node *nd = node_of(f, peer);
    struct plink *l = nd ? nd->lk[kslot(kind)] : NULL;
    pthread_rwlock_unlock(&f->nodes_rw);
    if (!l)
        return FWD_E_NOPEER;
    struct ent *e = calloc(1, sizeof *e);
    if (!e)
        abort();
    e->frame_id = frame_id, e->peer = peer, e->kind = kind, e->deadline = deadline_ns;
    if (deadline_ns && kind == PL_KIND_FWDQ) {
        uint64_t now = now_ns();
        e->span = deadline_ns > now ? deadline_ns - now : 1;
    }
    struct ent_shard *es = &f->esh[shard_idx(frame_id)];
    pthread_mutex_lock(&es->mu);
    if (*ent_find(es, frame_id)) {
        pthread_mutex_unlock(&es->mu);
        free(e);
        return FWD_E_INVALID;
    }
    e->l = l;
    unsigned bk = shard_bkt(frame_id);
    e->next = es->b[bk];
    es->b[bk] = e;
    es->nent++;
    pthread_mutex_unlock(&es->mu);
    uint8_t h[FWD_HDR + FWD_HDR_EXTRA_MAX];
    fwd_wire_head(h, frame_id);
    if (hn)
        memcpy(h + FWD_HDR, hdr, hn);
    unsigned pflags = 0;
    if (kind == PL_KIND_FWD && p) {
        if (hdr && hn == FWDR_ENV + FWDR_INNER && n >= TSDB_VALUES_HEADER + 4) {
            const uint8_t *hbytes = hdr, *pb = p;
            uint32_t magic = (uint32_t)hbytes[0] | ((uint32_t)hbytes[1] << 8) | ((uint32_t)hbytes[2] << 16) |
                             ((uint32_t)hbytes[3] << 24);
            if (magic == FWDR_MAGIC && hbytes[FWDR_ENV + 4] == TSDB_OP_INSERT_VALUES && (pb[5] & TSDB_PACKED))
                pflags = PL_SEND_NOCOMP;
        } else if (hn == 0 && n >= FWDR_ENV + FWDR_INNER + TSDB_VALUES_HEADER + 4) {
            const uint8_t *pb = p;
            uint32_t magic = (uint32_t)pb[0] | ((uint32_t)pb[1] << 8) | ((uint32_t)pb[2] << 16) |
                             ((uint32_t)pb[3] << 24);
            if (magic == FWDR_MAGIC && pb[FWDR_ENV + 4] == TSDB_OP_INSERT_VALUES &&
                (pb[FWDR_ENV + FWDR_INNER + 5] & TSDB_PACKED))
                pflags = PL_SEND_NOCOMP;
        }
    }
    int rc = plink_sendv_flags(l, 0, kind == PL_KIND_FWD ? FWD_T_REQ : FWDQ_T_REQ, h, FWD_HDR + hn, p, n, 0, 1,
                               frame_id, deadline_ns, pflags);
    if (rc != PL_OK) { /* nothing was queued and on_sent never runs: the entry is ours to remove */
        pthread_mutex_lock(&es->mu);
        struct ent **pp = ent_find(es, frame_id);
        if (*pp == e)
            free(ent_take(es, pp));
        pthread_mutex_unlock(&es->mu);
        return pl_err(rc);
    }
    ST(f, sent);
    return FWD_OK;
}

int fwd_send(struct fwd *f, uint32_t peer, const struct fwd_msg *msg, uint64_t frame_id, uint64_t deadline_ns)
{
    if (!msg)
        return FWD_E_INVALID;
    return fwd_sendv(f, peer, msg->kind, NULL, 0, msg->p, msg->n, frame_id, deadline_ns);
}

int fwd_reply(struct fwd *f, const struct fwd_from *from, uint64_t frame_id, const void *p, size_t n)
{
    if (!from || !from->l || !from->gen || from->kind != PL_KIND_FWD || (!p && n))
        return FWD_E_INVALID;
    if (n > FWD_MSG_MAX)
        return FWD_E_TOOBIG;
    (void)f;
    uint8_t h[FWD_HDR];
    fwd_wire_head(h, frame_id);
    /* a reply waits a little for queue room: dropping it would make an answered request indeterminate */
    return pl_err(plink_sendv(from->l, from->gen, FWD_T_REP, h, sizeof h, p, n, 1000, 0, 0, 0));
}

int fwd_reply_nowait(struct fwd *f, const struct fwd_from *from, uint64_t frame_id, const void *p, size_t n)
{
    if (!from || !from->l || !from->gen || from->kind != PL_KIND_FWD || (!p && n))
        return FWD_E_INVALID;
    if (n > FWD_MSG_MAX)
        return FWD_E_TOOBIG;
    (void)f;
    uint8_t h[FWD_HDR];
    fwd_wire_head(h, frame_id);
    return pl_err(plink_sendv(from->l, from->gen, FWD_T_REP, h, sizeof h, p, n, 0, 0, 0, 0));
}

void fwd_refuse(struct fwd *f, const struct fwd_from *from)
{
    if (!f || !from || !from->l || !from->gen)
        return;
    ST(f, refused);
    plink_reset_gen(from->l, from->gen);
}

int fwd_chunk(struct fwd *f, const struct fwd_from *from, uint64_t frame_id, const void *p, size_t n, int last,
              int timeout_ms)
{
    if (!from || !from->l || !from->gen || from->kind != PL_KIND_FWDQ || (!p && n))
        return FWD_E_INVALID;
    if (n > FWD_CHUNK_MAX)
        return FWD_E_TOOBIG;
    uint64_t dl = now_ns() + (uint64_t)(timeout_ms > 0 ? timeout_ms : 0) * MS;
    struct timespec ts = ts_at(dl);
    int took = 0;
    struct strm_shard *ss = &f->ssh[shard_idx(frame_id)];
    pthread_mutex_lock(&ss->mu);
    for (;;) {
        if (atomic_load(&f->closing)) {
            pthread_mutex_unlock(&ss->mu);
            return FWD_E_CLOSED;
        }
        struct strm **pp = strm_find(ss, from->l, from->gen, frame_id);
        struct strm *s = *pp;
        if (!s) {
            pthread_mutex_unlock(&ss->mu);
            return FWD_E_DOWN;
        }
        if (s->credit || fwd_mutant == FWD_MUT_NOCREDIT) {
            if (s->credit) {
                s->credit--;
                took = 1;
            }
            if (last && fwd_mutant == FWD_MUT_CHUNKFIRST) { /* the planted bug: the stream goes before the send */
                *pp = s->next;
                free(s);
            }
            break;
        }
        if (timeout_ms <= 0) {
            s = *strm_find(ss, from->l, from->gen, frame_id);
            if (!s || !s->credit) {
                pthread_mutex_unlock(&ss->mu);
                return s ? FWD_E_TIMEOUT : FWD_E_DOWN;
            }
            continue;
        }
        ss->cwaiters++;
        int wrc = pthread_cond_timedwait(&ss->ccv, &ss->mu, &ts);
        ss->cwaiters--;
        if (wrc == ETIMEDOUT) {
            /* the clock may have passed dl just as credit came: look once more */
            s = *strm_find(ss, from->l, from->gen, frame_id);
            if (!s || !s->credit) {
                pthread_mutex_unlock(&ss->mu);
                return s ? FWD_E_TIMEOUT : FWD_E_DOWN;
            }
        }
    }
    pthread_mutex_unlock(&ss->mu);
    uint8_t h[FWD_HDR + 1];
    fwd_wire_head(h, frame_id);
    h[FWD_HDR] = last ? 1 : 0;
    uint64_t now = now_ns();
    int wait = dl > now ? (int)((dl - now) / MS) : 0;
    int rc = plink_sendv(from->l, from->gen, FWDQ_T_CHUNK, h, sizeof h, p, n, wait, 0, 0, 0);
    if (fwd_mutant == FWD_MUT_CHUNKFIRST)
        return pl_err(rc);
    /* accounted after the send: a chunk that did not go keeps its credit and, the last, its stream (a retry can) */
    pthread_mutex_lock(&ss->mu);
    struct strm **pp = strm_find(ss, from->l, from->gen, frame_id);
    if (*pp && rc == PL_OK && last) {
        struct strm *s = *pp;
        *pp = s->next;
        free(s);
    } else if (*pp && rc != PL_OK && took) {
        (*pp)->credit++;
        if (ss->cwaiters > 0)
            pthread_cond_broadcast(&ss->ccv);
    }
    pthread_mutex_unlock(&ss->mu);
    return pl_err(rc);
}

int fwd_credit(struct fwd *f, uint32_t peer, uint64_t frame_id, uint32_t chunks)
{
    struct ent_shard *es = &f->esh[shard_idx(frame_id)];
    pthread_mutex_lock(&es->mu);
    struct ent *e = *ent_find(es, frame_id);
    if (!e || e->peer != peer || e->kind != PL_KIND_FWDQ || !e->written) {
        pthread_mutex_unlock(&es->mu);
        return FWD_E_INVALID;
    }
    struct plink *l = e->l;
    uint64_t gen = e->gen;
    /* owed before the send: the owner may answer with a chunk before we come back */
    e->owed += chunks;
    if (e->span && !e->deadline && e->owed) {
        e->deadline = now_ns() + e->span;
        arm(f, e->deadline);
    }
    pthread_mutex_unlock(&es->mu);
    uint8_t b[FWD_CREDIT_LEN];
    fwd_wire_credit(b, frame_id, chunks);
    int rc = plink_sendv(l, gen, FWDQ_T_CREDIT, NULL, 0, b, sizeof b, 1000, 0, 0, 0);
    if (rc != PL_OK) { /* the owner never got it */
        pthread_mutex_lock(&es->mu);
        struct ent *e2 = *ent_find(es, frame_id);
        if (e2 == e) {
            e->owed = e->owed > chunks ? e->owed - chunks : 0;
            if (!e->owed)
                e->deadline = 0;
        }
        pthread_mutex_unlock(&es->mu);
    }
    return pl_err(rc);
}

int fwd_cancel(struct fwd *f, uint32_t peer, uint64_t frame_id)
{
    struct ent_shard *es = &f->esh[shard_idx(frame_id)];
    pthread_mutex_lock(&es->mu);
    struct ent **pp = ent_find(es, frame_id);
    struct ent *e = *pp;
    if (!e || e->peer != peer) {
        pthread_mutex_unlock(&es->mu);
        return FWD_E_INVALID;
    }
    ent_take(es, pp); /* from here no event of it is enqueued: every one looks it up under es->mu */
    pthread_mutex_unlock(&es->mu);
    int out = FWD_WRITTEN;
    if (!e->written && plink_unqueue(e->l, frame_id))
        out = FWD_NEVER_WRITTEN;
    if (out == FWD_WRITTEN && e->kind == PL_KIND_FWDQ) {
        /* best effort, no wait (a full queue: the owner's next fwd_chunk times out for credit); not yet reported
         * written, it is in the write buffer of the connection now up, and the CANCEL follows it there */
        uint8_t h[FWD_HDR];
        fwd_wire_head(h, frame_id);
        plink_sendv(e->l, e->written ? e->gen : 0, FWDQ_T_CANCEL, h, sizeof h, NULL, 0, 0, 0, 0, 0);
    }
    ST(f, canceled);
    free(e);
    return out;
}

void fwd_stats(struct fwd *f, struct fwd_stats *st)
{
    uint64_t *d = (uint64_t *)st, *s = (uint64_t *)&f->st;
    for (size_t i = 0; i < sizeof *st / sizeof(uint64_t); i++)
        d[i] = __atomic_load_n(&s[i], __ATOMIC_RELAXED);
}

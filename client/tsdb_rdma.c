/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client-side RDMA verbs transport for libtsdbclient (Apache-2.0).
 * Loads libibverbs.so.1 dynamically via dlopen() so libtsdbclient never links rdma-core and runs everywhere.
 * Wire-compatible with server/plrdma.c (40-byte endpoint, 8-byte DATA/CREDIT header, RC SEND/RECV, credit window).
 */
#define _GNU_SOURCE
#include "tsdb_rdma.h"
#include "tsdb_crypto.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#if defined(TSDB_RDMA) && defined(__linux__)

#include <dlfcn.h>
#include <infiniband/verbs.h>

#define CRD_HDR 8
#define CRD_MSG_DATA 1
#define CRD_MSG_CREDIT 2
#define CRD_WR_RECV 1
#define CRD_WR_SEND 2
#define CRD_WR_MARK 3
#define CRD_WR(k, i) (((uint64_t)(k) << 32) | (uint32_t)(i))
#define CRD_MARK_SEND 1u
#define CRD_MARK_RECV 2u
#define CRD_LL_IB 1
#define CRD_LL_ETH 2
#define CRD_BATCH_MAX 32
#define CRD_WC_BATCH 32
#define CRD_DRAIN_MS 3000
#define CRD_DESIRED_INLINE 256u
#define CRD_POLL_US_DEFAULT 25
#define CRD_POLL_US_MAX 1000

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
static inline void crd_cpu_relax(void) { _mm_pause(); }
#elif defined(__aarch64__)
static inline void crd_cpu_relax(void) { __asm__ __volatile__("yield" ::: "memory"); }
#else
static inline void crd_cpu_relax(void) {}
#endif

/* Dynamic libibverbs table (no direct ibv_* symbol references so binaries link without libibverbs). */
struct crd_verbs {
    struct ibv_device **(*get_device_list)(int *);
    void (*free_device_list)(struct ibv_device **);
    const char *(*get_device_name)(struct ibv_device *);
    struct ibv_context *(*open_device)(struct ibv_device *);
    int (*close_device)(struct ibv_context *);
    int (*query_device)(struct ibv_context *, struct ibv_device_attr *);
    int (*query_port)(struct ibv_context *, uint8_t, struct _compat_ibv_port_attr *);
    int (*query_gid)(struct ibv_context *, uint8_t, int, union ibv_gid *);
    struct ibv_pd *(*alloc_pd)(struct ibv_context *);
    int (*dealloc_pd)(struct ibv_pd *);
    struct ibv_mr *(*reg_mr)(struct ibv_pd *, void *, size_t, int);
    int (*dereg_mr)(struct ibv_mr *);
    struct ibv_comp_channel *(*create_comp_channel)(struct ibv_context *);
    int (*destroy_comp_channel)(struct ibv_comp_channel *);
    struct ibv_cq *(*create_cq)(struct ibv_context *, int, void *, struct ibv_comp_channel *, int);
    int (*destroy_cq)(struct ibv_cq *);
    int (*get_cq_event)(struct ibv_comp_channel *, struct ibv_cq **, void **);
    void (*ack_cq_events)(struct ibv_cq *, unsigned int);
    struct ibv_qp *(*create_qp)(struct ibv_pd *, struct ibv_qp_init_attr *);
    int (*modify_qp)(struct ibv_qp *, struct ibv_qp_attr *, int);
    int (*destroy_qp)(struct ibv_qp *);
};

static pthread_mutex_t g_crd_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_crd_init;
static void *g_crd_dl;
static struct crd_verbs V;
static char g_crd_err[256];

/* Cached opened device + PD per (dev_name, port), shared across client connections in one process. */
struct crd_dev {
    char req_name[64];
    char dev_name[64];
    int req_port;
    struct ibv_context *ctx;
    struct ibv_pd *pd;
    uint8_t port, mtu, link_layer;
    uint16_t lid;
    int gid_index;
    uint8_t gid[16];
    struct crd_dev *next;
};
static struct crd_dev *g_crd_devs;
static const char *g_crd_sysfs_ib = "/sys/class/infiniband";

/* What a connection reads of a device after crd_get_dev let go of g_crd_mu: a copy made under the lock, because a
 * later lookup refreshes the cached entry's LID, MTU, GID and GID index there while this connection is being made. */
struct crd_snap {
    uint8_t mtu;
    uint16_t lid;
    int gid_index;
    uint8_t gid[16];
};

static void put16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
}
static void put32(uint8_t *p, uint32_t v)
{
    for (int i = 0; i < 4; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}
static uint16_t get16(const uint8_t *p) { return (uint16_t)(p[0] | ((uint16_t)p[1] << 8)); }
static uint32_t get32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t crd_mono_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000ull + (uint64_t)t.tv_nsec;
}

static uint32_t crd_new_psn(void)
{
    uint32_t v = 0;
    tsdb_random(&v, sizeof v);
    return v & 0xffffffu;
}

static int crd_port_query(struct ibv_context *ctx, uint8_t port, struct ibv_port_attr *pa)
{
    struct verbs_context *vctx = verbs_get_ctx_op(ctx, query_port);
    memset(pa, 0, sizeof *pa);
    if (vctx)
        return vctx->query_port(ctx, port, pa, sizeof *pa);
    return V.query_port(ctx, port, (struct _compat_ibv_port_attr *)pa);
}

static int crd_load_verbs(char *err, size_t errlen)
{
    if (g_crd_init == 1)
        return 0;
    if (g_crd_init == -1) {
        snprintf(err, errlen, "%s", g_crd_err);
        return -1;
    }
    void *h = dlopen("libibverbs.so.1", RTLD_NOW | RTLD_LOCAL);
    if (!h) {
        snprintf(g_crd_err, sizeof g_crd_err, "client rdma: cannot load libibverbs.so.1: %s", dlerror());
        g_crd_init = -1;
        snprintf(err, errlen, "%s", g_crd_err);
        return -1;
    }
#define LOAD(f, sym)                                                                                                   \
    do {                                                                                                               \
        *(void **)&V.f = dlsym(h, sym);                                                                                \
        if (!V.f) {                                                                                                    \
            snprintf(g_crd_err, sizeof g_crd_err, "client rdma: missing %s in libibverbs.so.1", sym);                  \
            dlclose(h);                                                                                                \
            g_crd_init = -1;                                                                                           \
            snprintf(err, errlen, "%s", g_crd_err);                                                                    \
            return -1;                                                                                                 \
        }                                                                                                              \
    } while (0)
    LOAD(get_device_list, "ibv_get_device_list");
    LOAD(free_device_list, "ibv_free_device_list");
    LOAD(get_device_name, "ibv_get_device_name");
    LOAD(open_device, "ibv_open_device");
    LOAD(close_device, "ibv_close_device");
    LOAD(query_device, "ibv_query_device");
    LOAD(query_port, "ibv_query_port");
    LOAD(query_gid, "ibv_query_gid");
    LOAD(alloc_pd, "ibv_alloc_pd");
    LOAD(dealloc_pd, "ibv_dealloc_pd");
    LOAD(reg_mr, "ibv_reg_mr");
    LOAD(dereg_mr, "ibv_dereg_mr");
    LOAD(create_comp_channel, "ibv_create_comp_channel");
    LOAD(destroy_comp_channel, "ibv_destroy_comp_channel");
    LOAD(create_cq, "ibv_create_cq");
    LOAD(destroy_cq, "ibv_destroy_cq");
    LOAD(get_cq_event, "ibv_get_cq_event");
    LOAD(ack_cq_events, "ibv_ack_cq_events");
    LOAD(create_qp, "ibv_create_qp");
    LOAD(modify_qp, "ibv_modify_qp");
    LOAD(destroy_qp, "ibv_destroy_qp");
#undef LOAD
    g_crd_dl = h;
    g_crd_init = 1;
    return 0;
}

static int crd_resolve_poll_us(int poll_us)
{
    const char *env = getenv("TSDBC_RDMA_POLL_US");
    if (env && *env) {
        char *end = NULL;
        errno = 0;
        long v = strtol(env, &end, 10);
        if (end != env && *end == '\0') {
            if (errno == ERANGE)
                return v > 0 ? CRD_POLL_US_MAX : 0;
            if (v <= 0)
                return 0;
            return v > CRD_POLL_US_MAX ? CRD_POLL_US_MAX : (int)v;
        }
    }
    if (poll_us < 0)
        return 0;
    if (poll_us == 0)
        return CRD_POLL_US_DEFAULT;
    return poll_us > CRD_POLL_US_MAX ? CRD_POLL_US_MAX : poll_us;
}

static int crd_gid_is_rocev2(const char *dev_name, uint8_t port, int idx)
{
    char path[256];
    int n = snprintf(path, sizeof path, "%s/%s/ports/%u/gid_attrs/types/%d", g_crd_sysfs_ib, dev_name, (unsigned)port,
                     idx);
    if (n < 0 || (size_t)n >= sizeof path)
        return 0;
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return 0;
    char buf[64];
    ssize_t r = read(fd, buf, sizeof buf - 1);
    close(fd);
    if (r <= 0)
        return 0;
    buf[r] = '\0';
    return strstr(buf, "RoCE v2") != NULL;
}

static int crd_gid_is_ipv4(const union ibv_gid *g)
{
    static const uint8_t v4pfx[12] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff};
    if (memcmp(g->raw, v4pfx, 12) != 0)
        return 0;
    return (g->raw[12] | g->raw[13] | g->raw[14] | g->raw[15]) != 0;
}

/* Selects a port GID. On native IB, uses GID 0 (or first non-zero if GID 0 is zero). On Ethernet/RoCE, prefers
 * RoCE v2 IPv4-mapped (non-loopback first), then any RoCE v2 non-zero GID, falling back cleanly to GID 0 (or first
 * non-zero GID) if sysfs gid_attrs is absent. Returns 0 on success, -1 if no usable GID exists. */
static int crd_pick_gid(struct ibv_context *ctx, const char *dev_name, uint8_t port, int gid_tbl_len, int ib,
                        union ibv_gid *gid_out, int *idx_out)
{
    static const uint8_t zero_gid[16];
    union ibv_gid g0;
    if (V.query_gid(ctx, port, 0, &g0) != 0)
        return -1;
    int lim = gid_tbl_len < 256 ? gid_tbl_len : 256;
    if (lim < 1)
        lim = 1;
    if (ib) {
        if (memcmp(g0.raw, zero_gid, 16) != 0) {
            *gid_out = g0;
            *idx_out = 0;
            return 0;
        }
        for (int g = 1; g < lim; g++) {
            union ibv_gid cand;
            if (V.query_gid(ctx, port, g, &cand) == 0 && memcmp(cand.raw, zero_gid, 16) != 0) {
                *gid_out = cand;
                *idx_out = g;
                return 0;
            }
        }
        *gid_out = g0;
        *idx_out = 0;
        return 0;
    }
    int best_rank = 0; /* 4=RoCEv2 IPv4 non-loopback, 3=RoCEv2 IPv4, 2=RoCEv2 other, 1=non-zero fallback */
    int best_idx = -1;
    union ibv_gid best_gid;
    memset(&best_gid, 0, sizeof best_gid);
    for (int g = 0; g < lim; g++) {
        union ibv_gid cand;
        if (g == 0)
            cand = g0;
        else if (V.query_gid(ctx, port, g, &cand) != 0)
            continue;
        if (memcmp(cand.raw, zero_gid, 16) == 0)
            continue;
        int rank = 1;
        if (crd_gid_is_rocev2(dev_name, port, g)) {
            if (crd_gid_is_ipv4(&cand))
                rank = cand.raw[12] != 127 ? 4 : 3;
            else
                rank = 2;
        }
        if (rank > best_rank) {
            best_rank = rank;
            best_idx = g;
            best_gid = cand;
            if (best_rank == 4)
                break;
        }
    }
    if (best_idx < 0)
        return -1;
    *gid_out = best_gid;
    *idx_out = best_idx;
    return 0;
}

static struct crd_dev *crd_get_dev(const char *dev_spec, struct crd_snap *sn, char *err, size_t errlen)
{
    char want_name[64] = {0};
    int want_port = 0;
    if (dev_spec && *dev_spec) {
        const char *colon = strchr(dev_spec, ':');
        size_t nl = colon ? (size_t)(colon - dev_spec) : strlen(dev_spec);
        if (nl == 0 || nl >= sizeof want_name) {
            snprintf(err, errlen, "client rdma: invalid device spec '%s'", dev_spec);
            return NULL;
        }
        memcpy(want_name, dev_spec, nl);
        want_name[nl] = '\0';
        if (colon) {
            char *end = NULL;
            long p = strtol(colon + 1, &end, 10);
            if (!colon[1] || *end || p < 1 || p > 255) {
                snprintf(err, errlen, "client rdma: invalid port in '%s'", dev_spec);
                return NULL;
            }
            want_port = (int)p;
        }
    }
    pthread_mutex_lock(&g_crd_mu);
    if (crd_load_verbs(err, errlen) != 0) {
        pthread_mutex_unlock(&g_crd_mu);
        return NULL;
    }
    for (struct crd_dev *d = g_crd_devs; d; d = d->next) {
        if (strcmp(d->req_name, want_name) == 0 && d->req_port == want_port) {
            /* The device and port are kept for the life of the process, but a port goes down (a cable, a switch) and
             * a subnet manager may give it another LID: ask again, so that a dead port is TCP's business (NULL) and a
             * moved one is advertised as it is now. */
            struct ibv_port_attr pa;
            if (crd_port_query(d->ctx, d->port, &pa) != 0 || pa.state != IBV_PORT_ACTIVE) {
                if (want_port) { /* a fixed port that is down: TCP's business */
                    snprintf(err, errlen, "client rdma: port %s:%d is not active",
                             d->req_name[0] ? d->req_name : "device", d->port);
                    pthread_mutex_unlock(&g_crd_mu);
                    return NULL;
                }
                /* No port named: another port or HCA may be active. One used before is further down this list (a port
                 * that came back must not open the device again: entries are never closed); a new one is found by
                 * the search below, which puts it in front of this entry. */
                continue;
            }
            d->lid = pa.lid;
            d->mtu = (uint8_t)pa.active_mtu;
            union ibv_gid gid;
            int gid_idx = d->gid_index;
            if (crd_pick_gid(d->ctx, d->dev_name, d->port, pa.gid_tbl_len, d->link_layer == CRD_LL_IB, &gid,
                             &gid_idx) == 0) {
                d->gid_index = gid_idx;
                memcpy(d->gid, gid.raw, 16);
            }
            sn->mtu = d->mtu;
            sn->lid = d->lid;
            sn->gid_index = d->gid_index;
            memcpy(sn->gid, d->gid, 16);
            pthread_mutex_unlock(&g_crd_mu);
            return d;
        }
    }
    int n = 0;
    struct ibv_device **list = V.get_device_list(&n);
    if (!list) {
        snprintf(err, errlen, "client rdma: no RDMA devices (%s)", strerror(errno));
        pthread_mutex_unlock(&g_crd_mu);
        return NULL;
    }
    struct crd_dev *found = NULL;
    snprintf(err, errlen, "client rdma: no active %s port", want_name[0] ? want_name : "InfiniBand");
    for (int i = 0; i < n && !found; i++) {
        const char *name = V.get_device_name(list[i]);
        if (want_name[0] && strcmp(name, want_name) != 0)
            continue;
        if (list[i]->transport_type != IBV_TRANSPORT_IB) {
            if (want_name[0])
                snprintf(err, errlen, "client rdma: %s is not an IB/RoCE verbs device", name);
            continue;
        }
        struct ibv_context *ctx = V.open_device(list[i]);
        if (!ctx)
            continue;
        struct ibv_device_attr da;
        int lo = want_port ? want_port : 1;
        int hi = want_port ? want_port : (V.query_device(ctx, &da) == 0 ? da.phys_port_cnt : 1);
        for (int p = lo; p <= hi && !found; p++) {
            struct ibv_port_attr pa;
            if (crd_port_query(ctx, (uint8_t)p, &pa) != 0 || pa.state != IBV_PORT_ACTIVE)
                continue;
            int ib = pa.link_layer == IBV_LINK_LAYER_INFINIBAND || pa.link_layer == IBV_LINK_LAYER_UNSPECIFIED;
            if (!want_name[0] && !ib)
                continue;
            union ibv_gid gid;
            int gid_idx = 0;
            if (crd_pick_gid(ctx, name, (uint8_t)p, pa.gid_tbl_len, ib, &gid, &gid_idx) != 0)
                continue;
            struct ibv_pd *pd = V.alloc_pd(ctx);
            if (!pd)
                continue;
            found = calloc(1, sizeof *found);
            if (!found) {
                V.dealloc_pd(pd);
                continue;
            }
            snprintf(found->req_name, sizeof found->req_name, "%s", want_name);
            snprintf(found->dev_name, sizeof found->dev_name, "%s", name);
            found->req_port = want_port;
            found->ctx = ctx;
            found->pd = pd;
            found->port = (uint8_t)p;
            found->mtu = (uint8_t)pa.active_mtu;
            found->link_layer = ib ? CRD_LL_IB : CRD_LL_ETH;
            found->lid = pa.lid;
            found->gid_index = gid_idx;
            memcpy(found->gid, gid.raw, 16);
            found->next = g_crd_devs;
            g_crd_devs = found;
        }
        if (!found)
            V.close_device(ctx);
    }
    V.free_device_list(list);
    if (found) {
        sn->mtu = found->mtu;
        sn->lid = found->lid;
        sn->gid_index = found->gid_index;
        memcpy(sn->gid, found->gid, 16);
    }
    pthread_mutex_unlock(&g_crd_mu);
    return found;
}

struct crd_rslot {
    uint32_t len, off;
};

struct tsdbc_rdma {
    struct crd_dev *dev;
    struct crd_snap dsnap; /* the device's MTU, LID and GID as they were when this connection was made */
    struct ibv_comp_channel *ch;
    struct ibv_cq *cq;
    struct ibv_qp *qp;
    struct ibv_mr *mr;
    uint8_t *base;
    size_t bytes;
    size_t mmap_bytes; /* actual mmap length (2 MiB-rounded for MAP_HUGETLB so munmap never returns EINVAL) */
    uint32_t lkey, qpn, psn;
    uint32_t slot, room;
    uint32_t max_inline_data;
    uint16_t D, K, R, S;
    uint16_t peer_data, peer_ctl;
    struct crd_rslot *rs;
    uint16_t *rq;
    uint16_t rq_head, rq_n;
    uint16_t s_head, s_n, unsig, sig_every;
    int cr_data, cr_ctl, owed_data, owed_ctl;
    int poll_us;
    int err, ended;
    unsigned marks;
    uint8_t *spill; /* replies taken off the receive slots while the application sends (crd_spill), read first */
    size_t spill_len, spill_off, spill_cap;
};

/* What may wait in the spill buffer: past it a client that only sends is held back by its credits, as it is by a full
 * socket buffer on TCP. */
#define CRD_SPILL_MAX ((size_t)4 << 20)

static inline uint8_t *crd_slot(const tsdbc_rdma *r, uint32_t idx) { return r->base + (size_t)idx * r->slot; }

static void crd_repost_batch(tsdbc_rdma *r, const uint16_t *idxs, int count)
{
    int off = 0;
    while (off < count && !r->err) {
        int m = count - off;
        if (m > CRD_BATCH_MAX)
            m = CRD_BATCH_MAX;
        struct ibv_sge sges[CRD_BATCH_MAX];
        struct ibv_recv_wr wrs[CRD_BATCH_MAX], *bad = NULL;
        for (int i = 0; i < m; i++) {
            uint32_t idx = idxs[off + i];
            sges[i] = (struct ibv_sge){(uintptr_t)crd_slot(r, idx), r->slot, r->lkey};
            wrs[i] = (struct ibv_recv_wr){
                .wr_id = CRD_WR(CRD_WR_RECV, idx),
                .next = (i + 1 < m) ? &wrs[i + 1] : NULL,
                .sg_list = &sges[i],
                .num_sge = 1,
            };
        }
        int e = ibv_post_recv(r->qp, &wrs[0], &bad);
        if (e) {
            r->err = e;
            return;
        }
        off += m;
    }
}

static void crd_complete(tsdbc_rdma *r, const struct ibv_wc *w, int closing, uint16_t *rx_rep, int *nrx)
{
    unsigned kind = (unsigned)(w->wr_id >> 32);
    uint32_t idx = (uint32_t)w->wr_id;
    if (kind == CRD_WR_MARK) {
        r->marks |= idx;
        return;
    }
    if (kind == CRD_WR_SEND && idx < r->S) {
        uint32_t k = (uint32_t)((idx + r->S - r->s_head) % r->S) + 1;
        if (k > r->s_n) {
            r->err = EPROTO;
            return;
        }
        r->s_head = (uint16_t)((r->s_head + k) % r->S);
        r->s_n = (uint16_t)(r->s_n - k);
        if (w->status != IBV_WC_SUCCESS && !closing && !r->err)
            r->err = w->status == IBV_WC_WR_FLUSH_ERR ? ECONNRESET : EIO;
        return;
    }
    if (kind != CRD_WR_RECV || idx >= r->R) {
        r->err = EPROTO;
        return;
    }
    if (closing)
        return;
    if (w->status != IBV_WC_SUCCESS) {
        if (!r->err)
            r->err = w->status == IBV_WC_WR_FLUSH_ERR ? ECONNRESET : EIO;
        return;
    }
    const uint8_t *h = crd_slot(r, idx);
    uint32_t len = get32(h + 4);
    if (w->byte_len < CRD_HDR || len != w->byte_len - CRD_HDR || len > r->slot - CRD_HDR ||
        (h[0] == CRD_MSG_DATA ? len == 0 : h[0] == CRD_MSG_CREDIT ? len != 0 : 1)) {
        r->err = EPROTO;
        return;
    }
    r->cr_ctl += h[1];
    r->cr_data += get16(h + 2);
    if (r->cr_data > r->peer_data || r->cr_ctl > r->peer_ctl) {
        r->err = EPROTO;
        return;
    }
    if (h[0] == CRD_MSG_CREDIT) {
        rx_rep[(*nrx)++] = (uint16_t)idx;
        if (*nrx == CRD_BATCH_MAX) {
            crd_repost_batch(r, rx_rep, *nrx);
            *nrx = 0;
        }
        r->owed_ctl++;
        return;
    }
    r->rs[idx] = (struct crd_rslot){len, 0};
    r->rq[(r->rq_head + r->rq_n) % r->R] = (uint16_t)idx;
    r->rq_n++;
}

static void crd_pump(tsdbc_rdma *r, int closing)
{
    struct ibv_wc wc[CRD_WC_BATCH];
    uint16_t rx_rep[CRD_BATCH_MAX];
    int nrx = 0, n = 0;
    while ((n = ibv_poll_cq(r->cq, CRD_WC_BATCH, wc)) > 0) {
        for (int i = 0; i < n; i++)
            crd_complete(r, &wc[i], closing, rx_rep, &nrx);
        if (n < CRD_WC_BATCH)
            break;
    }
    if (n < 0 && !closing && !r->err)
        r->err = EIO;
    if (nrx > 0 && !closing)
        crd_repost_batch(r, rx_rep, nrx);
}

/* The server can send only as many replies as this side has data slots, and a slot goes back (a credit to the server)
 * only when its bytes are read. A client that pipelines (tsdbc_insert_async) reads nothing for as long as it sends, so
 * after D replies the server's output stopped moving and, past --send-timeout, it closed the connection. While the
 * application sends or waits to send, the arrived replies are copied to the spill buffer and their slots are posted
 * again: the credits go back, and tsdbc_rdma_read returns the copy first. On TCP the kernel buffers do this. */
static void crd_spill(tsdbc_rdma *r)
{
    uint16_t rep[CRD_BATCH_MAX];
    int nrep = 0;
    while (r->rq_n > 0 && !r->err && r->spill_len - r->spill_off < CRD_SPILL_MAX) {
        uint16_t idx = r->rq[r->rq_head];
        struct crd_rslot *s = &r->rs[idx];
        size_t k = s->len - s->off;
        if (r->spill_off == r->spill_len)
            r->spill_off = r->spill_len = 0;
        if (r->spill_len + k > r->spill_cap) {
            if (r->spill_off > 0) {
                memmove(r->spill, r->spill + r->spill_off, r->spill_len - r->spill_off);
                r->spill_len -= r->spill_off;
                r->spill_off = 0;
            }
            if (r->spill_len + k > r->spill_cap) {
                size_t cap = r->spill_cap ? r->spill_cap * 2 : (size_t)64 << 10;
                while (cap < r->spill_len + k)
                    cap *= 2;
                uint8_t *nb = realloc(r->spill, cap);
                if (!nb)
                    break; /* the slot stays where it is: the application's read takes it */
                r->spill = nb;
                r->spill_cap = cap;
            }
        }
        memcpy(r->spill + r->spill_len, crd_slot(r, idx) + CRD_HDR + s->off, k);
        r->spill_len += k;
        r->rq_head = (uint16_t)((r->rq_head + 1) % r->R);
        r->rq_n--;
        rep[nrep++] = idx;
        r->owed_data++;
        if (nrep == CRD_BATCH_MAX) {
            crd_repost_batch(r, rep, nrep);
            nrep = 0;
        }
    }
    if (nrep > 0 && !r->err)
        crd_repost_batch(r, rep, nrep);
}

static void crd_maybe_credit(tsdbc_rdma *r)
{
    if (r->err || r->ended)
        return;
    int dthr = r->D / 4 ? r->D / 4 : 1;
    int cthr = r->K / 2 ? r->K / 2 : 1;
    if (r->owed_data < dthr && r->owed_ctl < cthr)
        return;
    if (r->cr_ctl <= 0 || r->s_n >= r->S)
        return;
    uint16_t si = (uint16_t)((r->s_head + r->s_n) % r->S);
    uint8_t *b = crd_slot(r, r->R + si);
    int ctl = r->owed_ctl > 255 ? 255 : r->owed_ctl;
    int data = r->owed_data > 65535 ? 65535 : r->owed_data;
    b[0] = CRD_MSG_CREDIT;
    b[1] = (uint8_t)ctl;
    put16(b + 2, (uint16_t)data);
    put32(b + 4, 0);
    int sig = ++r->unsig >= r->sig_every || r->s_n + 1 == r->S;
    struct ibv_sge sge = {(uintptr_t)b, CRD_HDR, r->lkey};
    struct ibv_send_wr wr, *bad = NULL;
    memset(&wr, 0, sizeof wr);
    wr.wr_id = CRD_WR(CRD_WR_SEND, si);
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = (sig ? IBV_SEND_SIGNALED : 0) | (CRD_HDR <= r->max_inline_data ? IBV_SEND_INLINE : 0);
    int e = ibv_post_send(r->qp, &wr, &bad);
    if (e) {
        r->err = e;
        return;
    }
    r->owed_ctl -= ctl;
    r->owed_data -= data;
    if (sig)
        r->unsig = 0;
    r->s_n++;
    r->cr_ctl--;
}

static int crd_take_events(tsdbc_rdma *r)
{
    unsigned int n = 0;
    struct ibv_cq *cq = NULL, *last = NULL;
    void *ctx;
    while (V.get_cq_event(r->ch, &cq, &ctx) == 0) {
        if (last && cq != last) {
            V.ack_cq_events(last, n);
            n = 0;
        }
        last = cq;
        n++;
    }
    int e = errno;
    if (last && n)
        V.ack_cq_events(last, n);
    if (e != EAGAIN && e != EWOULDBLOCK) {
        r->err = e;
        return -1;
    }
    return 0;
}

/* want_out also spills (crd_spill): a sender that waits for send credits while replies sit unread is the deadlock the
 * spill exists for, because the server stops reading its requests once its output is held (out_wait), so it grants no
 * credit until this side gives the reply slots back. No test: it needs a server that stops reading at the moment the
 * client blocks, which neither the real HCA nor the fake fabric can be made to do on cue here (test_client_rdma's
 * pipelines never block on credits); it is covered by the argument, not by an assertion. */
static int crd_wait(tsdbc_rdma *r, int want_out, int tcp_fd, int timeout_ms)
{
    int spin_us = r->poll_us;
    uint64_t t0 = (timeout_ms > 0 || spin_us > 0) ? crd_mono_ns() : 0;
    uint64_t dl = timeout_ms > 0 ? t0 + (uint64_t)timeout_ms * 1000000ull : 0;
    uint64_t spin_until = spin_us > 0 ? t0 + (uint64_t)spin_us * 1000ull : 0;
    unsigned spins = 0;
    for (;;) {
        crd_pump(r, 0);
        if (want_out)
            crd_spill(r);
        crd_maybe_credit(r);
        if (r->err) {
            errno = r->err;
            return -1;
        }
        if (r->ended) {
            errno = ECONNRESET;
            return -1;
        }
        if (want_out ? (r->cr_data > 0 && r->s_n < r->S) : (r->rq_n > 0))
            return 0;
        if (spin_us > 0) {
            if ((++spins & 15u) != 0) {
                crd_cpu_relax();
                continue;
            }
            uint64_t now = crd_mono_ns();
            if (dl && now >= dl) {
                errno = ETIMEDOUT;
                return -1;
            }
            if (now < spin_until) {
                crd_cpu_relax();
                continue;
            }
        } else if (dl && crd_mono_ns() >= dl) {
            errno = ETIMEDOUT;
            return -1;
        }
        int e = ibv_req_notify_cq(r->cq, 0);
        if (e) {
            r->err = e;
            errno = e;
            return -1;
        }
        crd_pump(r, 0);
        if (want_out)
            crd_spill(r);
        crd_maybe_credit(r);
        if (r->err) {
            errno = r->err;
            return -1;
        }
        if (want_out ? (r->cr_data > 0 && r->s_n < r->S) : (r->rq_n > 0))
            return 0;
        int wait_ms = -1;
        if (dl) {
            uint64_t now = crd_mono_ns();
            if (now >= dl) {
                errno = ETIMEDOUT;
                return -1;
            }
            uint64_t rem = (dl - now + 999999ull) / 1000000ull;
            wait_ms = rem > (uint64_t)INT_MAX ? INT_MAX : (int)rem;
        }
        struct pollfd pf[2];
        int nf = 1;
        pf[0] = (struct pollfd){r->ch->fd, POLLIN, 0};
        if (tcp_fd >= 0) {
            pf[1] = (struct pollfd){tcp_fd, POLLIN | POLLRDHUP, 0};
            nf = 2;
        }
        int pr = poll(pf, (nfds_t)nf, wait_ms);
        if (pr < 0) {
            if (errno == EINTR)
                continue;
            r->err = errno;
            return -1;
        }
        if (pr == 0) {
            errno = ETIMEDOUT;
            return -1;
        }
        if (nf == 2 && pf[1].revents) {
            uint8_t b;
            ssize_t tr = recv(tcp_fd, &b, 1, MSG_DONTWAIT);
            if (tr == 0 || (tr < 0 && (errno == ECONNRESET || errno == EPIPE)) || (pf[1].revents & (POLLHUP | POLLRDHUP | POLLERR))) {
                r->ended = 1;
                errno = ECONNRESET;
                return -1;
            }
            if (tr > 0) {
                r->err = EPROTO;
                errno = EPROTO;
                return -1;
            }
        }
        if (pf[0].revents) {
            if (crd_take_events(r) < 0) {
                errno = r->err;
                return -1;
            }
        }
        if (spin_us > 0) {
            spin_until = crd_mono_ns() + (uint64_t)spin_us * 1000ull;
            spins = 0;
        }
    }
}

#if defined(MAP_HUGETLB)
#if defined(MAP_HUGE_2MB)
#define CRD_MAP_HUGE_2MB MAP_HUGE_2MB
#elif defined(MAP_HUGE_SHIFT)
#define CRD_MAP_HUGE_2MB (21 << MAP_HUGE_SHIFT)
#endif
#endif

/* Map a client RDMA buffer pool: for pools >= 2 MiB, use a 2 MiB-aligned anonymous mapping advised
 * MADV_HUGEPAGE by default so client connections stay fork()-safe and never deplete a host's
 * static vm.nr_hugepages reserve sized for tsdbd. When try_hugetlb is true (opt-in via
 * TSDBC_RDMA_HUGETLB=1), try static 2 MiB HugeTLB pages first and fall back to THP. Stores the
 * exact mapping length in *mmap_bytes_out so munmap() always passes a huge-page-aligned size for
 * MAP_HUGETLB. */
static void *crd_pool_mmap(size_t bytes, int try_hugetlb, size_t *mmap_bytes_out, int *used_hugetlb_out)
{
    *mmap_bytes_out = bytes;
    *used_hugetlb_out = 0;
    const size_t hp = (size_t)2 << 20;
    if (bytes >= hp) {
#if defined(MAP_HUGETLB) && defined(CRD_MAP_HUGE_2MB)
        if (try_hugetlb && bytes <= SIZE_MAX - (hp - 1)) {
            size_t hp_bytes = (bytes + hp - 1) & ~(hp - 1);
            void *p = mmap(NULL, hp_bytes, PROT_READ | PROT_WRITE,
                           MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | CRD_MAP_HUGE_2MB, -1, 0);
            if (p != MAP_FAILED) {
                *mmap_bytes_out = hp_bytes;
                *used_hugetlb_out = 1;
                return p;
            }
        }
#else
        (void)try_hugetlb;
#endif
        long pgsz = sysconf(_SC_PAGESIZE);
        size_t pg = (pgsz >= 4096 && (pgsz & (pgsz - 1)) == 0) ? (size_t)pgsz : 4096;
        if (pg <= hp && bytes <= SIZE_MAX - hp - pg) {
            size_t map_sz = (bytes + pg - 1) & ~(pg - 1);
            size_t over = map_sz + hp;
            void *raw = mmap(NULL, over, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (raw != MAP_FAILED) {
                uintptr_t a = ((uintptr_t)raw + hp - 1) & ~(uintptr_t)(hp - 1);
                size_t head = a - (uintptr_t)raw;
                size_t tail = over - head - map_sz;
                if (head)
                    munmap(raw, head);
                if (tail)
                    munmap((uint8_t *)a + map_sz, tail);
#ifdef MADV_HUGEPAGE
                (void)madvise((void *)a, map_sz, MADV_HUGEPAGE);
#endif
                *mmap_bytes_out = map_sz;
                return (void *)a;
            }
        }
    }
    void *p = mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
#ifdef MADV_HUGEPAGE
    if (p != MAP_FAILED && bytes >= hp)
        (void)madvise(p, bytes, MADV_HUGEPAGE);
#endif
    return p;
}

struct crd_geom {
    uint32_t slot;
    uint16_t D, K, S;
};

/* Ring geometries ordered largest to smallest:
 * - High memlock (>= 64 MiB / unlimited): 128 KiB x (16+4+16) = 4.5 MiB (D=16, 2 MiB window matching tsdbd's default 128 KiB slots)
 * - Stock Linux 8 MiB memlock (< 64 MiB): 64 KiB x (12+4+12) = 1.75 MiB (D=12, 768 KiB window), falling back cleanly
 *   to 32 KiB x (8+4+8) = 640 KiB (or 4 KiB x (4+4+4) = 48 KiB) if ibv_reg_mr fails with ENOMEM. */
static const struct crd_geom crd_geoms[] = {
    {131072, 16, 4, 16},
    {65536, 12, 4, 12},
    {32768, 8, 4, 8},
    {4096, 4, 4, 4},
};

tsdbc_rdma *tsdbc_rdma_create(const char *dev_spec, uint8_t ep_out[TSDB_RDMA_EP_LEN], char *err, size_t errlen)
{
    struct crd_snap dsnap;
    struct crd_dev *dev = crd_get_dev(dev_spec, &dsnap, err, errlen);
    if (!dev)
        return NULL;
    size_t gi = 0;
    struct rlimit rl;
    if (getrlimit(RLIMIT_MEMLOCK, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY) {
        if (rl.rlim_cur < (rlim_t)4 * 1024 * 1024)
            gi = 3;
        else if (rl.rlim_cur < (rlim_t)64 * 1024 * 1024)
            gi = 1;
    }
    tsdbc_rdma *r = calloc(1, sizeof *r);
    if (!r) {
        snprintf(err, errlen, "client rdma: out of memory");
        return NULL;
    }
    r->dev = dev;
    r->dsnap = dsnap;
    r->poll_us = crd_resolve_poll_us(0);
    const char *ht = getenv("TSDBC_RDMA_HUGETLB");
    int try_hugetlb = (ht && *ht && strcmp(ht, "0") != 0);
    size_t ngeoms = sizeof crd_geoms / sizeof crd_geoms[0];
    for (; gi < ngeoms; gi++) {
        r->slot = crd_geoms[gi].slot;
        r->D = crd_geoms[gi].D;
        r->K = crd_geoms[gi].K;
        r->R = (uint16_t)(r->D + r->K);
        r->S = crd_geoms[gi].S;
        r->sig_every = r->S / 4 ? r->S / 4 : 1;
        r->bytes = (size_t)(r->R + r->S) * r->slot;
        int used_hugetlb = 0;
        r->base = crd_pool_mmap(r->bytes, try_hugetlb, &r->mmap_bytes, &used_hugetlb);
        if (r->base == MAP_FAILED) {
            r->base = NULL;
            snprintf(err, errlen, "client rdma: cannot map %zu bytes", r->bytes);
            goto fail;
        }
        r->mr = V.reg_mr(dev->pd, r->base, r->bytes, IBV_ACCESS_LOCAL_WRITE);
        if (!r->mr && used_hugetlb) {
            munmap(r->base, r->mmap_bytes);
            r->base = crd_pool_mmap(r->bytes, 0, &r->mmap_bytes, &used_hugetlb);
            if (r->base == MAP_FAILED) {
                r->base = NULL;
                snprintf(err, errlen, "client rdma: cannot map %zu bytes", r->bytes);
                goto fail;
            }
            r->mr = V.reg_mr(dev->pd, r->base, r->bytes, IBV_ACCESS_LOCAL_WRITE);
        }
        if (r->mr)
            break;
        int reg_err = errno;
        munmap(r->base, r->mmap_bytes);
        r->base = NULL;
        r->mmap_bytes = 0;
        if (reg_err != ENOMEM || gi + 1 == ngeoms) {
            errno = reg_err;
            snprintf(err, errlen, "client rdma: ibv_reg_mr(%zu KiB) failed: %s", r->bytes / 1024, strerror(reg_err));
            goto fail;
        }
    }
    r->rs = calloc(r->R, sizeof *r->rs);
    r->rq = calloc(r->R, sizeof *r->rq);
    if (!r->rs || !r->rq) {
        snprintf(err, errlen, "client rdma: out of memory");
        goto fail;
    }
    r->lkey = r->mr->lkey;
    r->ch = V.create_comp_channel(dev->ctx);
    if (!r->ch || fcntl(r->ch->fd, F_SETFL, fcntl(r->ch->fd, F_GETFL) | O_NONBLOCK) != 0) {
        snprintf(err, errlen, "client rdma: create_comp_channel failed");
        goto fail;
    }
    r->cq = V.create_cq(dev->ctx, (int)r->S + (int)r->R + 4, NULL, r->ch, 0);
    if (!r->cq) {
        snprintf(err, errlen, "client rdma: create_cq failed");
        goto fail;
    }
    struct ibv_qp_init_attr ia;
    memset(&ia, 0, sizeof ia);
    ia.send_cq = r->cq;
    ia.recv_cq = r->cq;
    ia.cap.max_send_wr = (uint32_t)r->S + 1;
    ia.cap.max_recv_wr = (uint32_t)r->R + 1;
    ia.cap.max_send_sge = 1;
    ia.cap.max_recv_sge = 1;
    ia.cap.max_inline_data = CRD_DESIRED_INLINE;
    ia.qp_type = IBV_QPT_RC;
    ia.sq_sig_all = 0;
    r->qp = V.create_qp(dev->pd, &ia);
    if (!r->qp) {
        ia.cap.max_inline_data = 0;
        r->qp = V.create_qp(dev->pd, &ia);
    }
    if (!r->qp) {
        snprintf(err, errlen, "client rdma: create_qp failed: %s", strerror(errno));
        goto fail;
    }
    r->max_inline_data = ia.cap.max_inline_data;
    struct ibv_qp_attr a;
    memset(&a, 0, sizeof a);
    a.qp_state = IBV_QPS_INIT;
    a.pkey_index = 0;
    a.port_num = dev->port;
    a.qp_access_flags = 0;
    int e = V.modify_qp(r->qp, &a, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
    if (e) {
        snprintf(err, errlen, "client rdma: modify_qp(INIT) failed: %s", strerror(e));
        goto fail;
    }
    r->qpn = r->qp->qp_num;
    r->psn = crd_new_psn();
    for (uint32_t off = 0; off < r->R && !r->err;) {
        uint16_t idxs[CRD_BATCH_MAX];
        int m = 0;
        while (off < r->R && m < CRD_BATCH_MAX)
            idxs[m++] = (uint16_t)off++;
        crd_repost_batch(r, idxs, m);
    }
    if (r->err) {
        snprintf(err, errlen, "client rdma: post_recv failed: %s", strerror(r->err));
        goto fail;
    }
    memset(ep_out, 0, TSDB_RDMA_EP_LEN);
    ep_out[0] = 1;
    ep_out[1] = r->dsnap.mtu;
    ep_out[2] = dev->link_layer;
    ep_out[3] = dev->port;
    put16(ep_out + 4, r->dsnap.lid);
    memcpy(ep_out + 6, r->dsnap.gid, 16);
    put32(ep_out + 22, r->qpn);
    put32(ep_out + 26, r->psn);
    put32(ep_out + 30, r->slot);
    put16(ep_out + 34, r->D);
    put16(ep_out + 36, r->K);
    ep_out[38] = 0;
    return r;
fail:
    tsdbc_rdma_close(r);
    return NULL;
}

int tsdbc_rdma_connect(tsdbc_rdma *r, const uint8_t peer_ep[TSDB_RDMA_EP_LEN],
                       const uint8_t token[TSDB_RDMA_TOKEN_LEN], int tcp_fd, int poll_us, int timeout_ms,
                       char *err, size_t errlen)
{
    if (!r || peer_ep[0] != 1) {
        snprintf(err, errlen, "client rdma: invalid server endpoint");
        return -1;
    }
    uint8_t p_mtu = peer_ep[1], p_ll = peer_ep[2];
    uint16_t p_lid = get16(peer_ep + 4);
    const uint8_t *p_gid = peer_ep + 6;
    uint32_t p_qpn = get32(peer_ep + 22), p_psn = get32(peer_ep + 26), p_slot = get32(peer_ep + 30);
    uint16_t p_data = get16(peer_ep + 34), p_ctl = get16(peer_ep + 36);
    if (p_mtu < 1 || p_mtu > 5 || p_ll != r->dev->link_layer || p_qpn >= (1u << 24) || p_psn >= (1u << 24) ||
        p_slot < 1024 || p_slot > (1u << 24) || !p_data || p_ctl < 4) {
        snprintf(err, errlen, "client rdma: server endpoint parameters invalid or mismatched");
        return -1;
    }
    struct ibv_qp_attr a;
    memset(&a, 0, sizeof a);
    a.qp_state = IBV_QPS_RTR;
    a.path_mtu = (enum ibv_mtu)(p_mtu < r->dsnap.mtu ? p_mtu : r->dsnap.mtu);
    a.dest_qp_num = p_qpn;
    a.rq_psn = p_psn;
    a.max_dest_rd_atomic = 1;
    a.min_rnr_timer = 12;
    a.ah_attr.dlid = p_lid;
    a.ah_attr.sl = 0;
    a.ah_attr.port_num = r->dev->port;
    if (r->dev->link_layer == CRD_LL_ETH || memcmp(p_gid, r->dsnap.gid, 8) != 0) {
        a.ah_attr.is_global = 1;
        memcpy(a.ah_attr.grh.dgid.raw, p_gid, 16);
        a.ah_attr.grh.sgid_index = (uint8_t)r->dsnap.gid_index;
        a.ah_attr.grh.hop_limit = 64;
    }
    int e = V.modify_qp(r->qp, &a,
                        IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
                            IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
    if (e) {
        snprintf(err, errlen, "client rdma: modify_qp(RTR) failed: %s", strerror(e));
        return -1;
    }
    memset(&a, 0, sizeof a);
    a.qp_state = IBV_QPS_RTS;
    a.timeout = 14;
    a.retry_cnt = 7;
    a.rnr_retry = 3;
    a.sq_psn = r->psn;
    a.max_rd_atomic = 1;
    e = V.modify_qp(r->qp, &a,
                    IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
                        IBV_QP_MAX_QP_RD_ATOMIC);
    if (e) {
        snprintf(err, errlen, "client rdma: modify_qp(RTS) failed: %s", strerror(e));
        return -1;
    }
    r->peer_data = p_data;
    r->peer_ctl = p_ctl;
    r->cr_data = p_data;
    r->cr_ctl = p_ctl;
    r->room = (p_slot < r->slot ? p_slot : r->slot) - CRD_HDR;
    r->poll_us = crd_resolve_poll_us(poll_us);

    /* Exchange 24-byte RDMA_HELLO / RDMA_READY token probe on the QP to verify fabric connectivity & identity. */
    int tmo = timeout_ms > 0 ? timeout_ms : 5000;
    uint8_t probe[TSDB_RDMA_PROBE_LEN];
    put32(probe, TSDB_RDMA_PROBE_MAGIC);
    put32(probe + 4, 0);
    memcpy(probe + 8, token, TSDB_RDMA_TOKEN_LEN);
    struct iovec iv = {probe, sizeof probe};
    if (tsdbc_rdma_writev(r, &iv, 1, tcp_fd, tmo) != (ssize_t)sizeof probe) {
        snprintf(err, errlen, "client rdma: failed sending RDMA_HELLO probe (%s)", strerror(errno));
        return -1;
    }
    uint8_t resp[TSDB_RDMA_PROBE_LEN];
    size_t got = 0;
    while (got < sizeof resp) {
        ssize_t n = tsdbc_rdma_read(r, resp + got, sizeof resp - got, tcp_fd, tmo);
        if (n <= 0) {
            snprintf(err, errlen, "client rdma: failed reading RDMA_READY probe (%s)", strerror(errno));
            return -1;
        }
        got += (size_t)n;
    }
    if (get32(resp) != TSDB_RDMA_PROBE_MAGIC || get32(resp + 4) != 1 ||
        !tsdb_ct_equal(resp + 8, token, TSDB_RDMA_TOKEN_LEN)) {
        snprintf(err, errlen, "client rdma: RDMA_READY probe token mismatch");
        return -1;
    }
    return 0;
}

ssize_t tsdbc_rdma_writev(tsdbc_rdma *r, const struct iovec *iov, int n, int tcp_fd, int timeout_ms)
{
    if (!r || r->err || r->ended) {
        errno = r && r->err ? r->err : EPIPE;
        return -1;
    }
    size_t total = 0;
    for (int i = 0; i < n; i++)
        total += iov[i].iov_len;
    crd_pump(r, 0);
    crd_spill(r);
    if (total == 0)
        crd_maybe_credit(r);
    if (r->err) {
        errno = r->err;
        return -1;
    }
    size_t pos = 0, vo = 0;
    int vi = 0;
    while (vi < n && iov[vi].iov_len == 0)
        vi++;
    while (pos < total) {
        if (r->cr_data <= 0 || r->s_n >= r->S) {
            if (pos > 0) {
                crd_pump(r, 0);
                crd_spill(r);
                if (r->err) {
                    errno = r->err;
                    return -1;
                }
            }
            if (r->cr_data <= 0 || r->s_n >= r->S) {
                if (crd_wait(r, 1, tcp_fd, timeout_ms) < 0)
                    return -1;
            }
        }
        struct ibv_sge sges[CRD_BATCH_MAX];
        struct ibv_send_wr wrs[CRD_BATCH_MAX], *bad = NULL;
        int nb = 0;
        int cur_cr = r->cr_data, cur_oc = r->owed_ctl, cur_od = r->owed_data;
        uint16_t cur_sn = r->s_n, cur_unsig = r->unsig;
        while (pos < total && nb < CRD_BATCH_MAX && cur_cr > 0 && cur_sn < r->S) {
            uint32_t k = (uint32_t)(total - pos < r->room ? total - pos : r->room);
            uint16_t si = (uint16_t)((r->s_head + cur_sn) % r->S);
            uint8_t *slot = crd_slot(r, r->R + si);
            uint8_t *dst = slot + CRD_HDR;
            for (uint32_t copied = 0; copied < k;) {
                size_t m = iov[vi].iov_len - vo;
                if (m > k - copied)
                    m = k - copied;
                memcpy(dst + copied, (const uint8_t *)iov[vi].iov_base + vo, m);
                copied += (uint32_t)m;
                vo += m;
                if (vo == iov[vi].iov_len) {
                    vi++;
                    vo = 0;
                }
            }
            int ctl = cur_oc > 255 ? 255 : cur_oc;
            int data = cur_od > 65535 ? 65535 : cur_od;
            slot[0] = CRD_MSG_DATA;
            slot[1] = (uint8_t)ctl;
            put16(slot + 2, (uint16_t)data);
            put32(slot + 4, k);
            cur_oc -= ctl;
            cur_od -= data;
            int sig = ++cur_unsig >= r->sig_every || cur_sn + 1 == r->S;
            if (sig)
                cur_unsig = 0;
            uint32_t msg_len = CRD_HDR + k;
            sges[nb] = (struct ibv_sge){(uintptr_t)slot, msg_len, r->lkey};
            memset(&wrs[nb], 0, sizeof wrs[nb]);
            wrs[nb].wr_id = CRD_WR(CRD_WR_SEND, si);
            wrs[nb].sg_list = &sges[nb];
            wrs[nb].num_sge = 1;
            wrs[nb].opcode = IBV_WR_SEND;
            wrs[nb].send_flags =
                (sig ? IBV_SEND_SIGNALED : 0) | (msg_len <= r->max_inline_data ? IBV_SEND_INLINE : 0);
            if (nb > 0)
                wrs[nb - 1].next = &wrs[nb];
            nb++;
            cur_sn++;
            cur_cr--;
            pos += k;
        }
        int e = ibv_post_send(r->qp, &wrs[0], &bad);
        if (e) {
            r->err = e;
            errno = e;
            return -1;
        }
        r->owed_ctl = cur_oc;
        r->owed_data = cur_od;
        r->s_n = cur_sn;
        r->unsig = cur_unsig;
        r->cr_data = cur_cr;
    }
    return (ssize_t)total;
}

ssize_t tsdbc_rdma_read(tsdbc_rdma *r, void *dst, size_t n, int tcp_fd, int timeout_ms)
{
    if (!r || r->err) {
        errno = r && r->err ? r->err : EIO;
        return -1;
    }
    if (r->spill_off < r->spill_len) {
        size_t k = r->spill_len - r->spill_off;
        if (k > n)
            k = n;
        memcpy(dst, r->spill + r->spill_off, k);
        r->spill_off += k;
        return (ssize_t)k;
    }
    if (!r->rq_n) {
        crd_pump(r, 0);
        if (r->err) {
            errno = r->err;
            return -1;
        }
        if (!r->rq_n) {
            if (r->ended)
                return 0;
            if (crd_wait(r, 0, tcp_fd, timeout_ms) < 0)
                return r->ended ? 0 : -1;
        }
    }
    uint16_t rx_rep[CRD_BATCH_MAX];
    int nrx = 0;
    size_t got = 0;
    while (got < n && r->rq_n) {
        uint16_t idx = r->rq[r->rq_head];
        struct crd_rslot *s = &r->rs[idx];
        size_t k = s->len - s->off;
        if (k > n - got)
            k = n - got;
        memcpy((uint8_t *)dst + got, crd_slot(r, idx) + CRD_HDR + s->off, k);
        s->off += (uint32_t)k;
        got += k;
        int full_slot = 0;
        if (s->off == s->len) {
            full_slot = (s->len == r->room);
            r->rq_head = (uint16_t)((r->rq_head + 1) % r->R);
            r->rq_n--;
            rx_rep[nrx++] = idx;
            if (nrx == CRD_BATCH_MAX) {
                crd_repost_batch(r, rx_rep, nrx);
                nrx = 0;
            }
            r->owed_data++;
        }
        if (!r->rq_n && got < n && !r->err && full_slot) {
            if (nrx > 0) {
                crd_repost_batch(r, rx_rep, nrx);
                nrx = 0;
            }
            if (!r->err)
                crd_maybe_credit(r);
            if (!r->err)
                crd_pump(r, 0);
        }
    }
    if (nrx > 0 && !r->err)
        crd_repost_batch(r, rx_rep, nrx);
    if (got) {
        if (r->owed_data >= 2)
            crd_maybe_credit(r);
        return (ssize_t)got;
    }
    if (r->err) {
        errno = r->err;
        return -1;
    }
    return 0;
}

static void crd_drain_wait(tsdbc_rdma *r, unsigned want, uint64_t t0)
{
    for (;;) {
        crd_pump(r, 1);
        if ((r->marks & want) == want)
            return;
        uint64_t elapsed_ms = (crd_mono_ns() - t0) / 1000000ull;
        if (elapsed_ms >= CRD_DRAIN_MS)
            return;
        if (ibv_req_notify_cq(r->cq, 0) != 0)
            return;
        crd_pump(r, 1);
        if ((r->marks & want) == want)
            return;
        long left = CRD_DRAIN_MS - (long)elapsed_ms;
        struct pollfd pf = {r->ch->fd, POLLIN, 0};
        if (poll(&pf, 1, left < 50 ? (int)left : 50) > 0)
            (void)crd_take_events(r);
    }
}

void tsdbc_rdma_close(tsdbc_rdma *r)
{
    if (!r)
        return;
    if (r->qp) {
        struct ibv_qp_attr a;
        memset(&a, 0, sizeof a);
        a.qp_state = IBV_QPS_ERR;
        if (V.modify_qp(r->qp, &a, IBV_QP_STATE) == 0) {
            crd_pump(r, 1);
            uint64_t t0 = crd_mono_ns();
            struct ibv_recv_wr rwr, *rbad = NULL;
            memset(&rwr, 0, sizeof rwr);
            rwr.wr_id = CRD_WR(CRD_WR_MARK, CRD_MARK_RECV);
            if (ibv_post_recv(r->qp, &rwr, &rbad) == 0)
                crd_drain_wait(r, CRD_MARK_RECV, t0);
            if (r->room > 0) {
                struct ibv_send_wr swr, *sbad = NULL;
                memset(&swr, 0, sizeof swr);
                swr.wr_id = CRD_WR(CRD_WR_MARK, CRD_MARK_SEND);
                swr.opcode = IBV_WR_SEND;
                swr.send_flags = IBV_SEND_SIGNALED;
                if (ibv_post_send(r->qp, &swr, &sbad) == 0)
                    crd_drain_wait(r, CRD_MARK_SEND, t0);
            }
        }
        V.destroy_qp(r->qp);
    }
    if (r->cq)
        V.destroy_cq(r->cq);
    if (r->ch)
        V.destroy_comp_channel(r->ch);
    if (r->mr)
        V.dereg_mr(r->mr);
    if (r->base && r->base != MAP_FAILED)
        munmap(r->base, r->mmap_bytes);
    free(r->rs);
    free(r->rq);
    free(r->spill);
    free(r);
}

#else /* !TSDB_RDMA || !__linux__ */

tsdbc_rdma *tsdbc_rdma_create(const char *dev_spec, uint8_t ep_out[TSDB_RDMA_EP_LEN], char *err, size_t errlen)
{
    (void)dev_spec;
    (void)ep_out;
    snprintf(err, errlen, "client rdma: built without RDMA support (NO_RDMA=1)");
    errno = ENOSYS;
    return NULL;
}

int tsdbc_rdma_connect(tsdbc_rdma *r, const uint8_t peer_ep[TSDB_RDMA_EP_LEN],
                       const uint8_t token[TSDB_RDMA_TOKEN_LEN], int tcp_fd, int poll_us, int timeout_ms,
                       char *err, size_t errlen)
{
    (void)r;
    (void)peer_ep;
    (void)token;
    (void)tcp_fd;
    (void)poll_us;
    (void)timeout_ms;
    snprintf(err, errlen, "client rdma: built without RDMA support (NO_RDMA=1)");
    errno = ENOSYS;
    return -1;
}

ssize_t tsdbc_rdma_writev(tsdbc_rdma *r, const struct iovec *iov, int n, int tcp_fd, int timeout_ms)
{
    (void)r;
    (void)iov;
    (void)n;
    (void)tcp_fd;
    (void)timeout_ms;
    errno = ENOSYS;
    return -1;
}

ssize_t tsdbc_rdma_read(tsdbc_rdma *r, void *dst, size_t n, int tcp_fd, int timeout_ms)
{
    (void)r;
    (void)dst;
    (void)n;
    (void)tcp_fd;
    (void)timeout_ms;
    errno = ENOSYS;
    return -1;
}

void tsdbc_rdma_close(tsdbc_rdma *r) { (void)r; }

#endif

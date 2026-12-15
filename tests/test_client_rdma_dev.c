/* SPDX-License-Identifier: AGPL-3.0-only */
/* The client's cache of opened RDMA devices (crd_get_dev) on a fake HCA with two ports: ports that go down and come
 * back find the entry opened before and open nothing again. client/tsdb_rdma.c is included for its static verbs table;
 * no device and no libibverbs is needed. Skipped in a build without RDMA. */
#include "tsdb_rdma.c"

#if defined(TSDB_RDMA) && defined(__linux__)
#include <sys/stat.h>

static int failures;
#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #c);                                      \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static struct ibv_device fake_dev;
static struct ibv_device *fake_list[2] = {&fake_dev, NULL};
static struct verbs_context fake_ctx[16]; /* zeroed: no extended ops, so crd_port_query asks V.query_port */
static struct ibv_pd fake_pd[16];
static int opens, closes, pds;
static int active_port = 1; /* the one port that is up; 0: none */

static struct ibv_device **f_list(int *n) { *n = 1; return fake_list; }
static void f_free_list(struct ibv_device **l) { (void)l; }
static const char *f_name(struct ibv_device *d) { (void)d; return "fake0"; }
static struct ibv_context *f_open(struct ibv_device *d)
{
    if (opens == 16)
        return NULL;
    struct ibv_context *c = &fake_ctx[opens++].context;
    c->device = d;
    return c;
}
static int f_close(struct ibv_context *c) { (void)c; closes++; return 0; }
static int f_query_device(struct ibv_context *c, struct ibv_device_attr *a)
{
    (void)c;
    memset(a, 0, sizeof *a);
    a->phys_port_cnt = 2;
    return 0;
}
static int f_query_port(struct ibv_context *c, uint8_t port, struct _compat_ibv_port_attr *out)
{
    (void)c;
    struct ibv_port_attr *pa = (struct ibv_port_attr *)out; /* crd_port_query passes one */
    pa->state = port == active_port ? IBV_PORT_ACTIVE : IBV_PORT_DOWN;
    pa->link_layer = IBV_LINK_LAYER_INFINIBAND;
    pa->active_mtu = IBV_MTU_4096;
    pa->lid = (uint16_t)(100 + port);
    return 0;
}
static int f_query_gid(struct ibv_context *c, uint8_t port, int i, union ibv_gid *g)
{
    (void)c, (void)i;
    memset(g, port, sizeof *g);
    return 0;
}
static struct ibv_pd *f_alloc_pd(struct ibv_context *c) { (void)c; return &fake_pd[pds++]; }
static int f_dealloc_pd(struct ibv_pd *p) { (void)p; pds--; return 0; }

/* Fake verbs ops for testing IBV_SEND_INLINE negotiation, fallback to 0, and send_flags. */
static struct ibv_mr fake_mr;
static struct ibv_comp_channel fake_ch;
static struct ibv_cq fake_cq;
static struct ibv_qp fake_qp;
static uint32_t f_qp_inline_cap;
static int f_qp_reject_nonzero_inline;
static int f_qp_create_calls;
static unsigned int f_last_send_flags;
static uint32_t f_last_send_len;
static int f_post_send_calls;
static size_t f_reg_mr_max_bytes;
static int f_reg_mr_fail_errno;
static int f_reg_mr_calls;
static int f_poll_cq_calls;
static int f_req_notify_calls;
static int f_req_notify_err;
static int f_seq;
static int f_last_recv_seq;
static int f_first_send_seq;
static int f_first_poll_seq;
static int f_post_recv_wrs;
static uint8_t f_last_send_hdr[CRD_HDR];

static struct ibv_mr *f_reg_mr(struct ibv_pd *pd, void *addr, size_t len, int acc)
{
    (void)pd, (void)addr, (void)acc;
    f_reg_mr_calls++;
    if (f_reg_mr_fail_errno) {
        errno = f_reg_mr_fail_errno;
        return NULL;
    }
    if (f_reg_mr_max_bytes && len > f_reg_mr_max_bytes) {
        errno = ENOMEM;
        return NULL;
    }
    fake_mr.lkey = 0x1234;
    return &fake_mr;
}
static int f_dereg_mr(struct ibv_mr *mr) { (void)mr; return 0; }
static struct ibv_comp_channel *f_create_ch(struct ibv_context *ctx)
{
    (void)ctx;
    int pfd[2];
    if (pipe(pfd) != 0)
        return NULL;
    close(pfd[1]);
    fake_ch.fd = pfd[0];
    return &fake_ch;
}
static int f_destroy_ch(struct ibv_comp_channel *ch)
{
    if (ch && ch->fd >= 0) {
        close(ch->fd);
        ch->fd = -1;
    }
    return 0;
}
static struct ibv_cq *f_create_cq(struct ibv_context *ctx, int cqe, void *c, struct ibv_comp_channel *ch, int v)
{
    (void)cqe, (void)c, (void)ch, (void)v;
    fake_cq.context = ctx;
    return &fake_cq;
}
static int f_destroy_cq(struct ibv_cq *cq) { (void)cq; return 0; }
static struct ibv_qp *f_create_qp(struct ibv_pd *pd, struct ibv_qp_init_attr *ia)
{
    f_qp_create_calls++;
    if (f_qp_reject_nonzero_inline && ia->cap.max_inline_data != 0) {
        errno = EINVAL;
        return NULL;
    }
    if (ia->cap.max_inline_data > f_qp_inline_cap)
        ia->cap.max_inline_data = f_qp_inline_cap;
    fake_qp.context = pd->context;
    fake_qp.qp_num = 42;
    return &fake_qp;
}
static int f_modify_qp(struct ibv_qp *qp, struct ibv_qp_attr *a, int mask)
{
    (void)qp, (void)a, (void)mask;
    return 0;
}
static int f_destroy_qp(struct ibv_qp *qp) { (void)qp; return 0; }
static int f_post_recv(struct ibv_qp *qp, struct ibv_recv_wr *wr, struct ibv_recv_wr **bad)
{
    (void)qp, (void)bad;
    for (struct ibv_recv_wr *w = wr; w; w = w->next)
        f_post_recv_wrs++;
    f_last_recv_seq = ++f_seq;
    return 0;
}
static int f_post_send(struct ibv_qp *qp, struct ibv_send_wr *wr, struct ibv_send_wr **bad)
{
    (void)qp, (void)bad;
    f_post_send_calls++;
    if (!f_first_send_seq)
        f_first_send_seq = ++f_seq;
    for (struct ibv_send_wr *w = wr; w; w = w->next) {
        f_last_send_flags = w->send_flags;
        f_last_send_len = (w->num_sge > 0 && w->sg_list) ? w->sg_list[0].length : 0;
        if (w->num_sge > 0 && w->sg_list && w->sg_list[0].length >= CRD_HDR)
            memcpy(f_last_send_hdr, (const void *)(uintptr_t)w->sg_list[0].addr, CRD_HDR);
    }
    return 0;
}
static int f_poll_cq(struct ibv_cq *cq, int n, struct ibv_wc *wc)
{
    (void)cq, (void)n, (void)wc;
    f_poll_cq_calls++;
    if (!f_first_poll_seq)
        f_first_poll_seq = ++f_seq;
    return 0;
}
static int f_req_notify(struct ibv_cq *cq, int sol)
{
    (void)cq, (void)sol;
    f_req_notify_calls++;
    return f_req_notify_err;
}

static void test_inline_negotiation(void)
{
    V.reg_mr = f_reg_mr;
    V.dereg_mr = f_dereg_mr;
    V.create_comp_channel = f_create_ch;
    V.destroy_comp_channel = f_destroy_ch;
    V.create_cq = f_create_cq;
    V.destroy_cq = f_destroy_cq;
    V.create_qp = f_create_qp;
    V.modify_qp = f_modify_qp;
    V.destroy_qp = f_destroy_qp;

    for (int i = 0; i < 16; i++) {
        fake_ctx[i].context.ops.post_recv = f_post_recv;
        fake_ctx[i].context.ops.post_send = f_post_send;
        fake_ctx[i].context.ops.poll_cq = f_poll_cq;
        fake_ctx[i].context.ops.req_notify_cq = f_req_notify;
        fake_pd[i].context = &fake_ctx[i].context;
    }

    /* Case 1: HCA negotiates max_inline_data down to 128 bytes */
    active_port = 1;
    f_qp_inline_cap = 128;
    f_qp_reject_nonzero_inline = 0;
    f_qp_create_calls = 0;
    uint8_t ep[TSDB_RDMA_EP_LEN];
    char err[256] = "";
    tsdbc_rdma *r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
    CHECK(r != NULL);
    if (r) {
        CHECK(f_qp_create_calls == 1);
        CHECK(r->max_inline_data == 128);
        r->peer_data = r->cr_data = 8;
        r->peer_ctl = r->cr_ctl = 4;
        r->room = r->slot - CRD_HDR;

        /* 120-byte payload + 8-byte header = 128 <= 128 -> inline */
        uint8_t small[120] = {1};
        struct iovec iv1 = {small, sizeof small};
        f_last_send_flags = 0;
        CHECK(tsdbc_rdma_writev(r, &iv1, 1, -1, 1000) == (ssize_t)sizeof small);
        CHECK(f_last_send_len == 128);
        CHECK((f_last_send_flags & IBV_SEND_INLINE) != 0);

        /* 121-byte payload + 8-byte header = 129 > 128 -> not inline */
        uint8_t big[121] = {2};
        struct iovec iv2 = {big, sizeof big};
        f_last_send_flags = 0;
        CHECK(tsdbc_rdma_writev(r, &iv2, 1, -1, 1000) == (ssize_t)sizeof big);
        CHECK(f_last_send_len == 129);
        CHECK((f_last_send_flags & IBV_SEND_INLINE) == 0);

        /* Credit message (8 bytes <= 128) -> inline */
        r->owed_data = r->D;
        f_last_send_flags = 0;
        crd_maybe_credit(r);
        CHECK(f_last_send_len == CRD_HDR);
        CHECK((f_last_send_flags & IBV_SEND_INLINE) != 0);

        /* Credit piggybacking on data writev: owed_data >= dthr must NOT send a separate CREDIT WR before DATA */
        r->owed_data = r->D;
        f_post_send_calls = 0;
        memset(f_last_send_hdr, 0, sizeof f_last_send_hdr);
        CHECK(tsdbc_rdma_writev(r, &iv1, 1, -1, 1000) == (ssize_t)sizeof small);
        CHECK(f_post_send_calls == 1);
        CHECK(f_last_send_hdr[0] == CRD_MSG_DATA && get16(f_last_send_hdr + 2) == r->D);
        CHECK(r->owed_data == 0);

        r->room = 0; /* skip drain wait in close on fake CQ */
        r->qp = NULL;
        tsdbc_rdma_close(r);
    }

    /* Case 2: HCA rejects non-zero max_inline_data -> clean fallback to 0 */
    f_qp_inline_cap = 0;
    f_qp_reject_nonzero_inline = 1;
    f_qp_create_calls = 0;
    r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
    CHECK(r != NULL);
    if (r) {
        CHECK(f_qp_create_calls == 2);
        CHECK(r->max_inline_data == 0);
        r->peer_data = r->cr_data = 8;
        r->peer_ctl = r->cr_ctl = 4;
        r->room = r->slot - CRD_HDR;

        uint8_t tiny[8] = {3};
        struct iovec iv = {tiny, sizeof tiny};
        f_last_send_flags = 0;
        CHECK(tsdbc_rdma_writev(r, &iv, 1, -1, 1000) == (ssize_t)sizeof tiny);
        CHECK((f_last_send_flags & IBV_SEND_INLINE) == 0);

        r->owed_data = r->D;
        f_last_send_flags = 0;
        crd_maybe_credit(r);
        CHECK((f_last_send_flags & IBV_SEND_INLINE) == 0);

        r->room = 0;
        r->qp = NULL;
        tsdbc_rdma_close(r);
    }
}

static void test_ring_geom_and_fallback(void)
{
    uint8_t ep[TSDB_RDMA_EP_LEN];
    char err[256] = "";
    f_qp_inline_cap = 256;
    f_qp_reject_nonzero_inline = 0;
    f_reg_mr_fail_errno = 0;

    /* Default (unconstrained reg_mr): high memlock gets 128 KiB x (16+4+16) = 4.5 MiB, stock 8 MiB gets 64 KiB x (12+4+12). */
    f_reg_mr_max_bytes = 0;
    f_reg_mr_calls = 0;
    tsdbc_rdma *r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
    CHECK(r != NULL);
    if (r) {
        struct rlimit rl;
        int high = (getrlimit(RLIMIT_MEMLOCK, &rl) != 0 || rl.rlim_cur == RLIM_INFINITY ||
                    rl.rlim_cur >= (rlim_t)64 * 1024 * 1024);
        if (high) {
            CHECK(r->slot == 131072);
            CHECK(r->D == 16 && r->K == 4 && r->S == 16);
            CHECK(r->bytes == (size_t)36 * 131072);
            CHECK(get32(ep + 30) == 131072 && get16(ep + 34) == 16 && get16(ep + 36) == 4);
        } else if (rl.rlim_cur >= (rlim_t)4 * 1024 * 1024) {
            CHECK(r->slot == 65536);
            CHECK(r->D == 12 && r->K == 4 && r->S == 12);
            CHECK(r->bytes == (size_t)28 * 65536);
        }
        r->room = 0;
        r->qp = NULL;
        tsdbc_rdma_close(r);
    }

    struct rlimit rl;
    int memlock_low = (getrlimit(RLIMIT_MEMLOCK, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY &&
                       rl.rlim_cur < (rlim_t)4 * 1024 * 1024);

    /* ENOMEM above 2 MiB -> cleanly falls back to 64 KiB x (12+4+12) = 1.75 MiB */
    if (!memlock_low) {
        f_reg_mr_max_bytes = 2u << 20;
        f_reg_mr_calls = 0;
        r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
        CHECK(r != NULL);
        if (r) {
            CHECK(r->slot == 65536);
            CHECK(r->D == 12 && r->K == 4 && r->S == 12);
            CHECK(r->bytes == (size_t)28 * 65536);
            CHECK(get32(ep + 30) == 65536 && get16(ep + 34) == 12 && get16(ep + 36) == 4);
            r->room = 0;
            r->qp = NULL;
            tsdbc_rdma_close(r);
        }

        /* ENOMEM above 1 MiB -> cleanly falls back to 32 KiB x (8+4+8) = 640 KiB */
        f_reg_mr_max_bytes = 1u << 20;
        r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
        CHECK(r != NULL);
        if (r) {
            CHECK(r->slot == 32768);
            CHECK(r->D == 8 && r->K == 4 && r->S == 8);
            CHECK(r->bytes == (size_t)20 * 32768);
            r->room = 0;
            r->qp = NULL;
            tsdbc_rdma_close(r);
        }
    }

    /* Non-ENOMEM error (EACCES) fails immediately without stepping down */
    f_reg_mr_max_bytes = 0;
    f_reg_mr_fail_errno = EACCES;
    f_reg_mr_calls = 0;
    r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
    CHECK(r == NULL);
    CHECK(f_reg_mr_calls == 1);
    f_reg_mr_fail_errno = 0;
}

/* Verify bulk tsdbc_rdma_read reposts consumed receive slots BEFORE sending mid-loop CRD_MSG_CREDIT and BEFORE polling CQ. */
static void test_read_midloop_repost_before_credit(void)
{
    uint8_t ep[TSDB_RDMA_EP_LEN];
    char err[256] = "";
    f_reg_mr_max_bytes = 0;
    f_reg_mr_fail_errno = 0;
    tsdbc_rdma *r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
    CHECK(r != NULL);
    if (!r)
        return;
    r->peer_data = r->cr_data = 16;
    r->peer_ctl = r->cr_ctl = 4;
    r->room = r->slot - CRD_HDR;

    int dthr = r->D / 4 ? r->D / 4 : 1;
    for (int i = 0; i < dthr; i++) {
        memset(crd_slot(r, (uint32_t)i) + CRD_HDR, 0x41 + i, r->room);
        r->rs[i] = (struct crd_rslot){r->room, 0};
        r->rq[i] = (uint16_t)i;
    }
    r->rq_head = 0;
    r->rq_n = (uint16_t)dthr;

    size_t want = (size_t)(dthr + 1) * r->room;
    uint8_t *buf = malloc(want);
    CHECK(buf != NULL);
    if (buf) {
        f_seq = 0;
        f_last_recv_seq = 0;
        f_first_send_seq = 0;
        f_first_poll_seq = 0;
        f_post_recv_wrs = 0;
        f_post_send_calls = 0;
        f_poll_cq_calls = 0;
        memset(f_last_send_hdr, 0, sizeof f_last_send_hdr);

        ssize_t got = tsdbc_rdma_read(r, buf, want, -1, 1000);
        CHECK(got == (ssize_t)((size_t)dthr * r->room));
        CHECK(f_post_recv_wrs == dthr);
        CHECK(f_post_send_calls == 1);
        CHECK(f_poll_cq_calls == 1);
        CHECK(f_last_recv_seq > 0 && f_first_send_seq > f_last_recv_seq && f_first_poll_seq > f_first_send_seq);
        CHECK(f_last_send_hdr[0] == CRD_MSG_CREDIT && get16(f_last_send_hdr + 2) == (uint16_t)dthr);
        CHECK(r->owed_data == 0);
        free(buf);
    }
    r->room = 0;
    r->qp = NULL;
    tsdbc_rdma_close(r);
}

static void test_poll_us_override(void)
{
    unsetenv("TSDBC_RDMA_POLL_US");
    CHECK(crd_resolve_poll_us(0) == 25);
    CHECK(crd_resolve_poll_us(50) == 50);
    CHECK(crd_resolve_poll_us(-1) == 0);
    CHECK(crd_resolve_poll_us(5000) == 1000);

    setenv("TSDBC_RDMA_POLL_US", "0", 1);
    CHECK(crd_resolve_poll_us(0) == 0);
    CHECK(crd_resolve_poll_us(50) == 0);

    setenv("TSDBC_RDMA_POLL_US", "75", 1);
    CHECK(crd_resolve_poll_us(0) == 75);
    CHECK(crd_resolve_poll_us(10) == 75);

    setenv("TSDBC_RDMA_POLL_US", "9999", 1);
    CHECK(crd_resolve_poll_us(0) == 1000);

    setenv("TSDBC_RDMA_POLL_US", "notanumber", 1);
    CHECK(crd_resolve_poll_us(0) == 25);
    CHECK(crd_resolve_poll_us(40) == 40);

    /* With TSDBC_RDMA_POLL_US=0, crd_wait skips the 15-spin loop and arms CQ immediately. */
    setenv("TSDBC_RDMA_POLL_US", "0", 1);
    uint8_t ep[TSDB_RDMA_EP_LEN];
    char err[256] = "";
    tsdbc_rdma *r = tsdbc_rdma_create("fake0", ep, err, sizeof err);
    CHECK(r != NULL);
    if (r) {
        CHECK(r->poll_us == 0);
        f_poll_cq_calls = 0;
        f_req_notify_calls = 0;
        f_req_notify_err = EIO; /* stop crd_wait right when it arms the CQ */
        CHECK(crd_wait(r, 0, -1, 1000) < 0);
        CHECK(f_req_notify_calls == 1);
        CHECK(f_poll_cq_calls == 1);
        f_req_notify_err = 0;
        r->room = 0;
        r->qp = NULL;
        tsdbc_rdma_close(r);
    }
    unsetenv("TSDBC_RDMA_POLL_US");
}

/* Multi-HCA iWARP filter + RoCEv2 IPv4-mapped sysfs GID selection + GID 0 fallback */
static struct ibv_device mh_iwarp_dev;
static struct ibv_device mh_roce_dev;
static struct ibv_device *mh_list[3] = {&mh_iwarp_dev, &mh_roce_dev, NULL};
static struct verbs_context mh_ctx[8];
static struct ibv_pd mh_pd[8];
static int mh_opens, mh_iwarp_opens, mh_pds;
static int mh_roce_has_ipv4 = 1;

static struct ibv_device **mh_get_list(int *n) { *n = 2; return mh_list; }
static const char *mh_get_name(struct ibv_device *d) { return d == &mh_iwarp_dev ? "iwarp0" : "roce0"; }
static struct ibv_context *mh_open(struct ibv_device *d)
{
    if (d == &mh_iwarp_dev)
        mh_iwarp_opens++;
    struct ibv_context *c = &mh_ctx[mh_opens++].context;
    c->device = d;
    return c;
}
static int mh_query_device(struct ibv_context *c, struct ibv_device_attr *a)
{
    (void)c;
    memset(a, 0, sizeof *a);
    a->phys_port_cnt = 1;
    return 0;
}
static int mh_query_port(struct ibv_context *c, uint8_t port, struct _compat_ibv_port_attr *out)
{
    struct ibv_port_attr *pa = (struct ibv_port_attr *)out;
    (void)port;
    pa->state = IBV_PORT_ACTIVE;
    pa->active_mtu = IBV_MTU_4096;
    pa->lid = 0;
    pa->gid_tbl_len = 4;
    /* Give iwarp0 UNSPECIFIED link_layer to verify transport_type filter catches it even if link_layer looks IB! */
    pa->link_layer = (c->device == &mh_iwarp_dev) ? IBV_LINK_LAYER_UNSPECIFIED : IBV_LINK_LAYER_ETHERNET;
    return 0;
}
static int mh_query_gid(struct ibv_context *c, uint8_t port, int idx, union ibv_gid *g)
{
    (void)c, (void)port;
    memset(g, 0, sizeof *g);
    if (idx == 0 || idx == 1) {
        /* Link-local IPv6 GID: fe80::1 */
        g->raw[0] = 0xfe;
        g->raw[1] = 0x80;
        g->raw[15] = (uint8_t)(idx + 1);
        return 0;
    }
    if ((idx == 2 || idx == 3) && mh_roce_has_ipv4) {
        /* IPv4-mapped GID: ::ffff:192.0.2.30 (RFC 5737 TEST-NET-1; last byte distinguishes idx) */
        g->raw[10] = 0xff;
        g->raw[11] = 0xff;
        g->raw[12] = 192;
        g->raw[13] = 0;
        g->raw[14] = 2;
        g->raw[15] = (uint8_t)(28 + idx);
        return 0;
    }
    return 0; /* zero GID */
}
static struct ibv_pd *mh_alloc_pd(struct ibv_context *c) { (void)c; return &mh_pd[mh_pds++]; }

static void write_sysfs_file(const char *path, const char *val)
{
    FILE *f = fopen(path, "w");
    CHECK(f != NULL);
    if (f) {
        fputs(val, f);
        fclose(f);
    }
}

static void test_iwarp_filter_and_rocev2_gid(const char *scratch)
{
    struct crd_dev *saved_devs = g_crd_devs;
    const char *saved_sysfs = g_crd_sysfs_ib;
    struct crd_verbs saved_V = V;
    g_crd_devs = NULL;

    mh_iwarp_dev.transport_type = IBV_TRANSPORT_IWARP;
    mh_roce_dev.transport_type = IBV_TRANSPORT_IB;
    V.get_device_list = mh_get_list;
    V.get_device_name = mh_get_name;
    V.open_device = mh_open;
    V.query_device = mh_query_device;
    V.query_port = mh_query_port;
    V.query_gid = mh_query_gid;
    V.alloc_pd = mh_alloc_pd;

    /* 1. iWARP device must be skipped on both auto-discover and explicit name without opening it */
    struct crd_snap sn = {0};
    char err[256] = "";
    mh_iwarp_opens = 0;
    CHECK(crd_get_dev(NULL, &sn, err, sizeof err) == NULL); /* roce0 is Ethernet (not auto-picked), iwarp0 filtered */
    CHECK(mh_iwarp_opens == 0);
    CHECK(crd_get_dev("iwarp0", &sn, err, sizeof err) == NULL);
    CHECK(mh_iwarp_opens == 0);
    CHECK(strstr(err, "not an IB/RoCE") != NULL);

    /* 2. Create fake sysfs tree with RoCE v1 (0, 2) and RoCE v2 (1=IPv6, 3=IPv4-mapped) */
    char root[220];
    snprintf(root, sizeof root, "%s/tsdb-roce-sysfs.XXXXXX", scratch);
    CHECK(mkdtemp(root) != NULL);
    char p[320];
    snprintf(p, sizeof p, "%s/roce0", root);
    CHECK(mkdir(p, 0755) == 0);
    snprintf(p, sizeof p, "%s/roce0/ports", root);
    CHECK(mkdir(p, 0755) == 0);
    snprintf(p, sizeof p, "%s/roce0/ports/1", root);
    CHECK(mkdir(p, 0755) == 0);
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs", root);
    CHECK(mkdir(p, 0755) == 0);
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types", root);
    CHECK(mkdir(p, 0755) == 0);
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types/0", root);
    write_sysfs_file(p, "IB/RoCE v1\n");
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types/1", root);
    write_sysfs_file(p, "RoCE v2\n");
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types/2", root);
    write_sysfs_file(p, "IB/RoCE v1\n");
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types/3", root);
    write_sysfs_file(p, "RoCE v2\n");

    g_crd_sysfs_ib = root;
    mh_roce_has_ipv4 = 1;
    struct crd_dev *d = crd_get_dev("roce0", &sn, err, sizeof err);
    CHECK(d != NULL);
    if (d) {
        CHECK(d->gid_index == 3 && sn.gid_index == 3);
        CHECK(sn.gid[10] == 0xff && sn.gid[11] == 0xff && sn.gid[15] == 31);
    }
    /* Cached lookup re-ranks GIDs if IPv4 disappears/returns */
    mh_roce_has_ipv4 = 0;
    struct crd_dev *d2 = crd_get_dev("roce0", &sn, err, sizeof err);
    CHECK(d2 == d);
    if (d2) {
        CHECK(d2->gid_index == 1 && sn.gid_index == 1);
        CHECK(sn.gid[0] == 0xfe && sn.gid[1] == 0x80 && sn.gid[15] == 2);
    }
    while (g_crd_devs) {
        struct crd_dev *nx = g_crd_devs->next;
        free(g_crd_devs);
        g_crd_devs = nx;
    }

    /* 3. RoCEv2 IPv6-only (no IPv4 GID) -> picks GID 1 (RoCE v2) over GID 0 (IB/RoCE v1) */
    mh_roce_has_ipv4 = 0;
    d = crd_get_dev("roce0", &sn, err, sizeof err);
    CHECK(d != NULL);
    if (d) {
        CHECK(d->gid_index == 1);
        CHECK(sn.gid[0] == 0xfe && sn.gid[1] == 0x80 && sn.gid[15] == 2);
    }
    while (g_crd_devs) {
        struct crd_dev *nx = g_crd_devs->next;
        free(g_crd_devs);
        g_crd_devs = nx;
    }

    /* 4. Sysfs absent -> cleanly falls back to GID 0 */
    g_crd_sysfs_ib = "/nonexistent/tsdb-sysfs-absent";
    mh_roce_has_ipv4 = 1;
    d = crd_get_dev("roce0", &sn, err, sizeof err);
    CHECK(d != NULL);
    if (d) {
        CHECK(d->gid_index == 0);
        CHECK(sn.gid[0] == 0xfe && sn.gid[1] == 0x80 && sn.gid[15] == 1);
    }
    while (g_crd_devs) {
        struct crd_dev *nx = g_crd_devs->next;
        free(g_crd_devs);
        g_crd_devs = nx;
    }

    /* Clean up fake sysfs tree */
    for (int i = 0; i < 4; i++) {
        snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types/%d", root, i);
        unlink(p);
    }
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs/types", root);
    rmdir(p);
    snprintf(p, sizeof p, "%s/roce0/ports/1/gid_attrs", root);
    rmdir(p);
    snprintf(p, sizeof p, "%s/roce0/ports/1", root);
    rmdir(p);
    snprintf(p, sizeof p, "%s/roce0/ports", root);
    rmdir(p);
    snprintf(p, sizeof p, "%s/roce0", root);
    rmdir(p);
    rmdir(root);

    g_crd_sysfs_ib = saved_sysfs;
    g_crd_devs = saved_devs;
    V = saved_V;
}

static struct crd_dev *get(const char *spec, int want_port)
{
    struct crd_snap sn = {0};
    char err[256] = "";
    active_port = want_port;
    struct crd_dev *d = crd_get_dev(spec, &sn, err, sizeof err);
    if (want_port) {
        CHECK(d != NULL);
        if (d) {
            CHECK(d->port == want_port);
            CHECK(sn.lid == 100 + want_port);
        }
    } else {
        CHECK(d == NULL);
        CHECK(err[0] != 0);
    }
    return d;
}

int main(int argc, char **argv)
{
    const char *scratch = argc > 1 ? argv[1] : (getenv("TMPDIR") ? getenv("TMPDIR") : "/tmp");
    V.get_device_list = f_list;
    V.free_device_list = f_free_list;
    V.get_device_name = f_name;
    V.open_device = f_open;
    V.close_device = f_close;
    V.query_device = f_query_device;
    V.query_port = f_query_port;
    V.query_gid = f_query_gid;
    V.alloc_pd = f_alloc_pd;
    V.dealloc_pd = f_dealloc_pd;
    g_crd_init = 1;

    for (int named = 0; named < 2; named++) { /* no device named, and a device without a port */
        const char *spec = named ? "fake0" : NULL;
        int open0 = opens - closes, pd0 = pds;
        struct crd_dev *p1 = get(spec, 1);
        struct crd_dev *p2 = get(spec, 2);
        CHECK(p1 != p2);
        for (int i = 0; i < 4; i++) { /* the ports take turns: the entries made above are found again */
            CHECK(get(spec, 1) == p1);
            CHECK(get(spec, 2) == p2);
        }
        CHECK(opens - closes == open0 + 2);
        CHECK(pds == pd0 + 2);
        get(spec, 0); /* both down: refused, and the search keeps nothing open */
        CHECK(opens - closes == open0 + 2);
        CHECK(get(spec, 1) == p1);
    }
    test_inline_negotiation();
    test_ring_geom_and_fallback();
    test_read_midloop_repost_before_credit();
    test_poll_us_override();
    test_iwarp_filter_and_rocev2_gid(scratch);
    if (failures) {
        fprintf(stderr, "FAILED: %d checks\n", failures);
        return 1;
    }
    printf("test_client_rdma_dev: ok\n");
    return 0;
}

#else
int main(void)
{
    printf("test_client_rdma_dev: skipped (built without RDMA)\n");
    return 0;
}
#endif

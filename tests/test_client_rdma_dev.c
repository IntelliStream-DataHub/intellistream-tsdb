/* SPDX-License-Identifier: AGPL-3.0-only */
/* The client's cache of opened RDMA devices (crd_get_dev) on a fake HCA with two ports: ports that go down and come
 * back find the entry opened before and open nothing again. client/tsdb_rdma.c is included for its static verbs table;
 * no device and no libibverbs is needed. Skipped in a build without RDMA. */
#include "tsdb_rdma.c"

#if defined(TSDB_RDMA) && defined(__linux__)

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

static struct ibv_mr *f_reg_mr(struct ibv_pd *pd, void *addr, size_t len, int acc)
{
    (void)pd, (void)addr, (void)len, (void)acc;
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
    (void)qp, (void)wr, (void)bad;
    return 0;
}
static int f_post_send(struct ibv_qp *qp, struct ibv_send_wr *wr, struct ibv_send_wr **bad)
{
    (void)qp, (void)bad;
    for (struct ibv_send_wr *w = wr; w; w = w->next) {
        f_last_send_flags = w->send_flags;
        f_last_send_len = (w->num_sge > 0 && w->sg_list) ? w->sg_list[0].length : 0;
    }
    return 0;
}
static int f_poll_cq(struct ibv_cq *cq, int n, struct ibv_wc *wc)
{
    (void)cq, (void)n, (void)wc;
    return 0;
}
static int f_req_notify(struct ibv_cq *cq, int sol) { (void)cq, (void)sol; return 0; }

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

int main(void)
{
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

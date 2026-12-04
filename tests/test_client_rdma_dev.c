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

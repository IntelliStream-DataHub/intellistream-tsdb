/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's client RDMA path on the fake fabric (tests/plr_fake.h), for tests/test_rdma_server.sh. Included by
 * server/tsdbd.c only in the test binary build/tsdbd-rdmafake (-DTSDB_TEST_RDMAFAKE, which needs TSDB_TEST_HOOKS):
 * tsdbd opens its client pool on the fake verbs, and a peer thread in the same process (the fake fabric is
 * process-local) plays a client over loopback TCP and the fake queue pair. TSDB_RDMAFAKE=MODE:N makes it open N
 * connections one after the other, each of which ends in a way the server must survive:
 *
 *   upgradebytes  RDMA_UPGRADE with 4 more bytes in the same write: the server cannot switch the connection
 *                 to RDMA (bytes it already read would be lost), so it closes it, once
 *   badframe      after RDMA_READY a frame header of 0xffffffff over the queue pair: the connection ends inside
 *                 the RDMA step, which must not touch it afterwards
 *   unread        4000 HELLOs over the queue pair, 0.5 ms apart (the replies go out in pieces, not as one buffer): about
 *                 140 KB of replies, far past what the receive slots take, no reply read for 5 s (tsdbd runs with
 *                 --send-timeout 2). Over TCP a socket buffer takes that: the connection must stay, and all the
 *                 replies must then arrive
 *   unreadbig     40000 HELLOs, no reply read: about 520 KB of replies, more than a socket buffer would have taken,
 *                 so the connection must still be closed by the send window
 *   concurrent    N parallel RDMA client threads exchanging pipelined requests concurrently (stresses worker-direct
 *                 RDMA TX and adaptive busy-poll under ASan and TSan)
 *   tcpbusy       streaming TCP clients saturating the event loop while RDMA clients pause and resume (regression test
 *                 for rdma_arm_dirty() running under sustained TCP traffic without RDMA starvation)
 *
 * The peer prints "rdmafake: peer done MODE ok=K of N" when it is through; the test passes only for K == N and a
 * server that still answers and exits 0 (under ASan, with no report).
 */
#ifndef TSDB_TESTS_TSDBD_RDMAFAKE_H
#define TSDB_TESTS_TSDBD_RDMAFAKE_H

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>

#include "plr_fake.h"

static int rf_port;
static char rf_mode[32];
static int rf_n;

static int rf_w(struct pl_transport *t, const void *p, size_t n)
{
    size_t o = 0;
    for (int k = 0; o < n && k < 50000; k++) {
        struct iovec v = {(char *)p + o, n - o};
        ssize_t w = t->ops->writev(t, &v, 1);
        if (w > 0)
            o += (size_t)w;
        else if (w < 0 && errno != EAGAIN && errno != EINTR)
            return -1;
        else
            usleep(200);
    }
    return o == n ? 0 : -1;
}

static int rf_r(struct pl_transport *t, void *p, size_t n)
{
    size_t o = 0;
    for (int k = 0; o < n && k < 50000; k++) {
        ssize_t r = t->ops->read(t, (char *)p + o, n - o);
        if (r > 0)
            o += (size_t)r;
        else if (r == 0 || (errno != EAGAIN && errno != EINTR))
            return -1;
        else
            usleep(200);
    }
    return o == n ? 0 : -1;
}

static int rf_tcp_read(int fd, void *p, size_t n)
{
    size_t o = 0;
    while (o < n) {
        struct pollfd pf = {fd, POLLIN, 0};
        if (poll(&pf, 1, 10000) <= 0)
            return -1;
        ssize_t r = recv(fd, (char *)p + o, n - o, 0);
        if (r <= 0)
            return -1;
        o += (size_t)r;
    }
    return 0;
}

/* a frame of the server's: length word and what it covers */
static int rf_tcp_frame(int fd, uint8_t *buf, size_t cap, size_t *n)
{
    uint32_t l;
    if (rf_tcp_read(fd, &l, 4) != 0 || l > cap - 4)
        return -1;
    memcpy(buf, &l, 4);
    if (rf_tcp_read(fd, buf + 4, l) != 0)
        return -1;
    *n = 4 + (size_t)l;
    return 0;
}

static void rf_frame(uint8_t *f, uint32_t id, uint8_t op, const void *body, uint32_t blen)
{
    uint32_t l = 5 + blen;
    memcpy(f, &l, 4);
    memcpy(f + 4, &id, 4);
    f[8] = op;
    if (blen)
        memcpy(f + 9, body, blen);
}

/* true: the server closed the TCP connection (EOF) within `ms` */
static int rf_tcp_eof(int fd, int ms)
{
    for (int waited = 0; waited < ms; waited += 50) {
        char b[256];
        struct pollfd pf = {fd, POLLIN, 0};
        if (poll(&pf, 1, 50) > 0) {
            ssize_t r = recv(fd, b, sizeof b, 0);
            if (r == 0 || (r < 0 && errno != EAGAIN && errno != EINTR))
                return 1;
        }
    }
    return 0;
}

/* one connection; returns 1 when it ended the way its mode says */
static int rf_one(struct plr_pool *pool, const char *mode)
{
    char err[256];
    struct plr_conn *q = plr_conn_new(pool, err, sizeof err);
    if (!q) {
        fprintf(stderr, "rdmafake: plr_conn_new: %s\n", err);
        return 0;
    }
    int ok = 0;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)rf_port),
                             .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    uint8_t f[256], in[4096];
    size_t n;
    uint32_t ver = TSDB_PROTOCOL_VERSION;
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        perror("rdmafake: connect");
        goto out;
    }
    rf_frame(f, 1, TSDB_OP_HELLO, &ver, 4);
    if (send(fd, f, 13, 0) != 13 || rf_tcp_frame(fd, in, sizeof in, &n) != 0) {
        fprintf(stderr, "rdmafake: no HELLO reply\n");
        goto out;
    }
    struct plr_ep me, pe;
    plr_conn_ep(q, &me);
    uint8_t body[TSDB_RDMA_EP_LEN];
    plr_ep_encode(&me, body);
    rf_frame(f, 2, TSDB_OP_RDMA_UPGRADE, body, TSDB_RDMA_EP_LEN);
    size_t flen = 9 + TSDB_RDMA_EP_LEN;
    if (!strcmp(mode, "upgradebytes")) {
        memcpy(f + flen, "\x05\0\0\0", 4); /* the start of another frame, in the same write */
        flen += 4;
    }
    if (send(fd, f, flen, 0) != (ssize_t)flen || rf_tcp_frame(fd, in, sizeof in, &n) != 0 ||
        n < 4 + TSDB_RDMA_EP_LEN + TSDB_RDMA_TOKEN_LEN) {
        fprintf(stderr, "rdmafake: no RDMA_UPGRADE reply\n");
        goto out;
    }
    const uint8_t *rep = in + n - (TSDB_RDMA_EP_LEN + TSDB_RDMA_TOKEN_LEN);
    if (plr_ep_decode(&pe, rep, TSDB_RDMA_EP_LEN) != 0 || plr_conn_start(q, &pe, err, sizeof err) != 0) {
        fprintf(stderr, "rdmafake: queue pair: %s\n", err);
        goto out;
    }
    if (!strcmp(mode, "upgradebytes")) {
        ok = rf_tcp_eof(fd, 10000); /* the server closes, once: the process must live to see the next connection */
        goto out;
    }
    struct pl_transport *t = plr_conn_transport(q, NULL);
    uint8_t pr[TSDB_RDMA_PROBE_LEN];
    uint32_t mg = TSDB_RDMA_PROBE_MAGIC, kind = 0;
    memcpy(pr, &mg, 4);
    memcpy(pr + 4, &kind, 4);
    memcpy(pr + 8, rep + TSDB_RDMA_EP_LEN, TSDB_RDMA_TOKEN_LEN);
    if (rf_w(t, pr, sizeof pr) != 0 || rf_r(t, in, sizeof pr) != 0) {
        fprintf(stderr, "rdmafake: no RDMA_READY\n");
        goto out;
    }
    rf_frame(f, 3, TSDB_OP_HELLO, &ver, 4);
    if (rf_w(t, f, 13) != 0 || rf_r(t, in, 13) != 0) {
        fprintf(stderr, "rdmafake: no HELLO over the queue pair\n");
        goto out;
    }
    if (!strcmp(mode, "badframe")) {
        uint32_t l = 0xffffffffu;
        memcpy(f, &l, 4);
        memset(f + 4, 0, 12);
        usleep(20000);
        if (rf_w(t, f, 16) != 0)
            goto out;
        ok = rf_tcp_eof(fd, 10000);
    }
    if (!strcmp(mode, "unread") || !strcmp(mode, "unreadbig")) {
        int big = !strcmp(mode, "unreadbig");
        size_t cnt = big ? 40000 : 4000;
        uint8_t *all = malloc(cnt * 13);
        if (!all)
            goto out;
        for (size_t i = 0; i < cnt; i++)
            rf_frame(all + i * 13, (uint32_t)(10 + i), TSDB_OP_HELLO, &ver, 4);
        int w = 0;
        if (big)
            w = rf_w(t, all, cnt * 13);
        else
            for (size_t i = 0; i < cnt && w == 0; i++) {
                w = rf_w(t, all + i * 13, 13);
                usleep(500); /* one reply per queue pair message: they come one by one, not as one buffer */
            }
        if (w != 0) {
            fprintf(stderr, "rdmafake: %s: the requests did not go out\n", mode);
            free(all);
            goto out;
        }
        if (big) {
            ok = rf_tcp_eof(fd, 30000); /* more than a socket buffer's worth unread: closed, as ever */
            free(all);
            goto out;
        }
        sleep(5); /* past two send timeouts and the ticks that watch them */
        int good = 1;
        for (size_t i = 0; i < cnt && good; i++)
            good = rf_r(t, in, 13) == 0;
        if (!good)
            fprintf(stderr, "rdmafake: unread: a reply was lost: the connection was closed\n");
        ok = good && !rf_tcp_eof(fd, 200);
        free(all);
    }
    if (!strcmp(mode, "concurrent") || !strcmp(mode, "tcpbusy")) {
        int good = 1;
        int pause_between = !strcmp(mode, "tcpbusy");
        for (int round = 0; round < 20 && good; round++) {
            if (pause_between && round > 0)
                usleep(5000); /* let RDMA go quiet so CQ notify MUST be armed while TCP stays busy */
            uint8_t batch[16 * 13];
            for (int j = 0; j < 16; j++)
                rf_frame(batch + j * 13, (uint32_t)(100 + round * 16 + j), TSDB_OP_HELLO, &ver, 4);
            if (rf_w(t, batch, sizeof batch) != 0) {
                good = 0;
                break;
            }
            for (int j = 0; j < 16 && good; j++)
                good = rf_r(t, in, 13) == 0;
        }
        ok = good;
    }
out:
    plr_conn_free(q);
    if (fd >= 0)
        close(fd);
    return ok;
}

struct rf_conc_arg {
    struct plr_pool *pool;
    const char *mode;
    int ok;
};

static void *rf_conc_thread(void *p)
{
    struct rf_conc_arg *a = p;
    a->ok = rf_one(a->pool, a->mode);
    return NULL;
}

struct rf_tcp_flood_arg {
    _Atomic int *stop;
    _Atomic int *batches;
};

static void *rf_tcp_flood_thread(void *p)
{
    struct rf_tcp_flood_arg *a = p;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return NULL;
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)rf_port),
                             .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        close(fd);
        return NULL;
    }
    uint32_t ver = TSDB_PROTOCOL_VERSION;
    uint8_t batch[64 * 13], in[64 * 13];
    for (int j = 0; j < 64; j++)
        rf_frame(batch + j * 13, (uint32_t)(1 + j), TSDB_OP_HELLO, &ver, 4);
    while (!atomic_load_explicit(a->stop, memory_order_acquire)) {
        size_t off = 0;
        while (off < sizeof batch) {
            ssize_t w = send(fd, batch + off, sizeof batch - off, MSG_NOSIGNAL);
            if (w <= 0)
                goto done;
            off += (size_t)w;
        }
        if (rf_tcp_read(fd, in, sizeof in) != 0)
            break;
        atomic_fetch_add_explicit(a->batches, 1, memory_order_relaxed);
    }
done:
    close(fd);
    return NULL;
}

static void *rf_peer(void *arg)
{
    (void)arg;
    char err[256];
    struct plr_pool_cfg pc = PLR_POOL_CFG_DEFAULT;
    pc.pool_bytes = 4u << 20;
    pc.slot = 8192;
    pc.data_slots = 6;
    pc.ctl_slots = 4;
    pc.send_slots = 10;
    struct plr_pool *pool = plr_pool_open(&pfk_ops, &pc, err, sizeof err);
    if (!pool) {
        fprintf(stderr, "rdmafake: pool: %s\n", err);
        return NULL;
    }
    int ok = 0;
    if (!strcmp(rf_mode, "concurrent") || !strcmp(rf_mode, "tcpbusy")) {
        int nt = rf_n > 16 ? 16 : (rf_n < 1 ? 1 : rf_n);
        pthread_t ths[16], tcp_ths[4];
        struct rf_conc_arg args[16];
        _Atomic int tcp_stop = 0;
        _Atomic int tcp_batches = 0;
        struct rf_tcp_flood_arg tcp_arg = {&tcp_stop, &tcp_batches};
        int ntcp = !strcmp(rf_mode, "tcpbusy") ? 4 : 0;
        int tcp_started[4] = {0};
        for (int i = 0; i < ntcp; i++)
            tcp_started[i] = (pthread_create(&tcp_ths[i], NULL, rf_tcp_flood_thread, &tcp_arg) == 0);
        for (int i = 0; i < nt; i++) {
            args[i] = (struct rf_conc_arg){pool, rf_mode, 0};
            if (pthread_create(&ths[i], NULL, rf_conc_thread, &args[i]) != 0)
                args[i].ok = 0;
        }
        for (int i = 0; i < nt; i++) {
            pthread_join(ths[i], NULL);
            ok += args[i].ok;
        }
        atomic_store_explicit(&tcp_stop, 1, memory_order_release);
        for (int i = 0; i < ntcp; i++)
            if (tcp_started[i])
                pthread_join(tcp_ths[i], NULL);
        if (ntcp > 0 && atomic_load_explicit(&tcp_batches, memory_order_relaxed) < ntcp) {
            fprintf(stderr, "rdmafake: tcpbusy: TCP flood made insufficient progress (%d batches)\n",
                    atomic_load_explicit(&tcp_batches, memory_order_relaxed));
            ok = 0;
        }
    } else {
        for (int i = 0; i < rf_n; i++)
            ok += rf_one(pool, rf_mode);
    }
    fprintf(stderr, "rdmafake: peer done %s ok=%d of %d\n", rf_mode, ok, rf_n);
    plr_pool_close(pool);
    return NULL;
}

/* the verbs tsdbd opens its client pool on, and the peer thread, once the port is known */
static const struct plr_ops *rdmafake_start(int port)
{
    pfk_new();
    const char *e = getenv("TSDB_RDMAFAKE");
    if (e && *e) {
        const char *colon = strchr(e, ':');
        snprintf(rf_mode, sizeof rf_mode, "%.*s", colon ? (int)(colon - e) : (int)strlen(e), e);
        rf_n = colon ? atoi(colon + 1) : 1;
        rf_port = port;
        pthread_t th;
        if (pthread_create(&th, NULL, rf_peer, NULL) == 0)
            pthread_detach(th);
    }
    return &pfk_ops;
}

#endif

/* SPDX-License-Identifier: AGPL-3.0-only */
/* The C client's RDMA upgrade when the fabric does not carry it: the server accepts TSDB_OP_RDMA_UPGRADE (the fake
 * below, over TCP, as tsdbd would after a QP is made) and the queue pair never connects (stubs of the tsdbc_rdma_*
 * calls, linked ahead of libtsdbclient.a, so no verbs device is needed). TSDBC_RDMA_AUTO must then end on TCP, on a
 * new socket and with the fabric left alone for a while, and TSDBC_RDMA_ON must fail. Each case runs in a child
 * process of its own: the "RDMA off until" time of the client is per process. */
#define _GNU_SOURCE
#include "tsdb_client.h"
#include "tsdb_protocol.h"
#include "tsdb_rdma.h"
#include "tsdb_wire.h"
#include "watchdog.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef __APPLE__ /* no SOCK_CLOEXEC or MSG_NOSIGNAL: main ignores SIGPIPE */
#define SOCK_CLOEXEC 0
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
#endif

#ifdef TSDB_TEST_HOOKS
extern int64_t tsdbc_test_rdma_retry_ms;
#endif

static int failures;
#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #c);                                      \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

/* ------------------------------------------------------------ the stubs: a queue pair that never connects */

static _Atomic int stub_creates, stub_connects;

tsdbc_rdma *tsdbc_rdma_create(const char *dev_spec, uint8_t ep_out[TSDB_RDMA_EP_LEN], char *err, size_t errlen)
{
    (void)dev_spec;
    (void)err;
    (void)errlen;
    memset(ep_out, 0, TSDB_RDMA_EP_LEN);
    stub_creates++;
    return (tsdbc_rdma *)malloc(1);
}

int tsdbc_rdma_connect(tsdbc_rdma *r, const uint8_t peer_ep[TSDB_RDMA_EP_LEN],
                       const uint8_t token[TSDB_RDMA_TOKEN_LEN], int tcp_fd, int poll_us, int timeout_ms, char *err,
                       size_t errlen)
{
    (void)r, (void)peer_ep, (void)token, (void)tcp_fd, (void)poll_us, (void)timeout_ms;
    stub_connects++;
    snprintf(err, errlen, "stub: the probe did not arrive");
    return -1;
}

ssize_t tsdbc_rdma_writev(tsdbc_rdma *r, const struct iovec *iov, int n, int tcp_fd, int timeout_ms)
{
    (void)r, (void)iov, (void)n, (void)tcp_fd, (void)timeout_ms;
    errno = EIO;
    return -1;
}

ssize_t tsdbc_rdma_read(tsdbc_rdma *r, void *dst, size_t n, int tcp_fd, int timeout_ms)
{
    (void)r, (void)dst, (void)n, (void)tcp_fd, (void)timeout_ms;
    errno = EIO;
    return -1;
}

void tsdbc_rdma_close(tsdbc_rdma *r) { free(r); }

/* ------------------------------------------------------------ a fake server */

struct srv {
    int lfd, port;
    bool rdma_flag;     /* HELLO says the server accepts the upgrade */
    int moved_port;     /* nonzero: SERIES is answered MOVED to 127.0.0.1:moved_port */
    _Atomic int hellos, upgrades, series;
};

static bool read_all(int fd, void *p, size_t n)
{
    uint8_t *o = p;
    while (n) {
        ssize_t r = read(fd, o, n);
        if (r <= 0)
            return false;
        o += r;
        n -= (size_t)r;
    }
    return true;
}

static void reply(int fd, uint32_t id, int32_t status, const void *body, size_t n)
{
    uint8_t h[13];
    uint32_t len = (uint32_t)(9 + n);
    memcpy(h, &len, 4);
    memcpy(h + 4, &id, 4);
    h[8] = TSDB_OP_REPLY;
    memcpy(h + 9, &status, 4);
    if (send(fd, h, sizeof h, MSG_NOSIGNAL) != (ssize_t)sizeof h)
        return;
    if (n && send(fd, body, n, MSG_NOSIGNAL) != (ssize_t)n)
        return;
}

struct conn {
    struct srv *s;
    int fd;
};

static void *conn_main(void *arg)
{
    struct conn *k = arg;
    struct srv *s = k->s;
    for (;;) {
        uint8_t h[TSDB_FRAME_HEADER], body[512];
        if (!read_all(k->fd, h, sizeof h))
            break;
        uint32_t len, id;
        memcpy(&len, h, 4);
        memcpy(&id, h + 4, 4);
        size_t n = len - 5;
        if (n > sizeof body || !read_all(k->fd, body, n))
            break;
        if (h[8] == TSDB_OP_HELLO) {
            uint8_t b[8] = {0};
            uint32_t v = TSDB_PROTOCOL_VERSION;
            uint16_t fl = s->rdma_flag ? TSDB_HELLO_RDMA : 0;
            memcpy(b, &v, 4);
            memcpy(b + 4, &fl, 2);
            s->hellos++;
            reply(k->fd, id, 0, b, sizeof b);
        } else if (h[8] == TSDB_OP_RDMA_UPGRADE) {
            uint8_t b[TSDB_RDMA_EP_LEN + TSDB_RDMA_TOKEN_LEN] = {0};
            s->upgrades++;
            reply(k->fd, id, 0, b, sizeof b); /* the client's QP never comes up: it closes this socket */
        } else if (h[8] == TSDB_OP_SERIES) {
            s->series++;
            if (s->moved_port) {
                char addr[32];
                snprintf(addr, sizeof addr, "127.0.0.1:%d", s->moved_port);
                tsdb_moved m = {.vol = 0, .addr = addr, .addr_len = (uint16_t)strlen(addr)};
                uint8_t b[128];
                size_t bl = tsdb_wire_put_moved(b, sizeof b, &m, 1);
                reply(k->fd, id, TSDB_ERR_MOVED, b, bl);
            } else {
                uint64_t sid = TSDB_SID(0, 7);
                reply(k->fd, id, 0, &sid, 8);
            }
        }
    }
    close(k->fd);
    free(k);
    return NULL;
}

static void *accept_main(void *arg)
{
    struct srv *s = arg;
    for (;;) {
        int fd = accept(s->lfd, NULL, NULL);
        if (fd < 0)
            return NULL;
        struct conn *k = malloc(sizeof *k);
        pthread_t th;
        k->s = s;
        k->fd = fd;
        pthread_create(&th, NULL, conn_main, k);
        pthread_detach(th);
    }
}

static void srv_start(struct srv *s, bool rdma_flag, int moved_port)
{
    memset(s, 0, sizeof *s);
    s->rdma_flag = rdma_flag;
    s->moved_port = moved_port;
    s->lfd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    socklen_t al = sizeof a;
    if (s->lfd < 0 || bind(s->lfd, (struct sockaddr *)&a, sizeof a) != 0 || listen(s->lfd, 8) != 0 ||
        getsockname(s->lfd, (struct sockaddr *)&a, &al) != 0) {
        perror("fake server");
        exit(2);
    }
    s->port = ntohs(a.sin_port);
    pthread_t th;
    pthread_create(&th, NULL, accept_main, s);
    pthread_detach(th);
}

/* ------------------------------------------------------------ the cases */

static int connect_mode(struct srv *s, int mode, tsdbc **c)
{
    tsdbc_options o = {.rdma = mode, .connect_ms = 5000};
    return tsdbc_connect_opts("127.0.0.1", s->port, &o, c);
}

/* ON: the failed fabric is the caller's error. */
static void case_on(void)
{
    struct srv s;
    srv_start(&s, true, 0);
    tsdbc *c = NULL;
    int rc = connect_mode(&s, TSDBC_RDMA_ON, &c);
    CHECK(rc != 0);
    CHECK(c == NULL);
    CHECK(s.upgrades == 1);
    CHECK(stub_connects == 1);
}

/* AUTO: TCP on a new socket; the next AUTO connection does not try the fabric again. */
static void case_auto(void)
{
    struct srv s;
    srv_start(&s, true, 0);
    tsdbc *c = NULL;
    int rc = connect_mode(&s, TSDBC_RDMA_AUTO, &c);
    CHECK(rc == 0);
    CHECK(c != NULL);
    if (c) {
        CHECK(!tsdbc_is_rdma(c));
        tsdb_sid id = 0;
        CHECK(tsdbc_series(c, "x", 0, &id) == 0);
        CHECK(id == TSDB_SID(0, 7));
        tsdbc_close(c);
    }
    CHECK(s.upgrades == 1);
    CHECK(stub_connects == 1);
    CHECK(s.hellos == 2); /* the spent socket, then the plain one */
    tsdbc *c2 = NULL;
    rc = connect_mode(&s, TSDBC_RDMA_AUTO, &c2);
    CHECK(rc == 0);
    CHECK(c2 && !tsdbc_is_rdma(c2));
    CHECK(s.upgrades == 1); /* no second probe: the fabric failed minutes ago */
    CHECK(stub_connects == 1);
    tsdbc_close(c2);
}

/* AUTO, a node it is sent to by MOVED: the same fallback inside the reconnect. */
static void case_moved(void)
{
    struct srv b, a;
    srv_start(&b, true, 0);
    srv_start(&a, false, b.port);
    tsdbc *c = NULL;
    int rc = connect_mode(&a, TSDBC_RDMA_AUTO, &c);
    CHECK(rc == 0);
    CHECK(c != NULL);
    if (c) {
        tsdb_sid id = 0;
        CHECK(tsdbc_series(c, "x", 0, &id) == 0);
        CHECK(id == TSDB_SID(0, 7));
        CHECK(!tsdbc_is_rdma(c));
        tsdbc_close(c);
    }
    CHECK(a.series == 1);
    CHECK(b.upgrades == 1);
    CHECK(b.series == 1);
    CHECK(b.hellos == 2);
}

#ifdef TSDB_TEST_HOOKS
/* AUTO, fell back at the connect, and once the pause is over a MOVED reconnect tries RDMA again: the connection that fell
 * back is a plain socket, but still an AUTO connection. */
static void case_retry_later(void)
{
    struct srv c, b;
    srv_start(&c, true, 0);
    srv_start(&b, true, c.port); /* SERIES: MOVED to c */
    tsdbc_test_rdma_retry_ms = 300;
    tsdbc *k = NULL;
    int rc = connect_mode(&b, TSDBC_RDMA_AUTO, &k);
    CHECK(rc == 0);
    CHECK(k && !tsdbc_is_rdma(k));
    CHECK(b.upgrades == 1);
    usleep(500000); /* past the pause */
    if (k) {
        tsdb_sid id = 0;
        CHECK(tsdbc_series(k, "x", 0, &id) == 0);
        CHECK(id == TSDB_SID(0, 7));
        tsdbc_close(k);
    }
    CHECK(c.upgrades == 1); /* the reconnect asked for the upgrade again (an OFF connection would not have) */
}
#endif

static int run_child(const char *name, void (*fn)(void))
{
    fflush(NULL);
    pid_t p = fork();
    if (p < 0) {
        perror("fork");
        return 1;
    }
    if (p == 0) {
        th_watchdog(name, 60);
        fn();
        fflush(NULL);
        _exit(failures ? 1 : 0);
    }
    int st = 0;
    waitpid(p, &st, 0);
    bool ok = WIFEXITED(st) && WEXITSTATUS(st) == 0;
    printf("%s: %s\n", name, ok ? "ok" : "FAILED");
    return ok ? 0 : 1;
}

int main(void)
{
    signal(SIGPIPE, SIG_IGN);
    int bad = 0;
    bad += run_child("rdma on: a fabric that fails is an error", case_on);
    bad += run_child("rdma auto: falls back to TCP", case_auto);
    bad += run_child("rdma auto: falls back after MOVED", case_moved);
#ifdef TSDB_TEST_HOOKS
    bad += run_child("rdma auto: tries again after the pause", case_retry_later);
#endif
    if (bad) {
        fprintf(stderr, "test_client_rdma_fallback: %d case(s) failed\n", bad);
        return 1;
    }
    printf("test_client_rdma_fallback: ok\n");
    return 0;
}

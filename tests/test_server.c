/* SPDX-License-Identifier: AGPL-3.0-only */
/* Integration test: starts build/tsdbd and talks to it through the client library. */
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_client.h"
#include "tsdb_pack.h"
#include "tsdb_protocol.h"
#include "tsdb_wire.h"
#include "metrics.h"
#include "stbuf.h"
#include "samekeys.h"
#include "lttb_ref.h"
#include "harness.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <zstd.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <sys/time.h>
#include <unistd.h>

#include "portable.h"

static int failures;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)
#define OK(expr)                                                                                     \
    do {                                                                                             \
        int rc_ = (expr);                                                                            \
        if (rc_ != 0) {                                                                              \
            fprintf(stderr, "%s:%d: %s -> %s\n", __FILE__, __LINE__, #expr, tsdbc_strerror(rc_)); \
            exit(1);                                                                                 \
        }                                                                                            \
    } while (0)

static int port; /* where the server started last listens: tsdbd chose it, see start_server_with */
static const int64_t T0 = 1699999980000; /* on a minute boundary: buckets below are whole */

/* When set, the next server runs under the crashfs shim in eio mode: SIGUSR2
 * makes its next write or sync of a WAL segment fail, and the shim writes the
 * failed file's path to this file. */
static const char *eio_mark;

/* extra: more arguments, NULL-terminated, or NULL */
static pid_t start_server_with(const char *dir, const char *const *extra)
{
    char pf[PATH_MAX + 64], shim[PATH_MAX], near[PATH_MAX];
    th_portfile(pf, sizeof pf, dir);
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd"; /* e.g. a sanitizer build */
    /* the shim of the same build, next to the server */
    snprintf(near, sizeof near, "%.*slibcrashfs.so", (int)(strrchr(bin, '/') ? strrchr(bin, '/') - bin + 1 : 0), bin);
    if (eio_mark && !realpath(near, shim)) {
        /* the tarball keeps it among the tests, beside this program */
        char self[PATH_MAX], beside[PATH_MAX + 32];
        ssize_t n = tp_self_exe(self, sizeof self);
        self[n > 0 ? n : 0] = '\0';
        snprintf(beside, sizeof beside, "%.*slibcrashfs.so", (int)(strrchr(self, '/') ? strrchr(self, '/') - self + 1 : 0),
                 self);
        if (!realpath(beside, shim)) {
            fprintf(stderr, "%s is missing, and so is %s\n", near, beside);
            exit(1);
        }
    }
    char follow[64];
    th_follow_me(follow, sizeof follow);
    pid_t pid = fork();
    if (pid == 0) {
        if (eio_mark) {
            char asan[512]; /* an ASan build of the shim, preloaded, comes before the ASan runtime */
            snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
            setenv("LD_PRELOAD", shim, 1);
            setenv("CRASHFS_ROOT", dir, 1);
            setenv("CRASHFS_MODE", "eio", 1);
            setenv("CRASHFS_EIO_ONLY", "wal_", 1);
            setenv("CRASHFS_MARK", eio_mark, 1);
        }
        const char *argv[32] = {"tsdbd", "--dir", dir, "--port", "0", "--port-file", pf, "--workers", "4", "--no-auth",
                                "--no-fsync"};
        int n = eio_mark ? 10 : 11; /* under the shim, syncs are what make data survive its rollback at exit */
        argv[n++] = follow; /* a killed test leaves no server behind */
        if (getenv("TSDBD_IO")) { /* the event loop backend: make test runs uring and epoll */
            argv[n++] = "--io";
            argv[n++] = getenv("TSDBD_IO");
        }
        for (int i = 0; extra && extra[i] && n < 31; i++)
            argv[n++] = extra[i];
        argv[n] = NULL;
        execv(bin, (char *const *)argv);
        _exit(127);
    }
    int p = th_await(pf, pid, 30000); /* the port and pid of the server started here, nobody else's */
    unlink(pf);
    if (p <= 0) {
        fputs(th_why, stderr);
        if (p != TH_EXITED && pid > 0) {
            kill(pid, SIGKILL);
            waitpid(pid, NULL, 0);
        }
        exit(1);
    }
    port = p;
    return pid;
}

static pid_t start_server(const char *dir) { return start_server_with(dir, NULL); }

/* kill() with pid 0 or -1 signals the process group, or every process of the user. */
static void signal_pid(pid_t pid, int sig)
{
    if (pid > 0)
        kill(pid, sig);
}

static void stop_server(pid_t pid)
{
    int hung;
    int status = th_stop(pid, 30000, &hung);
    CHECK(!hung); /* a server that ignores SIGTERM for 30 s is a failure, not something to wait for */
    CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

/* Raw protocol access, for what the client library never sends. */
static int raw_connect(void)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        perror("connect");
        exit(1);
    }
    return fd;
}

static void raw_send(int fd, uint32_t id, uint8_t op, const void *payload, uint32_t len)
{
    uint8_t h[9];
    uint32_t flen = len + 5;
    memcpy(h, &flen, 4);
    memcpy(h + 4, &id, 4);
    h[8] = op;
    CHECK(write(fd, h, 9) == 9);
    CHECK(len == 0 || write(fd, payload, len) == (ssize_t)len);
}

/* Frames meant to arrive together: with the socket corked the writes leave as one segment when it is uncorked, so
 * a server that acts on the first frame before it has read the next cannot be helped by Nagle's delay (without
 * TCP_CORK, as on macOS, the frames may still go out one by one: the check then proves less, never more). */
static void raw_cork(int fd, int on)
{
#ifdef TCP_CORK
    setsockopt(fd, IPPROTO_TCP, TCP_CORK, &on, sizeof on);
#else
    (void)fd, (void)on;
#endif
}

static bool read_full(int fd, void *p, size_t n)
{
    for (size_t got = 0; got < n;) {
        ssize_t r = read(fd, (uint8_t *)p + got, n - got);
        if (r <= 0)
            return false;
        got += (size_t)r;
    }
    return true;
}

/* Reads one reply frame; returns its status, or INT32_MIN at the end of the stream.
 * The body after the status goes to rest[cap], its length to *nrest. */
static int32_t raw_reply(int fd, uint32_t *id, uint8_t *rest, size_t cap, size_t *nrest)
{
    uint8_t h[13];
    if (!read_full(fd, h, 13))
        return INT32_MIN;
    uint32_t flen;
    int32_t status;
    memcpy(&flen, h, 4);
    memcpy(id, h + 4, 4);
    memcpy(&status, h + 9, 4);
    size_t n = flen - 9;
    CHECK(h[8] == TSDB_OP_REPLY && n <= cap);
    if (n > cap || !read_full(fd, rest, n))
        return INT32_MIN;
    *nrest = n;
    return status;
}

static void raw_insert(int fd, uint32_t id, tsdb_sid series, int64_t ts, float v)
{
    uint8_t b[28] = {0};
    uint32_t one = 1;
    memcpy(b, &one, 4);
    memcpy(b + 8, &series, 8);
    memcpy(b + 16, &ts, 8);
    memcpy(b + 24, &v, 4);
    raw_send(fd, id, TSDB_OP_INSERT, b, sizeof b);
}

static uint64_t count_of(tsdbc *c, tsdb_sid series)
{
    tsdb_bucket *b;
    size_t nb;
    uint64_t n = 0;
    if (tsdbc_query_agg(c, series, INT64_MIN, INT64_MAX, 0, &b, &nb) == 0) {
        n = nb ? b[0].count : 0;
        free(b);
    }
    return n;
}

/* Regression: requests a client sent before closing were dropped once the
 * server saw the close, so pipelined inserts without a wait got lost. */
static void test_close(tsdbc *c)
{
    tsdb_sid d, e;
    OK(tsdbc_series(c, "close.async", 1, &d));
    OK(tsdbc_series(c, "close.halfclose", 1, &e));
    tsdbc *c2;
    OK(tsdbc_connect("127.0.0.1", port, &c2));
    enum { NA = 500 };
    for (int i = 0; i < NA; i++) {
        int64_t t = T0 + i;
        float x = (float)i;
        OK(tsdbc_insert_series_async(c2, d, &t, &x, 1));
    }
    tsdbc_close(c2); /* without tsdbc_wait: close collects the acknowledgements */
    CHECK(count_of(c, d) == NA);

    /* a client that half-closes after sending still gets every request
     * applied and every reply, then the end of the stream */
    int rfd = raw_connect();
    for (int i = 0; i < 50; i++)
        raw_insert(rfd, (uint32_t)i, e, T0 + i, 2.0f);
    shutdown(rfd, SHUT_WR);
    int replies = 0;
    uint32_t rid;
    uint8_t rest[64];
    size_t nrest;
    for (int32_t st; (st = raw_reply(rfd, &rid, rest, sizeof rest, &nrest)) != INT32_MIN;) {
        CHECK(st == 0 && rid == (uint32_t)replies);
        replies++;
    }
    CHECK(replies == 50);
    close(rfd);
    CHECK(count_of(c, e) == 50);
}

/* Regressions in request and reply framing. */
/* HELLO answers the version both sides speak: a newer client hears the server's. One below
 * TSDB_PROTOCOL_MIN (protocol 11 widened every series id) is refused, and its connection closed. */
static void test_hello(void)
{
    int fd = raw_connect();
    const uint32_t asks[] = {TSDB_PROTOCOL_VERSION, TSDB_PROTOCOL_VERSION + 7};
    for (uint32_t i = 0; i < 3; i++) {
        raw_send(fd, 70 + i, TSDB_OP_HELLO, i < 2 ? &asks[i] : NULL, i < 2 ? 4 : 0); /* the last: no version */
        uint32_t rid, v = 0;
        uint8_t rest[64];
        size_t nrest = 0;
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 70 + i);
        memcpy(&v, rest, 4);
        CHECK(v == TSDB_PROTOCOL_VERSION);
        /* version 12: u16 flags (no login: --no-auth), u16 n, n x (u8 len, mechanism) */
        const size_t ml = strlen(TSDB_SCRAM_SHA256);
        uint16_t flags = 1, nm = 0;
        memcpy(&flags, rest + 4, 2);
        memcpy(&nm, rest + 6, 2);
        CHECK(nrest == 9 + ml && flags == 0 && nm == 1 && rest[8] == ml && memcmp(rest + 9, TSDB_SCRAM_SHA256, ml) == 0);
    }
    close(fd);
    const uint32_t old[] = {TSDB_PROTOCOL_MIN - 1, 1, 0};
    for (int k = 0; k < 3; k++) {
        fd = raw_connect();
        /* a request behind the refused HELLO, in the same segment: never answered */
        raw_cork(fd, 1);
        raw_send(fd, 80, TSDB_OP_HELLO, &old[k], 4);
        raw_send(fd, 81, TSDB_OP_STATS, NULL, 0);
        raw_cork(fd, 0);
        uint32_t rid;
        uint8_t rest[16];
        size_t nrest = 0;
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID && rid == 80 && nrest == 0);
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == INT32_MIN); /* closed: end of stream */
        close(fd);
    }
}

/* One request on its own connection: the status and the first reply frame's body (up to cap bytes). */
static int32_t raw_once(uint8_t op, const void *p, uint32_t len, uint8_t *body, size_t cap, size_t *n)
{
    int fd = raw_connect();
    raw_send(fd, 5, op, p, len);
    uint32_t rid = 0;
    *n = 0;
    int32_t st = raw_reply(fd, &rid, body, cap, n);
    CHECK(rid == 5);
    close(fd);
    return st;
}

typedef struct wire_ans {
    int32_t st;
    size_t n;
    uint8_t body[256];
} wire_ans;

static bool ans_same(const wire_ans *a, const wire_ans *b)
{
    return a->st == b->st && a->n == b->n && memcmp(a->body, b->body, a->n < 256 ? a->n : 256) == 0;
}

/* The payload of an id-taking op for series x (code: of STATE_NAME). Returns its length. */
static uint32_t id_payload(uint8_t op, uint64_t x, uint32_t code, uint8_t *p)
{
    int64_t lo = INT64_MIN, hi = INT64_MAX, t0 = T0;
    uint64_t th = 10;
    memset(p, 0, 64);
    memcpy(p, &x, 8);
    switch (op) {
    case TSDB_OP_SERIES_NAME:
    case TSDB_OP_SERIES_TYPE:
    case TSDB_OP_GET_RETENTION: return 8;
    case TSDB_OP_STATE_NAME: memcpy(p + 8, &code, 4); return 12;
    case TSDB_OP_STATE: p[9] = 2, p[11] = 'o', p[12] = 'n'; return 13; /* lookup "on" */
    case TSDB_OP_QUERY_RAW:
    case TSDB_OP_QUERY_VALUES:
        memcpy(p + 8, &lo, 8), memcpy(p + 16, &hi, 8);
        return 24;
    case TSDB_OP_QUERY_LTTB:
        memcpy(p + 8, &lo, 8), memcpy(p + 16, &hi, 8), memcpy(p + 24, &th, 8);
        return 32;
    case TSDB_OP_QUERY_BUCKETS:
        memcpy(p + 8, &lo, 8), memcpy(p + 16, &hi, 8);
        return 48;
    case TSDB_OP_QUERY_BOUNDS: {
        uint32_t one = 1;
        memcpy(p + 8, &lo, 8), memcpy(p + 16, &hi, 8), memcpy(p + 33, &one, 4), memcpy(p + 37, &t0, 8);
        return 45;
    }
    case TSDB_OP_QUERY_TWA: memcpy(p + 8, &lo, 8), memcpy(p + 16, &hi, 8); return TSDB_TWA_HEADER;
    }
    return 0;
}

/* Protocol 11: series ids are u64 on the wire, (volume + 1) << 32 | local. An id that differs from an existing
 * one only above bit 31 is another series (another volume, unknown here) or malformed (volume field 0, bits from
 * 48 up), never the existing one cut to 32 bits; queries refuse a malformed one (INVALID) and answer no rows for an
 * unknown one; UINT64_MAX (TSDB_MANY_SERIES) names no series. Ops 6 and 11 (QUERY_AGG, QUERY_GROUP) were removed:
 * unknown ops. Many-series inserts carry their u64 ids after zero bytes to a multiple of 8. */
static void test_wide_ids(tsdbc *c)
{
    tsdb_sid k, kst;
    OK(tsdbc_series_create(c, "wide.f32", TSDB_FLOAT32, NULL, &k));
    OK(tsdbc_series_create(c, "wide.state", TSDB_STATE, NULL, &kst));
    CHECK(k >> 32 == 1 && kst >> 32 == 1); /* the database directory is volume 0 */
    int64_t ts[3] = {T0, T0 + 1, T0 + 2};
    float v[3] = {1, 2, 3};
    OK(tsdbc_insert_series(c, k, ts, v, 3));
    uint32_t code;
    OK(tsdbc_state(c, kst, "on", &code));
    const uint64_t unknown = TSDB_SID(0, 0xffffff00u); /* well formed, never handed out here */

    /* reads: the alias and UINT64_MAX are answered as the unknown id is, not as the series */
    static const uint8_t reads[] = {TSDB_OP_SERIES_NAME, TSDB_OP_SERIES_TYPE, TSDB_OP_GET_RETENTION,
                                    TSDB_OP_STATE_NAME,  TSDB_OP_STATE,       TSDB_OP_QUERY_RAW,
                                    TSDB_OP_QUERY_VALUES, TSDB_OP_QUERY_LTTB, TSDB_OP_QUERY_BUCKETS,
                                    TSDB_OP_QUERY_BOUNDS, TSDB_OP_QUERY_TWA};
    for (size_t i = 0; i < sizeof reads; i++) {
        uint8_t op = reads[i], p[64];
        bool st_op = op == TSDB_OP_STATE || op == TSDB_OP_STATE_NAME;
        uint64_t base = st_op ? kst : k;
        uint64_t xs[] = {base, base + (1ull << 32), (uint32_t)base, base | 1ull << 48, base | 1ull << 63, UINT64_MAX};
        wire_ans known, none, a;
        uint32_t len = id_payload(op, unknown, code, p);
        none.st = raw_once(op, p, len, none.body, sizeof none.body, &none.n);
        for (int x = 0; x < 6; x++) {
            id_payload(op, xs[x], code, p);
            wire_ans *w = x ? &a : &known;
            w->st = raw_once(op, p, len, w->body, sizeof w->body, &w->n);
            /* a query of an id no volume can have by its bits (x >= 2: a truncated one) is refused, so it does not
             * look like an empty range; the well formed alias answers no rows */
            bool query = op == TSDB_OP_QUERY_RAW || op == TSDB_OP_QUERY_VALUES || op == TSDB_OP_QUERY_LTTB ||
                         op == TSDB_OP_QUERY_BUCKETS || op == TSDB_OP_QUERY_BOUNDS || op == TSDB_OP_QUERY_TWA;
            if (x == 0)
                CHECK(known.st == 0 && !ans_same(&known, &none));
            else if (query && x >= 2 && a.st != TSDB_ERR_INVALID)
                fprintf(stderr, "  op %u, malformed id %#llx: status %d, want INVALID\n", op,
                        (unsigned long long)xs[x], a.st);
            else if (!(query && x >= 2) && !ans_same(&a, &none))
                fprintf(stderr, "  op %u, id %#llx: status %d, %zu bytes; unknown id: %d, %zu bytes\n", op,
                        (unsigned long long)xs[x], a.st, a.n, none.st, none.n);
            CHECK(x == 0 || (query && x >= 2 ? a.st == TSDB_ERR_INVALID : ans_same(&a, &none)));
        }
    }

    /* writes: refused like the unknown id (UINT64_MAX in a single-series INSERT means a series per row, and the
     * frame is then the wrong length), and the series keeps its rows */
    static const uint8_t writes[] = {TSDB_OP_INSERT,       TSDB_OP_INSERT_VALUES, TSDB_OP_DELETE_RANGE,
                                     TSDB_OP_REPLACE_RANGE, TSDB_OP_SET_RETENTION};
    for (size_t i = 0; i < sizeof writes; i++) {
        uint8_t op = writes[i];
        uint64_t xs[] = {unknown, k + (1ull << 32), (uint32_t)k, k | 1ull << 48, k | 1ull << 63, UINT64_MAX};
        int32_t want = 0;
        for (int x = 0; x < 6; x++) {
            uint8_t p[64] = {0}, body[64];
            uint32_t one = 1, len = 0;
            int64_t t = T0 + 10, lo = INT64_MIN, hi = INT64_MAX, lim = 1;
            float fv = 9;
            switch (op) {
            case TSDB_OP_INSERT:
                memcpy(p, &one, 4), memcpy(p + 8, &xs[x], 8), memcpy(p + 16, &t, 8), memcpy(p + 24, &fv, 4);
                len = 28;
                break;
            case TSDB_OP_INSERT_VALUES:
                memcpy(p, &one, 4), memcpy(p + 8, &xs[x], 8), memcpy(p + 16, &t, 8), memcpy(p + 24, &fv, 4);
                len = 28;
                break;
            case TSDB_OP_DELETE_RANGE:
                memcpy(p, &xs[x], 8), memcpy(p + 8, &lo, 8), memcpy(p + 16, &hi, 8);
                len = 24;
                break;
            case TSDB_OP_REPLACE_RANGE: /* no rows: would empty the series */
                memcpy(p + 8, &xs[x], 8), memcpy(p + 16, &lo, 8), memcpy(p + 24, &hi, 8);
                len = TSDB_REPLACE_HEADER;
                break;
            case TSDB_OP_SET_RETENTION: /* 1 ms: would expire every row */
                memcpy(p, &xs[x], 8), memcpy(p + 8, &lim, 8);
                len = 16;
                break;
            }
            size_t n;
            int32_t st = raw_once(op, p, len, body, sizeof body, &n);
            if (x == 0)
                want = st;
            CHECK(st != 0 && (x == 5 || st == want));
        }
        CHECK(count_of(c, k) == 3);
    }

    /* the removed ops are unknown; the connection carries on */
    int fd = raw_connect();
    uint8_t q[36] = {0};
    memcpy(q, &k, 8);
    for (int i = 0; i < 2; i++) {
        uint32_t rid;
        uint8_t rest[64];
        size_t nrest;
        raw_send(fd, 20 + (uint32_t)i, i ? 11 : 6, q, i ? 36 : 28);
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID && rid == 20u + (uint32_t)i);
    }
    close(fd);
    CHECK(count_of(c, k) == 3);

    /* many-series INSERT and INSERT_VALUES (with a validity bitmap): zero bytes to a multiple of 8, then the ids */
    for (int vals = 0; vals < 2; vals++)
        for (int bad = 0; bad < 4; bad++) { /* 1: a pad byte set; 2: an alias of k; 3: UINT64_MAX among them */
            uint8_t p[128] = {0}, body[64];
            uint32_t three = 3;
            uint64_t many = TSDB_MANY_SERIES;
            int64_t t3[3] = {T0 + 100 + vals * 10, T0 + 101 + vals * 10, T0 + 102 + vals * 10};
            float f3[3] = {4, 5, 6};
            uint64_t ids[3] = {k, k, bad == 2 ? k + (1ull << 32) : bad == 3 ? UINT64_MAX : k};
            memcpy(p, &three, 4);
            memcpy(p + 8, &many, 8);
            memcpy(p + 16, t3, 24);
            memcpy(p + 40, f3, 12); /* 52 bytes */
            size_t end = 52;
            if (vals) {
                p[5] = TSDB_VALID; /* type 0: float32 */
                p[52] = 0x7;
                end = 53;
            }
            if (bad == 1)
                p[end] = 1;
            memcpy(p + 56, ids, 24);
            uint64_t before = count_of(c, k);
            size_t n;
            int32_t st = raw_once(vals ? TSDB_OP_INSERT_VALUES : TSDB_OP_INSERT, p, 80, body, sizeof body, &n);
            CHECK(bad ? st == TSDB_ERR_INVALID : st == 0);
            CHECK(count_of(c, k) == before + (bad ? 0 : 3));
        }
}

/* A server older than the client: it answers HELLO with fake_version and refuses everything else, counting it.
 * The client must refuse it at connect (below TSDB_PROTOCOL_MIN) without sending anything else. */
static uint32_t fake_version;
static int fake_others; /* read after the join */

static void *fake_server(void *arg)
{
    int fd = accept(*(int *)arg, NULL, NULL);
    uint8_t h[9], body[256];
    while (fd >= 0 && read_full(fd, h, 9)) {
        uint32_t flen, id;
        memcpy(&flen, h, 4);
        memcpy(&id, h + 4, 4);
        if (flen < 5 || flen - 5 > sizeof body || !read_full(fd, body, flen - 5))
            break;
        int32_t st = h[8] == TSDB_OP_HELLO ? 0 : TSDB_ERR_INVALID;
        fake_others += h[8] != TSDB_OP_HELLO;
        uint8_t r[21] = {0};
        uint32_t rlen = st ? 9 : fake_version >= 12 ? 17 : 13; /* from 12: u16 flags, u16 mechanisms follow */
        memcpy(r, &rlen, 4);
        memcpy(r + 4, &id, 4);
        r[8] = TSDB_OP_REPLY;
        memcpy(r + 9, &st, 4);
        memcpy(r + 13, &fake_version, 4);
        if (write(fd, r, 4 + rlen) != (ssize_t)(4 + rlen))
            break;
    }
    if (fd >= 0)
        close(fd);
    return NULL;
}

/* TOPOLOGY and STATUS of a server without a cluster stay what 13 specified (S2-1 added the cluster form beside them):
 * node 1 with an empty address, every volume OWNER of node 1 at epoch 0, and gen the hash of exactly these bytes, which
 * the reply is encoded again from here to check. */
static void test_topology_single(tsdbc *c)
{
    tsdbc_topo *t = NULL;
    OK(tsdbc_topology(c, &t));
    CHECK(t && t->nnodes == 1 && t->nodes[0].node_id == 1 && t->nodes[0].alive == 1 && t->nodes[0].addr[0] == 0);
    CHECK(t && t->nvols >= 1);
    uint8_t buf[1 << 16];
    size_t at = tsdb_wire_put_topo_head(buf, sizeof buf, 0, 1);
    tsdb_topo_node node = {1, 1, "", 0};
    at += tsdb_wire_put_topo_node(buf + at, sizeof buf - at, &node);
    at += tsdb_wire_put_u32(buf + at, sizeof buf - at, t ? (uint32_t)t->nvols : 0);
    for (size_t i = 0; t && i < t->nvols; i++) {
        const tsdbc_vol *v = &t->vols[i];
        CHECK(v->vol == i && v->role == TSDB_ROLE_OWNER && v->owner == 1 && v->epoch == 0 && v->server == 0xffff &&
              v->addr[0] == 0);
        tsdb_topo_vol tv = {.vol = v->vol, .role = v->role, .health = v->health, .epoch = v->epoch, .reason = v->reason,
                            .domain = v->domain, .since_ms = v->since_ms, .owner = v->owner, .server = v->server,
                            .addr = "", .path = v->path ? v->path : "",
                            .path_len = (uint16_t)(v->path ? strlen(v->path) : 0),
                            .young_margin = v->young_margin, .settled_margin = v->settled_margin,
                            .settled_tier = v->settled_tier, .margin_flags = v->margin_flags};
        at += tsdb_wire_put_topo_vol_v(buf + at, sizeof buf - at, &tv, tsdbc_server_version(c));
    }
    CHECK(at <= sizeof buf);
    uint64_t h = 1469598103934665603ull;
    for (size_t i = 8; i < at && i < sizeof buf; i++)
        h = (h ^ buf[i]) * 1099511628211ull;
    CHECK(t && t->gen == h); /* nothing folded in: no applied index without a cluster */
    tsdbc_topology_free(t);
    char *text = NULL;
    OK(tsdbc_status(c, &text));
    CHECK(text && strncmp(text, "node.id=1\nnode.role=owner\n", 26) == 0 && !strstr(text, "peer."));
    free(text);
}

static void test_old_server(uint32_t version)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    socklen_t sl = sizeof sa;
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0 && listen(lfd, 1) == 0 &&
          getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    fake_version = version;
    fake_others = 0;
    pthread_t th;
    CHECK(pthread_create(&th, NULL, fake_server, &lfd) == 0);
    tsdbc *c = (tsdbc *)&lfd;
    fprintf(stderr, "(a refusal message follows)\n");
    CHECK(tsdbc_connect("127.0.0.1", ntohs(sa.sin_port), &c) == TSDB_ERR_INVALID && c == NULL);
    pthread_join(th, NULL);
    close(lfd);
    CHECK(fake_others == 0); /* only HELLO went out */
}

static void test_framing(void)
{
    int rfd = raw_connect();
    uint32_t rid;
    uint8_t rest[64];
    size_t nrest = 0;

    /* an invalid QUERY_RAW was answered with a bare status, without the `last`
     * and `n` fields every raw reply has, so clients misread it */
    uint8_t q[19] = {0};
    raw_send(rfd, 7, TSDB_OP_QUERY_RAW, q, sizeof q);
    CHECK(raw_reply(rfd, &rid, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID);
    CHECK(rid == 7 && nrest == 5 && rest[0] == 1 && rest[1] == 0 && rest[2] == 0);

    /* a name with a NUL was cut at it, naming another series */
    uint8_t sq[6] = {1, 3, 0, 'a', 0, 'b'};
    raw_send(rfd, 8, TSDB_OP_SERIES, sq, sizeof sq);
    CHECK(raw_reply(rfd, &rid, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID && rid == 8);
    close(rfd);
}

/* Value types over the wire (protocol version 2). */
typedef struct vrows {
    size_t n;
    int64_t ts[64];
    int64_t i[64];
    bool known[64];
    int type;
} vrows;

static int collect_values(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    vrows *r = ctx;
    r->type = col->type;
    for (size_t k = 0; k < n && r->n < 64; k++, r->n++) {
        r->ts[r->n] = ts[k];
        r->known[r->n] = !col->valid || ((col->valid[k >> 3] >> (k & 7)) & 1);
        switch (col->type) {
        case TSDB_FLOAT64: r->i[r->n] = (int64_t)((const double *)col->values)[k]; break;
        case TSDB_INT64: r->i[r->n] = ((const int64_t *)col->values)[k]; break;
        case TSDB_BOOL: r->i[r->n] = ((const uint8_t *)col->values)[k]; break;
        case TSDB_STATE: r->i[r->n] = ((const uint32_t *)col->values)[k]; break;
        default: r->i[r->n] = (int64_t)((const float *)col->values)[k]; break;
        }
    }
    return 0;
}

typedef struct big_vrows {
    size_t n, total;
    int bad, desc, check_valid_flag;
    int chunks_valid_null, chunks_valid_nonnull;
    const int64_t *ts, *iv;
    const uint8_t *exp;
} big_vrows;

static int check_big_values(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    big_vrows *r = ctx;
    const int64_t *iv = col->values;
    if (col->type != TSDB_INT64)
        r->bad++;
    bool chunk_has_null = false;
    for (size_t k = 0; k < n; k++) {
        if (r->n >= r->total) {
            r->bad++;
            return 1;
        }
        size_t ix = r->desc ? (r->total - 1 - r->n) : r->n;
        bool known = !col->valid || ((col->valid[k >> 3] >> (k & 7)) & 1);
        if (!r->exp[ix])
            chunk_has_null = true;
        if (ts[k] != r->ts[ix] || known != (r->exp[ix] != 0) || (known && iv[k] != r->iv[ix]))
            r->bad++;
        r->n++;
    }
    if (r->check_valid_flag) {
        if (chunk_has_null != (col->valid != NULL))
            r->bad++;
        if (col->valid)
            r->chunks_valid_nonnull++;
        else
            r->chunks_valid_null++;
    }
    return 0;
}

static void test_types(tsdbc *c)
{
    tsdb_sid d, i, b, st, again;
    OK(tsdbc_series_create(c, "t.f64", TSDB_FLOAT64, NULL, &d));
    OK(tsdbc_series_create(c, "t.i64", TSDB_INT64, NULL, &i));
    OK(tsdbc_series_create(c, "t.bool", TSDB_BOOL, NULL, &b));
    OK(tsdbc_series_create(c, "t.state", TSDB_STATE, NULL, &st));
    CHECK(tsdbc_series_create(c, "t.f64", TSDB_INT64, NULL, &again) == TSDB_ERR_INVALID);
    tsdb_type ty;
    OK(tsdbc_series_type(c, i, &ty));
    CHECK(ty == TSDB_INT64);

    /* one series, with nulls: rows 3 and 9 unknown */
    int64_t ts[12];
    int64_t iv[12];
    uint8_t valid[2] = {0xff, 0xff};
    for (int k = 0; k < 12; k++) {
        ts[k] = T0 + k * 1000;
        iv[k] = (int64_t)k * 1000000000000 - 5;
    }
    valid[0] &= (uint8_t)~(1u << 3);
    valid[1] &= (uint8_t)~(1u << 1);
    tsdb_values col = {TSDB_INT64, iv, valid};
    OK(tsdbc_insert_series_values(c, i, ts, &col, 12));
    vrows r = {0};
    OK(tsdbc_query_values(c, i, INT64_MIN, INT64_MAX, NULL, collect_values, &r));
    CHECK(r.n == 12 && r.type == TSDB_INT64);
    for (size_t k = 0; k < r.n; k++)
        CHECK(r.ts[k] == ts[k] && r.known[k] == (k != 3 && k != 9) && (!r.known[k] || r.i[k] == iv[k]));
    tsdb_query_opts newest = {TSDB_DESC, 2};
    r.n = 0;
    OK(tsdbc_query_values(c, i, INT64_MIN, INT64_MAX, &newest, collect_values, &r));
    CHECK(r.n == 2 && r.ts[0] == ts[11] && r.ts[1] == ts[10]);
    tsdb_bucket *bk;
    size_t nb;
    OK(tsdbc_query_agg(c, i, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    tsdb_query_stats qs;
    OK(tsdbc_last_query_stats(c, &qs)); /* the server's account of that query */
    CHECK(qs.result_rows == 1 && qs.rows == 12 && qs.memtable_rows + qs.rows_decoded + qs.rows_from_stats == 12 &&
          qs.bytes == 12 * 16 && qs.elapsed_s > 0);
    int64_t want = 0;
    for (int k = 0; k < 12; k++)
        want += k == 3 || k == 9 ? 0 : iv[k];
    CHECK(nb == 1 && bk[0].count == 10 && bk[0].isum == want && bk[0].imin == iv[0] && bk[0].imax == iv[11]);
    free(bk);
    tsdb_group g = {TSDB_SECOND, 4, "UTC"};
    tsdb_query_opts last = {TSDB_DESC, 1};
    OK(tsdbc_query_group(c, i, INT64_MIN, INT64_MAX, &g, &last, &bk, &nb));
    CHECK(nb == 1 && bk[0].start == T0 + 8000 && bk[0].count == 3 && bk[0].isum == iv[8] + iv[10] + iv[11]);
    free(bk);

    /* many series in one frame: float64 rows for d, then bools, states */
    tsdb_sid sv[4] = {d, d, d, d};
    double dv[4] = {1.5, 2.25, -3.0, 1e300};
    OK(tsdbc_insert_values(c, sv, ts, &(tsdb_values){TSDB_FLOAT64, dv, NULL}, 4));
    OK(tsdbc_query_agg(c, d, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 4 && bk[0].min == -3.0 && bk[0].max == 1e300);
    free(bk);
    uint8_t bv[5] = {1, 0, 1, 1, 0};
    uint8_t bvalid = 0x1f & ~0x04;
    OK(tsdbc_insert_series_values(c, b, ts, &(tsdb_values){TSDB_BOOL, bv, &bvalid}, 5));
    r.n = 0;
    OK(tsdbc_query_values(c, b, INT64_MIN, INT64_MAX, NULL, collect_values, &r));
    CHECK(r.n == 5 && r.type == TSDB_BOOL && r.i[0] == 1 && r.i[1] == 0 && !r.known[2] && r.i[3] == 1);
    OK(tsdbc_query_agg(c, b, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 4 && bk[0].isum == 2);
    free(bk);
    uint32_t on, off, code;
    OK(tsdbc_state(c, st, "on", &on));
    OK(tsdbc_state(c, st, "off", &off));
    CHECK(tsdbc_state_lookup(c, st, "standby", &code) == TSDB_ERR_NOTFOUND);
    OK(tsdbc_state_lookup(c, st, "off", &code));
    CHECK(code == off && on != off);
    char name[16];
    OK(tsdbc_state_name(c, st, on, name, sizeof name));
    CHECK(strcmp(name, "on") == 0);
    CHECK(tsdbc_state_name(c, st, 999, name, sizeof name) == TSDB_ERR_NOTFOUND);
    uint32_t codes[3] = {on, off, on};
    tsdb_sid stv[3] = {st, st, st};
    OK(tsdbc_insert_values(c, stv, ts, &(tsdb_values){TSDB_STATE, codes, NULL}, 3));
    r.n = 0;
    OK(tsdbc_query_values(c, st, INT64_MIN, INT64_MAX, NULL, collect_values, &r));
    CHECK(r.n == 3 && r.i[0] == on && r.i[1] == off && r.i[2] == on);

    /* the version 1 operations: float32 only */
    float f = 1;
    CHECK(tsdbc_insert_series(c, d, ts, &f, 1) == TSDB_ERR_INVALID);
    tsdb_points pts;
    CHECK(tsdbc_query_points(c, d, INT64_MIN, INT64_MAX, &pts) == TSDB_ERR_INVALID);
    CHECK(tsdbc_insert_values(c, sv, ts, &(tsdb_values){TSDB_INT64, iv, NULL}, 4) == TSDB_ERR_INVALID);

    /* Regression: INSERT_VALUES ignored its reserved header bytes and flag
     * bits, so they could never be given a meaning */
    int fd = raw_connect();
    for (int bad = 0; bad < 2; bad++) {
        uint8_t f[TSDB_VALUES_HEADER + 8 + 8] = {0};
        uint32_t one = 1;
        memcpy(f, &one, 4);
        f[4] = TSDB_INT64;
        memcpy(f + 8, &i, 8);
        if (bad)
            f[6] = 1; /* a reserved byte */
        else
            f[5] = 0x80; /* an unknown flag */
        memcpy(f + 16, &ts[0], 8);
        memcpy(f + 24, &iv[0], 8);
        raw_send(fd, 40 + (uint32_t)bad, TSDB_OP_INSERT_VALUES, f, sizeof f);
        uint32_t rid0;
        uint8_t rest0[64];
        size_t nrest0;
        CHECK(raw_reply(fd, &rid0, rest0, sizeof rest0, &nrest0) == TSDB_ERR_INVALID && rid0 == 40 + (uint32_t)bad);
    }
    close(fd);

    /* P-23: QUERY_VALUES bulk copy + lazy validity bitmap across RAW_CHUNK_ROWS (16384) boundaries, unaligned
     * chunk offsets, and transitions between valid==NULL and valid!=NULL parts/memtable. */
    tsdb_sid mv;
    OK(tsdbc_series_create(c, "t.values_chunks", TSDB_INT64, NULL, &mv));
    enum { S1 = 17003, S2 = 17005, S3 = 5007, STOT = S1 + S2 + S3 };
    int64_t *mts = malloc(STOT * sizeof *mts);
    int64_t *miv = malloc(STOT * sizeof *miv);
    uint8_t *mexp = malloc(STOT);
    uint8_t *mval2 = malloc((S2 + 7) / 8);
    CHECK(mts && miv && mexp && mval2);
    memset(mval2, 0xff, (S2 + 7) / 8);
    for (size_t k = 0; k < STOT; k++) {
        mts[k] = T0 + (int64_t)k * 1000;
        miv[k] = (int64_t)k * 17 - 1000;
        mexp[k] = 1;
    }
    for (size_t k = 0; k < S2; k++) {
        if (k == 0 || k == S2 - 1 || k % 13 == 0) {
            mval2[k >> 3] &= (uint8_t)~(1u << (k & 7));
            mexp[S1 + k] = 0;
        }
    }
    OK(tsdbc_insert_series_values(c, mv, mts, &(tsdb_values){TSDB_INT64, miv, NULL}, S1));
    OK(tsdbc_flush(c));
    OK(tsdbc_insert_series_values(c, mv, mts + S1, &(tsdb_values){TSDB_INT64, miv + S1, mval2}, S2));
    OK(tsdbc_flush(c));
    OK(tsdbc_insert_series_values(c, mv, mts + S1 + S2, &(tsdb_values){TSDB_INT64, miv + S1 + S2, NULL}, S3));
    for (int desc = 0; desc < 2; desc++) {
        big_vrows br = {.n = 0, .total = STOT, .bad = 0, .desc = desc, .check_valid_flag = 1,
                        .ts = mts, .iv = miv, .exp = mexp};
        tsdb_query_opts qo = {desc ? TSDB_DESC : TSDB_ASC, 0};
        OK(tsdbc_query_values(c, mv, INT64_MIN, INT64_MAX, &qo, check_big_values, &br));
        CHECK(br.n == STOT && br.bad == 0 && br.chunks_valid_nonnull > 0);
    }

    /* P-23 sub-case: col->valid != NULL chunk whose slice in a RAW_CHUNK_ROWS frame is all-1 bits
     * (has_bits == 1 && any_null == 0) must keep TSDB_VALID clear (client receives col->valid == NULL),
     * tested both before flush (memtable single-chunk delivery) and after flush (part granule straddling 16384). */
    tsdb_sid mv2;
    OK(tsdbc_series_create(c, "t.values_all1", TSDB_INT64, NULL, &mv2));
    enum { A1 = 100, A2 = 17000, ATOT = A1 + A2 };
    int64_t *ats = malloc(ATOT * sizeof *ats);
    int64_t *aiv = malloc(ATOT * sizeof *aiv);
    uint8_t *aexp = malloc(ATOT);
    uint8_t *aval2 = malloc((A2 + 7) / 8);
    CHECK(ats && aiv && aexp && aval2);
    memset(aval2, 0xff, (A2 + 7) / 8);
    for (size_t k = 0; k < ATOT; k++) {
        ats[k] = T0 + (int64_t)k * 1000;
        aiv[k] = (int64_t)k * 23 + 7;
        aexp[k] = 1;
    }
    /* Single null at offset 16200 (global row 16300, 84 rows before RAW_CHUNK_ROWS=16384) */
    aval2[16200 >> 3] &= (uint8_t)~(1u << (16200 & 7));
    aexp[A1 + 16200] = 0;
    OK(tsdbc_insert_series_values(c, mv2, ats, &(tsdb_values){TSDB_INT64, aiv, NULL}, A1));
    OK(tsdbc_flush(c));
    OK(tsdbc_insert_series_values(c, mv2, ats + A1, &(tsdb_values){TSDB_INT64, aiv + A1, aval2}, A2));
    for (int flushed = 0; flushed < 2; flushed++) {
        if (flushed)
            OK(tsdbc_flush(c));
        for (int desc = 0; desc < 2; desc++) {
            big_vrows br = {.n = 0, .total = ATOT, .bad = 0, .desc = desc, .check_valid_flag = 1,
                            .ts = ats, .iv = aiv, .exp = aexp};
            tsdb_query_opts qo = {desc ? TSDB_DESC : TSDB_ASC, 0};
            OK(tsdbc_query_values(c, mv2, INT64_MIN, INT64_MAX, &qo, check_big_values, &br));
            CHECK(br.n == ATOT && br.bad == 0 && br.chunks_valid_nonnull == 1 && br.chunks_valid_null == 1);
        }
    }

    /* P-23 sub-case: QUERY_MULTI VALUES multi-chunk across both series in ASC and DESC */
    for (int desc = 0; desc < 2; desc++) {
        tsdb_multi_query mq = {.kind = TSDB_MULTI_VALUES, .start = INT64_MIN, .end = INT64_MAX,
                               .opts = {desc ? TSDB_DESC : TSDB_ASC, 0}};
        tsdb_sid sids[2] = {mv, mv2};
        tsdb_series_result *mres = NULL;
        OK(tsdbc_query_multi_collect(c, &mq, sids, 2, NULL, &mres));
        const size_t exp_n[2] = {STOT, ATOT};
        const int64_t *exp_ts[2] = {mts, ats};
        const int64_t *exp_iv[2] = {miv, aiv};
        const uint8_t *exp_v[2] = {mexp, aexp};
        int mbad = 0;
        for (int sidx = 0; sidx < 2; sidx++) {
            CHECK(mres[sidx].status == 0 && mres[sidx].n == exp_n[sidx] && mres[sidx].values.type == TSDB_INT64);
            const int64_t *got_iv = mres[sidx].values.values;
            for (size_t k = 0; k < mres[sidx].n && k < exp_n[sidx]; k++) {
                size_t ix = desc ? (exp_n[sidx] - 1 - k) : k;
                bool known = !mres[sidx].values.valid || ((mres[sidx].values.valid[k >> 3] >> (k & 7)) & 1);
                if (mres[sidx].ts[k] != exp_ts[sidx][ix] || known != (exp_v[sidx][ix] != 0) ||
                    (known && got_iv[k] != exp_iv[sidx][ix]))
                    mbad++;
            }
        }
        CHECK(mbad == 0);
        tsdbc_series_results_free(mres, 2);
    }

    free(ats);
    free(aiv);
    free(aexp);
    free(aval2);
    free(mts);
    free(miv);
    free(mexp);
    free(mval2);
}

/* NaN results through the server: one quiet NaN 0x7ff8000000000000, whatever payloads the data had; raw values
 * keep theirs. */
static bool canon64(double d)
{
    uint64_t b;
    memcpy(&b, &d, 8);
    return d == d || b == 0x7ff8000000000000ull;
}

typedef struct nan_rows {
    uint64_t *bits;
    size_t n, cap;
    int type;
} nan_rows;

static int collect_bits(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    nan_rows *r = ctx;
    for (size_t k = 0; k < n && r->n < r->cap; k++, r->n++) {
        bool known = !col->valid || ((col->valid[k >> 3] >> (k & 7)) & 1);
        uint64_t s = 0;
        if (col->type == TSDB_FLOAT64)
            memcpy(&s, (const double *)col->values + k, 8);
        else
            memcpy(&s, (const float *)col->values + k, 4);
        r->bits[r->n] = known ? s : UINT64_MAX;
    }
    return 0;
}

static void test_nan(tsdbc *c)
{
    enum { NN = 6000 };
    static const uint64_t p64[] = {0x7ff8000000000001ull, 0xfff8000000000000ull, 0x7ff0000000000001ull,
                                   0x7ff0000000001001ull, 0x7ff8000000001000ull, 0x7ff8000000001002ull,
                                   0xffffffffffffffffull, 0x7ff8dead00000000ull};
    static const uint32_t p32[] = {0x7fc00001u, 0xffc00000u, 0x7f800001u, 0x7f801001u,
                                   0x7fc01000u, 0x7fc01002u, 0xffffffffu, 0x7fc0deadu};
    uint64_t x = 0x2545f4914f6cdd1dull;
    tsdb_sid ids[2];
    OK(tsdbc_series_create_ex(c, "nan.f32", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &ids[0]));
    OK(tsdbc_series_create_ex(c, "nan.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &ids[1]));
    static uint64_t ref[2][NN];
    int64_t *ts = malloc(NN * sizeof *ts);
    uint64_t *v = malloc(NN * 8);
    for (int pass = 0; pass < 2; pass++) {
        for (int t = 0; t < 2; t++) {
            /* pass 0 everything in batches, flushed; pass 1 every 4th row again, newer NaNs over older ones */
            size_t n = 0;
            for (size_t k = pass; k < NN; k += pass ? 4 : 1, n++) {
                x ^= x << 13, x ^= x >> 7, x ^= x << 17;
                bool nan = x % 9 == 0 || (k >= 1000 && k < 1100);
                double d = (double)(k % 101) - 20.5;
                uint64_t s;
                if (t) {
                    s = nan ? p64[x / 9 % 8] : 0;
                    if (!nan)
                        memcpy(&s, &d, 8);
                } else {
                    float f = (float)d;
                    uint32_t u = nan ? p32[x / 9 % 8] : 0;
                    if (!nan)
                        memcpy(&u, &f, 4);
                    s = u;
                }
                ts[n] = T0 + 86400000 + (int64_t)k * 1000;
                if (t)
                    v[n] = s;
                else
                    memcpy((uint32_t *)v + n, &(uint32_t){(uint32_t)s}, 4);
                ref[t][k] = s;
            }
            for (size_t o = 0; o < n; o += 700) /* frames of 700: some into the memtable, some into parts */
                OK(tsdbc_insert_series_values(c, ids[t], ts + o,
                                              &(tsdb_values){t ? TSDB_FLOAT64 : TSDB_FLOAT32,
                                                             t ? (void *)(v + o) : (void *)((uint32_t *)v + o), NULL},
                                              n - o < 700 ? n - o : 700));
        }
        if (pass == 0)
            OK(tsdbc_flush(c));
    }
    free(ts);
    free(v);
    const int64_t lo = T0 + 86400000, hi = lo + NN * 1000;
    for (int t = 0; t < 2; t++) {
        tsdb_bucket *bk;
        size_t nb, nan_sums = 0, nan_mins = 0, bad = 0;
        static const int64_t iv[] = {0, 7000, 60000, 3600000};
        for (size_t i = 0; i < 4; i++) {
            OK(tsdbc_query_agg(c, ids[t], lo, hi, iv[i], &bk, &nb));
            for (size_t k = 0; k < nb; k++) {
                nan_sums += isnan(bk[k].sum);
                nan_mins += isnan(bk[k].min);
                bad += !canon64(bk[k].sum) + !canon64(bk[k].min) + !canon64(bk[k].max);
            }
            /* tsdbc_query_agg_ex: newest first, cut to the limit, the same buckets */
            tsdb_bucket *bx;
            size_t nx;
            tsdb_query_opts o = {TSDB_DESC, 3};
            OK(tsdbc_query_agg_ex(c, ids[t], lo, hi, iv[i], &o, &bx, &nx));
            CHECK(nx == (nb < 3 ? nb : 3));
            for (size_t k = 0; k < nx && k < nb; k++)
                CHECK(!memcmp(&bx[k], &bk[nb - 1 - k], sizeof *bx));
            free(bx);
            free(bk);
        }
        OK(tsdbc_query_group(c, ids[t], lo, hi, &(tsdb_group){TSDB_MINUTE, 5, NULL}, NULL, &bk, &nb));
        for (size_t k = 0; k < nb; k++)
            bad += !canon64(bk[k].sum) + !canon64(bk[k].min) + !canon64(bk[k].max);
        free(bk);
        int64_t bounds[] = {lo, lo + 999 * 1000, lo + 1000 * 1000, lo + 1100 * 1000, lo + 4321 * 1000};
        OK(tsdbc_query_bounds(c, ids[t], lo, hi, bounds, 5, NULL, &bk, &nb));
        CHECK(nb == 5 && bk[2].count == 100 && isnan(bk[2].min) && isnan(bk[2].max) && isnan(bk[2].sum));
        for (size_t k = 0; k < nb; k++)
            bad += !canon64(bk[k].sum) + !canon64(bk[k].min) + !canon64(bk[k].max);
        free(bk);
        if (bad)
            fprintf(stderr, "  %s: %zu NaN results are not 0x7ff8000000000000\n", t ? "float64" : "float32", bad);
        CHECK(bad == 0 && nan_sums > 10 && nan_mins >= 2);

        /* raw: the payloads as written */
        nan_rows r = {malloc(NN * 8), 0, NN, t};
        OK(tsdbc_query_values(c, ids[t], lo, hi, NULL, collect_bits, &r));
        bool same = r.n == NN;
        for (size_t k = 0; same && k < NN; k++)
            same = r.bits[k] == ref[t][k];
        CHECK(same);
        free(r.bits);
    }
}

typedef struct counter {
    size_t rows, calls, stop_after;
    int64_t last;
    bool ordered;
} counter;

static int count_rows(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    counter *k = ctx;
    (void)v;
    for (size_t i = 0; i < n; i++) {
        if (k->rows && ts[i] <= k->last)
            k->ordered = false;
        k->last = ts[i];
        k->rows++;
    }
    return ++k->calls == k->stop_after;
}

typedef struct cjob {
    tsdb_sid id;
    int errors;
} cjob;

static void *client_thread(void *arg)
{
    cjob *j = arg;
    tsdbc *c;
    if (tsdbc_connect("127.0.0.1", port, &c)) {
        j->errors++;
        return NULL;
    }
    int64_t ts[1000];
    float v[1000];
    for (int round = 0; round < 50; round++) {
        for (int i = 0; i < 1000; i++) {
            ts[i] = T0 + (int64_t)(round * 1000 + i) * 1000;
            v[i] = (float)j->id;
        }
        if (tsdbc_insert_series_async(c, j->id, ts, v, 1000))
            j->errors++;
    }
    if (tsdbc_wait(c))
        j->errors++;
    tsdb_bucket *b;
    size_t nb;
    if (tsdbc_query_agg(c, j->id, INT64_MIN, INT64_MAX, 0, &b, &nb) || nb != 1 || b[0].count != 50000 ||
        b[0].min != (float)j->id || b[0].max != (float)j->id)
        j->errors++;
    else
        free(b);
    tsdbc_close(c);
    return NULL;
}

/* LTTB through the server: the points chosen against the reference over QUERY_VALUES */
typedef struct lpts {
    pt *p;
    size_t n, cap;
    bool had_valid;
} lpts;

static int lttb_collect(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    lpts *o = ctx;
    o->had_valid |= col->valid != NULL;
    for (size_t i = 0; i < n; i++) {
        uint64_t bits = 0;
        double y = 0;
        if (!col_point(col, i, &bits, &y))
            continue;
        if (o->n == o->cap) {
            o->cap = o->cap ? o->cap * 2 : 4096;
            o->p = realloc(o->p, o->cap * sizeof *o->p);
        }
        o->p[o->n++] = (pt){ts[i], bits, y};
    }
    return 0;
}

static int lttb_stop(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n) { return 1; }

static void test_lttb_remote(tsdbc *c)
{
    tsdb_sid f, bo, st;
    OK(tsdbc_series_create(c, "lttb.f64", TSDB_FLOAT64, NULL, &f));
    OK(tsdbc_series_create(c, "lttb.bool", TSDB_BOOL, NULL, &bo));
    OK(tsdbc_series_create(c, "lttb.state", TSDB_STATE, NULL, &st));
    enum { N = 150000 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *dv = malloc(N * sizeof *dv);
    uint8_t *bv = malloc(N), *valid = malloc((N + 7) / 8);
    memset(valid, 0xff, (N + 7) / 8);
    for (int i = 0; i < N; i++) {
        ts[i] = T0 + (int64_t)i * 250 + i % 7;
        dv[i] = i % 1013 == 0 ? NAN : sin(i / 300.0) * 50 + (i % 4999 == 0 ? 400 : 0);
        bv[i] = sin(i / 77.0) > 0.3;
        if (i % 97 == 0)
            valid[i >> 3] &= (uint8_t)~(1u << (i & 7));
    }
    OK(tsdbc_insert_series_values(c, f, ts, &(tsdb_values){TSDB_FLOAT64, dv, valid}, N));
    OK(tsdbc_insert_series_values(c, bo, ts, &(tsdb_values){TSDB_BOOL, bv, valid}, N));
    size_t ths[] = {3, 500, 40000, N + 10};
    tsdb_sid ser[] = {f, bo};
    for (size_t s = 0; s < 2; s++)
        for (size_t k = 0; k < sizeof ths / sizeof *ths; k++) {
            lpts raw = {0}, got = {0};
            OK(tsdbc_query_values(c, ser[s], INT64_MIN, INT64_MAX, NULL, lttb_collect, &raw));
            OK(tsdbc_query_lttb(c, ser[s], INT64_MIN, INT64_MAX, ths[k], lttb_collect, &got));
            tsdb_query_stats qs;
            OK(tsdbc_last_query_stats(c, &qs));
            size_t *idx = malloc(raw.n * sizeof *idx);
            size_t m = ref_lttb(raw.p, raw.n, ths[k], idx);
            bool same = got.n == m && !got.had_valid && qs.result_rows == m && m == (raw.n < ths[k] ? raw.n : ths[k]);
            for (size_t i = 0; same && i < m; i++)
                same = got.p[i].ts == raw.p[idx[i]].ts && got.p[i].bits == raw.p[idx[i]].bits;
            CHECK(same);
            free(idx);
            free(raw.p);
            free(got.p);
        }
    lpts none = {0};
    CHECK(tsdbc_server_version(c) == TSDB_PROTOCOL_VERSION);
    CHECK(tsdbc_query_lttb(c, f, INT64_MIN, INT64_MAX, 2, lttb_collect, &none) == TSDB_ERR_INVALID);
    CHECK(tsdbc_query_lttb(c, st, INT64_MIN, INT64_MAX, 10, lttb_collect, &none) == TSDB_ERR_INVALID);
    CHECK(tsdbc_query_lttb(c, f, INT64_MIN, INT64_MAX, 40000, lttb_stop, NULL) == TSDB_ERR_STOPPED);
    OK(tsdbc_query_lttb(c, f, T0, T0 + 1000000, 10, lttb_collect, &none)); /* the connection goes on */
    CHECK(none.n == 10);
    free(none.p);

    /* version 9: newest first and limits, the same points */
    for (size_t k = 0; k < sizeof ths / sizeof *ths; k++) {
        lpts asc = {0}, d = {0}, dl = {0}, al = {0};
        tsdb_query_opts desc = {TSDB_DESC, 0}, dlim = {TSDB_DESC, 7}, alim = {TSDB_ASC, 5};
        OK(tsdbc_query_lttb_ex(c, f, INT64_MIN, INT64_MAX, ths[k], NULL, lttb_collect, &asc));
        OK(tsdbc_query_lttb_ex(c, f, INT64_MIN, INT64_MAX, ths[k], &desc, lttb_collect, &d));
        OK(tsdbc_query_lttb_ex(c, f, INT64_MIN, INT64_MAX, ths[k], &dlim, lttb_collect, &dl));
        OK(tsdbc_query_lttb_ex(c, f, INT64_MIN, INT64_MAX, ths[k], &alim, lttb_collect, &al));
        bool same = asc.n > 0 && d.n == asc.n && dl.n == (asc.n < 7 ? asc.n : 7) && al.n == (asc.n < 5 ? asc.n : 5);
        for (size_t i = 0; same && i < d.n; i++)
            same = d.p[i].ts == asc.p[asc.n - 1 - i].ts && d.p[i].bits == asc.p[asc.n - 1 - i].bits &&
                   (i >= dl.n || (dl.p[i].ts == d.p[i].ts && dl.p[i].bits == d.p[i].bits)) &&
                   (i >= al.n || (al.p[i].ts == asc.p[i].ts && al.p[i].bits == asc.p[i].bits));
        CHECK(same);
        free(asc.p), free(d.p), free(dl.p), free(al.p);
    }

    /* the request is exactly 32 bytes, or 41 with order and limit: other lengths are refused */
    int fd = raw_connect();
    uint8_t q[42] = {0};
    int64_t lo = INT64_MIN, hi = INT64_MAX;
    uint64_t t = 10;
    memcpy(q, &f, 8);
    memcpy(q + 8, &lo, 8);
    memcpy(q + 16, &hi, 8);
    memcpy(q + 24, &t, 8);
    for (uint32_t len = 31; len <= 42; len += len == 33 ? 7 : 2) {
        raw_send(fd, 40 + len, TSDB_OP_QUERY_LTTB, q, len);
        uint32_t rid;
        uint8_t rest[256];
        size_t nrest;
        int32_t st = raw_reply(fd, &rid, rest, sizeof rest, &nrest);
        CHECK(rid == 40 + len && st == TSDB_ERR_INVALID);
    }
    close(fd);
    free(ts);
    free(dv);
    free(bv);
    free(valid);
}

/* Regression (release review N2): --lttb-max-threshold caps what a client may ask, so newest-first LTTB holds a
 * bounded number of chosen points. A larger threshold answers as the cap does, both orders and in QUERY_MULTI; a
 * range of no more rows than the cap still answers every point. */
static void test_lttb_cap(const char *dir)
{
    char cmd[1200];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    const char *extra[] = {"--lttb-max-threshold", "100", NULL};
    pid_t srv = start_server_with(dir, extra);
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_sid s;
    OK(tsdbc_series_create(c, "lttb.cap", TSDB_FLOAT64, NULL, &s));
    enum { N = 5000 };
    int64_t ts[N];
    double v[N];
    for (int i = 0; i < N; i++) {
        ts[i] = T0 + (int64_t)i * 1000;
        v[i] = sin(i / 40.0) * 10 + (i % 211 == 0 ? 50 : 0);
    }
    OK(tsdbc_insert_series_values(c, s, ts, &(tsdb_values){TSDB_FLOAT64, v, NULL}, N));
    tsdb_query_opts asc = {TSDB_ASC, 0}, desc = {TSDB_DESC, 0};
    lpts cap = {0}, big = {0}, bigd = {0}, few = {0};
    OK(tsdbc_query_lttb_ex(c, s, INT64_MIN, INT64_MAX, 100, &asc, lttb_collect, &cap));
    OK(tsdbc_query_lttb_ex(c, s, INT64_MIN, INT64_MAX, 1000000, &asc, lttb_collect, &big));
    OK(tsdbc_query_lttb_ex(c, s, INT64_MIN, INT64_MAX, UINT64_MAX >> 1, &desc, lttb_collect, &bigd));
    CHECK(cap.n == 100 && big.n == cap.n && bigd.n == cap.n);
    for (size_t i = 0; i < cap.n && i < big.n && i < bigd.n; i++)
        CHECK(big.p[i].ts == cap.p[i].ts && big.p[i].bits == cap.p[i].bits &&
              bigd.p[cap.n - 1 - i].ts == cap.p[i].ts && bigd.p[cap.n - 1 - i].bits == cap.p[i].bits);
    /* 60 rows: every point, whatever the threshold */
    OK(tsdbc_query_lttb_ex(c, s, T0, T0 + 60000, 1000000, &desc, lttb_collect, &few));
    CHECK(few.n == 60);
    tsdb_multi_query q = {.kind = TSDB_MULTI_LTTB, .start = INT64_MIN, .end = INT64_MAX, .threshold = 1000000,
                          .opts = desc};
    tsdb_sid two[2] = {s, s};
    tsdb_series_result *res;
    OK(tsdbc_query_multi_collect(c, &q, two, 2, NULL, &res));
    for (int k = 0; k < 2; k++) {
        CHECK(res[k].status == 0 && res[k].n == cap.n);
        for (size_t i = 0; res[k].status == 0 && i < res[k].n && i < cap.n; i++)
            CHECK(res[k].ts[i] == cap.p[cap.n - 1 - i].ts &&
                  ((const double *)res[k].values.values)[i] == cap.p[cap.n - 1 - i].y);
    }
    tsdbc_series_results_free(res, 2);
    free(cap.p);
    free(big.p);
    free(bigd.p);
    free(few.p);
    tsdbc_close(c);
    signal_pid(srv, SIGTERM);
    waitpid(srv, NULL, 0);
    if (system(cmd) != 0)
        failures++;
}

/* A bucketed reply that does not fit a frame is refused with TSDB_ERR_TOO_MANY_BUCKETS, and the server computes
 * no more buckets than a frame carries (plus one) to find out: it used to build the whole reply, over 256 MB,
 * which the client then refused as a broken frame. A limit within a frame still answers. */
/* A reply is at most one frame: exactly a frame's worth of buckets answers, one more is TOO_MANY_BUCKETS (not a
 * frame the client refuses), for aggregates (64-byte rows) and the spread (104). A request without
 * a limit is the embedded query: a span over the engine's limit is refused at once, however few rows it has. One
 * with a larger limit computes about a frame's worth (it runs with one bucket more than a frame as its limit). */
static void test_frame_cap(tsdbc *c)
{
    tsdb_sid s;
    OK(tsdbc_series_create(c, "cap.f32", TSDB_FLOAT32, NULL, &s));
    size_t bcap = (TSDB_MAX_FRAME - 13) / TSDB_BUCKET_ROW, scap = (TSDB_MAX_FRAME - 13) / TSDB_SPREAD_ROW;
    size_t n = 2 * bcap + 2, chunk = 500000; /* a frame and a bucket stay under half of the granules */
    int64_t *ts = malloc(chunk * sizeof *ts);
    float *v = malloc(chunk * sizeof *v);
    for (size_t a = 0; a < n; a += chunk) {
        size_t m = n - a < chunk ? n - a : chunk;
        for (size_t i = 0; i < m; i++)
            ts[i] = T0 + (int64_t)(a + i), v[i] = (float)(i % 100);
        OK(tsdbc_insert_series(c, s, ts, v, m));
    }
    free(ts);
    free(v);
    tsdb_spread_bucket *sb = NULL;
    tsdb_bucket *b = NULL;
    size_t nb = 0;
    OK(tsdbc_query_spread(c, s, T0, T0 + (int64_t)scap, 1, NULL, &sb, &nb));
    CHECK(nb == scap && sb[scap - 1].b.start == T0 + (int64_t)scap - 1);
    free(sb);
    CHECK(tsdbc_query_spread(c, s, T0, T0 + (int64_t)scap + 1, 1, NULL, &sb, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);
    OK(tsdbc_query_agg(c, s, T0, T0 + (int64_t)bcap, 1, &b, &nb));
    CHECK(nb == bcap && b[bcap - 1].start == T0 + (int64_t)bcap - 1);
    free(b);
    CHECK(tsdbc_query_agg(c, s, T0, T0 + (int64_t)bcap + 1, 1, &b, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);
    CHECK(tsdbc_query_agg(c, s, INT64_MIN, INT64_MAX, 1, &b, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);

    /* a limit over a frame computes a frame and one bucket, not the 8 M rows' buckets */
    tsdb_query_opts all = {TSDB_ASC, SIZE_MAX};
    CHECK(tsdbc_query_spread(c, s, INT64_MIN, INT64_MAX, 1, &all, &sb, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);
    tsdb_query_stats st;
    OK(tsdbc_last_query_stats(c, &st));
    CHECK(st.granules > 0 && st.granules < (n / 8192) / 2);

    tsdb_query_opts o = {TSDB_DESC, 10};
    OK(tsdbc_query_spread(c, s, INT64_MIN, INT64_MAX, 1, &o, &sb, &nb));
    CHECK(nb == 10 && sb[0].b.start == T0 + (int64_t)n - 1 && sb[0].b.count == 1);
    free(sb);
    OK(tsdbc_query_spread(c, s, INT64_MIN, INT64_MAX, 4, NULL, &sb, &nb));
    CHECK(nb == (n + 3) / 4);
    free(sb);
    int64_t bounds[2] = {T0, T0 + 4};
    CHECK(tsdbc_query_spread_bounds(c, s, INT64_MIN, INT64_MAX, bounds, 2, NULL, &sb, &nb) == 0 && nb == 2 &&
          sb[1].b.count == n - 4);
    free(sb);

    /* 200 rows 700 s apart (one granule) by the millisecond: 140 M buckets, refused at once as embedded, not
     * answered after seconds of walking the span in windows; with a limit the windows answer */
    OK(tsdbc_series_create(c, "cap.sparse", TSDB_FLOAT32, NULL, &s));
    int64_t st2[200];
    float sv[200];
    for (int i = 0; i < 200; i++)
        st2[i] = T0 + (int64_t)i * 700000, sv[i] = (float)i;
    OK(tsdbc_insert_series(c, s, st2, sv, 200));
    OK(tsdbc_flush(c));
    CHECK(tsdbc_query_agg(c, s, INT64_MIN, INT64_MAX, 1, &b, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);
    CHECK(tsdbc_query_spread(c, s, INT64_MIN, INT64_MAX, 1, NULL, &sb, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);
    tsdb_query_opts last = {TSDB_DESC, 3};
    OK(tsdbc_query_agg_ex(c, s, INT64_MIN, INT64_MAX, 1, &last, &b, &nb));
    CHECK(nb == 3 && b[0].start == st2[199] && b[2].start == st2[197]);
    free(b);
}

/* Deletes, replaces and retention over the wire (protocol version 7). */
static void test_delete(tsdbc *c)
{
    tsdb_sid s;
    OK(tsdbc_series_create(c, "del.i64", TSDB_INT64, NULL, &s));
    int64_t ts[100], v[100];
    for (int k = 0; k < 100; k++)
        ts[k] = T0 + k * 1000, v[k] = k;
    tsdb_values col = {TSDB_INT64, v, NULL};
    OK(tsdbc_insert_series_values(c, s, ts, &col, 100));
    OK(tsdbc_delete_range(c, s, T0 + 10000, T0 + 20000));
    tsdb_bucket *bk;
    size_t nb;
    OK(tsdbc_query_agg(c, s, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 90 && bk[0].isum == 4950 - 145);
    free(bk);

    /* replace with nulls; a row outside the range refuses the whole replace */
    int64_t rts[3] = {T0 + 50000, T0 + 50500, T0 + 51000}, rv[3] = {7, 8, 9};
    uint8_t valid = 0x5; /* row 1 is null */
    tsdb_values rcol = {TSDB_INT64, rv, &valid};
    CHECK(tsdbc_replace_range(c, s, T0 + 50000, T0 + 51000, rts, &rcol, 3) == TSDB_ERR_INVALID);
    OK(tsdbc_replace_range(c, s, T0 + 50000, T0 + 60000, rts, &rcol, 3));
    vrows r = {0};
    OK(tsdbc_query_values(c, s, T0 + 50000, T0 + 60000, NULL, collect_values, &r));
    CHECK(r.n == 3 && r.ts[1] == T0 + 50500 && !r.known[1] && r.known[2] && r.i[2] == 9);
    OK(tsdbc_query_agg(c, s, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 82);
    free(bk);
    OK(tsdbc_replace_range(c, s, T0 + 50000, T0 + 60000, NULL, &rcol, 0)); /* n = 0: a delete */
    OK(tsdbc_query_agg(c, s, T0 + 50000, T0 + 60000, 0, &bk, &nb));
    CHECK(nb == 0);
    free(bk);

    int64_t lim = -1;
    OK(tsdbc_get_retention(c, s, &lim));
    CHECK(lim == 0);
    OK(tsdbc_set_retention(c, s, 86400000));
    OK(tsdbc_get_retention(c, s, &lim));
    CHECK(lim == 86400000);
    CHECK(tsdbc_set_retention(c, s, -1) == TSDB_ERR_INVALID);
    OK(tsdbc_set_retention(c, s, 0));
}

/* The packed insert body round trips for every type and layout, and anything
 * that does not hold exactly n rows is refused. */
static void test_pack_roundtrip(void)
{
    static const size_t sizes[] = {0, 1, 7, 8, 9, 1000, 65537};
    uint64_t r = 0x9e3779b97f4a7c15ull;
    for (unsigned type = TSDB_FLOAT32; type <= TSDB_STATE; type++)
        for (size_t si = 0; si < sizeof sizes / sizeof *sizes; si++)
            for (int flags = 0; flags < 4; flags++) {
                size_t n = sizes[si];
                int valid = flags & 1, many = flags & 2;
                unsigned w = tsdb_wire_width(type);
                int64_t *ts = malloc((n + 1) * 8), *ts2 = malloc((n + 1) * 8);
                uint8_t *v = malloc(n * w + 1), *v2 = malloc(n * w + 1);
                uint8_t *bits = calloc(n / 8 + 1, 1), *bits2 = calloc(n / 8 + 1, 1);
                uint64_t *sv = malloc((n + 1) * 8), *sv2 = malloc((n + 1) * 8);
                for (size_t i = 0; i < n; i++) {
                    r = r * 6364136223846793005ull + 1442695040888963407ull;
                    /* regular clocks, jumps, and the extremes (deltas wrap) */
                    ts[i] = i % 97 == 0 ? (int64_t)r : i % 89 == 0 ? INT64_MIN : T0 + (int64_t)i * 1000;
                    for (unsigned b = 0; b < w; b++)
                        v[i * w + b] = (uint8_t)(r >> (8 * b));
                    if (type == TSDB_BOOL)
                        v[i] &= 1;
                    /* ids of 64 bits (protocol 11): small, around 2^32 and the extremes, whose deltas wrap */
                    sv[i] = i % 5 == 0   ? UINT64_MAX - i
                            : i % 5 == 1 ? (1ull << 32) + (r >> 62) - 2
                            : i % 5 == 2 ? (r >> 40)
                            : i % 5 == 3 ? 0
                                         : r;
                    if (valid && (r >> 13) & 1)
                        bits[i / 8] |= (uint8_t)(1u << (i % 8));
                }
                uint8_t *raw = malloc(tsdb_pack_raw_bound(n, type, valid, many) + 1);
                size_t len = tsdb_pack_reshape(n, type, ts, v, valid ? bits : NULL, many ? sv : NULL, raw);
                CHECK(len <= tsdb_pack_raw_bound(n, type, valid, many));
                int rc = tsdb_pack_unshape(raw, len, n, type, valid, many, ts2, v2, bits2, sv2);
                bool same = rc == 0 && (!n || (memcmp(ts, ts2, n * 8) == 0 && memcmp(v, v2, n * w) == 0)) &&
                            (!valid || memcmp(bits, bits2, (n + 7) / 8) == 0) && (!many || !n || memcmp(sv, sv2, n * 8) == 0);
                if (!same)
                    fprintf(stderr, "  pack round trip failed: type %u, n %zu, valid %d, many %d\n", type, n, valid, many);
                CHECK(same);
                if (len) { /* one byte short, or one byte too many */
                    CHECK(tsdb_pack_unshape(raw, len - 1, n, type, valid, many, ts2, v2, bits2, sv2) != 0);
                    raw[len] = 0;
                    CHECK(tsdb_pack_unshape(raw, len + 1, n, type, valid, many, ts2, v2, bits2, sv2) != 0);
                }
                free(ts), free(ts2), free(v), free(v2), free(bits), free(bits2), free(sv), free(sv2), free(raw);
            }
}

/* Inserts arrive packed (the default) or plain, with the same result; a
 * packed frame that does not decode is refused and the server carries on. */
/* Regression: the first packed insert asked the server's version through a
 * call that first collected the pipelined acknowledgements; an error among
 * them was taken for HELLO's, lost, and the connection never packed again. */
static void test_hello_keeps_errors(tsdb_sid f64)
{
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    OK(tsdbc_set_compression(c, 0));
    int64_t t = T0;
    float bad = 1;
    OK(tsdbc_insert_async(c, &f64, &t, &bad, 1)); /* float32 rows for a float64 series */
    OK(tsdbc_set_compression(c, 1));
    enum { N = 10000 };
    int64_t *ts = malloc(N * 8);
    double *v = malloc(N * 8);
    for (int i = 0; i < N; i++) {
        ts[i] = T0 + i * 1000;
        v[i] = 20 + (i % 10) / 10.0;
    }
    tsdb_values col = {TSDB_FLOAT64, v, NULL};
    tsdb_sid *ids = malloc(N * sizeof *ids);
    for (int i = 0; i < N; i++)
        ids[i] = f64;
    OK(tsdbc_insert_values_async(c, ids, ts, &col, N));
    CHECK(tsdbc_wait(c) != 0); /* the float32 insert's error, not lost */
    uint64_t before = tsdbc_bytes_sent(c);
    OK(tsdbc_insert_values(c, ids, ts, &col, N));
    CHECK(tsdbc_bytes_sent(c) - before < N * 4); /* packed: plain would be 24 bytes a row */
    free(ids);
    free(ts);
    free(v);
    tsdbc_close(c);
}

/* Version 4: the server knows UTC only; clients send the bounds of local periods. */
/* QUERY_TWA: the interval, calendar, local and bounds forms, against hand-computed values */
/* QUERY_BUCKETS with a limit stops early in the server as well, for the interval form (unit 0, which
 * tsdbc_query_agg_ex sends) as for calendar groups: 60 days at one row a minute (a 364-day partition class: 11
 * granules of 8192 rows; a granule a day in day partitions), and the last (or first) 3 hours touch one or two
 * granules, not all. */
static void test_limits_remote(tsdbc *c)
{
    enum { DAYS = 60, N = DAYS * 1440 };
    tsdb_sid s;
    OK(tsdbc_series_create(c, "limits.year", TSDB_FLOAT64, NULL, &s));
    const int64_t t0 = 1700000000000LL / 86400000 * 86400000, t1 = t0 + (int64_t)N * 60000;
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    for (int i = 0; i < N; i++)
        ts[i] = t0 + (int64_t)i * 60000, v[i] = i % 977;
    for (int o = 0; o < N; o += 1440)
        OK(tsdbc_insert_series_values(c, s, ts + o, &(tsdb_values){TSDB_FLOAT64, v + o, NULL}, 1440));
    OK(tsdbc_flush(c));
    free(ts);
    free(v);
    tsdb_bucket *all, *b;
    size_t nall, n;
    tsdb_query_stats st;
    OK(tsdbc_query_agg(c, s, t0, t1, 3600000, &all, &nall));
    OK(tsdbc_last_query_stats(c, &st));
    CHECK(nall == DAYS * 24 && st.granules >= N / 8192);
    for (int k = 0; k < 4; k++) {
        tsdb_query_opts q = {k & 1 ? TSDB_DESC : TSDB_ASC, 3};
        if (k < 2)
            OK(tsdbc_query_agg_ex(c, s, t0, t1, 3600000, &q, &b, &n));
        else
            OK(tsdbc_query_group(c, s, t0, t1, &(tsdb_group){TSDB_HOUR, 1, NULL}, &q, &b, &n));
        OK(tsdbc_last_query_stats(c, &st));
        if (st.granules > 2 || st.rows_decoded > 2 * 8192)
            fprintf(stderr, "  limits %s %s: %llu granules, %llu rows decoded for 3 buckets\n",
                    k < 2 ? "agg_ex" : "group", k & 1 ? "desc" : "asc", (unsigned long long)st.granules,
                    (unsigned long long)st.rows_decoded);
        CHECK(st.granules <= 2 && st.rows_decoded <= 2 * 8192);
        CHECK(n == 3);
        for (size_t i = 0; i < n && n == 3; i++)
            CHECK(!memcmp(&b[i], &all[k & 1 ? nall - 1 - i : i], sizeof *b));
        free(b);
    }
    free(all);
}

static void test_twa(tsdbc *c)
{
    tsdb_sid s, st;
    OK(tsdbc_series_create(c, "twa.level", TSDB_FLOAT64, NULL, &s));
    int64_t t0 = 1700000000000LL / 86400000 * 86400000; /* a UTC midnight */
    int64_t ts[] = {t0, t0 + 1000, t0 + 2000, t0 + 3000, t0 + 10000};
    double v[] = {10, 20, 0, 30, 40};
    uint8_t valid = 0xff & ~(1u << 2);
    OK(tsdbc_insert_series_values(c, s, ts, &(tsdb_values){TSDB_FLOAT64, v, &valid}, 5));
    OK(tsdbc_wait(c));
    tsdb_twa_bucket *b;
    size_t n;
    OK(tsdbc_query_twa(c, s, t0, t0 + 20000, 0, NULL, &b, &n));
    CHECK(n == 1 && b[0].start == t0 && b[0].covered_ms == 9000 && b[0].count == 4 && b[0].area == 240000);
    free(b);
    tsdb_twa_opts lin = {.method = TSDB_TWA_LINEAR};
    OK(tsdbc_query_twa(c, s, t0, t0 + 20000, 4000, &lin, &b, &n));
    /* [t0, t0 + 4000): 10 -> 20, then 30 -> 40 cut at t0 + 4000 */
    CHECK(n == 3 && b[0].covered_ms == 2000 && fabs(b[0].area - (15000 + (60 + 10.0 / 7) / 2 * 1000)) < 1e-6 &&
          b[1].covered_ms == 4000);
    free(b);
    /* the staleness limit reaches the server: the 7 s from t0 + 3000 to t0 + 10000 no longer count */
    OK(tsdbc_query_twa(c, s, t0, t0 + 20000, 0, &(tsdb_twa_opts){.max_gap_ms = 5000}, &b, &n));
    CHECK(n == 1 && b[0].covered_ms == 2000 && b[0].count == 4 && b[0].area == 30000);
    free(b);
    tsdb_twa_opts stale = {.max_gap_ms = 5000, .order = TSDB_DESC, .limit = 1};
    OK(tsdbc_query_twa(c, s, t0, t0 + 20000, 1000, &stale, &b, &n));
    CHECK(n == 1 && b[0].start == t0 + 10000 && b[0].covered_ms == 0 && b[0].count == 1 && isnan(b[0].twa));
    free(b);
    tsdb_group day = {TSDB_DAY, 1, NULL};
    OK(tsdbc_query_twa_group(c, s, t0 - 5000, t0 + 20000, &day, NULL, &b, &n));
    CHECK(n == 1 && b[0].start == t0 && b[0].covered_ms == 9000);
    free(b);
    tsdb_group oslo = {TSDB_DAY, 1, "Europe/Oslo"}; /* a local day begins at 23:00 UTC in November */
    OK(tsdbc_query_twa_group(c, s, t0, t0 + 20000, &oslo, NULL, &b, &n));
    CHECK(n == 1 && b[0].start == t0 - 3600000 && b[0].covered_ms == 9000);
    free(b);
    int64_t bounds[] = {t0 + 500, t0 + 2500};
    OK(tsdbc_query_twa_bounds(c, s, t0, t0 + 20000, bounds, 2, NULL, &b, &n));
    CHECK(n == 2 && b[0].start == t0 + 500 && b[0].covered_ms == 1500 && b[1].covered_ms == 7000 &&
          b[1].area == 7000 * 30.0);
    free(b);
    OK(tsdbc_series_create(c, "twa.state", TSDB_STATE, NULL, &st));
    CHECK(tsdbc_query_twa(c, st, t0, t0 + 1, 0, NULL, &b, &n) == TSDB_ERR_INVALID);
    CHECK(tsdbc_query_twa(c, s, t0, t0 + 1, 0, &(tsdb_twa_opts){.method = 9}, &b, &n) == TSDB_ERR_INVALID);
    CHECK(tsdbc_query_twa_bounds(c, s, t0, t0 + 1, NULL, 0, NULL, &b, &n) == TSDB_ERR_INVALID);
    /* the connection still works after the errors */
    OK(tsdbc_query_twa(c, s, t0, t0 + 20000, 0, NULL, &b, &n));
    CHECK(n == 1);
    free(b);
}

static void test_bounds(tsdbc *c, tsdb_sid a, size_t n)
{
    tsdb_bucket *bk, *bb;
    size_t nb, nbb;
    tsdb_group day = {TSDB_DAY, 1, "Europe/Oslo"};
    OK(tsdbc_query_group(c, a, INT64_MIN, INT64_MAX, &day, NULL, &bk, &nb));
    CHECK(nb >= 2);
    uint64_t rows = 0;
    bool midnight = true;
    for (size_t k = 0; k < nb; k++) {
        rows += bk[k].count;
        midnight &= bk[k].start % 86400000 == 23 * 3600000; /* Oslo is UTC+1 in November */
    }
    CHECK(rows == n && midnight);

    /* the same bounds sent by hand */
    int64_t *bounds = malloc(nb * 8);
    for (size_t k = 0; k < nb; k++)
        bounds[k] = bk[k].start;
    OK(tsdbc_query_bounds(c, a, INT64_MIN, INT64_MAX, bounds, nb, NULL, &bb, &nbb));
    CHECK(nbb == nb && memcmp(bb, bk, nb * sizeof *bk) == 0);
    free(bb);
    tsdb_query_opts last = {TSDB_DESC, 1};
    OK(tsdbc_query_bounds(c, a, INT64_MIN, INT64_MAX, bounds, nb, &last, &bb, &nbb));
    CHECK(nbb == 1 && bb[0].start == bk[nb - 1].start && bb[0].count == bk[nb - 1].count);
    free(bb);
    if (nb >= 2) {
        int64_t swapped[2] = {bounds[1], bounds[0]};
        CHECK(tsdbc_query_bounds(c, a, INT64_MIN, INT64_MAX, swapped, 2, NULL, &bb, &nbb) == TSDB_ERR_INVALID);
    }
    CHECK(tsdbc_query_bounds(c, a, INT64_MIN, INT64_MAX, bounds, 0, NULL, &bb, &nbb) == TSDB_ERR_INVALID);
    free(bounds);
    free(bk);

    /* a time zone sent to the server itself is refused; UTC is fine */
    int fd = raw_connect();
    for (int utc = 0; utc < 2; utc++) {
        const char *zone = utc ? "UTC" : "Europe/Oslo";
        uint8_t q[64] = {0};
        int64_t lo = INT64_MIN, hi = INT64_MAX;
        uint32_t count = 1;
        uint16_t zl = (uint16_t)strlen(zone);
        memcpy(q, &a, 8);
        memcpy(q + 8, &lo, 8);
        memcpy(q + 16, &hi, 8);
        q[32] = TSDB_DAY;
        memcpy(q + 33, &count, 4);
        memcpy(q + 46, &zl, 2);
        memcpy(q + 48, zone, zl);
        raw_send(fd, 30 + (uint32_t)utc, TSDB_OP_QUERY_BUCKETS, q, 48u + zl);
        uint32_t rid;
        uint8_t rest[1 << 16];
        size_t nrest;
        int32_t st = raw_reply(fd, &rid, rest, sizeof rest, &nrest);
        CHECK(rid == 30u + (uint32_t)utc && st == (utc ? 0 : TSDB_ERR_INVALID));
    }
    close(fd);
}

/* The spread (protocol version 8): through the client, and by hand: without the fields byte the reply keeps
 * its 64-byte rows (what older clients read), with TSDB_SPREAD the rows carry it, other bits are refused. */
static void test_spread_remote(tsdbc *c)
{
    tsdb_sid d;
    OK(tsdbc_series_create(c, "spread.f64", TSDB_FLOAT64, NULL, &d));
    int64_t ts[5];
    double v[5] = {101326, 101324, 101327, 101323, 0};
    uint8_t valid = 0x0f; /* the last one null */
    for (int k = 0; k < 5; k++)
        ts[k] = T0 + k * 1000;
    OK(tsdbc_insert_series_values(c, d, ts, &(tsdb_values){TSDB_FLOAT64, v, &valid}, 5));
    CHECK(tsdbc_server_version(c) == TSDB_PROTOCOL_VERSION);
    tsdb_spread_bucket *bk;
    size_t nb;
    OK(tsdbc_query_spread(c, d, INT64_MIN, INT64_MAX, 0, NULL, &bk, &nb));
    CHECK(nb == 1 && bk[0].b.count == 4 && bk[0].range == 4 && bk[0].var_pop == 2.5 && bk[0].var_samp == 10.0 / 3);
    CHECK(nb == 1 && bk[0].stddev_pop == sqrt(2.5) && bk[0].stddev_samp == sqrt(10.0 / 3));
    tsdb_bucket *pb;
    size_t np;
    OK(tsdbc_query_agg(c, d, INT64_MIN, INT64_MAX, 0, &pb, &np));
    CHECK(np == 1 && nb == 1 && memcmp(&pb[0], &bk[0].b, sizeof *pb) == 0);
    free(pb);
    int64_t bounds[2] = {T0, T0 + 2000};
    tsdb_spread_bucket *bb;
    size_t nbb;
    tsdb_query_opts desc = {TSDB_DESC, 1};
    OK(tsdbc_query_spread_bounds(c, d, INT64_MIN, INT64_MAX, bounds, 2, NULL, &bb, &nbb));
    CHECK(nbb == 2 && bb[0].b.count == 2 && bb[0].range == 2 && bb[0].var_pop == 1 && bb[1].var_samp == 8);
    free(bb);
    OK(tsdbc_query_spread_bounds(c, d, INT64_MIN, INT64_MAX, bounds, 2, &desc, &bb, &nbb));
    CHECK(nbb == 1 && bb[0].b.start == T0 + 2000 && bb[0].var_samp == 8);
    free(bb);
    tsdb_group sec2 = {TSDB_SECOND, 2, NULL}, berlin = {TSDB_DAY, 1, "Europe/Berlin"};
    tsdb_query_opts desc_all = {TSDB_DESC, 0};
    OK(tsdbc_query_spread_group(c, d, INT64_MIN, T0 + 4000, &sec2, &desc_all, &bb, &nbb));
    CHECK(nbb == 2 && bb[0].b.start == T0 + 2000 && bb[0].var_samp == 8 && bb[1].var_pop == 1);
    free(bb);
    OK(tsdbc_query_spread_group(c, d, INT64_MIN, INT64_MAX, &berlin, NULL, &bb, &nbb)); /* local: bounds */
    CHECK(nbb == 1 && bb[0].b.count == 4 && bb[0].var_pop == 2.5);
    free(bb);

    int fd = raw_connect();
    for (int fields = -1; fields <= 2; fields++) {
        uint8_t q[49] = {0};
        int64_t lo = INT64_MIN, hi = INT64_MAX;
        memcpy(q, &d, 8);
        memcpy(q + 8, &lo, 8);
        memcpy(q + 16, &hi, 8);
        q[48] = (uint8_t)fields;
        raw_send(fd, 40 + (uint32_t)(fields + 1), TSDB_OP_QUERY_BUCKETS, q, fields < 0 ? 48 : 49);
        uint32_t rid, n = 0;
        uint8_t rest[256];
        size_t nrest = 0;
        int32_t st = raw_reply(fd, &rid, rest, sizeof rest, &nrest);
        CHECK(rid == 40u + (uint32_t)(fields + 1));
        if (fields == 2) {
            CHECK(st == TSDB_ERR_INVALID);
            continue;
        }
        memcpy(&n, rest, 4);
        size_t row = fields == TSDB_SPREAD ? TSDB_SPREAD_ROW : TSDB_BUCKET_ROW;
        CHECK(st == 0 && n == 1 && nrest == 4 + row);
        if (st == 0 && n == 1 && nrest == 4 + row && row == TSDB_SPREAD_ROW) {
            double x[5];
            memcpy(x, rest + 4 + 64, sizeof x);
            CHECK(x[0] == bk[0].range && x[1] == bk[0].var_pop && x[2] == bk[0].var_samp &&
                  x[3] == bk[0].stddev_pop && x[4] == bk[0].stddev_samp);
        }
    }
    /* QUERY_BOUNDS with the byte after the bounds; a reserved bit is refused */
    for (int fields = 1; fields <= 3; fields++) {
        uint8_t q[37 + 16 + 1] = {0};
        int64_t lo = INT64_MIN, hi = INT64_MAX;
        uint32_t n2 = 2;
        memcpy(q, &d, 8);
        memcpy(q + 8, &lo, 8);
        memcpy(q + 16, &hi, 8);
        memcpy(q + 33, &n2, 4);
        memcpy(q + 37, bounds, 16);
        q[53] = (uint8_t)fields;
        raw_send(fd, 50 + (uint32_t)fields, TSDB_OP_QUERY_BOUNDS, q, sizeof q);
        uint32_t rid, n = 0;
        uint8_t rest[512];
        size_t nrest = 0;
        int32_t st = raw_reply(fd, &rid, rest, sizeof rest, &nrest);
        CHECK(rid == 50u + (uint32_t)fields);
        if (fields != TSDB_SPREAD) {
            CHECK(st == TSDB_ERR_INVALID);
            continue;
        }
        memcpy(&n, rest, 4);
        CHECK(st == 0 && n == 2 && nrest == 4 + 2 * TSDB_SPREAD_ROW);
    }
    close(fd);
    free(bk);
}

/* More local periods than one request carries (QUERY_BOUNDS takes 32 Mi bounds, QUERY_TWA 56 bytes' worth fewer; the
 * calendar itself stops at 64 Mi): every grouped call fails with TOO_MANY_BUCKETS, as in the Rust and Java clients. */
static void test_wide_local_ranges(tsdbc *c)
{
    tsdb_sid wide, wider;
    OK(tsdbc_series_create(c, "wide.local", TSDB_FLOAT64, NULL, &wide));
    OK(tsdbc_series_create(c, "wider.local", TSDB_FLOAT64, NULL, &wider));
    int64_t ts[2] = {T0, T0 + 450 * 86400000LL}; /* 38.9 M seconds */
    double v[2] = {1, 2};
    OK(tsdbc_insert_series_values(c, wide, ts, &(tsdb_values){TSDB_FLOAT64, v, NULL}, 2));
    ts[1] = T0 + 800 * 86400000LL; /* 69.1 M seconds */
    OK(tsdbc_insert_series_values(c, wider, ts, &(tsdb_values){TSDB_FLOAT64, v, NULL}, 2));
    tsdb_group secs = {TSDB_SECOND, 1, "Europe/Oslo"};
    tsdb_sid ids[2] = {wide, wider};
    for (int k = 0; k < 2; k++) {
        tsdb_bucket *b;
        tsdb_spread_bucket *sb;
        tsdb_twa_bucket *tb;
        size_t n;
        CHECK(tsdbc_query_group(c, ids[k], INT64_MIN, INT64_MAX, &secs, NULL, &b, &n) == TSDB_ERR_TOO_MANY_BUCKETS);
        CHECK(tsdbc_query_spread_group(c, ids[k], INT64_MIN, INT64_MAX, &secs, NULL, &sb, &n) ==
              TSDB_ERR_TOO_MANY_BUCKETS);
        CHECK(tsdbc_query_twa_group(c, ids[k], INT64_MIN, INT64_MAX, &secs, NULL, &tb, &n) ==
              TSDB_ERR_TOO_MANY_BUCKETS);
    }
    /* bounded on both sides, TWA covers the range: 33,554,418 seconds is one past QUERY_TWA's cap */
    tsdb_twa_bucket *tb;
    size_t n;
    CHECK(tsdbc_query_twa_group(c, wide, T0, T0 + 33554418000LL, &secs, NULL, &tb, &n) == TSDB_ERR_TOO_MANY_BUCKETS);
    OK(tsdbc_commit(c)); /* the connection is still good */
}

static void test_packed_inserts(tsdbc *c)
{
    tsdb_sid a, b;
    OK(tsdbc_series_create(c, "pk.on", TSDB_FLOAT64, NULL, &a));
    OK(tsdbc_series_create(c, "pk.off", TSDB_FLOAT64, NULL, &b));
    enum { N = 100000 };
    int64_t *ts = malloc(N * 8);
    double *v = malloc(N * 8);
    for (int i = 0; i < N; i++) {
        ts[i] = T0 + i * 1000;
        v[i] = 20 + (i % 100) / 10.0;
    }
    tsdb_values col = {TSDB_FLOAT64, v, NULL};
    OK(tsdbc_insert_series_values(c, a, ts, &col, N));
    OK(tsdbc_set_compression(c, 0));
    OK(tsdbc_insert_series_values(c, b, ts, &col, N));
    OK(tsdbc_set_compression(c, 1));
    tsdb_bucket *ba, *bb;
    size_t na, nb;
    OK(tsdbc_query_agg(c, a, INT64_MIN, INT64_MAX, 0, &ba, &na));
    OK(tsdbc_query_agg(c, b, INT64_MIN, INT64_MAX, 0, &bb, &nb));
    CHECK(na == 1 && nb == 1 && ba[0].count == N && bb[0].count == N && ba[0].sum == bb[0].sum);
    free(ba);
    free(bb);
    CHECK(tsdbc_set_compression(c, 1000) == TSDB_ERR_INVALID);

    /* a packed frame whose zstd frame is damaged, and one that claims more rows */
    int fd = raw_connect();
    for (int bad = 0; bad < 2; bad++) {
        uint8_t raw[64], z[128], f[TSDB_VALUES_HEADER + 4 + 128] = {0};
        int64_t t1 = T0;
        double x = 1;
        size_t rl = tsdb_pack_reshape(1, TSDB_FLOAT64, &t1, &x, NULL, NULL, raw);
        size_t zl = ZSTD_compress(z, sizeof z, raw, rl, 1);
        uint32_t n = bad ? 2 : 1, rl32 = (uint32_t)rl;
        memcpy(f, &n, 4);
        f[4] = TSDB_FLOAT64;
        f[5] = TSDB_PACKED;
        memcpy(f + 8, &a, 8);
        memcpy(f + TSDB_VALUES_HEADER, &rl32, 4);
        memcpy(f + TSDB_VALUES_HEADER + 4, z, zl);
        if (!bad)
            f[TSDB_VALUES_HEADER + 4 + zl / 2] ^= 0xff;
        raw_send(fd, 60 + (uint32_t)bad, TSDB_OP_INSERT_VALUES, f, (uint32_t)(TSDB_VALUES_HEADER + 4 + zl));
        uint32_t rid;
        uint8_t rest[64];
        size_t nrest;
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID && rid == 60 + (uint32_t)bad);
    }
    close(fd);
    OK(tsdbc_query_agg(c, a, INT64_MIN, INT64_MAX, 0, &ba, &na));
    CHECK(na == 1 && ba[0].count == N); /* nothing of them got in */
    free(ba);
    free(ts);
    free(v);
    test_hello_keeps_errors(a);
}

/* ------------------------------------------ concurrent writes to the same keys */

/* Several connections write the same series and timestamps at once
 * (samekeys.h has the model and the checks): small and large inserts, typed
 * with nulls, waiting for each or pipelined, packed or plain, while other
 * connections flush, optimize and query. Pipelined inserts of one connection
 * are applied in order, so a writer's last round still wins over its others. */
typedef struct skn {
    const sk_cfg *c;
    tsdb_sid ids[SK_MAX_SERIES];
    atomic_int started[SK_MAX_WRITERS]; /* rounds sent */
    atomic_int acked[SK_MAX_WRITERS];   /* rounds acknowledged */
    int last_kind[SK_MAX_WRITERS];
    atomic_int writing, errors;
    atomic_long snapshots, torn_across, aggs, pipelined, packed;
} skn;

typedef struct sknt {
    skn *x;
    int i;
} sknt;

static tsdbc *sk_connect(void)
{
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    return c;
}

static void *skn_writer(void *a)
{
    sknt *t = a;
    skn *x = t->x;
    const sk_cfg *c = x->c;
    tsdbc *cn = sk_connect();
    int w = t->i;
    for (int r = 0; r < c->rounds; r++) {
        uint64_t seed = sk_mix(((uint64_t)w << 32) ^ (uint64_t)r ^ 0xc11e47ull);
        int kind = sk_pick(c, seed >> 40);
        bool async = (seed >> 8) % 2, packed = (seed >> 9) % 2, plain = c->type == TSDB_FLOAT32 && !c->nulls;
        OK(tsdbc_set_compression(cn, packed ? 1 : 0));
        atomic_store(&x->started[w], r + 1);
        bool per = kind == SK_SERIES || kind == SK_REPLACE;
        for (uint32_t s = 0; s < (per ? c->nseries : 1); s++) {
            sk_batch b;
            bool large = kind == SK_LARGE || (per && (seed >> 24) % 2);
            sk_build(c, x->ids, w, r, large, (int)(seed % 3), seed, per ? s : UINT32_MAX, &b);
            tsdb_values col = {(tsdb_type)c->type, b.v, c->nulls ? b.valid : NULL};
            const float *f = (const float *)(void *)b.v;
            if (kind == SK_REPLACE) /* synchronous: the replace has no pipelined form */
                OK(tsdbc_replace_range(cn, b.series[0], sk_ts(c, (uint32_t)w * c->shift),
                                       sk_ts(c, (uint32_t)w * c->shift + c->nts), b.ts, &col, b.n));
            else if (kind == SK_SERIES)
                OK(async ? tsdbc_insert_series_values_async(cn, b.series[0], b.ts, &col, b.n)
                         : tsdbc_insert_series_values(cn, b.series[0], b.ts, &col, b.n));
            else if (plain)
                OK(async ? tsdbc_insert_async(cn, b.series, b.ts, f, b.n) : tsdbc_insert(cn, b.series, b.ts, f, b.n));
            else
                OK(async ? tsdbc_insert_values_async(cn, b.series, b.ts, &col, b.n)
                         : tsdbc_insert_values(cn, b.series, b.ts, &col, b.n));
            sk_batch_free(&b);
        }
        atomic_fetch_add(&x->pipelined, async);
        atomic_fetch_add(&x->packed, packed);
        if (async && (seed >> 10) % 4 == 0) /* else several stay in flight */
            OK(tsdbc_wait(cn));
        if (!async || (seed >> 10) % 4 == 0)
            atomic_store(&x->acked[w], r + 1); /* a wait collects every earlier one too */
        x->last_kind[w] = kind;
    }
    OK(tsdbc_wait(cn));
    atomic_store(&x->acked[w], c->rounds);
    tsdbc_close(cn);
    atomic_fetch_sub(&x->writing, 1);
    return NULL;
}

static void *skn_reader(void *a)
{
    sknt *t = a;
    skn *x = t->x;
    const sk_cfg *c = x->c;
    tsdbc *cn = sk_connect();
    uint32_t span = sk_span(c);
    sk_seen seen;
    sk_seen_init(&seen, c);
    sk_val *row = malloc(span * sizeof *row);
    int started[SK_MAX_WRITERS], acked[SK_MAX_WRITERS];
    bool batches = !(c->kinds & SK_APPEND);
    for (uint64_t it = 0; atomic_load(&x->writing) > 0; it++) {
        int64_t prev = -1;
        for (uint32_t s = 0; s < c->nseries; s++) {
            for (int w = 0; w < c->writers; w++)
                acked[w] = atomic_load(&x->acked[w]);
            sk_collect k;
            sk_collect_begin(&k, c, row, false);
            OK(tsdbc_query_values(cn, x->ids[s], c->t0, sk_end(c), NULL, sk_collect_cb, &k));
            for (int w = 0; w < c->writers; w++)
                started[w] = atomic_load(&x->started[w]);
            int64_t id;
            int e = k.errors + sk_check_snapshot(c, s, row, acked, started, &seen, &id);
            if (s > 0 && id >= 0 && prev >= 0 && id != prev)
                atomic_fetch_add(&x->torn_across, 1);
            prev = id;
            atomic_fetch_add(&x->snapshots, 1);
            if (batches && c->shift == 0 && (it + s) % 3 == (uint64_t)t->i % 3) {
                tsdb_bucket *b;
                size_t nb;
                OK(tsdbc_query_agg(cn, x->ids[s], c->t0, sk_end(c), 0, &b, &nb));
                for (int w = 0; w < c->writers; w++)
                    started[w] = atomic_load(&x->started[w]);
                e += sk_check_agg(c, s, b, nb, started);
                free(b);
                atomic_fetch_add(&x->aggs, 1);
            }
            if (e)
                atomic_fetch_add(&x->errors, e);
        }
    }
    free(row);
    sk_seen_free(&seen);
    tsdbc_close(cn);
    return NULL;
}

static void *skn_maintenance(void *a)
{
    skn *x = ((sknt *)a)->x;
    tsdbc *cn = sk_connect();
    for (int i = 0; atomic_load(&x->writing) > 0; i++) {
        usleep(10000);
        OK(i % 10 == 9 ? tsdbc_optimize(cn) : tsdbc_flush(cn));
    }
    tsdbc_close(cn);
    return NULL;
}

static void skn_read_all(const sk_cfg *c, const tsdb_sid *ids, sk_val *st)
{
    tsdbc *cn = sk_connect();
    for (uint32_t s = 0; s < c->nseries; s++) {
        sk_collect k;
        sk_collect_begin(&k, c, st + (size_t)s * sk_span(c), false);
        OK(tsdbc_query_values(cn, ids[s], c->t0, sk_end(c), NULL, sk_collect_cb, &k));
        CHECK(k.errors == 0);
    }
    tsdbc_close(cn);
}

static void skn_same(const sk_cfg *c, const tsdb_sid *ids, const sk_val *want, const char *after)
{
    size_t nk = sk_nkeys(c);
    sk_val *st = calloc(nk, sizeof *st);
    skn_read_all(c, ids, st);
    bool same = true;
    for (size_t i = 0; i < nk; i++)
        same &= st[i].st == want[i].st && st[i].code == want[i].code;
    if (!same)
        fprintf(stderr, "  %s: the state changed after %s\n", c->name, after);
    CHECK(same);
    free(st);
}

/* One run: writers, readers, maintenance; the final state is checked and left in st. */
static void skn_run(skn *x, int k, sk_val *st)
{
    const sk_cfg *c = x->c;
    tsdbc *cn = sk_connect();
    for (uint32_t s = 0; s < c->nseries; s++) {
        char name[64];
        snprintf(name, sizeof name, "same%d.%u", k, s);
        OK(tsdbc_series_create_ex(cn, name, (tsdb_type)c->type, NULL, TSDB_SERIES_UNIQUE_TS, &x->ids[s]));
    }
    tsdbc_close(cn);
    enum { READERS = 3 };
    pthread_t th[SK_MAX_WRITERS + READERS + 1];
    sknt args[SK_MAX_WRITERS + READERS + 1];
    int n = 0;
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    atomic_store(&x->writing, c->writers);
    for (int w = 0; w < c->writers; w++, n++) {
        args[n] = (sknt){x, w};
        pthread_create(&th[n], NULL, skn_writer, &args[n]);
    }
    for (int i = 0; i < READERS; i++, n++) {
        args[n] = (sknt){x, i};
        pthread_create(&th[n], NULL, skn_reader, &args[n]);
    }
    args[n] = (sknt){x, 0};
    pthread_create(&th[n], NULL, skn_maintenance, &args[n]);
    n++;
    for (int i = 0; i < n; i++)
        pthread_join(th[i], NULL);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    CHECK(atomic_load(&x->errors) == 0);
    skn_read_all(c, x->ids, st);
    CHECK(sk_check_final(c, st, x->last_kind) == 0);
    printf("  %-28s %d connections x %d rounds (%ld pipelined, %ld packed), %u keys: %ld snapshots (%ld aggregates), "
           "%ld torn across series, %.2f s\n",
           c->name, c->writers, c->rounds, (long)x->pipelined, (long)x->packed, sk_nkeys(c), (long)x->snapshots,
           (long)x->aggs, (long)x->torn_across,
           (double)(t1.tv_sec - t0.tv_sec) + (double)(t1.tv_nsec - t0.tv_nsec) / 1e9);
}

static void test_same_keys(const char *dir)
{
    char cmd[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
    /* a write of every key once goes WAL + memtable, twice (240 rows) a part per partition */
    static const char *const args[] = {"--wal-max-batch-rows", "360", "--partition-ms", "3600000", "--workers", "8",
                                       NULL};
    pid_t srv = start_server_with(dir, args);
    const int64_t t0 = T0 + 1234;
    const unsigned batches = SK_SMALL | SK_LARGE;
    enum { NC = 6 };
    static sk_cfg c[NC];
    c[0] = (sk_cfg){"float32, same keys", 6, 1000, 3, 80, 0, t0, 97000, TSDB_FLOAT32, false, batches};
    c[1] = (sk_cfg){"int64 + nulls, same keys", 6, 1000, 3, 80, 0, t0, 97000, TSDB_INT64, true, batches};
    c[2] = (sk_cfg){"float32, shifted keys", 6, 1000, 3, 80, 20, t0, 97000, TSDB_FLOAT32, false, batches};
    c[3] = (sk_cfg){"float64 + nulls, per series", 6, 600, 3, 80, 37, t0, 97000, TSDB_FLOAT64, true,
                    batches | SK_SERIES};
    c[4] = (sk_cfg){"int64 + nulls, replaces", 5, 150, 3, 80, 23, t0, 97000, TSDB_INT64, true,
                    batches | SK_REPLACE};
    c[5] = (sk_cfg){"float32, then SIGKILL", 5, 600, 3, 80, 10, t0, 97000, TSDB_FLOAT32, false, batches};
    skn *x = calloc(NC, sizeof *x);
    sk_val *st[NC];
    for (int k = 0; k < NC; k++) {
        x[k].c = &c[k];
        st[k] = calloc(sk_nkeys(&c[k]), sizeof *st[k]);
        skn_run(&x[k], k, st[k]);
        if (k == NC - 1)
            break; /* the last one stays in the WAL for the crash below */
        tsdbc *cn = sk_connect();
        OK(tsdbc_flush(cn));
        skn_same(&c[k], x[k].ids, st[k], "a flush");
        OK(tsdbc_optimize(cn));
        skn_same(&c[k], x[k].ids, st[k], "an optimize");
        tsdbc_close(cn);
    }
    /* a crash: the memtable comes back from the WAL, next to the parts written meanwhile */
    signal_pid(srv, SIGKILL);
    int status;
    waitpid(srv, &status, 0);
    srv = start_server_with(dir, args);
    for (int k = 0; k < NC; k++)
        skn_same(&c[k], x[k].ids, st[k], "SIGKILL and a restart");
    tsdbc *cn = sk_connect();
    OK(tsdbc_optimize(cn));
    tsdbc_close(cn);
    stop_server(srv);
    srv = start_server_with(dir, args);
    for (int k = 0; k < NC; k++)
        skn_same(&c[k], x[k].ids, st[k], "an optimize, SIGTERM and a restart");
    stop_server(srv);
    for (int k = 0; k < NC; k++)
        free(st[k]);
    free(x);
    CHECK(system(cmd) == 0);
}

/* Fail-stop: a WAL write or sync fails (EIO from the crashfs shim, which
 * from then on lies about that file's syncs, as Linux may after a failed
 * writeback). The insert whose rows went through the failed call gets an I/O
 * error, the server exits with status 1 instead of acknowledging anything
 * more, and a restart has every acknowledged row. */
static void test_wal_failstop(const char *dir)
{
    char cmd[1200], mark[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && mkdir -p '%s'", dir, dir);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    snprintf(mark, sizeof mark, "%s.mark", dir);
    unlink(mark);
    eio_mark = mark;
    pid_t srv = start_server_with(dir, NULL);
    eio_mark = NULL;
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_sid id;
    OK(tsdbc_series(c, "failstop", 1, &id));
    enum { ROWS = 10 };
    int64_t ts[ROWS];
    float v[ROWS] = {0};
    uint64_t acked = 0;
    int first_error = 0, after = 0;
    for (int b = 0; b < 400; b++) {
        if (b == 50)
            signal_pid(srv, SIGUSR2); /* the next WAL write or fdatasync fails */
        for (int i = 0; i < ROWS; i++)
            ts[i] = T0 + (int64_t)(b * ROWS + i) * 1000;
        int rc = tsdbc_insert_series(c, id, ts, v, ROWS);
        if (rc == 0 && !first_error)
            acked += ROWS;
        else if (rc == 0)
            after++; /* acknowledged after a failure: what fail-stop forbids */
        else if (!first_error)
            first_error = rc;
        if (first_error && rc != 0 && b > 60)
            break;
    }
    CHECK(acked >= 50 * ROWS);
    CHECK(first_error == TSDB_ERR_IO);
    CHECK(after == 0);
    tsdbc_close(c);
    int status = 0;
    pid_t got = 0;
    for (int i = 0; i < 300 && (got = waitpid(srv, &status, WNOHANG)) == 0; i++) /* stops in about 220 ms */
        usleep(10000);
    CHECK(got == srv);
    if (got != srv) {
        signal_pid(srv, SIGKILL);
        waitpid(srv, &status, 0);
    }
    CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 1);
    CHECK(access(mark, F_OK) == 0);
    srv = start_server_with(dir, NULL);
    OK(tsdbc_connect("127.0.0.1", port, &c));
    uint64_t n = count_of(c, id);
    if (n < acked || n > acked + ROWS)
        fprintf(stderr, "after the restart %llu rows, %llu acknowledged\n", (unsigned long long)n,
                (unsigned long long)acked);
    CHECK(n >= acked && n <= acked + ROWS);
    OK(tsdbc_insert_series(c, id, ts, v, ROWS)); /* the restarted server takes writes */
    tsdbc_close(c);
    stop_server(srv);
    unlink(mark);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (!failures && system(cmd) != 0)
        failures++;
}

/* ------------------------------------------------------------ metrics endpoint */

static int mport;

static int metrics_connect(void)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)mport)};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* Sends req (n bytes) and reads until the server closes or `wait_s` passes. Returns the
 * malloc'd reply (NUL-terminated), its length in *len; NULL when the connection failed. */
static char *http_exchange(const char *req, size_t n, int wait_s, size_t *len)
{
    int fd = metrics_connect();
    if (fd < 0)
        return NULL;
    struct timeval tv = {wait_s, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    for (size_t sent = 0; sent < n;) {
        ssize_t w = send(fd, req + sent, n - sent, MSG_NOSIGNAL);
        if (w <= 0)
            break; /* the server may already have answered and closed */
        sent += (size_t)w;
    }
    size_t cap = 1 << 16, got = 0;
    char *buf = malloc(cap);
    for (;;) {
        if (got + 4096 > cap)
            buf = realloc(buf, cap *= 2);
        ssize_t r = recv(fd, buf + got, cap - got - 1, 0);
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    buf[got] = '\0';
    close(fd);
    *len = got;
    return buf;
}

#define HTTP_EXCHANGE(req, wait_s, len) http_exchange(req, sizeof(req) - 1, wait_s, len)

static int http_status(const char *reply) { return strncmp(reply, "HTTP/1.1 ", 9) == 0 ? atoi(reply + 9) : -1; }

/* One parsed sample. */
typedef struct {
    char name[96], labels[256];
    double v;
} msample;
typedef struct {
    msample *s;
    size_t n, cap;
} mset;

static bool name_char(char ch, bool first)
{
    return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == ':' || (!first && ch >= '0' && ch <= '9');
}

/* A strict reader of the text exposition format 0.0.4 (what promtool check metrics enforces for the
 * parts we emit): HELP and TYPE before the samples of a family and once each, names and labels
 * well formed, quoted label values with only \\ \" \n escapes, numeric values, histogram buckets
 * cumulative with le="+Inf" equal to _count. Fills `out`; returns false (after saying why) if not. */
static bool parse_exposition(const char *body, mset *out)
{
    struct fam {
        char name[96], type[16];
        bool help, sampled;
    } fams[128];
    size_t nf = 0;
    memset(out, 0, sizeof *out);
    const char *p = body;
    int lineno = 0;
#define BAD(...)                                           \
    do {                                                   \
        fprintf(stderr, "metrics line %d: ", lineno);      \
        fprintf(stderr, __VA_ARGS__);                      \
        fprintf(stderr, "\n");                             \
        return false;                                      \
    } while (0)
    while (*p) {
        const char *e = strchr(p, '\n');
        if (!e)
            BAD("no newline at the end");
        lineno++;
        size_t ll = (size_t)(e - p);
        char line[1024];
        if (ll >= sizeof line)
            BAD("line too long");
        memcpy(line, p, ll);
        line[ll] = '\0';
        p = e + 1;
        if (ll == 0)
            continue;
        if (line[0] == '#') {
            char kind[8], name[96], rest[600] = "";
            int k = sscanf(line, "# %7s %95s %599[^\n]", kind, name, rest);
            if (k < 2)
                continue; /* a plain comment */
            size_t i;
            for (i = 0; i < nf && strcmp(fams[i].name, name); i++)
                ;
            if (strcmp(kind, "TYPE") == 0) {
                if (i < nf && fams[i].type[0])
                    BAD("TYPE of %s twice", name);
                if (i < nf && fams[i].sampled)
                    BAD("TYPE of %s after its samples", name);
                if (k < 3 || !(strcmp(rest, "counter") == 0 || strcmp(rest, "gauge") == 0 || strcmp(rest, "histogram") == 0))
                    BAD("TYPE %s: unknown type '%s'", name, rest);
                if (i == nf) {
                    if (nf == 128)
                        BAD("too many families");
                    fams[nf++] = (struct fam){0};
                    snprintf(fams[i].name, sizeof fams[i].name, "%s", name);
                }
                snprintf(fams[i].type, sizeof fams[i].type, "%s", rest);
                if (strcmp(rest, "counter") == 0 && (strlen(name) < 6 || strcmp(name + strlen(name) - 6, "_total")))
                    BAD("counter %s does not end in _total", name);
            } else if (strcmp(kind, "HELP") == 0) {
                if (i == nf) {
                    fams[nf] = (struct fam){0};
                    snprintf(fams[nf].name, sizeof fams[nf].name, "%s", name);
                    i = nf++;
                }
                if (fams[i].help)
                    BAD("HELP of %s twice", name);
                fams[i].help = true;
            }
            continue;
        }
        /* sample: name[{labels}] value */
        msample sm = {0};
        const char *q = line;
        size_t nl = 0;
        while (name_char(*q, nl == 0) && nl < sizeof sm.name - 1)
            sm.name[nl++] = *q++;
        if (nl == 0)
            BAD("sample without a name: %s", line);
        if (*q == '{') {
            const char *lb = ++q;
            while (*q != '}') {
                size_t kl = 0;
                while (name_char(q[kl], kl == 0) && q[kl] != ':')
                    kl++;
                if (kl == 0 || q[kl] != '=' || q[kl + 1] != '"')
                    BAD("bad label in: %s", line);
                q += kl + 2;
                for (;;) {
                    if (*q == '\0')
                        BAD("unterminated label value: %s", line);
                    if (*q == '\\') {
                        if (q[1] != '\\' && q[1] != '"' && q[1] != 'n')
                            BAD("bad escape: %s", line);
                        q += 2;
                    } else if (*q == '"') {
                        q++;
                        break;
                    } else {
                        q++;
                    }
                }
                if (*q == ',')
                    q++;
                else if (*q != '}')
                    BAD("bad label list: %s", line);
            }
            size_t lablen = (size_t)(q - lb);
            if (lablen >= sizeof sm.labels)
                BAD("labels too long");
            memcpy(sm.labels, lb, lablen);
            q++;
        }
        if (*q != ' ')
            BAD("no space before the value: %s", line);
        char *endp;
        sm.v = strtod(q + 1, &endp);
        if (endp == q + 1 || *endp != '\0')
            BAD("bad value: %s", line);
        /* the family: the name itself, or a histogram's _bucket, _sum, _count */
        size_t i;
        for (i = 0; i < nf; i++) {
            size_t fl = strlen(fams[i].name);
            if (strcmp(fams[i].name, sm.name) == 0 ||
                (strcmp(fams[i].type, "histogram") == 0 && strncmp(sm.name, fams[i].name, fl) == 0 &&
                 (strcmp(sm.name + fl, "_bucket") == 0 || strcmp(sm.name + fl, "_sum") == 0 ||
                  strcmp(sm.name + fl, "_count") == 0)))
                break;
        }
        if (i == nf || !fams[i].type[0] || !fams[i].help)
            BAD("sample %s without HELP and TYPE before it", sm.name);
        fams[i].sampled = true;
        if (out->n == out->cap) {
            out->cap = out->cap ? out->cap * 2 : 256;
            out->s = realloc(out->s, out->cap * sizeof *out->s);
        }
        out->s[out->n++] = sm;
    }
    /* histograms: per label set, buckets cumulative in file order, +Inf last and equal to _count */
    for (size_t i = 0; i < out->n; i++) {
        const msample *a = &out->s[i];
        size_t nl = strlen(a->name);
        if (nl < 7 || strcmp(a->name + nl - 7, "_bucket"))
            continue;
        char base[96], series[256], inf_labels[300];
        snprintf(base, sizeof base, "%.*s", (int)nl - 7, a->name);
        const char *le = strstr(a->labels, ",le=\"");
        if (!le)
            BAD("bucket without le: %s", a->labels);
        snprintf(series, sizeof series, "%.*s", (int)(le - a->labels), a->labels);
        snprintf(inf_labels, sizeof inf_labels, "%s,le=\"+Inf\"", series);
        if (i + 1 < out->n && strcmp(out->s[i + 1].name, a->name) == 0 && strncmp(out->s[i + 1].labels, series, strlen(series)) == 0 &&
            out->s[i + 1].v < a->v)
            BAD("%s buckets decrease", base);
        if (strcmp(a->labels, inf_labels) == 0) {
            char cname[128];
            snprintf(cname, sizeof cname, "%s_count", base);
            bool found = false;
            for (size_t j = 0; j < out->n; j++)
                if (strcmp(out->s[j].name, cname) == 0 && strcmp(out->s[j].labels, series) == 0) {
                    found = true;
                    if (out->s[j].v != a->v)
                        BAD("%s{%s}: _count %g != +Inf bucket %g", base, series, out->s[j].v, a->v);
                }
            if (!found)
                BAD("%s{%s} has no _count", base, series);
        }
    }
#undef BAD
    return true;
}

/* Value of the first sample called `name` whose labels contain `lab` (NULL: any); NAN if none. */
static double mval(const mset *m, const char *name, const char *lab)
{
    for (size_t i = 0; i < m->n; i++)
        if (strcmp(m->s[i].name, name) == 0 && (!lab || strstr(m->s[i].labels, lab)))
            return m->s[i].v;
    return NAN;
}

/* Sum of the values of every sample called `name` (labels ignored). */
static double msum(const mset *m, const char *name)
{
    double t = 0;
    for (size_t i = 0; i < m->n; i++)
        if (strcmp(m->s[i].name, name) == 0)
            t += m->s[i].v;
    return t;
}

/* Scrapes /metrics and parses it; fails the test if it does not work. */
static bool scrape(mset *out)
{
    static const char req[] = "GET /metrics HTTP/1.1\r\nHost: x\r\nAccept: text/plain\r\n\r\n";
    size_t len;
    char *r = http_exchange(req, sizeof req - 1, 5, &len);
    if (!r) {
        CHECK(!"metrics port refused the connection");
        memset(out, 0, sizeof *out);
        return false;
    }
    char *body = strstr(r, "\r\n\r\n");
    bool ok = http_status(r) == 200 && body && strstr(r, "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n");
    if (ok) {
        body += 4;
        const char *cl = strstr(r, "Content-Length: ");
        ok = cl && (size_t)atol(cl + 16) == strlen(body) && parse_exposition(body, out);
    }
    if (!ok) {
        free(out->s); /* a parse that failed halfway has filled it in part */
        memset(out, 0, sizeof *out);
    }
    free(r);
    CHECK(ok);
    return ok;
}

static void mset_free(mset *m)
{
    free(m->s);
    memset(m, 0, sizeof *m);
}

/* Counters never go down between two scrapes. */
static void check_monotone(const mset *a, const mset *b)
{
    for (size_t i = 0; i < a->n; i++) {
        size_t nl = strlen(a->s[i].name);
        bool counter = (nl > 6 && strcmp(a->s[i].name + nl - 6, "_total") == 0) ||
                       (nl > 7 && strcmp(a->s[i].name + nl - 7, "_bucket") == 0) ||
                       (nl > 6 && strcmp(a->s[i].name + nl - 6, "_count") == 0) ||
                       (nl > 4 && strcmp(a->s[i].name + nl - 4, "_sum") == 0);
        if (!counter)
            continue;
        for (size_t j = 0; j < b->n; j++)
            if (strcmp(b->s[j].name, a->s[i].name) == 0 && strcmp(b->s[j].labels, a->s[i].labels) == 0) {
                if (b->s[j].v < a->s[i].v) {
                    fprintf(stderr, "%s{%s} went down: %g -> %g\n", a->s[i].name, a->s[i].labels, a->s[i].v, b->s[j].v);
                    failures++;
                }
                break;
            }
    }
}

typedef struct {
    tsdb_sid id;
    int errors;
} mjob;

enum { M_THREADS = 4, M_ROUNDS = 20, M_ROWS = 1000, M_QUERIES = 5 };

/* Every TSDB_OP_X in tsdb_protocol.h must have a tsdb_requests_total{op="x"} sample: an op added to the
 * protocol (by this or another branch) and left out of the table in metrics.c would be counted as
 * "other" and a query op would miss the latency histogram. */
static void check_ops_named(const mset *m)
{
    const char *paths[] = {"include/tsdb_protocol.h", "../include/tsdb_protocol.h", NULL};
    FILE *f = NULL;
    for (int i = 0; paths[i] && !f; i++)
        f = fopen(paths[i], "r");
    CHECK(f != NULL);
    if (!f)
        return;
    char line[256];
    int seen = 0;
    while (fgets(line, sizeof line, f)) {
        char name[64], want[64];
        int num;
        /* the request ops are the TSDB_OPS X-macro's rows: X(NAME, number, metric name) */
        if (sscanf(line, " X(%63[A-Z_], %d, %63[a-z_])", name, &num, want) != 3)
            continue;
        char lab[128];
        snprintf(lab, sizeof lab, "op=\"%s\"", want);
        double v = mval(m, "tsdb_requests_total", lab);
        CHECK(!isnan(v));
        if (isnan(v))
            fprintf(stderr, "TSDB_OP_%s = %d has no tsdb_requests_total{%s}: add it to the ops table in server/metrics.c\n",
                    name, num, lab);
        if (strncmp(want, "query_", 6) == 0) /* every query op has a latency histogram */
            CHECK(!isnan(mval(m, "tsdb_query_duration_seconds_count", lab)));
        seen++;
    }
    fclose(f);
    CHECK(seen >= 20);
}

static void *metrics_load_thread(void *arg)
{
    mjob *j = arg;
    tsdbc *c;
    if (tsdbc_connect("127.0.0.1", port, &c)) {
        j->errors++;
        return NULL;
    }
    int64_t ts[M_ROWS];
    float v[M_ROWS];
    for (int round = 0; round < M_ROUNDS; round++) {
        for (int i = 0; i < M_ROWS; i++) {
            ts[i] = T0 + (int64_t)(round * M_ROWS + i) * 1000;
            v[i] = (float)i;
        }
        if (tsdbc_insert_series(c, j->id, ts, v, M_ROWS))
            j->errors++;
        if (round % (M_ROUNDS / M_QUERIES) == 0) {
            tsdb_bucket *b;
            size_t nb;
            if (tsdbc_query_agg(c, j->id, INT64_MIN, INT64_MAX, 0, &b, &nb))
                j->errors++;
            else
                free(b);
        }
    }
    tsdb_points p;
    if (tsdbc_query_points(c, j->id, INT64_MIN, INT64_MAX, &p))
        j->errors++;
    else {
        free(p.ts);
        free(p.values);
    }
    tsdbc_close(c);
    return NULL;
}

static int64_t mono_us(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000000 + t.tv_nsec / 1000;
}

/* Slowest of n small queries on the main port, microseconds. */
static int64_t main_port_worst_us(tsdbc *c, tsdb_sid id, int n)
{
    int64_t worst = 0;
    for (int i = 0; i < n; i++) {
        int64_t t = mono_us();
        tsdb_bucket *b;
        size_t nb;
        if (tsdbc_query_agg(c, id, T0, T0 + 60000, 0, &b, &nb) == 0)
            free(b);
        else
            CHECK(!"main port query failed");
        int64_t d = mono_us() - t;
        if (d > worst)
            worst = d;
    }
    return worst;
}

/* A small write into the keys of a large write that has not published yet waits for its publish (lw_fence) and
 * holds its worker meanwhile, and the large write's worker is busy until then too. tsdbd counts both as waiting
 * (tsdb_set_write_wait_hook) and starts extra workers, so connections writing into those keys do not stop the server
 * for a query on another connection. Before, with --workers 2, the large write and one waiting small write held
 * both workers and the query waited for the publish. TSDBD_TEST_HOLD_LARGE_MS keeps the large write in flight. */
enum { FW_SMALL = 3, FW_HOLD_MS = 2000 };
typedef struct {
    tsdb_sid s;
    int64_t ts;
    int rc;
    int64_t us;
} fw_write;

static void *fw_small_main(void *arg)
{
    fw_write *w = arg;
    tsdbc *c = NULL;
    w->rc = tsdbc_connect("127.0.0.1", port, &c);
    float v = 7;
    int64_t t = mono_us();
    if (w->rc == 0)
        w->rc = tsdbc_insert_series(c, w->s, &w->ts, &v, 1);
    w->us = mono_us() - t;
    if (c)
        tsdbc_close(c);
    return NULL;
}

static void test_fence_workers(const char *dir)
{
    char cmd[700];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
    char hold[16];
    snprintf(hold, sizeof hold, "%d", FW_HOLD_MS);
    setenv("TSDBD_TEST_HOLD_LARGE_MS", hold, 1);
    static const char *const args[] = {"--wal-max-batch-rows", "360", "--workers", "2", NULL};
    pid_t srv = start_server_with(dir, args);
    unsetenv("TSDBD_TEST_HOLD_LARGE_MS");
    tsdbc *l, *q;
    OK(tsdbc_connect("127.0.0.1", port, &l));
    OK(tsdbc_connect("127.0.0.1", port, &q));
    tsdb_sid a, b;
    OK(tsdbc_series_create_ex(l, "fence_a", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &a));
    OK(tsdbc_series(l, "fence_b", 1, &b));
    int64_t tb = T0;
    float one = 1;
    OK(tsdbc_insert_series(q, b, &tb, &one, 1));
    enum { NL = 1000 }; /* large: at least --wal-max-batch-rows */
    static int64_t ts[NL];
    static float v[NL];
    for (int i = 0; i < NL; i++)
        ts[i] = T0 + i, v[i] = 1;
    int64_t began = mono_us();
    OK(tsdbc_insert_series_async(l, a, ts, v, NL));
    usleep(300000); /* the large write is in its hold */
    fw_write w[FW_SMALL];
    pthread_t th[FW_SMALL];
    for (int i = 0; i < FW_SMALL; i++) {
        w[i] = (fw_write){a, T0 + 500, -1, 0};
        CHECK(pthread_create(&th[i], NULL, fw_small_main, &w[i]) == 0);
    }
    usleep(300000); /* they wait for it, on every worker the server started with and more */
    int64_t t = mono_us();
    tsdb_points p = {0};
    int rc = tsdbc_query_points(q, b, T0, T0 + 1, &p);
    int64_t query_us = mono_us() - t, query_at = mono_us() - began;
    CHECK(rc == 0 && p.n == 1);
    tsdb_points_free(&p);
    OK(tsdbc_wait(l));
    int64_t large_us = mono_us() - began;
    for (int i = 0; i < FW_SMALL; i++) {
        pthread_join(th[i], NULL);
        CHECK(w[i].rc == 0);
    }
    /* the query answered while the large write was still in flight, and the small writes waited for it */
    if (query_at >= large_us || query_us > 500000 || large_us < FW_HOLD_MS * 1000) {
        fprintf(stderr, "fence: query took %.3f s, answered at %.3f s; the large write took %.3f s\n", query_us / 1e6,
                query_at / 1e6, large_us / 1e6);
        failures++;
    }
    for (int i = 0; i < FW_SMALL; i++)
        if (w[i].us < (FW_HOLD_MS - 800) * 1000) {
            fprintf(stderr, "fence: small write %d took %.3f s, did not wait for the large write\n", i, w[i].us / 1e6);
            failures++;
        }
    /* the small writes came after the large one and win */
    OK(tsdbc_query_points(q, a, T0 + 500, T0 + 501, &p));
    CHECK(p.n == 1 && p.values[0] == 7);
    tsdb_points_free(&p);
    tsdbc_close(l);
    tsdbc_close(q);
    stop_server(srv);
    if (!failures)
        CHECK(system(cmd) == 0);
}

static void test_metrics_buckets(void)
{
    CHECK(metrics_bucket_for(0) == 0 && metrics_bucket_for(0.0004) == 0 && metrics_bucket_for(0.0005) == 0);
    CHECK(metrics_bucket_for(0.0006) == 1 && metrics_bucket_for(0.001) == 1);
    CHECK(metrics_bucket_for(0.003) == 3 && metrics_bucket_for(0.1) == 7 && metrics_bucket_for(0.5) == 9);
    CHECK(metrics_bucket_for(1) == 10 && metrics_bucket_for(30) == 14); /* bounds are inclusive, as in Prometheus */
    CHECK(metrics_bucket_for(30.1) == 15 && metrics_bucket_for(1e9) == 15);
}

/* Unit test for per-worker TLS metric shards: verifies non-query ops skip clock_gettime, workers_busy is exact
 * while threads are active, concurrent scrapes stay monotone while ephemeral threads allocate and retire shards,
 * and exited threads fold their counters cleanly into retired totals without losing counts or leaking under LSan. */
typedef struct {
    int iters;
    pthread_barrier_t *bar_in, *bar_out;
    int bad;
} mshard_arg;

static void *mshard_worker(void *arg)
{
    mshard_arg *a = arg;
    /* pause mid-request so the main thread can scrape an exact workers_busy gauge */
    int64_t b0 = metrics_request_begin(TSDB_OP_INSERT);
    if (b0 != 0) /* non-query ops must skip clock_gettime */
        a->bad++;
    if (a->bar_in)
        pthread_barrier_wait(a->bar_in);
    if (a->bar_out)
        pthread_barrier_wait(a->bar_out);
    metrics_request_end(TSDB_OP_INSERT, b0);

    for (int i = 0; i < a->iters; i++) {
        int64_t bi = metrics_request_begin(TSDB_OP_INSERT);
        if (bi != 0)
            a->bad++;
        metrics_rows_inserted(10);
        metrics_request_end(TSDB_OP_INSERT, bi);

        int64_t bs = metrics_request_begin(TSDB_OP_SERIES);
        if (bs != 0)
            a->bad++;
        metrics_request_end(TSDB_OP_SERIES, bs);

        int64_t bq = metrics_request_begin(TSDB_OP_QUERY_LATEST);
        if (bq <= 0) /* query ops must timestamp for the latency histogram */
            a->bad++;
        metrics_request_end(TSDB_OP_QUERY_LATEST, bq);

        metrics_error(TSDB_ERR_NOTFOUND);
        metrics_login(METRICS_LOGIN_OK);
        metrics_multi_series(3);
        metrics_multi_deferred();
    }
    return NULL;
}

typedef struct {
    int waves, nw, iters;
    union { atomic_bool done; uint64_t done_word_; };
    int bad;
} mshard_churn_arg;

static void *mshard_churn_main(void *arg)
{
    mshard_churn_arg *c = arg;
    pthread_t th[16];
    mshard_arg wa[16];
    bool created[16];
    for (int w = 0; w < c->waves; w++) {
        for (int i = 0; i < c->nw; i++) {
            wa[i] = (mshard_arg){.iters = c->iters, .bar_in = NULL, .bar_out = NULL, .bad = 0};
            created[i] = pthread_create(&th[i], NULL, mshard_worker, &wa[i]) == 0;
            if (!created[i])
                c->bad++;
        }
        for (int i = 0; i < c->nw; i++) {
            if (created[i]) {
                pthread_join(th[i], NULL);
                c->bad += wa[i].bad;
            }
        }
    }
    atomic_store_explicit(&c->done, true, memory_order_release);
    return NULL;
}

static size_t mshard_workers_cb(void) { return 8; }

static void test_metrics_shards(const char *dir)
{
    char sdir[600], cmd[700];
    snprintf(sdir, sizeof sdir, "%s.mshards", dir);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", sdir);
    CHECK(system(cmd) == 0);

    tsdb_options o;
    tsdb_options_init(&o);
    o.stats = -1;
    tsdb *ldb = NULL;
    OK(tsdb_open(sdir, &o, &ldb));

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK), .sin_port = 0};
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0);
    socklen_t sl = sizeof sa;
    CHECK(getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    CHECK(listen(lfd, 16) == 0);

    metrics_enable();
    metrics_cfg mc = {.db = ldb, .listen_fd = lfd, .io = "epoll", .role = "writer", .max_conns = 100,
                      .workers = mshard_workers_cb};
    CHECK(metrics_start(&mc) == 0);
    int saved_mport = mport;
    mport = ntohs(sa.sin_port);

    enum { NW = 8, ITERS = 500, CHURN_WAVES = 6, CHURN_NW = 4, CHURN_ITERS = 200 };
    pthread_barrier_t bar_in, bar_out;
    pthread_barrier_init(&bar_in, NULL, NW + 1);
    pthread_barrier_init(&bar_out, NULL, NW + 1);
    mshard_arg wa[NW];
    pthread_t th[NW];
    for (int i = 0; i < NW; i++) {
        wa[i] = (mshard_arg){.iters = ITERS, .bar_in = &bar_in, .bar_out = &bar_out, .bad = 0};
        CHECK(pthread_create(&th[i], NULL, mshard_worker, &wa[i]) == 0);
    }

    pthread_barrier_wait(&bar_in);
    mset mid;
    CHECK(scrape(&mid));
    CHECK(mval(&mid, "tsdb_workers_busy", NULL) == NW);
    mset_free(&mid);
    pthread_barrier_wait(&bar_out);
    for (int i = 0; i < NW; i++) {
        pthread_join(th[i], NULL);
        CHECK(wa[i].bad == 0);
    }
    pthread_barrier_destroy(&bar_in);
    pthread_barrier_destroy(&bar_out);

    /* Concurrent scraping while ephemeral waves allocate shards, update counters, and exit through shard_dtor. */
    mshard_churn_arg ca = {.waves = CHURN_WAVES, .nw = CHURN_NW, .iters = CHURN_ITERS, .bad = 0};
    atomic_init(&ca.done, false);
    pthread_t spawner;
    CHECK(pthread_create(&spawner, NULL, mshard_churn_main, &ca) == 0);
    mset prev;
    CHECK(scrape(&prev));
    int live_scrapes = 0;
    do {
        mset cur;
        if (scrape(&cur)) {
            check_monotone(&prev, &cur);
            double wb = mval(&cur, "tsdb_workers_busy", NULL);
            CHECK(wb >= 0 && wb <= CHURN_NW);
            mset_free(&prev);
            prev = cur;
            live_scrapes++;
        }
    } while (!atomic_load_explicit(&ca.done, memory_order_acquire));
    mset_free(&prev);
    pthread_join(spawner, NULL);
    CHECK(ca.bad == 0);
    CHECK(live_scrapes >= 1);

    /* Exercise main-thread shard allocation so shard_atexit() runs cleanly on process exit (LSan). */
    int64_t bm = metrics_request_begin(TSDB_OP_INSERT);
    CHECK(bm == 0);
    metrics_rows_inserted(7);
    metrics_request_end(TSDB_OP_INSERT, bm);

    mset fin;
    CHECK(scrape(&fin));
    double total_threads = (double)(NW + CHURN_WAVES * CHURN_NW);
    double total_iters = (double)(NW * ITERS + CHURN_WAVES * CHURN_NW * CHURN_ITERS);
    CHECK(mval(&fin, "tsdb_workers_busy", NULL) == 0);
    CHECK(mval(&fin, "tsdb_requests_total", "op=\"insert\"") == total_iters + total_threads + 1);
    CHECK(mval(&fin, "tsdb_requests_total", "op=\"series\"") == total_iters);
    CHECK(mval(&fin, "tsdb_requests_total", "op=\"query_latest\"") == total_iters);
    CHECK(mval(&fin, "tsdb_query_duration_seconds_count", "op=\"query_latest\"") == total_iters);
    CHECK(mval(&fin, "tsdb_query_duration_seconds_sum", "op=\"query_latest\"") >= 0);
    CHECK(mval(&fin, "tsdb_inserted_rows_total", NULL) == total_iters * 10 + 7);
    CHECK(mval(&fin, "tsdb_request_errors_total", "code=\"notfound\"") == total_iters);
    CHECK(mval(&fin, "tsdb_logins_total", "result=\"ok\"") == total_iters);
    CHECK(mval(&fin, "tsdb_multi_series_total", NULL) == total_iters * 3);
    CHECK(mval(&fin, "tsdb_multi_deferred_total", NULL) == total_iters);
    mset_free(&fin);

    mport = saved_mport;
    metrics_stop();
    OK(tsdb_close(ldb));
    CHECK(system(cmd) == 0);
}

/* A query that fails after earlier frames (r8f-final3: an .ec granule whose stores went away, after 32768 rows): the
 * error's frame carried the rows still gathered and the UNAVAILABLE body after them, which the C client took as
 * corrupt (TSDB_ERR_CORRUPT, the connection broken). TSDBD_TEST_QUERY_STATUS ends a whole answer with that status. */
static int ear_raw(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    (void)ts, (void)v;
    *(size_t *)ctx += n;
    return 0;
}

static int ear_values(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts, (void)v;
    *(size_t *)ctx += n;
    return 0;
}

static void test_error_after_rows(const char *dir)
{
    char cmd[700];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
    setenv("TSDBD_TEST_QUERY_STATUS", "-11", 1); /* TSDB_ERR_UNAVAILABLE */
    pid_t srv = start_server_with(dir, NULL);
    unsetenv("TSDBD_TEST_QUERY_STATUS");
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    OK(tsdbc_set_retry(c, 0));
    tsdb_sid a;
    OK(tsdbc_series(c, "ear", 1, &a));
    enum { NR = 20000 }; /* more than one frame of rows (16384), and some left when the query ends */
    static int64_t ts[NR];
    static float v[NR];
    for (int i = 0; i < NR; i++)
        ts[i] = T0 + i, v[i] = (float)i;
    OK(tsdbc_insert_series(c, a, ts, v, NR));
    size_t got = 0;
    int rc = tsdbc_query_raw(c, a, 0, INT64_MAX / 2, ear_raw, &got);
    if (rc != TSDB_ERR_UNAVAILABLE)
        fprintf(stderr, "raw: error %d after %zu rows, want UNAVAILABLE (-11)\n", rc, got);
    CHECK(rc == TSDB_ERR_UNAVAILABLE);
    CHECK(got == 16384); /* the rows of the frames sent before the error, never those of its own frame */
    got = 0;
    rc = tsdbc_query_values(c, a, 0, INT64_MAX / 2, NULL, ear_values, &got);
    if (rc != TSDB_ERR_UNAVAILABLE)
        fprintf(stderr, "values: error %d after %zu rows, want UNAVAILABLE (-11)\n", rc, got);
    CHECK(rc == TSDB_ERR_UNAVAILABLE);
    CHECK(got == 16384);
    tsdb_sid b; /* the connection is still in step */
    OK(tsdbc_series(c, "ear", 1, &b));
    CHECK(a == b);
    tsdbc_close(c);
    stop_server(srv);
}

static void test_metrics(const char *dir)
{
    test_metrics_buckets();
    test_metrics_shards(dir);
    char cmd[1200];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    const char *extra[] = {"--metrics-port", "auto", "--metrics-bind", "127.0.0.1", NULL};
    pid_t srv = start_server_with(dir, extra);
    mport = th_mport; /* the port file names the metrics port of this server */
    CHECK(mport > 0 && mport != port);

    /* the endpoint: format, headers, the paths and methods it refuses */
    mset m0;
    scrape(&m0);
    CHECK(mval(&m0, "tsdb_build_info", "version=\"" TSDB_VERSION "\",build=\"") == 1); /* the release, then the build id */
    CHECK(strcmp(tsdb_version(), TSDB_VERSION) == 0);
    CHECK(mval(&m0, "tsdb_role_info", "role=\"writer\"") == 1);
    const char *iob = getenv("TSDBD_IO");
    if (iob && strcmp(iob, "auto") != 0 && strcmp(iob, "uring") != 0)
        CHECK(mval(&m0, "tsdb_io_backend_info", "backend=\"epoll\"") == 1);
    CHECK(mval(&m0, "tsdb_io_backend_info", NULL) == 1);
    CHECK(mval(&m0, "tsdb_workers", NULL) == 4);
    CHECK(mval(&m0, "tsdb_connections_max", NULL) == 10000);
    CHECK(mval(&m0, "tsdb_failed", NULL) == 0);
    CHECK(mval(&m0, "tsdb_rows", "volume=\"0\"") == 0);
    CHECK(mval(&m0, "tsdb_start_time_seconds", NULL) > 1e9);
    /* Standalone without a tier must omit all R15 tier metrics. */
    CHECK(isnan(mval(&m0, "tsdb_tier_bytes", NULL)));
    CHECK(isnan(mval(&m0, "tsdb_tier_settles_waiting", NULL)));
    CHECK(isnan(mval(&m0, "tsdb_tier_store_state", NULL)));
    CHECK(isnan(mval(&m0, "tsdb_volume_full", NULL)));
    check_ops_named(&m0);
    mset_free(&m0);
    size_t len;
    char *r = HTTP_EXCHANGE("GET /nothing HTTP/1.1\r\n\r\n", 5, &len);
    CHECK(r && http_status(r) == 404);
    free(r);
    r = HTTP_EXCHANGE("GET /metrics?x=1 HTTP/1.0\r\n\r\n", 5, &len);
    CHECK(r && http_status(r) == 200 && strstr(r, "tsdb_build_info"));
    free(r);
    r = HTTP_EXCHANGE("POST /metrics HTTP/1.1\r\nContent-Length: 4\r\n\r\nbody", 5, &len);
    CHECK(r && http_status(r) == 405);
    free(r);
    r = HTTP_EXCHANGE("HEAD /metrics HTTP/1.1\r\n\r\n", 5, &len);
    CHECK(r && http_status(r) == 200 && strstr(r, "Content-Length: ") && !strstr(r, "tsdb_build_info"));
    free(r);
    r = HTTP_EXCHANGE("\x01\xff\xfe garbage\r\n\r\n", 5, &len);
    CHECK(r && http_status(r) == 400);
    free(r);
    {
        char big[9000];
        memset(big, 'a', sizeof big);
        memcpy(big, "GET /metrics HTTP/1.1\r\nX: ", 26);
        r = http_exchange(big, sizeof big, 5, &len); /* a head that never ends */
        CHECK(r && http_status(r) == 431);
        free(r);
    }

    /* scraping while clients insert and query from several connections */
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    pthread_t th[M_THREADS];
    mjob jobs[M_THREADS];
    mset before, prev;
    scrape(&before);
    prev = (mset){0};
    for (int i = 0; i < M_THREADS; i++) {
        char sname[32];
        snprintf(sname, sizeof sname, "metrics.%d", i);
        OK(tsdbc_series(c, sname, 1, &jobs[i].id));
        jobs[i].errors = 0;
        pthread_create(&th[i], NULL, metrics_load_thread, &jobs[i]);
    }
    int scrapes_during = 0, saw_conns = 0, saw_busy = 0;
    /* The load is small: on a loaded or sanitized machine it can finish before the third scrape (asan, epoll, 4 CPUs,
     * ci-green), so scraping goes on after it until three answered; attempts bound the loop if none does. */
    for (int done = 0, attempts = 0; (!done || scrapes_during < 3) && attempts < 2000; attempts++) {
        mset cur;
        if (scrape(&cur)) {
            scrapes_during++;
            if (prev.s)
                check_monotone(&prev, &cur);
            saw_conns += mval(&cur, "tsdb_connections", NULL) >= 2; /* mine and the load threads' */
            saw_busy += mval(&cur, "tsdb_workers_busy", NULL) >= 1;
            CHECK(mval(&cur, "tsdb_workers_busy", NULL) <= mval(&cur, "tsdb_workers", NULL));
            mset_free(&prev);
            prev = cur;
        }
        if (scrapes_during >= 400)
            break;
        done = 1;
        for (int i = 0; i < M_THREADS; i++) {
            /* a thread is finished when its series has all its rows */
            tsdb_bucket *b;
            size_t nb;
            if (tsdbc_query_agg(c, jobs[i].id, INT64_MIN, INT64_MAX, 0, &b, &nb) == 0) {
                done &= nb == 1 && b[0].count == (uint64_t)M_ROUNDS * M_ROWS;
                free(b);
            }
        }
    }
    for (int i = 0; i < M_THREADS; i++) {
        pthread_join(th[i], NULL);
        CHECK(jobs[i].errors == 0);
    }
    CHECK(scrapes_during >= 3);
    CHECK(saw_conns >= 1);
    OK(tsdbc_flush(c));
    {   /* one request the server refuses: a counted error */
        int rfd = raw_connect();
        uint8_t short_payload[3] = {1, 2, 3};
        uint8_t rest[64];
        size_t nrest;
        uint32_t rid;
        raw_send(rfd, 7, TSDB_OP_QUERY_BUCKETS, short_payload, sizeof short_payload);
        CHECK(raw_reply(rfd, &rid, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID);
        close(rfd);
    }
    (void)saw_busy; /* busy workers are a snapshot: reported, but too fast here to rely on */

    mset after;
    scrape(&after);
    check_monotone(&before, &after);
    double rows = (double)M_THREADS * M_ROUNDS * M_ROWS;
    CHECK(mval(&after, "tsdb_inserted_rows_total", NULL) - mval(&before, "tsdb_inserted_rows_total", NULL) == rows);
    double ins = mval(&after, "tsdb_requests_total", "op=\"insert\"") + mval(&after, "tsdb_requests_total", "op=\"insert_values\"") -
                 mval(&before, "tsdb_requests_total", "op=\"insert\"") - mval(&before, "tsdb_requests_total", "op=\"insert_values\"");
    CHECK(ins == (double)M_THREADS * M_ROUNDS);
    double qcount = 0;
    for (size_t i = 0; i < after.n; i++)
        if (strcmp(after.s[i].name, "tsdb_query_duration_seconds_count") == 0)
            qcount += after.s[i].v;
    double q0 = msum(&before, "tsdb_query_duration_seconds_count");
    CHECK(qcount - q0 >= (double)M_THREADS * (M_QUERIES + 1));
    CHECK(msum(&after, "tsdb_query_duration_seconds_sum") > msum(&before, "tsdb_query_duration_seconds_sum"));
    {   /* a query of a few thousand rows takes far less than 30 s: it must not sit in the +Inf bucket,
         * and a fast one is in a bucket at or below 1 s. The workers' tsdbc_query_agg calls arrive as
         * QUERY_BUCKETS (QUERY_AGG was removed in protocol 11), as does the refused raw frame above. */
        double agg_inf = mval(&after, "tsdb_query_duration_seconds_bucket", "op=\"query_buckets\",le=\"+Inf\"");
        CHECK(agg_inf > 0);
        CHECK(mval(&after, "tsdb_query_duration_seconds_bucket", "op=\"query_buckets\",le=\"30\"") == agg_inf);
        CHECK(mval(&after, "tsdb_query_duration_seconds_bucket", "op=\"query_buckets\",le=\"1\"") == agg_inf);
        CHECK(mval(&after, "tsdb_query_duration_seconds_bucket", "op=\"query_buckets\",le=\"0.0005\"") <= agg_inf);
    }
    double inv = mval(&after, "tsdb_request_errors_total", "code=\"invalid\"") - mval(&before, "tsdb_request_errors_total", "code=\"invalid\"");
    CHECK(inv == 1);
    if (inv != 1)
        fprintf(stderr, "invalid errors: %g\n", inv);
    CHECK(mval(&after, "tsdb_connections_accepted_total", NULL) - mval(&before, "tsdb_connections_accepted_total", NULL) >= M_THREADS);
    CHECK(mval(&after, "tsdb_rows", "volume=\"0\"") == rows); /* flushed: all in parts */
    CHECK(mval(&after, "tsdb_memtable_rows", "volume=\"0\"") == 0);
    CHECK(mval(&after, "tsdb_parts", "volume=\"0\"") >= 1);
    CHECK(mval(&after, "tsdb_partitions", "volume=\"0\"") >= 1);
    CHECK(mval(&after, "tsdb_granules", "volume=\"0\"") >= 1);
    CHECK(mval(&after, "tsdb_disk_bytes", "volume=\"0\"") > 0);
    double wal_b = mval(&after, "tsdb_wal_bytes_total", "volume=\"0\"");
    CHECK(wal_b > 0 && wal_b < rows * 10); /* 1000-row batches use compressed columnar WAL_KIND_COL */
    CHECK(mval(&after, "tsdb_failed", "volume=\"0\"") == 0);
    CHECK(mval(&after, "tsdb_metrics_scrapes_total", NULL) >= scrapes_during);
    CHECK(isnan(mval(&after, "tsdb_follow_refresh_age_seconds", NULL))); /* a writer has no lag */
    mset_free(&before);
    mset_free(&prev);

    /* a client that went away is no longer a connection */
    tsdb_stats dummy;
    OK(tsdbc_stats(c, &dummy));
    tsdbc_close(c);
    double conns = 1;
    for (int i = 0; i < 100 && conns != 0; i++) {
        mset m;
        scrape(&m);
        conns = mval(&m, "tsdb_connections", NULL);
        mset_free(&m);
        if (conns != 0)
            usleep(20000);
    }
    CHECK(conns == 0);
    mset_free(&after);

    /* Hostile scrapers: connections that start a request and never end it, one that sends a byte
     * every 100 ms, and a crowd of silent ones. The main port is as fast as without them and a
     * real scrape still works, even with every slot taken. */
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_sid sid;
    OK(tsdbc_series(c, "metrics.0", 0, &sid));
    int64_t base_worst = main_port_worst_us(c, sid, 300);
    enum { SLOW = 30, SILENT = 100 };
    int slow[SLOW + SILENT];
    for (int i = 0; i < SLOW + SILENT; i++) {
        slow[i] = metrics_connect();
        CHECK(slow[i] >= 0);
        if (i < SLOW && slow[i] >= 0)
            CHECK(send(slow[i], "GET /metrics HTTP/1.1\r\nHost: x\r\n", 32, MSG_NOSIGNAL) == 32);
    }
    int drip = metrics_connect();
    int64_t t_start = mono_us();
    int dripped = 0;
    int64_t worst = 0;
    mset m;
    while (mono_us() - t_start < 1500000) {
        if (drip >= 0 && send(drip, "G", 1, MSG_NOSIGNAL) == 1)
            dripped++;
        int64_t w = main_port_worst_us(c, sid, 20);
        if (w > worst)
            worst = w;
        usleep(100000);
    }
    CHECK(dripped >= 5);
    CHECK(worst < 500000 || worst < 20 * base_worst); /* no stall: a query takes microseconds, allow a noisy machine */
    int64_t t0s = mono_us();
    CHECK(scrape(&m));
    CHECK(mono_us() - t0s < 1000000); /* served at once, not after the idle ones time out */
    CHECK(mval(&m, "tsdb_metrics_rejected_total", NULL) >= 1); /* the crowd pushed out the oldest */
    mset_free(&m);
    /* those that never finished are closed by the server, without a reply, within the deadline */
    int closed = 0;
    for (int i = 0; i < SLOW + SILENT; i++) {
        if (slow[i] < 0)
            continue;
        struct timeval tv = {4, 0};
        setsockopt(slow[i], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        char b1[64];
        ssize_t rr = recv(slow[i], b1, sizeof b1, 0);
        closed += rr == 0 || (rr < 0 && errno == ECONNRESET);
    }
    CHECK(closed == SLOW + SILENT);
    if (drip >= 0) {
        char b1[64];
        struct timeval tv = {4, 0};
        setsockopt(drip, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        CHECK(recv(drip, b1, sizeof b1, 0) <= 0);
    }
    for (int i = 0; i < SLOW + SILENT; i++)
        if (slow[i] >= 0)
            close(slow[i]);
    if (drip >= 0)
        close(drip);
    CHECK(main_port_worst_us(c, sid, 10) < 500000);
    CHECK(scrape(&m));
    mset_free(&m);

    /* Stopping the server with a half-finished scrape connection open is as quick as ever. */
    int hang = metrics_connect();
    if (hang >= 0)
        CHECK(send(hang, "GET /met", 8, MSG_NOSIGNAL) == 8);
    tsdbc_close(c);
    int64_t ts0 = mono_us();
    stop_server(srv);
    CHECK(mono_us() - ts0 < 3000000);
    if (hang >= 0)
        close(hang);
    CHECK(metrics_connect() < 0); /* the port is closed with the server */

    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (!failures && system(cmd) != 0)
        failures++;
}

/* The parts of the metrics that need their own server: the connection limit, a volume path that needs
 * label escaping, error codes other than "invalid", merges. */
static void test_metrics_more(const char *dir)
{
    char cmd[2400], vol[1100];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    const char *extra[] = {"--metrics-port", "auto", "--metrics-bind", "127.0.0.1", "--max-connections", "6", NULL};
    pid_t srv = start_server_with(dir, extra);
    mport = th_mport;
    CHECK(mport > 0 && mport != port);
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));

    /* a bad or unavailable --metrics-port is an error at startup, not a silent gap in monitoring */
    {
        const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
        const char *bad[] = {"abc", "12x", "0", "70000", "-1", ""};
        for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
            snprintf(cmd, sizeof cmd, "'%s' --dir '%s.bad' --port 0 --metrics-port '%s' >/dev/null 2>&1", bin, dir,
                     bad[i]);
            int st = system(cmd);
            CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 2);
        }
        snprintf(cmd, sizeof cmd, "'%s' --dir '%s.bad' --no-auth --port 0 --metrics-port %d >/dev/null 2>&1", bin, dir,
                 mport); /* the port the running server holds */
        int st = system(cmd);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 1);
        snprintf(cmd, sizeof cmd, "rm -rf '%s.bad'", dir);
        if (system(cmd) != 0)
            failures++;
    }

    /* a volume whose directory name has a double quote and a backslash: the label must be escaped
     * (Prometheus drops a whole scrape with a malformed line) */
    snprintf(vol, sizeof vol, "%s.vol\"q\\z", dir);
    uint32_t vid;
    tsdb_sid sid;
    OK(tsdb_volume_add_dir(dir, vol, &vid)); /* tsdb-cli volume add, while the server runs */
    OK(tsdbc_series_at(c, "weird", vol, &sid));
    OK(tsdbc_series(c, "plain", 1, &sid));
    {
        mset m;
        CHECK(scrape(&m)); /* the strict parser rejects an unescaped quote */
        CHECK(mval(&m, "tsdb_rows", "volume=\"1\"") == 0);
        bool escaped = false;
        for (size_t i = 0; i < m.n; i++)
            escaped |= strcmp(m.s[i].name, "tsdb_rows") == 0 && strstr(m.s[i].labels, ".vol\\\"q\\\\z\"") != NULL;
        CHECK(escaped);
        mset_free(&m);
    }

    /* merges: several parts in a partition, then optimize */
    for (int k = 0; k < 4; k++) {
        int64_t ts[100];
        float v[100];
        for (int i = 0; i < 100; i++) {
            ts[i] = 1700000000000 + (int64_t)(k * 100 + i) * 1000;
            v[i] = (float)i;
        }
        OK(tsdbc_insert_series(c, sid, ts, v, 100));
        OK(tsdbc_flush(c));
    }
    OK(tsdbc_optimize(c)); /* (the background merger may have started on its own: only the end state is certain) */
    {
        mset m;
        CHECK(scrape(&m));
        CHECK(mval(&m, "tsdb_merges_total", "volume=\"0\"") >= 1);
        CHECK(mval(&m, "tsdb_merged_rows_total", "volume=\"0\"") >= 400);
        CHECK(mval(&m, "tsdb_parts", "volume=\"0\"") == 1);
        mset_free(&m);
    }

    /* error codes: an unknown series and too many buckets, each counted under its own name */
    {
        mset b4;
        scrape(&b4);
        tsdb_bucket *bk;
        size_t nb;
        tsdb_sid nid;
        int rc1 = tsdbc_series(c, "no such series", 0, &nid);
        CHECK(rc1 == TSDB_ERR_NOTFOUND);
        /* data 200 000 s apart, 1 ms buckets: over the limit of 4 Mi buckets */
        int64_t far_ts[2] = {1800000000000, 1800000000000 + 200000000};
        float far_v[2] = {1, 2};
        OK(tsdbc_insert_series(c, sid, far_ts, far_v, 2));
        int rc2 = tsdbc_query_agg(c, sid, 0, INT64_MAX / 2, 1, &bk, &nb);
        CHECK(rc2 == TSDB_ERR_TOO_MANY_BUCKETS);
        mset af;
        scrape(&af);
        double all = 0;
        for (size_t i = 0; i < af.n; i++)
            if (strcmp(af.s[i].name, "tsdb_request_errors_total") == 0)
                all += af.s[i].v;
        for (size_t i = 0; i < b4.n; i++)
            if (strcmp(b4.s[i].name, "tsdb_request_errors_total") == 0)
                all -= b4.s[i].v;
        CHECK(all == 2);
        CHECK(mval(&af, "tsdb_request_errors_total", "code=\"too_many_buckets\"") -
                  mval(&b4, "tsdb_request_errors_total", "code=\"too_many_buckets\"") == 1);
        CHECK(mval(&af, "tsdb_request_errors_total", "code=\"notfound\"") -
                  mval(&b4, "tsdb_request_errors_total", "code=\"notfound\"") == 1);
        mset_free(&b4);
        mset_free(&af);
    }

    /* the connection limit: connections over --max-connections are closed and counted */
    int extra_fd[12];
    for (int i = 0; i < 12; i++) {
        extra_fd[i] = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
        inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
        CHECK(connect(extra_fd[i], (struct sockaddr *)&sa, sizeof sa) == 0);
    }
    double rej = 0;
    for (int i = 0; i < 100 && rej < 6; i++) { /* 12 more than the 5 free slots: at least 6 are turned away */
        mset m;
        scrape(&m);
        rej = mval(&m, "tsdb_connections_rejected_total", NULL);
        CHECK(mval(&m, "tsdb_connections", NULL) <= 6);
        mset_free(&m);
        if (rej < 6)
            usleep(20000);
    }
    CHECK(rej >= 6);
    for (int i = 0; i < 12; i++)
        close(extra_fd[i]);

    /* scrapers that do not read their reply delay nobody: the metrics thread sends as the socket takes it
     * (it used to wait up to a second per such client, in the one thread that serves every scraper) */
    {
        char name[64], svol[1100];
        size_t len = 0;
        /* a reply far larger than a small socket buffer takes; its size per volume depends on the length of the
         * scratch directory's path, so add volumes until it is (48 were enough under /tmp/claude-1000/x, not /tmp) */
        for (int v = 0; v < 400 && len <= 150000; v++) {
            snprintf(svol, sizeof svol, "%s.slow%03d.%0120d", dir, v, 0);
            snprintf(name, sizeof name, "slow%d", v);
            uint32_t vnum;
            OK(tsdb_volume_add_dir(dir, svol, &vnum)); /* tsdbd adds no volume for a client */
            OK(tsdbc_series_at(c, name, svol, &sid));
            if (v % 16 == 15) {
                char *r = HTTP_EXCHANGE("GET /metrics HTTP/1.1\r\n\r\n", 5, &len);
                CHECK(r);
                free(r);
            }
        }
        CHECK(len > 150000);
        int stuck[3];
        for (int i = 0; i < 3; i++) {
            stuck[i] = socket(AF_INET, SOCK_STREAM, 0);
            int one = 1, mss = 536;
            setsockopt(stuck[i], SOL_SOCKET, SO_RCVBUF, &one, sizeof one);
            setsockopt(stuck[i], IPPROTO_TCP, TCP_MAXSEG, &mss, sizeof mss);
            struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)mport)};
            inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
            CHECK(connect(stuck[i], (struct sockaddr *)&sa, sizeof sa) == 0);
            static const char req[] = "GET /metrics HTTP/1.1\r\n\r\n";
            CHECK(send(stuck[i], req, sizeof req - 1, MSG_NOSIGNAL) == (ssize_t)(sizeof req - 1));
        }
        usleep(50000);
        int64_t t0 = mono_us();
        mset m;
        CHECK(scrape(&m));
        int64_t took = mono_us() - t0;
        mset_free(&m);
        if (took > 500000)
            fprintf(stderr, "metrics: a scrape behind 3 clients that do not read took %lld ms\n", (long long)took / 1000);
        CHECK(took < 500000);
        /* a client that does not read its reply holds its slot for SEND_BUDGET_MS (1 s), then the reply is
         * dropped: reading now gets the part the kernel took and the end, not the whole reply */
        usleep(1500000);
        struct timeval tv = {5, 0};
        setsockopt(stuck[0], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        size_t cap = len * 2 + 65536, got = 0;
        char *all = malloc(cap + 1);
        for (ssize_t r; got < cap && (r = read(stuck[0], all + got, cap - got)) > 0;)
            got += (size_t)r;
        all[got] = 0;
        char *body = strstr(all, "\r\n\r\n"), *cl = strstr(all, "Content-Length: ");
        CHECK(body && cl);
        if (body && cl) {
            size_t blen = got - (size_t)(body + 4 - all);
            (void)blen;
#ifndef __APPLE__ /* macOS's loopback buffers hold the whole reply, so the dropped part cannot be seen */
            if (blen >= (size_t)atol(cl + 16))
                fprintf(stderr, "metrics: a client that did not read for 1.5 s still got all %zu bytes\n", blen);
            CHECK(blen < (size_t)atol(cl + 16));
#endif
        }
        free(all);
        for (int i = 0; i < 3; i++)
            close(stuck[i]);
    }
    tsdbc_close(c);
    stop_server(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s' '%s'.slow*", dir, vol, dir);
    if (!failures && system(cmd) != 0)
        failures++;
}

/* tsdb_request_memory_bytes of the server whose metrics port is mport; -1 if the scrape failed. */
static double request_memory(void)
{
    mset m;
    if (!scrape(&m))
        return -1;
    double v = mval(&m, "tsdb_request_memory_bytes", NULL);
    mset_free(&m);
    return v;
}

/* Waits up to 20 s for tsdb_request_memory_bytes to fall below `lim`; returns the last value. A connection closed
 * with requests queued is freed only once its worker has run through them, so the next check would see them. */
static double request_memory_below(double lim)
{
    double v = request_memory();
    for (int i = 0; i < 2000 && (v < 0 || v >= lim); i++) {
        usleep(10000);
        v = request_memory();
    }
    return v;
}

/* Sends `fr` (`total` bytes, repeated) without blocking until the server stops taking it for a second or `cap`
 * bytes went; returns the bytes sent. */
static size_t send_until_stalled(int fd, const uint8_t *fr, size_t total, size_t cap)
{
    int fl = fcntl(fd, F_GETFL);
    fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    size_t sent = 0;
    int64_t quiet = mono_us();
    while (sent < cap && mono_us() - quiet < 1000000) {
        ssize_t w = send(fd, fr + sent % total, total - sent % total, MSG_NOSIGNAL);
        if (w > 0) {
            sent += (size_t)w;
            quiet = mono_us();
        } else {
            usleep(1000);
        }
    }
    fcntl(fd, F_SETFL, fl);
    return sent;
}

/* An INSERT frame of n rows (1 MB for 87000) into series s, all at time 0. */
static uint8_t *insert_frame(tsdb_sid s, uint32_t n, uint32_t id, size_t *total)
{
    size_t len = 16 + (size_t)n * 12;
    uint8_t *fr = calloc(9 + len, 1);
    uint32_t flen = (uint32_t)len + 5;
    memcpy(fr, &flen, 4);
    memcpy(fr + 4, &id, 4);
    fr[8] = TSDB_OP_INSERT;
    memcpy(fr + 9, &n, 4);
    memcpy(fr + 17, &s, 8);
    *total = 9 + len;
    return fr;
}

/* What a client can make the server hold or answer is bounded: the size of a reply, of a packed insert, the
 * memory of requests across connections, the time a frame may take to arrive; and bad flags stop the start. */
static void test_hostile(const char *dir)
{
    char cmd[2400];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s.bad'", dir, dir);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";

    /* bad numeric flags: exit 2 at once (the port used to wrap: 70000 bound 4464). KILL on timeout and no huge
         * worker counts: a server that takes the flag starts that many threads and ignores TERM while it does
         * (on the old code, --workers 100000 held 70,000 threads until the user's task limit stopped every fork) */
    {
        static const char *const bad[] = {"--port 70000", "--port -1", "--port 12x", "--workers 0", "--workers 4097",
                                          "--max-connections 0", "--max-connections -1", "--refresh-ms -5",
                                          "--wal-sync-ms -5", "--frame-timeout 0", "--max-request-memory 0",
                                          "--send-timeout abc", "--partition-ms 99999999999999999999"};
        for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
            snprintf(cmd, sizeof cmd, TIMEOUT_KILL_CMD(10) " '%s' --dir '%s.bad' %s >/dev/null 2>&1", bin, dir, bad[i]);
            int st = system(cmd);
            if (!(WIFEXITED(st) && WEXITSTATUS(st) == 2))
                fprintf(stderr, "tsdbd %s: status %d, not 2\n", bad[i], WIFEXITED(st) ? WEXITSTATUS(st) : -1);
            CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 2);
        }
    }

    /* --port-file: a link planted at the temporary name another user could predict (FILE.tmp.<pid>) is not
     * followed; its target is left alone */
    {
        char pf[1200], tmp[1300], target[1200];
        snprintf(pf, sizeof pf, "%s.bad.port", dir);
        snprintf(target, sizeof target, "%s.bad.target", dir);
        FILE *f = fopen(target, "w");
        CHECK(f && fputs("precious\n", f) >= 0 && fclose(f) == 0);
        char follow[64];
        th_follow_me(follow, sizeof follow);
        pid_t pid = fork();
        if (pid == 0) {
            snprintf(tmp, sizeof tmp, "%s.tmp.%d", pf, (int)getpid());
            if (symlink(target, tmp) != 0)
                _exit(126);
            execl(bin, "tsdbd", "--dir", dir, "--port", "0", "--port-file", pf, "--no-fsync", "--no-auth", follow,
                  (char *)NULL);
            _exit(127);
        }
        int p = th_await(pf, pid, 30000);
        if (p <= 0)
            fputs(th_why, stderr);
        CHECK(p > 0);
        char got[64] = "";
        f = fopen(target, "r");
        CHECK(f && fgets(got, sizeof got, f));
        if (f)
            fclose(f);
        CHECK(strcmp(got, "precious\n") == 0);
        signal_pid(pid, SIGTERM);
        waitpid(pid, NULL, 0);
        snprintf(tmp, sizeof tmp, "%s.tmp.%d", pf, (int)pid);
        unlink(tmp);
        unlink(pf);
        unlink(target);
    }

    const char *extra[] = {"--frame-timeout", "2", "--max-request-memory", "1", "--send-timeout", "5",
                           "--metrics-port", "auto", "--metrics-bind", "127.0.0.1", NULL};
    pid_t srv = start_server_with(dir, extra);
    mport = th_mport;
    CHECK(mport > 0);
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_sid s;
    OK(tsdbc_series(c, "hostile", 1, &s));

    {
        int64_t ts[2] = {0, 5000000};
        float v[2] = {1, 2};
        tsdb_sid ss[2] = {s, s};
        OK(tsdbc_insert(c, ss, ts, v, 2));
    }
    tsdb_sid big;
    size_t nbig = 4500000;
    OK(tsdbc_series(c, "hostile.big", 1, &big));
    {
        int64_t *ts = malloc(nbig * 8);
        float *v = malloc(nbig * 4);
        tsdb_sid *ss = malloc(nbig * sizeof *ss);
        for (size_t i = 0; i < nbig; i++) {
            ts[i] = (int64_t)i;
            v[i] = (float)i;
            ss[i] = big;
        }
        OK(tsdbc_insert(c, ss, ts, v, nbig));
        free(ts);
        free(v);
        free(ss);
    }

    /* a reply larger than a frame is TOO_MANY_BUCKETS (4.5 million buckets of 64 bytes made a 288 MB frame,
     * which clients refuse; 64 million wrapped the 32-bit length); 4.5 million are now over the engine's
     * limit of 4 Mi buckets as well */
    {
        tsdb_bucket *b = NULL;
        size_t nb = 0;
        CHECK(tsdbc_query_agg(c, big, 0, (int64_t)nbig, 1, &b, &nb) == TSDB_ERR_TOO_MANY_BUCKETS);
        free(b);
        CHECK(count_of(c, big) == nbig); /* the connection still works */
    }

    /* a packed insert whose rows would not fit a frame unpacked: refused before anything is allocated
     * (23 million float32 rows, 276 MB unpacked, from 115 MB of zeros, a few kilobytes compressed) */
    {
        uint32_t n = 23000000, raw_len = n * 5;
        uint8_t *zeros = calloc(raw_len, 1);
        size_t zcap = ZSTD_compressBound(raw_len);
        uint8_t *pl = malloc(TSDB_VALUES_HEADER + 4 + zcap);
        CHECK(zeros && pl);
        memset(pl, 0, TSDB_VALUES_HEADER);
        memcpy(pl, &n, 4);
        pl[4] = TSDB_FLOAT32;
        pl[5] = TSDB_PACKED;
        memcpy(pl + 8, &s, 8);
        memcpy(pl + TSDB_VALUES_HEADER, &raw_len, 4);
        size_t z = ZSTD_compress(pl + TSDB_VALUES_HEADER + 4, zcap, zeros, raw_len, 1);
        CHECK(!ZSTD_isError(z) && z < 100000);
        int fd = raw_connect();
        raw_send(fd, 7, TSDB_OP_INSERT_VALUES, pl, (uint32_t)(TSDB_VALUES_HEADER + 4 + z));
        uint32_t id = 0;
        uint8_t rest[64];
        size_t nrest;
        CHECK(raw_reply(fd, &id, rest, sizeof rest, &nrest) == TSDB_ERR_INVALID && id == 7);
        close(fd);
        free(zeros);
        free(pl);
        CHECK(count_of(c, s) == 2);
    }

    /* a frame started and not completed within --frame-timeout: the connection is closed */
    {
        int fd = raw_connect();
        uint8_t h[12] = {100, 0, 0, 0, 1, 0, 0, 0, TSDB_OP_INSERT, 0, 0, 0}; /* 9 of 104 bytes */
        CHECK(write(fd, h, sizeof h) == (ssize_t)sizeof h);
        struct timeval tv = {8, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        int64_t t0 = mono_us();
        char x;
        ssize_t r = read(fd, &x, 1);
        int64_t took = mono_us() - t0;
        CHECK(r == 0 && took > 1900000 && took < 5000000);
        close(fd);
    }

    /* the deadline is the frame's, not the last byte's: one byte every quarter second does not keep it open */
    {
        int fd = raw_connect();
        uint8_t h[12] = {100, 0, 0, 0, 1, 0, 0, 0, TSDB_OP_INSERT, 0, 0, 0};
        CHECK(write(fd, h, sizeof h) == (ssize_t)sizeof h);
        int64_t t0 = mono_us();
        bool closed = false;
        for (int i = 0; i < 40 && !closed; i++) { /* 92 more bytes would complete it: never */
            struct pollfd pf = {.fd = fd, .events = POLLIN};
            char x;
            if (poll(&pf, 1, 250) == 1)
                closed = read(fd, &x, 1) <= 0;
            else
                closed = send(fd, "", 1, MSG_NOSIGNAL) != 1;
        }
        int64_t took = mono_us() - t0;
        if (!closed || took >= 5000000)
            fprintf(stderr, "hostile: a frame trickled for %lld ms, closed %d\n", (long long)took / 1000, closed);
        CHECK(closed && took < 5000000);
        close(fd);
    }

    /* request memory across connections (1 MB here): while one connection holds a large frame half received,
     * another's 2 MB insert waits, and runs once that memory is freed */
    uint64_t rows_s = 2;
    for (int round = 0; round < 2; round++) {
        static const uint32_t a_flen[2] = {64u << 20, 250000}; /* the second fits the old 256 KB uncounted buffer */
        static const size_t a_sent[2] = {4096, 200000};
        int a = raw_connect(), b = raw_connect();
#ifdef __APPLE__ /* loopback buffers there are small: without room for the 2 MB insert the write below waits for the
                  * server, which is parked, until the frame timeout closes a */
        int big = 4 << 20;
        setsockopt(b, SOL_SOCKET, SO_SNDBUF, &big, sizeof big);
#endif
        uint8_t *h = calloc(9 + a_sent[round], 1);
        memcpy(h, &a_flen[round], 4);
        h[8] = TSDB_OP_INSERT;
        CHECK(write(a, h, 9 + a_sent[round]) == (ssize_t)(9 + a_sent[round]));
        free(h);
        usleep(100000);
        uint32_t n = 170000; /* 2 MB */
        size_t len = 16 + (size_t)n * 12;
        uint8_t *pl = calloc(len, 1);
        memcpy(pl, &n, 4);
        memcpy(pl + 8, &s, 8);
        for (uint32_t i = 0; i < n; i++) {
            int64_t t = 10000000 + round * 1000000 + i;
            memcpy(pl + 16 + (size_t)i * 8, &t, 8);
        }
        raw_send(b, 9, TSDB_OP_INSERT, pl, (uint32_t)len);
        free(pl);
        struct pollfd pf = {.fd = b, .events = POLLIN};
        if (poll(&pf, 1, 500) != 0)
            fprintf(stderr, "hostile: an insert ran while a %u-byte frame held the request memory\n", a_flen[round]);
        CHECK(poll(&pf, 1, 0) == 0); /* not answered while a holds the memory */
        close(a);
        uint32_t id = 0;
        uint8_t rest[64];
        size_t nrest;
        CHECK(raw_reply(b, &id, rest, sizeof rest, &nrest) == 0 && id == 9);
        close(b);
        rows_s += n;
        CHECK(count_of(c, s) == rows_s);
    }

    /* a connection parked for memory gets the whole frame deadline once it is read again: here b waits for a,
     * whose frame (holding the memory) times out, and only then sends the rest of its own, more than
     * --frame-timeout after b began it */
    {
        int a = raw_connect(), b = raw_connect();
        uint8_t h[9 + 4096] = {0};
        uint32_t flen = 64u << 20;
        memcpy(h, &flen, 4);
        h[8] = TSDB_OP_INSERT;
        CHECK(write(a, h, sizeof h) == (ssize_t)sizeof h);
        usleep(100000);
        uint32_t n = 170000;
        size_t total;
        uint8_t *fr = insert_frame(s, n, 11, &total);
        for (uint32_t i = 0; i < n; i++) {
            int64_t t = 20000000 + i;
            memcpy(fr + 25 + (size_t)i * 8, &t, 8); /* the timestamps after the 16-byte header */
        }
        CHECK(write(b, fr, total / 2) == (ssize_t)(total / 2));
        struct timeval tv = {8, 0};
        setsockopt(a, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        char x;
        CHECK(read(a, &x, 1) == 0); /* a's deadline */
        usleep(1500000);
        CHECK(write(b, fr + total / 2, total - total / 2) == (ssize_t)(total - total / 2));
        uint32_t id = 0;
        uint8_t rest[64];
        size_t nrest;
        int32_t st = raw_reply(b, &id, rest, sizeof rest, &nrest);
        if (st != 0)
            fprintf(stderr, "hostile: a frame parked for memory was closed by the deadline (%d)\n", st);
        CHECK(st == 0 && id == 11);
        free(fr);
        close(a);
        close(b);
        rows_s += n;
        CHECK(count_of(c, s) == rows_s);
    }

    /* over --max-request-memory, a connection with requests waiting is read no further (well before PIPE_CAP),
     * also when its frames are small enough to need no buffer of their own */
    {
        int fd = raw_connect();
        uint8_t q[24] = {0};
        int64_t end = (int64_t)nbig;
        memcpy(q, &big, 8);
        memcpy(q + 16, &end, 8);
        raw_send(fd, 1, TSDB_OP_QUERY_RAW, q, sizeof q); /* about 54 MB of reply, not read */
        size_t total;
        uint8_t *fr = insert_frame(s, 4000, 2, &total); /* 48 KB: frames over 64 KB wait for the limit anyway */
        send_until_stalled(fd, fr, total, (size_t)100 << 20);
        double held = request_memory();
        if (held >= 3.0 * (1 << 20))
            fprintf(stderr, "hostile: %.0f bytes of requests held over a 1 MB limit\n", held);
        CHECK(held >= 0 && held < 3.0 * (1 << 20));
        free(fr);
        close(fd);
    }

    /* the same database under the default limit (an eighth of the RAM): what stops a connection now is PIPE_CAP */
    tsdbc_close(c);
    stop_server(srv);
    const char *extra2[] = {"--metrics-port", "auto", "--metrics-bind", "127.0.0.1", NULL};
    srv = start_server_with(dir, extra2);
    mport = th_mport;
    OK(tsdbc_connect("127.0.0.1", port, &c));

    /* frames without a payload (9 bytes) count too: a client that sends them and reads nothing used to make the
     * server hold 1.6 GB for 180 MB sent */
    {
        int fd = raw_connect();
        uint8_t fr[9 * 7000];
        for (int i = 0; i < 7000; i++) {
            uint32_t flen = 5, id = (uint32_t)i;
            memcpy(fr + 9 * i, &flen, 4);
            memcpy(fr + 9 * i + 4, &id, 4);
            fr[9 * i + 8] = TSDB_OP_LAST_STATS;
        }
        size_t sent = send_until_stalled(fd, fr, sizeof fr, (size_t)100 << 20);
        double held = request_memory();
        if (sent >= ((size_t)48 << 20) || held >= 8.0 * (1 << 20))
            fprintf(stderr, "hostile: %zu MB of empty frames sent, %.0f bytes held\n", sent >> 20, held);
        CHECK(sent < ((size_t)48 << 20) && held >= 0 && held < 8.0 * (1 << 20));
        close(fd);
    }

    /* requests pile up on one connection only to PIPE_CAP: while its worker waits on a large reply nobody
     * reads, the server stops reading the inserts the client keeps sending; once the reply is read, it reads and
     * answers all of them */
    {
        int fd = raw_connect();
        uint8_t q[24] = {0};
        int64_t end = (int64_t)nbig;
        memcpy(q, &big, 8);
        memcpy(q + 16, &end, 8);
        /* the empty frames of the connection before, up to 4 MB, may still be held: they would count here */
        double before = request_memory_below(256 << 10);
        CHECK(before >= 0 && before < (256 << 10));
        raw_send(fd, 1, TSDB_OP_QUERY_RAW, q, sizeof q); /* about 54 MB of reply, not read */
        size_t total;
        uint8_t *fr = insert_frame(s, 87000, 2, &total);
        size_t sent = send_until_stalled(fd, fr, total, (size_t)100 << 20);
        double held = request_memory();
        if (sent >= ((size_t)48 << 20) || held >= 8.0 * (1 << 20))
            fprintf(stderr, "hostile: the server took %zu MB of requests behind an unread reply, holds %.0f bytes\n",
                    sent >> 20, held);
        CHECK(sent < ((size_t)48 << 20) && held >= 0 && held < 8.0 * (1 << 20));
        shutdown(fd, SHUT_WR); /* the last frame, likely partial, is dropped at the end of the stream */
        struct timeval tv = {20, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        size_t want = sent / total, got = 0;
        uint8_t hdr[13], junk[65536];
        while (got < want && read_full(fd, hdr, 13)) {
            uint32_t flen, id;
            int32_t st;
            memcpy(&flen, hdr, 4);
            memcpy(&id, hdr + 4, 4);
            memcpy(&st, hdr + 9, 4);
            size_t left = flen - 9;
            bool ok = true;
            while (left && ok) {
                size_t k = left < sizeof junk ? left : sizeof junk;
                ok = read_full(fd, junk, k);
                left -= k;
            }
            if (!ok)
                break;
            if (id == 2) {
                CHECK(st == 0);
                got++;
            }
        }
        if (got != want)
            fprintf(stderr, "hostile: %zu of %zu inserts answered after the reply was read\n", got, want);
        CHECK(got == want && want > 0);
        free(fr);
        close(fd);
    }

    tsdbc_close(c);
    stop_server(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s.bad'", dir, dir);
    if (!failures && system(cmd) != 0)
        failures++;
}

/* ---- QUERY_LATEST (protocol 14) ---- */

/* A QUERY_LATEST payload: header, optional ends, ids. */
static uint8_t *latest_payload(uint8_t flags, uint8_t pad, uint32_t n, int64_t end, const int64_t *ends,
                               const uint64_t *ids, size_t idn, size_t *len)
{
    size_t ne = (flags & TSDB_LATEST_PER_END) && ends ? idn : 0;
    uint8_t *p = calloc(1, TSDB_LATEST_HEADER + (ne + idn) * 8);
    p[0] = flags;
    p[1] = pad;
    memcpy(p + 4, &n, 4);
    memcpy(p + 8, &end, 8);
    if (ne)
        memcpy(p + TSDB_LATEST_HEADER, ends, ne * 8);
    memcpy(p + TSDB_LATEST_HEADER + ne * 8, ids, idn * 8);
    *len = TSDB_LATEST_HEADER + (ne + idn) * 8;
    return p;
}

typedef struct latest_frame_in {
    int32_t st;
    uint32_t first, m;
    uint8_t last;
    uint8_t *rec; /* m records, malloc'd */
} latest_frame_in;

/* Reads one reply frame of a QUERY_LATEST; false at the end of the stream. */
static bool latest_read(int fd, uint32_t want_id, latest_frame_in *f)
{
    size_t cap = TSDB_LATEST_PREFIX + (size_t)TSDB_LATEST_FRAME_IDS * TSDB_LATEST_REC + 64;
    uint8_t *buf = malloc(cap);
    uint32_t rid = 0;
    size_t n = 0;
    f->st = raw_reply(fd, &rid, buf, cap, &n);
    bool ok = f->st != INT32_MIN && rid == want_id && n >= TSDB_LATEST_PREFIX;
    CHECK(f->st == INT32_MIN || (rid == want_id && n >= TSDB_LATEST_PREFIX));
    f->first = f->m = 0;
    f->last = 1;
    f->rec = NULL;
    if (ok) {
        memcpy(&f->first, buf, 4);
        memcpy(&f->m, buf + 4, 4);
        f->last = buf[8];
        CHECK(buf[9] == 0 && buf[10] == 0 && buf[11] == 0);
        CHECK(n == TSDB_LATEST_PREFIX + (size_t)f->m * TSDB_LATEST_REC);
        f->rec = malloc((size_t)f->m * TSDB_LATEST_REC + 1);
        memcpy(f->rec, buf + TSDB_LATEST_PREFIX, (size_t)f->m * TSDB_LATEST_REC);
    }
    free(buf);
    return ok;
}

/* A bad request: one frame with INVALID, m = 0, last = 1, and the connection still answers. */
static void latest_expect_invalid(const uint8_t *p, size_t len)
{
    int fd = raw_connect();
    raw_send(fd, 31, TSDB_OP_QUERY_LATEST, p, (uint32_t)len);
    latest_frame_in f;
    CHECK(latest_read(fd, 31, &f) && f.st == TSDB_ERR_INVALID && f.m == 0 && f.last == 1);
    free(f.rec);
    raw_send(fd, 32, TSDB_OP_STATS, NULL, 0);
    uint32_t rid;
    uint8_t rest[512];
    size_t nrest;
    CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 32);
    close(fd);
}

static void test_latest_remote(tsdbc *c)
{
    tsdb_sid f32, f64, i64, bl, stt, none;
    OK(tsdbc_series_create(c, "lt.f32", TSDB_FLOAT32, NULL, &f32));
    OK(tsdbc_series_create(c, "lt.f64", TSDB_FLOAT64, NULL, &f64));
    OK(tsdbc_series_create(c, "lt.i64", TSDB_INT64, NULL, &i64));
    OK(tsdbc_series_create(c, "lt.bool", TSDB_BOOL, NULL, &bl));
    OK(tsdbc_series_create(c, "lt.state", TSDB_STATE, NULL, &stt));
    OK(tsdbc_series_create(c, "lt.none", TSDB_FLOAT32, NULL, &none));
    const int64_t ts[4] = {T0, T0 + 1000, T0 + 2000, T0 + 3000};
    float fv[4] = {1.5f, 2.5f, 3.5f, -0.25f};
    double dv[4] = {1e300, -2.0, 3.0, 4.75};
    int64_t iv[4] = {-5, -9, 7, 123};
    uint8_t bv[4] = {1, 0, 1, 1};
    uint32_t code_on, code_off;
    OK(tsdbc_state(c, stt, "on", &code_on));
    OK(tsdbc_state(c, stt, "off", &code_off));
    uint32_t sv[4] = {code_on, code_off, code_on, code_off};
    OK(tsdbc_insert_series(c, f32, ts, fv, 4));
    tsdb_values col = {TSDB_FLOAT64, dv, NULL};
    OK(tsdbc_insert_series_values(c, f64, ts, &col, 4));
    uint8_t vmask[1] = {0x07}; /* the newest row of the int64 series is a null */
    col = (tsdb_values){TSDB_INT64, iv, vmask};
    OK(tsdbc_insert_series_values(c, i64, ts, &col, 4));
    col = (tsdb_values){TSDB_BOOL, bv, NULL};
    OK(tsdbc_insert_series_values(c, bl, ts, &col, 4));
    col = (tsdb_values){TSDB_STATE, sv, NULL};
    OK(tsdbc_insert_series_values(c, stt, ts, &col, 4));
    const tsdb_sid unknown = TSDB_SID(0, 0xffffff00u), malformed = f32 | 1ull << 48;

    tsdb_sid ids[8] = {f32, f64, i64, bl, stt, none, unknown, malformed};
    tsdb_latest_result r[8], ref[8];
    OK(tsdbc_latest(c, ids, 8, NULL, r));
    memcpy(ref, r, sizeof r);
    CHECK(r[0].status == 0 && r[0].kind == TSDB_LATEST_VALUE && r[0].type == TSDB_FLOAT32 && r[0].ts == ts[3] &&
          r[0].v.f32 == -0.25f);
    CHECK(r[1].kind == TSDB_LATEST_VALUE && r[1].type == TSDB_FLOAT64 && r[1].ts == ts[3] && r[1].v.f64 == 4.75);
    CHECK(r[2].kind == TSDB_LATEST_VALUE && r[2].type == TSDB_INT64 && r[2].ts == ts[2] && r[2].v.i64 == 7);
    CHECK(r[3].kind == TSDB_LATEST_VALUE && r[3].type == TSDB_BOOL && r[3].ts == ts[3] && r[3].v.b == 1);
    CHECK(r[4].kind == TSDB_LATEST_VALUE && r[4].type == TSDB_STATE && r[4].ts == ts[3] && r[4].v.state == code_off);
    CHECK(r[5].status == 0 && r[5].kind == TSDB_LATEST_NONE && r[5].ts == 0);
    for (int i = 6; i < 8; i++) /* ids that name no series: NOTFOUND, kind NONE, type 0, ts 0, value 0 */
        CHECK(r[i].status == TSDB_ERR_NOTFOUND && r[i].kind == TSDB_LATEST_NONE && r[i].type == 0 && r[i].ts == 0 &&
              r[i].v.i64 == 0);

    /* WITH_NULLS: the newest row, a null included; an end bound (rows before it) */
    tsdb_latest_opts wn = {.end = INT64_MAX, .with_nulls = 1};
    OK(tsdbc_latest(c, ids, 8, &wn, r));
    CHECK(r[2].kind == TSDB_LATEST_NULL && r[2].ts == ts[3] && r[2].type == TSDB_INT64 && r[2].v.i64 == 0);
    CHECK(r[0].kind == TSDB_LATEST_VALUE && r[0].ts == ts[3]);
    tsdb_latest_opts bound = {.end = ts[2]}; /* before ts[2]: the rows at ts[0], ts[1] */
    OK(tsdbc_latest(c, ids, 6, &bound, r));
    CHECK(r[0].ts == ts[1] && r[0].v.f32 == 2.5f && r[1].v.f64 == -2.0 && r[3].v.b == 0);
    CHECK(r[2].kind == TSDB_LATEST_VALUE && r[2].ts == ts[1] && r[2].v.i64 == -9);
    int64_t ends[6] = {ts[1], ts[2], ts[3], ts[0], INT64_MIN, INT64_MAX};
    tsdb_latest_opts per = {.ends = ends};
    OK(tsdbc_latest(c, ids, 6, &per, r));
    CHECK(r[0].ts == ts[0] && r[1].ts == ts[1] && r[2].ts == ts[2] && r[3].kind == TSDB_LATEST_NONE &&
          r[4].kind == TSDB_LATEST_NONE && r[5].kind == TSDB_LATEST_NONE);

    /* by name: found, unknown and empty names */
    const char *names[4] = {"lt.f64", "lt.nope", "lt.state", ""};
    OK(tsdbc_latest_by_name(c, names, 4, NULL, r));
    CHECK(r[0].kind == TSDB_LATEST_VALUE && r[0].v.f64 == 4.75 && r[1].status == TSDB_ERR_NOTFOUND &&
          r[1].kind == TSDB_LATEST_NONE && r[2].v.state == code_off && r[3].status == TSDB_ERR_INVALID);
    OK(tsdbc_latest_by_name(c, names, 3, NULL, r)); /* the second time the ids come from the client's cache */
    CHECK(r[0].v.f64 == 4.75 && r[1].status == TSDB_ERR_NOTFOUND);
    CHECK(tsdbc_latest(c, ids, 0, NULL, r) == 0);
    CHECK(tsdbc_latest(c, ids, TSDB_LATEST_MAX_IDS + 1, NULL, r) == TSDB_ERR_INVALID);

    /* more ids than one frame holds: three frames, the records in index order */
    enum { BIG = 2 * TSDB_LATEST_FRAME_IDS + 1000 };
    tsdb_sid *many = malloc(BIG * sizeof *many);
    tsdb_latest_result *big = malloc(BIG * sizeof *big);
    for (size_t i = 0; i < BIG; i++)
        many[i] = ids[i % 8];
    OK(tsdbc_latest(c, many, BIG, NULL, big));
    bool order = true;
    for (size_t i = 0; i < BIG; i++)
        order &= big[i].status == ref[i % 8].status && big[i].kind == ref[i % 8].kind &&
                 big[i].ts == ref[i % 8].ts && big[i].v.i64 == ref[i % 8].v.i64;
    CHECK(order);
    {
        /* raw: the frames' own shape */
        int fd = raw_connect();
        size_t len;
        uint8_t *p = latest_payload(0, 0, BIG, INT64_MAX, NULL, many, BIG, &len);
        raw_send(fd, 40, TSDB_OP_QUERY_LATEST, p, (uint32_t)len);
        free(p);
        uint32_t next = 0;
        int frames = 0;
        latest_frame_in f;
        do {
            CHECK(latest_read(fd, 40, &f));
            CHECK(f.st == 0 && f.first == next && (f.last ? next + f.m == BIG : f.m == TSDB_LATEST_FRAME_IDS));
            if (f.rec && f.m > 8) { /* the first record: f32's newest value */
                int32_t rs;
                memcpy(&rs, f.rec, 4);
                CHECK(rs == 0 && f.rec[4] == TSDB_LATEST_VALUE && f.rec[5] == TSDB_FLOAT32);
            }
            next += f.m;
            frames++;
            free(f.rec);
        } while (!f.last && frames < 10);
        CHECK(frames == 3 && next == BIG);
        close(fd);
    }
    free(many);
    free(big);

    /* a malformed request: one INVALID frame, m = 0, last = 1; the connection lives on */
    {
        uint64_t one[2] = {f32, f64};
        size_t len;
        uint8_t *p;
        p = latest_payload(0, 0, 0, INT64_MAX, NULL, one, 0, &len); /* n = 0 */
        latest_expect_invalid(p, len);
        free(p);
        p = latest_payload(0, 0, TSDB_LATEST_MAX_IDS + 1, INT64_MAX, NULL, one, 2, &len); /* n too large */
        latest_expect_invalid(p, len);
        free(p);
        p = latest_payload(4, 0, 2, INT64_MAX, NULL, one, 2, &len); /* a reserved flag bit */
        latest_expect_invalid(p, len);
        free(p);
        p = latest_payload(0, 1, 2, INT64_MAX, NULL, one, 2, &len); /* a nonzero pad byte */
        latest_expect_invalid(p, len);
        free(p);
        int64_t e2[2] = {1, 2};
        p = latest_payload(TSDB_LATEST_PER_END, 0, 2, 5, e2, one, 2, &len); /* PER_END with end != 0 */
        latest_expect_invalid(p, len);
        free(p);
        p = latest_payload(0, 0, 3, INT64_MAX, NULL, one, 2, &len); /* n says 3, two ids follow */
        latest_expect_invalid(p, len);
        free(p);
        p = latest_payload(0, 0, 2, INT64_MAX, NULL, one, 2, &len);
        latest_expect_invalid(p, len - 1); /* one byte short */
        latest_expect_invalid(p, 7);       /* shorter than the header */
        free(p);
        p = latest_payload(TSDB_LATEST_PER_END, 0, 2, 0, NULL, one, 2, &len); /* PER_END without ends[] */
        latest_expect_invalid(p, len);
        free(p);
    }

    /* CANCEL ends the reply after the chunk in flight (STOPPED) or lets it finish; the connection stays usable */
    {
        enum { HUGE_N = TSDB_LATEST_MAX_IDS };
        uint64_t *hi = malloc((size_t)HUGE_N * 8);
        for (size_t i = 0; i < HUGE_N; i++)
            hi[i] = ids[i & 7];
        size_t len;
        uint8_t *p = latest_payload(TSDB_LATEST_WITH_NULLS, 0, HUGE_N, INT64_MAX, NULL, hi, HUGE_N, &len);
        int fd = raw_connect();
        raw_send(fd, 50, TSDB_OP_QUERY_LATEST, p, (uint32_t)len);
        uint32_t cid = 50;
        raw_send(fd, 50, TSDB_OP_CANCEL, &cid, 4);
        latest_frame_in f;
        int frames = 0;
        bool ended = false;
        while (frames < 32 && !ended && latest_read(fd, 50, &f)) {
            ended = f.last == 1;
            CHECK(f.st == 0 || f.st == TSDB_ERR_STOPPED);
            if (f.st)
                CHECK(f.m == 0);
            free(f.rec);
            frames++;
        }
        CHECK(ended);
        raw_send(fd, 52, TSDB_OP_STATS, NULL, 0);
        uint32_t rid;
        uint8_t rest[512];
        size_t nrest;
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 52);
        close(fd);
        free(p);
        free(hi);
    }

    /* version rules: a client at the floor (TSDB_PROTOCOL_MIN) is still welcome (it hears its own back) */
    {
        int fd = raw_connect();
        uint32_t vmin = TSDB_PROTOCOL_MIN, rid, got = 0;
        uint8_t rest[64];
        size_t nrest;
        raw_send(fd, 60, TSDB_OP_HELLO, &vmin, 4);
        CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 60);
        memcpy(&got, rest, 4);
        CHECK(got == TSDB_PROTOCOL_MIN && TSDB_PROTOCOL_VERSION >= 16 && TSDB_PROTOCOL_MIN == 16);
        close(fd);
    }
}

/* A server below TSDB_PROTOCOL_MIN is refused at connect with INVALID without sending anything else. */
static void test_latest_old_server(void)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    socklen_t sl = sizeof sa;
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0 && listen(lfd, 1) == 0 &&
          getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    fake_version = TSDB_PROTOCOL_MIN - 1;
    fake_others = 0;
    pthread_t th;
    CHECK(pthread_create(&th, NULL, fake_server, &lfd) == 0);
    tsdbc *c = NULL;
    CHECK(tsdbc_connect("127.0.0.1", ntohs(sa.sin_port), &c) == TSDB_ERR_INVALID && !c);
    pthread_join(th, NULL);
    close(lfd);
    CHECK(fake_others == 0);
}

/* A server of protocol 14 that holds the replies to SERIES until the client has been quiet for 100 ms, and records
 * the most requests it held at once: a client that looks names up one round trip at a time never has two. Names
 * starting "missing" are NOTFOUND, "flaky" is UNAVAILABLE the first time, the rest get an id. QUERY_LATEST is
 * answered with a NONE record per id. */
static int lk_max_held, lk_series_total;

static void *lookup_server(void *arg)
{
    int fd = accept(*(int *)arg, NULL, NULL);
    uint8_t h[9];
    struct held {
        uint32_t id;
        char name[16];
    } held[512];
    size_t nheld = 0;
    uint32_t seq = 0;
    bool flaked = false;
    for (;;) {
        struct pollfd pf = {fd, POLLIN, 0};
        int pr = fd < 0 ? -1 : poll(&pf, 1, 100);
        if (pr < 0)
            break;
        if (pr == 0) { /* quiet: answer what is held, in order */
            if ((int)nheld > lk_max_held)
                lk_max_held = (int)nheld;
            for (size_t i = 0; i < nheld; i++) {
                int32_t st = 0;
                if (!strncmp(held[i].name, "missing", 7))
                    st = TSDB_ERR_NOTFOUND;
                else if (!strncmp(held[i].name, "flaky", 5) && !flaked) {
                    st = TSDB_ERR_UNAVAILABLE;
                    flaked = true;
                }
                uint8_t r[21] = {0};
                uint32_t rlen = st ? 9 : 17;
                uint64_t sid = TSDB_SID(0, seq++);
                memcpy(r, &rlen, 4);
                memcpy(r + 4, &held[i].id, 4);
                r[8] = TSDB_OP_REPLY;
                memcpy(r + 9, &st, 4);
                memcpy(r + 13, &sid, 8);
                if (write(fd, r, 4 + rlen) != (ssize_t)(4 + rlen))
                    goto done;
            }
            nheld = 0;
            continue;
        }
        uint8_t body[4096];
        uint32_t flen, id;
        if (!read_full(fd, h, 9))
            break;
        memcpy(&flen, h, 4);
        memcpy(&id, h + 4, 4);
        if (flen < 5 || flen - 5 > sizeof body || !read_full(fd, body, flen - 5))
            break;
        uint8_t r[64] = {0};
        uint32_t rlen = 0;
        int32_t st = 0;
        if (h[8] == TSDB_OP_HELLO) {
            uint32_t v = TSDB_PROTOCOL_VERSION;
            rlen = 17;
            memcpy(r + 13, &v, 4);
        } else if (h[8] == TSDB_OP_SERIES) {
            uint16_t l16;
            memcpy(&l16, body + 1, 2);
            lk_series_total++;
            if (nheld < 512) {
                held[nheld].id = id;
                snprintf(held[nheld].name, sizeof held[nheld].name, "%.*s", l16 < 15 ? l16 : 15, (char *)body + 3);
                nheld++;
            }
            continue;
        } else if (h[8] == TSDB_OP_QUERY_LATEST) {
            uint32_t n, first = 0, last = 1;
            memcpy(&n, body + 4, 4);
            uint8_t *big = calloc(1, 13 + 12 + (size_t)n * 24);
            uint32_t blen = (uint32_t)(5 + 4 + 12 + n * 24);
            memcpy(big, &blen, 4);
            memcpy(big + 4, &id, 4);
            big[8] = TSDB_OP_REPLY;
            memcpy(big + 13, &first, 4);
            memcpy(big + 17, &n, 4);
            big[21] = (uint8_t)last;
            for (uint32_t i = 0; i < n; i++)
                big[25 + i * 24 + 4] = TSDB_LATEST_NONE;
            bool ok = write(fd, big, 4 + blen) == (ssize_t)(4 + blen);
            free(big);
            if (!ok)
                break;
            continue;
        } else {
            st = TSDB_ERR_INVALID;
            rlen = 9;
        }
        memcpy(r, &rlen, 4);
        memcpy(r + 4, &id, 4);
        r[8] = TSDB_OP_REPLY;
        memcpy(r + 9, &st, 4);
        if (write(fd, r, 4 + rlen) != (ssize_t)(4 + rlen))
            break;
    }
done:
    if (fd >= 0)
        close(fd);
    return NULL;
}

/* tsdbc_latest_by_name looks the names it does not know up together (the window's requests go out before any reply is
 * read), answers a refused name in its own record (an over-long or empty one INVALID, as the other clients do), asks again,
 * alone, a name the server could not answer yet, and keeps the ids. */
static void test_latest_by_name_lookup(void)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    socklen_t sl = sizeof sa;
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0 && listen(lfd, 1) == 0 &&
          getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    lk_max_held = lk_series_total = 0;
    pthread_t th;
    CHECK(pthread_create(&th, NULL, lookup_server, &lfd) == 0);
    tsdbc *c = NULL;
    CHECK(tsdbc_connect("127.0.0.1", ntohs(sa.sin_port), &c) == 0 && c);
    if (c) {
        enum { N = 40 };
        char names[N][16];
        const char *p[N];
        char *longname = malloc(70000);
        memset(longname, 'x', 69999);
        longname[69999] = 0;
        for (int i = 0; i < N; i++) {
            snprintf(names[i], sizeof names[i], i == 7 ? "missing%d" : i == 9 ? "flaky%d" : "n%d", i);
            p[i] = names[i];
        }
        p[11] = longname;
        p[12] = "";
        tsdb_latest_result out[N];
        CHECK(tsdbc_latest_by_name(c, p, N, NULL, out) == 0);
        for (int i = 0; i < N; i++) {
            int want = i == 7 ? TSDB_ERR_NOTFOUND : i == 11 || i == 12 ? TSDB_ERR_INVALID : 0;
            CHECK(out[i].status == want);
            CHECK(out[i].kind == TSDB_LATEST_NONE);
        }
        CHECK(lk_max_held >= N - 2); /* every name but the two never sent (over-long, empty): held together */
        int total = lk_series_total;
        CHECK(total == N - 2 + 1); /* the 38 sendable names, plus the flaky one a second time */
        CHECK(tsdbc_latest_by_name(c, p, N, NULL, out) == 0);
        CHECK(lk_series_total == total + 1); /* the NOTFOUND name is asked again; the ones with ids are cached */
        /* ends[] replaces end, as in tsdb_latest: {.ends = ends} with end left 0 is the idiom, not an error */
        tsdb_latest_opts o = {.end = 5, .ends = (const int64_t[N]){0}};
        tsdb_sid id = TSDB_SID(0, 1);
        CHECK(tsdbc_latest(c, &id, 1, &o, out) == 0 && out[0].status == 0);
        free(longname);
        tsdbc_close(c);
    }
    pthread_join(th, NULL);
    close(lfd);
}

static void test_status_buf_and_wire(const char *dir)
{
    /* 1. str_appendf must clamp safely at cap - 1 and never underflow cap - *pos. */
    char small[64];
    size_t pos = 0;
    small[0] = 0;
    char chunk[256];
    memset(chunk, 'A', sizeof chunk - 1);
    chunk[sizeof chunk - 1] = 0;
    for (int i = 0; i < 6; i++)
        str_appendf(small, sizeof small, &pos, "%s%s", pos ? ", " : "", chunk);
    CHECK(pos == sizeof small - 1);
    CHECK(small[sizeof small - 1] == '\0');

    /* 2. st_putf must dynamically grow without truncating or overflowing on max-length peer/counter fields. */
    st_buf sb = {.p = malloc(32), .len = 4, .cap = 32, .oom = false};
    CHECK(sb.p != NULL);
    char addr[128];
    memset(addr, 'x', sizeof addr - 1);
    addr[sizeof addr - 1] = 0;
    for (unsigned i = 0; i < 32; i++)
        st_putf(&sb, "peer.%u.addr=%s\npeer.%u.peer=%s\npeer.%u.alive=%d\n", UINT32_MAX - i, addr, UINT32_MAX - i,
                addr, UINT32_MAX - i, 1);
    st_putf(&sb,
            "snap.asked=%llu\nsnap.sent=%llu\nsnap.received=%llu\nsnap.bytes_sent=%llu\nsnap.bytes_received=%llu\n"
            "links.chunkb.none=%llu\nlinks.chunkb.header=%llu\nlinks.chunkb.full=%llu\n",
            (unsigned long long)UINT64_MAX, (unsigned long long)UINT64_MAX, (unsigned long long)UINT64_MAX,
            (unsigned long long)UINT64_MAX, (unsigned long long)UINT64_MAX, (unsigned long long)UINT64_MAX,
            (unsigned long long)UINT64_MAX, (unsigned long long)UINT64_MAX);
    CHECK(!sb.oom && sb.len > 32 * (2 * 127 + 60));
    CHECK(strstr(sb.p + 4, "links.chunkb.full=18446744073709551615\n") != NULL);
    free(sb.p);

    /* 3. Cluster-option mismatch diagnostic with a long config file path (>210 bytes) must exit 2 cleanly. */
    char cmd[1024];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
    CHECK(mkdir(dir, 0755) == 0);
    char ldir[700], ldir2[800], cfgpath[920];
    snprintf(ldir, sizeof ldir, "%s/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", dir);
    CHECK(mkdir(ldir, 0755) == 0);
    snprintf(ldir2, sizeof ldir2, "%s/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", ldir);
    CHECK(mkdir(ldir2, 0755) == 0);
    snprintf(cfgpath, sizeof cfgpath,
             "%s/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.properties", ldir2);
    FILE *cf = fopen(cfgpath, "w");
    CHECK(cf != NULL);
    if (cf) {
        fprintf(cf,
                "cluster.node.id = 1\n"
                "cluster.peer.listen = 127.0.0.1:19999\n"
                "cluster.peer.advertise = 127.0.0.1:19999\n"
                "cluster.client.advertise = 127.0.0.1:19998\n"
                "cluster.state.dir = %s/state\n"
                "cluster.secret.file = %s/secret\n"
                "cluster.witness = false\n"
                "cluster.peer.check = header\n",
                dir, dir);
        fclose(cf);
    }
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    pid_t cp = fork();
    if (cp == 0) {
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) {
            dup2(devnull, 1);
            dup2(devnull, 2);
            close(devnull);
        }
        const char *argv[] = {"tsdbd", "--config", cfgpath, "--dir", dir, "--no-auth", NULL};
        execv(bin, (char *const *)argv);
        _exit(127);
    }
    int cst = 0;
    CHECK(waitpid(cp, &cst, 0) == cp && WIFEXITED(cst) && WEXITSTATUS(cst) == 2);

    /* 4. Live TSDB_OP_STATUS with 49 volumes returns every volume without truncation. */
    char dbdir[600];
    snprintf(dbdir, sizeof dbdir, "%s/db", dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    tsdb *t = NULL;
    CHECK(tsdb_open(dbdir, &o, &t) == 0 && t != NULL);
    if (t)
        tsdb_close(t);
    for (int i = 1; i <= 48; i++) {
        char vp[640];
        snprintf(vp, sizeof vp, "%s/vol_%02d", dir, i);
        uint32_t vn = 0;
        CHECK(tsdb_volume_add_dir(dbdir, vp, &vn) == 0 && vn == (uint32_t)i);
    }
    pid_t srv = start_server(dbdir);
    int fd = raw_connect();
    raw_send(fd, 401, TSDB_OP_STATUS, NULL, 0);
    uint8_t *resp = malloc(65536);
    CHECK(resp != NULL);
    if (resp) {
        uint32_t rid = 0;
        size_t nrest = 0;
        CHECK(raw_reply(fd, &rid, resp, 65535, &nrest) == 0 && rid == 401 && nrest >= 4);
        if (nrest >= 4) {
            uint32_t tlen = tsdb_wire_rd32(resp);
            CHECK(tlen == nrest - 4);
            resp[4 + tlen] = '\0';
            const char *txt = (const char *)(resp + 4);
            CHECK(strstr(txt, "volumes=49\n") != NULL);
            CHECK(strstr(txt, "vol.0.health=available\n") != NULL);
            CHECK(strstr(txt, "vol.48.health=available\n") != NULL);
            CHECK(strstr(txt, "vol.48.reason=none\n") != NULL);
        }
        free(resp);
    }
    close(fd);
    stop_server(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
}

static void test_uring_pressure(const char *dir)
{
    char cmd[1024];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
    struct rlimit rl, orig_rl;
    bool restored = false;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        orig_rl = rl;
        rlim_t want = 8192;
        if (rl.rlim_cur < want && rl.rlim_max > rl.rlim_cur) {
            rl.rlim_cur = rl.rlim_max < want ? rl.rlim_max : want;
            if (setrlimit(RLIMIT_NOFILE, &rl) == 0)
                restored = true;
        }
        getrlimit(RLIMIT_NOFILE, &rl);
    } else {
        rl.rlim_cur = 1024;
    }
    int max_by_fd = rl.rlim_cur > 300 ? (int)((rl.rlim_cur - 300) / 2) : 64;
#if defined(__SANITIZE_THREAD__)
    int nconns = max_by_fd < 256 ? max_by_fd : 256;
#else
    int nconns = max_by_fd < 2400 ? max_by_fd : 2400;
#endif
    if (nconns < 64)
        nconns = 64;
    const char *extra[] = {"--max-connections", "6000", NULL};
    pid_t srv = start_server_with(dir, extra);

    /* Build two pipelined HELLO frames (2 * 13 = 26 bytes) to drive >4800 concurrent SQEs/CQEs on io_uring. */
    uint8_t reqbuf[26];
    uint32_t ver = TSDB_PROTOCOL_VERSION;
    for (uint32_t k = 0; k < 2; k++) {
        uint8_t *p = reqbuf + k * 13;
        uint32_t flen = 9, id = k + 1;
        memcpy(p, &flen, 4);
        memcpy(p + 4, &id, 4);
        p[8] = TSDB_OP_HELLO;
        memcpy(p + 9, &ver, 4);
    }

    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    typedef struct {
        int fd;
        size_t sent, rlen;
        int got_replies;
        bool done;
        uint8_t rbuf[128];
    } pconn;
    pconn *pc = calloc((size_t)nconns, sizeof *pc);
    struct pollfd *pfds = calloc((size_t)nconns, sizeof *pfds);
    CHECK(pc != NULL && pfds != NULL);
    int active = 0, ok_conns = 0;
    for (int i = 0; pc && pfds && i < nconns; i++) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
            break;
        int fl = fcntl(fd, F_GETFL, 0);
        if (fl >= 0)
            fcntl(fd, F_SETFL, fl | O_NONBLOCK);
        int rc = connect(fd, (struct sockaddr *)&sa, sizeof sa);
        if (rc != 0 && errno != EINPROGRESS) {
            close(fd);
            break;
        }
        pc[active].fd = fd;
        active++;
    }
    CHECK(active >= 64);

    int remaining = active;
    struct timespec t0;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    while (remaining > 0) {
        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        if (now.tv_sec - t0.tv_sec > 30)
            break;
        int np = 0;
        for (int i = 0; i < active; i++) {
            if (pc[i].done)
                continue;
            pfds[np].fd = pc[i].fd;
            pfds[np].events = (short)((pc[i].sent < sizeof reqbuf ? POLLOUT : 0) | POLLIN);
            pfds[np].revents = 0;
            np++;
        }
        int pr = poll(pfds, (nfds_t)np, 100);
        if (pr <= 0)
            continue;
        int idx = 0;
        for (int i = 0; i < active; i++) {
            if (pc[i].done)
                continue;
            short re = pfds[idx++].revents;
            if (!re)
                continue;
            if (re & (POLLERR | POLLHUP | POLLNVAL)) {
                close(pc[i].fd);
                pc[i].fd = -1;
                pc[i].done = true;
                remaining--;
                continue;
            }
            if ((re & POLLOUT) && pc[i].sent < sizeof reqbuf) {
                ssize_t w = send(pc[i].fd, reqbuf + pc[i].sent, sizeof reqbuf - pc[i].sent, MSG_NOSIGNAL);
                if (w > 0)
                    pc[i].sent += (size_t)w;
                else if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    close(pc[i].fd);
                    pc[i].fd = -1;
                    pc[i].done = true;
                    remaining--;
                    continue;
                }
            }
            if (re & POLLIN) {
                ssize_t r = recv(pc[i].fd, pc[i].rbuf + pc[i].rlen, sizeof pc[i].rbuf - pc[i].rlen, 0);
                if (r > 0) {
                    pc[i].rlen += (size_t)r;
                    for (;;) {
                        if (pc[i].rlen < 4)
                            break;
                        uint32_t flen = 0;
                        memcpy(&flen, pc[i].rbuf, 4);
                        if (flen < 5 || 4 + (size_t)flen > sizeof pc[i].rbuf) {
                            close(pc[i].fd);
                            pc[i].fd = -1;
                            pc[i].done = true;
                            remaining--;
                            break;
                        }
                        if (pc[i].rlen < 4 + (size_t)flen)
                            break;
                        uint32_t rid = 0;
                        memcpy(&rid, pc[i].rbuf + 4, 4);
                        uint8_t st = pc[i].rbuf[8];
                        if (st == 0 && rid == (uint32_t)(pc[i].got_replies + 1))
                            pc[i].got_replies++;
                        size_t used = 4 + (size_t)flen;
                        memmove(pc[i].rbuf, pc[i].rbuf + used, pc[i].rlen - used);
                        pc[i].rlen -= used;
                        if (pc[i].got_replies == 2) {
                            ok_conns++;
                            close(pc[i].fd);
                            pc[i].fd = -1;
                            pc[i].done = true;
                            remaining--;
                            break;
                        }
                    }
                } else if (r == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
                    close(pc[i].fd);
                    pc[i].fd = -1;
                    pc[i].done = true;
                    remaining--;
                }
            }
        }
    }
    for (int i = 0; pc && i < active; i++)
        if (pc[i].fd >= 0)
            close(pc[i].fd);
    free(pc);
    free(pfds);
    CHECK(ok_conns == active);

    /* Server must remain responsive after the burst. */
    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_stats st;
    OK(tsdbc_stats(c, &st));
    tsdbc_close(c);
    stop_server(srv);
    if (restored)
        setrlimit(RLIMIT_NOFILE, &orig_rl);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
}

typedef struct {
    tsdb_sid id;
    int ops;
    int errors;
} burst_job;

static void *burst_worker(void *arg)
{
    burst_job *j = arg;
    tsdbc *c = NULL;
    if (tsdbc_connect("127.0.0.1", port, &c) != 0) {
        j->errors++;
        return NULL;
    }
    tsdb_latest_result res;
    for (int i = 0; i < j->ops; i++) {
        if (tsdbc_latest(c, &j->id, 1, NULL, &res) != 0 || res.status != 0 || res.kind != TSDB_LATEST_VALUE) {
            j->errors++;
            break;
        }
    }
    tsdbc_close(c);
    return NULL;
}

/* Exercises zero-copy large-frame (> IN_KEEP) ownership transfer, pipelined small+large+small frames,
 * output backpressure (out_waiters > 0 wakeup when reply > OUT_CAP), and a high-concurrency short-request burst
 * on whichever IO backend TSDBD_IO selects (uring and epoll). */
static void test_zerocopy_and_backpressure(const char *dir)
{
    char cmd[1300];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
    pid_t srv = start_server(dir);

    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_sid s_big = 0, s_pipe = 0;
    OK(tsdbc_series(c, "zc.big", 1, &s_big));
    OK(tsdbc_series(c, "zc.pipe", 1, &s_pipe));

    /* 1. Large uncompressed INSERT (> IN_KEEP: ~2.4 MiB) via raw socket, pipelined with a small STATS frame
     *    before it and a small STATS frame immediately after it, plus a standalone large INSERT (> IN_KEEP). */
    enum { N_BIG = 200000 }; /* 200k rows * 12 bytes = 2.4 MiB >> IN_KEEP (64 KiB) */
    size_t pl_len = 16 + (size_t)N_BIG * 12;
    uint8_t *pl = calloc(pl_len, 1);
    CHECK(pl != NULL);
    uint32_t nrows = N_BIG;
    memcpy(pl, &nrows, 4);
    memcpy(pl + 8, &s_big, 8);
    int64_t *pts = (int64_t *)(void *)(pl + 16);
    float *pvs = (float *)(void *)(pl + 16 + (size_t)N_BIG * 8);
    for (uint32_t i = 0; i < N_BIG; i++) {
        pts[i] = T0 + (int64_t)i * 1000;
        pvs[i] = (float)(i % 1024) * 0.25f;
    }

    int fd = raw_connect();
    /* Standalone large frame (hits zero-copy transfer) */
    raw_send(fd, 1, TSDB_OP_INSERT, pl, (uint32_t)pl_len);
    uint32_t rid = 0;
    uint8_t rest[256];
    size_t nrest = 0;
    CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 1);

    /* Pipelined small + large (> IN_KEEP) + small on one corked connection */
    memcpy(pl + 8, &s_pipe, 8);
    raw_cork(fd, 1);
    raw_send(fd, 2, TSDB_OP_STATS, NULL, 0);
    raw_send(fd, 3, TSDB_OP_INSERT, pl, (uint32_t)pl_len);
    raw_send(fd, 4, TSDB_OP_STATS, NULL, 0);
    raw_cork(fd, 0);
    CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 2);
    CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 3);
    CHECK(raw_reply(fd, &rid, rest, sizeof rest, &nrest) == 0 && rid == 4);
    close(fd);
    free(pl);

    /* Verify every single row of both large inserts landed intact. */
    CHECK(count_of(c, s_big) == N_BIG);
    CHECK(count_of(c, s_pipe) == N_BIG);

    /* 2. Backpressure (out_waiters > 0): insert enough rows for a >12 MiB QUERY_RAW reply (> OUT_CAP = 8 MiB),
     *    send QUERY_RAW, pause reading briefly so the worker blocks in out_wait, then drain the full stream. */
    enum { N_BP = 1200000 }; /* 1.2M rows -> ~14.4 MiB raw reply (> OUT_CAP 8 MiB) */
    tsdb_sid s_bp = 0;
    OK(tsdbc_series(c, "zc.bp", 1, &s_bp));
    int64_t *bpts = malloc((size_t)N_BP * sizeof *bpts);
    float *bpvs = malloc((size_t)N_BP * sizeof *bpvs);
    CHECK(bpts != NULL && bpvs != NULL);
    for (int i = 0; i < N_BP; i++) {
        bpts[i] = T0 + (int64_t)i * 1000;
        bpvs[i] = (float)(i & 255);
    }
    OK(tsdbc_insert_series(c, s_bp, bpts, bpvs, N_BP));
    free(bpts);
    free(bpvs);

    int bpfd = raw_connect();
    int small_rcv = 16384;
    setsockopt(bpfd, SOL_SOCKET, SO_RCVBUF, &small_rcv, sizeof small_rcv);
    uint8_t q[24];
    int64_t q0 = INT64_MIN, q1 = INT64_MAX;
    memcpy(q, &s_bp, 8);
    memcpy(q + 8, &q0, 8);
    memcpy(q + 16, &q1, 8);
    raw_send(bpfd, 77, TSDB_OP_QUERY_RAW, q, sizeof q);
    /* Pause 150 ms without reading so socket buffer + c->sending + c->out fill past OUT_CAP -> worker waits. */
    usleep(150000);
    uint64_t got_rows = 0;
    bool got_last = false;
    enum { CHUNK_CAP = 256u << 10 };
    uint8_t *chunk = malloc(CHUNK_CAP);
    CHECK(chunk != NULL);
    while (!got_last) {
        size_t nr = 0;
        uint32_t id = 0;
        int32_t st = raw_reply(bpfd, &id, chunk, CHUNK_CAP, &nr);
        CHECK(st == 0 && id == 77 && nr >= 5);
        if (st != 0 || nr < 5)
            break;
        got_last = chunk[0] != 0;
        uint32_t cn = 0;
        memcpy(&cn, chunk + 1, 4);
        got_rows += cn;
    }
    CHECK(got_last && got_rows == N_BP);
    free(chunk);
    close(bpfd);

    /* 3. High-concurrency short-request burst (32 concurrent clients x 200 latest queries). */
    enum { NB = 32, OPS = 200 };
    pthread_t bth[NB];
    burst_job bj[NB];
    for (int i = 0; i < NB; i++) {
        bj[i] = (burst_job){.id = s_big, .ops = OPS, .errors = 0};
        CHECK(pthread_create(&bth[i], NULL, burst_worker, &bj[i]) == 0);
    }
    for (int i = 0; i < NB; i++) {
        pthread_join(bth[i], NULL);
        CHECK(bj[i].errors == 0);
    }

    tsdbc_close(c);
    stop_server(srv);
    CHECK(system(cmd) == 0);
}

#if defined(TSDB_EC) && defined(TSDB_TEST_HOOKS)
/* R15 r15-full: UNAVAILABLE with TSDB_WHY_FULL + retry_after reaches the C client on a full standalone tiered volume,
 * deletes still pass, STATUS & TOPOLOGY report FULL, and /metrics exports all four tier families cleanly. */
static void test_tier_full(const char *base)
{
    char cmd[1200], dbdir[1024], st[3][1088];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && mkdir -p '%s'", base, base);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    snprintf(dbdir, sizeof dbdir, "%s/db", base);
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    tsdb *ldb = NULL;
    CHECK(tsdb_open(dbdir, &o, &ldb) == 0 && ldb != NULL);
    if (!ldb)
        return;
    tsdb_sid s = 0;
    CHECK(tsdb_series_create(ldb, "tier.full.s", TSDB_FLOAT32, NULL, &s) == 0);
    CHECK(tsdb_append(ldb, s, 1000, 1.5f) == 0);
    CHECK(tsdb_append(ldb, s, 2000, 2.5f) == 0);
    CHECK(tsdb_flush(ldb) == 0);
    tsdb_close(ldb);

    for (int i = 0; i < 3; i++) {
        snprintf(st[i], sizeof st[i], "%s/st%d", base, i);
        CHECK(tsdb_tier_add_dir(dbdir, st[i], "hdd", TSDB_TIER_ALLOW_SHARED_DEV) == 0);
    }

    setenv("TSDB_TEST_FILL_PCT", "92", 1);
    const char *extra[] = {"--metrics-port", "auto", "--metrics-bind", "127.0.0.1", NULL};
    pid_t srv = start_server_with(dbdir, extra);
    unsetenv("TSDB_TEST_FILL_PCT");
    mport = th_mport;
    CHECK(mport > 0 && mport != port);

    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    OK(tsdbc_set_retry(c, 0));

    int64_t t1 = 5000;
    float v1 = 3.5f;
    int rc = 0;
    /* Wait briefly for the settle thread's first fill sample to trip FULL. */
    for (int i = 0; i < 100; i++) {
        rc = tsdbc_insert_series(c, s, &t1, &v1, 1);
        if (rc == TSDB_ERR_UNAVAILABLE)
            break;
        struct timespec d = {0, 30000000L};
        nanosleep(&d, NULL);
    }
    CHECK(rc == TSDB_ERR_UNAVAILABLE);
    tsdb_unavail u[4];
    unsigned nu = 0;
    CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1);
    if (nu >= 1) {
        CHECK(u[0].vol == 0);
        CHECK(u[0].reason == TSDB_WHY_FULL);
        CHECK(u[0].retry_after_ms > 0);
    }

    /* Packed insert, multi-series insert, and replace_range all get UNAVAILABLE with TSDB_WHY_FULL. */
    tsdb_values tv = {.type = TSDB_FLOAT32, .values = &v1, .valid = NULL};
    OK(tsdbc_set_compression(c, 1));
    CHECK(tsdbc_insert_values(c, &s, &t1, &tv, 1) == TSDB_ERR_UNAVAILABLE);
    nu = 0;
    CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1 && u[0].vol == 0 && u[0].reason == TSDB_WHY_FULL);

    CHECK(tsdbc_replace_range(c, s, 1000, 3000, &t1, &tv, 1) == TSDB_ERR_UNAVAILABLE);
    nu = 0;
    CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1 && u[0].vol == 0 && u[0].reason == TSDB_WHY_FULL);

    /* Deletes still pass while FULL (D7). */
    OK(tsdbc_delete_range(c, s, 1000, 1500));

    /* TOPOLOGY reports volume 0 DEGRADED with TSDB_WHY_FULL. */
    tsdbc_topo *topo = NULL;
    OK(tsdbc_topology(c, &topo));
    if (topo) {
        CHECK(topo->nvols >= 1 && topo->vols[0].vol == 0 && topo->vols[0].health == TSDB_HEALTH_DEGRADED &&
              topo->vols[0].reason == TSDB_WHY_FULL);
        tsdbc_topology_free(topo);
    }

    /* STATUS reports vol.0.health=degraded, vol.0.reason=full, vol.0.full=1, tier.stores=3. */
    char *stxt = NULL;
    OK(tsdbc_status(c, &stxt));
    if (stxt) {
        CHECK(strstr(stxt, "vol.0.health=degraded\n") != NULL);
        CHECK(strstr(stxt, "vol.0.reason=full\n") != NULL);
        CHECK(strstr(stxt, "vol.0.full=1\n") != NULL);
        CHECK(strstr(stxt, "vol.0.full_refusals=") != NULL);
        CHECK(strstr(stxt, "tier.stores=3\n") != NULL);
        CHECK(strstr(stxt, "tier.settles_waiting=") != NULL);
        free(stxt);
    }

    /* /metrics parses strictly and exposes all 4 tier families. */
    mset m;
    if (scrape(&m)) {
        CHECK(mval(&m, "tsdb_tier_bytes", "store=\"0\",use=\"total\"") > 0);
        CHECK(mval(&m, "tsdb_tier_bytes", "store=\"0\",use=\"used\"") >= 0);
        CHECK(mval(&m, "tsdb_tier_bytes", "store=\"0\",use=\"free\"") >= 0);
        CHECK(mval(&m, "tsdb_tier_bytes", "store=\"2\",use=\"total\"") > 0);
        CHECK(mval(&m, "tsdb_tier_settles_waiting", NULL) >= 0);
        CHECK(mval(&m, "tsdb_tier_store_state", "store=\"0\"") == 0);
        CHECK(mval(&m, "tsdb_tier_store_state", "store=\"1\"") == 0);
        CHECK(mval(&m, "tsdb_tier_store_state", "store=\"2\"") == 0);
        CHECK(mval(&m, "tsdb_volume_full", "volume=\"0\"") == 1);
        mset_free(&m);
    }

    tsdbc_close(c);
    stop_server(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", base);
    if (system(cmd) != 0)
        failures++;
}
#endif

#ifdef TSDB_TEST_HOOKS
/* Per-partition part-count cap end to end over tsdbd + C client (docs/tasks/merge-barrier.md):
 * TSDBD_TEST_PARTS_CAP=8 refuses small, packed, large, and replace writes to a partition with 8 parts with
 * TSDB_ERR_UNAVAILABLE + TSDB_WHY_TOO_MANY_PARTS without writing anything, while deletes and writes to other
 * partitions succeed; tsdbc_optimize lowers the count and writes resume. */
static void test_parts_cap(const char *base)
{
    char cmd[1200], dbdir[1024];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && mkdir -p '%s'", base, base);
    if (system(cmd) != 0) {
        failures++;
        return;
    }
    snprintf(dbdir, sizeof dbdir, "%s/db", base);
    setenv("TSDBD_TEST_PARTS_CAP", "8", 1);
    setenv("TSDBD_TEST_NO_MERGES", "1", 1);
    pid_t srv = start_server_with(dbdir, NULL);
    unsetenv("TSDBD_TEST_PARTS_CAP");
    unsetenv("TSDBD_TEST_NO_MERGES");

    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    OK(tsdbc_set_retry(c, 0));

    tsdb_sid s = 0;
    OK(tsdbc_series_create_ex(c, "partcap.s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &s));
    const int64_t day0 = 1704067200000LL;
    const int64_t day1 = day0 + 86400000LL;
    for (int i = 0; i < 8; i++) {
        int64_t t = day0 + i * 1000LL;
        float v = (float)(i + 1);
        OK(tsdbc_insert_series(c, s, &t, &v, 1));
        OK(tsdbc_flush(c));
    }

    int64_t t1 = day0 + 50000LL;
    float v1 = 99.0f;
    tsdb_unavail u[4];
    unsigned nu = 0;
    CHECK(tsdbc_insert_series(c, s, &t1, &v1, 1) == TSDB_ERR_UNAVAILABLE);
    CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1 && u[0].vol == 0 &&
          u[0].reason == TSDB_WHY_TOO_MANY_PARTS && u[0].retry_after_ms > 0);

    tsdb_values tv = {.type = TSDB_FLOAT32, .values = &v1, .valid = NULL};
    OK(tsdbc_set_compression(c, 1));
    CHECK(tsdbc_insert_values(c, &s, &t1, &tv, 1) == TSDB_ERR_UNAVAILABLE);
    nu = 0;
    CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1 && u[0].vol == 0 && u[0].reason == TSDB_WHY_TOO_MANY_PARTS);

    int64_t tr = day0 + 1500LL;
    CHECK(tsdbc_replace_range(c, s, day0, day0 + 3000LL, &tr, &tv, 1) == TSDB_ERR_UNAVAILABLE);
    nu = 0;
    CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1 && u[0].vol == 0 && u[0].reason == TSDB_WHY_TOO_MANY_PARTS);

    /* Large insert (>= 65536 rows) into capped partition 0 is refused before writing anything. */
    size_t ln = 65600;
    int64_t *lts = malloc(ln * sizeof *lts);
    float *lvs = malloc(ln * sizeof *lvs);
    CHECK(lts && lvs);
    if (lts && lvs) {
        for (size_t i = 0; i < ln; i++)
            lts[i] = day0 + 100000LL + (int64_t)i, lvs[i] = 7.0f;
        CHECK(tsdbc_insert_series(c, s, lts, lvs, ln) == TSDB_ERR_UNAVAILABLE);
        nu = 0;
        CHECK(tsdbc_unavailable(c, u, 4, &nu) == 0 && nu >= 1 && u[0].vol == 0 &&
              u[0].reason == TSDB_WHY_TOO_MANY_PARTS);
    }
    free(lts);
    free(lvs);

    /* Writes to another partition and deletes on the capped partition still pass. */
    int64_t t2 = day1 + 1000LL;
    OK(tsdbc_insert_series(c, s, &t2, &v1, 1));
    OK(tsdbc_delete_range(c, s, day0, day0 + 1000LL));

    /* Nothing from the refused writes was applied. */
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, s, day0, day1, &pts));
    CHECK(pts.n == 7);
    tsdb_points_free(&pts);

    /* Optimize reduces partition 0 below the cap, and inserts resume. */
    OK(tsdbc_optimize(c));
    OK(tsdbc_insert_series(c, s, &t1, &v1, 1));
    OK(tsdbc_query_points(c, s, day0, day1, &pts));
    CHECK(pts.n == 8);
    tsdb_points_free(&pts);

    tsdbc_close(c);
    stop_server(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", base);
    if (system(cmd) != 0)
        failures++;
}
#endif

static int run_cli_count(const char *cli_bin, char *const argv[], bool merge_stderr, const char *needle,
                         size_t *out_lines)
{
    int pfd[2];
    if (pipe(pfd) != 0)
        return -1;
    pid_t pid = fork();
    if (pid < 0) {
        close(pfd[0]);
        close(pfd[1]);
        return -1;
    }
    if (pid == 0) {
        close(pfd[0]);
        dup2(pfd[1], 1);
        if (merge_stderr) {
            dup2(pfd[1], 2);
        } else {
            int dn = open("/dev/null", O_WRONLY);
            if (dn >= 0) {
                dup2(dn, 2);
                close(dn);
            }
        }
        close(pfd[1]);
        execvp(cli_bin, argv);
        _exit(127);
    }
    close(pfd[1]);
    FILE *fp = fdopen(pfd[0], "r");
    size_t matches = 0;
    if (fp) {
        char line[4096];
        while (fgets(line, sizeof line, fp)) {
            if (needle && strstr(line, needle))
                matches++;
        }
        fclose(fp);
    } else {
        close(pfd[0]);
    }
    int st = 0;
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR)
        ;
    if (out_lines)
        *out_lines = matches;
    return (WIFEXITED(st) && WEXITSTATUS(st) == 0) ? 0 : -1;
}

static void test_lossy_proto17(const char *base)
{
    char cmd[2048];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", base);
    if (system(cmd) != 0)
        failures++;
    pid_t srv = start_server(base);
    int fd = raw_connect();
    CHECK(fd >= 0);

    /* HELLO with protocol 17 */
    uint8_t hreq[20] = {0};
    uint32_t v17 = 17;
    memcpy(hreq, &v17, 4);
    hreq[4] = 1;
    uint8_t body[1024];
    uint32_t rid = 0;
    size_t n = 0;
    raw_send(fd, 1, TSDB_OP_HELLO, hreq, sizeof hreq);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && rid == 1 && n >= 4);
    uint32_t sv = 0;
    memcpy(&sv, body, 4);
    CHECK(sv == 17);

    /* SERIES_CREATE_LOSSY (59): create float64 series with 2-entry history */
    uint8_t cr[128] = {0};
    const char *sname = "p17.bound";
    uint16_t nl = (uint16_t)strlen(sname);
    cr[0] = TSDB_FLOAT64;
    cr[1] = 0;
    memcpy(cr + 2, &nl, 2);
    memcpy(cr + 4, sname, nl);
    size_t off = 6 + nl; /* path_len = 0 */
    uint32_t nh = 2;
    memcpy(cr + off, &nh, 4);
    off += 8;
    /* entry 0: BOUND 0.05 from TS_ALL */
    cr[off] = TSDB_LOSSY_BOUND;
    int64_t ft0 = TSDB_LOSSY_TS_ALL;
    double b0 = 0.05;
    memcpy(cr + off + 8, &ft0, 8);
    memcpy(cr + off + 16, &b0, 8);
    off += TSDB_LOSSY_WIRE_REC;
    /* entry 1: STEP10 exp=1 (±0.05) from T0 + 50000 */
    cr[off] = TSDB_LOSSY_STEP10;
    cr[off + 1] = 1;
    int64_t ft1 = T0 + 50000;
    memcpy(cr + off + 8, &ft1, 8);
    off += TSDB_LOSSY_WIRE_REC;
    raw_send(fd, 2, TSDB_OP_SERIES_CREATE_LOSSY, cr, (uint32_t)off);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && rid == 2 && n == 8);
    tsdb_sid sid = 0;
    memcpy(&sid, body, 8);

    /* SERIES_LOSSY_GET (57) */
    raw_send(fd, 3, TSDB_OP_SERIES_LOSSY_GET, &sid, 8);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && n == TSDB_LOSSY_WIRE_REC);
    CHECK(body[0] == TSDB_LOSSY_STEP10 && (int8_t)body[1] == 1);

    /* SERIES_LOSSY_HISTORY (58) */
    raw_send(fd, 4, TSDB_OP_SERIES_LOSSY_HISTORY, &sid, 8);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && n == 8 + 2 * TSDB_LOSSY_WIRE_REC);
    uint32_t hcnt = 0;
    memcpy(&hcnt, body, 4);
    CHECK(hcnt == 2 && body[8] == TSDB_LOSSY_BOUND && body[8 + TSDB_LOSSY_WIRE_REC] == TSDB_LOSSY_STEP10);

    /* SERIES_LOSSY_BOUND (60) */
    uint8_t br[24];
    int64_t bs = T0, be = T0 + 100000;
    memcpy(br, &sid, 8);
    memcpy(br + 8, &bs, 8);
    memcpy(br + 16, &be, 8);
    raw_send(fd, 5, TSDB_OP_SERIES_LOSSY_BOUND, br, 24);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && n == 24);
    double ma = 0, mr = 0;
    uint32_t lf = 0;
    memcpy(&ma, body, 8);
    memcpy(&mr, body + 8, 8);
    memcpy(&lf, body + 16, 4);
    CHECK(lf == TSDB_LOSSY_F_ABS && fabs(ma - 0.05) < 1e-12 && mr == 0.0);

    /* INSERT_VALUES with TSDB_EXACT (bit 3 = 8) stores exact unrounded value; normal insert rounds */
    uint8_t ins[16 + 8 + 8] = {0};
    uint32_t cnt1 = 1;
    int64_t t_ex = T0 + 60000;
    double v_ex = 12.3456789;
    memcpy(ins, &cnt1, 4);
    ins[4] = TSDB_FLOAT64;
    ins[5] = TSDB_EXACT;
    memcpy(ins + 8, &sid, 8);
    memcpy(ins + 16, &t_ex, 8);
    memcpy(ins + 24, &v_ex, 8);
    raw_send(fd, 6, TSDB_OP_INSERT_VALUES, ins, sizeof ins);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0);

    /* Normal insert at t_ex + 1000 rounds to step 0.1 (12.3) */
    int64_t t_rd = T0 + 61000;
    ins[5] = 0;
    memcpy(ins + 16, &t_rd, 8);
    raw_send(fd, 7, TSDB_OP_INSERT_VALUES, ins, sizeof ins);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0);

    /* SERIES_LOSSY_SET (55) + SERIES_LOSSY_SET_MULTI (56) */
    uint8_t sreq[8 + TSDB_LOSSY_WIRE_REC] = {0};
    memcpy(sreq, &sid, 8);
    sreq[8] = TSDB_LOSSY_STEP10;
    sreq[9] = 0; /* coarser: step 1.0 -> ±0.5 */
    int64_t ft2 = T0 + 80000;
    memcpy(sreq + 16, &ft2, 8);
    raw_send(fd, 8, TSDB_OP_SERIES_LOSSY_SET, sreq, sizeof sreq);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && n == 8);

    /* Query via tsdbc client (the newest protocol) + check 128-byte LAST_STATS after agg AND after QUERY_LATEST */
    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    CHECK(tsdbc_server_version(c) == TSDB_PROTOCOL_VERSION);
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    OK(tsdbc_query_agg(c, sid, T0, T0 + 70000, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 2);
    free(bk);
    tsdb_query_stats st;
    OK(tsdbc_last_query_stats(c, &st));
    CHECK(st.lossy_flags == TSDB_LOSSY_F_ABS && fabs(st.max_abs_error - 0.05) < 1e-12);

    tsdb_latest_result lr;
    OK(tsdbc_latest(c, &sid, 1, NULL, &lr));
    CHECK(lr.status == 0 && lr.kind == TSDB_LATEST_VALUE && lr.ts == t_rd && fabs(lr.v.f64 - 12.3) < 1e-6);
    OK(tsdbc_last_query_stats(c, &st));
    CHECK(st.lossy_flags == TSDB_LOSSY_F_ABS && fabs(st.max_abs_error - 0.05) < 1e-12);

    /* P7: a protocol-16 client receives an 88-byte LAST_STATS reply (and refuses TSDB_EXACT). */
    int fd16 = raw_connect();
    CHECK(fd16 >= 0);
    uint32_t v16 = 16;
    memcpy(hreq, &v16, 4);
    raw_send(fd16, 1, TSDB_OP_HELLO, hreq, sizeof hreq);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == 0 && n >= 4);
    memcpy(&sv, body, 4);
    CHECK(sv == 16);
    raw_send(fd16, 2, TSDB_OP_LAST_STATS, NULL, 0);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == 0 && n == TSDB_STATS_REPLY);
    /* TSDB_EXACT on proto 16 is refused with INVALID */
    ins[5] = TSDB_EXACT;
    raw_send(fd16, 3, TSDB_OP_INSERT_VALUES, ins, sizeof ins);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);
    close(fd16);

    /* SERIES_LOSSY_SET_MULTI on two series */
    tsdb_sid s2 = 0;
    OK(tsdbc_series_create(c, "p17.s2", TSDB_FLOAT64, NULL, &s2));
    uint8_t mreq[32 + 16] = {0};
    uint32_t mc = 2;
    memcpy(mreq, &mc, 4);
    mreq[4] = TSDB_LOSSY_STEP10;
    mreq[5] = (uint8_t)(int8_t)-1; /* coarser than step 1.0: step 10.0 */
    int64_t ftm = T0 + 90000;
    memcpy(mreq + 8, &ftm, 8);
    memcpy(mreq + 32, &sid, 8);
    memcpy(mreq + 40, &s2, 8);
    raw_send(fd, 9, TSDB_OP_SERIES_LOSSY_SET_MULTI, mreq, sizeof mreq);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && n == 16);

    /* SERIES_LOSSY_SET_MULTI with malformed id 0 is refused INVALID with nothing mutated */
    tsdb_sid zero_id = 0;
    memcpy(mreq + 40, &zero_id, 8);
    raw_send(fd, 10, TSDB_OP_SERIES_LOSSY_SET_MULTI, mreq, sizeof mreq);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);

    /* SERIES_LOSSY_SET_MULTI partial across two volumes: vol 0 applied (bit 0 clear), vol 1 missing id (bit 1 set) */
    char v2dir[640];
    snprintf(v2dir, sizeof v2dir, "%s.vol2", base);
    uint32_t v2num = 0;
    OK(tsdb_volume_add_dir(base, v2dir, &v2num));
    tsdb_sid s_v2_missing = TSDB_SID(v2num, 99999);
    mreq[5] = (uint8_t)(int8_t)-2; /* step 100.0 (coarser) */
    int64_t ftm2 = T0 + 95000;
    memcpy(mreq + 8, &ftm2, 8);
    memcpy(mreq + 32, &s2, 8);
    memcpy(mreq + 40, &s_v2_missing, 8);
    raw_send(fd, 11, TSDB_OP_SERIES_LOSSY_SET_MULTI, mreq, sizeof mreq);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == TSDB_ERR_PARTIAL);
    unsigned pnv = 0, pne = 0;
    uint32_t pnrows = 0;
    const uint8_t *pbits = NULL;
    CHECK(tsdb_wire_get_partial(body, n, NULL, 0, &pnv, &pnrows, &pbits, NULL, 0, &pne) == 0);
    CHECK(pnrows == 2 && pbits != NULL && (pbits[0] & 1u) == 0 && (pbits[0] & 2u) != 0);

    /* Track L4b: exercise the C client APIs (tsdbc_series_create_lossy*, set_lossy*, get/history/bound,
     * insert_series_values_ex + replace_range_ex with TSDB_WRITE_EXACT) and CLI --server commands. */
    tsdb_lossy c_cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL}; /* ±0.005 */
    tsdb_sid cs1 = 0, cs2 = 0;
    OK(tsdbc_series_create_lossy(c, "cclient.lossy1", TSDB_FLOAT64, NULL, 0, &c_cfg, &cs1));
    tsdb_lossy chist[2] = {
        {.mode = TSDB_LOSSY_BOUND, .band = 0.02, .from_ts = TSDB_LOSSY_TS_ALL},
        {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = T0 + 10000},
    };
    OK(tsdbc_series_create_lossy_history(c, "cclient.lossy2", TSDB_FLOAT64, NULL, 0, chist, 2, &cs2));
    tsdb_lossy got_l = {0};
    OK(tsdbc_series_lossy(c, cs1, &got_l));
    CHECK(got_l.mode == TSDB_LOSSY_STEP10 && got_l.exp == 2);
    tsdb_lossy got_h[4];
    size_t got_hn = 0;
    OK(tsdbc_series_lossy_history(c, cs2, got_h, 4, &got_hn));
    CHECK(got_hn == 2 && got_h[0].mode == TSDB_LOSSY_BOUND && got_h[1].mode == TSDB_LOSSY_STEP10);
    double cma = 0, cmr = 0;
    uint32_t cfl = 0;
    OK(tsdbc_series_lossy_bound(c, cs2, T0, T0 + 20000, &cma, &cmr, &cfl));
    CHECK(cfl == TSDB_LOSSY_F_ABS && fabs(cma - 0.05) < 1e-12);
    /* TSDB_WRITE_EXACT via tsdbc_insert_series_values_ex & tsdbc_replace_range_ex */
    int64_t ts_ex1 = T0 + 15000;
    double val_ex1 = 9.87654321;
    tsdb_values cv_ex = {.type = TSDB_FLOAT64, .values = &val_ex1, .valid = NULL};
    OK(tsdbc_insert_series_values_ex(c, cs1, &ts_ex1, &cv_ex, 1, TSDB_WRITE_EXACT));
    tsdb_latest_result clr;
    OK(tsdbc_latest(c, &cs1, 1, NULL, &clr));
    CHECK(clr.status == 0 && clr.kind == TSDB_LATEST_VALUE && fabs(clr.v.f64 - val_ex1) < 1e-12);
    double val_ex2 = 5.43219876;
    cv_ex.values = &val_ex2;
    OK(tsdbc_replace_range_ex(c, cs1, T0 + 14000, T0 + 16000, &ts_ex1, &cv_ex, 1, TSDB_WRITE_EXACT));
    OK(tsdbc_latest(c, &cs1, 1, NULL, &clr));
    CHECK(clr.status == 0 && clr.kind == TSDB_LATEST_VALUE && fabs(clr.v.f64 - val_ex2) < 1e-12);
    /* W14 duplicate rejection + multi-set */
    tsdb_sid dup_ids[2] = {cs1, cs1};
    size_t mdone = 99;
    tsdb_lossy cm_cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = T0 + 20000};
    CHECK(tsdbc_series_set_lossy_multi(c, dup_ids, 2, &cm_cfg, NULL, &mdone) == TSDB_ERR_INVALID && mdone == 0);
    tsdb_sid ok_ids[2] = {cs1, cs2};
    int64_t meffs[2] = {0, 0};
    OK(tsdbc_series_set_lossy_multi(c, ok_ids, 2, &cm_cfg, meffs, &mdone));
    CHECK(mdone == 2 && meffs[0] == T0 + 20000 && meffs[1] == T0 + 20000);
    /* W14 partial via C client */
    tsdb_sid part_ids[2] = {cs1, s_v2_missing};
    tsdb_lossy cm_cfg2 = {.mode = TSDB_LOSSY_STEP10, .exp = -1, .from_ts = T0 + 25000};
    CHECK(tsdbc_series_set_lossy_multi(c, part_ids, 2, &cm_cfg2, NULL, &mdone) == TSDB_ERR_PARTIAL && mdone == 1);

    /* CLI --server: locate CLI via TSDB_CLI or beside TSDBD (works in build/, build-tsan/, and dist tarball). */
    char cli_bin[1024];
    const char *env_cli = getenv("TSDB_CLI");
    if (env_cli && env_cli[0]) {
        snprintf(cli_bin, sizeof cli_bin, "%s", env_cli);
    } else {
        const char *dbin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
        const char *slash = strrchr(dbin, '/');
        if (slash)
            snprintf(cli_bin, sizeof cli_bin, "%.*s/tsdb", (int)(slash - dbin), dbin);
        else
            snprintf(cli_bin, sizeof cli_bin, "tsdb");
    }
    char srv_addr[64];
    snprintf(srv_addr, sizeof srv_addr, "127.0.0.1:%d", port);
    size_t nmatch = 0;
    {
        char *av[] = {cli_bin, "--no-config", "create", "cli.srv.l", "--type", "float64", "--lossy", "step10:1",
                      "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av, false, NULL, NULL) == 0);
    }
    {
        char *av[] = {cli_bin, "--no-config", "lossy", "cli.srv.l", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av, false, "step10:1", &nmatch) == 0 && nmatch >= 1);
    }
    {
        char *av[] = {cli_bin, "--no-config", "latest", "p17.bound", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av, true, "(lossy)", &nmatch) == 0 && nmatch >= 1);
    }
    {
        char *av[] = {cli_bin, "--no-config", "query", "p17.bound", "0", "9999999999999", "raw", "--server", srv_addr,
                      NULL};
        CHECK(run_cli_count(cli_bin, av, true, "(lossy)", &nmatch) == 0 && nmatch >= 1);
    }
    /* Milestone 2b: lossy rules via C client (ops 61-63) and CLI --server */
    {
        tsdb_lossy rcfg = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
        uint64_t rid = 0;
        OK(tsdbc_lossy_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "srv.rule/", &rcfg, 0, &rid));
        CHECK(rid >= 1);
        tsdb_sid rs1 = 0, rs2 = 0;
        OK(tsdbc_series_create(c, "srv.rule/s1", TSDB_FLOAT64, NULL, &rs1));
        tsdb_lossy rcur = {0};
        OK(tsdbc_series_lossy(c, rs1, &rcur));
        CHECK(rcur.mode == TSDB_LOSSY_BOUND && fabs(rcur.band - 0.05) < 1e-12);
        tsdb_lossy_rule rlist[8];
        size_t rn = 0;
        OK(tsdbc_lossy_rule_list(c, 0, rlist, 8, &rn));
        CHECK(rn == 1 && rlist[0].id == rid && strcmp(rlist[0].pattern, "srv.rule/") == 0);
        OK(tsdbc_lossy_rule_drop(c, 0, rid));
        OK(tsdbc_lossy_rule_list(c, 0, rlist, 8, &rn));
        CHECK(rn == 0);
        OK(tsdbc_series_create(c, "srv.rule/s2", TSDB_FLOAT64, NULL, &rs2));
        OK(tsdbc_series_lossy(c, rs2, &rcur));
        CHECK(rcur.mode == TSDB_LOSSY_NONE);
        /* CLI --server lossy rule add / list */
        char *av_add[] = {cli_bin, "--no-config", "lossy", "rule", "add", "prefix:cli.rule/", "step10:2",
                          "--volume", "0", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av_add, false, "prefix:cli.rule/", &nmatch) == 0 && nmatch >= 1);
        char *av_list[] = {cli_bin, "--no-config", "lossy", "rule", "list", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av_list, false, "prefix:cli.rule/", &nmatch) == 0 && nmatch >= 1);
    }

    /* Phase E1: declared filter modes (deadband / swingdoor) over wire protocol 17 + C client + CLI warnings */
    {
        tsdb_lossy dcfg = {
            .mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 60000};
        tsdb_sid df = 0;
        OK(tsdbc_series_create_lossy(c, "e1.deadband", TSDB_FLOAT64, NULL, 0, &dcfg, &df));
        tsdb_lossy got = {0};
        OK(tsdbc_series_lossy(c, df, &got));
        CHECK(got.mode == TSDB_LOSSY_DEADBAND && got.band == 0.5 && got.max_gap_ms == 60000);

        /* Rule with swinging door + max_gap_ms */
        tsdb_lossy scfg = {
            .mode = TSDB_LOSSY_SWINGDOOR, .band = 0.1, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 300000};
        uint64_t srid = 0;
        OK(tsdbc_lossy_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "e1.sd/", &scfg, 0, &srid));
        tsdb_lossy_rule rlist[16];
        size_t rn = 0;
        OK(tsdbc_lossy_rule_list(c, 0, rlist, 16, &rn));
        bool found_sd = false;
        for (size_t i = 0; i < rn; i++) {
            if (rlist[i].id == srid && rlist[i].cfg.mode == TSDB_LOSSY_SWINGDOOR && rlist[i].cfg.band == 0.1 &&
                rlist[i].cfg.max_gap_ms == 300000)
                found_sd = true;
        }
        CHECK(found_sd);

        /* Invalid filter / max_gap_ms rule configs MUST be rejected client-side without adding a NONE rule. */
        size_t rn_before = rn;
        uint64_t bad_rid = 999;
        tsdb_lossy bad_neg_band = {
            .mode = TSDB_LOSSY_DEADBAND, .band = -0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 0};
        CHECK(tsdbc_lossy_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "e1.bad/", &bad_neg_band, 0, &bad_rid) ==
              TSDB_ERR_INVALID);
        tsdb_lossy bad_neg_gap = {
            .mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = -1};
        CHECK(tsdbc_lossy_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "e1.bad/", &bad_neg_gap, 0, &bad_rid) ==
              TSDB_ERR_INVALID);
        tsdb_lossy bad_q_gap = {
            .mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 1000};
        CHECK(tsdbc_lossy_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "e1.bad/", &bad_q_gap, 0, &bad_rid) ==
              TSDB_ERR_INVALID);
        size_t rn_after = 0;
        OK(tsdbc_lossy_rule_list(c, 0, rlist, 16, &rn_after));
        CHECK(rn_after == rn_before);

        /* Insert one exact row (never rounded/filtered by server) and verify CLI warnings on query & latest */
        int64_t t_db = T0 + 1000;
        double v_db = 42.1234567;
        tsdb_values dv = {.type = TSDB_FLOAT64, .values = &v_db, .valid = NULL};
        OK(tsdbc_insert_series_values(c, df, &t_db, &dv, 1));
        tsdb_latest_result dlr;
        OK(tsdbc_latest(c, &df, 1, NULL, &dlr));
        CHECK(dlr.kind == TSDB_LATEST_VALUE && dlr.v.f64 == v_db);
        tsdb_query_stats dst;
        OK(tsdbc_last_query_stats(c, &dst));
        CHECK((dst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(dst.max_abs_error - 0.5) < 1e-12);

        char *av_q[] = {cli_bin, "--no-config", "query", "e1.deadband", "0", "9999999999999", "raw", "--server",
                        srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av_q, true,
                            "rows filtered (deadband ±0.5): counts, sums and plain means count kept rows only; use "
                            "the TWA",
                            &nmatch) == 0 &&
              nmatch >= 1);
        char *av_l[] = {cli_bin, "--no-config", "latest", "e1.deadband", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av_l, true,
                            "rows filtered (deadband ±0.5): counts, sums and plain means count kept rows only; use "
                            "the TWA",
                            &nmatch) == 0 &&
              nmatch >= 1);
        /* CLI create/set with deadband:E[:MAX_GAP] and swingdoor:E[:MAX_GAP] */
        char *av_c1[] = {cli_bin, "--no-config", "create", "e1.cli.db", "--type", "float64", "--lossy",
                         "deadband:0:60s", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av_c1, false, "deadband:0:60000ms", &nmatch) == 0 && nmatch >= 1);
        char *av_c2[] = {cli_bin, "--no-config", "create", "e1.cli.sd", "--type", "float64", "--lossy",
                         "swingdoor:0.1:5m", "--server", srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av_c2, false, "swingdoor:0.1:300000ms", &nmatch) == 0 && nmatch >= 1);
    }

    /* MUST-FIX 1 regression: remote `tsdb query ... raw --server` on a TSDB_STATE series with a long state name
     * (>15 bytes) must not call tsdbc_state_name() inside the streaming callback (small AND >16384 rows). */
    tsdb_sid st_sid = 0;
    OK(tsdbc_series_create(c, "cli.srv.state", TSDB_STATE, NULL, &st_sid));
    const char *long_state = "LONG_RUNNING_STATE_NAME_OVER_15_CHARS";
    uint32_t st_code = 0;
    OK(tsdbc_state(c, st_sid, long_state, &st_code));
    enum { NST_SMALL = 5, NST_BIG = 17000 };
    int64_t *st_ts = malloc(NST_BIG * sizeof *st_ts);
    uint32_t *st_vals = malloc(NST_BIG * sizeof *st_vals);
    CHECK(st_ts && st_vals);
    for (int i = 0; i < NST_BIG; i++) {
        st_ts[i] = T0 + (int64_t)i * 1000;
        st_vals[i] = st_code;
    }
    tsdb_values st_col = {.type = TSDB_STATE, .values = st_vals, .valid = NULL};
    OK(tsdbc_insert_series_values(c, st_sid, st_ts, &st_col, NST_SMALL));
    {
        char *av[] = {cli_bin, "--no-config", "query", "cli.srv.state", "0", "9999999999999", "raw", "--server",
                      srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av, false, long_state, &nmatch) == 0 && nmatch == NST_SMALL);
    }
    OK(tsdbc_insert_series_values(c, st_sid, st_ts + NST_SMALL, &(tsdb_values){TSDB_STATE, st_vals + NST_SMALL, NULL},
                                  NST_BIG - NST_SMALL));
    {
        char *av[] = {cli_bin, "--no-config", "query", "cli.srv.state", "0", "9999999999999", "raw", "--server",
                      srv_addr, NULL};
        CHECK(run_cli_count(cli_bin, av, false, long_state, &nmatch) == 0 && nmatch == NST_BIG);
    }
    free(st_ts);
    free(st_vals);

    close(fd);
    tsdbc_close(c);
    stop_server(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", base, v2dir);
    if (system(cmd) != 0)
        failures++;
}

static void test_summary_proto17(const char *base)
{
    char cmd[2048];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", base);
    if (system(cmd) != 0)
        failures++;
    pid_t srv = start_server(base);
    int fd = raw_connect();
    CHECK(fd >= 0);

    /* HELLO with protocol 17 */
    uint8_t hreq[20] = {0};
    uint32_t v17 = 17;
    memcpy(hreq, &v17, 4);
    hreq[4] = 1;
    uint8_t body[4096];
    uint32_t rid = 0;
    size_t n = 0;
    raw_send(fd, 1, TSDB_OP_HELLO, hreq, sizeof hreq);
    CHECK(raw_reply(fd, &rid, body, sizeof body, &n) == 0 && rid == 1 && n >= 4);

    /* Connect via C client too */
    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));

    /* Create float64 series and insert old rows (well below 3-day horizon) + recent rows */
    tsdb_sid s = 0;
    OK(tsdbc_series_create(c, "sum.p17", TSDB_FLOAT64, NULL, &s));
    int64_t t_old = 1704067200000LL; /* 2024-01-01T00:00:00Z, well below 3d horizon */
    int64_t iv = 300000LL;           /* 5 minutes */
    int64_t ts[10];
    double vals[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = t_old + (int64_t)i * 60000LL;
        vals[i] = 10.0 + (double)i;
    }
    tsdb_values tv = {TSDB_FLOAT64, vals, NULL};
    OK(tsdbc_insert_series_values(c, s, ts, &tv, 10));

    /* SERIES_SUMMARY_SET (64) & SERIES_SUMMARY_GET (65) via C client */
    tsdb_summary_policy pol = {TSDB_SUMMARY_MIN_HORIZON_MS, iv};
    OK(tsdbc_series_set_summary(c, s, &pol));
    tsdb_summary_policy got = {0, 0};
    OK(tsdbc_series_summary(c, s, &got));
    CHECK(got.summarize_after_ms == pol.summarize_after_ms && got.interval_ms == pol.interval_ms);

    /* D6: write below summary horizon returns TSDB_ERR_SUMMARIZED (-20) over wire */
    int64_t t_late = t_old + 123000LL;
    double v_late = 99.0;
    tsdb_values tv_late = {TSDB_FLOAT64, &v_late, NULL};
    CHECK(tsdbc_insert_series_values(c, s, &t_late, &tv_late, 1) == TSDB_ERR_SUMMARIZED);

    /* Aligned QUERY_BUCKETS (5m) succeeds and reports summary stats in LAST_STATS */
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    OK(tsdbc_query_agg_ex(c, s, t_old, t_old + 2 * iv, iv, NULL, &bk, &nb));
    CHECK(nb == 2 && bk[0].count == 5 && bk[1].count == 5);
    tsdb_query_stats qs = {0};
    OK(tsdbc_last_query_stats(c, &qs));
    CHECK((qs.lossy_flags & TSDB_LOSSY_F_SUMMARY) != 0);
    CHECK((qs.lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX) == 0);
    CHECK(qs.rows_from_summary == 10 && qs.granules_from_summary == 2);
    free(bk);
    bk = NULL;

    /* Finer QUERY_BUCKETS (1m) refused without TSDB_QOPT_APPROXIMATE */
    CHECK(tsdbc_query_agg_ex(c, s, t_old, t_old + 2 * iv, 60000LL, NULL, &bk, &nb) == TSDB_ERR_INVALID);

    /* Finer QUERY_BUCKETS (1m) succeeds WITH TSDB_QOPT_APPROXIMATE and sets TSDB_LOSSY_F_SUMMARY_APPROX */
    tsdb_query_opts aq = {TSDB_ASC, 0, TSDB_QOPT_APPROXIMATE};
    OK(tsdbc_query_agg_ex(c, s, t_old, t_old + 2 * iv, 60000LL, &aq, &bk, &nb));
    CHECK(nb >= 2);
    memset(&qs, 0, sizeof qs);
    OK(tsdbc_last_query_stats(c, &qs));
    CHECK((qs.lossy_flags & (TSDB_LOSSY_F_SUMMARY | TSDB_LOSSY_F_SUMMARY_APPROX)) ==
          (TSDB_LOSSY_F_SUMMARY | TSDB_LOSSY_F_SUMMARY_APPROX));
    CHECK(qs.rows_from_summary == 10);
    free(bk);
    bk = NULL;

    /* QUERY_BOUNDS: refused unaligned, succeeds with TSDB_QOPT_APPROXIMATE */
    int64_t bnds[2] = {t_old + 60000LL, t_old + 240000LL};
    CHECK(tsdbc_query_bounds(c, s, t_old, t_old + iv, bnds, 2, NULL, &bk, &nb) == TSDB_ERR_INVALID);
    OK(tsdbc_query_bounds(c, s, t_old, t_old + iv, bnds, 2, &aq, &bk, &nb));
    free(bk);
    bk = NULL;

    /* QUERY_TWA: refused finer without approximate, succeeds with TSDB_QOPT_APPROXIMATE */
    tsdb_twa_bucket *tb = NULL;
    tsdb_twa_opts tw_strict = {.method = TSDB_TWA_STEP, .order = TSDB_ASC, .flags = 0};
    tsdb_twa_opts tw_approx = {.method = TSDB_TWA_STEP, .order = TSDB_ASC, .flags = TSDB_QOPT_APPROXIMATE};
    CHECK(tsdbc_query_twa(c, s, t_old, t_old + 2 * iv, 60000LL, &tw_strict, &tb, &nb) == TSDB_ERR_INVALID);
    OK(tsdbc_query_twa(c, s, t_old, t_old + 2 * iv, 60000LL, &tw_approx, &tb, &nb));
    memset(&qs, 0, sizeof qs);
    OK(tsdbc_last_query_stats(c, &qs));
    CHECK((qs.lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX) != 0);
    free(tb);

    /* QUERY_MULTI with TSDB_QOPT_APPROXIMATE */
    tsdb_multi_query mq = {.kind = TSDB_MULTI_BUCKETS,
                           .start = t_old,
                           .end = t_old + 2 * iv,
                           .interval_ms = 60000LL,
                           .opts = aq};
    tsdb_series_result *mr = NULL;
    OK(tsdbc_query_multi_collect(c, &mq, &s, 1, NULL, &mr));
    CHECK(mr != NULL && mr[0].status == 0);
    tsdbc_series_results_free(mr, 1);

    /* SUMMARY_RULE_ADD (66), SUMMARY_RULE_LIST (68), SUMMARY_RULE_DROP (67) */
    uint64_t rule_id = 0;
    OK(tsdbc_summary_rule_add(c, 0, TSDB_LOSSY_SEL_PREFIX, "auto.sum.", &pol, 0, &rule_id));
    CHECK(rule_id > 0);
    tsdb_summary_rule rules[8];
    size_t rcnt = 0;
    OK(tsdbc_summary_rule_list(c, 0, rules, 8, &rcnt));
    CHECK(rcnt == 1 && rules[0].id == rule_id && rules[0].volume == 0 &&
          rules[0].sel_kind == TSDB_LOSSY_SEL_PREFIX && strcmp(rules[0].pattern, "auto.sum.") == 0 &&
          rules[0].policy.interval_ms == iv);
    tsdb_sid s2 = 0;
    OK(tsdbc_series_create(c, "auto.sum.temp", TSDB_FLOAT64, NULL, &s2));
    tsdb_summary_policy p2 = {0, 0};
    OK(tsdbc_series_summary(c, s2, &p2));
    CHECK(p2.summarize_after_ms == pol.summarize_after_ms && p2.interval_ms == pol.interval_ms);
    OK(tsdbc_summary_rule_drop(c, 0, rule_id));
    OK(tsdbc_summary_rule_list(c, 0, rules, 8, &rcnt));
    CHECK(rcnt == 0);

    /* Protocol-16 client MUST have ops 64..68 and approximate flag bits rejected with TSDB_ERR_INVALID */
    int fd16 = raw_connect();
    CHECK(fd16 >= 0);
    uint8_t h16[20] = {0};
    uint32_t v16 = 16, sv = 0;
    memcpy(h16, &v16, 4);
    h16[4] = 1;
    raw_send(fd16, 1, TSDB_OP_HELLO, h16, sizeof h16);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == 0 && n >= 4);
    memcpy(&sv, body, 4);
    CHECK(sv == 16);

    uint8_t req_set[24] = {0};
    memcpy(req_set, &s, 8);
    raw_send(fd16, 2, TSDB_OP_SERIES_SUMMARY_SET, req_set, sizeof req_set);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);
    raw_send(fd16, 3, TSDB_OP_SERIES_SUMMARY_GET, &s, 8);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);
    uint8_t req_radd[TSDB_SUMMARY_RULE_ADD_HDR] = {0};
    memcpy(req_radd + 16, &pol.summarize_after_ms, 8);
    memcpy(req_radd + 24, &pol.interval_ms, 8);
    raw_send(fd16, 4, TSDB_OP_SUMMARY_RULE_ADD, req_radd, sizeof req_radd);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);
    uint8_t req_rdrop[12] = {0};
    uint64_t one64 = 1;
    memcpy(req_rdrop + 4, &one64, 8);
    raw_send(fd16, 5, TSDB_OP_SUMMARY_RULE_DROP, req_rdrop, sizeof req_rdrop);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);
    uint32_t zero32 = 0;
    raw_send(fd16, 6, TSDB_OP_SUMMARY_RULE_LIST, &zero32, 4);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);

    /* Proto-16 QUERY_BUCKETS with TSDB_QFIELDS_APPROX rejected */
    uint8_t qb[49] = {0};
    memcpy(qb, &s, 8);
    memcpy(qb + 8, &t_old, 8);
    int64_t tend = t_old + 2 * iv;
    memcpy(qb + 16, &tend, 8);
    memcpy(qb + 24, &iv, 8);
    qb[48] = TSDB_QFIELDS_APPROX;
    raw_send(fd16, 7, TSDB_OP_QUERY_BUCKETS, qb, sizeof qb);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);

    /* Proto-16 QUERY_MULTI with TSDB_MULTI_WIRE_APPROX rejected */
    uint8_t qm[TSDB_MULTI_HEADER + 8 + 48] = {0};
    qm[0] = TSDB_OP_QUERY_BUCKETS;
    qm[1] = TSDB_MULTI_WIRE_APPROX;
    uint32_t one32 = 1, tlen32 = 48;
    memcpy(qm + 4, &one32, 4);
    memcpy(qm + 16, &tlen32, 4);
    memcpy(qm + TSDB_MULTI_HEADER, &s, 8);
    memcpy(qm + TSDB_MULTI_HEADER + 8, qb, 48);
    raw_send(fd16, 8, TSDB_OP_QUERY_MULTI, qm, sizeof qm);
    CHECK(raw_reply(fd16, &rid, body, sizeof body, &n) == TSDB_ERR_INVALID);

    close(fd16);
    close(fd);
    tsdbc_close(c);
    stop_server(srv);
    if (system(cmd) != 0)
        failures++;
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN); /* a check failing on a connection the server closed must not end the run */
    th_watchdog("test_server", 900);
    char dir[512];
    snprintf(dir, sizeof dir, "%s/tsdbd-test-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    char cmd[1300];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s.volume'", dir, dir);
    if (system(cmd) != 0)
        return 1;
    pid_t srv = start_server(dir);

    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    tsdb_sid a, b, again;
    OK(tsdbc_series_create_ex(c, "tank.level_bar", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &a));
    OK(tsdbc_series_create_ex(c, "pump.flow_m3h", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &b));
    OK(tsdbc_series(c, "tank.level_bar", 0, &again));
    CHECK(again == a && a != b);
    CHECK(tsdbc_series(c, "missing", 0, &again) == TSDB_ERR_NOTFOUND);
    char name[64];
    OK(tsdbc_series_name(c, b, name, sizeof name));
    CHECK(strcmp(name, "pump.flow_m3h") == 0);
    char vol[600];
    snprintf(vol, sizeof vol, "%s.volume", dir);
    tsdb_sid onvol;
    /* a client cannot choose where the server writes: a path that is no volume is NOTFOUND and creates
     * nothing, a newline (which split the VOLUMES line, so the database never opened again) is INVALID */
    struct stat vst;
    CHECK(tsdbc_series_at(c, "remote.on_volume", vol, &onvol) == TSDB_ERR_NOTFOUND);
    CHECK(tsdbc_series_create(c, "remote.on_volume", TSDB_INT64, vol, &onvol) == TSDB_ERR_NOTFOUND);
    CHECK(stat(vol, &vst) != 0 && errno == ENOENT);
    char evil[700];
    snprintf(evil, sizeof evil, "%s.vol\ny", dir);
    CHECK(tsdbc_series_at(c, "evil", evil, &onvol) == TSDB_ERR_INVALID);
    CHECK(stat(evil, &vst) != 0 && errno == ENOENT);
    CHECK(tsdbc_series(c, "remote.on_volume", 0, &onvol) == TSDB_ERR_NOTFOUND);
    uint32_t vnum;
    OK(tsdb_volume_add_dir(dir, vol, &vnum)); /* the operator adds it (tsdb-cli volume add) */
    CHECK(vnum == 1);
    OK(tsdbc_series_at(c, "remote.on_volume", vol, &onvol));
    int64_t vt = T0;
    float vv = 3.5f;
    OK(tsdbc_insert_series(c, onvol, &vt, &vv, 1));
    tsdb_points vp;
    OK(tsdbc_query_points(c, onvol, INT64_MIN, INT64_MAX, &vp));
    CHECK(vp.n == 1 && vp.values[0] == 3.5f);
    free(vp.ts);
    free(vp.values);

    /* one series, large enough to stream in several chunks */
    enum { N = 200000 };
    int64_t *ts = malloc(N * sizeof *ts);
    float *v = malloc(N * sizeof *v);
    for (int i = 0; i < N; i++) {
        ts[i] = T0 + (int64_t)i * 1000;
        v[i] = (float)(i % 1000) / 10.0f;
    }
    OK(tsdbc_insert_series(c, a, ts, v, N));

    /* rows of several series in one batch, and a pipelined rewrite of the same keys */
    tsdb_sid s2[3] = {b, b, a};
    int64_t t2[3] = {T0, T0 + 1000, T0};
    float v2[3] = {1.5f, 2.5f, -7.0f};
    OK(tsdbc_insert_async(c, s2, t2, v2, 3));
    v2[1] = 9.0f;
    OK(tsdbc_insert_async(c, s2, t2, v2, 3));
    OK(tsdbc_wait(c));

    tsdb_points p;
    OK(tsdbc_query_points(c, a, INT64_MIN, INT64_MAX, &p));
    CHECK(p.n == N);
    CHECK(p.n > 0 && p.values[0] == -7.0f); /* replaced through the network too */
    bool same = true;
    for (size_t i = 1; i < p.n; i++)
        same &= p.ts[i] == ts[i] && p.values[i] == v[i];
    CHECK(same);
    free(p.ts);
    free(p.values);
    OK(tsdbc_query_points(c, b, INT64_MIN, INT64_MAX, &p));
    CHECK(p.n == 2 && p.values[1] == 9.0f);
    free(p.ts);
    free(p.values);

    /* aggregates against a local computation */
    tsdb_bucket *bk;
    size_t nb;
    OK(tsdbc_query_agg(c, a, T0, T0 + 3600000, 60000, &bk, &nb));
    CHECK(nb == 60);
    bool agg_ok = true;
    for (size_t k = 0; k < nb; k++) {
        double sum = 0;
        float mn = INFINITY, mx = -INFINITY;
        for (int i = (int)k * 60; i < (int)k * 60 + 60; i++) {
            float x = i == 0 ? -7.0f : v[i];
            sum += x;
            mn = fminf(mn, x);
            mx = fmaxf(mx, x);
        }
        agg_ok &= bk[k].start == T0 + (int64_t)k * 60000 && bk[k].count == 60 && fabs(bk[k].sum - sum) < 1e-6 &&
                  bk[k].min == mn && bk[k].max == mx;
    }
    CHECK(agg_ok);
    free(bk);

    /* newest first with a limit, and calendar grouping in a time zone, over the wire */
    tsdb_query_opts desc = {TSDB_DESC, 5};
    OK(tsdbc_query_points_ex(c, a, INT64_MIN, INT64_MAX, &desc, &p));
    CHECK(p.n == 5 && p.ts[0] == ts[N - 1] && p.ts[4] == ts[N - 5]);
    free(p.ts);
    free(p.values);
    tsdb_group day = {TSDB_DAY, 1, "Europe/Oslo"};
    tsdb_query_opts last2 = {TSDB_DESC, 2};
    OK(tsdbc_query_group(c, a, INT64_MIN, INT64_MAX, &day, &last2, &bk, &nb));
    CHECK(nb == 2 && bk[0].start > bk[1].start && bk[0].start - bk[1].start == 86400000);
    free(bk);

    /* stopping a streamed query early leaves the connection usable */
    counter k = {0, 0, 1, 0, true};
    CHECK(tsdbc_query_raw(c, a, INT64_MIN, INT64_MAX, count_rows, &k) == TSDB_ERR_STOPPED);
    CHECK(k.calls == 1 && k.rows < N);
    k = (counter){0, 0, 0, 0, true};
    OK(tsdbc_query_raw(c, a, T0 + 5000, T0 + 15000, count_rows, &k));
    CHECK(k.rows == 10 && k.ordered);
    CHECK(tsdbc_query_agg(c, a, T0, T0 + 1, -5, &bk, &nb) == TSDB_ERR_INVALID);

    tsdb_stats st;
    OK(tsdbc_stats(c, &st));
    CHECK(st.rows + st.memtable_rows >= (uint64_t)N + 2);
    OK(tsdbc_flush(c));
    OK(tsdbc_commit(c));

    /* concurrent clients, pipelining */
    enum { NC = 8 };
    pthread_t th[NC];
    cjob jobs[NC];
    for (int i = 0; i < NC; i++) {
        char sname[32];
        snprintf(sname, sizeof sname, "vib.%d", i);
        OK(tsdbc_series(c, sname, 1, &jobs[i].id));
        jobs[i].errors = 0;
        pthread_create(&th[i], NULL, client_thread, &jobs[i]);
    }
    for (int i = 0; i < NC; i++) {
        pthread_join(th[i], NULL);
        CHECK(jobs[i].errors == 0);
    }

    /* garbage on another connection is dropped; the server stays up */
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    CHECK(connect(fd, (struct sockaddr *)&sa, sizeof sa) == 0);
    uint8_t junk[16] = {0xff, 0xff, 0xff, 0xff, 1, 2, 3};
    CHECK(write(fd, junk, sizeof junk) == (ssize_t)sizeof junk);
    char tmp[16];
    CHECK(read(fd, tmp, sizeof tmp) <= 0); /* closed by the server */
    close(fd);

    test_close(c);
    test_framing();
    test_hello();
    test_old_server(TSDB_PROTOCOL_MIN - 1);
    test_old_server(5);
    test_types(c);
    test_wide_ids(c);
    test_topology_single(c);
    test_nan(c);
    test_lttb_remote(c);
    test_pack_roundtrip();
    test_packed_inserts(c);
    test_bounds(c, a, N);
    test_twa(c);
    test_limits_remote(c);
    test_spread_remote(c);
    test_wide_local_ranges(c);
    test_delete(c);
    test_frame_cap(c);
    test_latest_remote(c);
    test_latest_old_server();
    test_latest_by_name_lookup();

    OK(tsdbc_stats(c, &st));
    tsdbc_close(c);

    stop_server(srv);

    /* Regression: the listening socket outlived a stopped server for a moment
     * (io_uring held it), so a server restarted at once could not bind, or
     * clients reached the old listener and lost their connection. */
    for (int i = 0; i < 5; i++) {
        srv = start_server(dir);
        tsdbc *c3;
        OK(tsdbc_connect("127.0.0.1", port, &c3));
        CHECK(count_of(c3, a) == N);
        tsdbc_close(c3);
        stop_server(srv);
    }


    /* everything is on disk */
    tsdb_options o;
    tsdb_options_init(&o);
    o.read_only = 1;
    tsdb *db;
    if (tsdb_open(dir, &o, &db) == 0) {
        tsdb_bucket *bb;
        size_t n2;
        CHECK(tsdb_query_agg(db, a, INT64_MIN, INT64_MAX, 0, &bb, &n2) == 0 && n2 == 1 && bb[0].count == N);
        free(bb);
        tsdb_close(db);
    } else {
        CHECK(!"reopen");
    }
    if (system(cmd) != 0)
        return 1;
    free(ts);
    free(v);

    printf("concurrent writes to the same keys\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-samekeys-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_same_keys(dir);
    printf("fail-stop after a WAL write error\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-failstop-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
#ifdef __APPLE__
    printf("  (fail-stop under the crashfs shim: skipped on macOS, it needs LD_PRELOAD)\n");
    (void)test_wal_failstop;
#else
    test_wal_failstop(dir);
#endif
    printf("small writes waiting for a large write leave workers for queries\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-fence-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
#ifdef TSDB_TEST_HOOKS
    test_fence_workers(dir);
#else
    printf("  (skipped: built without TSDB_TEST_HOOKS)\n");
    (void)test_fence_workers;
#endif
    printf("an error after rows: the error's frame carries none\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-ear-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
#ifdef TSDB_TEST_HOOKS
    test_error_after_rows(dir);
#else
    printf("  (skipped: built without TSDB_TEST_HOOKS)\n");
    (void)test_error_after_rows;
#endif
    printf("prometheus metrics\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-metrics-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_metrics(dir);
    snprintf(dir, sizeof dir, "%s/tsdbd-metrics2-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_metrics_more(dir);
    printf("hostile clients and flags\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-hostile-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_hostile(dir);
    printf("the LTTB threshold cap\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-lttbcap-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_lttb_cap(dir);
    printf("STATUS buffer growth and wire output\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-status-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_status_buf_and_wire(dir);
    printf("high connection / SQE burst pressure\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-burst-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_uring_pressure(dir);
    printf("zero-copy large frames, backpressure wakeups, and short-request burst\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-zc-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_zerocopy_and_backpressure(dir);
    printf("standalone tier FULL (WHY_FULL, STATUS, TOPOLOGY, metrics)\n");
#if defined(TSDB_EC) && defined(TSDB_TEST_HOOKS)
    snprintf(dir, sizeof dir, "%s/tsdbd-tierfull-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_tier_full(dir);
#else
    printf("  (skipped: requires TSDB_EC and TSDB_TEST_HOOKS)\n");
#endif
    printf("per-partition part-count cap (TSDB_WHY_TOO_MANY_PARTS)\n");
#ifdef TSDB_TEST_HOOKS
    snprintf(dir, sizeof dir, "%s/tsdbd-partcap-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_parts_cap(dir);
#else
    printf("  (skipped: requires TSDB_TEST_HOOKS)\n");
#endif
    printf("protocol 17 lossy ops, TSDB_EXACT & LAST_STATS P7\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-lossy17-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_lossy_proto17(dir);
    printf("protocol 17 summary ops, TSDB_QOPT_APPROXIMATE & proto-16 rejection\n");
    snprintf(dir, sizeof dir, "%s/tsdbd-sum17-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    test_summary_proto17(dir);
    if (failures) {
        printf("FAILED: %d checks\n", failures);
        return 1;
    }
    printf("server tests passed\n");
    return 0;
}

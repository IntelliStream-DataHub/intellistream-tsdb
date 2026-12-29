/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd: serves a tsdb directory over TCP (protocol in tsdb_protocol.h).
 *
 * One thread runs the event loop: one recv and at most one send in flight per
 * connection, and an eventfd through which workers report (a lock-free stack of
 * notes, see notify). The loop runs on
 * io_uring, or on epoll where io_uring is not allowed (RHEL and AlmaLinux 10
 * disable it by default); --io auto (the default) tries io_uring and falls
 * back to epoll when the kernel refuses it. Only how bytes move differs: see
 * "event loop" below. Connections are accepted by a thread of their own with a
 * plain accept(), not through the ring: a pending io_uring accept keeps the
 * listening socket alive until the ring is torn down, which for a killed
 * process happens some time after its death, and meanwhile a restarted server
 * cannot bind and clients connect to a listener nobody serves. Database calls may block (fsync, decoding),
 * so complete request frames go to a pool of worker threads.
 *
 * A connection's requests run in order, one at a time, which keeps "last
 * write wins" for clients that pipeline. Workers append replies to the
 * connection's output buffer; a worker streaming a large result waits while
 * that buffer is over OUT_CAP, so a slow client cannot make the server buffer
 * without bound. Who sends a connection's output is decided under its lock:
 * while the event loop has nothing of it in flight, the worker sends what it
 * appended itself, without blocking (out_send: one loop thread cannot do the
 * kernel's TCP transmit of every small reply); what such a send leaves, on a
 * full socket buffer or an error, goes to the event loop, which then sends
 * everything until it has drained the output (tx_loop), the worker meanwhile
 * only appending. The one QUERY_MULTI streaming at a time hands its batches to
 * the event loop, which sends them while the worker computes (streaming_conns).
 *
 *   tsdbd --dir /data/sensors [--listen 127.0.0.1] [--port 7070] [--port-file FILE] [--workers N]
 *         [--wal-sync-ms 0] [--no-fsync] [--read-only | --follow] [--io auto|uring|epoll]
 *         [--verify-checksums] [--pin-index] [--metrics-port N|auto [--metrics-bind ADDR]]
 *         [--cluster --cluster-secret-file F [--peer-port 7071|0] [--peer-listen ADDR] [--advertise HOST]
 *          [--rack NAME]]
 *
 * --cluster runs the cluster thread (cluster.c, docs/design-cluster.md): the metadata group on a peer port of its
 * own (--peer-port, default the client port + 1; bound to --peer-listen, default --listen), with its files in
 * DIR/meta/. --advertise is the host other servers and clients reach this one at (default --listen, which must then
 * not be a wildcard). --peer-advertise HOST:PORT is the peer address put in the metadata instead of that host and the
 * real peer port (a proxy in front of the peer port: tests/jepsen/jepsen_cluster.c). Step 1 of the design: the engine and the client port are unchanged.
 *
 * --no-stats turns the statistics of what is stored off (no sweeper thread, no query counters, no column totals
 * in the metrics; docs/design-stats.md). On by default: the sweeper follows the open.
 *
 * --metrics-port serves Prometheus metrics (GET /metrics) on a port of its own, from a
 * thread of its own: see metrics.c. Off by default; binds to --listen unless --metrics-bind.
 *
 * --verify-checksums checks each granule's checksum before a query decodes it
 * (off by default: meant for storage without checksums of its own). Without it, a directory on ext2/3/4 or
 * XFS (macOS: APFS or HFS+), which keep no checksums of the data, gets a line at startup that says so (fs_warn).
 * --pin-index keeps each part's granule index and tombstones in memory as the open checked them (about 32 to 51
 * bytes per granule; the tsdb_pinned_index_bytes metric), so damage that reaches a part file later cannot change
 * which granules a query reads or the statistics it answers from. Off by default: then they are read in place.
 *
 * --port 0 binds a port the kernel chooses; --port-file FILE then holds "PORT PID" (written to a temporary file
 * and renamed once the listener is up; an old FILE is removed at start), and the banner names the real port.
 * Scripts and tests start servers this way and never compute a port, so two of them cannot collide.
 * --metrics-port auto does the same for the metrics port, which the file then names as a third number.
 * With --cluster the file names the peer port as a fourth ("PORT PID MPORT PEER_PORT", MPORT 0 without metrics).
 *
 * --follow serves queries from a directory another process writes (on this
 * host or another one, over NFS), following its parts and WAL as they change.
 *
 * Connections: up to --max-connections (default 10000) at once, each costing a
 * descriptor (the soft limit is raised to the hard one at start) and 16 KB
 * of receive buffer while idle. Requests run on --workers threads; requests
 * beyond that wait in their connection's queue.
 *
 * Signals: SIGTERM and SIGINT stop it cleanly (requests in progress finish,
 * the memtable is flushed, exit status 0); SIGPIPE is ignored, and so is SIGHUP unless --tenants names a file, which
 * it reads again.
 * With --exit-with-parent it stops the same way once its parent process is gone: a test's server must not outlive
 * the test (killed tests left servers holding io_uring rings for hours). The tick compares getppid() with the
 * parent at start; not PR_SET_PDEATHSIG, which fires when the spawning thread ends, and Rust, Java and Python
 * tests start servers from threads that end while the test goes on. Harnesses pass --exit-with-parent=PID, their
 * own pid, and tsdbd refuses to start under any other parent: a launcher gone before the options are read would
 * otherwise leave a subreaper (systemd --user) as the parent to follow, which never exits.
 *
 * Fail-stop: when a storage error puts the database in its failed state
 * (tsdb_failed: a failed WAL write or fsync and the like, after which it is
 * unknown what reached the disk) writes return TSDB_ERR_IO, which clients
 * already know. The server then logs one line, stops accepting connections,
 * lets the replies in flight go out for a moment and exits with status 1:
 * only a reopen recovers, so a supervisor restarts it (or a standby takes over).
 * After SIGKILL a new server can start on the same port and directory at once.
 *
 * Memory: a request is held from its first byte until a worker has run it. Requests waiting to run (their payload
 * and REQ_OVERHEAD each, so empty frames count too), receive buffers grown past IN_KEEP (64 KB; a frame larger
 * than that gets a buffer of exactly its size when its length arrives) and packed inserts being unpacked all count
 * against --max-request-memory (default an eighth of the RAM, at least 1024 MB). A connection that would start a
 * large frame beyond it is not read from until memory frees (unless nothing else holds any, so one frame always
 * fits), and neither is one with requests waiting while the total is over it; a packed insert waits to unpack
 * while the total would exceed it, unless no other is unpacking. Outside it: up to IN_KEEP of receive buffer per
 * connection, and the replies waiting for a client that does not read them (two buffers per connection, the one
 * being sent and the one its worker fills, each up to OUT_CAP + OUT_PIECE: a larger reply goes in pieces, its
 * worker waiting between them; a connection whose output has not moved for --send-timeout seconds is closed, whether
 * a worker waits on it or the whole reply already fits; a client that keeps reading, however slowly, keeps it, and
 * time the server itself was stopped does not count). A connection with more than PIPE_CAP of requests (or MULTI_QUEUED
 * multi-series queries) waiting reads no more until they run, so a CANCEL behind them waits too, and one whose
 * frame has been started but not completed for --frame-timeout seconds
 * (default 60) while the server waits for its bytes is closed (slow senders); time the server itself held the
 * connection unread does not count. Replies never exceed a frame: a result too large for one is
 * TSDB_ERR_TOO_MANY_BUCKETS. A logged-in client can still hold the whole limit with large frames it sends slowly,
 * for --frame-timeout at a time, making others' large frames wait; before login a connection holds at most two
 * frames of TSDB_PRELOGIN_MAX bytes and is closed after --login-timeout (A5), so an anonymous client cannot.
 *
 * Login (docs/design-auth.md, server/auth.c): required unless --no-auth. Before login parse() takes only HELLO,
 * AUTH_START and AUTH_CONTINUE, at most two queued, and reads nothing after an AUTH_CONTINUE until the worker has
 * answered it; any other op is queued with eof set and answered TSDB_ERR_AUTH. Every request then passes
 * auth_check (the op table) in handle() before its case runs; ids that only the case knows (a row per series,
 * QUERY_MULTI) are checked there. There is no TLS: a login is not readable on the wire, the data is.
 */
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_protocol.h"
#include "tsdb_wire.h"
#include "../client/tsdb_pack.h"
#include "../client/tsdb_crypto.h"
#include "metrics.h"
#include "cluster_ui.h"
#include "creport.h"
#include "auth.h"
#include "tls.h"
#include "tenants.h"
#include "tsdbd_hooks.h"
#include "cluster.h"
#include "cbackup.h"
#include "disks.h"
#include "chunksrv.h"
#include "chunkpeer.h"
#include "../src/tiers.h"
#include "../src/tier.h"
#include "../src/eccache.h"
#include "../src/eckeep.h"
#include "../src/tiersalv.h"
#include "../src/tierscrub.h"
#include "../src/settle.h"
#include "../src/chunk.h"
#include "fwd.h"
#include "peerlink.h" /* --peer-check, --peer-rdma, --peer-allow-ipoib */
#include "plrdma.h"
_Static_assert(METRICS_RDMA_FB_MAX == PL_RDMA_FB_MAX, "metrics RDMA fallback table matches peerlink.h");
#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
static inline void tsdbd_cpu_relax(void) { _mm_pause(); }
#elif defined(__aarch64__)
static inline void tsdbd_cpu_relax(void) { __asm__ __volatile__("yield" ::: "memory"); }
#else
static inline void tsdbd_cpu_relax(void) {}
#endif
#include "fwdreq.h"
#include "cvol.h"
#include "shvol.h"
#include "repld.h"
#include "scrubd.h"
#include "snapinst.h"
#include "sfill.h"
#include "../src/cvol.h"
#include "../src/feedslot.h"
#include "../src/qstats.h"
#include "crashpt.h"
#include "margins.h"
#include "pace.h"
/* The engine's "outcome unknown" (src/internal.h, which tsdbd does not include): a replicated write that was appended
 * but whose leader was deposed or failed before the commit point passed it. It reaches tsdbd through the public calls
 * unchanged and must never reach a client (frame_put). */
#ifndef TSDB_ERR_INDETERMINATE
#define TSDB_ERR_INDETERMINATE (-110)
#endif
/* P3 (E42, §14.3; src/ecgc.h, which includes src/internal.h): backup-pin hook registered on cluster startup. */
typedef bool (*ecgc_pinned_fn)(void *ctx, uint32_t volume);
void ecgc_set_pinned_cb(ecgc_pinned_fn fn, void *ctx);
static bool tsdbd_volume_backup_pinned(void *ctx, uint32_t volume)
{
    return cvol_backup_local_pinned(volume) || cluster_volume_backup_pinned(ctx, volume);
}
#include "../tools/cfg.h" /* configuration files: docs/config.md */
#include "tsdbd_keys.h"
#include "../src/compat_triple.h"

#ifndef TSDB_BUILD_VERSION
#define TSDB_BUILD_VERSION "dev"
#endif

#include <arpa/inet.h>
#include <errno.h>
#include <getopt.h>
#if defined(__APPLE__) && !defined(TSDBD_NO_URING) /* macOS: kqueue behind epoll_compat.h, no io_uring */
#define TSDBD_NO_URING
#endif
#ifndef TSDBD_NO_URING /* make NO_URING=1: epoll only, no liburing needed at run time */
#include <liburing.h>
#endif
#include <zstd.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <limits.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#ifdef __APPLE__
#include "epoll_compat.h"
#else
#include <linux/sockios.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/ioctl.h>
#include <sys/timerfd.h>
#endif
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#ifdef __APPLE__ /* statfs, with the file system's name in f_fstypename (fs_warn) */
#include <sys/mount.h>
#else
#include <sys/vfs.h>
#endif
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#include "../src/compat.h" /* macOS: accept4, SOCK_CLOEXEC, thread stacks; nothing on Linux */
#include "stbuf.h"

#define RECV_MIN_FREE (16u << 10) /* per connection; grows for large frames */
#define BUF_KEEP (256u << 10)      /* buffers grown past this shrink back when idle */
#ifndef OUT_CAP /* tests/fuzz/fuzz_frames.c includes this file with its own */
#define OUT_CAP (8u << 20)
#endif
#define RAW_CHUNK_ROWS 16384
#define PIPE_CAP (4u << 20) /* bytes of requests waiting on one connection before it is read no further */
/* QUERY_MULTIs waiting on one connection before it is read no further: a CANCEL looks only at them, so what one
 * CANCEL costs the loop is bounded by this and the multis of one receive buffer, not by the queue's length. */
#define MULTI_QUEUED 16
/* the ops a CANCEL can name (and MULTI_QUEUED counts): the ones that answer in pieces */
static inline bool cancelable(uint8_t op)
{
    return op == TSDB_OP_QUERY_MULTI || op == TSDB_OP_QUERY_LATEST || op == TSDB_OP_STATS_SERIES ||
           op == TSDB_OP_STATS_TENANTS || op == TSDB_OP_FEED_SUBSCRIBE;
}
/* A receive buffer up to this size is not counted in the request memory; a frame larger than it gets a buffer of
 * its own size (plus IN_HDR_PAD leading bytes so the 9-byte frame header ends on a 16-byte boundary for zero-copy
 * ownership transfer to req), which is counted (see the file header). */
#define IN_KEEP (64u << 10)
#define IN_HDR_PAD 7

typedef struct buf {
    uint8_t *p;
    size_t len, cap;
} buf;

static int buf_reserve(buf *b, size_t extra)
{
    if (b->len + extra <= b->cap)
        return 0;
    size_t cap = b->cap ? b->cap : 4096;
    while (cap < b->len + extra)
        cap *= 2;
    uint8_t *p = realloc(b->p, cap);
    if (!p)
        return -1;
    b->p = p;
    b->cap = cap;
    return 0;
}

/* Gives memory back after a large frame or reply, keeping idle connections cheap. */
static void buf_shrink(buf *b)
{
    if (b->cap > BUF_KEEP && b->len <= BUF_KEEP / 2) {
        uint8_t *p = realloc(b->p, BUF_KEEP);
        if (p) {
            b->p = p;
            b->cap = BUF_KEEP;
        }
    }
}

typedef enum { EV_RECV, EV_SEND, EV_WAKE, EV_TICK, EV_RDMA, EV_ANCHOR, EV_NOP } ev_type;

struct conn;
typedef struct ev {
    ev_type type;
    struct conn *c;
} ev;

#define REQ_FIELDS                                                                                                     \
    struct req *next;                                                                                                  \
    struct conn *c;                                                                                                    \
    uint8_t *payload;   /* 16-byte aligned: inline_data[], owned_buf + IN_HDR_PAD + 9, or fjob payload */              \
    uint8_t *owned_buf; /* non-NULL on zero-copy large-frame transfer: freed via tsdb_free_big */                      \
    size_t owned_cap;   /* allocation size of owned_buf (for tsdb_free_big and req_mem.held) */                        \
    size_t len;                                                                                                        \
    struct req *mnext; /* the next QUERY_MULTI in the connection's queue (main thread) */                              \
    int64_t t_arr;     /* when the event loop read it (CLOCK_MONOTONIC ns): a forward's age counts from here */        \
    uint32_t id;                                                                                                       \
    uint8_t op;                                                                                                        \
    bool cancelled; /* a QUERY_MULTI a CANCEL named while it was queued (main thread) */

struct req_fields {
    REQ_FIELDS
};

typedef struct req {
    REQ_FIELDS
    /* Pad so inline_data is 16-byte aligned when malloc returns 16-byte aligned memory. */
    uint8_t align_pad[16 - ((offsetof(struct req_fields, cancelled) + sizeof(bool)) % 16)];
    uint8_t inline_data[];
} req;
_Static_assert(offsetof(req, inline_data) % 16 == 0, "req inline_data must be 16-byte aligned");
_Static_assert(offsetof(req, inline_data) == 80, "req header size regression");

/* What a request costs beyond its payload: the struct and allocation overhead. Counted with the payload, so frames
 * without one (9 bytes on the wire) cannot pile up uncounted. */
#define REQ_OVERHEAD (sizeof(req) + 64)
static inline size_t req_cost(const req *r)
{
    return (r->owned_buf ? r->owned_cap : r->len) + REQ_OVERHEAD;
}
#define REQ_COST(r) req_cost(r)
/* Payload cost for per-connection PIPE_CAP backpressure: independent of rx_pool slab rounding so
 * PIPE_CAP always matches queued wire payload bytes (req_mem.held still accounts for full owned_cap). */
static inline size_t pipe_cost(const req *r)
{
    return r->len + REQ_OVERHEAD;
}
#define PIPE_COST(r) pipe_cost(r)
/* What a worker tells the main thread about a connection: output is waiting, or its request finished. */
typedef struct note {
    struct note *next;
    struct conn *c;
    bool done;
} note;

typedef struct conn {
    /* Read-mostly / immutable after on_accept (shared cleanly by event loop and workers without invalidation). */
    int fd;
    struct fwdo *fwdo; /* a forwarded request's pseudo-connection on its owner (fd -1): replies go back on the link */
    ev recv_ev, send_ev, rdma_ev, anchor_ev;
    atomic_uint proto;    /* the version the HELLO settled on (TSDB_PROTOCOL_MIN until there is one): HA bodies from 13 */
    atomic_bool authed;   /* logged in (or --no-auth): parse() takes every op */
    atomic_bool auth_end; /* a failed login or a dropped user: close once the requests received are answered */
    atomic_bool closing;
    atomic_bool peer_eof; /* event loop saw EOF (on_recv res == 0) or EPOLLRDHUP/HUP/ERR; read lock-free by fe_gone */
    int64_t t_open;       /* accepted at (monotonic s), for --login-timeout (main thread) */
    bool has_session;     /* true once HELLO carried a non-zero 16-byte client session (or forwarded FWD2) */
    uint8_t session[TSDB_SESSION_LEN];

    char pad_ro_loop[64];

    /* Event-loop-only mutated fields (main thread). */
    struct conn *prev, *next; /* all connections, for shutdown (main thread) */
    buf in;
    uint8_t in_pad;     /* leading alignment headroom in in.p (0 or IN_HDR_PAD for large frames) */
    size_t in_charged;  /* of in.cap, counted in req_held (a buffer grown for a large frame) */
    req *q_head, *q_tail;
    req *mq_head, *mq_tail; /* the QUERY_MULTIs in q, in order (through mnext), for CANCEL */
    size_t q_multi;         /* how many */
    size_t q_bytes;         /* PIPE_COST of the requests in q */
    buf sending;
    size_t sent;
    int64_t tx_t0;      /* start of the progress window of the output (monotonic ms), see on_tick */
    int64_t tx_base;    /* what the client had consumed (tx_total - SIOCOUTQ) at tx_t0, -1: not read yet */
    int64_t frame_t0;   /* when the partial frame in `in` was started (monotonic s), 0: none */
    struct conn *park_prev, *park_next;
    struct conn *ready_next;
    uint32_t run_id;    /* the request a worker runs (while busy), for CANCEL */
    uint8_t run_op;
    bool busy;          /* a worker owns this connection's current request */
    bool recv_inflight, send_inflight, closed;
    bool eof;           /* the client sent everything it will: reply to it, then close */
    bool tx_win;        /* a progress window is open: a send is in flight */
    bool parked;        /* not read from until memory frees (park list); park_frame: to grow for a frame */
    bool park_frame;
    bool held;          /* the server stopped reading it (parked or PIPE_CAP): its frame deadline restarts */
    bool readable, writable, rdhup; /* epoll: what the socket can do, as far as we know */
    bool in_ready, dead;            /* epoll: in the ready list; freed while in it */
    bool auth_hold;     /* an AUTH_CONTINUE waits or runs: nothing more is read until it is answered (main) */
    bool rdma_hold;     /* an RDMA_UPGRADE waits/runs/drains TCP reply: hold TCP recv until upgrade completes or fails */
    bool rdma_active;   /* connection upgraded to RDMA verbs; c->fd is now the idle TCP liveness anchor */
    bool rdma_ready;    /* 24-byte RDMA_HELLO/RDMA_READY token probe completed on the QP */
    bool rdma_poll_armed;   /* io_uring: EV_RDMA POLL_ADD is in flight on rdma_fd */
    bool anchor_poll_armed; /* io_uring: EV_ANCHOR POLL_ADD is in flight on c->fd */
    bool rdma_in_step;      /* rdma_step runs on it: a close inside it only marks the connection dead */
    bool rdma_in_ready;     /* queued in rdma_ready_head for another drain turn */
    bool rdma_in_dirty;     /* queued in rdma_dirty_head for busy-poll / deferred CQ arming */
    struct conn *rdma_ready_next;
    struct conn *rdma_dirty_next;
    struct plr_conn *rdma;
    struct pl_transport *rdma_tr;
    int rdma_fd;
    tsdb_tls_conn *tls; /* non-NULL on TLS-enabled client port (event-loop thread only) */
    uint8_t rdma_token[TSDB_RDMA_TOKEN_LEN];
    uint8_t rdma_probe[TSDB_RDMA_PROBE_LEN];
    uint8_t rdma_ready_buf[TSDB_RDMA_PROBE_LEN];
    uint8_t rdma_probe_len, rdma_ready_off;
    union { atomic_bool recv_armed; uint64_t recv_armed_word_; };     /* mirrors recv_inflight for workers: fe_gone falls back to poll(0) only while false */
    union { atomic_bool cancel_running; uint64_t cancel_running_word_; }; /* CANCEL named the running QUERY_MULTI */

    char pad_loop_worker[64];

    /* Worker-mutated and shared output/synchronization fields. */
    pthread_mutex_t lock;
    pthread_cond_t cv;
    buf out;
    size_t out_waiters; /* workers blocked in out_wait (under lock); broadcast cv only when > 0 */
    bool notified;      /* `out` has bytes the main thread was told of (n_out pushed): it sends them */
    bool tx_loop;       /* the main thread sends: a send in flight, bytes left in `sending`, or bytes a worker's
                           send left in `out` or handed it (out_put); the worker only appends until the main thread
                           drained it all */
    bool tx_worker;     /* the worker sends from the front of `out` itself (out_send): nobody else touches `out` */
    bool streaming;     /* the worker runs a QUERY_MULTI, whose batches go out while it computes (worker only) */
    union { atomic_bool out_pending; uint64_t out_pending_word_; };  /* true whenever c->out has bytes the event loop has not yet taken (set/cleared under lock) */
    _Atomic int64_t tx_total; /* bytes handed to the socket so far, by the loop or by a worker (out_send) */
    atomic_int dom_v;   /* the volume the request now running is inside (handle), -1: any (it names none), 0: none */
    _Atomic int64_t nonup_since; /* when this request first waited for output inside a domain that is not UP
                            (monotonic ms), 0: not yet; reset by handle() for every request (out_wait) */
    note n_out, n_done; /* in note_top while queued for the main thread */
    atomic_bool out_queued; /* n_out is in note_top or not yet handled */
    tsdb_query_stats last_stats; /* of the previous query (LAST_STATS) */
    auth_conn auth;       /* the worker running this connection's request (one at a time) */
    struct plr_conn *pending_rdma; /* created by worker in TSDB_OP_RDMA_UPGRADE, activated by main loop after TCP reply */
    uint8_t pending_rdma_token[TSDB_RDMA_TOKEN_LEN];
    struct pl_transport *rdma_direct_tr; /* set under c->lock once rdma_ready: worker out_send writes directly to RDMA */
    union { atomic_bool rdma_upgraded; uint64_t rdma_upgraded_word_; }; /* TSDB_OP_RDMA_UPGRADE succeeded */
    union { atomic_bool no_direct_send; uint64_t no_direct_send_word_; }; /* TLS, or RDMA_UPGRADE reply/probe in flight */
    bool tn_conn_on;            /* counted in tn_conn_open() when request observer is active */
    uint16_t tn_conn_slot;
    _Atomic int64_t query_deadline_ms; /* monotonic ms deadline for active query, 0 = none */
    bool hook_conn_on;          /* counted in g_hooks->on_conn_auth */
    uint16_t hook_conn_slot;
} conn;
_Static_assert(offsetof(conn, prev) >= offsetof(conn, t_open) + sizeof(int64_t) + 64,
               "conn read-mostly and event-loop sections must be separated by a cache line");
_Static_assert(offsetof(conn, lock) >= offsetof(conn, cancel_running) + sizeof(atomic_bool) + 64,
               "conn event-loop and worker sections must be separated by a cache line");

static conn *conn_alloc(void)
{
    size_t sz = (sizeof(conn) + 63u) & ~(size_t)63u;
    void *p = NULL;
    if (posix_memalign(&p, 64, sz) != 0)
        return NULL;
    memset(p, 0, sz);
    return p;
}

/* ------------------------------------------------------------ globals */

static tsdb *db;
#ifndef TSDBD_NO_URING
static struct io_uring ring;
#endif
static int wake_fd = -1;
/* How the loop is woken from other threads and from the signal handler: an eventfd (an 8-byte counter) on Linux,
 * the write end of a pipe on macOS (a byte each; a full pipe means a wakeup is already pending). */
#ifdef __APPLE__
static int wake_wr = -1;
static void wake_signal(void)
{
    if (wake_wr < 0)
        return;
    char b = 1;
    if (write(wake_wr, &b, 1) != 1) {
        /* EAGAIN: full, so the loop will wake anyway */
    }
}
static void wake_drain(void)
{
    char b[256];
    while (read(wake_fd, b, sizeof b) == (ssize_t)sizeof b)
        ;
}
static int wake_open(void)
{
    int p[2];
    if (pipe(p) != 0)
        return -1;
    for (int i = 0; i < 2; i++) {
        fcntl(p[i], F_SETFD, FD_CLOEXEC);
        fcntl(p[i], F_SETFL, fcntl(p[i], F_GETFL) | O_NONBLOCK);
    }
    wake_wr = p[1];
    return p[0];
}
#else
static void wake_signal(void)
{
    if (wake_fd < 0)
        return;
    uint64_t one = 1;
    if (write(wake_fd, &one, 8) != 8) {
        /* the counter cannot overflow in practice; the main thread will see the note */
    }
}
static void wake_drain(void)
{
    uint64_t v;
    if (read(wake_fd, &v, 8) < 0 && errno != EAGAIN)
        perror("tsdbd: eventfd");
}
static int wake_open(void) { return eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC); }
#endif
static atomic_int stopping; /* lock-free, so the signal handler may store it; read by failwatch too */
#ifndef TSDBD_NO_URING
static ev wake_ev = {EV_WAKE, NULL}, tick_ev = {EV_TICK, NULL}, nop_ev = {EV_NOP, NULL};
#endif
static struct plr_pool *client_rdma_pools[PL_RDMA_POOLS_MAX];
static int client_rdma_npools;
static conn *rdma_ready_head, *rdma_ready_tail;
static size_t nrdma_ready;
static conn *rdma_dirty_head, *rdma_dirty_tail;
static size_t nrdma_dirty;
static bool rdma_active_round;
static uint32_t crdma_poll_us = 50;
static conn *conns;
static size_t nconns, max_conns = 10000;

/* work queue: requests ready to run. Padded to whole 64-byte cache lines so unrelated statics cannot share its lines.
 * A worker streaming to a client that does not read waits for output space. Enough such clients would hold every worker
 * and stop the server for everyone else, so a worker about to wait while no other is free starts an extra one (they
 * leave again when the queue is empty), and a client that reads nothing for send_timeout_s loses its connection.
 * All fields below are under workq.lock. */
#define MAX_EXTRA_WORKERS 256
static struct {
    _Alignas(64) pthread_mutex_t lock;
    req *head, *tail;
    bool stop;
    int base_workers, running_workers, waiting_workers;
    pthread_cond_t cv;
    pthread_cond_t gone_cv;
} workq = {.lock = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER, .gone_cv = PTHREAD_COND_INITIALIZER};
_Static_assert(sizeof(workq) % 64 == 0, "workq must fill whole cache lines");
static int send_timeout_s = 60;
/* A client has to read this many bytes a second of what the server has for it (averaged over --send-timeout), or
 * its connection is closed: 16 KB/s lets a 100 MB reply take under two hours, and holds a worker no longer. */
#define SEND_MIN_RATE 16384
static void *worker_main(void *arg);

/* Bytes of requests held (see the file header): receive buffers grown for large frames, and payloads from
 * parsing until a worker has run them. Changed by the main thread and the workers. */
static size_t req_budget = (size_t)1024 << 20; /* at least; main raises it to an eighth of the RAM */
static int frame_timeout_s = 60;
static pid_t start_ppid; /* --exit-with-parent: the parent at start; 0 without the flag */
static int login_timeout_s = 10; /* --login-timeout */
static struct {
    _Alignas(64) atomic_size_t held;
} req_mem;
_Static_assert(sizeof(req_mem) == 64, "req_mem must occupy its own cache line");

static size_t request_memory_now(void)
{
    return atomic_load_explicit(&req_mem.held, memory_order_relaxed);
}

/* Reusable pool of pre-faulted large receive buffers (IN_KEEP < cap <= 64 MiB) so steady-state bulk inserts
 * avoid per-frame mmap(), page faults on the event loop, and madvise/munmap TLB shootdowns in req_free().
 * Enabled only when req_budget >= 256 MiB (rx_pool.limit set in main before worker start). */
enum { RX_POOL_CLASSES = 19 };
static const size_t rx_pool_sz[RX_POOL_CLASSES] = {
    128u << 10, 192u << 10, 256u << 10, 384u << 10, 512u << 10, 768u << 10,
    1u << 20,   1536u << 10, 2u << 20,  3u << 20,   4u << 20,   6u << 20,
    8u << 20,   12u << 20,  16u << 20,  24u << 20,  32u << 20,  48u << 20,
    64u << 20,
};
struct rx_node {
    struct rx_node *next;
};
static struct {
    pthread_mutex_t lock;
    struct rx_node *head[RX_POOL_CLASSES];
    size_t bytes;
    size_t limit;
} rx_pool = {.lock = PTHREAD_MUTEX_INITIALIZER};

static int rx_pool_class(size_t sz)
{
    for (int i = 0; i < RX_POOL_CLASSES; i++)
        if (sz <= rx_pool_sz[i])
            return i;
    return -1;
}

static int rx_pool_exact(size_t sz)
{
    for (int i = 0; i < RX_POOL_CLASSES; i++)
        if (sz == rx_pool_sz[i])
            return i;
    return -1;
}

static void *rx_buf_alloc(size_t need, size_t *out_cap, size_t held_other)
{
    if (rx_pool.limit > 0) {
        int cls = rx_pool_class(need);
        if (cls >= 0) {
            size_t csz = rx_pool_sz[cls];
            if (!held_other || held_other + csz <= req_budget) {
                pthread_mutex_lock(&rx_pool.lock);
                struct rx_node *n = rx_pool.head[cls];
                if (n) {
                    rx_pool.head[cls] = n->next;
                    rx_pool.bytes -= csz;
                }
                pthread_mutex_unlock(&rx_pool.lock);
                if (n) {
                    *out_cap = csz;
                    return n;
                }
                void *p = malloc(csz);
                if (p) {
                    *out_cap = csz;
                    return p;
                }
            }
        }
    }
    void *p = malloc(need);
    if (p)
        *out_cap = need;
    return p;
}

static void rx_buf_free(void *p, size_t cap)
{
    if (!p)
        return;
    if (rx_pool.limit > 0) {
        int cls = rx_pool_exact(cap);
        if (cls >= 0) {
            pthread_mutex_lock(&rx_pool.lock);
            if (rx_pool.bytes + cap <= rx_pool.limit) {
                struct rx_node *n = (struct rx_node *)p;
                n->next = rx_pool.head[cls];
                rx_pool.head[cls] = n;
                rx_pool.bytes += cap;
                pthread_mutex_unlock(&rx_pool.lock);
                return;
            }
            pthread_mutex_unlock(&rx_pool.lock);
        }
    }
    tsdb_free_big(p, cap);
}

static void rx_pool_drain(void)
{
    pthread_mutex_lock(&rx_pool.lock);
    for (int i = 0; i < RX_POOL_CLASSES; i++) {
        struct rx_node *n = rx_pool.head[i];
        rx_pool.head[i] = NULL;
        while (n) {
            struct rx_node *nx = n->next;
            tsdb_free_big(n, rx_pool_sz[i]);
            n = nx;
        }
    }
    rx_pool.bytes = 0;
    pthread_mutex_unlock(&rx_pool.lock);
}

static void req_free(req *r)
{
    atomic_fetch_sub_explicit(&req_mem.held, REQ_COST(r), memory_order_relaxed);
    if (r->owned_buf)
        rx_buf_free(r->owned_buf, r->owned_cap);
    free(r);
}

/* Packed inserts decompress to up to a frame's worth of arrays from a few kilobytes: counted in req_mem.held with the
 * requests (so the server also reads less meanwhile) and waiting while the total would exceed the limit. One always
 * may when no other is decompressing, so this never waits on itself: the peak is the limit plus one insert. */
static struct {
    _Alignas(64) atomic_size_t held;
    atomic_size_t waiters;
    pthread_mutex_t lock;
    pthread_cond_t cv;
} inflate_st = {.lock = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER};
_Static_assert(sizeof(inflate_st) % 64 == 0, "inflate_st must fill whole cache lines");

static void inflate_acquire(size_t n)
{
    /* Lock-free uncontended fast path: CAS req_mem.held when no waiters are queued and adding n stays in budget. */
    if (atomic_load_explicit(&inflate_st.waiters, memory_order_acquire) == 0) {
        size_t r = atomic_load_explicit(&req_mem.held, memory_order_relaxed);
        while (r <= req_budget && n <= req_budget - r) {
            if (atomic_compare_exchange_weak_explicit(&req_mem.held, &r, r + n, memory_order_acq_rel,
                                                      memory_order_relaxed)) {
                atomic_fetch_add_explicit(&inflate_st.held, n, memory_order_release);
                return;
            }
        }
    }
    pthread_mutex_lock(&inflate_st.lock);
    atomic_fetch_add_explicit(&inflate_st.waiters, 1, memory_order_seq_cst);
    while (atomic_load_explicit(&inflate_st.held, memory_order_seq_cst) != 0 &&
           atomic_load_explicit(&req_mem.held, memory_order_seq_cst) + n > req_budget) {
        pthread_cond_wait(&inflate_st.cv, &inflate_st.lock);
    }
    atomic_fetch_sub_explicit(&inflate_st.waiters, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&inflate_st.held, n, memory_order_seq_cst);
    atomic_fetch_add_explicit(&req_mem.held, n, memory_order_relaxed);
    pthread_mutex_unlock(&inflate_st.lock);
}

static void inflate_release(size_t n)
{
    atomic_fetch_sub_explicit(&req_mem.held, n, memory_order_seq_cst);
    atomic_fetch_sub_explicit(&inflate_st.held, n, memory_order_seq_cst);
    if (atomic_load_explicit(&inflate_st.waiters, memory_order_seq_cst) > 0) {
        pthread_mutex_lock(&inflate_st.lock);
        pthread_cond_broadcast(&inflate_st.cv);
        pthread_mutex_unlock(&inflate_st.lock);
    }
}

/* Per-worker reusable scratch: zstd decompression context and capped grow-only buffers for insert_packed, plus the
 * RAW_CHUNK_ROWS query output buffers (128 KiB + 130 KiB). Cleaned up deterministically on worker exit (and via a
 * pthread_key destructor / atexit for any other thread, such as fuzz_frames' main thread) so LSan reports zero leaks. */
#define PACK_RAW_KEEP ((size_t)4 << 20)
#define PACK_ARR_KEEP ((size_t)4 << 20)
#define PACK_RAW_MAX  ((size_t)24 << 20)
#define PACK_ARR_MAX  ((size_t)16 << 20)
static struct {
    _Alignas(64) size_t raw;
    size_t arr;
} pack_keep = {.raw = PACK_RAW_KEEP, .arr = PACK_ARR_KEEP};
_Static_assert(sizeof(pack_keep) == 64, "pack_keep must occupy its own cache line");

typedef struct worker_scratch {
    ZSTD_DCtx *dctx;
    void *pack_raw, *pack_ts, *pack_vals, *pack_series;
    size_t pack_raw_cap, pack_ts_cap, pack_vals_cap, pack_series_cap;
    int64_t *qts;
    uint8_t *qv;
    bool key_set;
} worker_scratch;

static __thread worker_scratch wscratch;
static pthread_key_t wscratch_key;
static bool wscratch_key_ok;
static pthread_once_t wscratch_once = PTHREAD_ONCE_INIT;

static void worker_scratch_reset(worker_scratch *s)
{
    ZSTD_freeDCtx(s->dctx);
    tsdb_free_big(s->pack_raw, s->pack_raw_cap);
    tsdb_free_big(s->pack_ts, s->pack_ts_cap);
    tsdb_free_big(s->pack_vals, s->pack_vals_cap);
    tsdb_free_big(s->pack_series, s->pack_series_cap);
    free(s->qts);
    free(s->qv);
    memset(s, 0, sizeof *s);
}

static void worker_scratch_dtor(void *p) { worker_scratch_reset(p); }

static void worker_scratch_free(void)
{
    if (wscratch.key_set)
        pthread_setspecific(wscratch_key, NULL);
    worker_scratch_reset(&wscratch);
}

static void worker_scratch_init_once(void)
{
    wscratch_key_ok = pthread_key_create(&wscratch_key, worker_scratch_dtor) == 0;
    atexit(worker_scratch_free);
}

static worker_scratch *worker_scratch_get(void)
{
    if (!wscratch.key_set) {
        pthread_once(&wscratch_once, worker_scratch_init_once);
        if (wscratch_key_ok && pthread_setspecific(wscratch_key, &wscratch) == 0)
            wscratch.key_set = true;
    }
    return &wscratch;
}

static bool worker_query_bufs(int64_t **ts, uint8_t **v)
{
    worker_scratch *s = worker_scratch_get();
    if (!s->qts)
        s->qts = malloc((size_t)RAW_CHUNK_ROWS * 8);
    if (!s->qv)
        s->qv = malloc((size_t)RAW_CHUNK_ROWS * 8 + RAW_CHUNK_ROWS / 8);
    if (!s->qts || !s->qv)
        return false;
    *ts = s->qts;
    *v = s->qv;
    return true;
}

static void *pack_buf_get(void **slot, size_t *cap, size_t need, size_t keep_max, bool *is_tmp)
{
    if (need == 0)
        need = 1;
    if (need > keep_max) {
        *is_tmp = true;
        return malloc(need);
    }
    *is_tmp = false;
    if (need > *cap) {
        size_t ncap = *cap ? *cap * 2 : 65536;
        while (ncap < need)
            ncap *= 2;
        if (ncap > keep_max)
            ncap = keep_max;
        void *np = malloc(ncap);
        if (!np)
            return NULL;
        tsdb_free_big(*slot, *cap);
        *slot = np;
        *cap = ncap;
    }
    return *slot;
}

/* Forwarding one hop (S2-2, fwdreq.h; the code after worker_main). A reserved worker runs a forwarded request on its
 * owner (fwd_owner) and never forwards it again (D30); its waits count in its own pool (fwd_pool_waits). */
static __thread bool fwd_owner;
static struct fwdr_tab *fwd_tab; /* the entry node's frames in flight */
static void fwd_pool_waits(int delta);
struct fwdo;
static bool fwdo_put(struct conn *c, const struct iovec *iov, int n);

/* The request in hand has counted this worker as waiting for as long as it runs (a feed stream): the waits inside it
 * must not count it twice, or `waiting == running` is passed over and no extra worker starts. */
static __thread bool worker_parked;

static void worker_waits(int delta)
{
    if (worker_parked)
        return;
    if (fwd_owner) {
        fwd_pool_waits(delta);
        return;
    }
    pthread_mutex_lock(&workq.lock);
    workq.waiting_workers += delta;
    if (delta < 0 && workq.running_workers > workq.base_workers && workq.running_workers - workq.waiting_workers > 1)
        pthread_cond_broadcast(&workq.cv); /* an idle extra may leave now that this one is free */
    if (delta > 0 && workq.running_workers == workq.waiting_workers &&
        workq.running_workers < workq.base_workers + MAX_EXTRA_WORKERS && !workq.stop) {
        pthread_attr_t at;
        pthread_attr_init(&at);
        pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
#ifdef __APPLE__
        pthread_attr_setstacksize(&at, TSDB_THREAD_STACK);
#endif
        pthread_t t;
        if (pthread_create(&t, &at, worker_main, (void *)1) == 0)
            workq.running_workers++;
        pthread_attr_destroy(&at);
    }
    pthread_mutex_unlock(&workq.lock);
}

/* A small write waiting for a large write's publish (tsdb_set_write_wait_hook) holds its worker as long as that
 * insert takes, and the large write's worker does not come free before then either: both count as waiting, so
 * connections writing into its keys do not take every worker from queries and other writes. */
static void write_on_wait(void *ctx, int delta)
{
    (void)ctx;
    worker_waits(delta);
}

/* The volume an UNAVAILABLE reply names (protocol 13): the volume that refused the request in hand, else the volume
 * of its series id, else TSDB_VOL_ANY. Set per request by handle() and dom_enter on the worker running it, read by
 * frame_put, so every path that answers TSDB_ERR_UNAVAILABLE (the admission, a quiesced volume under an engine
 * call) sends the same body. */
static __thread uint16_t unav_vol = TSDB_VOL_ANY;
/* The request in hand writes (auth_ops' R_WRITE): a volume led here with fewer in-sync replicas than its min_isr
 * refuses it as UNAVAILABLE (UNREACHABLE: its replicas cannot be reached) while its reads are served (D9). */
static __thread bool unav_write;
/* route_moved's answer, for frame_put: MOVED's body, or the UNAVAILABLE entry (NO_OWNER) it chose */
static __thread struct {
    bool on;
    tsdb_moved m;
    tsdb_unavail u;
    char addr[META_ADDR_MAX];
} rmv;
/* The request handle() runs (route_ids forwards a many-series frame whole: its handler has parsed it, the frame goes
 * as it came), and whether route_ids forwarded it: the handler's own answer (route_ids' nonzero status) is then dropped
 * by frame_put, the owner's reply having been relayed. */
static __thread req *rt_req;
static __thread bool rt_forwarded;
/* A read admitted under the lease (§7.1) checks it again at its first reply frame, which comes after its snapshot: a
 * process paused between admission and snapshot would otherwise answer from a snapshot taken after the lease ended,
 * and a leader deposed in between (a cut, a resign, LOCAL_FAULT: its lease goes on) from the engine its demotion
 * reopened as a replica, at REPL's floor, below writes acknowledged before the read was sent. So admission records
 * which of the request's cluster volumes are led here and at which epoch (`tok`, cvol_lead), and the check refuses
 * the read when that changed (deposed, or deposed and promoted again: another leadership) or when one was led and the
 * lease lapsed in between (cluster_lease_still): every frame is dropped and handle() answers UNAVAILABLE, which
 * frame_put turns into route_fill's MOVED or UNAVAILABLE (test_cluster lease phase c, readdepose; mutant leadnow). */
static __thread struct {
    bool on, checked, failed;
    bool led;            /* a cluster volume of the request was led here at admission */
    uint64_t gen;
    uint64_t tok;        /* the led volumes and their epochs at admission (lguard_tok) */
    uint16_t vol;        /* the request's volume, or TSDB_VOL_ANY with ids */
    const tsdb_sid *ids; /* QUERY_MULTI, QUERY_LATEST: their ids (the payload, valid until handle_op returns) */
    size_t n;
} lguard;
static bool test_lead_now; /* TSDB_REPLD_MUTANT=leadnow (a planted fault): the check before the fix, a lapse on a
                            * volume led now only (a leader deposed between admission and snapshot answers) */
static const char *test_read_stall; /* TSDBD_TEST_READ_STALL: an admitted cluster read waits while this file exists */
static void read_stall(void)
{
    while (test_read_stall && access(test_read_stall, F_OK) == 0 && !stopping) {
        struct timespec d = {0, 20000000};
        nanosleep(&d, NULL);
    }
}
static bool test_no_moved; /* TSDBD_TEST_NO_MOVED (a planted fault): a write a non-leader refuses gets UNAVAILABLE */
static bool test_depose_moved; /* TSDBD_TEST_DEPOSE_MOVED (a planted fault): a write of unknown outcome is refused */

#include "domains.h"
static void dom_waits(int delta) { worker_waits(delta); }

/* The margins of the cluster volumes (server/margins.h): STATUS, the metrics port and the reason of a settled read's
 * refusal. TSDBD_MARGIN_MUTANT plants margins.h's bugs (tests/margin_mutants.sh). */
static int margin_mutant;
/* A settled read of volume v answered TSDB_ERR_CORRUPT here (either via eccache_set_corrupt_hook from any reader or
 * helper thread, or via frame_put with test_cold): its settled tier says corrupt until a restart. A young part's
 * CORRUPT does not count: it says nothing about the settled tier. */
static _Atomic uint8_t vol_corrupt[TSDB_VOL_ANY];
static void on_ec_corrupt(uint32_t vol)
{
    if (vol < TSDB_VOL_ANY)
        atomic_store(&vol_corrupt[vol], 1);
}
/* Tests (TSDBD_TEST_COLD=FILE, read at every use; no file: no fault): until R9 nobody can declare a node destroyed and
 * no cluster volume reads a settled object (r8f, r8n), so the file stands in for both. A line "destroyed ID..." names
 * the nodes the operator declared destroyed; with "reads" a read of an EC cluster volume this server serves, once
 * routed, is refused UNAVAILABLE where its settled tier is unavailable or lost (a settled read short of k positions),
 * with "corrupt" it is answered TSDB_ERR_CORRUPT as a settled read (a granule failing its checks after a decode), and
 * with "corrupt-young" TSDB_ERR_CORRUPT as a read of a young part (a damaged .part: the settled tier stays as it is). */
static const char *test_cold;
#define COLD_DESTROYED_MAX 32
struct cold_hook {
    uint32_t destroyed[COLD_DESTROYED_MAX];
    size_t nd;
    bool reads, corrupt, corrupt_young;
};
static void cold_hook_read(struct cold_hook *h)
{
    memset(h, 0, sizeof *h);
    FILE *f = test_cold ? fopen(test_cold, "r") : NULL;
    if (!f)
        return;
    char line[512];
    while (fgets(line, sizeof line, f)) {
        char *s = line, *end;
        if (strncmp(s, "destroyed", 9) == 0) {
            for (s += 9;; s = end) {
                unsigned long id = strtoul(s, &end, 10);
                if (end == s || h->nd == COLD_DESTROYED_MAX)
                    break;
                h->destroyed[h->nd++] = (uint32_t)id;
            }
        } else if (strncmp(s, "reads", 5) == 0) {
            h->reads = true;
        } else if (strncmp(s, "corrupt-young", 13) == 0) {
            h->corrupt_young = true;
        } else if (strncmp(s, "corrupt", 7) == 0) {
            h->corrupt = true;
        }
    }
    fclose(f);
}
/* The margins of cluster volume `vol` from the metadata copy now: false when it is no cluster volume here. */
static bool vol_margins(uint32_t vol, struct margins *m)
{
    if (!cvol_active())
        return false;
    const struct cluster_copy *cp = cluster_copy_get();
    const struct cluster_copy_vol *v = cp ? cluster_copy_vol(cp, vol) : NULL;
    if (v) {
        struct cold_hook h;
        cold_hook_read(&h);
        margins_of(cp, v, h.destroyed, h.nd, vol < TSDB_VOL_ANY && atomic_load(&vol_corrupt[vol]), margin_mutant, m);
    }
    cluster_copy_put(cp);
    return v != NULL;
}
/* The error in hand is a settled read's: an UNAVAILABLE (a stripe group short of k positions), which unav_entry names
 * by the tier's state, LOST or UNREACHABLE, never by the volume's health; or a CORRUPT, which frame_put records as the
 * settled tier's (vol_corrupt). Set around the reply by the read path that knows the read was settled (today the test
 * hook; r8n's read seam). */
static __thread bool unav_cold;
/* The refusal in hand is E30 FULL backpressure (repld_full): unav_entry reports TSDB_WHY_FULL even if the replica's
 * fill clears in the window between the refusal and frame_put. */
static __thread bool unav_full;
static __thread bool unav_partcap;

static bool is_full_refused_op(uint8_t op)
{
    return op == TSDB_OP_INSERT || op == TSDB_OP_INSERT_VALUES || op == TSDB_OP_REPLACE_RANGE ||
           op == TSDB_OP_DELETE_RANGE;
}
/* The metrics port's rows, one per cluster volume of the copy (no I/O but the test hook's file; any thread): *out is
 * malloc'ed, the caller frees it. (size_t)-1 when it cannot be allocated: the caller says so, never a silent gap. */
static size_t metrics_margins(metrics_margin **out)
{
    *out = NULL;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp)
        return 0;
    size_t n = 0;
    if (cp && cp->nvolumes > 0 && !(*out = malloc(cp->nvolumes * sizeof **out))) {
        cluster_copy_put(cp);
        return (size_t)-1;
    }
    struct cold_hook h;
    cold_hook_read(&h);
    for (uint32_t i = 0; cp && i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        struct margins m;
        margins_of(cp, v, h.destroyed, h.nd, v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]),
                   margin_mutant, &m);
        (*out)[n++] = (metrics_margin){.vol = v->number, .young = m.young, .young_na = m.young_na,
                                       .settled = m.settled, .tier = m.tier};
    }
    cluster_copy_put(cp);
    return n;
}

static uint32_t unav_jitter(uint32_t ms) /* +-20% */
{
    static __thread uint64_t x;
    if (!x)
        x = (uint64_t)(uintptr_t)&x ^ ((uint64_t)time(NULL) << 20) ^ 0x9e3779b97f4a7c15ull;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    return (uint32_t)((uint64_t)ms * (800 + x % 401) / 1000);
}

/* The health of volume v from its storage domain, no I/O: what TOPOLOGY, STATUS and UNAVAILABLE say. A volume
 * outside every domain (and the root) is AVAILABLE here: its failure ends the process. */
static void vol_health(size_t v, uint8_t *health, uint8_t *reason, int64_t *since_ms, uint64_t *outage_id,
                       uint32_t *retry_ms, uint16_t *domain)
{
    *health = TSDB_HEALTH_AVAILABLE;
    *reason = TSDB_WHY_NONE;
    *since_ms = 0;
    *outage_id = 0;
    *retry_ms = 1000;
    *domain = 0xffff;
    if (vol_diverged(v, NULL)) { /* first: a diverged replica is not merely FENCED, nor a diverged leader UNREACHABLE */
        *health = TSDB_HEALTH_UNAVAILABLE;
        *reason = TSDB_WHY_DIVERGED;
        *retry_ms = 60000;
        int d = dom_of(v);
        tsdb_domain_info di;
        if (d >= 0 && dom.health && tsdb_health_info(dom.health, d, &di) == 0) /* the outage it came from, if any */
            *domain = (uint16_t)d, *since_ms = di.since_ms, *outage_id = di.outage_id;
        return;
    }
    int cw = cvol_why((uint32_t)v); /* a cluster volume: a replica (FENCED), one not open yet (RECOVERING), or led
                                      * here without a read lease (UNREACHABLE: retried after about a heartbeat) */
    if (cw >= 0) {
        *health = TSDB_HEALTH_UNAVAILABLE;
        *reason = (uint8_t)cw;
        if (cw == TSDB_WHY_UNREACHABLE) /* with a lease, but none for this volume: led since a moment ago (cvol_why), and
                                         * the heartbeat that says so is on its way */
            *retry_ms = cluster_lease_valid() ? 20 : 200;
        return;
    }
    int d = dom_of(v);
    if (d >= 0 && dom.health) {
        *domain = (uint16_t)d;
        tsdb_domain_info di;
        if (tsdb_health_info(dom.health, d, &di) == 0) {
            *since_ms = di.since_ms;
            *outage_id = di.outage_id;
            int64_t age = di.age_ms < 0 ? 0 : di.age_ms;
            uint32_t after = (uint32_t)(age / 10 < 1000 ? 1000 : age / 10 > 60000 ? 60000 : age / 10);
            switch (di.state) {
            case TSDB_DOM_DOWN:
                *health = TSDB_HEALTH_UNAVAILABLE;
                *reason = TSDB_WHY_NFS_DOWN;
                *retry_ms = after;
                break;
            case TSDB_DOM_RECOVERING:
                *health = TSDB_HEALTH_UNAVAILABLE;
                *reason = TSDB_WHY_RECOVERING;
                *retry_ms = after;
                break;
            case TSDB_DOM_DEGRADED:
                *health = TSDB_HEALTH_DEGRADED;
                *reason = TSDB_WHY_BUSY;
                *retry_ms = 200;
                break;
            default:
                if (dom_vol_recovering(v)) {
                    *health = TSDB_HEALTH_UNAVAILABLE;
                    *reason = TSDB_WHY_RECOVERING;
                    *retry_ms = after;
                }
                break;
            }
        }
    }
    if (*health == TSDB_HEALTH_AVAILABLE && dom.db && !cvol_active()) {
        int64_t fsince = 0;
        if (tierfill_vol_full(dom.db, (uint32_t)v, &fsince)) {
            *health = TSDB_HEALTH_DEGRADED; /* R15 D7: reads and deletes go on; inserts refused */
            *reason = TSDB_WHY_FULL;
            *since_ms = fsince;
            *retry_ms = 1000;
        }
    }
}

/* The metrics thread's view of vol_diverged (no I/O, any thread). */
static int metrics_vol_diverged(uint32_t v)
{
    return vol_diverged(v, NULL) || shvol_diverged(v);
}

/* Shared-mode domain health bridge for server/shvol.c (reads dom.health without blocking). */
static int tsdbd_shvol_dom_health(const char *path, char *dom_name, size_t cap)
{
    if (dom_name && cap)
        dom_name[0] = '\0';
    int d = dom_match_path(path);
    if (d < 0 && path && path[0] == '/')
        d = dom_ensure_nfs_domain(path);
    if (d < 0 || !dom.health)
        return CL_DOM_OK;
    if (dom_name && cap)
        snprintf(dom_name, cap, "%s", dom.prefix[d]);
    tsdb_domain_info di;
    if (tsdb_health_info(dom.health, d, &di) != 0)
        return CL_DOM_OK;
    if (di.state == TSDB_DOM_DOWN)
        return CL_DOM_FAULT;
    if (di.state == TSDB_DOM_DEGRADED || di.state == TSDB_DOM_RECOVERING)
        return CL_DOM_SLOW;
    return CL_DOM_OK;
}

static void tsdbd_shvol_ack_div(uint32_t v)
{
    shvol_ack_divergence(v);
    dom_clear_diverged(v);
}

/* Storage domain metrics snapshot (N1; metrics thread, zero storage I/O). */
static size_t tsdbd_storage_domain_metrics(metrics_storage_domain *out, size_t cap)
{
    if (!dom.health || dom.ndoms == 0 || !out || cap == 0)
        return 0;
    size_t n = 0;
    for (int d = 0; d < dom.ndoms && n < cap; d++) {
        tsdb_domain_info di;
        if (tsdb_health_info(dom.health, d, &di) != 0)
            continue;
        memset(&out[n], 0, sizeof out[n]);
        snprintf(out[n].name, sizeof out[n].name, "%s", di.name ? di.name : dom.prefix[d]);
        out[n].state = di.state;
        out[n].full = di.full;
        out[n].probes_ok = di.probes_ok;
        out[n].probes_err = di.probes_err;
        out[n].outages = di.outage_id;
        out[n].read_ms = di.read_ms;
        out[n].write_ms = di.write_ms;
        out[n].stuck_ms = di.stuck_ms;
        n++;
    }
    return n;
}

/* Single-server tier metrics snapshot (R15 r15-full; metrics thread, zero storage I/O). */
static bool tsdbd_tier_metrics(metrics_tier *out)
{
    memset(out, 0, sizeof *out);
    struct tier *t = dom_tier_ref(NULL);
    if (!t)
        return false;
    int ns = tier_store_count(t);
    if (ns > METRICS_TIER_STORES_MAX)
        ns = METRICS_TIER_STORES_MAX;
    out->nstores = ns;
    for (int i = 0; i < ns; i++) {
        out->stores[i].index = i;
        out->stores[i].state = tier_store_state(t, i);
        uint64_t used = 0, avail = 0, total = 0;
        if (tierfill_store_bytes(t, i, &used, &avail, &total) == 0) {
            out->stores[i].has_bytes = true;
            out->stores[i].used_bytes = used;
            out->stores[i].free_bytes = avail;
            out->stores[i].total_bytes = total;
        }
    }
    out->settles_waiting = ecsettle_tier_waiting_now(t);
    tiersalv_counters sc;
    tiersalv_get_counters(t, &sc);
    out->salvaged_parts = sc.parts;
    out->salvaged_rows = sc.rows_lost;
    tierscrub_snapshot scrub;
    if (tierscrub_get_snapshot(t, &scrub)) {
        out->has_scrub = true;
        out->scrub_oldest_age_s = scrub.oldest_age_s;
        for (int i = 0; i < ns && i < scrub.nstores; i++) {
            out->stores[i].has_scrub = true;
            out->stores[i].scrub_chunks_checked = scrub.stores[i].chunks_checked;
            out->stores[i].scrub_damaged = scrub.stores[i].damaged;
            out->stores[i].scrub_repaired = scrub.stores[i].repaired;
            out->stores[i].scrub_unrepairable = scrub.stores[i].unrepairable;
            out->stores[i].scrub_age_s = scrub.stores[i].oldest_age_s;
        }
    }
    uint32_t nv = db ? (uint32_t)tsdb_volume_count(db) : 0;
    if (nv > 0) {
        out->vol_full = calloc(nv, 1);
        if (out->vol_full) {
            out->nvols = nv;
            for (uint32_t v = 0; v < nv; v++)
                out->vol_full[v] = tierfill_vol_full(db, v, NULL) ? 1 : 0;
        }
    }
    tier_put(t);
    return true;
}

/* The one entry of an UNAVAILABLE reply: the named volume's health. A refusal whose volume is known to be fine
 * (the library quiesced it a moment ago) says RECOVERING, the reason a quiesced volume has. */
static tsdb_unavail unav_entry(uint16_t vol)
{
    tsdb_unavail e = {.vol = vol, .reason = TSDB_WHY_NONE};
    uint8_t health, reason;
    uint16_t dom_idx;
    uint32_t retry;
    if (vol == TSDB_VOL_ANY && cvol_active() && !cvol_synced()) { /* a cluster node before its volume records */
        e.reason = TSDB_WHY_RECOVERING;
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (unav_partcap) {
        e.reason = TSDB_WHY_TOO_MANY_PARTS;
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (vol == TSDB_VOL_ANY) { /* the first domain that is not UP, else nothing is known */
        if (unav_full) {
            e.reason = TSDB_WHY_FULL;
            e.retry_after_ms = unav_jitter(1000);
            return e;
        }
        size_t nvol = dom.db ? tsdb_volume_count(dom.db) : 0;
        for (size_t v = 0; v < nvol && v < DOM_VOL_LIMIT; v++) { /* the root has no domain, but may be DIVERGED */

            vol_health(v, &health, &reason, &e.since_ms, &e.outage_id, &retry, &dom_idx);
            if (health != TSDB_HEALTH_AVAILABLE && reason != TSDB_WHY_FULL)
                goto found;
        }
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (unav_cold) { /* a settled read short of k positions (E15): lost is never retried, unavailable is */
        struct margins m;
        if (vol_margins(vol, &m) && (m.tier == MARGIN_TIER_LOST || m.tier == MARGIN_TIER_UNAVAILABLE)) {
            e.reason = m.tier == MARGIN_TIER_LOST ? TSDB_WHY_LOST : TSDB_WHY_UNREACHABLE;
            /* LOST is final: a client that knows it gives up at once whatever this says; one that does not (0.10
             * and older, the Pulsar sink on them) retries any UNAVAILABLE after this delay, floored at 1 ms, for its
             * budget (30 s by default): the most the wire allows makes it give up at once within that budget, and
             * wait a minute between tries with a larger one, never hammer a cluster that is already hurt */
            e.retry_after_ms = m.tier != MARGIN_TIER_LOST         ? unav_jitter(1000)
                               : margin_mutant == MARGIN_MUT_LOSTNOWAIT ? 0
                                                                        : TSDB_RETRY_MAX_MS;
            return e;
        }
    }
    if (cvol_active() && cvol_no_owner(vol)) { /* design-cluster.md 6.2: until a member returns or force-leader */
        e.reason = TSDB_WHY_NO_OWNER;
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (unav_write && cvol_active() && repld_draining(vol)) { /* a planned transfer drains (D14): soon elsewhere */
        e.reason = TSDB_WHY_PROMOTING;
        e.retry_after_ms = unav_jitter(50);
        return e;
    }
    vol_health(vol, &health, &reason, &e.since_ms, &e.outage_id, &retry, &dom_idx);
    if (health == TSDB_HEALTH_AVAILABLE && unav_write && cvol_active() && repld_isr_short(vol)) {
        e.reason = TSDB_WHY_UNREACHABLE; /* min_isr (REPL_E_ISR): the replicas come back or a shrink is undone */
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (health == TSDB_HEALTH_AVAILABLE && unav_write && cvol_active() && (unav_full || repld_full(vol))) {
        e.reason = TSDB_WHY_FULL; /* E30 (D17): leader or an ISR member >= young_high_pct */
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (unav_full && !cvol_active()) {
        e.reason = TSDB_WHY_FULL; /* R15 D7: standalone tiered volume >= young_high_pct */
        e.retry_after_ms = unav_jitter(1000);
        return e;
    }
    if (health == TSDB_HEALTH_DEGRADED && reason == TSDB_WHY_FULL) {
        /* This UNAVAILABLE did not come from a FULL refusal (unav_full is false, and on cluster repld_full was already
         * handled above): e.g. a read failed on a DOWN store or a write hit eng_refused/quiesce on a FULL volume. */
        health = TSDB_HEALTH_AVAILABLE;
        reason = TSDB_WHY_NONE;
    }
found:
    e.reason = health == TSDB_HEALTH_AVAILABLE ? (dom_idx == 0xffff ? TSDB_WHY_NONE : TSDB_WHY_RECOVERING) : reason;
    e.retry_after_ms = unav_jitter(retry);
    return e;
}

#ifdef TSDB_TEST_HOOKS
/* Tests (TSDBD_TEST_HOLD_LARGE_MS): every large insert, replace and delete sleeps that long after writing its parts,
 * before it publishes them, so a test can write into its keys while it is in flight. */
void tsdb_test_precommit(tsdb *t, void (*fn)(void *), void *arg); /* the library's test hook (src/internal.h) */
static int hold_large_ms;
/* Planted bug of the soak (TSDBD_TEST_DROP_INSERTS=N): true once N insert frames of 16 rows or more went by. */
static bool test_drop_insert_hit(void)
{
    static _Atomic long seen;
    static _Atomic long limit = -2;
    long lim = atomic_load(&limit);
    if (lim == -2) { /* every worker computes the same value */
        const char *e = getenv("TSDBD_TEST_DROP_INSERTS");
        lim = e && *e ? atol(e) : -1;
        atomic_store(&limit, lim);
    }
    if (lim < 0)
        return false;
    long k = atomic_fetch_add(&seen, 1);
    if (k == lim)
        fprintf(stderr, "tsdbd: TEST HOOK TSDBD_TEST_DROP_INSERTS: from now on insert frames of 16 rows or more are "
                        "acknowledged and dropped\n");
    return k >= lim;
}
/* Planted bug of the soak (TSDBD_TEST_LEAK_KB_S=N): N KB of memory are lost every second. By the clock (on_tick), not by
 * request: what the soak's resource check has to see must not depend on how fast the machine's disk is. */
static void test_leak_tick(void)
{
    static long kb = -1;
    static void *volatile lost; /* the last block; the ones before it are gone (volatile: the compiler keeps the malloc) */
    if (kb < 0) {
        const char *e = getenv("TSDBD_TEST_LEAK_KB_S");
        kb = e && atol(e) > 0 ? atol(e) : 0;
        if (kb)
            fprintf(stderr, "tsdbd: TEST HOOK TSDBD_TEST_LEAK_KB_S: %ld KB of memory are leaked every second\n", kb);
    }
    if (!kb)
        return;
    void *p = malloc((size_t)kb * 1024);
    if (p)
        memset(p, 1, (size_t)kb * 1024);
    lost = p;
    (void)lost;
}
static void hold_large(void *arg)
{
    (void)arg;
    struct timespec d = {hold_large_ms / 1000, (long)(hold_large_ms % 1000) * 1000000};
    nanosleep(&d, NULL);
}
#endif

/* events from workers to the main thread */
/* Workers' notes to the main thread, a lock-free stack (each connection has its two notes; see notify). */
static struct {
    _Alignas(64) _Atomic(note *) top;
} note_stack;
_Static_assert(sizeof(note_stack) == 64, "note_stack must occupy its own cache line");

/* connections the accept thread took, for the main thread to set up */
static struct {
    _Alignas(64) pthread_mutex_t lock;
    int *fds;
    size_t n, cap;
    atomic_bool has_fds; /* release-stored under lock in accept_main; acquire-checked lock-free in take_notes */
} new_conns = {.lock = PTHREAD_MUTEX_INITIALIZER};
_Static_assert(sizeof(new_conns) % 64 == 0, "new_conns must fill whole cache lines");

/* With many connections of short requests the workers met on a lock here for every reply, and the main thread spent
 * a quarter of its time waking the ones that waited for it; so the notes are a lock-free stack (Treiber), which the
 * main thread takes whole and reverses into the order of the pushes. Each connection has two notes, each pushed at
 * most once until the main thread took it: n_done once per request (the next is dispatched only after its note was
 * handled), n_out guarded by out_queued (the main thread takes all output when it handles it, so an output note
 * while one waits is not needed). A worker pushes n_out before n_done, so the main thread sees them in that order,
 * and a connection whose done note it handles has no other note behind it in the batch. */
static void notify(conn *c, bool done)
{
    if (!done && atomic_exchange(&c->out_queued, true))
        return;
    note *n = done ? &c->n_done : &c->n_out;
    note *top = atomic_load_explicit(&note_stack.top, memory_order_relaxed);
    do
        n->next = top;
    while (!atomic_compare_exchange_weak_explicit(&note_stack.top, &top, n, memory_order_release,
                                                  memory_order_relaxed));
    /* Whoever pushes onto an empty stack writes the eventfd; the main thread reads the eventfd before it takes the
     * stack, so a note pushed onto one not yet taken is seen without a write (a syscall saved per reply while the
     * main thread is busy). */
    if (!top)
        wake_signal();
}

/* ------------------------------------------------------- reply writing */

static inline void put32(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }

static int64_t mono_ms(void);
static inline int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}
/* The clock of c->cv: monotonic where the platform lets a cv have it (a step of the wall clock must not stretch or
 * cut a wait); macOS has no pthread_condattr_setclock. */
#ifdef __APPLE__
#define CV_CLOCK CLOCK_REALTIME
#else
#define CV_CLOCK CLOCK_MONOTONIC
#endif
static void conn_cv_init(pthread_cond_t *cv)
{
#ifdef __APPLE__
    pthread_cond_init(cv, NULL);
#else
    pthread_condattr_t at;
    pthread_condattr_init(&at);
    pthread_condattr_setclock(&at, CV_CLOCK);
    pthread_cond_init(cv, &at);
    pthread_condattr_destroy(&at);
#endif
}
#ifndef OUT_WAIT /* tests/fuzz/fuzz_frames.c drains the output instead of waiting for a send */
#define OUT_WAIT out_wait
/* Waits, under c->lock, while c's output is over OUT_CAP. Outside a domain that is not UP it has no deadline of its
 * own: the cv is broadcast only when a whole `sending` buffer (up to OUT_CAP + OUT_PIECE) has gone out, so a deadline
 * per wait would cut a client that keeps reading, only slower than that buffer per --send-timeout. The tick decides
 * there (on_tick: output that is read slower than SEND_MIN_RATE over --send-timeout), and conn_close, like the
 * shutdown, sets `closing` and wakes this. While a worker waits here the main thread has a send in flight on the
 * connection, which the tick watches.
 * Inside a domain that is not UP the request holds the volume's recovery up (the engine's references), however
 * steadily its client reads: the deadline is then --send-timeout from the request's first wait there, over all its
 * waits (nonup_since, reset for each request), not from each wait: the waits end whenever a whole buffer has gone
 * out, which a client above 9 MB per --send-timeout would restart for ever. */
static void out_wait(conn *c)
{
    worker_waits(1);
    c->out_waiters++;
    while (c->out.len > OUT_CAP && !atomic_load(&c->closing)) {
        bool nonup = dom.ndoms > 0 && dom_inside_nonup(atomic_load(&c->dom_v));
        if (!nonup) {
            /* the domain is up (or none is configured): the request holds no recovery up */
            atomic_store_explicit(&c->nonup_since, 0, memory_order_relaxed);
            if (dom.ndoms == 0) {
                pthread_cond_wait(&c->cv, &c->lock);
                continue;
            }
        } else {
            /* A request inside a volume whose domain is not UP: the volume's recovery waits for it to return (the
             * engine's references), however steadily its client reads (review m2). --send-timeout seconds from its
             * first wait here end it: the connection is closed, as when a message does not fit in memory (out_put).
             * Checked on entering as well as after a timed wait: a wait that a broadcast ends ends before the check. */
            int64_t now = mono_ms(), since = atomic_load_explicit(&c->nonup_since, memory_order_relaxed);
            if (since == 0)
                atomic_store_explicit(&c->nonup_since, now, memory_order_relaxed);
            else if (now - since >= send_timeout_s * 1000LL) {
                fprintf(stderr, "tsdbd: connection closed: its client reads too slowly for a volume in recovery\n");
                atomic_store(&c->closing, true);
                shutdown(c->fd, SHUT_RDWR);
                break;
            }
        }
        struct timespec at; /* the domain's state changes without this cv being signalled: look again within 1 s */
        clock_gettime(CV_CLOCK, &at);
        at.tv_sec += 1;
        pthread_cond_timedwait(&c->cv, &c->lock, &at);
    }
    c->out_waiters--;
    worker_waits(-1);
}
#endif

/* Sends c's output from the worker's own thread, while the main thread has nothing of this connection's in flight
 * (tx_worker, taken under c->lock, keeps it from taking `out` meanwhile). One event loop thread cannot keep up with
 * many connections of small replies: the kernel's TCP transmit (on loopback the receiver's side too) was most of its
 * time, and the loop at full load capped the server at about 120,000 replies a second. Done here it spreads over the
 * workers, and a reply sent whole needs no wakeup of the main thread. What a non-blocking send leaves (a full socket
 * buffer, an error) goes to the main thread as before, which sends it or closes the connection. Returns whether the
 * main thread must be told of output. */
static bool out_send(conn *c, struct pl_transport *rdma_tr)
{
    /* While tx_worker is set nobody else reads or changes `out`: the main thread leaves it alone (submit_send), and
     * only this worker appends to it. So the send, and moving what it left to the front (up to OUT_CAP + OUT_PIECE),
     * need no lock; the main thread, which takes the lock for every note it handles, never waits for them.
     * On client RDMA connections (rdma_tr != NULL), plr_conn_enable_mt() serializes QP/CQ access per connection so
     * workers write directly to the RDMA ring without bouncing through wake_fd and the single event loop thread. */
    size_t done = 0, len = c->out.len;
    while (done < len) {
        ssize_t n;
        if (rdma_tr) {
            struct iovec iv = {c->out.p + done, len - done};
            n = rdma_tr->ops->writev(rdma_tr, &iv, 1);
        } else {
            n = send(c->fd, c->out.p + done, len - done, MSG_NOSIGNAL | MSG_DONTWAIT);
        }
        if (n > 0)
            done += (size_t)n;
        else if (n < 0 && errno == EINTR)
            continue;
        else
            break;
    }
    if (done && done < len)
        memmove(c->out.p, c->out.p + done, len - done);
    c->out.len = len - done;
    if (c->out.len == 0 && c->out.cap > BUF_KEEP)
        buf_shrink(&c->out);
    atomic_fetch_add_explicit(&c->tx_total, (int64_t)done, memory_order_relaxed);
    pthread_mutex_lock(&c->lock);
    c->tx_worker = false;
    /* What the socket did not take now waits for it to drain: the main thread sends it, and everything appended
     * until it has drained the output, rather than this worker trying again (an EAGAIN and a move per piece). */
    if (c->out.len) {
        c->tx_loop = true;
        atomic_store_explicit(&c->out_pending, true, memory_order_release);
    }
    bool wake = c->out.len && !c->notified;
    if (wake)
        c->notified = true;
    pthread_mutex_unlock(&c->lock);
    return wake;
}

/* Appends n pieces to c's output, waiting while the output is over OUT_CAP. A frame larger than OUT_PIECE goes in
 * pieces of that size, each after the output fell to OUT_CAP, so a connection's output buffer stays under OUT_CAP +
 * OUT_PIECE whatever its replies' size: a bucket reply of up to a frame (256 MB) is not copied whole into a buffer
 * rounded up to 512 MB while the engine's result is held too. Only the worker running the connection's request
 * appends to its output (a QUERY_MULTI's callbacks all run on it), so the pieces of a frame follow each other.
 * Returns false when the connection is going away. */
#define OUT_PIECE (1u << 20)

/* Connections whose worker runs a QUERY_MULTI (conn.streaming). Its results stream out in batches (ob_flush) while
 * it computes the next series; a batch the worker sends itself puts the send (on loopback the receiver's side of
 * TCP too) on that query's serial path, and one connection lost 28% of its windows/s that way (52b710e). So the
 * batches of the only streaming connection go to the event loop, which sends them meanwhile, as before 52b710e.
 * With two or more the workers send their own again: one loop thread sending for many streaming connections is
 * what capped the server (handing a batch over whenever the loop owned nobody's output, 32 connections lost 4%).
 * Only full batches go over (HANDOFF_MIN, OB_FLUSH): a smaller one (what is ready while the head is computed) costs
 * less to send than a wakeup of the loop. A connection counts for its whole tsdb_query_multi, also while its worker
 * waits for a client that does not read (OUT_WAIT): one stalled QUERY_MULTI makes another streaming one send its
 * own batches again, slower but correct, until the stalled one ends or times out (--send-timeout). */
static atomic_int streaming_conns;
#define HANDOFF_MIN (64u << 10)

/* What the request that this worker runs has come to, for its tenant's counters and its event (usage_count). Zeroed
 * before each request; a forwarded one's come from its owner, in the tail of the reply (fwd_serve, fwd_entry). */
static __thread struct {
    uint64_t tx;         /* reply bytes given to the connection */
    uint32_t rows;       /* inserted or replaced */
    int32_t status;      /* of the last reply frame that was not one series' of many; 0 */
    bool nobody;         /* on an owner: refused before it knew the user, not counted yet */
    bool lat;            /* QUERY_LATEST ran: the sum over its calls into the engine (tsdb_last_query_stats has the last) */
    uint64_t young_bytes;
    tsdb_query_stats st;
} req_acc;

static bool out_put(conn *c, const struct iovec *iov, int n)
{
    if (c->fwdo) /* a forwarded request's owner: its replies go back over the link */
        return fwdo_put(c, iov, n);
    int i = 0;
    size_t at = 0; /* in iov[i] */
    for (;;) {
        while (i < n && at == iov[i].iov_len) {
            i++;
            at = 0;
        }
        if (i == n)
            return true;
        size_t total = 0;
        for (int k = i; k < n && total < OUT_PIECE; k++)
            total += iov[k].iov_len - (k == i ? at : 0);
        if (total > OUT_PIECE)
            total = OUT_PIECE;
        pthread_mutex_lock(&c->lock);
        if (c->out.len > OUT_CAP && !atomic_load(&c->closing))
            OUT_WAIT(c);
        bool ok = !atomic_load(&c->closing);
        if (ok && buf_reserve(&c->out, total) != 0) {
            /* a lost reply would leave the client waiting forever: drop the connection instead */
            atomic_store(&c->closing, true);
            shutdown(c->fd, SHUT_RDWR);
            ok = false;
        }
        bool wake = false, direct = false;
        struct pl_transport *direct_rdma = NULL;
        if (ok) {
            for (size_t left = total; left;) {
                size_t take = iov[i].iov_len - at < left ? iov[i].iov_len - at : left;
                if (take)
                    memcpy(c->out.p + c->out.len, (const uint8_t *)iov[i].iov_base + at, take);
                c->out.len += take;
                left -= take;
                if ((at += take) == iov[i].iov_len) {
                    i++;
                    at = 0;
                }
            }
            req_acc.tx += total; /* here, so that what a closed connection never got is not counted */
            direct = !c->tx_loop && !c->tx_worker && c->fd >= 0 &&
                     !atomic_load_explicit(&c->no_direct_send, memory_order_acquire);
            if (direct && c->streaming && c->out.len >= HANDOFF_MIN &&
                atomic_load_explicit(&streaming_conns, memory_order_relaxed) == 1) {
                c->tx_loop = true; /* the loop owns `out` now, as after a send that left bytes in it */
                direct = false;
            }
            if (direct) {
                c->tx_worker = true;
                direct_rdma = c->rdma_direct_tr;
            } else {
                atomic_store_explicit(&c->out_pending, true, memory_order_release);
                wake = !c->notified;
                c->notified = true;
            }
        }
        pthread_mutex_unlock(&c->lock);
        if (direct)
            wake = out_send(c, direct_rdma);
        if (wake)
            notify(c, false);
        if (!ok) {
            if (!req_acc.status)
                req_acc.status = TSDB_ERR_STOPPED; /* the client went before the whole answer was out */
            return false;
        }
    }
}

/* Small frames of one QUERY_MULTI are gathered here and reach c->out in batches of at least OB_FLUSH bytes: one
 * lock and one wakeup per batch rather than per series. Frames larger than OB_DIRECT go straight to the output. */
#define OB_FLUSH (64u << 10)
#define OB_DIRECT (64u << 10)
typedef struct obatch {
    conn *c;
    uint8_t *p;
    size_t len, cap;
} obatch;

static bool ob_flush(obatch *ob)
{
    if (!ob || !ob->len)
        return !ob || !atomic_load(&ob->c->closing);
    struct iovec v = {ob->p, ob->len};
    ob->len = 0;
    return out_put(ob->c, &v, 1);
}

/* Per-tenant request counters (server/tenants.c, docs/design-stats.md 3.4), by the tenant of the user the connection
 * is logged in as, counted on the worker that runs the request (the event loop thread counts nothing: it may reply
 * while a worker still sets the login up). */
static __thread bool tn_worker;

static const tsdbd_hooks *g_hooks;

static inline bool req_observer_active(void)
{
    if (!g_hooks || !g_hooks->on_req_done)
        return false;
    if (!g_hooks->req_observe_flag)
        return true;
    return atomic_load_explicit(g_hooks->req_observe_flag, memory_order_relaxed);
}

static int tn_group(uint8_t op);
static bool query_op(uint8_t op);
static const char *req_op_name(uint8_t op)
{
    switch (op) {
    case TSDB_OP_QUERY_RAW: case TSDB_OP_QUERY_VALUES: case TSDB_OP_QUERY_BUCKETS: case TSDB_OP_QUERY_BOUNDS:
        return "QUERY";
    case TSDB_OP_QUERY_LATEST: return "QUERY_LATEST";
    case TSDB_OP_QUERY_LTTB: return "QUERY_LTTB";
    case TSDB_OP_QUERY_TWA: return "QUERY_TWA";
    case TSDB_OP_QUERY_RESAMPLE: return "QUERY_RESAMPLE";
    case TSDB_OP_QUERY_MULTI: return "QUERY_MULTI";
    case TSDB_OP_FEED_SUBSCRIBE: return "FEED_SUBSCRIBE";
    case TSDB_OP_FEED_INFO: return "FEED_INFO";
    case TSDB_OP_FEED_ADVANCE: return "FEED_ADVANCE";
    case TSDB_OP_FEED_SLOT_CREATE: return "FEED_SLOT_CREATE";
    case TSDB_OP_FEED_SLOT_DROP: return "FEED_SLOT_DROP";
    case TSDB_OP_FEED_SLOT_LIST: return "FEED_SLOT_LIST";
    case TSDB_OP_REPLACE_RANGE: return "REPLACE";
    case TSDB_OP_SET_RETENTION: return "RETENTION";
    case TSDB_OP_SET_RETENTION_ALL: return "RETENTION_ALL";
    case TSDB_OP_SET_RETENTION_MULTI: return "RETENTION_MULTI";
    case TSDB_OP_SERIES_CREATE_LOSSY: return "SERIES_CREATE_LOSSY";
    case TSDB_OP_SERIES_LOSSY_SET: return "LOSSY_SET";
    case TSDB_OP_SERIES_LOSSY_SET_MULTI: return "LOSSY_SET_MULTI";
    case TSDB_OP_SERIES_LOSSY_GET: return "LOSSY_GET";
    case TSDB_OP_SERIES_LOSSY_HISTORY: return "LOSSY_HISTORY";
    case TSDB_OP_SERIES_LOSSY_BOUND: return "LOSSY_BOUND";
    case TSDB_OP_LOSSY_RULE_ADD: return "LOSSY_RULE_ADD";
    case TSDB_OP_LOSSY_RULE_DROP: return "LOSSY_RULE_DROP";
    case TSDB_OP_LOSSY_RULE_LIST: return "LOSSY_RULE_LIST";
    case TSDB_OP_SERIES_SUMMARY_SET: return "SERIES_SUMMARY_SET";
    case TSDB_OP_SERIES_SUMMARY_GET: return "SERIES_SUMMARY_GET";
    case TSDB_OP_SUMMARY_RULE_ADD: return "SUMMARY_RULE_ADD";
    case TSDB_OP_SUMMARY_RULE_DROP: return "SUMMARY_RULE_DROP";
    case TSDB_OP_SUMMARY_RULE_LIST: return "SUMMARY_RULE_LIST";
    }
    switch (tn_group(op)) {
    case TN_REQ_INSERT: return "INSERT";
    case TN_REQ_DELETE: return "DELETE";
    case TN_REQ_ADMIN: return "ADMIN";
    default: return "OTHER";
    }
}

static void tn_error(conn *c, int32_t status, bool per_series)
{
    if (!tn_worker)
        return;
    if (!per_series)
        req_acc.status = status;
    if (c->fwdo && auth_enabled() && !auth_uid(&c->auth)) {
        req_acc.nobody = true; /* the entry node knows whose request it is (fwd_entry) */
        return;
    }
    int k = TN_ERR_OTHER;
    switch (status) {
    case TSDB_ERR_DENIED: k = per_series ? TN_DENIED_SERIES : TN_DENIED_REQUESTS; break;
    case TSDB_ERR_INVALID: k = TN_ERR_INVALID; break;
    case TSDB_ERR_NOTFOUND: k = TN_ERR_NOTFOUND; break;
    case TSDB_ERR_IO: k = TN_ERR_IO; break;
    default: break;
    }
    tn_count(auth_tenant(&c->auth), k, 1);
}

/* The op groups of the by-caller block: queries, inserts, deletes (and replaces and retention), user admin and
 * maintenance, everything else (login, series lookups and creation, WHOAMI, STATS, TOPOLOGY...). */
static int tn_group(uint8_t op)
{
    switch (op) {
    case TSDB_OP_QUERY_RAW: case TSDB_OP_QUERY_VALUES: case TSDB_OP_QUERY_LTTB: case TSDB_OP_QUERY_BUCKETS:
    case TSDB_OP_QUERY_BOUNDS: case TSDB_OP_QUERY_TWA: case TSDB_OP_QUERY_MULTI: case TSDB_OP_QUERY_LATEST:
    case TSDB_OP_QUERY_RESAMPLE:
        return TN_REQ_QUERY;
    case TSDB_OP_INSERT: case TSDB_OP_INSERT_VALUES: return TN_REQ_INSERT;
    case TSDB_OP_DELETE_RANGE: case TSDB_OP_REPLACE_RANGE: case TSDB_OP_SET_RETENTION:
    case TSDB_OP_SET_RETENTION_ALL: case TSDB_OP_SET_RETENTION_MULTI:
    case TSDB_OP_SERIES_LOSSY_SET: case TSDB_OP_SERIES_LOSSY_SET_MULTI:
    case TSDB_OP_LOSSY_RULE_ADD: case TSDB_OP_LOSSY_RULE_DROP:
    case TSDB_OP_SERIES_SUMMARY_SET: case TSDB_OP_SUMMARY_RULE_ADD: case TSDB_OP_SUMMARY_RULE_DROP:
        return TN_REQ_DELETE;
    case TSDB_OP_USER_CREATE: case TSDB_OP_USER_DROP: case TSDB_OP_USER_ALTER: case TSDB_OP_USER_PASSWORD:
    case TSDB_OP_GRANT: case TSDB_OP_REVOKE: case TSDB_OP_USER_LIST: case TSDB_OP_FLUSH: case TSDB_OP_OPTIMIZE:
        return TN_REQ_ADMIN;
    default: return TN_REQ_OTHER;
    }
}

static uint64_t lg_mix(uint64_t x)
{
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

/* The leadership the guarded request reads under: a hash of (volume, epoch) of every cluster volume it names that is
 * led here (cvol_lead; 0 when none is), and *led. The same ids give the same order, so only a change of leadership
 * changes it. Asked at admission and once at the first reply frame (cvol_lead locks). */
static uint64_t lguard_tok(uint16_t vol, const tsdb_sid *ids, size_t n, bool *led)
{
    uint64_t tok = 0, e;
    *led = false;
    if (!ids) {
        if (vol != TSDB_VOL_ANY && cvol_lead(vol, &e)) {
            *led = true;
            tok = lg_mix(lg_mix(((uint64_t)vol << 1) | 1) + e);
        }
        return tok;
    }
    uint16_t seen[64];
    size_t ns = 0;
    uint32_t last = UINT32_MAX;
    for (size_t i = 0; i < n; i++) {
        tsdb_sid id = ids[i];
        if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY ||
            TSDB_SID_VOLUME(id) == last)
            continue;
        last = (uint32_t)TSDB_SID_VOLUME(id);
        bool dup = false;
        for (size_t j = 0; j < ns; j++)
            if (seen[j] == (uint16_t)last) {
                dup = true;
                break;
            }
        if (dup)
            continue;
        if (ns < sizeof seen / sizeof seen[0])
            seen[ns++] = (uint16_t)last;
        if (cvol_lead(last, &e)) {
            *led = true;
            tok = lg_mix(tok + lg_mix(((uint64_t)last << 1) | 1) + e);
        }
    }
    return tok;
}

/* Is the guarded request to be refused (the lguard comment)? With ids it points unav_vol at a volume of the request
 * that is not served here now (route_fill's MOVED or UNAVAILABLE for it), else at the first one led here. */
static bool lguard_refuse(void)
{
    bool led;
    if (test_lead_now)
        return !cluster_lease_still(lguard.gen) && (lguard_tok(lguard.vol, lguard.ids, lguard.n, &led), led);
    uint64_t tok = lguard_tok(lguard.vol, lguard.ids, lguard.n, &led);
    if (tok == lguard.tok && led == lguard.led && !(led && !cluster_lease_still(lguard.gen)))
        return false;
    if (lguard.ids) {
        uint32_t last = UINT32_MAX, first = UINT32_MAX;
        for (size_t i = 0; i < lguard.n; i++) {
            tsdb_sid id = lguard.ids[i];
            if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY ||
                TSDB_SID_VOLUME(id) == last)
                continue;
            last = (uint32_t)TSDB_SID_VOLUME(id);
            if (cvol_why(last) >= 0) {
                first = last;
                break;
            }
            if (first == UINT32_MAX && cvol_led(last))
                first = last;
        }
        if (first != UINT32_MAX)
            unav_vol = (uint16_t)first;
    }
    return true;
}

static int32_t route_fill(conn *c, uint16_t vol);
/* One reply frame: status, the u32 index of a QUERY_MULTI series when ix is not NULL, then up to three pieces of
 * body. With ob, a small frame is gathered there. Returns false when the connection is going away. */
static bool frame_put(conn *c, obatch *ob, uint32_t id, int32_t status, const uint32_t *ix, const void *a,
                      size_t alen, const void *b, size_t blen, const void *d, size_t dlen)
{
    size_t pre = ix ? TSDB_MULTI_PREFIX : 0;
    if (rt_forwarded) /* route_ids forwarded the frame and relayed the owner's reply: the handler's answer is void */
        return !atomic_load(&c->closing);
    /* D12: a replicated write whose leader was deposed (or failed) after its WAL append may or may not commit; the
     * client must not read that as a refusal, so it gets no answer at all: the connection closes, and the client
     * treats every request in flight on it as of unknown outcome. Never put -110 on the wire. */
    if (status == TSDB_ERR_INDETERMINATE && test_depose_moved)
        status = TSDB_ERR_UNAVAILABLE;
    if (status == TSDB_ERR_INDETERMINATE) {
        req_acc.status = status;
        atomic_store(&c->closing, true);
        shutdown(c->fd, SHUT_RDWR);
        return false;
    }
    if (lguard.on && !lguard.checked) {
        lguard.checked = true;
        lguard.failed = lguard_refuse();
    }
    if (lguard.on && lguard.failed)
        return !atomic_load(&c->closing); /* handle() answers UNAVAILABLE once the op is done */
    uint8_t ub[2 + TSDB_UNAVAIL_ENTRY + 16 + META_ADDR_MAX]; /* the body of UNAVAILABLE or MOVED (protocol 13), after
                                                             * the op's own error shape */
    size_t ulen = 0;
    /* a cluster volume this server only replicates (or leads before replication is wired) refuses writes as
     * UNAVAILABLE (FENCED), the engine's READONLY; a cluster node has no other read-only volume (--cluster refuses
     * --read-only and --follow) */
    if (status == TSDB_ERR_READONLY && cvol_active())
        status = TSDB_ERR_UNAVAILABLE;
    /* a settled read of a cluster volume found damage (E15's corrupt: enough positions, checks failed beyond what a
     * decode repairs): its settled tier says corrupt in STATUS and on the metrics port until a restart (R9's repair).
     * Only a read its path flagged as settled (unav_cold or eccache_take_thread_err): a damaged young part says nothing
     * about the settled tier */
    bool saved_unav_cold = unav_cold;
    int cold_err = eccache_take_thread_err();
    if (!unav_cold && status == TSDB_ERR_UNAVAILABLE && cold_err == TSDB_ERR_UNAVAILABLE)
        unav_cold = true;
    if (status == TSDB_ERR_CORRUPT && unav_vol != TSDB_VOL_ANY && !unav_write && cvol_active() &&
        (unav_cold || cold_err == TSDB_ERR_CORRUPT || margin_mutant == MARGIN_MUT_YOUNGCORRUPT))
        atomic_store(&vol_corrupt[unav_vol], 1);
    /* Only a connection that said version 13 in its HELLO reads the body (a 12 client takes a longer error reply
     * as corrupt), and in QUERY_MULTI only the END frame carries it: a per-series frame is the op's bare shape. */
    if (status == TSDB_ERR_UNAVAILABLE && atomic_load(&c->proto) >= 13 && (!ix || *ix == TSDB_MULTI_END)) {
        /* A refusal that reached the engine or a gate after route_decide (a leader deposed between the two, a
         * replica's READONLY, a lease that lapsed on a replica under TSDB_REPLICA_READS) takes the entry node's own
         * answer (route_fill: MOVED to the copy's leader, or UNAVAILABLE NO_OWNER/PROMOTING), definitely not applied.
         * A write the deposed leader had already appended never gets here: it is of unknown outcome (D12, above). */
        if (!rmv.on && unav_vol != TSDB_VOL_ANY && cvol_active() && cvol_why(unav_vol) == TSDB_WHY_FENCED)
            status = route_fill(c, unav_vol);
        if (status == TSDB_ERR_UNAVAILABLE) {
            tsdb_unavail e = rmv.on ? rmv.u : unav_entry(unav_vol);
            ulen = tsdb_wire_put_unavail(ub, sizeof ub, &e, 1);
        }
    }
    unav_cold = saved_unav_cold;
    if (status == TSDB_ERR_MOVED && rmv.on && (!ix || *ix == TSDB_MULTI_END))
        ulen = tsdb_wire_put_moved(ub, sizeof ub, &rmv.m, 1); /* route_moved sends MOVED to 13 only */
    size_t body = 4 + 1 + 4 + pre + alen + blen + dlen + ulen;
    if (body > TSDB_MAX_FRAME + pre) { /* callers check: a client could not read it, and the length would wrap */
        atomic_store(&c->closing, true);
        shutdown(c->fd, SHUT_RDWR);
        return false;
    }
    if (status) {
        metrics_error(status);
        tn_error(c, status, ix && *ix != TSDB_MULTI_END);
    }
    uint8_t hdr[17];
    put32(hdr, (uint32_t)body);
    put32(hdr + 4, id);
    hdr[8] = TSDB_OP_REPLY;
    memcpy(hdr + 9, &status, 4);
    if (ix)
        put32(hdr + 13, *ix);
    size_t hl = 13 + pre;
    if (ob && 4 + body <= OB_DIRECT) {
        if (ob->len + 4 + body > ob->cap) {
            size_t cap = ob->cap ? ob->cap : OB_FLUSH + OB_DIRECT;
            while (cap < ob->len + 4 + body)
                cap *= 2;
            uint8_t *np = realloc(ob->p, cap);
            if (!np) {
                atomic_store(&c->closing, true);
                shutdown(c->fd, SHUT_RDWR);
                return false;
            }
            ob->p = np;
            ob->cap = cap;
        }
        uint8_t *o = ob->p + ob->len;
        memcpy(o, hdr, hl);
        o += hl;
        if (alen)
            memcpy(o, a, alen);
        o += alen;
        if (blen)
            memcpy(o, b, blen);
        o += blen;
        if (dlen)
            memcpy(o, d, dlen);
        o += dlen;
        if (ulen)
            memcpy(o, ub, ulen);
        ob->len += 4 + body;
        return ob->len >= OB_FLUSH ? ob_flush(ob) : !atomic_load(&c->closing);
    }
    if (ob && !ob_flush(ob))
        return false;
    struct iovec v[5] = {{hdr, hl}, {(void *)a, alen}, {(void *)b, blen}, {(void *)d, dlen}, {ub, ulen}};
    return out_put(c, v, 5);
}

/* Appends a complete reply frame to c's output, waiting while the output is over OUT_CAP. Returns false when the
 * connection is going away. */
static bool reply(conn *c, uint32_t id, int32_t status, const void *a, size_t alen, const void *b, size_t blen,
                  const void *d, size_t dlen)
{
    return frame_put(c, NULL, id, status, NULL, a, alen, b, blen, d, dlen);
}

static void reply_status(conn *c, uint32_t id, int32_t status) { reply(c, id, status, NULL, 0, NULL, 0, NULL, 0); }

/* ------------------------------------------------------------- requests */

typedef struct raw_out {
    conn *c;
    uint32_t id;
    int64_t *ts;
    float *v;
    uint32_t n;
    bool gone;
} raw_out;

/* An error's frame carries no rows: the clients read a status frame as `last` with n = 0 and then the body of an HA
 * status (UNAVAILABLE, MOVED). Rows still gathered when a query fails after earlier frames (an .ec granule whose
 * stores went away, r8f) belong to a failed answer, and with them the C client took the frame as corrupt. */
static bool raw_flush(raw_out *o, bool last, int32_t status)
{
    if (status)
        o->n = 0;
    uint8_t h[5];
    h[0] = last;
    put32(h + 1, o->n);
    bool ok = reply(o->c, o->id, status, h, 5, o->ts, (size_t)o->n * 8, o->v, (size_t)o->n * 4);
    o->n = 0;
    return ok;
}

static int raw_cb(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    raw_out *o = ctx;
    if (atomic_load_explicit(&o->c->cancel_running, memory_order_relaxed))
        return 1;
    while (n) {
        size_t take = RAW_CHUNK_ROWS - o->n < n ? RAW_CHUNK_ROWS - o->n : n;
        memcpy(o->ts + o->n, ts, take * 8);
        memcpy(o->v + o->n, v, take * 4);
        o->n += (uint32_t)take;
        ts += take;
        v += take;
        n -= take;
        if (o->n == RAW_CHUNK_ROWS && !raw_flush(o, false, 0)) {
            o->gone = true;
            return 1; /* the client went away: stop the query */
        }
    }
    return 0;
}

/* QUERY_VALUES output: chunks of typed rows with a validity bitmap when they hold nulls. */
typedef struct values_out {
    conn *c;
    uint32_t id;
    uint8_t type, any_null, has_bits;
    int64_t *ts;
    uint8_t *v; /* values, then room for the bitmap */
    uint32_t n;
    bool gone;
    obatch *ob;        /* QUERY_MULTI: frames gathered here, each with the series' index */
    const uint32_t *ix;
} values_out;

/* Sets bits [pos, pos + count) to 1 and keeps trailing unused high bits in the final partial byte 0. */
static void bits_fill_ones(uint8_t *bits, uint32_t pos, uint32_t count)
{
    if (!count)
        return;
    uint32_t bit = pos & 7u;
    if (bit) {
        uint32_t room = 8u - bit;
        uint32_t k = count < room ? count : room;
        uint8_t mask = (uint8_t)(((1u << k) - 1u) << bit);
        bits[pos >> 3] = (uint8_t)((bits[pos >> 3] & ((1u << bit) - 1u)) | mask);
        pos += k;
        count -= k;
    }
    if (count >= 8u) {
        memset(bits + (pos >> 3), 0xff, count >> 3);
        pos += count & ~7u;
        count &= 7u;
    }
    if (count)
        bits[pos >> 3] = (uint8_t)((1u << count) - 1u);
}

/* Copies `count` bits from src[src_pos..] to bits[dst_pos..], zeroing trailing unused high bits in the final
 * partial byte. Returns true if any copied bit is 0. */
static bool bits_copy(uint8_t *bits, uint32_t dst_pos, const uint8_t *src, size_t src_pos, uint32_t count)
{
    if (!count)
        return false;
    bool any_zero = false;
    if ((dst_pos & 7u) == 0 && (src_pos & 7u) == 0) {
        uint8_t *d = bits + (dst_pos >> 3);
        const uint8_t *s = src + (src_pos >> 3);
        uint32_t nb = count >> 3;
        uint8_t all = 0xff;
        for (uint32_t j = 0; j < nb; j++) {
            d[j] = s[j];
            all &= s[j];
        }
        if (all != 0xff)
            any_zero = true;
        uint32_t rem = count & 7u;
        if (rem) {
            uint8_t mask = (uint8_t)((1u << rem) - 1u);
            uint8_t v = s[nb] & mask;
            d[nb] = v;
            if (v != mask)
                any_zero = true;
        }
        return any_zero;
    }
    uint32_t first_byte = dst_pos >> 3;
    uint32_t last_byte = (dst_pos + count - 1u) >> 3;
    if (dst_pos & 7u) {
        bits[first_byte] &= (uint8_t)((1u << (dst_pos & 7u)) - 1u);
        if (last_byte > first_byte)
            memset(bits + first_byte + 1, 0, last_byte - first_byte);
    } else {
        memset(bits + first_byte, 0, last_byte - first_byte + 1);
    }
    for (uint32_t i = 0; i < count; i++) {
        uint32_t dp = dst_pos + i;
        size_t sp = src_pos + i;
        uint8_t known = (src[sp >> 3] >> (sp & 7u)) & 1u;
        bits[dp >> 3] |= (uint8_t)(known << (dp & 7u));
        any_zero |= !known;
    }
    return any_zero;
}

static bool values_flush(values_out *o, bool last, int32_t status)
{
    if (status) { /* no rows in an error's frame: raw_flush */
        o->n = 0;
        o->any_null = 0;
    }
    unsigned aw = tsdb_wire_width(o->type);
    size_t vb = (size_t)o->n * aw;
    uint8_t h[8] = {last, o->type, (uint8_t)(o->any_null ? TSDB_VALID : 0), 0};
    put32(h + 4, o->n);
    size_t valid = o->any_null ? ((size_t)o->n + 7) / 8 : 0;
    if (valid)
        memmove(o->v + vb, o->v + (size_t)RAW_CHUNK_ROWS * 8, valid); /* the bitmap right after the values */
    bool ok = frame_put(o->c, o->ob, o->id, status, o->ix, h, 8, o->ts, (size_t)o->n * 8, o->v, vb + valid);
    o->n = 0;
    o->any_null = 0;
    o->has_bits = 0;
    return ok;
}

static int values_cb(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    values_out *o = ctx;
    if (!o->ix && atomic_load_explicit(&o->c->cancel_running, memory_order_relaxed))
        return 1; /* single-series query cancelled/timed out; QUERY_MULTI polls multi_cancelled and emits END */
    unsigned aw = tsdb_wire_width(o->type);
    uint8_t *bits = o->v + (size_t)RAW_CHUNK_ROWS * 8;
    const uint8_t *src = col->values;
    size_t off = 0;
    while (off < n) {
        size_t take = (size_t)(RAW_CHUNK_ROWS - o->n);
        if (take > n - off)
            take = n - off;
        memcpy(o->ts + o->n, ts + off, take * 8);
        memcpy(o->v + (size_t)o->n * aw, src + off * aw, take * aw);
        if (col->valid) {
            if (!o->has_bits) {
                bits_fill_ones(bits, 0, o->n);
                o->has_bits = 1;
            }
            if (bits_copy(bits, o->n, col->valid, off, (uint32_t)take))
                o->any_null = 1;
        } else if (o->has_bits) {
            bits_fill_ones(bits, o->n, (uint32_t)take);
        }
        o->n += (uint32_t)take;
        off += take;
        if (o->n == RAW_CHUNK_ROWS && !values_flush(o, false, 0)) {
            o->gone = true;
            return 1; /* the client went away: stop the query */
        }
    }
    return 0;
}

/* A HELLO from a client below TSDB_PROTOCOL_MIN (version 11 widened every series id: no request of an older
 * client means what it says). One without a version asks for the server's and is answered. */
static bool hello_refused(const uint8_t *p, size_t len)
{
    uint32_t v;
    return len >= 4 && (memcpy(&v, p, 4), v < TSDB_PROTOCOL_MIN);
}

/* The u64 ids of a many-series insert: after `end` bytes of the payload, zero bytes to a multiple of 8, then n ids
 * (8-aligned in the malloc'd payload, so read in place). NULL: the frame is not exactly that long. */
static const tsdb_sid *frame_ids(const uint8_t *p, size_t len, size_t end, uint32_t n)
{
    size_t sofs = (end + 7) & ~(size_t)7;
    if (len != sofs + (size_t)n * 8)
        return NULL;
    for (size_t i = end; i < sofs; i++)
        if (p[i])
            return NULL;
    return (const tsdb_sid *)(const void *)(p + sofs);
}

/* A packed INSERT_VALUES: unzstd, unshape into plain arrays, insert. */
static int cvol_refuse_ids(const tsdb_sid *ids, size_t n);
static int cvol_lease_refuse_ids(const tsdb_sid *ids, size_t n);
static int32_t route_ids(conn *c, const tsdb_sid *ids, size_t n, bool read);

static int cvol_full_after_admit_ids(const tsdb_sid *ids, size_t n);

static int parse_idemp(const conn *c, const uint8_t *p, size_t len, tsdb_write_idemp *out)
{
    if (!c->has_session || len < TSDB_IDEMP_HEADER)
        return TSDB_ERR_INVALID;
    uint64_t seq;
    uint32_t rsv;
    memcpy(&seq, p, 8);
    memcpy(&rsv, p + 12, 4);
    if (seq == 0 || rsv != 0)
        return TSDB_ERR_INVALID;
    memcpy(out->session, c->session, TSDB_SESSION_LEN);
    out->seq = seq;
    return 0;
}

static int insert_packed(conn *c, const uint8_t *p, size_t len, uint32_t n, tsdb_sid s, size_t data_off,
                         uint32_t wflags)
{
    auth_conn *a = &c->auth;
    unsigned type = p[4];
    bool valid = p[5] & TSDB_VALID, many = s == TSDB_MANY_SERIES;
    uint8_t auth_need = (uint8_t)(R_INSERT | ((wflags & TSDB_WRITE_EXACT) ? R_RETENTION : 0));
    uint32_t raw_len;
    if (len < data_off + 4)
        return TSDB_ERR_INVALID;
    memcpy(&raw_len, p + data_off, 4);
    const uint8_t *z = p + data_off + 4;
    size_t zlen = len - data_off - 4;
    unsigned w = tsdb_wire_width(type);
    /* The rows must fit a frame unpacked, as clients split them (INSERT_FRAME_ROWS); the packed form holds at
     * least a byte per timestamp and the values' bytes. Checked before anything is sized by n or raw_len: a
     * zstd frame of a few kilobytes can claim gigabytes. */
    size_t unpacked = TSDB_VALUES_HEADER + (size_t)n * (8 + w) + (valid ? ((size_t)n + 7) / 8 : 0);
    if (many)
        unpacked = ((unpacked + 7) & ~(size_t)7) + (size_t)n * 8;
    if (unpacked > TSDB_MAX_FRAME || raw_len < (size_t)n * (1 + w) ||
        raw_len > tsdb_pack_raw_bound(n, type, valid, many) || ZSTD_getFrameContentSize(z, zlen) != raw_len)
        return TSDB_ERR_INVALID;
    size_t held = raw_len + unpacked;
    inflate_acquire(held);
    worker_scratch *ws = worker_scratch_get();
    size_t raw_need = raw_len ? raw_len : 1;
    size_t ts_need = (size_t)n * 8 + 8;
    size_t vals_need = (size_t)n * w + (size_t)n / 8 + 9; /* values, then the bitmap */
    size_t ser_need = many ? (size_t)n * 8 + 8 : 0;
    bool defer_vals = many && cvol_active();
    bool raw_tmp = false, ts_tmp = false, vals_tmp = false, ser_tmp = false;
    uint8_t *raw = pack_buf_get(&ws->pack_raw, &ws->pack_raw_cap, raw_need, pack_keep.raw, &raw_tmp);
    int64_t *ts = pack_buf_get(&ws->pack_ts, &ws->pack_ts_cap, ts_need, pack_keep.arr, &ts_tmp);
    uint8_t *vals = defer_vals ? NULL : pack_buf_get(&ws->pack_vals, &ws->pack_vals_cap, vals_need, pack_keep.arr, &vals_tmp);
    tsdb_sid *series = many ? pack_buf_get(&ws->pack_series, &ws->pack_series_cap, ser_need, pack_keep.arr, &ser_tmp)
                            : NULL;
    int rc = !raw || !ts || (!defer_vals && !vals) || (many && !series) ? TSDB_ERR_NOMEM : 0;
    if (rc == 0) {
        if (!ws->dctx)
            ws->dctx = ZSTD_createDCtx();
        size_t got = ws->dctx ? ZSTD_decompressDCtx(ws->dctx, raw, raw_len, z, zlen)
                              : ZSTD_decompress(raw, raw_len, z, zlen);
        size_t vals_off = 0;
        int urc;
        if (ZSTD_isError(got) || got != raw_len) {
            urc = -1;
        } else if (defer_vals) {
            urc = tsdb_pack_unshape_meta(raw, raw_len, n, type, valid, many, ts, series, &vals_off);
        } else {
            uint8_t *bits = vals + (size_t)n * w;
            urc = tsdb_pack_unshape(raw, raw_len, n, type, valid, many, ts, vals, bits, series);
        }
        if (urc != 0) {
            rc = TSDB_ERR_INVALID;
        } else if (many && ((rc = route_ids(c, series, n, false)) != 0 || (rc = auth_ids(a, series, n, auth_need)) != 0)) {
            /* one row of a series the user may not insert into refuses the whole frame (A16, P8) */
        } else if (many && (rc = cvol_refuse_ids(series, n)) != 0) {
#ifdef TSDB_TEST_HOOKS
        } else if (n >= 16 && test_drop_insert_hit()) { /* the planted bug of TSDB_OP_INSERT's case, for packed frames */
#endif
        } else {
            if (defer_vals) {
                vals = pack_buf_get(&ws->pack_vals, &ws->pack_vals_cap, vals_need, pack_keep.arr, &vals_tmp);
                if (!vals)
                    rc = TSDB_ERR_NOMEM;
                else
                    tsdb_pack_unshape_values(raw, vals_off, n, type, valid, vals, vals + (size_t)n * w);
            }
            if (rc == 0) {
                uint8_t *bits = vals + (size_t)n * w;
                tsdb_values col = {(tsdb_type)type, vals, valid ? bits : NULL};
                dom_enter_list dlist = {.vols = NULL, .n = 0};
                rc = many ? dom_enter_ids(series, n, &dlist) : 0; /* a volume of a domain: handle() entered the one */
                if (rc == 0) {
                    rc = many ? tsdb_insert_values_ex(db, series, ts, &col, n, wflags)
                              : tsdb_insert_series_values_ex(db, s, ts, &col, n, wflags);
                    dom_exit_all(&dlist);
                    if (rc == 0 && many)
                        rc = cvol_full_after_admit_ids(series, n);
                }
            }
        }
    }
    if (raw_tmp)
        tsdb_free_big(raw, raw_need);
    if (ts_tmp)
        tsdb_free_big(ts, ts_need);
    if (vals_tmp)
        tsdb_free_big(vals, vals_need);
    if (ser_tmp)
        tsdb_free_big(series, ser_need);
    inflate_release(held);
    return rc;
}

/* The most bucket rows of `row` bytes that one reply frame carries (after its count). A reply with more buckets is
 * refused (TSDB_ERR_TOO_MANY_BUCKETS) rather than built. A request with a larger limit computes at most one bucket
 * more than a frame carries (the limit it runs with). One without a limit runs as it does embedded, so it is
 * refused at once when its span exceeds the engine's bucket limit, and its work and memory follow the buckets
 * with rows (src/query.c bq_window); running it with the frame as its limit would instead walk a sparse span
 * window by window that the engine refuses as a whole. */
static size_t frame_rows(size_t row) { return (TSDB_MAX_FRAME - 9 - 4) / row; }
static size_t frame_limit(uint64_t lim, size_t row)
{
    size_t cap = frame_rows(row);
    return lim > cap ? cap + 1 : (size_t)lim;
}

/* Bucket and TWA replies are the structs themselves: their layout is the wire's (little endian, no padding). */
_Static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "the wire is little endian");
_Static_assert(sizeof(tsdb_bucket) == TSDB_BUCKET_ROW && offsetof(tsdb_bucket, count) == 8 &&
                   offsetof(tsdb_bucket, sum) == 16 && offsetof(tsdb_bucket, min) == 24 &&
                   offsetof(tsdb_bucket, max) == 32 && offsetof(tsdb_bucket, isum) == 40 &&
                   offsetof(tsdb_bucket, imin) == 48 && offsetof(tsdb_bucket, imax) == 56,
               "tsdb_bucket is a QUERY_BUCKETS row");
_Static_assert(sizeof(tsdb_spread_bucket) == TSDB_SPREAD_ROW && offsetof(tsdb_spread_bucket, range) == 64 &&
                   offsetof(tsdb_spread_bucket, var_pop) == 72 && offsetof(tsdb_spread_bucket, var_samp) == 80 &&
                   offsetof(tsdb_spread_bucket, stddev_pop) == 88 && offsetof(tsdb_spread_bucket, stddev_samp) == 96,
               "tsdb_spread_bucket is a TSDB_SPREAD row");
_Static_assert(sizeof(tsdb_first_last_bucket) == TSDB_FIRST_LAST_ROW &&
                   offsetof(tsdb_first_last_bucket, first_ts) == 64 && offsetof(tsdb_first_last_bucket, last_ts) == 72 &&
                   offsetof(tsdb_first_last_bucket, first) == 80 && offsetof(tsdb_first_last_bucket, last) == 88 &&
                   offsetof(tsdb_first_last_bucket, ifirst) == 96 && offsetof(tsdb_first_last_bucket, ilast) == 104,
               "tsdb_first_last_bucket is a TSDB_QFIELDS_FIRST_LAST row");
_Static_assert(sizeof(tsdb_twa_bucket) == TSDB_TWA_ROW && offsetof(tsdb_twa_bucket, twa) == 8 &&
                   offsetof(tsdb_twa_bucket, area) == 16 && offsetof(tsdb_twa_bucket, covered_ms) == 24 &&
                   offsetof(tsdb_twa_bucket, count) == 32,
               "tsdb_twa_bucket is a QUERY_TWA row");

/* nb rows of `row` bytes in one frame (with the index of a QUERY_MULTI series when ix is not NULL); too many for a
 * frame: TOO_MANY_BUCKETS. Returns false when the connection is going away. */
static bool reply_rows(conn *c, obatch *ob, uint32_t id, const uint32_t *ix, const void *rows, size_t nb, size_t row)
{
    if (nb > frame_rows(row))
        return frame_put(c, ob, id, TSDB_ERR_TOO_MANY_BUCKETS, ix, NULL, 0, NULL, 0, NULL, 0);
    uint32_t n = (uint32_t)nb;
    return frame_put(c, ob, id, 0, ix, &n, 4, rows, nb * row, NULL, 0);
}

/* The bytes of a bucket in the reply to a request with these fields: tsdb_bucket, and what the bits append to it
 * (tsdb_spread_bucket since version 8, tsdb_first_last_bucket since 18) */
static size_t bucket_row(uint8_t fields)
{
    return fields & TSDB_SPREAD ? TSDB_SPREAD_ROW : fields & TSDB_QFIELDS_FIRST_LAST ? TSDB_FIRST_LAST_ROW : TSDB_BUCKET_ROW;
}

static void reply_buckets(conn *c, uint32_t id, const void *bb, size_t nb, uint8_t fields)
{
    reply_rows(c, NULL, id, NULL, bb, nb, bucket_row(fields));
}

/* A query request, parsed. The single handlers and QUERY_MULTI (whose template is the same payload) share the
 * parsers below, so both accept exactly the same requests. */
typedef struct qreq {
    tsdb_sid series;
    int64_t start, end, interval;
    tsdb_query_opts q;
    uint64_t threshold; /* LTTB */
    uint8_t unit, fields;
    uint32_t count;
    char *zone;       /* QUERY_BUCKETS; owned */
    int64_t *bounds;  /* QUERY_BOUNDS, QUERY_TWA; owned, aligned */
    uint32_t nbounds;
    tsdb_twa_opts twa;
    tsdb_resample_opts rs; /* QUERY_RESAMPLE; its step is in interval */
} qreq;

/* Whether the request has a form that version 18 added: a connection that said less gets INVALID, as from an older
 * server, so that a client's check of the version cannot be forgotten unnoticed. */
static bool qreq_v18(uint8_t op, const qreq *r)
{
    return op == TSDB_OP_QUERY_RESAMPLE || r->q.filter.kind != TSDB_FILTER_NONE ||
           (r->fields & (TSDB_QFIELDS_FIRST_LAST | TSDB_QFIELDS_FILTER));
}

/* A filter record; the engine judges its range (against the series' type) */
static int parse_filter(const uint8_t *p, tsdb_value_filter *f)
{
    *f = (tsdb_value_filter){0};
    if (p[0] == TSDB_FILTER_FLOAT) {
        memcpy(&f->min, p + 1, 8);
        memcpy(&f->max, p + 9, 8);
    } else if (p[0] == TSDB_FILTER_INT) {
        memcpy(&f->imin, p + 1, 8);
        memcpy(&f->imax, p + 9, 8);
    } else {
        return TSDB_ERR_INVALID;
    }
    f->kind = (tsdb_filter_kind)p[0];
    return 0;
}

/* The optional end of a QUERY_BUCKETS or QUERY_BOUNDS request: nothing, or the fields byte (version 8), or with
 * TSDB_QFIELDS_FILTER that and a filter record. Fills r->fields and r->q.filter. */
static int parse_fields(const uint8_t *p, size_t len, qreq *r)
{
    if (len == 0)
        return 0;
    r->fields = p[0];
    if ((r->fields & ~(TSDB_SPREAD | TSDB_QFIELDS_APPROX | TSDB_QFIELDS_FIRST_LAST | TSDB_QFIELDS_FILTER)) ||
        ((r->fields & TSDB_SPREAD) && (r->fields & TSDB_QFIELDS_FIRST_LAST)))
        return TSDB_ERR_INVALID;
    if (!(r->fields & TSDB_QFIELDS_FILTER))
        return len == 1 ? 0 : TSDB_ERR_INVALID;
    return len == 1 + TSDB_FILTER_WIRE_REC ? parse_filter(p + 1, &r->q.filter) : TSDB_ERR_INVALID;
}

static void qreq_free(qreq *r)
{
    free(r->zone);
    free(r->bounds);
}

static int copy_bounds(qreq *r, const uint8_t *p, uint32_t n)
{
    r->nbounds = n;
    if (!n)
        return 0;
    r->bounds = malloc((size_t)n * 8);
    if (!r->bounds)
        return TSDB_ERR_NOMEM;
    memcpy(r->bounds, p, (size_t)n * 8);
    return 0;
}

/* The largest LTTB threshold tsdbd computes (--lttb-max-threshold); a larger one is taken as this. Newest first
 * holds the chosen points until the last is chosen (8 bytes and the value's width each), so a threshold near the
 * rows of a series of billions would hold gigabytes for one request, outside --max-request-memory. A range of no
 * more rows than the cap still answers every point; one of more answers at most the cap. */
static uint64_t lttb_max_threshold = 16777216;

/* QUERY_VALUES (and QUERY_RAW, the same request) and QUERY_LTTB (the latter: the threshold, then optional order and
 * limit since version 9); a filter record after the limit since version 18 */
static int parse_values(const uint8_t *p, size_t len, bool lttb, qreq *r)
{
    *r = (qreq){.q = {TSDB_ASC, 0}};
    size_t head = lttb ? 32 : 24;
    if (len != head && len != head + 9 && len != head + 9 + TSDB_FILTER_WIRE_REC)
        return TSDB_ERR_INVALID;
    memcpy(&r->series, p, 8);
    memcpy(&r->start, p + 8, 8);
    memcpy(&r->end, p + 16, 8);
    if (lttb)
        memcpy(&r->threshold, p + 24, 8);
    if (len > head) {
        uint64_t lim;
        r->q.order = p[head] ? TSDB_DESC : TSDB_ASC;
        memcpy(&lim, p + head + 1, 8);
        r->q.limit = lim > SIZE_MAX ? SIZE_MAX : (size_t)lim;
    }
    if (len > head + 9) {
        int rc = parse_filter(p + head + 9, &r->q.filter);
        if (rc)
            return rc;
    }
    if (lttb && r->threshold > lttb_max_threshold)
        r->threshold = lttb_max_threshold;
    return lttb && r->threshold > SIZE_MAX ? TSDB_ERR_INVALID : 0;
}

/* QUERY_RESAMPLE: chunks as QUERY_VALUES, one row per time of the grid */
static int parse_resample(const uint8_t *p, size_t len, qreq *r)
{
    *r = (qreq){0};
    uint64_t lim;
    if (len != TSDB_RESAMPLE_LEN || (p[34] & ~TSDB_RESAMPLE_F_APPROX) || p[35])
        return TSDB_ERR_INVALID;
    memcpy(&r->series, p, 8);
    memcpy(&r->start, p + 8, 8);
    memcpy(&r->end, p + 16, 8);
    memcpy(&r->interval, p + 24, 8);
    r->rs = (tsdb_resample_opts){.method = (tsdb_resample_method)p[32], .order = p[33] ? TSDB_DESC : TSDB_ASC,
                                 .flags = p[34] & TSDB_RESAMPLE_F_APPROX ? TSDB_QOPT_APPROXIMATE : 0u};
    memcpy(&r->rs.max_gap_ms, p + 36, 8);
    memcpy(&lim, p + 44, 8);
    r->rs.limit = lim > SIZE_MAX ? SIZE_MAX : (size_t)lim;
    return 0;
}

/* The type of the values that an op answers for a series of type t (tsdb_query_resample: a curve is float64) */
static tsdb_type values_type(uint8_t op, const qreq *r, tsdb_type t)
{
    return op == TSDB_OP_QUERY_RESAMPLE && r->rs.method > TSDB_RESAMPLE_NEAREST ? TSDB_FLOAT64 : t;
}

/* QUERY_BUCKETS: interval or UTC calendar groups, optional fields (version 8/17/18) after the zone */
static int parse_buckets(const uint8_t *p, size_t len, qreq *r)
{
    *r = (qreq){0};
    uint16_t zl;
    uint64_t lim;
    if (len < 48 || (memcpy(&zl, p + 46, 2), len < 48u + zl) || memchr(p + 48, 0, zl) ||
        parse_fields(p + 48 + zl, len - 48u - zl, r) != 0)
        return TSDB_ERR_INVALID;
    memcpy(&r->series, p, 8);
    memcpy(&r->start, p + 8, 8);
    memcpy(&r->end, p + 16, 8);
    memcpy(&r->interval, p + 24, 8);
    r->unit = p[32];
    memcpy(&r->count, p + 33, 4);
    memcpy(&lim, p + 38, 8);
    r->q = (tsdb_query_opts){p[37] ? TSDB_DESC : TSDB_ASC,
                             frame_limit(lim, bucket_row(r->fields)),
                             (r->fields & TSDB_QFIELDS_APPROX) ? TSDB_QOPT_APPROXIMATE : 0u, r->q.filter};
    if (zl && !(r->zone = strndup((const char *)p + 48, zl)))
        return TSDB_ERR_NOMEM;
    return 0;
}

/* QUERY_BOUNDS: client bounds, optional fields after them */
static int parse_bounds(const uint8_t *p, size_t len, qreq *r)
{
    *r = (qreq){0};
    uint32_t n;
    uint64_t lim;
    if (len < 37 || (memcpy(&n, p + 33, 4), len < 37 + (size_t)n * 8) || n == 0 ||
        parse_fields(p + 37 + (size_t)n * 8, len - 37 - (size_t)n * 8, r) != 0)
        return TSDB_ERR_INVALID;
    memcpy(&r->series, p, 8);
    memcpy(&r->start, p + 8, 8);
    memcpy(&r->end, p + 16, 8);
    memcpy(&lim, p + 25, 8);
    r->q = (tsdb_query_opts){p[24] ? TSDB_DESC : TSDB_ASC,
                             frame_limit(lim, bucket_row(r->fields)),
                             (r->fields & TSDB_QFIELDS_APPROX) ? TSDB_QOPT_APPROXIMATE : 0u, r->q.filter};
    return copy_bounds(r, p + 37, n);
}

/* QUERY_TWA: the interval, calendar and bounds forms */
static int parse_twa(const uint8_t *p, size_t len, qreq *r)
{
    *r = (qreq){0};
    uint32_t n;
    int64_t gap;
    uint64_t lim;
    if (len < TSDB_TWA_HEADER || (memcpy(&n, p + 56, 4), len != TSDB_TWA_HEADER + (size_t)n * 8) ||
        (p[27] & ~TSDB_TWA_F_APPROX))
        return TSDB_ERR_INVALID;
    memcpy(&r->series, p, 8);
    memcpy(&r->start, p + 8, 8);
    memcpy(&r->end, p + 16, 8);
    memcpy(&gap, p + 28, 8);
    memcpy(&lim, p + 36, 8);
    memcpy(&r->interval, p + 44, 8);
    memcpy(&r->count, p + 52, 4);
    r->twa = (tsdb_twa_opts){.method = (tsdb_twa_method)p[24], .max_gap_ms = gap,
                             .order = p[25] ? TSDB_DESC : TSDB_ASC, .limit = (size_t)lim,
                             .flags = (p[27] & TSDB_TWA_F_APPROX) ? TSDB_QOPT_APPROXIMATE : 0u};
    r->unit = p[26];
    if ((n && (r->unit || r->interval)) || (r->unit && r->interval))
        return TSDB_ERR_INVALID;
    return copy_bounds(r, p + TSDB_TWA_HEADER, n);
}

static int handle_twa(conn *c, uint32_t id, const uint8_t *p, size_t len)
{
    qreq r;
    tsdb_twa_bucket *b = NULL;
    size_t nb = 0;
    int rc = parse_twa(p, len, &r);
    if (rc == 0) {
        if (r.nbounds) {
            rc = tsdb_query_twa_bounds(db, r.series, r.start, r.end, r.bounds, r.nbounds, &r.twa, &b, &nb);
        } else if (r.unit) {
            tsdb_group g = {(tsdb_unit)r.unit, r.count, NULL};
            rc = tsdb_query_twa_group(db, r.series, r.start, r.end, &g, &r.twa, &b, &nb);
        } else {
            rc = tsdb_query_twa(db, r.series, r.start, r.end, r.interval, &r.twa, &b, &nb);
        }
    }
    qreq_free(&r);
    if (rc == 0)
        reply_rows(c, NULL, id, NULL, b, nb, TSDB_TWA_ROW);
    free(b);
    return rc;
}

/* ------------------------------------------------------------ QUERY_MULTI */

static uint64_t multi_max_rows = 268435456; /* --multi-max-rows */

typedef struct mctx {
    conn *c;
    uint32_t id;
    uint8_t op, fields;
    const qreq *qr;
    obatch ob;
    values_out vo; /* VALUES, LTTB, RESAMPLE: the chunks of the series at the head */
    size_t cur;    /* the index vo is for, or SIZE_MAX */
    uint32_t answered;
    bool gone;
    const uint8_t *denied; /* a bit per series the user may not read (asked as TSDB_SID_NONE); NULL: none */
} mctx;

static bool rows_op(uint8_t op) /* answers chunks of rows, not buckets */
{
    return op == TSDB_OP_QUERY_VALUES || op == TSDB_OP_QUERY_LTTB || op == TSDB_OP_QUERY_RESAMPLE;
}

static int multi_fn(void *ctx, const tsdb_series_result *r)
{
    mctx *m = ctx;
    if (m->gone)
        return 1;
    uint32_t ix = (uint32_t)r->index;
    tsdb_series_result dr;
    if (m->denied && (m->denied[ix >> 3] >> (ix & 7) & 1)) { /* its own status, the others answered (A17) */
        dr = *r;
        dr.status = TSDB_ERR_DENIED;
        dr.n = 0;
        r = &dr;
    }
    bool ok = true;
    if (rows_op(m->op)) {
        values_out *o = &m->vo;
        if (m->cur != r->index) { /* a new series: its frames carry its type, as a single request's do */
            tsdb_type t = TSDB_FLOAT32;
            tsdb_series_type(db, r->series, &t);
            o->type = (uint8_t)values_type(m->op, m->qr, t);
            m->cur = r->index;
        }
        o->ix = &ix;
        if (r->n && !r->status && values_cb(o, r->ts, &r->values, r->n) != 0)
            ok = false;
        if (ok && r->last)
            ok = values_flush(o, true, r->status); /* the rest of the rows, or the error */
        o->ix = NULL;
    } else if (r->status) {
        ok = frame_put(m->c, &m->ob, m->id, r->status, &ix, NULL, 0, NULL, 0, NULL, 0);
    } else {
        size_t row = m->op == TSDB_OP_QUERY_TWA ? TSDB_TWA_ROW : bucket_row(m->fields);
        ok = reply_rows(m->c, &m->ob, m->id, &ix, r->buckets, r->n, row);
    }
    if (!ok) {
        m->gone = true;
        return 1;
    }
    if (r->last)
        m->answered++;
    return 0;
}

static int multi_cancelled(void *ctx)
{
    conn *c = ((mctx *)ctx)->c;
    return atomic_load_explicit(&c->cancel_running, memory_order_relaxed) || atomic_load(&c->closing);
}

static void multi_on_wait(void *ctx, int delta)
{
    mctx *m = ctx;
    if (delta > 0 && !ob_flush(&m->ob)) /* what is ready goes out while the head is computed */
        m->gone = true;
    worker_waits(delta);
}

/* Results held ahead of the head count against --max-request-memory; refused, the request goes on head-only. */
static int multi_budget_take(void *ctx, size_t n)
{
    (void)ctx;
    size_t cur = atomic_load_explicit(&req_mem.held, memory_order_relaxed);
    do {
        if (cur + n > req_budget)
            return 1;
    } while (!atomic_compare_exchange_weak_explicit(&req_mem.held, &cur, cur + n, memory_order_relaxed,
                                                    memory_order_relaxed));
    return 0;
}

static void multi_budget_give(void *ctx, size_t n)
{
    (void)ctx;
    atomic_fetch_sub_explicit(&req_mem.held, n, memory_order_relaxed);
}

static void multi_on_deferred(void *ctx)
{
    (void)ctx;
    metrics_multi_deferred();
}

/* The multi query of a QUERY_MULTI request: the header's arrays (aligned in the payload, which malloc returned)
 * and the template, parsed by the single op's parser into qr. */
static int multi_parse(const uint8_t *p, size_t len, tsdb_multi_query *q, qreq *qr, const tsdb_sid **series,
                       uint32_t *np, uint8_t *op, uint16_t *threads, uint64_t *max_rows)
{
    *qr = (qreq){0};
    if (len < TSDB_MULTI_HEADER)
        return TSDB_ERR_INVALID;
    uint8_t flags = p[1];
    uint32_t n, tlen, zero;
    *op = p[0];
    memcpy(threads, p + 2, 2);
    memcpy(&n, p + 4, 4);
    memcpy(max_rows, p + 8, 8);
    memcpy(&tlen, p + 16, 4);
    memcpy(&zero, p + 20, 4);
    if (zero || n == 0 || n > TSDB_MULTI_MAX_SERIES || (flags & ~63u))
        return TSDB_ERR_INVALID;
    size_t at = TSDB_MULTI_HEADER;
    const int64_t *arr[3] = {NULL, NULL, NULL};
    for (int k = 0; k < 3; k++)
        if (flags & (1u << k)) {
            arr[k] = (const int64_t *)(const void *)(p + at);
            at += (size_t)n * 8;
        }
    size_t sat = at; /* 24 + 8k: the ids are 8-aligned in the malloc'd payload */
    at += (size_t)n * 8;
    if (len < at || len - at != tlen)
        return TSDB_ERR_INVALID;
    *series = (const tsdb_sid *)(const void *)(p + sat);
    *np = n;
    const uint8_t *t = p + at;
    bool per_iv = flags & TSDB_MULTI_PER_INTERVAL;
    bool approx = (flags & TSDB_MULTI_WIRE_APPROX) != 0;
    unsigned trim = (flags & TSDB_MULTI_WIRE_TRIM_LO ? TSDB_MULTI_TRIM_LO : 0) |
                    (flags & TSDB_MULTI_WIRE_TRIM_HI ? TSDB_MULTI_TRIM_HI : 0);
    int rc;
    *q = (tsdb_multi_query){0};
    switch (*op) {
    case TSDB_OP_QUERY_VALUES:
    case TSDB_OP_QUERY_LTTB:
        rc = parse_values(t, tlen, *op == TSDB_OP_QUERY_LTTB, qr);
        if (rc == 0 && (per_iv || trim || approx))
            rc = TSDB_ERR_INVALID;
        q->kind = *op == TSDB_OP_QUERY_LTTB ? TSDB_MULTI_LTTB : TSDB_MULTI_VALUES;
        q->opts = qr->q;
        q->threshold = (size_t)qr->threshold;
        break;
    case TSDB_OP_QUERY_BUCKETS:
        rc = parse_buckets(t, tlen, qr);
        /* the server knows UTC only: a zone other than UTC is the single request's INVALID */
        if (rc == 0 && ((qr->zone && strcmp(qr->zone, "UTC") != 0) || trim || (per_iv && (qr->unit || qr->interval))))
            rc = TSDB_ERR_INVALID;
        q->kind = qr->fields & TSDB_SPREAD               ? TSDB_MULTI_SPREAD
                  : qr->fields & TSDB_QFIELDS_FIRST_LAST ? TSDB_MULTI_FIRST_LAST
                                                         : TSDB_MULTI_BUCKETS;
        q->opts = qr->q;
        if (approx)
            q->opts.flags |= TSDB_QOPT_APPROXIMATE;
        q->interval_ms = qr->interval;
        break;
    case TSDB_OP_QUERY_BOUNDS:
        rc = parse_bounds(t, tlen, qr);
        if (rc == 0 && per_iv)
            rc = TSDB_ERR_INVALID;
        q->kind = qr->fields & TSDB_SPREAD               ? TSDB_MULTI_SPREAD
                  : qr->fields & TSDB_QFIELDS_FIRST_LAST ? TSDB_MULTI_FIRST_LAST
                                                         : TSDB_MULTI_BUCKETS;
        q->opts = qr->q;
        if (approx)
            q->opts.flags |= TSDB_QOPT_APPROXIMATE;
        break;
    case TSDB_OP_QUERY_TWA:
        rc = parse_twa(t, tlen, qr);
        if (rc == 0 && ((trim && !qr->nbounds) || (per_iv && (qr->nbounds || qr->unit || qr->interval))))
            rc = TSDB_ERR_INVALID;
        q->kind = TSDB_MULTI_TWA;
        q->twa = qr->twa;
        if (approx)
            q->twa.flags |= TSDB_QOPT_APPROXIMATE;
        q->interval_ms = qr->interval;
        break;
    case TSDB_OP_QUERY_RESAMPLE:
        rc = parse_resample(t, tlen, qr);
        if (rc == 0 && (trim || (per_iv && qr->interval)))
            rc = TSDB_ERR_INVALID;
        q->kind = TSDB_MULTI_RESAMPLE;
        q->resample = qr->rs;
        if (approx)
            q->resample.flags |= TSDB_QOPT_APPROXIMATE;
        q->interval_ms = qr->interval;
        break;
    default: return TSDB_ERR_INVALID;
    }
    if (rc)
        return rc;
    /* the template names no series, and a field a per-series array replaces is 0 in it */
    if (qr->series != TSDB_MANY_SERIES || (arr[0] && qr->start) || (arr[1] && qr->end))
        return TSDB_ERR_INVALID;
    q->start = qr->start;
    q->end = qr->end;
    q->starts = arr[0];
    q->ends = arr[1];
    q->intervals = arr[2];
    q->bounds = qr->bounds;
    q->nbounds = qr->nbounds;
    q->trim = trim;
    return 0;
}

static void handle_multi(conn *c, req *r)
{
    static const uint32_t end_ix = TSDB_MULTI_END;
    mctx m = {.c = c, .id = r->id, .ob = {.c = c}, .cur = SIZE_MAX};
    tsdb_multi_query q;
    qreq qr;
    tsdb_group g = {0};
    const tsdb_sid *series = NULL;
    uint32_t n = 0;
    uint16_t threads = 0;
    uint64_t max_rows = 0;
    int rc = multi_parse(r->payload, r->len, &q, &qr, &series, &n, &m.op, &threads, &max_rows);
    if (rc == 0 && r->len >= 2 && (r->payload[1] & TSDB_MULTI_WIRE_APPROX) && atomic_load(&c->proto) < 17)
        rc = TSDB_ERR_INVALID;
    if (rc == 0 && qreq_v18(m.op, &qr) && atomic_load(&c->proto) < 18)
        rc = TSDB_ERR_INVALID;
    if (rc == 0 && !c->fwdo && req_observer_active()) /* on the member the client asked, as the request itself is */
        tn_count(auth_tenant(&c->auth), TN_MULTI_SUBQUERIES, n);
    if (rc == 0) /* before the rights: an id of a volume led elsewhere is not resolved here */
        rc = route_ids(c, series, n, true);
    tsdb_sid *own = NULL;
    uint8_t *denied = NULL;
    if (rc == 0 && !auth_all(&c->auth, R_READ)) {
        /* a series the user may not read is asked as an id that names none (status INVALID, no rows), which
         * multi_fn turns into DENIED: unknown and foreign ids answer alike (A16) */
        own = malloc((size_t)n * sizeof *own);
        denied = malloc(((size_t)n + 7) / 8);
        if (!own || !denied) {
            rc = TSDB_ERR_NOMEM;
        } else {
            auth_ids_mask(&c->auth, series, n, R_READ, own, denied);
            series = own;
            m.denied = denied;
        }
    }
    if (rc == 0) /* after the rights: a denied id says nothing about its volume (it is TSDB_SID_NONE now) */
        rc = cvol_lease_refuse_ids(series, n);
    if (rc == 0 && rows_op(m.op)) {
        m.vo = (values_out){.c = c, .id = r->id, .ob = &m.ob};
        if (!worker_query_bufs(&m.vo.ts, &m.vo.v))
            rc = TSDB_ERR_NOMEM;
    }
    if (rc == 0) {
        m.fields = qr.fields;
        m.qr = &qr;
        if ((m.op == TSDB_OP_QUERY_BUCKETS || m.op == TSDB_OP_QUERY_TWA) && qr.unit) {
            g = (tsdb_group){(tsdb_unit)qr.unit, qr.count, NULL}; /* UTC */
            q.group = &g;
        }
        tsdb_multi_opts mo = {.threads = threads,
                              .max_rows = max_rows == 0 || max_rows > multi_max_rows ? multi_max_rows : max_rows,
                              .cancelled = multi_cancelled,
                              .on_wait = multi_on_wait,
                              .budget_take = multi_budget_take,
                              .budget_give = multi_budget_give,
                              .on_deferred = multi_on_deferred,
                              .hook_ctx = &m};
        /* the end frame and the last batch go out after it, by whoever owns the output then (out_put) */
        c->streaming = true;
        atomic_fetch_add(&streaming_conns, 1);
        rc = tsdb_query_multi(db, &q, series, n, &mo, multi_fn, &m);
        atomic_fetch_sub(&streaming_conns, 1);
        c->streaming = false;
    }
    qreq_free(&qr);
    free(own);
    free(denied);
    metrics_multi_series(m.answered);
    if (!m.gone)
        frame_put(c, &m.ob, r->id, rc, &end_ix, &m.answered, 4, NULL, 0, NULL, 0);
    ob_flush(&m.ob);
    free(m.ob.p);
}

/* ------------------------------------------------------------ QUERY_LATEST */

/* The newest value of each of many series (protocol 14, docs/design-latest.md 6.2). The ids are answered in chunks
 * of TSDB_LATEST_FRAME_IDS, each a frame, so a million ids are never held as one reply; CANCEL is looked at between
 * chunks. A denied id is asked as TSDB_SID_NONE (NOTFOUND) and turned into DENIED, as QUERY_MULTI does (A16, A17). */
static void latest_put(uint8_t *o, const tsdb_latest_result *r)
{
    uint64_t v = 0;
    if (r->status == 0 && r->kind == TSDB_LATEST_VALUE) {
        switch (r->type) {
        case TSDB_FLOAT64: memcpy(&v, &r->v.f64, 8); break;
        case TSDB_INT64:
        case TSDB_COUNTER: v = (uint64_t)r->v.i64; break;
        case TSDB_BOOL: v = r->v.b; break;
        case TSDB_STATE: v = r->v.state; break;
        default: memcpy(&v, &r->v.f32, 4); break; /* float32: its bits in the low 4 bytes */
        }
    }
    int32_t st = r->status;
    memcpy(o, &st, 4);
    o[4] = r->status ? (uint8_t)TSDB_LATEST_NONE : r->kind;
    o[5] = r->status ? 0 : r->type;
    o[6] = o[7] = 0;
    int64_t ts = r->status || r->kind == TSDB_LATEST_NONE ? 0 : r->ts;
    memcpy(o + 8, &ts, 8);
    memcpy(o + 16, &v, 8);
}

/* One frame of the reply: the request's status, first, m, last, then the records. */
static bool latest_frame(conn *c, uint32_t id, int32_t status, uint32_t first, uint32_t m, bool last,
                         const uint8_t *rec)
{
    uint8_t h[TSDB_LATEST_PREFIX] = {0};
    memcpy(h, &first, 4);
    memcpy(h + 4, &m, 4);
    h[8] = last;
    return frame_put(c, NULL, id, status, NULL, h, sizeof h, rec, (size_t)m * TSDB_LATEST_REC, NULL, 0);
}

static void latest_acc(void)
{
    tsdb_query_stats s, *t = &req_acc.st;
    tsdb_last_query_stats(&s);
    req_acc.young_bytes += eng_last_query_young_bytes();
    query_stats_forget();
    req_acc.lat = true;
    t->elapsed_s += s.elapsed_s;
    t->rows += s.rows, t->rows_decoded += s.rows_decoded, t->rows_from_stats += s.rows_from_stats;
    t->memtable_rows += s.memtable_rows, t->bytes += s.bytes, t->bytes_read += s.bytes_read;
    t->parts += s.parts, t->granules += s.granules, t->granules_from_stats += s.granules_from_stats;
    t->rows_from_summary += s.rows_from_summary, t->granules_from_summary += s.granules_from_summary;
    t->result_rows += s.result_rows;
    /* A1: fold error bounds by max / OR (never sum). */
    if (s.max_abs_error > t->max_abs_error)
        t->max_abs_error = s.max_abs_error;
    if (s.max_rel_error > t->max_rel_error)
        t->max_rel_error = s.max_rel_error;
    t->lossy_flags |= s.lossy_flags;
}

static void handle_latest(conn *c, req *r)
{
    const uint8_t *p = r->payload;
    int rc = 0;
    uint32_t n = 0;
    uint8_t flags = 0;
    uint16_t threads = 0;
    int64_t end = 0;
    const int64_t *ends = NULL;
    const tsdb_sid *ids = NULL;
    if (r->len < TSDB_LATEST_HEADER) {
        rc = TSDB_ERR_INVALID;
    } else {
        flags = p[0];
        memcpy(&threads, p + 2, 2);
        memcpy(&n, p + 4, 4);
        memcpy(&end, p + 8, 8);
        bool per = flags & TSDB_LATEST_PER_END;
        size_t want = TSDB_LATEST_HEADER + (size_t)n * 8 * (per ? 2 : 1);
        if (p[1] || n == 0 || n > TSDB_LATEST_MAX_IDS ||
            (flags & ~(unsigned)(TSDB_LATEST_WITH_NULLS | TSDB_LATEST_PER_END)) || (per && end != 0) ||
            r->len != want) {
            rc = TSDB_ERR_INVALID;
        } else {
            /* the arrays are 8-aligned in the malloc'd payload */
            if (per)
                ends = (const int64_t *)(const void *)(p + TSDB_LATEST_HEADER);
            ids = (const tsdb_sid *)(const void *)(p + TSDB_LATEST_HEADER + (per ? (size_t)n * 8 : 0));
        }
    }
    if (rc) { /* a bad header: one frame, m = 0, last = 1 */
        latest_frame(c, r->id, rc, 0, 0, true, NULL);
        return;
    }
    if ((rc = route_ids(c, ids, n, true)) != 0) { /* before the rights, as in QUERY_MULTI */
        latest_frame(c, r->id, rc, 0, 0, true, NULL);
        return;
    }
    tsdb_sid *own = NULL;
    uint8_t *denied = NULL;
    if (!auth_all(&c->auth, R_READ)) {
        own = malloc((size_t)n * sizeof *own);
        denied = malloc(((size_t)n + 7) / 8);
        if (!own || !denied) {
            rc = TSDB_ERR_NOMEM;
        } else {
            auth_ids_mask(&c->auth, ids, n, R_READ, own, denied);
            ids = own;
        }
    }
    if (rc == 0) /* after the rights, as in QUERY_MULTI: a denied id says nothing about its volume */
        rc = cvol_lease_refuse_ids(ids, n);
    tsdb_latest_result *res = rc ? NULL : malloc((size_t)TSDB_LATEST_FRAME_IDS * sizeof *res);
    uint8_t *rec = rc ? NULL : malloc((size_t)TSDB_LATEST_FRAME_IDS * TSDB_LATEST_REC);
    if (rc == 0 && (!res || !rec))
        rc = TSDB_ERR_NOMEM;
    uint32_t first = 0;
    bool gone = false;
    while (rc == 0 && first < n) {
        if (atomic_load_explicit(&c->cancel_running, memory_order_relaxed) || atomic_load(&c->closing)) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        uint32_t m = n - first < TSDB_LATEST_FRAME_IDS ? n - first : TSDB_LATEST_FRAME_IDS;
        tsdb_latest_opts lo = {.end = end,
                               .ends = ends ? ends + first : NULL,
                               .with_nulls = (flags & TSDB_LATEST_WITH_NULLS) != 0,
                               .threads = threads};
        int lrc = tsdb_latest(db, ids + first, m, &lo, res);
        latest_acc();
        if (lrc != 0) {
            rc = lrc;
            break;
        }
        for (uint32_t i = 0; i < m; i++) {
            uint32_t ix = first + i;
            if (denied && (denied[ix >> 3] >> (ix & 7) & 1))
                res[i] = (tsdb_latest_result){.status = TSDB_ERR_DENIED, .kind = TSDB_LATEST_NONE};
            latest_put(rec + (size_t)i * TSDB_LATEST_REC, &res[i]);
        }
        first += m;
        if (!latest_frame(c, r->id, 0, first - m, m, first == n, rec)) {
            gone = true;
            break;
        }
    }
    if (rc && !gone) /* the request's status in a closing frame with no records (earlier frames may have gone out) */
        latest_frame(c, r->id, rc, first, 0, true, NULL);
    free(res);
    free(rec);
    free(own);
    free(denied);
}

/* ------------------------------------------------------------ FEED_SUBSCRIBE and FEED_INFO */

/* The change feed over the wire (protocol 18, docs/design-cdc.md "F2 to F7 as built"). A stream runs on the worker that
 * took the request for as long as it lasts, and counts as a waiting worker all that time, so the pool starts another
 * in its place; --feed-streams bounds how many there are. What it holds is bounded: one event, one batch, and a cache of
 * the series it has named (a series that lost its slot is named again). A slow client stops its stream in out_wait and
 * nothing else: the reader keeps no segment (the cleaner removes them on its own terms, and the stream then ends with
 * TSDB_ERR_FEED_GONE). */
static int feed_streams_max = 64; /* --feed-streams */
static atomic_int feed_streams_now;
static int feed_idle_rounds; /* tests/fuzz: a stream ends after so many waits without an event; 0: it goes on */
#define FEED_NAMED_SLOTS 65536u /* a power of two */
#define FEED_WAIT_MS 250        /* how soon CANCEL, a closed connection, a dropped user and SIGTERM are noticed */
static int feed_pos_ms = 1000;
#define FEED_QUIET_MS 5000

#ifdef TSDB_TEST_HOOKS
static const char *feed_mutant; /* TSDBD_FEED_MUTANT: planted bugs for tests/test_server_feed.c */
static bool feed_mut(const char *name) { return feed_mutant && strcmp(feed_mutant, name) == 0; }
#else
#define feed_mut(name) false
#endif

/* The rights as they are when a record is read, not when the wait for it began: an administrator whose revoke was
 * acknowledged must not see the user get a write made after it. auth_fresh costs an atomic load while nothing changed;
 * once it failed (the user was dropped) the login is gone and nothing more is allowed. */
typedef struct feed_rights {
    conn *c;
    int rc; /* TSDB_ERR_AUTH: dropped */
} feed_rights;

static int feed_login(feed_rights *fr)
{
    if (!feed_mut("staleauth") && fr->rc == 0)
        fr->rc = auth_fresh(&fr->c->auth);
    return fr->rc;
}

static int feed_accept(void *ctx, tsdb_sid id, const char *name)
{
    feed_rights *fr = ctx;
    (void)name;
    return feed_login(fr) == 0 && (feed_mut("norights") || auth_id(&fr->c->auth, id, R_READ) == 0);
}

/* The request into *o; o's selectors and *text (their patterns) are malloc'd, the rest points into the payload. */
static int feed_parse(const uint8_t *p, size_t len, uint32_t proto, tsdb_feed_opts *o, tsdb_feed_selector **sels,
                      char **text, char slot_out[TSDB_FEED_SLOT_NAME_MAX + 1])
{
    uint32_t h[6];
    slot_out[0] = 0;
    if (len < TSDB_FEED_WIRE_HEADER)
        return TSDB_ERR_INVALID;
    memcpy(h, p, sizeof h);
    uint32_t nvol = h[1], nids = h[2], nsel = h[3], ncur = h[4];
    uint16_t slot_len = (uint16_t)(h[5] & 0xffffu);
    uint16_t h5_hi = (uint16_t)(h[5] >> 16);
    uint32_t allowed_flags = (uint32_t)TSDB_FEED_FROM_OLDEST | (proto >= 19 ? (uint32_t)TSDB_FEED_REPLICA_OK : 0u);
    if ((h[0] & ~allowed_flags) || h5_hi || (slot_len && (proto < 19 || slot_len > TSDB_FEED_SLOT_NAME_MAX)) ||
        nvol > TSDB_VOL_ANY || ncur > TSDB_VOL_ANY || nids > TSDB_FEED_MAX_IDS || nsel > TSDB_FEED_MAX_SELECTORS)
        return TSDB_ERR_INVALID;
    size_t at = TSDB_FEED_WIRE_HEADER, cur_at = at, ids_at = cur_at + (size_t)ncur * TSDB_FEED_WIRE_CURSOR,
           vol_at = ids_at + (size_t)nids * 8;
    at = vol_at + (size_t)nvol * 4;
    if (at > len || len - at < slot_len ||
        len - at - slot_len > (size_t)nsel * (4 + TSDB_FEED_MAX_PATTERN)) /* before a buffer of that size is made */
        return TSDB_ERR_INVALID;
    /* the payload is 16-aligned, and so the lists are by their widths */
    *o = (tsdb_feed_opts){.flags = h[0], .ncursors = ncur, .nids = nids, .nvolumes = nvol, .nselectors = nsel};
    o->cursors = ncur ? (const tsdb_feed_cursor *)(const void *)(p + cur_at) : NULL;
    o->ids = nids ? (const tsdb_sid *)(const void *)(p + ids_at) : NULL;
    o->volumes = nvol ? (const uint32_t *)(const void *)(p + vol_at) : NULL;
    if (nsel) {
        *sels = calloc(nsel, sizeof **sels);
        *text = malloc(len - at - slot_len + nsel);
        if (!*sels || !*text)
            return TSDB_ERR_NOMEM;
    }
    char *t = *text;
    for (uint32_t i = 0; i < nsel; i++) {
        uint16_t n;
        if (len - at - slot_len < 4 || p[at] > TSDB_FEED_SEL_GLOB || p[at + 1] ||
            (memcpy(&n, p + at + 2, 2), n > TSDB_FEED_MAX_PATTERN) || len - at - slot_len - 4 < n ||
            memchr(p + at + 4, 0, n))
            return TSDB_ERR_INVALID;
        memcpy(t, p + at + 4, n);
        t[n] = 0;
        (*sels)[i] = (tsdb_feed_selector){.kind = p[at], .pattern = t};
        t += n + 1;
        at += 4u + n;
    }
    o->selectors = *sels;
    if (len - at != slot_len)
        return TSDB_ERR_INVALID;
    if (slot_len) {
        if (memchr(p + at, 0, slot_len))
            return TSDB_ERR_INVALID;
        memcpy(slot_out, p + at, slot_len);
        slot_out[slot_len] = 0;
    }
    return 0;
}

static void feed_event_head(uint8_t h[TSDB_FEED_WIRE_EVENT], const tsdb_feed_event *ev, uint8_t kind)
{
    memset(h, 0, TSDB_FEED_WIRE_EVENT);
    h[0] = kind;
    h[1] = (uint8_t)((ev->origin & 0x0fu) | ((ev->reserved & 0x0fu) << 4));
    h[2] = (uint8_t)ev->value_type;
    h[3] = (uint8_t)ev->series_flags;
    put32(h + 4, ev->volume);
    put32(h + 8, ev->check);
    memcpy(h + 12, &ev->status, 4);
    memcpy(h + 16, &ev->feed_id, 8);
    memcpy(h + 24, &ev->event, 8);
    memcpy(h + 32, &ev->group_last, 8);
    memcpy(h + 40, &ev->commit_ms, 8);
    memcpy(h + 48, &ev->series, 8);
}

/* 1: sent; 0: the connection is going away; TSDB_ERR_NOMEM */
static int feed_send(conn *c, obatch *ob, uint32_t id, const tsdb_feed_event *ev, tsdb_sid *named)
{
    uint8_t h[TSDB_FEED_WIRE_EVENT + 16];
    size_t hl = TSDB_FEED_WIRE_EVENT;
    if (ev->series != TSDB_SID_NONE && ev->name) {
        tsdb_sid *slot = &named[(ev->series ^ (ev->series >> 32) * 0x9e3779b1u) & (FEED_NAMED_SLOTS - 1)];
        if (*slot != ev->series) {
            *slot = ev->series;
            tsdb_feed_event s = *ev;
            tsdb_type type = TSDB_FLOAT32;
            if (tsdb_series_type(db, ev->series, &type) == 0)
                s.value_type = (int32_t)type;
            feed_event_head(h, &s, TSDB_FEED_WIRE_SERIES);
            if (!frame_put(c, ob, id, 0, NULL, h, hl, ev->name, strlen(ev->name), NULL, 0))
                return 0;
        }
    }
    feed_event_head(h, ev, (uint8_t)ev->kind);
    metrics_feed_event(ev->kind == TSDB_FEED_ROWS ? ev->n : 0);
    switch (ev->kind) {
    case TSDB_FEED_ROWS: {
        size_t vb = ev->n * tsdb_wire_width((unsigned)ev->values.type), nb = ev->values.valid ? (ev->n + 7) / 8 : 0;
        h[hl] = 1;
        h[hl + 1] = (uint8_t)ev->values.type;
        h[hl + 2] = nb ? TSDB_VALID : 0;
        h[hl + 3] = 0;
        put32(h + hl + 4, (uint32_t)ev->n);
        hl += 8;
        if (!nb)
            return frame_put(c, ob, id, 0, NULL, h, hl, ev->ts, ev->n * 8, ev->values.values, vb);
        uint8_t *v = feed_mut("nomem") ? NULL : malloc(vb + nb); /* a frame has three pieces */
        if (!v)
            return TSDB_ERR_NOMEM;
        memcpy(v, ev->values.values, vb);
        memcpy(v + vb, ev->values.valid, nb);
        bool ok = frame_put(c, ob, id, 0, NULL, h, hl, ev->ts, ev->n * 8, v, vb + nb);
        free(v);
        return ok;
    }
    case TSDB_FEED_DELETE:
        memcpy(h + hl, &ev->start, 8);
        memcpy(h + hl + 8, &ev->end, 8);
        hl += 16;
        break;
    case TSDB_FEED_RETENTION: memcpy(h + hl, &ev->limit_ms, 8); hl += 8; break;
    case TSDB_FEED_DROP: memcpy(h + hl, &ev->end, 8); hl += 8; break;
    default: break;
    }
    return frame_put(c, ob, id, 0, NULL, h, hl, NULL, 0, NULL, 0);
}

typedef struct feed_pos {
    tsdb_feed_cursor *cur;
    struct feed_pos_vol {
        uint64_t sent;  /* the event of the last position sent */
        uint64_t group; /* the end of the write that the last event sent belongs to */
    } *vol;
    size_t cap;
} feed_pos;

static bool feed_pos_room(feed_pos *ps, size_t nv)
{
    if (nv <= ps->cap)
        return true;
    tsdb_feed_cursor *nc = realloc(ps->cur, nv * sizeof *nc);
    if (nc)
        ps->cur = nc;
    struct feed_pos_vol *ns = realloc(ps->vol, nv * sizeof *ns);
    if (ns)
        ps->vol = ns;
    if (!nc || !ns)
        return false;
    for (size_t i = ps->cap; i < nv; i++)
        ps->vol[i] = (struct feed_pos_vol){UINT64_MAX, 0};
    ps->cap = nv;
    return true;
}

/* The positions that moved since the last time (all of them with `every`). One that comes in the middle of a large insert or
 * replace says so by its group_last, as the events around it do: a reader that applies whole writes must not take it for
 * the end of one. */
static bool feed_send_pos(conn *c, obatch *ob, uint32_t id, tsdb_feed *f, feed_pos *ps, bool every)
{
    if (!feed_pos_room(ps, tsdb_volume_count(db)))
        return true; /* a position is a convenience: later, perhaps */
    size_t n = tsdb_feed_position(f, ps->cur, ps->cap);
    for (size_t i = 0; i < n; i++) {
        const tsdb_feed_cursor *k = &ps->cur[i];
        if (k->volume >= ps->cap || (!every && ps->vol[k->volume].sent == k->event))
            continue;
        ps->vol[k->volume].sent = k->event;
        const uint64_t group = feed_mut("posgroup") ? 0 : ps->vol[k->volume].group;
        tsdb_feed_event ev = {.volume = k->volume, .check = k->check, .feed_id = k->feed_id, .event = k->event,
                              .group_last = group > k->event ? group : k->event,
                              .reserved = tsdb_feed_volume_flags(f, k->volume)};
        uint8_t h[TSDB_FEED_WIRE_EVENT];
        feed_event_head(h, &ev, TSDB_FEED_WIRE_POS);
        if (!frame_put(c, ob, id, 0, NULL, h, sizeof h, NULL, 0, NULL, 0))
            return false;
    }
    return true;
}

static const struct cluster_copy *route_copy(void);

/* H2: true when this server is permitted to serve change-feed traffic for volume `v`.
 * Without `replica_ok`: only the volume leader (`cvol_lead`).
 * With `replica_ok`: the leader, or a local replica in the ISR (`OWNER`/`STANDBY`) holding a valid cluster lease. */
static bool feed_vol_ok_here(uint32_t v, bool replica_ok)
{
    if (v == 0 || !cvol_active())
        return true;
    uint64_t ep = 0;
    if (cvol_lead(v, &ep))
        return true;
    if (!replica_ok)
        return false;
    if (tsdb_cvol_role(db, v) != CVOL_REPLICA)
        return false;
    if (!cluster_lease_valid())
        return false;
    const struct cluster_copy *cp = route_copy();
    const struct cluster_copy_vol *cv = cp ? cluster_copy_vol(cp, v) : NULL;
    if (!cv)
        return false;
    int role = cluster_copy_role(cv, cp->self);
    return role == TSDB_ROLE_OWNER || role == TSDB_ROLE_STANDBY;
}

/* H2: when a slot lookup misses locally on a cluster member, route to any cluster volume not hosted on this node
 * (D-S8: we cannot know whether the slot lives there, so never answer terminal NOTFOUND/DENIED). When all cluster
 * volumes are hosted locally and there is a single volume not eligible here (e.g. lagging follower), route to it. */
static int feed_route_slot_missing(conn *c, bool replica_ok)
{
    const struct cluster_copy *cp = route_copy();
    if (!cp || cp->nvolumes == 0)
        return 0;
    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        uint32_t v = cp->volumes[i].number;
        if (v > 0 && v < TSDB_VOL_ANY && tsdb_cvol_role(db, v) == CVOL_NONE && !feed_vol_ok_here(v, replica_ok)) {
            unav_vol = (uint16_t)v;
            return route_fill(c, (uint16_t)v);
        }
    }
    if (cp->nvolumes == 1) {
        uint32_t v = cp->volumes[0].number;
        if (v > 0 && v < TSDB_VOL_ANY && !feed_vol_ok_here(v, replica_ok)) {
            unav_vol = (uint16_t)v;
            return route_fill(c, (uint16_t)v);
        }
    }
    return 0;
}

/* H2: check every cluster volume currently in an active feed stream; returns false with `*bad_vol` set if this node
 * is no longer eligible (demoted leader, evicted from ISR, or lost cluster lease). */
static bool feed_stream_cluster_ok(tsdb_feed *f, bool replica_ok, uint32_t *bad_vol)
{
    if (!cvol_active())
        return true;
    tsdb_feed_cursor stack_cur[16];
    size_t n = tsdb_feed_position(f, stack_cur, 16);
    tsdb_feed_cursor *cur = stack_cur;
    if (n > 16) {
        cur = malloc(n * sizeof *cur);
        if (!cur)
            return true;
        size_t n2 = tsdb_feed_position(f, cur, n);
        n = n2 < n ? n2 : n;
    }
    bool ok = true;
    for (size_t i = 0; i < n; i++) {
        if (cur[i].volume > 0 && !feed_vol_ok_here(cur[i].volume, replica_ok)) {
            *bad_vol = cur[i].volume;
            ok = false;
            break;
        }
    }
    if (cur != stack_cur)
        free(cur);
    return ok;
}

/* Verify whether conn `c` may use durable slot `name` (subscribe/advance: owner or superuser; drop: owner, tenant admin,
 * or superuser). Uses O(slots) root lookup instead of scanning all volumes, and returns DENIED (never NOTFOUND) to
 * callers who are not authorized to administer `name` so slot existence is not leaked. */
static int feed_slot_auth_check(const conn *c, const char *name, bool allow_admin)
{
    if (!auth_enabled() || auth_conn_super(&c->auth))
        return 0;
    fslot_open_info info;
    int rc = feedslot_lookup_root(db, name, &info);
    if (rc == TSDB_ERR_NOTFOUND)
        return auth_may_admin_slot(&c->auth, name, NULL) ? TSDB_ERR_NOTFOUND : TSDB_ERR_DENIED;
    if (rc != 0)
        return rc;
    const char *user = auth_username(&c->auth);
    bool is_owner = user && info.owner[0] && strcmp(info.owner, user) == 0;
    bool ok = is_owner || (allow_admin && auth_may_admin_slot(&c->auth, name, info.owner));
    feedslot_open_info_free(&info);
    return ok ? 0 : TSDB_ERR_DENIED;
}

static void handle_feed(conn *c, req *r)
{
    tsdb_feed_opts o;
    tsdb_feed_selector *sels = NULL;
    char *text = NULL;
    char slot_name[TSDB_FEED_SLOT_NAME_MAX + 1] = {0};
    tsdb_feed *f = NULL;
    feed_pos ps = {0};
    obatch ob = {.c = c};
    feed_rights rights = {.c = c};
    bool gone = false, counted = false;
    tsdb_sid *named = calloc(FEED_NAMED_SLOTS, sizeof *named);
    uint32_t proto = atomic_load(&c->proto);
    int rc = proto < 18 ? TSDB_ERR_INVALID : feed_parse(r->payload, r->len, proto, &o, &sels, &text, slot_name);
    if (rc == 0 && !named)
        rc = TSDB_ERR_NOMEM;
    const bool replica_ok = (o.flags & TSDB_FEED_REPLICA_OK) != 0;
    /* D-S8: cluster routing MUST run before series-ID / slot auth checks so non-owner/non-replica nodes return MOVED
     * rather than terminal DENIED or NOTFOUND. Validate volume IDs (< TSDB_VOL_ANY) before any uint16_t cast. */
    if (rc == 0 && cvol_active()) {
        if (o.nvolumes > 0) {
            for (size_t i = 0; i < o.nvolumes; i++) {
                if (o.volumes[i] >= TSDB_VOL_ANY) {
                    rc = TSDB_ERR_NOTFOUND;
                    break;
                }
                if (o.volumes[i] > 0 && !feed_vol_ok_here(o.volumes[i], replica_ok)) {
                    unav_vol = (uint16_t)o.volumes[i];
                    rc = route_fill(c, (uint16_t)o.volumes[i]);
                    break;
                }
            }
        } else if (o.nids > 0) {
            for (size_t i = 0; i < o.nids; i++) {
                tsdb_sid id = o.ids[i];
                if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY)
                    continue;
                uint32_t v = (uint32_t)TSDB_SID_VOLUME(id);
                if (v > 0 && !feed_vol_ok_here(v, replica_ok)) {
                    unav_vol = (uint16_t)v;
                    rc = route_fill(c, (uint16_t)v);
                    break;
                }
            }
        }
        if (rc == 0 && o.ncursors > 0) {
            for (size_t i = 0; i < o.ncursors; i++) {
                if (o.cursors[i].volume >= TSDB_VOL_ANY) {
                    rc = TSDB_ERR_NOTFOUND;
                    break;
                }
                if (o.cursors[i].volume > 0 && !feed_vol_ok_here(o.cursors[i].volume, replica_ok)) {
                    unav_vol = (uint16_t)o.cursors[i].volume;
                    rc = route_fill(c, (uint16_t)o.cursors[i].volume);
                    break;
                }
            }
        }
        if (rc == 0 && slot_name[0]) {
            fslot_open_info sinfo;
            int lrc = feedslot_lookup_root(db, slot_name, &sinfo);
            if (lrc == 0) {
                for (size_t i = 0; i < sinfo.nvols; i++) {
                    if (sinfo.vols[i] > 0 && sinfo.vols[i] < TSDB_VOL_ANY &&
                        !feed_vol_ok_here(sinfo.vols[i], replica_ok)) {
                        unav_vol = (uint16_t)sinfo.vols[i];
                        rc = route_fill(c, (uint16_t)sinfo.vols[i]);
                        break;
                    }
                }
                feedslot_open_info_free(&sinfo);
            } else if (lrc == TSDB_ERR_NOTFOUND && o.nvolumes == 0 && o.nids == 0) {
                rc = feed_route_slot_missing(c, replica_ok);
            }
        } else if (rc == 0 && o.nvolumes == 0 && o.nids == 0 && !slot_name[0]) {
            const struct cluster_copy *cp = route_copy();
            for (uint32_t i = 0; cp && i < cp->nvolumes; i++) {
                uint32_t v = cp->volumes[i].number;
                if (v > 0 && v < TSDB_VOL_ANY && !feed_vol_ok_here(v, replica_ok)) {
                    unav_vol = (uint16_t)v;
                    rc = route_fill(c, (uint16_t)v);
                    break;
                }
            }
        }
    }
    if (rc == 0 && o.nids && !feed_mut("norights"))
        rc = auth_ids(&c->auth, o.ids, o.nids, R_READ);
    if (rc == 0 && slot_name[0])
        rc = feed_slot_auth_check(c, slot_name, false);
    if (rc == 0) {
        counted = true;
        if (atomic_fetch_add(&feed_streams_now, 1) >= feed_streams_max && !feed_mut("nocap"))
            rc = TSDB_ERR_NOMEM;
    }
    if (rc == 0) {
        if (auth_enabled())
            o.accept = feed_accept, o.accept_ctx = &rights;
        rc = slot_name[0] ? tsdb_feed_open_slot(db, slot_name, &o, &f) : tsdb_feed_open(db, &o, &f);
    }
    uint32_t moved_vol = TSDB_VOL_ANY;
    if (rc == 0) {
        metrics_feed_streams(1);
        if (!feed_mut("nopark"))
            worker_waits(1);
        worker_parked = true;
        int64_t pos_at = 0, sent_at = mono_ms();
        int idle = 0;
        bool first = !feed_mut("nofirstpos");
        if (feed_mut("earlypos")) { /* planted: before the login is looked at */
            feed_send_pos(c, &ob, r->id, f, &ps, true);
            first = false;
        }
        if (feed_mut("earlypos") || feed_mut("slowopen")) { /* the login ends while the feed opens */
            fprintf(stderr, "tsdbd: a feed waits for its login to end\n"); /* the test reads this */
            for (int i = 0; i < 1000 && feed_login(&rights) == 0; i++)
                usleep(10000);
        }
        while (rc == 0) {
            if (atomic_load(&c->closing)) {
                gone = true;
                break;
            }
            if (atomic_load_explicit(&c->cancel_running, memory_order_relaxed) && !feed_mut("nocancel")) {
                rc = TSDB_ERR_STOPPED;
                break;
            }
            if (stopping) {
                rc = TSDB_ERR_UNAVAILABLE;
                break;
            }
            if ((rc = feed_login(&rights)) != 0) {
                atomic_store(&c->auth_end, true);
                break;
            }
            if (cvol_active() && !feed_stream_cluster_ok(f, replica_ok, &moved_vol)) {
                rc = TSDB_ERR_MOVED;
                break;
            }
            /* first of all where every volume stands: a client that stores what it gets then has a position of each, also
             * of one that stays quiet (one without a position is not followed from now when it comes back) */
            if (first) {
                first = false;
                if (!feed_send_pos(c, &ob, r->id, f, &ps, true)) {
                    gone = true;
                    break;
                }
                pos_at = sent_at;
            }
            tsdb_feed_event ev;
            int nrc = tsdb_feed_next(f, 0, &ev);
            /* the login ended while it looked: what it left out since is behind the positions now, and neither they nor a
             * later event (one that no rights are asked for: a drop) may reach the client */
            if (feed_login(&rights) != 0 && !feed_mut("latepos"))
                continue;
            int64_t t = mono_ms();
            bool quiet = nrc == TSDB_ERR_STOPPED && t - sent_at >= FEED_QUIET_MS;
            if (nrc == TSDB_ERR_STOPPED && (quiet || t - pos_at >= feed_pos_ms)) {
                if (!feed_send_pos(c, &ob, r->id, f, &ps, quiet)) {
                    gone = true;
                    break;
                }
                pos_at = t;
            }
            if (nrc == TSDB_ERR_STOPPED) { /* nothing at hand: what is batched goes out before the wait */
                if (ob.len || quiet)
                    sent_at = t;
                if (!ob_flush(&ob)) {
                    gone = true;
                    break;
                }
                if (feed_idle_rounds && ++idle >= feed_idle_rounds) {
                    rc = TSDB_ERR_STOPPED;
                    break;
                }
                nrc = tsdb_feed_next(f, FEED_WAIT_MS, &ev);
                if (nrc == TSDB_ERR_STOPPED || (feed_login(&rights) != 0 && !feed_mut("latepos")))
                    continue;
                t = mono_ms();
            }
            if (nrc != 0) {
                rc = nrc;
                break;
            }
            /* the size first: a volume added since the last position has no place yet */
            if (!feed_pos_room(&ps, (size_t)ev.volume + 1)) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            ps.vol[ev.volume].group = ev.group_last;
            if (ev.kind == TSDB_FEED_END && ev.status == TSDB_ERR_MOVED && moved_vol == TSDB_VOL_ANY)
                moved_vol = ev.volume;
            int src = feed_send(c, &ob, r->id, &ev, named);
            if (src <= 0) {
                gone = src == 0;
                rc = src;
                break;
            }
            sent_at = t;
            /* also while there is always a next event (a reader that catches up): the quiet volumes' positions, and
             * those past what was left out, move on */
            if (t - pos_at >= feed_pos_ms && !feed_mut("nomidpos")) {
                if (!feed_send_pos(c, &ob, r->id, f, &ps, false)) {
                    gone = true;
                    break;
                }
                pos_at = t;
            }
        }
        worker_parked = false;
        if (!feed_mut("nopark"))
            worker_waits(-1);
        metrics_feed_streams(-1);
    }
    if (counted)
        atomic_fetch_sub(&feed_streams_now, 1);
    tsdb_feed_close(f);
    free(sels);
    free(text);
    free(named);
    free(ps.cur);
    free(ps.vol);
    if (!gone) {
        if (rc == TSDB_ERR_MOVED && cvol_active() && moved_vol != TSDB_VOL_ANY && !rmv.on) {
            unav_vol = (uint16_t)moved_vol;
            rc = route_fill(c, moved_vol);
        }
        frame_put(c, &ob, r->id, rc, NULL, NULL, 0, NULL, 0, NULL, 0);
        rmv.on = false;
    }
    ob_flush(&ob);
    free(ob.p);
}

static void handle_feed_info(conn *c, req *r)
{
    size_t nv = tsdb_volume_count(db);
    uint8_t *b = r->len || atomic_load(&c->proto) < 18 ? NULL : calloc(8 + nv * TSDB_FEED_INFO_REC, 1);
    if (!b) {
        reply_status(c, r->id, r->len || atomic_load(&c->proto) < 18 ? TSDB_ERR_INVALID : TSDB_ERR_NOMEM);
        return;
    }
    uint32_t n = 0;
    for (size_t v = cvol_active() ? 1 : 0; v < nv; v++) {
        tsdb_feed_info fi;
        if (tsdb_feed_info_get(db, (uint32_t)v, &fi) != 0)
            continue;
        uint8_t *o = b + 8 + (size_t)n++ * TSDB_FEED_INFO_REC;
        put32(o, (uint32_t)v);
        put32(o + 4, fi.on != 0);
        memcpy(o + 8, &fi.feed_id, 8);
        memcpy(o + 16, &fi.floor_event, 8);
        memcpy(o + 24, &fi.last_event, 8);
        put32(o + 32, fi.retention_s);
        put32(o + 36, fi.min_free_pct);
        memcpy(o + 40, &fi.max_bytes, 8);
        memcpy(o + 48, &fi.retained_segments, 8);
        memcpy(o + 56, &fi.retained_bytes, 8);
    }
    put32(b, n);
    reply(c, r->id, 0, b, 8 + (size_t)n * TSDB_FEED_INFO_REC, NULL, 0, NULL, 0);
    free(b);
}

static size_t align8_sz(size_t n) { return (n + 7u) & ~(size_t)7u; }

static bool pad_zero(const uint8_t *p, size_t from, size_t to)
{
    for (size_t i = from; i < to; i++)
        if (p[i] != 0)
            return false;
    return true;
}

static void handle_feed_advance(conn *c, req *r)
{
    const uint8_t *p = r->payload;
    size_t len = r->len;
    if (atomic_load(&c->proto) < 19 || len < TSDB_FEED_ADVANCE_HEADER) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    uint32_t flags, ncur, z32;
    uint16_t nlen, z16;
    memcpy(&flags, p, 4);
    memcpy(&nlen, p + 4, 2);
    memcpy(&z16, p + 6, 2);
    memcpy(&ncur, p + 8, 4);
    memcpy(&z32, p + 12, 4);
    if (z16 || z32 || nlen == 0 || nlen > TSDB_FEED_SLOT_NAME_MAX || ncur == 0 || ncur > TSDB_VOL_ANY ||
        (flags & ~(uint32_t)TSDB_FEED_SLOT_RESYNCED)) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    size_t npad = align8_sz(nlen);
    size_t need = TSDB_FEED_ADVANCE_HEADER + npad + (size_t)ncur * TSDB_FEED_WIRE_CURSOR;
    if (len != need || memchr(p + TSDB_FEED_ADVANCE_HEADER, 0, nlen) ||
        !pad_zero(p + TSDB_FEED_ADVANCE_HEADER, nlen, npad)) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    char name[TSDB_FEED_SLOT_NAME_MAX + 1];
    memcpy(name, p + TSDB_FEED_ADVANCE_HEADER, nlen);
    name[nlen] = 0;
    const tsdb_feed_cursor *cur = (const tsdb_feed_cursor *)(const void *)(p + TSDB_FEED_ADVANCE_HEADER + npad);
    int rc = 0;
    /* D-S8: route cluster volumes before volume-local slot auth checks. */
    if (cvol_active()) {
        for (uint32_t i = 0; i < ncur; i++) {
            if (cur[i].volume >= TSDB_VOL_ANY) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            uint64_t ep = 0;
            if (cur[i].volume > 0 && !cvol_lead(cur[i].volume, &ep)) {
                unav_vol = (uint16_t)cur[i].volume;
                rc = route_fill(c, (uint16_t)cur[i].volume);
                break;
            }
        }
    }
    if (rc == 0)
        rc = feed_slot_auth_check(c, name, false);
    if (rc == 0) {
        int32_t stack_st[16];
        int32_t *pvs = ncur <= 16 ? stack_st : malloc((size_t)ncur * sizeof *pvs);
        if (!pvs) {
            rc = TSDB_ERR_NOMEM;
        } else {
            rc = feedslot_db_advance(db, name, cur, ncur, flags, pvs);
            if (rc == 0) {
                for (uint32_t i = 0; i < ncur; i++) {
                    if (pvs[i] != 0) {
                        rc = pvs[i];
                        if (rc == TSDB_ERR_READONLY && cvol_active() && cur[i].volume > 0 &&
                            cur[i].volume < TSDB_VOL_ANY) {
                            unav_vol = (uint16_t)cur[i].volume;
                            rc = route_fill(c, (uint16_t)cur[i].volume);
                        }
                        break;
                    }
                }
            }
            if (pvs != stack_st)
                free(pvs);
        }
    }
    reply_status(c, r->id, rc);
}

static void handle_feed_slot_create(conn *c, req *r)
{
    const uint8_t *p = r->payload;
    size_t len = r->len;
    if (atomic_load(&c->proto) < 19 || len < TSDB_FEED_SLOT_CREATE_HEADER) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    uint32_t flags, nvol, z32;
    uint16_t nlen, olen;
    int64_t max_age_s;
    uint64_t max_bytes;
    memcpy(&flags, p, 4);
    memcpy(&nlen, p + 4, 2);
    memcpy(&olen, p + 6, 2);
    memcpy(&nvol, p + 8, 4);
    memcpy(&z32, p + 12, 4);
    memcpy(&max_age_s, p + 16, 8);
    memcpy(&max_bytes, p + 24, 8);
    if (z32 || nlen == 0 || nlen > TSDB_FEED_SLOT_NAME_MAX || olen > TSDB_FEED_SLOT_NAME_MAX || nvol > TSDB_VOL_ANY ||
        (flags & ~(uint32_t)(TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_RESET | TSDB_FEED_SLOT_FROM_OLDEST)) ||
        ((flags & TSDB_FEED_SLOT_ALL_VOLUMES) && nvol != 0) ||
        (!(flags & (TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_RESET)) && nvol == 0)) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    size_t str_raw = (size_t)nlen + olen;
    size_t str_pad = align8_sz(str_raw);
    size_t need = TSDB_FEED_SLOT_CREATE_HEADER + str_pad + (size_t)nvol * 4;
    if (len != need || memchr(p + TSDB_FEED_SLOT_CREATE_HEADER, 0, nlen) ||
        (olen && memchr(p + TSDB_FEED_SLOT_CREATE_HEADER + nlen, 0, olen)) ||
        !pad_zero(p + TSDB_FEED_SLOT_CREATE_HEADER, str_raw, str_pad)) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    char name[TSDB_FEED_SLOT_NAME_MAX + 1], owner[TSDB_FEED_SLOT_NAME_MAX + 1];
    memcpy(name, p + TSDB_FEED_SLOT_CREATE_HEADER, nlen);
    name[nlen] = 0;
    memcpy(owner, p + TSDB_FEED_SLOT_CREATE_HEADER + nlen, olen);
    owner[olen] = 0;
    const uint32_t *vols = nvol ? (const uint32_t *)(const void *)(p + TSDB_FEED_SLOT_CREATE_HEADER + str_pad) : NULL;
    /* D-S8: route cluster volumes before volume-local slot auth/existence checks. */
    if (cvol_active()) {
        if (nvol > 0) {
            for (uint32_t i = 0; i < nvol; i++) {
                if (vols[i] >= TSDB_VOL_ANY) {
                    reply_status(c, r->id, TSDB_ERR_INVALID);
                    return;
                }
                uint64_t ep = 0;
                if (vols[i] > 0 && !cvol_lead(vols[i], &ep)) {
                    unav_vol = (uint16_t)vols[i];
                    reply_status(c, r->id, route_fill(c, (uint16_t)vols[i]));
                    return;
                }
            }
        } else if (flags & TSDB_FEED_SLOT_RESET) {
            fslot_open_info sinfo;
            int lrc = feedslot_lookup_root(db, name, &sinfo);
            if (lrc == 0) {
                for (size_t i = 0; i < sinfo.nvols; i++) {
                    uint64_t ep = 0;
                    if (sinfo.vols[i] > 0 && !cvol_lead(sinfo.vols[i], &ep)) {
                        uint32_t mv = sinfo.vols[i];
                        feedslot_open_info_free(&sinfo);
                        unav_vol = (uint16_t)mv;
                        reply_status(c, r->id, route_fill(c, mv));
                        return;
                    }
                }
                feedslot_open_info_free(&sinfo);
            } else if (lrc == TSDB_ERR_NOTFOUND) {
                int rrc = feed_route_slot_missing(c, false);
                if (rrc != 0) {
                    reply_status(c, r->id, rrc);
                    return;
                }
            }
        } else if (flags & TSDB_FEED_SLOT_ALL_VOLUMES) {
            const struct cluster_copy *cp = route_copy();
            for (uint32_t i = 0; cp && i < cp->nvolumes; i++) {
                uint32_t v = cp->volumes[i].number;
                uint64_t ep = 0;
                if (v > 0 && !cvol_lead(v, &ep)) {
                    unav_vol = (uint16_t)v;
                    reply_status(c, r->id, route_fill(c, (uint16_t)v));
                    return;
                }
            }
        }
    }
    if (auth_enabled() && !auth_conn_super(&c->auth)) {
        const char *u = auth_username(&c->auth);
        if (!u || !u[0]) {
            reply_status(c, r->id, TSDB_ERR_DENIED);
            return;
        }
        if (!owner[0])
            snprintf(owner, sizeof owner, "%s", u);
        if (!auth_may_admin_slot(&c->auth, name, owner)) {
            reply_status(c, r->id, TSDB_ERR_DENIED);
            return;
        }
        /* If the slot already exists (idempotent CREATE or RESET), caller must also manage its current owner. */
        fslot_open_info ex;
        int lrc = feedslot_lookup_root(db, name, &ex);
        if (lrc == 0) {
            bool ok = auth_may_admin_slot(&c->auth, name, ex.owner);
            feedslot_open_info_free(&ex);
            if (!ok) {
                reply_status(c, r->id, TSDB_ERR_DENIED);
                return;
            }
        }
    }
    tsdb_feed_slot_spec sp = {
        .name = name,
        .owner = owner[0] ? owner : NULL,
        .volumes = vols,
        .nvolumes = nvol,
        .max_age_s = max_age_s,
        .max_bytes = max_bytes,
    };
    size_t cap = tsdb_volume_count(db);
    if (cap < 1)
        cap = 1;
    tsdb_feed_cursor *start = calloc(cap, sizeof *start);
    if (!start) {
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
    size_t nout = 0;
    int rc = tsdb_feed_slot_create(db, &sp, flags, start, cap, &nout);
    if (rc != 0) {
        free(start);
        reply_status(c, r->id, rc);
        return;
    }
    if (nout > cap)
        nout = cap;
    size_t blen = 8 + nout * TSDB_FEED_WIRE_CURSOR;
    uint8_t *b = calloc(1, blen);
    if (!b) {
        free(start);
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
    put32(b, (uint32_t)nout);
    for (size_t i = 0; i < nout; i++)
        memcpy(b + 8 + i * TSDB_FEED_WIRE_CURSOR, &start[i], TSDB_FEED_WIRE_CURSOR);
    reply(c, r->id, 0, b, blen, NULL, 0, NULL, 0);
    free(b);
    free(start);
}

static void handle_feed_slot_drop(conn *c, req *r)
{
    const uint8_t *p = r->payload;
    size_t len = r->len;
    if (atomic_load(&c->proto) < 19 || len < TSDB_FEED_SLOT_DROP_HEADER) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    uint16_t nlen, z16;
    memcpy(&nlen, p, 2);
    memcpy(&z16, p + 2, 2);
    if (z16 || nlen == 0 || nlen > TSDB_FEED_SLOT_NAME_MAX || len != TSDB_FEED_SLOT_DROP_HEADER + (size_t)nlen ||
        memchr(p + TSDB_FEED_SLOT_DROP_HEADER, 0, nlen)) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    char name[TSDB_FEED_SLOT_NAME_MAX + 1];
    memcpy(name, p + TSDB_FEED_SLOT_DROP_HEADER, nlen);
    name[nlen] = 0;
    int rc = 0;
    /* D-S8: route cluster volumes before volume-local slot auth checks. */
    if (cvol_active()) {
        fslot_open_info sinfo;
        int lrc = feedslot_lookup_root(db, name, &sinfo);
        if (lrc == 0) {
            for (size_t i = 0; i < sinfo.nvols; i++) {
                uint64_t ep = 0;
                if (sinfo.vols[i] > 0 && !cvol_lead(sinfo.vols[i], &ep)) {
                    unav_vol = (uint16_t)sinfo.vols[i];
                    rc = route_fill(c, sinfo.vols[i]);
                    break;
                }
            }
            feedslot_open_info_free(&sinfo);
        } else if (lrc == TSDB_ERR_NOTFOUND) {
            rc = feed_route_slot_missing(c, false);
        }
    }
    if (rc == 0)
        rc = feed_slot_auth_check(c, name, true);
    if (rc == 0)
        rc = tsdb_feed_slot_drop(db, name);
    reply_status(c, r->id, rc);
}

static void handle_feed_slot_list(conn *c, req *r)
{
    if (atomic_load(&c->proto) < 19 || r->len != 0) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    tsdb_feed_slot_info *list = NULL;
    size_t n = 0;
    int rc = tsdb_feed_slot_list(db, &list, &n);
    if (rc != 0) {
        reply_status(c, r->id, rc);
        return;
    }
    bool super = !auth_enabled() || auth_conn_super(&c->auth);
    size_t blen = 8;
    uint32_t shown = 0;
    for (size_t i = 0; i < n; i++) {
        if (!super && !auth_may_see_slot(&c->auth, list[i].name, list[i].owner))
            continue;
        size_t nl = strlen(list[i].name), ol = strlen(list[i].owner);
        blen += TSDB_FEED_SLOT_LIST_HDR + align8_sz(nl + ol) + list[i].nvols * TSDB_FEED_SLOT_VOL_REC;
        shown++;
    }
    uint8_t *b = calloc(1, blen);
    if (!b) {
        tsdb_feed_slot_list_free(list, n);
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
    put32(b, shown);
    size_t at = 8;
    for (size_t i = 0; i < n; i++) {
        if (!super && !auth_may_see_slot(&c->auth, list[i].name, list[i].owner))
            continue;
        const tsdb_feed_slot_info *si = &list[i];
        uint16_t nl = (uint16_t)strlen(si->name), ol = (uint16_t)strlen(si->owner);
        uint8_t *o = b + at;
        memcpy(o, &si->slot_id, 8);
        put32(o + 8, si->state);
        put32(o + 12, si->flags);
        put32(o + 16, si->inv_reason);
        put32(o + 20, (uint32_t)si->nvols);
        memcpy(o + 24, &si->max_age_s, 8);
        memcpy(o + 32, &si->max_bytes, 8);
        memcpy(o + 40, &nl, 2);
        memcpy(o + 42, &ol, 2);
        at += TSDB_FEED_SLOT_LIST_HDR;
        if (nl)
            memcpy(b + at, si->name, nl);
        if (ol)
            memcpy(b + at + nl, si->owner, ol);
        at += align8_sz((size_t)nl + ol);
        for (size_t k = 0; k < si->nvols; k++) {
            const tsdb_feed_slot_vol_info *vi = &si->vols[k];
            uint8_t *vo = b + at;
            put32(vo, vi->volume);
            put32(vo + 4, vi->state);
            put32(vo + 8, vi->inv_reason);
            put32(vo + 12, vi->check);
            memcpy(vo + 16, &vi->feed_id, 8);
            memcpy(vo + 24, &vi->event, 8);
            memcpy(vo + 32, &vi->lag_events, 8);
            memcpy(vo + 40, &vi->lag_ms, 8);
            memcpy(vo + 48, &vi->held_bytes, 8);
            at += TSDB_FEED_SLOT_VOL_REC;
        }
    }
    tsdb_feed_slot_list_free(list, n);
    reply(c, r->id, 0, b, at, NULL, 0, NULL, 0);
    free(b);
}

/* ------------------------------------------------------------ STATS_SERIES and STATS_TENANTS */

/* Statistics over the network (protocol 15, docs/design-stats.md 5.1). STATS_SERIES checks every id here, as
 * QUERY_MULTI does (a denied id is asked as TSDB_SID_NONE and answered DENIED, A16, A17) and runs the engine's bounded
 * walk once: it stops at its own work budget with `done` < n, and a CANCEL is looked at before and after it.
 * Every reply that is not a success is a bare status. */
static void handle_stats_series(conn *c, req *r)
{
    const uint8_t *p = r->payload;
    int rc = 0;
    uint32_t n = 0, flags = 0;
    if (r->len < 8) {
        rc = TSDB_ERR_INVALID;
    } else {
        memcpy(&n, p, 4);
        memcpy(&flags, p + 4, 4);
        if (n == 0 || n > TSDB_STATS_SERIES_MAX_IDS || (flags & ~(uint32_t)TSDB_STATS_RESIDENT) ||
            ((flags & TSDB_STATS_RESIDENT) && n > TSDB_STATS_SERIES_RESIDENT_MAX) || r->len != 8 + (size_t)n * 8)
            rc = TSDB_ERR_INVALID; /* EXACT_ROWS (2) is reserved: not built */
    }
    if (rc) {
        reply_status(c, r->id, rc);
        return;
    }
    const tsdb_sid *ids = (const tsdb_sid *)(const void *)(p + 8); /* 8-aligned in the malloc'd payload */
    if ((rc = route_ids(c, ids, n, true)) != 0) { /* before the rights, as in QUERY_MULTI: a replica's statistics of a
                                                  * replicated volume are a read off the leader, and a remote id is
                                                  * never judged through this server's names */
        reply_status(c, r->id, rc);
        return;
    }
    tsdb_sid *own = NULL;
    uint8_t *denied = NULL;
    bool bounds = auth_all(&c->auth, R_READ); /* the error bounds of the hot lists: whoever reads everything */
    if (!bounds) {
        own = malloc((size_t)n * sizeof *own);
        denied = malloc(((size_t)n + 7) / 8);
        if (!own || !denied) {
            rc = TSDB_ERR_NOMEM;
        } else {
            auth_ids_mask(&c->auth, ids, n, R_READ, own, denied);
            ids = own;
        }
    }
    tsdb_series_stat *out = rc ? NULL : malloc((size_t)n * sizeof *out);
    if (rc == 0 && !out)
        rc = TSDB_ERR_NOMEM;
    size_t done = 0;
    if (rc == 0 && (atomic_load_explicit(&c->cancel_running, memory_order_relaxed) || atomic_load(&c->closing)))
        rc = TSDB_ERR_STOPPED;
    if (rc == 0)
        rc = tsdb_series_stats(db, ids, n, (flags & TSDB_STATS_RESIDENT) ? TSDB_SSTAT_REQ_RESIDENT : 0, out, &done);
    if (rc == 0 && (atomic_load_explicit(&c->cancel_running, memory_order_relaxed) || atomic_load(&c->closing)))
        rc = TSDB_ERR_STOPPED;
    if (rc == 0) {
        uint64_t nd = 0;
        for (size_t i = 0; i < done; i++) {
            if (denied && (denied[i >> 3] >> (i & 7) & 1)) {
                memset(&out[i], 0, sizeof out[i]);
                out[i].status = TSDB_ERR_DENIED;
                nd++;
            } else if (!bounds) { /* a threshold-free number: the sampling error would tell the load of the server */
                out[i].reads_err = out[i].writes_err = 0;
                out[i].flags |= TSDB_STATS_NO_BOUND;
            }
        }
        if (nd)
            tn_count(auth_tenant(&c->auth), TN_DENIED_SERIES, nd);
        uint32_t h[2] = {(uint32_t)done, 0};
        reply(c, r->id, 0, h, sizeof h, out, done * sizeof *out, NULL, 0);
    } else {
        reply_status(c, r->id, rc);
    }
    free(out);
    free(own);
    free(denied);
}

typedef struct sbuf {
    uint8_t *p;
    size_t len, cap;
    bool oom;
} sbuf;

static void sb_put(sbuf *b, const void *d, size_t n)
{
    if (b->oom)
        return;
    if (b->len + n > b->cap) {
        size_t cap = b->cap ? b->cap : 4096;
        while (cap < b->len + n)
            cap *= 2;
        uint8_t *np = realloc(b->p, cap);
        if (!np) {
            b->oom = true;
            return;
        }
        b->p = np;
        b->cap = cap;
    }
    if (n)
        memcpy(b->p + b->len, d, n);
    b->len += n;
}

typedef struct hotset {
    tsdb_hot e[3][TSDB_TSTATS_MAX_K];
    uint16_t slot[3][TSDB_TSTATS_MAX_K]; /* the tenant of each entry's series, found once per request: 0xffff for none */
    size_t n[3];
    uint64_t thr[3];
} hotset;

/* The hot entries of one tenant: the global lists, filtered to its series that the user may read, at most k per kind;
 * the error bounds and the thresholds only for whoever reads everything (L5, decision 6). */
static void hot_put(sbuf *b, conn *c, const hotset *h, uint16_t slot, uint32_t k, bool full, uint16_t *nhot)
{
    for (int kind = 0; kind < 3; kind++) {
        uint32_t m = 0;
        for (size_t i = 0; i < h->n[kind] && m < k; i++) {
            const tsdb_hot *e = &h->e[kind][i];
            if (h->slot[kind][i] != slot || auth_id(&c->auth, e->id, R_READ) != 0)
                continue;
            uint8_t rec[TSDB_TSTATS_HOT_REC] = {(uint8_t)(kind + 1)};
            uint64_t err = full ? e->error : 0;
            memcpy(rec + 8, &e->id, 8);
            memcpy(rec + 16, &e->estimate, 8);
            memcpy(rec + 24, &err, 8);
            sb_put(b, rec, sizeof rec);
            m++;
        }
        if (full) { /* the threshold: an id that is not listed weighs at most this */
            uint8_t rec[TSDB_TSTATS_HOT_REC] = {(uint8_t)(kind + 1)};
            memcpy(rec + 16, &h->thr[kind], 8);
            sb_put(b, rec, sizeof rec);
            m++;
        }
        *nhot = (uint16_t)(*nhot + m);
    }
}

/* One row of the reply. ts NULL: the numbers are 0 (a status that is not 0). */
static void tenant_row(sbuf *b, conn *c, int32_t status, uint32_t volume, uint32_t flags, const char *pre, size_t plen,
                       const tsdb_tenant_stats *ts, uint32_t want, uint32_t k, const hotset *hs, bool full)
{
    size_t at = b->len;
    uint8_t head[TSDB_TSTATS_ROW_HEAD] = {0};
    memcpy(head, &status, 4);
    memcpy(head + 4, &volume, 4);
    memcpy(head + 8, &flags, 4);
    uint16_t pl = (uint16_t)plen, nhot = 0;
    memcpy(head + 12, &pl, 2);
    sb_put(b, head, sizeof head);
    sb_put(b, pre, plen);
    static const uint8_t zero[8] = {0};
    sb_put(b, zero, (8 - plen % 8) % 8);
    uint64_t data[TSDB_TSTATS_DATA_FIELDS] = {0};
    if (ts)
        memcpy(data, &ts->series, sizeof data); /* the engine's struct is these 18 in the wire's order */
    sb_put(b, data, sizeof data);
    if (volume == TSDB_TSTATS_VOLUME_SUM) {
        int slot = plen ? tn_slot_find(pre, plen) : 0;
        if (want & TSDB_TSTATS_CALLER) {
            uint64_t cb[TN_NC] = {0};
            if (slot >= 0 && status == 0)
                tn_read((uint16_t)slot, cb);
            sb_put(b, cb, (size_t)TN_WIRE_NC * sizeof cb[0]);
        }
        if ((want & TSDB_TSTATS_HOT) && status == 0 && slot >= 0)
            hot_put(b, c, hs, (uint16_t)slot, k, full, &nhot);
    }
    if (!b->oom)
        memcpy(b->p + at + 14, &nhot, 2);
}

/* The most one tenant's rows can add to a reply: a row per volume and one for the sum (head, the name padded to 8,
 * the 18 numbers), the caller's block and the hot entries (k per kind and a threshold) on the sum row. */
static size_t tenant_group_max(size_t plen, uint32_t want, uint32_t k)
{
    size_t row = TSDB_TSTATS_ROW_HEAD + ((plen + 7) & ~(size_t)7) + TSDB_TSTATS_DATA_FIELDS * 8;
    size_t rows = 1 + ((want & TSDB_TSTATS_VOLUMES) ? tsdb_volume_count(db) : 0);
    size_t extra = ((want & TSDB_TSTATS_CALLER) ? (size_t)TN_WIRE_NC * 8 : 0) +
                   ((want & TSDB_TSTATS_HOT) ? 3 * ((size_t)k + 1) * TSDB_TSTATS_HOT_REC : 0);
    return rows * row + extra;
}

static void handle_stats_tenants(conn *c, req *r)
{
    const uint8_t *p = r->payload;
    int rc = 0;
    uint16_t want16 = 0, k = 0;
    uint32_t n = 0, cursor = 0, zero = 0;
    if (r->len < 16) {
        rc = TSDB_ERR_INVALID;
    } else {
        memcpy(&want16, p, 2);
        memcpy(&k, p + 2, 2);
        memcpy(&n, p + 4, 4);
        memcpy(&cursor, p + 8, 4);
        memcpy(&zero, p + 12, 4);
        if (zero || (want16 & ~(unsigned)(TSDB_TSTATS_VOLUMES | TSDB_TSTATS_HOT | TSDB_TSTATS_CALLER)) ||
            k > TSDB_TSTATS_MAX_K || n > 65535u)
            rc = TSDB_ERR_INVALID;
    }
    const uint8_t **np = NULL;
    uint16_t *nl = NULL;
    if (rc == 0 && n) { /* the names: u16 len, bytes, exactly to the end */
        np = malloc((size_t)n * sizeof *np);
        nl = malloc((size_t)n * sizeof *nl);
        if (!np || !nl)
            rc = TSDB_ERR_NOMEM;
        size_t o = 16;
        for (uint32_t i = 0; rc == 0 && i < n; i++) {
            if (o + 2 > r->len) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            memcpy(&nl[i], p + o, 2);
            o += 2;
            if (o + nl[i] > r->len) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            np[i] = p + o;
            o += nl[i];
        }
        if (rc == 0 && o != r->len)
            rc = TSDB_ERR_INVALID;
    } else if (rc == 0 && r->len != 16) {
        rc = TSDB_ERR_INVALID;
    }
    bool full = auth_tenants_full(&c->auth);
    tsdb_tenant_stats none;
    if (rc == 0 && (rc = tsdb_tenant_stats_get(db, NULL, TSDB_TENANT_VOLUME_SUM, &none)) != 0)
        rc = TSDB_ERR_INVALID; /* --no-stats: nothing is counted */
    hotset *hs = NULL;
    if (rc == 0 && (want16 & TSDB_TSTATS_HOT)) {
        hs = calloc(1, sizeof *hs);
        if (!hs)
            rc = TSDB_ERR_NOMEM;
        for (int kind = 0; hs && kind < 3; kind++)
            tsdb_hot_series(db, kind + 1, hs->e[kind], TSDB_TSTATS_MAX_K, &hs->n[kind], &hs->thr[kind]);
        for (int kind = 0; hs && kind < 3; kind++)
            for (size_t i = 0; i < hs->n[kind]; i++) {
                const char *name = tsdb_series_name(db, hs->e[kind][i].id);
                hs->slot[kind][i] = name ? tn_slot_name(name, strlen(name)) : 0xffff;
            }
    }
    sbuf b = {0};
    uint8_t header[TSDB_TSTATS_HEADER] = {0};
    if (rc == 0)
        sb_put(&b, header, sizeof header);
    uint32_t count = 0, flags = 0, next = TSDB_TSTATS_DONE;
    uint32_t pos = cursor;
    for (; rc == 0 && !b.oom; pos++) {
        if (atomic_load_explicit(&c->cancel_running, memory_order_relaxed) || atomic_load(&c->closing)) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        char *own = NULL;
        const char *pre;
        size_t plen;
        if (n) {
            if (pos >= n)
                break;
            pre = (const char *)np[pos];
            plen = nl[pos];
        } else {
            int len;
            if (full && pos == 0) {
                pre = "";
                plen = 0;
            } else {
                size_t i = pos - (full ? 1 : 0);
                if ((len = tsdb_tenant_prefix(db, i, NULL, 0)) < 0)
                    break; /* past the end */
                own = malloc((size_t)len + 1);
                if (!own) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                tsdb_tenant_prefix(db, i, own, (size_t)len + 1);
                pre = own;
                plen = (size_t)len;
                if (!auth_tenant_visible(&c->auth, pre, plen)) {
                    free(own);
                    continue;
                }
            }
        }
        /* the cap, from the most this group can take (its rows of every volume, the hot lists of the sum row): go on
         * from here; the first group of a reply is always sent */
        if (count > 0 && b.len + tenant_group_max(plen, want16, k) > TSDB_TSTATS_MAX_REPLY) {
            free(own);
            next = pos;
            break;
        }
        int32_t st = 0;
        tsdb_tenant_stats ts;
        char *z = NULL;
        if (!auth_tenant_visible(&c->auth, pre, plen)) {
            st = TSDB_ERR_DENIED;
        } else if (plen && memchr(pre, 0, plen)) {
            st = TSDB_ERR_NOTFOUND; /* no tenant and no series name holds a NUL: never strndup it down to another prefix */
        } else if (plen) {
            z = own ? own : strndup(pre, plen);
            if (!z)
                rc = TSDB_ERR_NOMEM;
            else if ((st = tsdb_tenant_stats_get(db, z, TSDB_TENANT_VOLUME_SUM, &ts)) != 0)
                st = st == TSDB_ERR_NOTFOUND ? TSDB_ERR_NOTFOUND : TSDB_ERR_INVALID;
        } else {
            st = tsdb_tenant_stats_get(db, NULL, TSDB_TENANT_VOLUME_SUM, &ts);
        }
        if (rc == 0) {
            tenant_row(&b, c, st, TSDB_TSTATS_VOLUME_SUM, st ? 0 : ts.flags, pre, plen, st ? NULL : &ts, want16, k, hs,
                       full);
            flags |= st ? 0 : (ts.flags & TSDB_TENANT_PARTIAL ? TSDB_TSTATS_PARTIAL : 0);
            count++;
            if (st == 0 && (want16 & TSDB_TSTATS_VOLUMES)) {
                uint32_t nv = tsdb_volume_count(db);
                for (uint32_t v = 0; v < nv; v++) {
                    tsdb_tenant_stats tv;
                    int vs = tsdb_tenant_stats_get(db, plen ? z : NULL, v, &tv);
                    tenant_row(&b, c, vs ? TSDB_ERR_INVALID : 0, v, vs ? 0 : tv.flags, pre, plen, vs ? NULL : &tv,
                               want16, k, hs, full);
                    count++;
                }
            }
        }
        if (z != own)
            free(z);
        free(own);
    }
    if (rc == 0 && b.oom)
        rc = TSDB_ERR_NOMEM;
    if (rc == 0) {
        uint64_t counted = 0, listed = 0;
        if (full) {
            uint32_t nv = tsdb_volume_count(db);
            for (uint32_t v = 0; v < nv; v++) {
                tsdb_volume_stats vs;
                if (tsdb_get_volume_stats(db, v, &vs) == 0) {
                    counted += vs.stats_parts_counted;
                    listed += vs.stats_parts_listed;
                    if (vs.stats_ring_overflows)
                        flags |= TSDB_TSTATS_INGEST_APPROX;
                }
            }
            if (counted < listed)
                flags |= TSDB_TSTATS_PARTIAL;
        }
        memcpy(b.p, &count, 4);
        memcpy(b.p + 4, &flags, 4);
        memcpy(b.p + 8, &next, 4);
        memcpy(b.p + 12, &none.generation, 4);
        memcpy(b.p + 16, &none.list_hash, 8);
        memcpy(b.p + 24, &counted, 8);
        memcpy(b.p + 32, &listed, 8);
        reply(c, r->id, 0, b.p, b.len, NULL, 0, NULL, 0);
    } else {
        reply_status(c, r->id, rc);
    }
    free(b.p);
    free(hs);
    free(np);
    free(nl);
}

/* An error in the shape the op's replies have, so a client reads it as it reads that op's errors. */
static void reply_error(conn *c, uint32_t id, uint8_t op, int32_t status)
{
    switch (auth_ops[op].shape) {
    case S_RAW: {
        raw_out o = {c, id, NULL, NULL, 0, false};
        raw_flush(&o, true, status);
        return;
    }
    case S_VALUES: {
        values_out o = {.c = c, .id = id};
        values_flush(&o, true, status);
        return;
    }
    case S_MULTI: {
        static const uint32_t end_ix = TSDB_MULTI_END;
        uint32_t none = 0;
        frame_put(c, NULL, id, status, &end_ix, &none, 4, NULL, 0, NULL, 0);
        return;
    }
    case S_LATEST: latest_frame(c, id, status, 0, 0, true, NULL); return;
    default: reply_status(c, id, status); return;
    }
}

static void peer_name(int fd, char *out, size_t cap)
{
    struct sockaddr_storage sa;
    socklen_t sl = sizeof sa;
    char host[INET6_ADDRSTRLEN] = "?";
    int port = 0;
    if (fd >= 0 && getpeername(fd, (struct sockaddr *)&sa, &sl) == 0) {
        if (sa.ss_family == AF_INET) {
            inet_ntop(AF_INET, &((struct sockaddr_in *)&sa)->sin_addr, host, sizeof host);
            port = ntohs(((struct sockaddr_in *)&sa)->sin_port);
        } else if (sa.ss_family == AF_INET6) {
            inet_ntop(AF_INET6, &((struct sockaddr_in6 *)&sa)->sin6_addr, host, sizeof host);
            port = ntohs(((struct sockaddr_in6 *)&sa)->sin6_port);
        }
    }
    snprintf(out, cap, "%s:%d", host, port);
}

typedef struct list_out {
    conn *c;
    uint32_t id;
} list_out;

static int list_emit(void *ctx, bool last, uint32_t n, const uint8_t *e, size_t len)
{
    list_out *o = ctx;
    uint8_t h[5] = {last};
    put32(h + 1, n);
    return reply(o->c, o->id, 0, h, 5, e, len, NULL, 0) ? 0 : TSDB_ERR_STOPPED;
}

/* The volume a request names by one series id (a name, many ids or no series: TSDB_VOL_ANY), for UNAVAILABLE. */
static uint16_t req_volume(uint8_t op, const uint8_t *p, size_t len)
{
    if (op == TSDB_OP_SET_RETENTION_ALL && len == 16) {
        uint32_t v;
        memcpy(&v, p + 8, 4);
        if (v > 0 && v < TSDB_VOL_ANY)
            return (uint16_t)v;
        return TSDB_VOL_ANY;
    }
    /* P2: LOSSY_RULE_* and SUMMARY_RULE_* keep volume 0 as volume 0 (never map 0 to TSDB_VOL_ANY). */
    if ((op == TSDB_OP_LOSSY_RULE_ADD && len >= 16 + TSDB_LOSSY_WIRE_REC) ||
        (op == TSDB_OP_LOSSY_RULE_DROP && len == 16) ||
        (op == TSDB_OP_LOSSY_RULE_LIST && len == 8) ||
        (op == TSDB_OP_SUMMARY_RULE_ADD && len >= TSDB_SUMMARY_RULE_ADD_HDR) ||
        (op == TSDB_OP_SUMMARY_RULE_DROP && len == 12) ||
        (op == TSDB_OP_SUMMARY_RULE_LIST && len == 4)) {
        uint32_t v;
        memcpy(&v, p, 4);
        if (v < TSDB_VOL_ANY)
            return (uint16_t)v;
        return TSDB_VOL_ANY;
    }
    const auth_op *e = &auth_ops[op];
    size_t at = e->where == W_ID0 ? 0 : e->where == W_ID8 ? 8 : (size_t)-1;
    tsdb_sid id;
    if (at == (size_t)-1 || len < at + 8)
        return TSDB_VOL_ANY;
    memcpy(&id, p + at, 8);
    if (id == TSDB_MANY_SERIES || id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY)
        return TSDB_VOL_ANY;
    return (uint16_t)TSDB_SID_VOLUME(id);
}

/* The cluster volume a series op names by its path (the body of its UNAVAILABLE says which), else TSDB_VOL_ANY. */
static uint16_t path_volume(const char *path)
{
    uint32_t v;
    if (!path || !*path || !cvol_active() || tsdb_cvol_find(db, path, &v) != 0 || v >= TSDB_VOL_ANY)
        return TSDB_VOL_ANY;
    return (uint16_t)v;
}

/* Writes to a cluster volume held here as a replica or not open yet are refused (FENCED / RECOVERING) whether the
 * series is known here or not: a replica's dictionary lags the leader's, and an id it does not know yet must not
 * answer INVALID. The first such volume is named in the UNAVAILABLE body. */
static int cvol_refuse_ids_ex(const tsdb_sid *ids, size_t n, bool check_full, bool check_isr)
{
    if (!cvol_active())
        return 0;
    uint16_t seen[64];
    size_t ns = 0;
    uint32_t last = UINT32_MAX;
    for (size_t i = 0; i < n; i++) {
        tsdb_sid id = ids[i];
        if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY ||
            TSDB_SID_VOLUME(id) == last)
            continue; /* the library refuses it, or already checked */
        last = (uint32_t)TSDB_SID_VOLUME(id);
        bool dup = false;
        for (size_t j = 0; j < ns; j++)
            if (seen[j] == (uint16_t)last) {
                dup = true;
                break;
            }
        if (dup)
            continue;
        if (cvol_why_write(last) >= 0) {
            unav_vol = (uint16_t)last;
            return TSDB_ERR_UNAVAILABLE;
        }
        if (check_isr && repld_isr_short(last)) {
            unav_vol = (uint16_t)last;
            return TSDB_ERR_UNAVAILABLE;
        }
        if (check_full && repld_full(last) && !repld_full_after_admit()) {
            unav_full = true;
            repld_note_full_refusal(last);
            unav_vol = (uint16_t)last;
            return TSDB_ERR_UNAVAILABLE;
        }
        if (ns < sizeof seen / sizeof seen[0])
            seen[ns++] = (uint16_t)last;
    }
    return 0;
}

static int cvol_refuse_ids(const tsdb_sid *ids, size_t n) { return cvol_refuse_ids_ex(ids, n, true, false); }

/* U1 upgrade gate: summary policy/rule mutations require the cluster triple to be at or past this build's
 * TSDB_COMPAT_DISK / TSDB_COMPAT_PEER. Rate-limits stderr logging to 1/s to avoid spamming under client retries. */
static int u1_require_summary_upgrade(const char *what)
{
    if (!cvol_active())
        return 0;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp)
        return TSDB_ERR_UNAVAILABLE;
    bool upg_ok = cp->triple[0] >= TSDB_COMPAT_DISK && cp->triple[2] >= TSDB_COMPAT_PEER;
    cluster_copy_put(cp);
    if (!upg_ok) {
        static _Atomic time_t last_log = 0;
        time_t now = time(NULL);
        time_t prev = atomic_load_explicit(&last_log, memory_order_relaxed);
        if (now != prev && atomic_compare_exchange_strong_explicit(&last_log, &prev, now, memory_order_relaxed,
                                                                   memory_order_relaxed))
            fprintf(stderr, "tsdbd: %s refused: finish the upgrade first: tsdb cluster upgrade finish\n", what);
        return TSDB_ERR_INVALID;
    }
    return 0;
}

/* Planted mutant fullafteradmit: refuses a multi-series write AFTER the engine already appended and committed it. */
static int cvol_full_after_admit_ids(const tsdb_sid *ids, size_t n)
{
    if (!cvol_active() || !repld_full_after_admit())
        return 0;
    uint32_t last = UINT32_MAX;
    for (size_t i = 0; i < n; i++) {
        tsdb_sid id = ids[i];
        if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY ||
            TSDB_SID_VOLUME(id) == last)
            continue;
        last = (uint32_t)TSDB_SID_VOLUME(id);
        if (repld_full(last)) {
            unav_full = true;
            repld_note_full_refusal(last);
            unav_vol = (uint16_t)last;
            return TSDB_ERR_UNAVAILABLE;
        }
    }
    return 0;
}

/* Reads naming many ids (QUERY_MULTI, QUERY_LATEST): one id on a volume still opening, on a volume led here whose read
 * lease ran out (§7.1), or on a volume another server leads (D5: MOVED there; under TSDB_REPLICA_READS a replica holding
 * a lease answers), refuses the whole request, as handle() refuses a single-id op on such a volume. */
static int cvol_lease_refuse_ids(const tsdb_sid *ids, size_t n)
{
    if (!cvol_active())
        return 0;
    uint64_t gen = cluster_lease_gen();
    bool lease = cluster_lease_valid(), led = false;
    uint64_t tok = !lguard.on ? lguard_tok(TSDB_VOL_ANY, ids, n, &led) : 0; /* before cvol_why: lguard */
    uint16_t seen[64];
    size_t ns = 0;
    uint32_t last = UINT32_MAX;
    for (size_t i = 0; i < n; i++) {
        tsdb_sid id = ids[i];
        if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY ||
            TSDB_SID_VOLUME(id) == last)
            continue;
        last = (uint32_t)TSDB_SID_VOLUME(id); /* each distinct volume asked once (cvol_why locks) */
        bool dup = false;
        for (size_t j = 0; j < ns; j++)
            if (seen[j] == (uint16_t)last) {
                dup = true;
                break;
            }
        if (dup)
            continue;
        int cw = cvol_why(last);
        if (cw >= 0 && !(cw == TSDB_WHY_FENCED && lease && cvol_replica_reads())) {
            unav_vol = (uint16_t)TSDB_SID_VOLUME(id); /* as in handle() (test_cluster lease, phase b; staleread) */
            return TSDB_ERR_UNAVAILABLE;
        }
        /* MUST-FIX 3: multi-series reads (QUERY_MULTI, QUERY_LATEST) enforce M16/M24 read barrier per volume. */
        if (shvol_active() && shvol_read_barrier(last) != 0) {
            unav_vol = (uint16_t)last;
            return TSDB_ERR_UNAVAILABLE;
        }
        if (ns < sizeof seen / sizeof seen[0])
            seen[ns++] = (uint16_t)last;
    }
    /* Shared-mode read linearizability rests on shvol_read_barrier(), NOT the Raft metadata read lease:
     * never arm lguard in shared mode so QUERY_MULTI / QUERY_LATEST keep working during Raft quorum loss! */
    if (!shvol_active() && !lguard.on) { /* whatever `lease` was above, as in handle() */
        lguard = (__typeof__(lguard)){.on = true, .led = led, .gen = gen, .tok = tok, .vol = TSDB_VOL_ANY, .ids = ids,
                                      .n = n};
        read_stall();
    }
    return 0;
}

static bool g_reader_only; /* --follow or --read-only: every volume is a FOLLOWER in TOPOLOGY */

/* MOVED for cluster volume `vol` to its leader as the metadata copy's snapshot holds it (node id, epoch, the leader's
 * client address; tsdb_protocol.h), or UNAVAILABLE (NO_OWNER, about 1 s) when the copy knows no leader that is UP.
 * When the copy names this server as the leader (a volume led here without its lease or still opening, a deposed
 * leader whose copy is behind) it answers UNAVAILABLE with the local reason (unav_entry; NO_OWNER when there is none):
 * MOVED to itself would send the client round in a circle until its retry budget ran out.
 * Either says "not applied": call it before anything of the request is done. It is the one routing answer: the entry
 * node's decision (route_decide, route_ids), and frame_put's for a refusal that came after it (a leader deposed by a
 * failover between the decision and the engine call, a replica's READONLY). */
static const struct cluster_copy *route_copy(void);
static const struct cluster_copy_vol *route_copy_vol(uint32_t v);
/* route_moved's answer without the reply: the status, with rmv filled for frame_put (handle() clears it). A leader
 * the copy names whose member is not UP is UNAVAILABLE (PROMOTING, about 200 ms: a promotion is due) while a member of
 * the ISR is UP, else NO_OWNER (design-cluster.md 6.2: until a member returns or an operator forces a leader), as is a
 * volume the copy says this server leads while it is still a replica here (FENCED: the driver has not promoted it
 * yet). TSDBD_TEST_NO_MOVED (the planted fault nomoved) answers UNAVAILABLE instead of MOVED. */
static int32_t route_fill(conn *c, uint16_t vol)
{
    uint32_t node = 0;
    uint64_t epoch = 0;
    int32_t st = TSDB_ERR_UNAVAILABLE;
    rmv.on = true;
    rmv.u = (tsdb_unavail){.vol = vol, .reason = TSDB_WHY_NO_OWNER, .retry_after_ms = unav_jitter(1000)};
    int where = cluster_vol_owner(vol, &node, &epoch, rmv.addr, sizeof rmv.addr);
    if (where == 0) {
        const struct cluster_copy_vol *cv = route_copy_vol(vol);
        bool isr_up = false; /* design-cluster.md 6.2: no ISR member up is NO_OWNER until one returns or force-leader */
        for (uint32_t j = 0; cv && j < cv->nisr && !isr_up; j++) {
            const struct cluster_copy_member *m = cluster_copy_member(route_copy(), cv->isr[j]);
            isr_up = m && m->state == META_UP;
        }
        if (cv && cv->leader && isr_up) {
            rmv.u.reason = TSDB_WHY_PROMOTING;
            rmv.u.retry_after_ms = unav_jitter(200);
            if (cv->epoch < META_EPOCH_LIMIT)
                rmv.u.epoch = (uint32_t)cv->epoch;
        }
    } else if (where == 2) {
        tsdb_unavail here = unav_entry(vol);
        if (here.reason == TSDB_WHY_FENCED)
            here.reason = TSDB_WHY_PROMOTING, here.retry_after_ms = unav_jitter(200);
        if (here.reason != TSDB_WHY_NONE)
            rmv.u = here;
    } else if (where) {
        if (epoch >= META_EPOCH_LIMIT) /* a check, never an assert: the wire's epoch is 32 bits */
            fprintf(stderr, "tsdbd: volume %u has epoch %llu, at or above the limit: answered UNAVAILABLE\n",
                    (unsigned)vol, (unsigned long long)epoch);
        else if (atomic_load(&c->proto) >= 13 && !test_no_moved) { /* a 12 client knows no MOVED */
            rmv.m = (tsdb_moved){.vol = vol, .epoch = (uint32_t)epoch, .node_id = node, .addr = rmv.addr,
                                 .addr_len = (uint16_t)strlen(rmv.addr)};
            st = TSDB_ERR_MOVED;
        }
        if (epoch < META_EPOCH_LIMIT)
            rmv.u.epoch = (uint32_t)epoch;
    }
    return st;
}

static void route_moved(conn *c, req *r, uint16_t vol)
{
    reply_error(c, r->id, r->op, route_fill(c, vol));
    rmv.on = false;
}

/* ---- the entry node's decision (S2-1; design-cluster.md D5, C15; ha.md 9.1 "The entry node")
 * On a cluster node a request is served here only when every cluster volume it names is led here. Otherwise it is
 * answered before anything of it is done (not applied, include/tsdb.h): MOVED to the leader the metadata copy names,
 * writes and reads alike (D-S8: a replica never answers a read; S3's REPLICA_OK may), UNAVAILABLE (NO_OWNER, about
 * 1 s) when the copy names no leader, UNAVAILABLE (PROMOTING, about 200 ms) when the leader's member is not UP
 * (route_fill). A volume the copy does not know gets today's answer from the gates after it only when it is the root or
 * open here as a writer; else NO_OWNER (route_away). The decision comes before any right on a series id is checked
 * (auth_check_ids, auth_ids, auth_id resolve an id through the names of this server's volumes: a volume led elsewhere
 * would be DENIED here; the owner checks them, D-S8). A frame whose rows name volumes led on two nodes is INVALID with
 * a log line (D-S4: S3's clients split frames). Led here is this server's own view (the gates after it, the read lease
 * among them, judge it as before), so a copy that lags a promotion here does not move requests away.
 * The copy is held per worker thread and taken again only when cluster_copy_builds() moved: per request it reads
 * one shared line and takes the volume table's read lock (tsdb_cvol_role), which the engine's route takes anyway. */
enum { RTM_NONE, RTM_RIGHTSBEFOREROUTE, RTM_MOVEDOFFCOPY, RTM_REPLICAREAD, RTM_SPANACCEPTED, RTM_NOCOPYSERVED };
static int route_mutant; /* TSDB_ROUTE_MUTANT (tests: each must fail test_cluster route) */
/* TSDBD_FWD_MUTANT (tests: each must fail test_cluster forward or test_fwd): a forward forwarded again, no age check,
 * a broken link answered UNAVAILABLE, the owner runs a forward unchecked (no user), a lost forward sent again, the
 * owner skips the lease, no worker_waits around a forward's wait, AUTH while the owner's users are behind */
enum { FWM_NONE, FWM_TWICE, FWM_OLDFRAME, FWM_UNAVONBREAK, FWM_NOUSER, FWM_RETRY, FWM_NOLEASE, FWM_NOWAIT, FWM_AUTHLAG,
       FWM_CHUNKNOWAIT, FWM_INLINE, FWM_OWNERAGE, FWM_ARRIVAL, FWM_GONE, FWM_OWNERCLOSE, FWM_TAILCLOSE, FWM_EPOCH,
       FWM_CREATEREAD, FWM_OPKIND, FWM_OPKINDREAD };
static int fwdx_mutant;
/* For route_decide alone: the request writes, by auth_ops' R_WRITE or a SERIES or STATE whose `create` byte is set
 * (create_at, which raises its need to R_INSERT). Such a lookup that creates is judged a read by its need alone
 * (NEED_ANY), and a replica that serves reads (TSDB_REPLICA_READS, REPLICA_OK) then ran it on its own engine, which
 * refuses to create (READONLY, answered MOVED): through a member that does not lead the volume, tsdbc_series_at
 * answered MOVED instead of being forwarded to the leader (found by r4-move; test_cluster fwdseries, mutant
 * fwdcreateread). In strict mode (production) every read of a volume led elsewhere is forwarded already, so this
 * changes nothing there. handle_in's gates keep judging by the need: tsdbc_state always sends create = 1, and a STATE
 * of an existing name is a read answered below min_isr (D9; test_cluster minisr); the forward's link kind too (a
 * create rides FWDQ, as it always did in strict mode). */
static bool req_writes(uint8_t op, const uint8_t *p, size_t len)
{
    const auth_op *e = &auth_ops[op];
    if (e->create_at && len >= e->create_at && p[e->create_at - 1] && fwdx_mutant != FWM_CREATEREAD)
        return true;
    return !(e->need & NEED_ANY) && (e->need & R_MUTATE);
}
static int fwd_entry(req *r, uint32_t v);
static int fwd_sync_status(conn *c, req *r, uint32_t v, uint8_t op, const uint8_t *payload, size_t len);
static int fwd_sync_reply(conn *c, req *r, uint32_t v, uint8_t op, const uint8_t *payload, size_t len, uint8_t **out,
                          size_t *out_len);
static atomic_int fwd_inflight; /* forwards this entry node is running (STATUS fwd.inflight) */
static __thread const struct cluster_copy *rt_cp;
static __thread unsigned long rt_builds;

static const struct cluster_copy *route_copy(void)
{
    unsigned long b = cluster_copy_builds(); /* before the get: published before it was counted (cluster.c) */
    if (!rt_cp || b != rt_builds) {
        const struct cluster_copy *n = cluster_copy_get();
        cluster_copy_put(rt_cp);
        rt_cp = n;
        rt_builds = b;
    }
    return rt_cp;
}

static const struct cluster_copy_vol *route_copy_vol(uint32_t v) { return cluster_copy_vol(route_copy(), v); }

static void route_release(void) /* a worker that leaves */
{
    cluster_copy_put(rt_cp);
    rt_cp = NULL;
}

/* Volume v: 0 to serve here, else 1 with *owner the copy's leader (0: none; this server when the copy names it while
 * it does not lead the volume here yet). `read`: the request only reads (the replicaread mutant serves it here).
 * A volume the copy has no record of (no copy yet: a server just started; or a copy that lags the volume's creation)
 * is served only when it is open here as a writer (the gates after it judge it). Anything else would be answered by
 * an engine that does not hold the volume: an empty read (jepsen-cluster, kv on random members: a member without kvr,
 * restarted, answered reads with no rows before its copy was built). It is UNAVAILABLE NO_OWNER, retried, until the
 * copy knows the volume. Volume 0 (the root, which holds no series on a cluster node) keeps today's answer. */
static int route_away(uint32_t v, bool read, uint32_t *owner)
{
    const struct cluster_copy *cp = route_copy();
    const struct cluster_copy_vol *cv = cluster_copy_vol(cp, v);
    *owner = 0;
    if (!cv)
        return v != 0 && route_mutant != RTM_NOCOPYSERVED && tsdb_cvol_role(db, v) != CVOL_WRITER;
    *owner = cv->leader;
    if (route_mutant == RTM_MOVEDOFFCOPY)
        return 1;
    int role = tsdb_cvol_role(db, v);
    if (role == CVOL_WRITER || (role != CVOL_NONE && cvol_led(v)))
        return 0;
    /* TSDB_REPLICA_READS=1 (a test hook for design-cluster.md 7.2's REPLICA_OK): a replica holding a read lease answers
     * reads (handle_in's gate judges the lease again); without it a replica moves reads too (D5, D-S8) */
    if (read && role == CVOL_REPLICA &&
        (route_mutant == RTM_REPLICAREAD || (cvol_replica_reads() && cluster_lease_valid())))
        return 0;
    return 1;
}

/* A request that names many series (packed and many-series inserts, QUERY_MULTI, QUERY_LATEST, STATS_SERIES): 0 to
 * serve it here, else its answer (MOVED or UNAVAILABLE with rmv filled; INVALID when its volumes are led on two
 * nodes). Ids that name no volume are left to the gates after it. */
static int32_t route_ids(conn *c, const tsdb_sid *ids, size_t n, bool read)
{
    if (!cvol_active())
        return 0;
    struct {
        uint32_t v, key;
    } seen[64]; /* past 64 volumes in one frame a volume is decided again per row (route_away: two read locks) */
    size_t ns = 0, last = 0;
    const uint32_t HERE = UINT32_MAX; /* no member id: ids are below it */
    uint32_t key = 0, kvol = 0, away = UINT32_MAX, self = route_copy() ? rt_cp->self : 0;
    bool noowner = false;
    for (size_t i = 0; i < n; i++) {
        tsdb_sid id = ids[i];
        if (id < ((tsdb_sid)1 << 32) || (id >> 48) != 0 || TSDB_SID_VOLUME(id) >= TSDB_VOL_ANY)
            continue; /* the library refuses it (or a denied id, TSDB_SID_NONE) */
        uint32_t v = (uint32_t)TSDB_SID_VOLUME(id), k = 0;
        size_t j = last < ns && seen[last].v == v ? last : 0;
        while (j < ns && seen[j].v != v)
            j++;
        if (j < ns) {
            k = seen[j].key;
            last = j;
        } else {
            uint32_t owner;
            int a = route_away(v, read, &owner);
            k = !a || (owner && owner == self) ? HERE : owner;
            if (a && away == UINT32_MAX)
                away = v;
            if (ns < sizeof seen / sizeof seen[0])
                seen[ns++] = (__typeof__(seen[0])){v, k};
        }
        if (!k)
            noowner = true;
        if (!k || k == key)
            continue; /* no leader: no owner to span (route_fill answers NO_OWNER) */
        if (!key) {
            key = k, kvol = v;
            continue;
        }
        static _Atomic time_t last;
        time_t t = time(NULL);
        if (atomic_exchange_explicit(&last, t, memory_order_relaxed) != t)
            fprintf(stderr, "tsdbd: a frame names volume %u (%s) and volume %u (%s): led on two nodes, refused "
                    "(INVALID) until clients split such frames\n", (unsigned)kvol,
                    key == HERE ? "here" : "elsewhere", (unsigned)v, k == HERE ? "here" : "elsewhere");
        if (route_mutant == RTM_SPANACCEPTED)
            return 0;
        return TSDB_ERR_INVALID;
    }
    if (away == UINT32_MAX)
        return 0;
    /* every id on one other member that leads all of them (no volume without a leader, none here): the frame goes
     * there whole, as route_decide's single volume does */
    if (key && key != HERE && !noowner && rt_req && rt_req->c == c && (!fwd_owner || fwdx_mutant == FWM_TWICE) &&
        fwd_entry(rt_req, kvol)) {
        rt_forwarded = true;
        return TSDB_ERR_MOVED; /* the handler stops; nothing of its answer goes out */
    }
    return route_fill(c, (uint16_t)away);
}

/* handle_in's decision for a request naming one volume (unav_vol, by its series id) or a cluster volume by its name
 * (SERIES, SERIES_CREATE with a path): 0 to serve it here, 1 when answered. */
static int route_decide(req *r)
{
    if (!cvol_active())
        return 0;
    uint32_t v = unav_vol, owner;
    const uint8_t *p = r->payload;
    size_t len = r->len;
    if (v == TSDB_VOL_ANY && r->op == TSDB_OP_SERIES && len >= 5) {
        uint16_t n, pn;
        memcpy(&n, p + 1, 2);
        if (len >= 5u + n && (memcpy(&pn, p + 3 + n, 2), pn > 0) && len >= 5u + n + pn) {
            const struct cluster_copy_vol *cv = cluster_copy_vol_named(route_copy(), (const char *)p + 5 + n, pn);
            if (cv && cv->number < TSDB_VOL_ANY)
                v = cv->number;
        }
    } else if (v == TSDB_VOL_ANY && (r->op == TSDB_OP_SERIES_CREATE || r->op == TSDB_OP_SERIES_CREATE_LOSSY) &&
               len >= 6) {
        uint16_t n, pn;
        memcpy(&n, p + 2, 2);
        if (len >= 6u + n && (memcpy(&pn, p + 4 + n, 2), pn > 0) && len >= 6u + n + pn) {
            const struct cluster_copy_vol *cv = cluster_copy_vol_named(route_copy(), (const char *)p + 6 + n, pn);
            if (cv && cv->number < TSDB_VOL_ANY)
                v = cv->number;
        }
    }
    if (v == TSDB_VOL_ANY)
        return 0;
    if (!route_away(v, !req_writes(r->op, p, len), &owner))
        return 0;
    if ((!fwd_owner || fwdx_mutant == FWM_TWICE) && fwd_entry(r, v)) /* forwarded to its leader (S2-2) */
        return 1;
    route_moved(r->c, r, (uint16_t)v); /* on an owner: a frame makes one hop (D30); or not forwardable */
    return 1;
}

/* TOPOLOGY on a cluster node (S2-1), from the metadata copy's snapshot, no I/O: every gateway member as a node
 * (--role compute or --role both, excluding storage-only nodes and witnesses; its client address, alive while UP), and
 * per volume one entry per replica in record order: the leader OWNER, a replica in the ISR STANDBY, any other FOLLOWER
 * (D9; cluster_copy_role), `owner` that member and `addr` its client address. Health (D-S6): the owner's entry of a
 * volume led here has this server's own view (vol_health), of one led elsewhere what the copy says (AVAILABLE while the
 * leader is UP, else UNAVAILABLE NO_OWNER); a replica's entry is AVAILABLE while its member is UP, else UNAVAILABLE
 * UNREACHABLE. Paths: a superuser's, of the entries of this server. gen is the hash of the reply with the copy's applied
 * index folded in. No snapshot yet: UNAVAILABLE. An epoch at or above META_EPOCH_LIMIT does not fit the wire: logged
 * and answered UNAVAILABLE. */
static void topology_cluster(req *r)
{
    conn *c = r->c;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp) {
        reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
        return;
    }
    size_t nent = 0;
    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (v->epoch >= META_EPOCH_LIMIT) {
            fprintf(stderr, "tsdbd: TOPOLOGY: volume %u has epoch %llu, at or above the limit\n", (unsigned)v->number,
                    (unsigned long long)v->epoch);
            unav_vol = v->number < TSDB_VOL_ANY ? (uint16_t)v->number : TSDB_VOL_ANY;
            cluster_copy_put(cp);
            reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
            return;
        }
        nent += v->number < TSDB_VOL_ANY ? v->nrep : 0;
    }
    bool paths = auth_conn_super(&c->auth);
    uint32_t proto = atomic_load(&c->proto);
    size_t cap = 16 + (size_t)cp->nmembers * (8 + META_ADDR_MAX) +
                 nent * (34 + TSDB_TOPO_MARGIN_TRAILER + META_ADDR_MAX + (paths ? 4096 : 0));
    uint8_t *buf = malloc(cap);
    if (!buf) {
        cluster_copy_put(cp);
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
    uint32_t ngw = 0;
    for (uint32_t i = 0; i < cp->nmembers; i++)
        if (cluster_member_is_gateway(&cp->members[i]))
            ngw++;
    size_t at = tsdb_wire_put_topo_head(buf, cap, 0, ngw);
    for (uint32_t i = 0; i < cp->nmembers; i++) {
        const struct cluster_copy_member *m = &cp->members[i];
        if (!cluster_member_is_gateway(m))
            continue;
        tsdb_topo_node node = {m->id, m->state == META_UP, m->addr, (uint16_t)strlen(m->addr)};
        at += tsdb_wire_put_topo_node(buf + at, cap - at, &node);
    }
    at += tsdb_wire_put_u32(buf + at, cap - at, (uint32_t)nent);
    struct cold_hook ch;
    cold_hook_read(&ch);
    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (v->number >= TSDB_VOL_ANY)
            continue;
        struct margins mg;
        margins_of(cp, v, ch.destroyed, ch.nd, v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]),
                   margin_mutant, &mg);
        const struct cluster_copy_member *lm = v->leader ? cluster_copy_member(cp, v->leader) : NULL;
        bool here = cp->self && v->leader == cp->self;
        for (uint32_t k = 0; k < v->nrep; k++) {
            const struct cluster_copy_member *m = cluster_copy_member(cp, v->rep[k].node);
            tsdb_topo_vol tv = {.vol = (uint16_t)v->number, .role = (uint8_t)cluster_copy_role(v, v->rep[k].node),
                                .epoch = (uint32_t)v->epoch, .domain = 0xffff, .owner = v->rep[k].node,
                                .server = 0xffff, .addr = m ? m->addr : "", .addr_len = m ? (uint16_t)strlen(m->addr) : 0,
                                .path = "",
                                .young_margin = mg.young_na ? 0 : (int16_t)mg.young,
                                .settled_margin = mg.tier == MARGIN_TIER_NONE ? 0 : (int16_t)mg.settled,
                                .settled_tier = mg.tier,
                                .margin_flags = mg.young_na ? TSDB_TOPO_YOUNG_NA : 0};
            if (tv.role == TSDB_ROLE_OWNER && here) {
                uint32_t retry;
                vol_health(v->number, &tv.health, &tv.reason, &tv.since_ms, &(uint64_t){0}, &retry, &tv.domain);
                if (tv.health == TSDB_HEALTH_AVAILABLE && scrubd_vol_damaged(v->number)) {
                    tv.health = TSDB_HEALTH_DEGRADED;
                    tv.reason = TSDB_WHY_SUSPECT;
                }
            } else if (tv.role == TSDB_ROLE_OWNER) {
                bool up = lm && lm->state == META_UP;
                tv.health = up ? TSDB_HEALTH_AVAILABLE : TSDB_HEALTH_UNAVAILABLE;
                tv.reason = up ? TSDB_WHY_NONE : TSDB_WHY_NO_OWNER;
            } else {
                bool up = m && m->state == META_UP;
                tv.health = up ? TSDB_HEALTH_AVAILABLE : TSDB_HEALTH_UNAVAILABLE;
                tv.reason = up ? TSDB_WHY_NONE : TSDB_WHY_UNREACHABLE;
                if (up && cp->self && v->rep[k].node == cp->self && scrubd_vol_damaged(v->number)) {
                    tv.health = TSDB_HEALTH_DEGRADED;
                    tv.reason = TSDB_WHY_SUSPECT;
                }
            }
            const char *path = paths && cp->self && v->rep[k].node == cp->self && v->number < tsdb_volume_count(db)
                                   ? tsdb_volume_path(db, v->number)
                                   : NULL;
            if (path && strlen(path) <= 4096) {
                tv.path = path;
                tv.path_len = (uint16_t)strlen(path);
            }
            size_t n = tsdb_wire_put_topo_vol_v(buf + at, cap - at, &tv, proto);
            if (n == 0 || n > cap - at)
                break; /* cannot happen: cap holds every entry at its largest */
            at += n;
        }
    }
    uint64_t h = 1469598103934665603ull;
    for (size_t i = 8; i < at; i++)
        h = (h ^ buf[i]) * 1099511628211ull;
    for (int i = 0; i < 8; i++) /* the applied index: a new copy is a new gen even where the reply looks the same */
        h = (h ^ (uint8_t)(cp->applied >> (8 * i))) * 1099511628211ull;
    cluster_copy_put(cp);
    tsdb_wire_wr64(buf, h);
    reply(c, r->id, 0, buf, at, NULL, 0, NULL, 0);
    free(buf);
}

/* TOPOLOGY of a server without a cluster (protocol 13): itself as node 1, every volume it has, owned by it, with
 * the health of its storage domain. Its address is empty (the node you are connected to). The paths go to a
 * superuser only. gen is a hash of the rest of the reply, so it changes exactly when the reply does. */
static void handle_topology(req *r)
{
    conn *c = r->c;
    uint64_t since;
    if (tsdb_wire_get_topology_request(r->payload, r->len, &since) != 0) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    if (cvol_active()) {
        topology_cluster(r);
        return;
    }
    uint32_t nv = tsdb_volume_count(db);
    bool paths = auth_conn_super(&c->auth);
    uint32_t proto = atomic_load(&c->proto);
    size_t cap = 12 + 7 + 4 + (size_t)nv * (30 + TSDB_TOPO_MARGIN_TRAILER + 2 + (paths ? 4096 : 0));
    uint8_t *buf = malloc(cap);
    if (!buf) {
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
    size_t at = tsdb_wire_put_topo_head(buf, cap, 0, 1);
    tsdb_topo_node node = {1, 1, "", 0};
    at += tsdb_wire_put_topo_node(buf + at, cap - at, &node);
    at += tsdb_wire_put_u32(buf + at, cap - at, nv);
    for (uint32_t v = 0; v < nv && v < TSDB_VOL_ANY; v++) {
        tsdb_topo_vol tv = {.vol = (uint16_t)v, .role = g_reader_only ? TSDB_ROLE_FOLLOWER : TSDB_ROLE_OWNER,
                            .owner = 1, .server = 0xffff, .addr = "", .path = "",
                            .settled_tier = TSDB_TOPO_TIER_NONE, .margin_flags = TSDB_TOPO_YOUNG_NA};
        uint32_t retry;
        vol_health(v, &tv.health, &tv.reason, &tv.since_ms, &(uint64_t){0}, &retry, &tv.domain);
        const char *path = paths ? tsdb_volume_path(db, v) : NULL;
        if (path && strlen(path) <= 4096) {
            tv.path = path;
            tv.path_len = (uint16_t)strlen(path);
        }
        size_t n = tsdb_wire_put_topo_vol_v(buf + at, cap - at, &tv, proto);
        if (n == 0 || n > cap - at)
            break; /* cannot happen: cap holds every volume at its largest */
        at += n;
    }
    uint64_t h = 1469598103934665603ull;
    for (size_t i = 8; i < at; i++)
        h = (h ^ buf[i]) * 1099511628211ull;
    tsdb_wire_wr64(buf, h);
    reply(c, r->id, 0, buf, at, NULL, 0, NULL, 0);
    free(buf);
}

static const char *why_name(unsigned why)
{
    static const char *const names[] = {"none", "nfs_down", "not_mounted", "stuck", "full", "busy", "root_down",
                                        "locked", "recovering", "diverged", "maintenance", "suspect", "promoting",
                                        "fenced", "mismatch", "no_owner", "unreachable", "reloading", "lost",
                                        "too_many_parts"};
    _Static_assert(sizeof names / sizeof *names == TSDB_WHY_LAST + 1, "a name per TSDB_WHY_*");
    return why <= TSDB_WHY_LAST ? names[why] : "unknown";
}

/* STATUS (superuser): key=value lines, ha.md 15.4. */
struct fwd_peer_row {
    uint32_t peer;
    uint64_t frames, bytes;
    double p50_us, p99_us;
};
static size_t fwd_peer_rows(struct fwd_peer_row *out, size_t cap);

static void handle_status(req *r)
{
    conn *c = r->c;
    if (r->len != 0) {
        reply_status(c, r->id, TSDB_ERR_INVALID);
        return;
    }
    uint32_t nv = tsdb_volume_count(db);
    /* a cluster node: its own id and its peers from the metadata copy (0 and none before it has one) */
    const struct cluster_copy *cp = cvol_active() ? cluster_copy_get() : NULL;
    size_t init_cap = 512 + (size_t)nv * 128 + (size_t)(dom.ndoms > 0 ? dom.ndoms : 0) * 256 +
                      (cp ? (size_t)cp->nmembers * (128 + 2 * META_ADDR_MAX) + (size_t)cp->nvolumes * 160 + 64 * 256 +
                                1024 + PL_NKINDS * 220
                          : 0);
    st_buf sb = {.p = malloc(init_cap + 4), .len = 4, .cap = init_cap + 4, .oom = false};
    if (!sb.p) {
        cluster_copy_put(cp);
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
#define ST_PUT(...) st_putf(&sb, __VA_ARGS__)
    ST_PUT("node.id=%u\nnode.role=%s\nprotocol=%d\nvolumes=%u\n", cp ? (unsigned)cp->self : cvol_active() ? 0u : 1u,
           g_reader_only ? "follower" : "owner", TSDB_PROTOCOL_VERSION, (unsigned)nv);
    if (cp) {
        int node_full = cluster_fill_override_active() ? cluster_self_full() : (cluster_self_full() || disks_any_full());
        ST_PUT("cluster.applied=%llu\nnode.full=%d\n", (unsigned long long)cp->applied, node_full);
        for (uint32_t i = 0; i < cp->nmembers; i++) {
            const struct cluster_copy_member *m = &cp->members[i];
            if (m->id != cp->self)
                ST_PUT("peer.%u.addr=%s\npeer.%u.peer=%s\npeer.%u.alive=%d\n", (unsigned)m->id, m->addr,
                       (unsigned)m->id, m->peer, (unsigned)m->id, m->state == META_UP);
        }
        struct cluster_peer_clock cpr[256];
        size_t ncp = cluster_peer_clock_offsets(cpr, sizeof cpr / sizeof cpr[0]);
        for (size_t i = 0; i < ncp; i++) {
            if (cpr[i].peer != cp->self)
                ST_PUT("peer.%u.clock_offset_ms=%.3f\n", (unsigned)cpr[i].peer, (double)cpr[i].offset_ns / 1e6);
        }
        /* the margins of every cluster volume (server/margins.h; E15, E24): the young tier's on each, the settled
         * tier's and its state on an erasure-coded one */
        struct cold_hook h;
        cold_hook_read(&h);
        for (uint32_t i = 0; i < cp->nvolumes; i++) {
            const struct cluster_copy_vol *v = &cp->volumes[i];
            struct margins m;
            margins_of(cp, v, h.destroyed, h.nd, v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]),
                       margin_mutant, &m);
            if (!m.young_na) /* a shared volume's candidates hold no copies */
                ST_PUT("vol.%u.young_margin=%d\n", (unsigned)v->number, m.young);
            if (m.tier != MARGIN_TIER_NONE)
                ST_PUT("vol.%u.settled_margin=%d\nvol.%u.tier=%s\n", (unsigned)v->number, m.settled,
                       (unsigned)v->number, margin_tier_name(m.tier));
            if (v->redundancy == META_RED_EC && cluster_copy_stripe_mixed(cp, v))
                ST_PUT("vol.%u.mixed_class=1\nhealth.mixed_class.vol.%u=%s\n", (unsigned)v->number,
                       (unsigned)v->number, v->name);
            ST_PUT("vol.%u.full=%d\nvol.%u.full_refusals=%llu\n", (unsigned)v->number, repld_vol_full(v->number),
                   (unsigned)v->number, (unsigned long long)repld_full_refusals(v->number));
            struct eng *vdb = tsdb_cvol_ref(db, v->number);
            if (vdb) {
                ST_PUT("vol.%u.early_releases=%llu\nvol.%u.merges_held=%llu\n", (unsigned)v->number,
                       (unsigned long long)eng_early_releases(vdb), (unsigned)v->number,
                       (unsigned long long)eng_merges_held(vdb));
                if (v->redundancy == META_RED_EC) /* settled objects not yet compared with the parts they came from */
                    ST_PUT("vol.%u.digest_pending=%d\n", (unsigned)v->number, eckeep_any_pending(vdb));
                tsdb_cvol_unref(&vdb);
            }
        }
        cluster_copy_put(cp);
        /* R13 r13-fill: local per-disk fill status & health warnings, plus Raft leader per-class usage sums. */
        struct disk_fill_snap dsnap[DISKS_MAX];
        int nds = disks_usage_snapshot(dsnap, DISKS_MAX);
        for (int i = 0; i < nds; i++) {
            char shex[33];
            chunk_oid_hex(dsnap[i].store_id, shex);
            ST_PUT("disk.%s.class=%s\ndisk.%s.size_bytes=%llu\ndisk.%s.young_pct=%u\ndisk.%s.chunk_pct=%u\n"
                   "disk.%s.young_bytes=%llu\ndisk.%s.retained_bytes=%llu\ndisk.%s.retired_bytes=%llu\n"
                   "disk.%s.local_bytes=%llu\ndisk.%s.index_bytes=%llu\ndisk.%s.chunk_bytes=%llu\n",
                   shex, meta_disk_class_name(dsnap[i].disk_class), shex, (unsigned long long)dsnap[i].size_bytes,
                   shex, (unsigned)dsnap[i].young_fill_pct, shex, (unsigned)dsnap[i].chunk_fill_pct, shex,
                   (unsigned long long)dsnap[i].young_data_bytes, shex, (unsigned long long)dsnap[i].retained_bytes,
                   shex, (unsigned long long)dsnap[i].retired_bytes, shex, (unsigned long long)dsnap[i].local_bytes,
                   shex, (unsigned long long)dsnap[i].index_bytes, shex, (unsigned long long)dsnap[i].chunk_bytes);
            if (dsnap[i].fill_flags & HBS_DISK_F_FULL)
                ST_PUT("health.disk_full.%s=%u\n", shex, (unsigned)dsnap[i].young_fill_pct);
            else if (dsnap[i].fill_flags & HBS_DISK_F_MOVE)
                ST_PUT("health.disk_move_needed.%s=%u\n", shex, (unsigned)dsnap[i].young_fill_pct);
            else if (dsnap[i].fill_flags & HBS_DISK_F_WARN)
                ST_PUT("health.disk_filling.%s=%u\n", shex, (unsigned)dsnap[i].young_fill_pct);
            if (dsnap[i].fill_flags & HBS_DISK_F_CHUNK_FULL)
                ST_PUT("health.disk_chunk_full.%s=%u\n", shex, (unsigned)dsnap[i].chunk_fill_pct);
        }
        struct cluster_disk_class_totals dtot[META_DISK_CLASS_LAST + 1];
        if (cluster_disk_usage_totals(dtot)) {
            for (int c = META_DISK_NVME; c <= META_DISK_CLASS_LAST; c++) {
                if (dtot[c].disks == 0)
                    continue;
                const char *cn = meta_disk_class_name(c);
                ST_PUT("cluster.disks.%s.count=%u\ncluster.disks.%s.size_bytes=%llu\n"
                       "cluster.disks.%s.young_bytes=%llu\ncluster.disks.%s.retained_bytes=%llu\n"
                       "cluster.disks.%s.retired_bytes=%llu\ncluster.disks.%s.local_bytes=%llu\n"
                       "cluster.disks.%s.index_bytes=%llu\ncluster.disks.%s.chunk_bytes=%llu\n",
                       cn, (unsigned)dtot[c].disks, cn, (unsigned long long)dtot[c].size_bytes, cn,
                       (unsigned long long)dtot[c].young_data_bytes, cn, (unsigned long long)dtot[c].retained_bytes,
                       cn, (unsigned long long)dtot[c].retired_bytes, cn, (unsigned long long)dtot[c].local_bytes,
                       cn, (unsigned long long)dtot[c].index_bytes, cn, (unsigned long long)dtot[c].chunk_bytes);
            }
        }
        struct fwd_peer_row fr[64]; /* forwarding one hop (ha.md 15.4 STATUS): per peer forwarded to */
        size_t nf = fwd_peer_rows(fr, sizeof fr / sizeof fr[0]);
        for (size_t i = 0; i < nf; i++)
            ST_PUT("peer.%u.fwd.frames=%llu\npeer.%u.fwd.bytes=%llu\npeer.%u.fwd.hop_p50_us=%.0f\n"
                   "peer.%u.fwd.hop_p99_us=%.0f\n", (unsigned)fr[i].peer, (unsigned long long)fr[i].frames,
                   (unsigned)fr[i].peer, (unsigned long long)fr[i].bytes, (unsigned)fr[i].peer, fr[i].p50_us,
                   (unsigned)fr[i].peer, fr[i].p99_us);
        ST_PUT("fwd.late_dropped=%llu\nfwd.inflight=%d\n", (unsigned long long)fwdr_tab_dropped(fwd_tab),
               atomic_load(&fwd_inflight));
        struct rsnap_stats ss; /* snapshot transfers (server/rsnap.c) */
        rsnap_get_stats(&ss);
        ST_PUT("snap.asked=%llu\nsnap.sent=%llu\nsnap.received=%llu\nsnap.refused_space=%llu\nsnap.failed=%llu\n"
               "snap.busy=%llu\nsnap.bytes_sent=%llu\nsnap.bytes_received=%llu\nsnap.last_s=%.3f\n"
               "snap.installed=%llu\nsnap.refused_stale=%llu\nsnap.install_last_s=%.3f\n"
               "snap.kind5_bytes=%llu\nsnap.kind2_bytes=%llu\n",
               (unsigned long long)ss.asked, (unsigned long long)ss.sent, (unsigned long long)ss.received,
               (unsigned long long)ss.refused_space, (unsigned long long)ss.failed, (unsigned long long)ss.busy,
               (unsigned long long)ss.bytes_sent, (unsigned long long)ss.bytes_received, (double)ss.last_ms / 1000,
               (unsigned long long)ss.installed, (unsigned long long)ss.refused_stale, (double)ss.install_ms / 1000,
               (unsigned long long)ss.kind5_bytes, (unsigned long long)ss.kind2_bytes);
        /* the peer data links up, by kind, frame check (--peer-check) and transport (tcp vs rdma) */
        static const char *const lkind[PL_NKINDS] = {"meta", "log", "bulk", "fwd", "fwdq", "snap", "chunk", "chunkb",
                                                     "chunkr"};
        uint64_t lup[PL_NKINDS][4], ltr[PL_NKINDS][2];
        peerlink_up_by_check(lup);
        peerlink_up_by_transport(ltr);
        for (int k = 1; k < PL_NKINDS; k++)
            ST_PUT("links.%s.none=%llu\nlinks.%s.header=%llu\nlinks.%s.full=%llu\nlinks.%s.tcp=%llu\nlinks.%s.rdma=%llu\n",
                   lkind[k], (unsigned long long)lup[k][1], lkind[k], (unsigned long long)lup[k][2], lkind[k],
                   (unsigned long long)lup[k][3], lkind[k], (unsigned long long)ltr[k][0], lkind[k],
                   (unsigned long long)ltr[k][1]);
    }
    for (uint32_t v = 0; v < nv; v++) {
        uint8_t health, reason;
        int64_t since;
        uint64_t outage;
        uint32_t retry;
        uint16_t d;
        vol_health(v, &health, &reason, &since, &outage, &retry, &d);
        ST_PUT("vol.%u.health=%s\nvol.%u.reason=%s\n", (unsigned)v,
               health == TSDB_HEALTH_AVAILABLE ? "available" : health == TSDB_HEALTH_DEGRADED ? "degraded" : "unavailable",
               (unsigned)v, why_name(reason));
        if (!cp && dom.tier)
            ST_PUT("vol.%u.full=%d\nvol.%u.full_refusals=%llu\n", (unsigned)v, tierfill_vol_full(db, v, NULL) ? 1 : 0,
                   (unsigned)v, (unsigned long long)tierfill_vol_refusals(db, v));
    }
    for (int d = 0; dom.health && d < dom.ndoms; d++) {
        tsdb_domain_info di;
        if (tsdb_health_info(dom.health, d, &di) != 0)
            continue;
        static const char *const st[] = {"up", "degraded", "down", "recovering"};
        ST_PUT("domain.%d.state=%s\ndomain.%d.since_ms=%lld\ndomain.%d.outage_id=%llu\ndomain.%d.probe_ms=%d\n", d,
               di.state >= 0 && di.state <= 3 ? st[di.state] : "?", d, (long long)di.since_ms, d,
               (unsigned long long)di.outage_id, d, di.write_ms);
    }
    if (dom.tier && dom.nstores > 0) {
        ST_PUT("tier.stores=%d\ntier.settles_waiting=%llu\n", dom.nstores,
               (unsigned long long)ecsettle_tier_waiting_now(dom.tier));
        for (int s = 0; s < dom.nstores; s++) {
            int st = tier_store_state(dom.tier, s);
            char sp[PATH_MAX];
            bool has_p = tier_store_path(dom.tier, s, sp, sizeof sp);
            ST_PUT("tier.store.%d.state=%s\ntier.store.%d.path=%s\n", s, chunk_store_state_name(st), s,
                   has_p ? sp : "-");
            if (dom.store_dom[s] >= 0 && dom.store_dom[s] < dom.ndoms)
                ST_PUT("tier.store.%d.domain=%s\n", s, dom.prefix[dom.store_dom[s]]);
        }
    }
#undef ST_PUT
    if (sb.oom || sb.len - 4 > UINT32_MAX) {
        free(sb.p);
        reply_status(c, r->id, TSDB_ERR_NOMEM);
        return;
    }
    tsdb_wire_wr32((uint8_t *)sb.p, (uint32_t)(sb.len - 4));
    reply(c, r->id, 0, sb.p, sb.len, NULL, 0, NULL, 0);
    free(sb.p);
}

static void handle_op(req *r);
static __thread struct {
    bool on;
    tsdb_query_stats st;
} fwd_st; /* the statistics a forwarded query's reply carried (worker_main keeps them for LAST_STATS) */
/* Tests (TSDBD_TEST_AUTH_DELAY_MS): a worker that answered TSDB_ERR_AUTH waits that long before it reports done, the
 * window in which the client's next frame arrives (a preempted worker on a busy CI machine); test_auth. */
static int test_auth_delay_ms;
/* Tests (TSDBD_TEST_ROUTE_MOVED=1): a write to a cluster volume not led here gets route_moved's answer (test_cluster
 * topology: the C client follows it), not UNAVAILABLE. =2: an insert to any cluster volume, one led here too
 * (test_cluster movedself: never MOVED to this server itself). */
static int test_route_moved;
/* TSDBD_TEST_QUERY_STATUS=N: a raw or values query the engine answered whole ends with status N instead, after its rows
 * (the shape of a query that fails after earlier frames; test_server error_after_rows) */
static int test_query_status;
static void handle_in(req *r);
static void handle(req *r)
{
    lguard.on = lguard.checked = lguard.failed = false;
    lguard.ids = NULL;
    rmv.on = false; /* per request, as lguard: no answer carries another request's route body */
    unav_full = false;
    unav_partcap = false;
    eccache_clear_thread_err();
    tierfill_clear_last_refused();
    partcap_clear_last_refused();
    rt_req = r;
    rt_forwarded = false;
    handle_in(r);
    unav_full = false;
    unav_partcap = false;
    eccache_clear_thread_err();
    tierfill_clear_last_refused();
    partcap_clear_last_refused();
    rt_req = NULL;
    rt_forwarded = false;
    rmv.on = false; /* a handler's route_ids answer went out with its reply; lguard's below is its own */
    if (lguard.on && lguard.failed) { /* the lease lapsed before the snapshot: nothing went out, refused now */
        lguard.on = false;
        reply_error(r->c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
    }
    lguard.on = false;
}

static void handle_in(req *r)
{
    conn *c = r->c;
    const uint8_t *p = r->payload;
    size_t len = r->len;
    int rc = 0;
    auth_conn *a = &c->auth;
    uint8_t was = a->state;
    atomic_store_explicit(&c->nonup_since, 0, memory_order_relaxed); /* a new request: its time inside a domain
                                                                         * that is not UP starts again (out_wait) */
    if ((rc = auth_fresh(a)) != 0 || (rc = auth_check_login(a, r->op, p, len)) != 0 ||
        (route_mutant == RTM_RIGHTSBEFOREROUTE && (rc = auth_check_ids(a, r->op, p, len)) != 0)) {
        if (rc == TSDB_ERR_AUTH) { /* not logged in, or the user was dropped: the connection closes */
            if (was == AS_NONE || was == AS_STARTED)
                metrics_login(METRICS_LOGIN_REFUSED);
            atomic_store(&c->auth_end, true);
        }
        reply_error(c, r->id, r->op, rc);
        if (rc == TSDB_ERR_AUTH && test_auth_delay_ms > 0) { /* tests: this worker, preempted before its done note */
            struct timespec d = {test_auth_delay_ms / 1000, (long)(test_auth_delay_ms % 1000) * 1000000};
            nanosleep(&d, NULL);
        }
        return;
    }
    unav_vol = req_volume(r->op, p, len);
    unav_write = !(auth_ops[r->op].need & NEED_ANY) && (auth_ops[r->op].need & R_MUTATE);
    unav_full = false;
    unav_partcap = false;
    if (test_route_moved && unav_vol != TSDB_VOL_ANY && unav_write && cvol_active() &&
        (cvol_why(unav_vol) >= 0 || (test_route_moved == 2 && (r->op == TSDB_OP_INSERT || r->op == TSDB_OP_INSERT_VALUES)))) {
        route_moved(c, r, unav_vol); /* tests: MOVED to the leader the copy names (TSDBD_TEST_ROUTE_MOVED) */
        return;
    }
    if (route_decide(r))
        return;
    if ((rc = auth_check_ids(a, r->op, p, len)) != 0) { /* only where the volume is served (route_decide) */
        reply_error(c, r->id, r->op, rc);
        return;
    }
    if (unav_vol != TSDB_VOL_ANY && unav_write && cvol_active() && cvol_why_write(unav_vol) >= 0) {
        reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE); /* a write to a cluster volume this server does not lead */
        return;
    }
    /* M18: on a reserved-epoch self-claim awaiting VOLUME_SELF commit, refuse series/state creation, deletes,
     * retention, and lossy/summary metadata mutations (allow read-only SERIES/STATE lookups where create == 0). */
    if (unav_vol != TSDB_VOL_ANY && shvol_active() && shvol_self_claimed(unav_vol) &&
        ((r->op == TSDB_OP_SERIES && len >= 1 && p[0] != 0) || r->op == TSDB_OP_SERIES_CREATE ||
         r->op == TSDB_OP_SERIES_CREATE_LOSSY || (r->op == TSDB_OP_STATE && len >= 9 && p[8] != 0) ||
         r->op == TSDB_OP_DELETE_RANGE || r->op == TSDB_OP_REPLACE_RANGE || r->op == TSDB_OP_SET_RETENTION ||
         r->op == TSDB_OP_SET_RETENTION_ALL || r->op == TSDB_OP_SET_RETENTION_MULTI ||
         r->op == TSDB_OP_SERIES_LOSSY_SET || r->op == TSDB_OP_LOSSY_RULE_ADD || r->op == TSDB_OP_LOSSY_RULE_DROP ||
         r->op == TSDB_OP_SERIES_SUMMARY_SET || r->op == TSDB_OP_SUMMARY_RULE_ADD ||
         r->op == TSDB_OP_SUMMARY_RULE_DROP)) {
        reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
        return;
    }
    if (unav_vol != TSDB_VOL_ANY && unav_write && cvol_active() && repld_isr_short(unav_vol)) {
        reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE); /* min_isr: refused before anything is written (D9) */
        return;
    }
    if (unav_vol != TSDB_VOL_ANY && is_full_refused_op(r->op) && cvol_active() && repld_full(unav_vol) &&
        !repld_full_after_admit()) {
        unav_full = true;
        repld_note_full_refusal(unav_vol);
        reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE); /* E30: refused before WAL append or lw_enter */
        return;
    }
    if (unav_vol != TSDB_VOL_ANY && unav_write && cvol_active()) {
        struct margins wm;
        if (vol_margins(unav_vol, &wm) && wm.tier == MARGIN_TIER_LOST && cvol_vol_has_lost_ec(unav_vol)) {
            unav_cold = true;
            reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE); /* E15/§5.8: WHY_LOST until `volume salvage` */
            unav_cold = false;
            return;
        }
    }
    if (unav_vol != TSDB_VOL_ANY && cvol_active() && !(fwd_owner && fwdx_mutant == FWM_NOLEASE)) {
        uint64_t gen = cluster_lease_gen();
        bool lease = cluster_lease_valid(), led = false, rd = !(auth_ops[r->op].need & R_MUTATE);
        /* the leadership before cvol_why judges it: a deposal in between changes it, and the read is refused */
        uint64_t tok = rd ? lguard_tok(unav_vol, NULL, 0, &led) : 0;
        int cw = rd ? cvol_why(unav_vol) : cvol_why_write(unav_vol);
        if (cw >= 0 && !(cw == TSDB_WHY_FENCED && lease && cvol_replica_reads())) {
            /* a volume still opening (RECOVERING): its engine may be open already, as a replica at REPL's floor, before
             * the manager marks it open, and a restarted leader's floor lies below what it acknowledged (jepsen
             * kill-classes: a stale read in that window; test_cluster openread). Any op on a volume led here whose
             * read lease ran out (§7.1): refused, the client retries. Reads of a
             * volume another server leads go there (D5, MOVED in the reply): a replica answers from what it applied,
             * and a leader deposed by a failover (reopened as a replica, back in the ISR with a lease again) does not
             * have the writes the new leader acknowledged since (test_cluster pause, staleread). Without a lease a
             * replica is refused even under TSDB_REPLICA_READS: it may be a leader deposed while it was cut off, whose
             * rows stop where the new leader's began (test_cluster lease, phase b) */
            reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
            return;
        }
        /* A write that passed is committed by its replicas. A read is guarded whatever `lease` was above: cvol_why may
         * have found one that began since, and with the generation read before it the read is refused (it was not). */
        if (rd && shvol_active()) {
            if (shvol_read_barrier(unav_vol) != 0) {
                reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
                return;
            }
        } else if (rd) {
            lguard = (__typeof__(lguard)){.on = true, .led = led, .gen = gen, .tok = tok, .vol = unav_vol};
            read_stall();
        }
    }
    if (test_cold && unav_vol != TSDB_VOL_ANY && cvol_active() && !(auth_ops[r->op].need & R_MUTATE)) {
        struct cold_hook h; /* tests: a settled read of an EC volume (TSDBD_TEST_COLD; r8n's read path replaces it) */
        struct margins m;
        cold_hook_read(&h);
        if (h.reads && vol_margins(unav_vol, &m) && m.tier != MARGIN_TIER_NONE) {
            if (m.tier == MARGIN_TIER_LOST || m.tier == MARGIN_TIER_UNAVAILABLE) {
                unav_cold = true;
                reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
                unav_cold = false;
                return;
            }
            if (h.corrupt) {
                unav_cold = true;
                reply_error(c, r->id, r->op, TSDB_ERR_CORRUPT);
                unav_cold = false;
                return;
            }
            if (h.corrupt_young) { /* a young part's damage: answered, but not the settled tier's */
                reply_error(c, r->id, r->op, TSDB_ERR_CORRUPT);
                return;
            }
        }
    }
    void *admit_tok = NULL;
    bool admitted = false;
    bool timed = false;
    if (g_hooks && g_hooks->on_req_admit && r->op != TSDB_OP_HELLO && r->op != TSDB_OP_AUTH_START &&
        r->op != TSDB_OP_AUTH_CONTINUE) {
        uint32_t nrows = 0;
        if ((r->op == TSDB_OP_INSERT || r->op == TSDB_OP_INSERT_VALUES || r->op == TSDB_OP_REPLACE_RANGE) &&
            len >= 4)
            memcpy(&nrows, p, 4);
        bool is_write = (!(auth_ops[r->op].need & NEED_ANY) && (auth_ops[r->op].need & R_MUTATE)) ||
                        (r->op == TSDB_OP_SERIES && len >= 1 && p[0] != 0) ||
                        (r->op == TSDB_OP_STATE && len >= 9 && p[8] != 0) || r->op == TSDB_OP_COMMIT ||
                        r->op == TSDB_OP_FLUSH || r->op == TSDB_OP_OPTIMIZE ||
                        r->op == TSDB_OP_FEED_ADVANCE || r->op == TSDB_OP_FEED_SLOT_CREATE ||
                        r->op == TSDB_OP_FEED_SLOT_DROP || auth_ops[r->op].who == P_ADMIN;
        bool is_query = query_op(r->op) || r->op == TSDB_OP_QUERY_LATEST;
        tsdbd_admit_info ai = {
            .tenant_slot = auth_tenant(a),
            .user = auth_username(a),
            .op = r->op,
            .is_write = is_write,
            .is_query = is_query,
            .forwarded = c->fwdo != NULL,
            .payload_len = (uint32_t)len,
            .row_count = nrows,
        };
        uint32_t timeout_ms = 0;
        int arc = g_hooks->on_req_admit(g_hooks->ctx, &ai, &admit_tok, &timeout_ms);
        if (arc != 0) {
            switch (arc) {
            case TSDB_ERR_DENIED:
            case TSDB_ERR_READONLY:
            case TSDB_ERR_UNAVAILABLE:
            case TSDB_ERR_INVALID:
            case TSDB_ERR_AUTH:
            case TSDB_ERR_STOPPED:
            case TSDB_ERR_TOO_MANY_BUCKETS:
                break;
            default:
                arc = TSDB_ERR_DENIED;
                break;
            }
            reply_error(c, r->id, r->op, arc);
            return;
        }
        admitted = true;
        if (is_query && timeout_ms > 0) {
            atomic_store_explicit(&c->query_deadline_ms, mono_ms() + (int64_t)timeout_ms, memory_order_relaxed);
            timed = true;
        }
    }
    int dv = dom_volume_of(r->op, p, len); /* a volume of a storage domain: at most DOM_CAP requests inside */
    if (dv >= 0) {
        if ((rc = dom_enter(dv)) != 0) {
            reply_error(c, r->id, r->op, rc);
            goto admit_done;
        }
        atomic_store(&c->dom_v, dv);
        handle_op(r);
        atomic_store(&c->dom_v, 0);
        dom_exit(dv);
        goto admit_done;
    }
    /* An insert of many series admits itself by the volumes its rows name (a packed one inside insert_packed, once
     * its rows are unpacked); everything else that names no volume counts as a waiting worker while a domain is not
     * UP (a stuck call in a hung volume must not take every worker). */
    if (dom.ndoms > 0 && (r->op == TSDB_OP_INSERT || r->op == TSDB_OP_INSERT_VALUES) && len >= TSDB_VALUES_HEADER) {
        uint32_t n;
        tsdb_sid s;
        memcpy(&n, p, 4);
        memcpy(&s, p + 8, 8);
        if (s == TSDB_MANY_SERIES) {
            if (r->op == TSDB_OP_INSERT_VALUES && (p[5] & TSDB_PACKED)) {
                handle_op(r);
                goto admit_done;
            }
            size_t data_off = TSDB_VALUES_HEADER +
                              ((r->op == TSDB_OP_INSERT_VALUES && (p[5] & TSDB_IDEMP)) ? TSDB_IDEMP_HEADER : 0);
            size_t end = r->op == TSDB_OP_INSERT
                             ? 16 + (size_t)n * 12
                             : data_off + (size_t)n * 8 + (size_t)n * tsdb_wire_width(p[4]) +
                                   ((p[5] & TSDB_VALID) ? ((size_t)n + 7) / 8 : 0);
            const tsdb_sid *ids = p[4] <= TSDB_COUNTER || r->op == TSDB_OP_INSERT ? frame_ids(p, len, end, n) : NULL;
            if (ids) {
                dom_enter_list dlist = {.vols = NULL, .n = 0};
                /* rights before admission: a user without them is DENIED whatever the volume's state, or the
                 * answer would tell which volumes exist and are degraded (review m3) */
                uint8_t dom_need = (uint8_t)(R_INSERT |
                    ((r->op == TSDB_OP_INSERT_VALUES && (p[5] & TSDB_EXACT)) ? R_RETENTION : 0));
                if ((rc = route_ids(c, ids, n, false)) != 0 || (rc = auth_ids(&c->auth, ids, n, dom_need)) != 0) {
                    reply_error(c, r->id, r->op, rc);
                    goto admit_done;
                }
                if ((rc = dom_enter_ids(ids, n, &dlist)) != 0) {
                    reply_error(c, r->id, r->op, rc);
                    goto admit_done;
                }
                handle_op(r);
                dom_exit_all(&dlist);
                goto admit_done;
            }
        }
    }
    /* a feed stream holds no engine between two events and counts as waiting by itself */
    if (dom.ndoms > 0 && r->op != TSDB_OP_FEED_SUBSCRIBE) {
        dom_any_enter();
        atomic_store(&c->dom_v, -1);
        handle_op(r);
        atomic_store(&c->dom_v, 0);
        dom_any_exit();
        goto admit_done;
    }
    handle_op(r);
admit_done:
    if (timed)
        atomic_store_explicit(&c->query_deadline_ms, 0, memory_order_relaxed);
    if (admitted && g_hooks && g_hooks->on_req_exit)
        g_hooks->on_req_exit(g_hooks->ctx, admit_tok, req_acc.status);
}

static void handle_op(req *r)
{
    conn *c = r->c;
    const uint8_t *p = r->payload;
    size_t len = r->len;
    int rc = 0;
    auth_conn *a = &c->auth;
    switch (r->op) {
    case TSDB_OP_HELLO: {
        /* the version both sides speak: a client never sends what it does not know, so an older one hears
         * its own version back. One below TSDB_PROTOCOL_MIN puts u32 ids where u64 ones are read: refused, and
         * parse() stopped reading the connection, which closes once this reply is sent. */
        if (hello_refused(p, len) || (len != 0 && len != 4 && len != 4 + TSDB_SESSION_LEN)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t v = TSDB_PROTOCOL_VERSION, theirs;
        if (len >= 4) {
            memcpy(&theirs, p, 4);
            if (theirs < v)
                v = theirs;
        }
        if (len == 4 + TSDB_SESSION_LEN) {
            uint8_t nonzero = 0;
            for (size_t i = 0; i < TSDB_SESSION_LEN; i++)
                nonzero |= p[4 + i];
            if (!nonzero) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            memcpy(c->session, p + 4, TSDB_SESSION_LEN);
            c->has_session = true;
        }
        atomic_store(&c->proto, v);
        uint8_t h[96]; /* the version, then whether login is required and how (version 12) */
        memcpy(h, &v, 4);
        size_t hl = 4 + auth_hello_ex(h + 4, a->tls_plus);
        if (client_rdma_npools > 0 && !a->tls_plus) {
            uint16_t hf;
            memcpy(&hf, h + 4, 2);
            hf |= TSDB_HELLO_RDMA;
            memcpy(h + 4, &hf, 2);
        }
        reply(c, r->id, 0, h, hl, NULL, 0, NULL, 0);
        return;
    }
    case TSDB_OP_AUTH_START:
    case TSDB_OP_AUTH_CONTINUE: {
        uint8_t out[640];
        size_t ol = 0;
        char peer[INET6_ADDRSTRLEN + 8];
        peer_name(c->fd, peer, sizeof peer);
        rc = r->op == TSDB_OP_AUTH_START ? auth_scram_start(a, p, len, out, sizeof out, &ol, peer)
                                         : auth_scram_continue(a, p, len, out, sizeof out, &ol, peer);
        if (rc == 0) {
            if (a->state == AS_IN) {
                if (g_hooks && g_hooks->on_conn_auth && !c->hook_conn_on) {
                    uint16_t hslot = auth_tenant(a);
                    int crc = g_hooks->on_conn_auth(g_hooks->ctx, hslot, auth_username(a));
                    if (crc != 0) {
                        auth_conn_free(a);
                        a->state = AS_FAILED;
                        metrics_login(METRICS_LOGIN_FAILED);
                        atomic_store(&c->auth_end, true);
                        rc = (crc == TSDB_ERR_UNAVAILABLE || crc == TSDB_ERR_DENIED || crc == TSDB_ERR_AUTH)
                                 ? crc
                                 : TSDB_ERR_UNAVAILABLE;
                        break;
                    }
                    c->hook_conn_on = true;
                    c->hook_conn_slot = hslot;
                }
                auth_notify_login(a);
                metrics_login(METRICS_LOGIN_OK);
                atomic_store(&c->authed, true); /* before the reply: parse() takes every op from now on */
            }
            reply(c, r->id, 0, out, ol, NULL, 0, NULL, 0);
            return;
        }
        if (a->state == AS_FAILED) { /* a failed login closes the connection (A5) */
            metrics_login(METRICS_LOGIN_FAILED);
            atomic_store(&c->auth_end, true);
        }
        break;
    }
    case TSDB_OP_WHOAMI:
    case TSDB_OP_USER_CREATE:
    case TSDB_OP_USER_DROP:
    case TSDB_OP_USER_ALTER:
    case TSDB_OP_USER_PASSWORD:
    case TSDB_OP_GRANT:
    case TSDB_OP_REVOKE: {
        uint8_t *out;
        size_t ol;
        if ((rc = auth_admin(a, r->op, p, len, &out, &ol)) == 0) {
            reply(c, r->id, 0, out, ol, NULL, 0, NULL, 0);
            free(out);
            return;
        }
        break;
    }
    case TSDB_OP_USER_LIST: {
        list_out o = {c, r->id};
        if (len != 0) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        rc = auth_user_list(a, list_emit, &o);
        if (rc == 0 || rc == TSDB_ERR_STOPPED) /* answered, or the client went away */
            return;
        break;
    }
    case TSDB_OP_SERIES: {
        if (len < 3) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint16_t n, pn = 0;
        memcpy(&n, p + 1, 2);
        if (len >= 3u + n + 2)
            memcpy(&pn, p + 3 + n, 2);
        if (n == 0 || (len != 3u + n && len != 3u + n + 2 + pn) || memchr(p + 3, 0, n) ||
            (len > 3u + n && memchr(p + 5 + n, 0, pn))) {
            rc = TSDB_ERR_INVALID; /* strndup would cut a name at a NUL and use another series */
            break;
        }
        char *name = strndup((const char *)p + 3, n);
        char *path = len > 3u + n ? strndup((const char *)p + 5 + n, pn) : NULL;
        tsdb_sid id = 0;
        if (!name || (len > 3u + n && !path))
            rc = TSDB_ERR_NOMEM;
        else if (!p[0])
            rc = tsdb_series_lookup(db, name, &id);
        else if (shvol_active() && path_volume(path) != TSDB_VOL_ANY && shvol_self_claimed(path_volume(path)))
            rc = TSDB_ERR_UNAVAILABLE;
        else
            rc = tsdb_series_at(db, name, path && *path ? path : NULL, &id);
        if (rc == TSDB_ERR_NOTFOUND && path && *path && cvol_active() && !cvol_synced())
            rc = TSDB_ERR_UNAVAILABLE; /* a volume the metadata copy has not shown this server yet (RECOVERING) */
        if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_READONLY) { /* READONLY: a replica's, sent as UNAVAILABLE */
            unav_vol = path_volume(path);
            unav_write |= rc == TSDB_ERR_READONLY; /* a creation: MOVED where another server leads the volume */
        }
        free(name);
        free(path);
        if (rc == 0) {
            reply(c, r->id, 0, &id, 8, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_NAME: {
        tsdb_sid id;
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&id, p, 8);
        const char *name = tsdb_series_name(db, id);
        if (!name) {
            rc = TSDB_ERR_NOTFOUND;
            break;
        }
        uint16_t n = (uint16_t)strlen(name);
        reply(c, r->id, 0, &n, 2, name, n, NULL, 0);
        return;
    }
    case TSDB_OP_INSERT: {
        uint32_t n, zero;
        tsdb_sid s;
        if (len < 16 || (memcpy(&zero, p + 4, 4), zero)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&n, p, 4);
        memcpy(&s, p + 8, 8);
        bool many = s == TSDB_MANY_SERIES;
        size_t end = 16 + (size_t)n * 12;
        const tsdb_sid *ids = many ? frame_ids(p, len, end, n) : NULL;
        if (many ? !ids : len != end) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (many && ((rc = route_ids(c, ids, n, false)) != 0 || (rc = auth_ids(&c->auth, ids, n, R_INSERT)) != 0))
            break; /* all or nothing (A16) */
        if (many && (rc = cvol_refuse_ids(ids, n)) != 0)
            break;
#ifdef TSDB_TEST_HOOKS
        /* Planted bug for the soak's row check (TSDBD_TEST_DROP_INSERTS=N): after N insert frames of 16 rows or more
         * the server acknowledges and writes nothing. Only the soak's rows check (jepsen_cluster --soak, stream and
         * bulk series) can see it; `make soak-selftest` requires it to. */
        if (n >= 16 && test_drop_insert_hit())
            break;
#endif
        const int64_t *ts = (const int64_t *)(const void *)(p + 16); /* the payload is malloc'd: 16-aligned */
        const float *v = (const float *)(const void *)(p + 16 + (size_t)n * 8);
        rc = many ? tsdb_insert(db, ids, ts, v, n) : tsdb_insert_series(db, s, ts, v, n);
        if (rc == 0 && many)
            rc = cvol_full_after_admit_ids(ids, n);
        break;
    }
    case TSDB_OP_QUERY_RAW: {
        raw_out o = {c, r->id, NULL, NULL, 0, false};
        qreq qr;
        if (parse_values(p, len, false, &qr) != 0 || (qreq_v18(r->op, &qr) && atomic_load(&c->proto) < 18)) {
            raw_flush(&o, true, TSDB_ERR_INVALID); /* raw replies always carry `last` and `n` */
            return;
        }
        uint8_t *qv = NULL;
        if (!worker_query_bufs(&o.ts, &qv)) {
            o.ts = NULL;
            o.v = NULL;
            raw_flush(&o, true, TSDB_ERR_NOMEM);
            return;
        }
        o.v = (float *)(void *)qv;
        rc = tsdb_query_raw_ex(db, qr.series, qr.start, qr.end, &qr.q, raw_cb, &o);
        if (rc == 0 && atomic_load_explicit(&c->cancel_running, memory_order_relaxed))
            rc = TSDB_ERR_STOPPED;
        if (rc == 0 && test_query_status)
            rc = test_query_status;
        if (!o.gone)
            raw_flush(&o, true, rc); /* the rest of the rows, or the error */
        return;
    }
    case TSDB_OP_SERIES_CREATE: {
        uint16_t n, pn;
        if (len < 6 || (memcpy(&n, p + 2, 2), len < 6u + n)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&pn, p + 4 + n, 2);
        if (n == 0 || len != 6u + n + pn || memchr(p + 4, 0, n) || memchr(p + 6 + n, 0, pn)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        char *name = strndup((const char *)p + 4, n);
        char *path = pn ? strndup((const char *)p + 6 + n, pn) : NULL;
        tsdb_sid id = 0;
        rc = !name || (pn && !path) ? TSDB_ERR_NOMEM
             : (shvol_active() && path_volume(path) != TSDB_VOL_ANY && shvol_self_claimed(path_volume(path)))
                 ? TSDB_ERR_UNAVAILABLE
                 : tsdb_series_create_ex(db, name, (tsdb_type)p[0], path, (uint32_t)p[1], &id);
        if (rc == TSDB_ERR_NOTFOUND && path && *path && cvol_active() && !cvol_synced())
            rc = TSDB_ERR_UNAVAILABLE; /* a volume the metadata copy has not shown this server yet (RECOVERING) */
        if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_READONLY) { /* READONLY: a replica's, sent as UNAVAILABLE */
            unav_vol = path_volume(path);
            unav_write |= rc == TSDB_ERR_READONLY; /* a creation: MOVED where another server leads the volume */
        }
        free(name);
        free(path);
        if (rc == 0) {
            reply(c, r->id, 0, &id, 8, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_TYPE: {
        tsdb_sid id;
        tsdb_type t;
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&id, p, 8);
        if ((rc = tsdb_series_type(db, id, &t)) == 0) {
            uint8_t t8 = (uint8_t)t;
            reply(c, r->id, 0, &t8, 1, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_FLAGS: {
        tsdb_sid id;
        uint32_t flags = 0;
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&id, p, 8);
        if ((rc = tsdb_series_flags(db, id, &flags)) == 0) {
            reply(c, r->id, 0, &flags, 4, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_LIST: {
        uint32_t limit;
        uint16_t plen, lflags;
        uint64_t cursor;
        if (len < 16) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&limit, p, 4);
        memcpy(&plen, p + 4, 2);
        memcpy(&lflags, p + 6, 2);
        memcpy(&cursor, p + 8, 8);
        if (lflags != 0 || len != 16u + plen) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (limit == 0)
            limit = 1000;
        if (limit > TSDB_SERIES_LIST_MAX)
            limit = TSDB_SERIES_LIST_MAX;
        const char *prefix = (const char *)(p + 16);
        if (cursor != 0 && (cursor >> 32) == 0) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t start_vol = cursor ? TSDB_SID_VOLUME(cursor) : 0;
        uint32_t start_loc = cursor ? TSDB_SID_LOCAL(cursor) : 0;
        uint32_t nvols = tsdb_volume_count(db);
        size_t cap = 4096, out_len = 12; /* u64 next_cursor + u32 count */
        uint8_t *out = malloc(cap);
        if (!out) {
            rc = TSDB_ERR_NOMEM;
            break;
        }
        uint32_t count = 0;
        uint32_t scanned = 0;
        enum { SERIES_LIST_MAX_SCAN = 16384 };
        uint64_t next_cursor = 0;
        bool done = false;
        for (uint32_t v = start_vol; v < nvols && !done && rc == 0; v++) {
            uint32_t nser = tsdb_volume_series_count(db, v);
            uint32_t l0 = (v == start_vol) ? start_loc : 0;
            for (uint32_t l = l0; l < nser && !done; l++) {
                tsdb_sid sid = TSDB_SID(v, l);
                if (scanned >= SERIES_LIST_MAX_SCAN) {
                    next_cursor = sid;
                    done = true;
                    break;
                }
                scanned++;
                const char *sname = tsdb_series_name(db, sid);
                if (!sname)
                    continue;
                size_t slen = strlen(sname);
                if (plen && (slen < plen || memcmp(sname, prefix, plen) != 0))
                    continue;
                if (auth_id(&c->auth, sid, R_READ) != 0)
                    continue;
                tsdb_type sty;
                uint32_t sfl = 0;
                if (tsdb_series_type(db, sid, &sty) != 0 || tsdb_series_flags(db, sid, &sfl) != 0)
                    continue;
                size_t need = 12 + slen; /* u64 id + u8 type + u8 flags + u16 name_len + name */
                if (count >= limit || (count > 0 && out_len + need > TSDB_MAX_FRAME - 16)) {
                    next_cursor = sid;
                    done = true;
                    break;
                }
                if (out_len + need > cap) {
                    size_t nc = cap * 2;
                    while (nc < out_len + need)
                        nc *= 2;
                    uint8_t *nb = realloc(out, nc);
                    if (!nb) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    out = nb;
                    cap = nc;
                }
                uint16_t slen16 = (uint16_t)slen;
                memcpy(out + out_len, &sid, 8);
                out[out_len + 8] = (uint8_t)sty;
                out[out_len + 9] = (uint8_t)sfl;
                memcpy(out + out_len + 10, &slen16, 2);
                memcpy(out + out_len + 12, sname, slen);
                out_len += need;
                count++;
            }
        }
        if (rc == 0) {
            memcpy(out, &next_cursor, 8);
            memcpy(out + 8, &count, 4);
            reply(c, r->id, 0, out, out_len, NULL, 0, NULL, 0);
            free(out);
            return;
        }
        free(out);
        break;
    }
    case TSDB_OP_INSERT_VALUES: {
        uint32_t n;
        uint16_t zero;
        tsdb_sid s;
        /* reserved bytes and flags must be zero, so they can mean something later */
        bool exact = (p[5] & TSDB_EXACT) != 0;
        if (len < TSDB_VALUES_HEADER || p[4] > TSDB_COUNTER ||
            (p[5] & ~(TSDB_VALID | TSDB_PACKED | TSDB_IDEMP | TSDB_EXACT)) ||
            (exact && atomic_load(&c->proto) < 17) || (memcpy(&zero, p + 6, 2), zero)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t wflags = exact ? TSDB_WRITE_EXACT : 0;
        uint8_t auth_need = (uint8_t)(R_INSERT | (exact ? R_RETENTION : 0));
        bool has_idemp = (p[5] & TSDB_IDEMP) != 0;
        tsdb_write_idemp idemp;
        size_t data_off = TSDB_VALUES_HEADER;
        if (has_idemp) {
            if ((rc = parse_idemp(c, p + TSDB_VALUES_HEADER, len - TSDB_VALUES_HEADER, &idemp)) != 0)
                break;
            data_off += TSDB_IDEMP_HEADER;
        }
        memcpy(&n, p, 4);
        memcpy(&s, p + 8, 8);
        bool many = s == TSDB_MANY_SERIES;
        if (p[5] & TSDB_PACKED) {
            if (has_idemp)
                tsdb_set_write_idemp(&idemp);
            rc = insert_packed(c, p, len, n, s, data_off, wflags);
            if (has_idemp)
                tsdb_set_write_idemp(NULL);
            break;
        }
        size_t vb = (size_t)n * tsdb_wire_width(p[4]), valid = (p[5] & TSDB_VALID) ? ((size_t)n + 7) / 8 : 0;
        size_t end = data_off + (size_t)n * 8 + vb + valid;
        const tsdb_sid *ids = many ? frame_ids(p, len, end, n) : NULL;
        if (many ? !ids : len != end) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (many && ((rc = route_ids(c, ids, n, false)) != 0 || (rc = auth_ids(&c->auth, ids, n, auth_need)) != 0))
            break; /* all or nothing (A16, P8) */
        if (many && (rc = cvol_refuse_ids(ids, n)) != 0)
            break;
#ifdef TSDB_TEST_HOOKS
        if (n >= 16 && test_drop_insert_hit()) /* the planted bug of TSDB_OP_INSERT's case, for typed frames */
            break;
#endif
        const int64_t *ts = (const int64_t *)(const void *)(p + data_off); /* the payload is 8-aligned */
        const uint8_t *vals = p + data_off + (size_t)n * 8;
        tsdb_values col = {(tsdb_type)p[4], vals, valid ? vals + vb : NULL};
        if (has_idemp)
            tsdb_set_write_idemp(&idemp);
        rc = many ? tsdb_insert_values_ex(db, ids, ts, &col, n, wflags)
                  : tsdb_insert_series_values_ex(db, s, ts, &col, n, wflags);
        if (has_idemp)
            tsdb_set_write_idemp(NULL);
        if (rc == 0 && many)
            rc = cvol_full_after_admit_ids(ids, n);
        break;
    }
    case TSDB_OP_QUERY_VALUES:
    case TSDB_OP_QUERY_LTTB: /* the same chunks: LTTB's points are rows of the series */
    case TSDB_OP_QUERY_RESAMPLE: {
        bool lttb = r->op == TSDB_OP_QUERY_LTTB, resample = r->op == TSDB_OP_QUERY_RESAMPLE;
        values_out o = {.c = c, .id = r->id};
        qreq qr;
        if ((resample ? parse_resample(p, len, &qr) : parse_values(p, len, lttb, &qr)) != 0 ||
            (qreq_v18(r->op, &qr) && atomic_load(&c->proto) < 18)) {
            values_flush(&o, true, TSDB_ERR_INVALID);
            return;
        }
        tsdb_sid s = qr.series;
        tsdb_type t = TSDB_FLOAT32;
        tsdb_series_type(db, s, &t); /* an unknown series: no rows */
        o.type = (uint8_t)values_type(r->op, &qr, t);
        if (!worker_query_bufs(&o.ts, &o.v)) {
            o.ts = NULL;
            o.v = NULL;
            values_flush(&o, true, TSDB_ERR_NOMEM);
            return;
        }
        if (resample)
            rc = tsdb_query_resample(db, s, qr.start, qr.end, qr.interval, &qr.rs, values_cb, &o);
        else if (!lttb)
            rc = tsdb_query_values(db, s, qr.start, qr.end, &qr.q, values_cb, &o);
        else
            rc = tsdb_query_lttb_ex(db, s, qr.start, qr.end, (size_t)qr.threshold, &qr.q, values_cb, &o);
        if (rc == 0 && atomic_load_explicit(&c->cancel_running, memory_order_relaxed))
            rc = TSDB_ERR_STOPPED;
        if (rc == 0 && test_query_status)
            rc = test_query_status;
        if (!o.gone)
            values_flush(&o, true, rc); /* the rest of the rows, or the error */
        return;
    }
    case TSDB_OP_STATE: {
        tsdb_sid s;
        uint32_t code;
        uint16_t n;
        if (len < 11 || (memcpy(&n, p + 9, 2), len != 11u + n) || n == 0 || memchr(p + 11, 0, n)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&s, p, 8);
        char *name = strndup((const char *)p + 11, n);
        rc = !name ? TSDB_ERR_NOMEM : p[8] ? tsdb_state(db, s, name, &code) : tsdb_state_lookup(db, s, name, &code);
        free(name);
        if (rc == 0) {
            reply(c, r->id, 0, &code, 4, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_STATE_NAME: {
        tsdb_sid s;
        uint32_t code;
        if (len != 12) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&s, p, 8);
        memcpy(&code, p + 8, 4);
        const char *name = tsdb_state_name(db, s, code);
        if (!name) {
            rc = TSDB_ERR_NOTFOUND;
            break;
        }
        uint16_t n = (uint16_t)strlen(name);
        reply(c, r->id, 0, &n, 2, name, n, NULL, 0);
        return;
    }
    case TSDB_OP_QUERY_BUCKETS: {
        qreq qr;
        tsdb_bucket *b = NULL;
        size_t nb = 0;
        if ((rc = parse_buckets(p, len, &qr)) == 0) {
            if (((qr.fields & TSDB_QFIELDS_APPROX) && atomic_load(&c->proto) < 17) ||
                (qreq_v18(r->op, &qr) && atomic_load(&c->proto) < 18)) {
                rc = TSDB_ERR_INVALID;
            } else {
                tsdb_group g = {(tsdb_unit)qr.unit, qr.count, qr.zone};
                if (qr.fields & TSDB_SPREAD) { /* the spread costs a second pass: only when asked for */
                    tsdb_spread_bucket *sb = NULL;
                    rc = qr.unit == 0 ? tsdb_query_spread(db, qr.series, qr.start, qr.end, qr.interval, &qr.q, &sb, &nb)
                                      : tsdb_query_spread_group(db, qr.series, qr.start, qr.end, &g, &qr.q, &sb, &nb);
                    b = (tsdb_bucket *)sb;
                } else if (qr.fields & TSDB_QFIELDS_FIRST_LAST) {
                    tsdb_first_last_bucket *fb = NULL;
                    rc = qr.unit == 0
                             ? tsdb_query_first_last(db, qr.series, qr.start, qr.end, qr.interval, &qr.q, &fb, &nb)
                             : tsdb_query_first_last_group(db, qr.series, qr.start, qr.end, &g, &qr.q, &fb, &nb);
                    b = (tsdb_bucket *)fb;
                } else if (qr.unit == 0) {
                    rc = tsdb_query_agg_ex(db, qr.series, qr.start, qr.end, qr.interval, &qr.q, &b, &nb);
                } else {
                    rc = tsdb_query_group_ex(db, qr.series, qr.start, qr.end, &g, &qr.q, &b, &nb);
                }
            }
        }
        if (rc == 0)
            reply_buckets(c, r->id, b, nb, qr.fields);
        qreq_free(&qr);
        free(b);
        if (rc == 0)
            return;
        break;
    }
    case TSDB_OP_LAST_STATS: {
        tsdb_query_stats st;
        if (c->fwdo) {
            st = c->last_stats;
        } else {
            pthread_mutex_lock(&c->lock);
            st = c->last_stats;
            pthread_mutex_unlock(&c->lock);
        }
        uint64_t v[10] = {st.rows,  st.rows_decoded, st.rows_from_stats, st.memtable_rows,       st.bytes,
                          st.bytes_read, st.parts,  st.granules,        st.granules_from_stats, st.result_rows};
        if (atomic_load(&c->proto) >= 17) {
            uint8_t tail[40];
            memset(tail, 0, sizeof tail);
            memcpy(tail, &st.max_abs_error, 8);
            memcpy(tail + 8, &st.max_rel_error, 8);
            memcpy(tail + 16, &st.lossy_flags, 4);
            memcpy(tail + 24, &st.rows_from_summary, 8);
            memcpy(tail + 32, &st.granules_from_summary, 8);
            reply(c, r->id, 0, &st.elapsed_s, 8, v, sizeof v, tail, sizeof tail);
        } else {
            reply(c, r->id, 0, &st.elapsed_s, 8, v, sizeof v, NULL, 0);
        }
        return;
    }
    case TSDB_OP_QUERY_BOUNDS: {
        qreq qr;
        tsdb_bucket *b = NULL;
        size_t nb = 0;
        if ((rc = parse_bounds(p, len, &qr)) == 0) {
            if (((qr.fields & TSDB_QFIELDS_APPROX) && atomic_load(&c->proto) < 17) ||
                (qreq_v18(r->op, &qr) && atomic_load(&c->proto) < 18)) {
                rc = TSDB_ERR_INVALID;
            } else if (qr.fields & TSDB_SPREAD) {
                tsdb_spread_bucket *sb = NULL;
                rc = tsdb_query_spread_bounds(db, qr.series, qr.start, qr.end, qr.bounds, qr.nbounds, &qr.q, &sb,
                                              &nb);
                b = (tsdb_bucket *)sb;
            } else if (qr.fields & TSDB_QFIELDS_FIRST_LAST) {
                tsdb_first_last_bucket *fb = NULL;
                rc = tsdb_query_first_last_bounds(db, qr.series, qr.start, qr.end, qr.bounds, qr.nbounds, &qr.q, &fb,
                                                  &nb);
                b = (tsdb_bucket *)fb;
            } else {
                rc = tsdb_query_bounds(db, qr.series, qr.start, qr.end, qr.bounds, qr.nbounds, &qr.q, &b, &nb);
            }
        }
        if (rc == 0)
            reply_buckets(c, r->id, b, nb, qr.fields);
        qreq_free(&qr);
        free(b);
        if (rc == 0)
            return;
        break;
    }
    case TSDB_OP_QUERY_TWA:
        if (len >= TSDB_TWA_HEADER && (p[27] & TSDB_TWA_F_APPROX) && atomic_load(&c->proto) < 17) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if ((rc = handle_twa(c, r->id, p, len)) == 0)
            return;
        break;
    case TSDB_OP_QUERY_MULTI: handle_multi(c, r); return;
    case TSDB_OP_QUERY_LATEST: handle_latest(c, r); return;
    case TSDB_OP_FEED_SUBSCRIBE: handle_feed(c, r); return;
    case TSDB_OP_FEED_INFO: handle_feed_info(c, r); return;
    case TSDB_OP_FEED_ADVANCE: handle_feed_advance(c, r); return;
    case TSDB_OP_FEED_SLOT_CREATE: handle_feed_slot_create(c, r); return;
    case TSDB_OP_FEED_SLOT_DROP: handle_feed_slot_drop(c, r); return;
    case TSDB_OP_FEED_SLOT_LIST: handle_feed_slot_list(c, r); return;
    case TSDB_OP_STATS_SERIES: handle_stats_series(c, r); return;
    case TSDB_OP_STATS_TENANTS: handle_stats_tenants(c, r); return;
    case TSDB_OP_DELETE_RANGE: {
        tsdb_sid s;
        int64_t start, end;
        if (len != 24 && len != 24 + TSDB_IDEMP_HEADER) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        bool has_idemp = len == 24 + TSDB_IDEMP_HEADER;
        tsdb_write_idemp idemp;
        if (has_idemp && (rc = parse_idemp(c, p + 24, TSDB_IDEMP_HEADER, &idemp)) != 0)
            break;
        memcpy(&s, p, 8);
        memcpy(&start, p + 8, 8);
        memcpy(&end, p + 16, 8);
        if (has_idemp)
            tsdb_set_write_idemp(&idemp);
        rc = tsdb_delete_range(db, s, start, end);
        if (has_idemp)
            tsdb_set_write_idemp(NULL);
        break;
    }
    case TSDB_OP_REPLACE_RANGE: {
        uint32_t n;
        uint16_t zero;
        tsdb_sid s;
        int64_t start, end;
        bool exact = (p[5] & TSDB_EXACT) != 0;
        if (len < TSDB_REPLACE_HEADER || p[4] > TSDB_COUNTER ||
            (p[5] & ~(TSDB_VALID | TSDB_IDEMP | TSDB_EXACT)) || (exact && atomic_load(&c->proto) < 17) ||
            (memcpy(&zero, p + 6, 2), zero)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t wflags = exact ? TSDB_WRITE_EXACT : 0;
        bool has_idemp = (p[5] & TSDB_IDEMP) != 0;
        tsdb_write_idemp idemp;
        size_t data_off = TSDB_REPLACE_HEADER;
        if (has_idemp) {
            if ((rc = parse_idemp(c, p + TSDB_REPLACE_HEADER, len - TSDB_REPLACE_HEADER, &idemp)) != 0)
                break;
            data_off += TSDB_IDEMP_HEADER;
        }
        memcpy(&n, p, 4);
        memcpy(&s, p + 8, 8);
        memcpy(&start, p + 16, 8);
        memcpy(&end, p + 24, 8);
        size_t vb = (size_t)n * tsdb_wire_width(p[4]), valid = (p[5] & TSDB_VALID) ? ((size_t)n + 7) / 8 : 0;
        if (len != data_off + (size_t)n * 8 + vb + valid) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const int64_t *ts = (const int64_t *)(const void *)(p + data_off); /* the payload is 8-aligned */
        const uint8_t *vals = p + data_off + (size_t)n * 8;
        tsdb_values col = {(tsdb_type)p[4], vals, valid ? vals + vb : NULL};
        if (has_idemp)
            tsdb_set_write_idemp(&idemp);
        rc = tsdb_replace_range_ex(db, s, start, end, ts, &col, n, wflags);
        if (has_idemp)
            tsdb_set_write_idemp(NULL);
        break;
    }
    case TSDB_OP_SET_RETENTION: {
        tsdb_sid s;
        int64_t limit;
        if (len != 16) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&s, p, 8);
        memcpy(&limit, p + 8, 8);
        rc = tsdb_set_retention(db, s, limit);
        break;
    }
    case TSDB_OP_SET_RETENTION_ALL: {
        int64_t limit;
        uint32_t vol, flags;
        if (len != 16) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&limit, p, 8);
        memcpy(&vol, p + 8, 4);
        memcpy(&flags, p + 12, 4);
        if (limit < 0 || flags != 0 || vol > TSDB_VOL_ANY) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (vol != 0 && vol != TSDB_VOL_ANY) {
            rc = cvol_set_retention_all(db, vol, limit);
            break;
        }
        if (!cvol_active()) {
            rc = tsdb_set_retention_all(db, limit);
            break;
        }
        if (fwd_owner) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const struct cluster_copy *cp = route_copy();
        if (!cp) {
            rc = TSDB_ERR_UNAVAILABLE;
            break;
        }
        /* Attempt every existing volume so one unavailable volume does not block healthy ones;
         * return the first error (operation is idempotent on retry). */
        for (uint32_t i = 0; i < cp->nvolumes; i++) {
            uint32_t v = cp->volumes[i].number;
            if (v == 0 || v >= TSDB_VOL_ANY)
                continue;
            uint32_t owner = 0;
            int vrc = 0;
            if (!route_away(v, false, &owner)) {
                if (cvol_why_write(v) >= 0 || repld_isr_short(v) || (shvol_active() && shvol_self_claimed(v))) {
                    vrc = TSDB_ERR_UNAVAILABLE;
                } else {
                    vrc = cvol_set_retention_all(db, v, limit);
                }
            } else {
                uint8_t sub[16];
                uint32_t z = 0;
                memcpy(sub, &limit, 8);
                memcpy(sub + 8, &v, 4);
                memcpy(sub + 12, &z, 4);
                vrc = fwd_sync_status(c, r, v, TSDB_OP_SET_RETENTION_ALL, sub, sizeof sub);
            }
            if (vrc != 0 && rc == 0) {
                rc = vrc;
                if (vrc == TSDB_ERR_UNAVAILABLE)
                    unav_vol = (uint16_t)v;
            }
        }
        break;
    }
    case TSDB_OP_SET_RETENTION_MULTI: {
        uint32_t n = 0, flags = 0;
        int64_t limit = 0;
        if (len < 16) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&n, p, 4);
        memcpy(&flags, p + 4, 4);
        memcpy(&limit, p + 8, 8);
        if (n == 0 || n > TSDB_RETENTION_MULTI_MAX || flags != 0 || limit < 0 || len != 16 + (size_t)n * 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const tsdb_sid *ids = (const tsdb_sid *)(const void *)(p + 16); /* 8-aligned in req payload */
        if ((rc = route_ids(c, ids, n, false)) != 0)
            break;
        /* P8: check rights before volume admission gates. */
        if ((rc = auth_ids(&c->auth, ids, n, R_RETENTION)) != 0)
            break;
        if ((rc = cvol_refuse_ids_ex(ids, n, false, true)) != 0)
            break;
        if (shvol_active()) {
            for (uint32_t i = 0; i < n; i++) {
                uint32_t v = (uint32_t)TSDB_SID_VOLUME(ids[i]);
                if (v < TSDB_VOL_ANY && shvol_self_claimed(v)) {
                    unav_vol = (uint16_t)v;
                    rc = TSDB_ERR_UNAVAILABLE;
                    break;
                }
            }
            if (rc != 0)
                break;
        }
        rc = tsdb_set_retention_multi(db, ids, n, limit);
        break;
    }
    case TSDB_OP_SERIES_CREATE_LOSSY: {
        /* u8 type, u8 flags, u16 name_len, name, u16 path_len, path, u32 nhist (1..TSDB_LOSSY_HISTORY_MAX), u32 0, nhist x 32B */
        uint16_t n = 0, pn = 0;
        if (len < 14 || (memcpy(&n, p + 2, 2), len < 14u + n)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&pn, p + 4 + n, 2);
        size_t hdr_end = 6u + n + pn;
        if (n == 0 || len < hdr_end + 8 || memchr(p + 4, 0, n) || memchr(p + 6 + n, 0, pn)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t nhist = 0, z32 = 0;
        memcpy(&nhist, p + hdr_end, 4);
        memcpy(&z32, p + hdr_end + 4, 4);
        if (nhist == 0 || nhist > TSDB_LOSSY_HISTORY_MAX || z32 != 0 ||
            len != hdr_end + 8 + (size_t)nhist * TSDB_LOSSY_WIRE_REC) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_lossy stack_h[16];
        tsdb_lossy *hist = nhist <= 16 ? stack_h : malloc((size_t)nhist * sizeof *hist);
        if (!hist) {
            rc = TSDB_ERR_NOMEM;
            break;
        }
        bool ok = true;
        for (uint32_t i = 0; i < nhist; i++) {
            const uint8_t *ep = p + hdr_end + 8 + (size_t)i * TSDB_LOSSY_WIRE_REC;
            uint16_t ez16 = 0;
            uint32_t ez32 = 0;
            memcpy(&ez16, ep + 2, 2);
            memcpy(&ez32, ep + 4, 4);
            if (ez16 != 0 || ez32 != 0 || ep[0] > TSDB_LOSSY_SWINGDOOR) {
                ok = false;
                break;
            }
            hist[i].mode = (tsdb_lossy_mode)ep[0];
            hist[i].exp = (int8_t)ep[1];
            memcpy(&hist[i].from_ts, ep + 8, 8);
            memcpy(&hist[i].band, ep + 16, 8);
            memcpy(&hist[i].max_gap_ms, ep + 24, 8);
        }
        if (!ok) {
            if (hist != stack_h)
                free(hist);
            rc = TSDB_ERR_INVALID;
            break;
        }
        char *name = strndup((const char *)p + 4, n);
        char *path = pn ? strndup((const char *)p + 6 + n, pn) : NULL;
        tsdb_sid id = 0;
        rc = !name || (pn && !path) ? TSDB_ERR_NOMEM
             : (shvol_active() && path_volume(path) != TSDB_VOL_ANY && shvol_self_claimed(path_volume(path)))
                 ? TSDB_ERR_UNAVAILABLE
                 : tsdb_series_create_lossy_history(db, name, (tsdb_type)p[0], path, (uint32_t)p[1], hist, nhist, &id);
        if (rc == TSDB_ERR_NOTFOUND && path && *path && cvol_active() && !cvol_synced())
            rc = TSDB_ERR_UNAVAILABLE;
        if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_READONLY) {
            unav_vol = path_volume(path);
            unav_write |= rc == TSDB_ERR_READONLY;
        }
        if (hist != stack_h)
            free(hist);
        free(name);
        free(path);
        if (rc == 0) {
            reply(c, r->id, 0, &id, 8, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_LOSSY_SET: {
        /* u64 series_id, 32B lossy record (40 bytes total) -> i64 effective_from_ts */
        if (len != 8 + TSDB_LOSSY_WIRE_REC) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_sid s;
        memcpy(&s, p, 8);
        uint16_t ez16 = 0;
        uint32_t ez32 = 0;
        memcpy(&ez16, p + 10, 2);
        memcpy(&ez32, p + 12, 4);
        if (ez16 != 0 || ez32 != 0 || p[8] > TSDB_LOSSY_SWINGDOOR) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_lossy cfg = {.mode = (tsdb_lossy_mode)p[8], .exp = (int8_t)p[9]};
        memcpy(&cfg.from_ts, p + 16, 8);
        memcpy(&cfg.band, p + 24, 8);
        memcpy(&cfg.max_gap_ms, p + 32, 8);
        int64_t eff_ft = 0;
        if ((rc = tsdb_series_set_lossy(db, s, &cfg, &eff_ft)) == 0) {
            reply(c, r->id, 0, &eff_ft, 8, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_LOSSY_SET_MULTI: {
        /* u32 count, u8 mode, i8 exp, u16 0, i64 from_ts, f64 band, i64 max_gap_ms, count x u64 ids -> count x i64 eff_from_ts */
        if (len < 32) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t n = 0;
        uint16_t ez16 = 0;
        memcpy(&n, p, 4);
        memcpy(&ez16, p + 6, 2);
        if (n == 0 || n > TSDB_LOSSY_MULTI_MAX || ez16 != 0 || p[4] > TSDB_LOSSY_SWINGDOOR ||
            len != 32 + (size_t)n * 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_lossy cfg = {.mode = (tsdb_lossy_mode)p[4], .exp = (int8_t)p[5]};
        memcpy(&cfg.from_ts, p + 8, 8);
        memcpy(&cfg.band, p + 16, 8);
        memcpy(&cfg.max_gap_ms, p + 24, 8);
        const tsdb_sid *ids = (const tsdb_sid *)(const void *)(p + 32);
        if ((rc = route_ids(c, ids, n, false)) != 0)
            break;
        /* P8: check rights before volume admission gates. */
        if ((rc = auth_ids(&c->auth, ids, n, R_RETENTION)) != 0)
            break;
        if ((rc = cvol_refuse_ids_ex(ids, n, false, true)) != 0)
            break;
        if (shvol_active()) {
            for (uint32_t i = 0; i < n; i++) {
                uint32_t v = (uint32_t)TSDB_SID_VOLUME(ids[i]);
                if (v < TSDB_VOL_ANY && shvol_self_claimed(v)) {
                    unav_vol = (uint16_t)v;
                    rc = TSDB_ERR_UNAVAILABLE;
                    break;
                }
            }
            if (rc != 0)
                break;
        }
        /* Pre-allocate reply and PARTIAL buffers before mutating anything so OOM can never mask TSDB_ERR_PARTIAL. */
        size_t bsz = ((size_t)n + 7) / 8;
        size_t pbuf_cap = 2 + 4 + bsz + 2;
        int64_t *fts = malloc((size_t)n * sizeof *fts);
        uint8_t *bits = calloc(bsz ? bsz : 1, 1);
        uint8_t *pbuf = malloc(pbuf_cap);
        if (!fts || !bits || !pbuf) {
            free(fts);
            free(bits);
            free(pbuf);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        size_t done = 0;
        rc = tsdb_series_set_lossy_multi(db, ids, n, &cfg, fts, &done);
        if (rc == 0) {
            reply(c, r->id, 0, fts, (size_t)n * 8, NULL, 0, NULL, 0);
            free(fts);
            free(bits);
            free(pbuf);
            return;
        }
        free(fts);
        if (rc == TSDB_ERR_PARTIAL) {
            for (size_t i = done; i < n; i++)
                bits[i >> 3] |= (uint8_t)(1u << (i & 7));
            size_t pn = tsdb_wire_put_partial(pbuf, pbuf_cap, NULL, 0, n, bits, NULL, 0);
            free(bits);
            reply(c, r->id, TSDB_ERR_PARTIAL, pbuf, pn, NULL, 0, NULL, 0);
            free(pbuf);
            return;
        }
        free(bits);
        free(pbuf);
        break;
    }
    case TSDB_OP_SERIES_LOSSY_GET: {
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_sid s;
        memcpy(&s, p, 8);
        tsdb_lossy cur;
        if ((rc = tsdb_series_lossy(db, s, &cur)) == 0) {
            uint8_t out[TSDB_LOSSY_WIRE_REC];
            memset(out, 0, sizeof out);
            out[0] = (uint8_t)cur.mode;
            out[1] = (uint8_t)(int8_t)cur.exp;
            memcpy(out + 8, &cur.from_ts, 8);
            bool has_b = cur.mode == TSDB_LOSSY_BOUND || cur.mode == TSDB_LOSSY_DEADBAND ||
                         cur.mode == TSDB_LOSSY_SWINGDOOR;
            double b = has_b ? cur.band : 0.0;
            memcpy(out + 16, &b, 8);
            int64_t mg = (cur.mode == TSDB_LOSSY_DEADBAND || cur.mode == TSDB_LOSSY_SWINGDOOR) ? cur.max_gap_ms : 0;
            memcpy(out + 24, &mg, 8);
            reply(c, r->id, 0, out, sizeof out, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SERIES_LOSSY_HISTORY: {
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_sid s;
        memcpy(&s, p, 8);
        size_t cnt = 0;
        if ((rc = tsdb_series_lossy_history(db, s, NULL, 0, &cnt)) != 0)
            break;
        if (cnt > TSDB_LOSSY_HISTORY_MAX)
            cnt = TSDB_LOSSY_HISTORY_MAX;
        tsdb_lossy *hist = cnt ? malloc(cnt * sizeof *hist) : NULL;
        uint8_t *buf = malloc(8 + cnt * TSDB_LOSSY_WIRE_REC);
        if ((cnt && !hist) || !buf) {
            free(hist);
            free(buf);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        size_t cnt2 = cnt;
        rc = cnt ? tsdb_series_lossy_history(db, s, hist, cnt, &cnt2) : 0;
        if (rc == 0) {
            if (cnt2 > cnt)
                cnt2 = cnt;
            uint32_t n32 = (uint32_t)cnt2, z32 = 0;
            memcpy(buf, &n32, 4);
            memcpy(buf + 4, &z32, 4);
            for (size_t i = 0; i < cnt2; i++) {
                uint8_t *o = buf + 8 + i * TSDB_LOSSY_WIRE_REC;
                memset(o, 0, TSDB_LOSSY_WIRE_REC);
                o[0] = (uint8_t)hist[i].mode;
                o[1] = (uint8_t)(int8_t)hist[i].exp;
                memcpy(o + 8, &hist[i].from_ts, 8);
                bool has_b = hist[i].mode == TSDB_LOSSY_BOUND || hist[i].mode == TSDB_LOSSY_DEADBAND ||
                             hist[i].mode == TSDB_LOSSY_SWINGDOOR;
                double b = has_b ? hist[i].band : 0.0;
                memcpy(o + 16, &b, 8);
                int64_t mg =
                    (hist[i].mode == TSDB_LOSSY_DEADBAND || hist[i].mode == TSDB_LOSSY_SWINGDOOR) ? hist[i].max_gap_ms : 0;
                memcpy(o + 24, &mg, 8);
            }
            reply(c, r->id, 0, buf, 8 + cnt2 * TSDB_LOSSY_WIRE_REC, NULL, 0, NULL, 0);
            free(hist);
            free(buf);
            return;
        }
        free(hist);
        free(buf);
        break;
    }
    case TSDB_OP_SERIES_LOSSY_BOUND: {
        if (len != 24) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_sid s;
        int64_t start, end;
        memcpy(&s, p, 8);
        memcpy(&start, p + 8, 8);
        memcpy(&end, p + 16, 8);
        double ma = 0.0, mr = 0.0;
        uint32_t fl = 0;
        if ((rc = tsdb_series_lossy_bound(db, s, start, end, &ma, &mr, &fl)) == 0) {
            uint8_t out[24];
            memset(out, 0, sizeof out);
            memcpy(out, &ma, 8);
            memcpy(out + 8, &mr, 8);
            memcpy(out + 16, &fl, 4);
            reply(c, r->id, 0, out, sizeof out, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_LOSSY_RULE_ADD: {
        /* u32 vol, u32 sel_kind, u32 flags, u16 pat_len, u16 0, 24B lossy, pat[pat_len] -> u64 rule_id */
        if (len < 16 + TSDB_LOSSY_WIRE_REC) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t vol = 0, sk = 0, fl = 0;
        uint16_t pl = 0, z16 = 0;
        memcpy(&vol, p, 4);
        memcpy(&sk, p + 4, 4);
        memcpy(&fl, p + 8, 4);
        memcpy(&pl, p + 12, 2);
        memcpy(&z16, p + 14, 2);
        if (vol > TSDB_VOL_ANY || sk > TSDB_SEL_GLOB || (fl & ~TSDB_LOSSY_RULE_EXISTING_WIRE) != 0 || z16 != 0 ||
            pl >= TSDB_LOSSY_RULE_PAT_MAX_WIRE || len != 16 + TSDB_LOSSY_WIRE_REC + (size_t)pl) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const uint8_t *lp = p + 16;
        uint16_t ez16 = 0;
        uint32_t ez32 = 0;
        memcpy(&ez16, lp + 2, 2);
        memcpy(&ez32, lp + 4, 4);
        if (ez16 != 0 || ez32 != 0 || lp[0] > TSDB_LOSSY_SWINGDOOR) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_lossy cfg = {.mode = (tsdb_lossy_mode)lp[0], .exp = (int8_t)lp[1]};
        memcpy(&cfg.from_ts, lp + 8, 8);
        memcpy(&cfg.band, lp + 16, 8);
        memcpy(&cfg.max_gap_ms, lp + 24, 8);
        char pat[TSDB_LOSSY_RULE_PAT_MAX];
        if (pl > 0) {
            memcpy(pat, p + 16 + TSDB_LOSSY_WIRE_REC, pl);
            if (memchr(pat, 0, pl) != NULL) {
                rc = TSDB_ERR_INVALID;
                break;
            }
        }
        pat[pl] = '\0';
        if (vol != TSDB_VOL_ANY || !cvol_active()) {
            uint64_t rid = 0;
            rc = tsdb_lossy_rule_add(db, vol, sk, pl ? pat : NULL, &cfg, fl, &rid);
            if (rc == 0) {
                reply(c, r->id, 0, &rid, 8, NULL, 0, NULL, 0);
                return;
            }
            break;
        }
        if (fwd_owner) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const struct cluster_copy *cp = cluster_copy_get();
        if (!cp) {
            rc = TSDB_ERR_UNAVAILABLE;
            break;
        }
        size_t ok = 0;
        int first_err = 0;
        bool any_indet = false;
        for (uint32_t i = 0; i < cp->nvolumes; i++) {
            uint32_t v = cp->volumes[i].number;
            if (v == 0 || v >= TSDB_VOL_ANY)
                continue;
            uint32_t owner = 0;
            int vrc = 0;
            if (!route_away(v, false, &owner)) {
                if (cvol_why_write(v) >= 0 || repld_isr_short(v))
                    vrc = TSDB_ERR_UNAVAILABLE;
                else
                    vrc = tsdb_lossy_rule_add(db, v, sk, pl ? pat : NULL, &cfg, fl, NULL);
            } else {
                uint8_t *sub = malloc(len);
                if (!sub) {
                    vrc = TSDB_ERR_NOMEM;
                } else {
                    memcpy(sub, p, len);
                    memcpy(sub, &v, 4);
                    vrc = fwd_sync_status(c, r, v, TSDB_OP_LOSSY_RULE_ADD, sub, len);
                    free(sub);
                }
            }
            if (vrc == 0) {
                ok++;
            } else {
                if (vrc == TSDB_ERR_INDETERMINATE)
                    any_indet = true;
                if (first_err == 0) {
                    first_err = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                }
            }
        }
        cluster_copy_put(cp);
        if (first_err == 0) {
            uint64_t zero = 0;
            reply(c, r->id, 0, &zero, 8, NULL, 0, NULL, 0);
            return;
        }
        rc = any_indet ? TSDB_ERR_INDETERMINATE : (ok > 0 ? TSDB_ERR_PARTIAL : first_err);
        break;
    }
    case TSDB_OP_LOSSY_RULE_DROP: {
        /* u32 vol, u32 0, u64 rule_id -> (nothing) */
        if (len != 16) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t vol = 0, z32 = 0;
        uint64_t rid = 0;
        memcpy(&vol, p, 4);
        memcpy(&z32, p + 4, 4);
        memcpy(&rid, p + 8, 8);
        if (vol >= TSDB_VOL_ANY || z32 != 0 || rid == 0) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (!auth_all(&c->auth, R_RETENTION)) {
            size_t cnt = 0;
            int lrc = tsdb_lossy_rule_list(db, vol, NULL, 0, &cnt);
            if (lrc != 0) {
                rc = lrc == TSDB_ERR_NOTFOUND ? TSDB_ERR_DENIED : lrc;
                break;
            }
            bool allowed = false;
            if (cnt > 0) {
                tsdb_lossy_rule *rules = malloc(cnt * sizeof *rules);
                if (!rules) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                size_t got = cnt;
                if (tsdb_lossy_rule_list(db, vol, rules, cnt, &got) == 0) {
                    for (size_t i = 0; i < got && i < cnt; i++) {
                        if (rules[i].id == rid) {
                            allowed = auth_selector_right(&c->auth, rules[i].sel_kind, rules[i].pattern,
                                                          strlen(rules[i].pattern), R_RETENTION);
                            break;
                        }
                    }
                }
                free(rules);
            }
            if (!allowed) {
                rc = TSDB_ERR_DENIED;
                break;
            }
        }
        rc = tsdb_lossy_rule_drop(db, vol, rid);
        break;
    }
    case TSDB_OP_LOSSY_RULE_LIST: {
        /* u32 vol, u32 0 -> u32 count, u32 0, count x rule wire record */
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t vol = 0, z32 = 0;
        memcpy(&vol, p, 4);
        memcpy(&z32, p + 4, 4);
        if (vol > TSDB_VOL_ANY || z32 != 0) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (vol != TSDB_VOL_ANY || !cvol_active()) {
            size_t cnt = 0;
            rc = tsdb_lossy_rule_list(db, vol, NULL, 0, &cnt);
            if (rc != 0)
                break;
            tsdb_lossy_rule *rules = cnt ? malloc(cnt * sizeof *rules) : NULL;
            if (cnt && !rules) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            size_t got = cnt;
            if (cnt)
                rc = tsdb_lossy_rule_list(db, vol, rules, cnt, &got);
            if (rc != 0) {
                free(rules);
                break;
            }
            if (got > cnt)
                got = cnt;
            size_t cap = 8;
            uint32_t kept = 0;
            for (size_t i = 0; i < got; i++) {
                size_t pl = strlen(rules[i].pattern);
                if (!auth_selector_right(&c->auth, rules[i].sel_kind, rules[i].pattern, pl, R_READ) &&
                    !auth_selector_right(&c->auth, rules[i].sel_kind, rules[i].pattern, pl, R_RETENTION))
                    continue;
                cap += TSDB_LOSSY_RULE_WIRE_HDR + ((pl + 7u) & ~(size_t)7u);
                kept++;
            }
            uint8_t *buf = calloc(1, cap);
            if (!buf) {
                free(rules);
                rc = TSDB_ERR_NOMEM;
                break;
            }
            memcpy(buf, &kept, 4);
            size_t pos = 8;
            for (size_t i = 0; i < got; i++) {
                size_t pl = strlen(rules[i].pattern);
                if (!auth_selector_right(&c->auth, rules[i].sel_kind, rules[i].pattern, pl, R_READ) &&
                    !auth_selector_right(&c->auth, rules[i].sel_kind, rules[i].pattern, pl, R_RETENTION))
                    continue;
                uint8_t *o = buf + pos;
                memcpy(o, &rules[i].id, 8);
                memcpy(o + 8, &rules[i].volume, 4);
                memcpy(o + 12, &rules[i].flags, 4);
                memcpy(o + 16, &rules[i].sel_kind, 4);
                memcpy(o + 20, &rules[i].first_id, 4);
                o[24] = (uint8_t)rules[i].cfg.mode;
                o[25] = (uint8_t)(int8_t)rules[i].cfg.exp;
                memcpy(o + 32, &rules[i].cfg.from_ts, 8);
                bool has_b = rules[i].cfg.mode == TSDB_LOSSY_BOUND || rules[i].cfg.mode == TSDB_LOSSY_DEADBAND ||
                             rules[i].cfg.mode == TSDB_LOSSY_SWINGDOOR;
                double b = has_b ? rules[i].cfg.band : 0.0;
                memcpy(o + 40, &b, 8);
                int64_t mg = (rules[i].cfg.mode == TSDB_LOSSY_DEADBAND || rules[i].cfg.mode == TSDB_LOSSY_SWINGDOOR)
                                 ? rules[i].cfg.max_gap_ms
                                 : 0;
                memcpy(o + 48, &mg, 8);
                uint16_t pl16 = (uint16_t)pl;
                memcpy(o + 56, &pl16, 2);
                if (pl > 0)
                    memcpy(o + TSDB_LOSSY_RULE_WIRE_HDR, rules[i].pattern, pl);
                pos += TSDB_LOSSY_RULE_WIRE_HDR + ((pl + 7u) & ~(size_t)7u);
            }
            free(rules);
            reply(c, r->id, 0, buf, pos, NULL, 0, NULL, 0);
            free(buf);
            return;
        }
        if (fwd_owner) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const struct cluster_copy *cp = cluster_copy_get();
        if (!cp) {
            rc = TSDB_ERR_UNAVAILABLE;
            break;
        }
        uint8_t *all = malloc(8);
        size_t all_len = 8, all_cap = 8;
        uint32_t total_rules = 0;
        if (!all) {
            cluster_copy_put(cp);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        memset(all, 0, 8);
        for (uint32_t i = 0; i < cp->nvolumes && rc == 0; i++) {
            uint32_t v = cp->volumes[i].number;
            if (v == 0 || v >= TSDB_VOL_ANY)
                continue;
            uint32_t owner = 0;
            if (!route_away(v, true, &owner)) {
                size_t cnt = 0;
                int vrc = tsdb_lossy_rule_list(db, v, NULL, 0, &cnt);
                if (vrc != 0) {
                    rc = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                    break;
                }
                tsdb_lossy_rule *rules = cnt ? malloc(cnt * sizeof *rules) : NULL;
                if (cnt && !rules) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                size_t got = cnt;
                if (cnt)
                    vrc = tsdb_lossy_rule_list(db, v, rules, cnt, &got);
                if (vrc != 0) {
                    free(rules);
                    rc = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                    break;
                }
                for (size_t j = 0; j < got && j < cnt; j++) {
                    size_t pl = strlen(rules[j].pattern);
                    if (!auth_selector_right(&c->auth, rules[j].sel_kind, rules[j].pattern, pl, R_READ) &&
                        !auth_selector_right(&c->auth, rules[j].sel_kind, rules[j].pattern, pl, R_RETENTION))
                        continue;
                    size_t rsz = TSDB_LOSSY_RULE_WIRE_HDR + ((pl + 7u) & ~(size_t)7u);
                    if (all_len + rsz > all_cap) {
                        size_t nc = (all_cap * 2 > all_len + rsz) ? all_cap * 2 : all_len + rsz;
                        uint8_t *na = realloc(all, nc);
                        if (!na) {
                            rc = TSDB_ERR_NOMEM;
                            break;
                        }
                        all = na;
                        all_cap = nc;
                    }
                    uint8_t *o = all + all_len;
                    memset(o, 0, rsz);
                    memcpy(o, &rules[j].id, 8);
                    memcpy(o + 8, &rules[j].volume, 4);
                    memcpy(o + 12, &rules[j].flags, 4);
                    memcpy(o + 16, &rules[j].sel_kind, 4);
                    memcpy(o + 20, &rules[j].first_id, 4);
                    o[24] = (uint8_t)rules[j].cfg.mode;
                    o[25] = (uint8_t)(int8_t)rules[j].cfg.exp;
                    memcpy(o + 32, &rules[j].cfg.from_ts, 8);
                    bool has_b = rules[j].cfg.mode == TSDB_LOSSY_BOUND || rules[j].cfg.mode == TSDB_LOSSY_DEADBAND ||
                                 rules[j].cfg.mode == TSDB_LOSSY_SWINGDOOR;
                    double b = has_b ? rules[j].cfg.band : 0.0;
                    memcpy(o + 40, &b, 8);
                    int64_t mg = (rules[j].cfg.mode == TSDB_LOSSY_DEADBAND || rules[j].cfg.mode == TSDB_LOSSY_SWINGDOOR)
                                     ? rules[j].cfg.max_gap_ms
                                     : 0;
                    memcpy(o + 48, &mg, 8);
                    uint16_t pl16 = (uint16_t)pl;
                    memcpy(o + 56, &pl16, 2);
                    if (pl > 0)
                        memcpy(o + TSDB_LOSSY_RULE_WIRE_HDR, rules[j].pattern, pl);
                    all_len += rsz;
                    total_rules++;
                }
                free(rules);
            } else {
                uint8_t sub[8];
                uint32_t z = 0;
                memcpy(sub, &v, 4);
                memcpy(sub + 4, &z, 4);
                uint8_t *rbuf = NULL;
                size_t rlen = 0;
                int vrc = fwd_sync_reply(c, r, v, TSDB_OP_LOSSY_RULE_LIST, sub, sizeof sub, &rbuf, &rlen);
                if (vrc != 0) {
                    free(rbuf);
                    rc = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                    break;
                }
                if (rlen >= TSDB_FRAME_HEADER + 4 + 8) {
                    const uint8_t *rp = rbuf + TSDB_FRAME_HEADER + 4;
                    size_t rbody_len = rlen - (TSDB_FRAME_HEADER + 4);
                    uint32_t rc_n = 0;
                    memcpy(&rc_n, rp, 4);
                    size_t body = rbody_len - 8;
                    if (body > 0) {
                        if (all_len + body > all_cap) {
                            size_t nc = (all_cap * 2 > all_len + body) ? all_cap * 2 : all_len + body;
                            uint8_t *na = realloc(all, nc);
                            if (!na) {
                                free(rbuf);
                                rc = TSDB_ERR_NOMEM;
                                break;
                            }
                            all = na;
                            all_cap = nc;
                        }
                        memcpy(all + all_len, rp + 8, body);
                        all_len += body;
                    }
                    total_rules += rc_n;
                } else {
                    free(rbuf);
                    rc = TSDB_ERR_IO;
                    break;
                }
                free(rbuf);
            }
        }
        cluster_copy_put(cp);
        if (rc == 0) {
            memcpy(all, &total_rules, 4);
            reply(c, r->id, 0, all, all_len, NULL, 0, NULL, 0);
            free(all);
            return;
        }
        free(all);
        break;
    }
    case TSDB_OP_SERIES_SUMMARY_SET: {
        /* u64 sid, i64 summarize_after_ms, i64 interval_ms (24B) -> (nothing) */
        if (atomic_load(&c->proto) < 17 || len != 24) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if ((rc = u1_require_summary_upgrade("summary setting")) != 0)
            break;
        tsdb_sid s;
        tsdb_summary_policy pol;
        memcpy(&s, p, 8);
        memcpy(&pol.summarize_after_ms, p + 8, 8);
        memcpy(&pol.interval_ms, p + 16, 8);
        rc = tsdb_series_set_summary(db, s, &pol);
        break;
    }
    case TSDB_OP_SERIES_SUMMARY_GET: {
        /* u64 sid (8B) -> i64 summarize_after_ms, i64 interval_ms (16B) */
        if (atomic_load(&c->proto) < 17 || len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        tsdb_sid s;
        memcpy(&s, p, 8);
        tsdb_summary_policy pol = {0, 0};
        if ((rc = tsdb_series_summary(db, s, &pol)) == 0) {
            uint8_t out[16];
            memcpy(out, &pol.summarize_after_ms, 8);
            memcpy(out + 8, &pol.interval_ms, 8);
            reply(c, r->id, 0, out, sizeof out, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_SUMMARY_RULE_ADD: {
        /* u32 vol, u32 sel_kind, u32 flags, u32 pat_len, i64 after, i64 iv, pat[pat_len]
         * -> u32 count, count x {u32 vol, u64 rule_id} */
        if (atomic_load(&c->proto) < 17 || len < TSDB_SUMMARY_RULE_ADD_HDR) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t vol = 0, sk = 0, fl = 0, pl = 0;
        tsdb_summary_policy pol = {0, 0};
        memcpy(&vol, p, 4);
        memcpy(&sk, p + 4, 4);
        memcpy(&fl, p + 8, 4);
        memcpy(&pl, p + 12, 4);
        memcpy(&pol.summarize_after_ms, p + 16, 8);
        memcpy(&pol.interval_ms, p + 24, 8);
        if (vol > TSDB_VOL_ANY || sk > TSDB_SEL_GLOB || (fl & ~TSDB_LOSSY_RULE_EXISTING_WIRE) != 0 ||
            pl >= TSDB_LOSSY_RULE_PAT_MAX_WIRE || len != TSDB_SUMMARY_RULE_ADD_HDR + (size_t)pl) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        char pat[TSDB_LOSSY_RULE_PAT_MAX];
        if (pl > 0) {
            memcpy(pat, p + TSDB_SUMMARY_RULE_ADD_HDR, pl);
            if (memchr(pat, 0, pl) != NULL) {
                rc = TSDB_ERR_INVALID;
                break;
            }
        }
        pat[pl] = '\0';
        if ((rc = u1_require_summary_upgrade("summary rule")) != 0)
            break;
        if (vol != TSDB_VOL_ANY || !cvol_active()) {
            uint64_t rid = 0;
            rc = tsdb_summary_rule_add(db, vol, sk, pl ? pat : NULL, &pol, fl, &rid);
            if (rc == 0) {
                uint8_t out[4 + TSDB_SUMMARY_RULE_REPLY_ENT];
                uint32_t cnt = 1;
                memcpy(out, &cnt, 4);
                memcpy(out + 4, &vol, 4);
                memcpy(out + 8, &rid, 8);
                reply(c, r->id, 0, out, sizeof out, NULL, 0, NULL, 0);
                return;
            }
            break;
        }
        if (fwd_owner) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const struct cluster_copy *cp = cluster_copy_get();
        if (!cp) {
            rc = TSDB_ERR_UNAVAILABLE;
            break;
        }
        uint8_t *out = malloc(4 + (size_t)cp->nvolumes * TSDB_SUMMARY_RULE_REPLY_ENT);
        if (!out) {
            cluster_copy_put(cp);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        uint32_t ok = 0;
        int first_err = 0;
        bool any_indet = false;
        for (uint32_t i = 0; i < cp->nvolumes; i++) {
            uint32_t v = cp->volumes[i].number;
            if (v == 0 || v >= TSDB_VOL_ANY)
                continue;
            uint32_t owner = 0;
            uint64_t rid = 0;
            int vrc = 0;
            if (!route_away(v, false, &owner)) {
                if (cvol_why_write(v) >= 0 || repld_isr_short(v))
                    vrc = TSDB_ERR_UNAVAILABLE;
                else
                    vrc = tsdb_summary_rule_add(db, v, sk, pl ? pat : NULL, &pol, fl, &rid);
            } else {
                uint8_t *sub = malloc(len);
                uint8_t *rbuf = NULL;
                size_t rlen = 0;
                if (!sub) {
                    vrc = TSDB_ERR_NOMEM;
                } else {
                    memcpy(sub, p, len);
                    memcpy(sub, &v, 4);
                    vrc = fwd_sync_reply(c, r, v, TSDB_OP_SUMMARY_RULE_ADD, sub, len, &rbuf, &rlen);
                    free(sub);
                    if (vrc == 0 && rlen >= TSDB_FRAME_HEADER + 4 + 4 + TSDB_SUMMARY_RULE_REPLY_ENT) {
                        const uint8_t *rp = rbuf + TSDB_FRAME_HEADER + 4;
                        memcpy(&rid, rp + 8, 8);
                    } else if (vrc == 0) {
                        vrc = TSDB_ERR_IO;
                    }
                    free(rbuf);
                }
            }
            if (vrc == 0) {
                uint8_t *e = out + 4 + (size_t)ok * TSDB_SUMMARY_RULE_REPLY_ENT;
                memcpy(e, &v, 4);
                memcpy(e + 4, &rid, 8);
                ok++;
            } else {
                if (vrc == TSDB_ERR_INDETERMINATE)
                    any_indet = true;
                if (first_err == 0) {
                    first_err = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                }
            }
        }
        cluster_copy_put(cp);
        if (first_err == 0) {
            memcpy(out, &ok, 4);
            reply(c, r->id, 0, out, 4 + (size_t)ok * TSDB_SUMMARY_RULE_REPLY_ENT, NULL, 0, NULL, 0);
            free(out);
            return;
        }
        free(out);
        rc = any_indet ? TSDB_ERR_INDETERMINATE : (ok > 0 ? TSDB_ERR_PARTIAL : first_err);
        break;
    }
    case TSDB_OP_SUMMARY_RULE_DROP: {
        /* u32 vol, u64 rule_id (12B) -> (nothing) */
        if (atomic_load(&c->proto) < 17 || len != 12) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t vol = 0;
        uint64_t rid = 0;
        memcpy(&vol, p, 4);
        memcpy(&rid, p + 4, 8);
        if (vol >= TSDB_VOL_ANY || rid == 0) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if ((rc = u1_require_summary_upgrade("summary rule drop")) != 0)
            break;
        rc = tsdb_summary_rule_drop(db, vol, rid);
        break;
    }
    case TSDB_OP_SUMMARY_RULE_LIST: {
        /* u32 vol (4B) -> u32 count, count x {u64 id, u32 vol, u32 sel_kind, u32 flags, u32 pat_len,
         *                                     i64 after, i64 iv, pat[pat_len]} */
        if (atomic_load(&c->proto) < 17 || len != 4) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        uint32_t vol = 0;
        memcpy(&vol, p, 4);
        if (vol > TSDB_VOL_ANY) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (vol != TSDB_VOL_ANY || !cvol_active()) {
            size_t cnt = 0;
            rc = tsdb_summary_rule_list(db, vol, NULL, 0, &cnt);
            if (rc != 0)
                break;
            tsdb_summary_rule *rules = cnt ? malloc(cnt * sizeof *rules) : NULL;
            if (cnt && !rules) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            size_t got = cnt;
            if (cnt)
                rc = tsdb_summary_rule_list(db, vol, rules, cnt, &got);
            if (rc != 0) {
                free(rules);
                break;
            }
            if (got > cnt)
                got = cnt;
            size_t cap = 4;
            for (size_t i = 0; i < got; i++)
                cap += TSDB_SUMMARY_RULE_WIRE_HDR + strlen(rules[i].pattern);
            uint8_t *buf = malloc(cap);
            if (!buf) {
                free(rules);
                rc = TSDB_ERR_NOMEM;
                break;
            }
            uint32_t n32 = (uint32_t)got;
            memcpy(buf, &n32, 4);
            size_t pos = 4;
            for (size_t i = 0; i < got; i++) {
                uint32_t pl = (uint32_t)strlen(rules[i].pattern);
                uint8_t *o = buf + pos;
                memcpy(o, &rules[i].id, 8);
                memcpy(o + 8, &rules[i].volume, 4);
                memcpy(o + 12, &rules[i].sel_kind, 4);
                memcpy(o + 16, &rules[i].flags, 4);
                memcpy(o + 20, &pl, 4);
                memcpy(o + 24, &rules[i].policy.summarize_after_ms, 8);
                memcpy(o + 32, &rules[i].policy.interval_ms, 8);
                if (pl > 0)
                    memcpy(o + TSDB_SUMMARY_RULE_WIRE_HDR, rules[i].pattern, pl);
                pos += TSDB_SUMMARY_RULE_WIRE_HDR + pl;
            }
            free(rules);
            reply(c, r->id, 0, buf, pos, NULL, 0, NULL, 0);
            free(buf);
            return;
        }
        if (fwd_owner) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        const struct cluster_copy *cp = cluster_copy_get();
        if (!cp) {
            rc = TSDB_ERR_UNAVAILABLE;
            break;
        }
        uint8_t *all = malloc(4);
        size_t all_len = 4, all_cap = 4;
        uint32_t total_rules = 0;
        if (!all) {
            cluster_copy_put(cp);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        memset(all, 0, 4);
        for (uint32_t i = 0; i < cp->nvolumes && rc == 0; i++) {
            uint32_t v = cp->volumes[i].number;
            if (v == 0 || v >= TSDB_VOL_ANY)
                continue;
            uint32_t owner = 0;
            if (!route_away(v, true, &owner)) {
                size_t cnt = 0;
                int vrc = tsdb_summary_rule_list(db, v, NULL, 0, &cnt);
                if (vrc != 0) {
                    rc = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                    break;
                }
                tsdb_summary_rule *rules = cnt ? malloc(cnt * sizeof *rules) : NULL;
                if (cnt && !rules) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                size_t got = cnt;
                if (cnt)
                    vrc = tsdb_summary_rule_list(db, v, rules, cnt, &got);
                if (vrc != 0) {
                    free(rules);
                    rc = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                    break;
                }
                if (got > cnt)
                    got = cnt;
                for (size_t j = 0; j < got; j++) {
                    uint32_t pl = (uint32_t)strlen(rules[j].pattern);
                    size_t rsz = TSDB_SUMMARY_RULE_WIRE_HDR + pl;
                    if (all_len + rsz > all_cap) {
                        size_t nc = (all_cap * 2 > all_len + rsz) ? all_cap * 2 : all_len + rsz;
                        uint8_t *na = realloc(all, nc);
                        if (!na) {
                            rc = TSDB_ERR_NOMEM;
                            break;
                        }
                        all = na;
                        all_cap = nc;
                    }
                    uint8_t *o = all + all_len;
                    memcpy(o, &rules[j].id, 8);
                    memcpy(o + 8, &rules[j].volume, 4);
                    memcpy(o + 12, &rules[j].sel_kind, 4);
                    memcpy(o + 16, &rules[j].flags, 4);
                    memcpy(o + 20, &pl, 4);
                    memcpy(o + 24, &rules[j].policy.summarize_after_ms, 8);
                    memcpy(o + 32, &rules[j].policy.interval_ms, 8);
                    if (pl > 0)
                        memcpy(o + TSDB_SUMMARY_RULE_WIRE_HDR, rules[j].pattern, pl);
                    all_len += rsz;
                    total_rules++;
                }
                free(rules);
            } else {
                uint8_t *rbuf = NULL;
                size_t rlen = 0;
                int vrc = fwd_sync_reply(c, r, v, TSDB_OP_SUMMARY_RULE_LIST, (const uint8_t *)&v, 4, &rbuf, &rlen);
                if (vrc != 0) {
                    free(rbuf);
                    rc = vrc;
                    if (vrc == TSDB_ERR_UNAVAILABLE)
                        unav_vol = (uint16_t)v;
                    break;
                }
                if (rlen >= TSDB_FRAME_HEADER + 4 + 4) {
                    const uint8_t *rp = rbuf + TSDB_FRAME_HEADER + 4;
                    size_t rbody_len = rlen - (TSDB_FRAME_HEADER + 4);
                    uint32_t rc_n = 0;
                    memcpy(&rc_n, rp, 4);
                    size_t body = rbody_len - 4;
                    if (body > 0) {
                        if (all_len + body > all_cap) {
                            size_t nc = (all_cap * 2 > all_len + body) ? all_cap * 2 : all_len + body;
                            uint8_t *na = realloc(all, nc);
                            if (!na) {
                                free(rbuf);
                                rc = TSDB_ERR_NOMEM;
                                break;
                            }
                            all = na;
                            all_cap = nc;
                        }
                        memcpy(all + all_len, rp + 4, body);
                        all_len += body;
                    }
                    total_rules += rc_n;
                } else {
                    free(rbuf);
                    rc = TSDB_ERR_IO;
                    break;
                }
                free(rbuf);
            }
        }
        cluster_copy_put(cp);
        if (rc == 0) {
            memcpy(all, &total_rules, 4);
            reply(c, r->id, 0, all, all_len, NULL, 0, NULL, 0);
            free(all);
            return;
        }
        free(all);
        break;
    }
    case TSDB_OP_GET_RETENTION: {
        tsdb_sid s;
        int64_t limit;
        if (len != 8) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        memcpy(&s, p, 8);
        if ((rc = tsdb_get_retention(db, s, &limit)) == 0) {
            reply(c, r->id, 0, &limit, 8, NULL, 0, NULL, 0);
            return;
        }
        break;
    }
    case TSDB_OP_COMMIT: rc = tsdb_commit(db); break;
    case TSDB_OP_FLUSH: rc = tsdb_flush(db); break;
    case TSDB_OP_OPTIMIZE: rc = tsdb_optimize(db); break;
    case TSDB_OP_STATS: {
        tsdb_stats st;
        tsdb_get_stats(db, &st);
        uint64_t v[8] = {st.parts, st.partitions, st.rows, st.bytes, st.merges, st.merged_rows,
                         st.passthrough_granules, st.memtable_rows};
        reply(c, r->id, 0, v, sizeof v, NULL, 0, NULL, 0);
        return;
    }
    case TSDB_OP_TOPOLOGY: handle_topology(r); return;
    case TSDB_OP_STATUS: handle_status(r); return;
    case TSDB_OP_RDMA_UPGRADE: {
        if (c->fwdo || c->fd < 0 || client_rdma_npools <= 0 || len != TSDB_RDMA_EP_LEN ||
            atomic_load_explicit(&c->rdma_upgraded, memory_order_acquire) ||
            atomic_load_explicit(&c->no_direct_send, memory_order_acquire)) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        struct plr_ep peer_ep;
        if (plr_ep_decode(&peer_ep, p, len) != 0 || (peer_ep.flags & PLR_EP_F_CM) != 0) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        struct plr_pool *pool = NULL;
        for (int i = 0; i < client_rdma_npools && !pool; i++)
            if (client_rdma_pools[i] && plr_port_subnet_match(plr_pool_port(client_rdma_pools[i]), &peer_ep))
                pool = client_rdma_pools[i];
        if (!pool) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        char rerr[256];
        struct plr_conn *rconn = plr_conn_new(pool, rerr, sizeof rerr);
        if (!rconn) {
            fprintf(stderr, "tsdbd: client rdma: %s\n", rerr);
            rc = errno == ENOBUFS ? TSDB_ERR_NOMEM : TSDB_ERR_IO;
            break;
        }
        if (plr_conn_start_opt(rconn, &peer_ep, 0, 0, rerr, sizeof rerr) != 0) {
            fprintf(stderr, "tsdbd: client rdma: %s\n", rerr);
            plr_conn_free(rconn);
            rc = TSDB_ERR_IO;
            break;
        }
        struct plr_ep my_ep;
        plr_conn_ep(rconn, &my_ep);
        uint8_t rep[TSDB_RDMA_EP_LEN + TSDB_RDMA_TOKEN_LEN];
        plr_ep_encode(&my_ep, rep);
        tsdb_random(rep + TSDB_RDMA_EP_LEN, TSDB_RDMA_TOKEN_LEN);
        bool closing = false;
        pthread_mutex_lock(&c->lock);
        closing = atomic_load(&c->closing);
        if (!closing) {
            c->pending_rdma = rconn;
            memcpy(c->pending_rdma_token, rep + TSDB_RDMA_EP_LEN, TSDB_RDMA_TOKEN_LEN);
            atomic_store_explicit(&c->rdma_upgraded, true, memory_order_release);
            atomic_store_explicit(&c->no_direct_send, true, memory_order_release);
        }
        pthread_mutex_unlock(&c->lock);
        if (closing) {
            plr_conn_free(rconn);
            return;
        }
        reply(c, r->id, 0, rep, sizeof rep, NULL, 0, NULL, 0);
        return;
    }
    default: rc = TSDB_ERR_INVALID; break;
    }
    if (rc == TSDB_ERR_UNAVAILABLE) {
        uint32_t pv = 0;
        if (partcap_take_last_refused(&pv)) {
            unav_partcap = true;
            if (unav_vol == TSDB_VOL_ANY && pv < TSDB_VOL_ANY)
                unav_vol = (uint16_t)pv;
        }
    }
    if (rc == TSDB_ERR_UNAVAILABLE && !unav_partcap && !cvol_active()) {
        uint32_t fv = 0;
        if (tierfill_take_last_refused(&fv)) {
            unav_full = true;
            if (unav_vol == TSDB_VOL_ANY && fv < TSDB_VOL_ANY)
                unav_vol = (uint16_t)fv;
        }
    }
    if (rc == 0 && unav_vol != TSDB_VOL_ANY && is_full_refused_op(r->op) && cvol_active() &&
        repld_full_after_admit() && repld_full(unav_vol)) {
        unav_full = true;
        repld_note_full_refusal(unav_vol);
        rc = TSDB_ERR_UNAVAILABLE;
    }
    if (rc == 0 && (r->op == TSDB_OP_INSERT || r->op == TSDB_OP_INSERT_VALUES)) {
        uint32_t n;
        memcpy(&n, p, 4); /* the length was checked: it has the row count */
        metrics_rows_inserted(n);
        uint16_t ts = auth_tenant(&c->auth);
        tn_count(ts, TN_INSERTED_ROWS, n);
        tn_count(ts, TN_INSERTED_BYTES, len);
        req_acc.rows = n;
    } else if (rc == 0 && r->op == TSDB_OP_REPLACE_RANGE) { /* where it ran, as the inserts */
        uint32_t n;
        memcpy(&n, p, 4);
        req_acc.rows = n;
        if (req_observer_active()) {
            tn_count(auth_tenant(&c->auth), TN_REPLACE_ROWS, n);
            tn_count(auth_tenant(&c->auth), TN_REPLACE_BYTES, len);
        }
    }
    reply_status(c, r->id, rc);
}

static bool query_op(uint8_t op)
{
    return op == TSDB_OP_QUERY_RAW || op == TSDB_OP_QUERY_VALUES || op == TSDB_OP_QUERY_BUCKETS ||
           op == TSDB_OP_QUERY_BOUNDS || op == TSDB_OP_QUERY_LTTB || op == TSDB_OP_QUERY_TWA ||
           op == TSDB_OP_QUERY_MULTI || op == TSDB_OP_QUERY_RESAMPLE;
}

/* Observe a completed request on the member its client is connected to (only when a hook observer is active). */
__attribute__((noinline)) static void observe_req(req *r, uint16_t slot, const tsdb_query_stats *st, uint64_t us)
{
    conn *c = r->c;
    if (auth_uid(&c->auth) || !auth_enabled()) { /* one that has not logged in is nobody's yet */
        if (c->tn_conn_on && c->tn_conn_slot != slot)
            tn_conn_close(c->tn_conn_slot);
        if (!c->tn_conn_on || c->tn_conn_slot != slot)
            tn_conn_open(slot);
        c->tn_conn_on = true;
        c->tn_conn_slot = slot;
    }
    uint64_t rx = (uint64_t)r->len + 9; /* the frame's head: u32 length, u32 id, u8 op */
    tn_count(slot, TN_NET_RX_BYTES, rx);
    tn_count(slot, TN_NET_TX_BYTES, req_acc.tx);
    switch (r->op) {
    case TSDB_OP_QUERY_LATEST: tn_count(slot, TN_REQ_LATEST, 1); break;
    case TSDB_OP_QUERY_LTTB: tn_count(slot, TN_REQ_LTTB, 1); break;
    case TSDB_OP_QUERY_TWA: tn_count(slot, TN_REQ_TWA, 1); break;
    case TSDB_OP_QUERY_MULTI: tn_count(slot, TN_REQ_MULTI, 1); break;
    case TSDB_OP_HELLO: case TSDB_OP_AUTH_START: case TSDB_OP_AUTH_CONTINUE: return; /* counted, no observer event */
    }
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    tsdbd_req_info info = {
        .ts_ms = (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000,
        .elapsed_us = us,
        .bytes_read = st->bytes_read,
        .rows_decoded = st->rows_decoded,
        .result_rows = st->result_rows,
        .ingested_rows = req_acc.rows,
        .net_rx_bytes = rx,
        .net_tx_bytes = req_acc.tx,
        .op_name = req_op_name(r->op),
        .user = auth_username(&c->auth),
        .status = req_acc.status || req_acc.tx ? req_acc.status : TSDB_ERR_STOPPED,
        .tenant_slot = slot,
        .op = r->op,
        .forwarded = c->fwdo != NULL,
    };
    g_hooks->on_req_done(g_hooks->ctx, &info);
}

static void *worker_main(void *arg)
{
    bool extra = arg != NULL; /* started while every worker waited: leaves when idle and another is free */
    tn_worker = true;
    for (;;) {
        pthread_mutex_lock(&workq.lock);
        while (!workq.head && !workq.stop && (!extra || workq.running_workers - workq.waiting_workers <= 1))
            pthread_cond_wait(&workq.cv, &workq.lock);
        if (!workq.head) {
            worker_scratch_free();
            if (--workq.running_workers == 0)
                pthread_cond_broadcast(&workq.gone_cv);
            pthread_mutex_unlock(&workq.lock);
            route_release();
            return NULL;
        }
        req *r = workq.head;
        workq.head = r->next;
        if (!workq.head)
            workq.tail = NULL;
        pthread_mutex_unlock(&workq.lock);
        int64_t began = metrics_request_begin(r->op);
        bool observe = req_observer_active();
        int64_t t0 = observe ? now_ns() : 0;
        fwd_st.on = false;
        query_stats_forget(); /* the query before this one was someone else's */
        memset(&req_acc, 0, sizeof req_acc);
        handle(r); /* even for a closed connection: the client sent it, and replies are dropped */
        metrics_request_end(r->op, began);
        uint16_t ts = auth_tenant(&r->c->auth);
        tn_count(ts, tn_group(r->op), 1);
        tsdb_query_stats st = {0};
        if (query_op(r->op) || r->op == TSDB_OP_QUERY_LATEST) {
            if (fwd_st.on)
                st = fwd_st.st; /* forwarded: the owner ran it, and its reply carried these (LAST_STATS stays here) */
            else if (req_acc.lat)
                st = req_acc.st;
            else
                tsdb_last_query_stats(&st); /* this worker ran it, or nothing did */
            tn_count(ts, TN_ROWS_DECODED, st.rows_decoded);
            tn_count(ts, TN_ROWS_STATS, st.rows_from_stats);
            tn_count(ts, TN_ROWS_MEMTABLE, st.memtable_rows);
            tn_count(ts, TN_BYTES_READ, st.bytes_read);
            tn_count(ts, TN_RESULT_ROWS, st.result_rows);
            tn_count(ts, TN_QUERY_US, (uint64_t)(st.elapsed_s * 1e6));
            if (!fwd_st.on && unav_vol != TSDB_VOL_ANY && cvol_active()) {
                uint64_t yb = req_acc.lat ? req_acc.young_bytes : eng_last_query_young_bytes();
                if (yb > 0)
                    disks_io_vol_read_bytes(unav_vol, yb); /* mmap young bytes only: keep read_ops/read_wait undiluted */
            }
        }
        if (query_op(r->op) || r->op == TSDB_OP_QUERY_LATEST) {
            pthread_mutex_lock(&r->c->lock);
            r->c->last_stats = st;
            pthread_mutex_unlock(&r->c->lock);
        }
        if (observe)
            observe_req(r, ts, &st, (uint64_t)(now_ns() - t0) / 1000);
        conn *c = r->c;
        req_free(r);
        notify(c, true);
    }
}

/* ---------------------------------------------------------- forwarding one hop (S2-2)
 * The entry node (route_decide's forward branch, fwd_entry): a request for a volume another member leads goes to that
 * leader in a FORWARD envelope (fwdreq.h) on the FWD link (writes) or the FWDQ link (reads, whose replies stream under
 * CREDIT), and its worker relays the reply as it is. fwdr_run holds the rules: the age and client checks before the
 * send, fwd_wait_ms for the send only, a written frame with no reply (link lost, fwd_reply_ms) closes the client's
 * connection without an answer (D12), never a second send (D30). The worker counts as waiting meanwhile
 * (worker_waits): forwards to a slow owner do not take every worker. The owner: the forwarding links' dispatcher
 * queues each request (fwd_on_event) for the reserved workers (--fwd-workers, growing while all of them wait), which
 * run it through handle() in a pseudo-connection (fd -1, fwdo) under the forwarded user (auth_check_as): every gate
 * after the login (route_decide, which answers MOVED on an owner and never forwards, the rights, the lease and read
 * guard, the domains, the replica refusal) is the same code as for a direct request. Its replies go back on the link
 * (fwdo_put): one REP for a write, chunks of at most FWD_CHUNK_MAX for a read (fwd_chunk waits for credit: a slow
 * reader stalls only its own query), and the last message ends with the tail (fwdreq.h: the query's statistics, so
 * LAST_STATS on the entry node needs no forward). */
#define FWD_MAX_AGE_CAP_MS 2000
static uint32_t fwd_wait_ms = 2000, fwd_max_age_ms = 1000, fwd_reply_ms = 30000;
static int fwd_base = 4; /* --fwd-workers */
static int fwd_off;      /* --forward off: requests for volumes led elsewhere get MOVED (s2e's answer), never forwarded */
/* The erasure-coded tier's settings (--ec-*, docs/config.md): parsed here, handed to the tier's attach (R8, r8f). */
struct chunksrv_ec_cfg g_ec_cfg = {.settle_grace_s = 3600, .settle_keep_s = 86400, .settle_force_s = 3600,
                                   .settle_wait_max_s = 7200, .settle_workers = ECSETTLE_WORKERS_DEFAULT,
                                   .cache_bytes = 0};
static atomic_ullong fwd_seq;
static const char *test_fwd_stall; /* TSDBD_TEST_FWD_STALL: the entry node stalls before each send while it exists */
/* TSDBD_TEST_FWD_KNOBS=DIR (test_cluster forward): while DIR/<name> exists, prestall: the entry stalls before it builds
 * a forward (after the parse: the age counts it); ownerstall: the owner stalls before it judges a forward's age;
 * badenv: the entry sends an envelope the owner cannot read; epoch: the entry stamps its copy's epoch plus one */
static const char *test_fwd_knobs;
static bool fwd_knob(const char *name)
{
    if (!test_fwd_knobs)
        return false;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/%s", test_fwd_knobs, name);
    return access(p, F_OK) == 0;
}


/* per peer: forwarded frames, bytes, and the hop latency (send to last reply byte) in buckets of 2^(i/4) us */
#define FWD_HB 96
#define FWD_STEP 1.189207115002721 /* 2^(1/4) */
static struct fwd_peer_st {
    _Atomic uint32_t peer;
    _Atomic uint64_t frames, bytes, hist[FWD_HB];
} fwd_peers[64];
static pthread_mutex_t fwd_st_mu = PTHREAD_MUTEX_INITIALIZER; /* a leaf, only when adding a new peer slot */

static void fwd_peer_note(uint32_t peer, size_t bytes, uint64_t hop_ns)
{
    double us = (double)hop_ns / 1000.0, up = FWD_STEP;
    int b = 0;
    while (b < FWD_HB - 1 && us >= up)
        b++, up *= FWD_STEP;
    size_t cap = sizeof fwd_peers / sizeof fwd_peers[0];
    for (size_t i = 0; i < cap; i++) {
        uint32_t p = atomic_load_explicit(&fwd_peers[i].peer, memory_order_acquire);
        if (p == peer) {
            atomic_fetch_add_explicit(&fwd_peers[i].frames, 1, memory_order_relaxed);
            atomic_fetch_add_explicit(&fwd_peers[i].bytes, bytes, memory_order_relaxed);
            atomic_fetch_add_explicit(&fwd_peers[i].hist[b], 1, memory_order_relaxed);
            return;
        }
        if (p == 0)
            break;
    }
    pthread_mutex_lock(&fwd_st_mu);
    for (size_t i = 0; i < cap; i++) {
        uint32_t p = atomic_load_explicit(&fwd_peers[i].peer, memory_order_relaxed);
        if (p == peer || p == 0) {
            if (p == 0)
                atomic_store_explicit(&fwd_peers[i].peer, peer, memory_order_release);
            pthread_mutex_unlock(&fwd_st_mu);
            atomic_fetch_add_explicit(&fwd_peers[i].frames, 1, memory_order_relaxed);
            atomic_fetch_add_explicit(&fwd_peers[i].bytes, bytes, memory_order_relaxed);
            atomic_fetch_add_explicit(&fwd_peers[i].hist[b], 1, memory_order_relaxed);
            return;
        }
    }
    pthread_mutex_unlock(&fwd_st_mu);
}

static double fwd_pct(const uint64_t *h, uint64_t total, double q) /* the bucket's upper end, us */
{
    if (!total)
        return 0;
    uint64_t want = (uint64_t)((double)total * q + 0.5), seen = 0;
    if (want == 0)
        want = 1;
    double up = FWD_STEP;
    for (int b = 0; b < FWD_HB; b++, up *= FWD_STEP)
        if ((seen += h[b]) >= want)
            return up;
    return 0;
}

/* STATUS and the metrics: one row per peer forwarded to. Returns how many (at most cap). */
static size_t fwd_peer_rows(struct fwd_peer_row *out, size_t cap)
{
    size_t n = 0;
    for (size_t i = 0; i < sizeof fwd_peers / sizeof fwd_peers[0] && n < cap; i++) {
        uint32_t peer = atomic_load_explicit(&fwd_peers[i].peer, memory_order_acquire);
        if (!peer)
            break;
        uint64_t frames = atomic_load_explicit(&fwd_peers[i].frames, memory_order_relaxed);
        uint64_t bytes = atomic_load_explicit(&fwd_peers[i].bytes, memory_order_relaxed);
        uint64_t hist[FWD_HB], htotal = 0;
        for (int b = 0; b < FWD_HB; b++) {
            hist[b] = atomic_load_explicit(&fwd_peers[i].hist[b], memory_order_relaxed);
            htotal += hist[b];
        }
        out[n++] = (struct fwd_peer_row){peer, frames, bytes, fwd_pct(hist, htotal, 0.50), fwd_pct(hist, htotal, 0.99)};
    }
    return n;
}

static size_t fwd_metrics_rows(metrics_fwd_peer *out, size_t cap)
{
    struct fwd_peer_row r[METRICS_FWD_PEERS_MAX];
    size_t n = fwd_peer_rows(r, cap < METRICS_FWD_PEERS_MAX ? cap : METRICS_FWD_PEERS_MAX);
    for (size_t i = 0; i < n; i++)
        out[i] = (metrics_fwd_peer){r[i].peer, r[i].frames, r[i].bytes, r[i].p50_us, r[i].p99_us};
    return n;
}

_Static_assert(METRICS_CHUNK_PEERS_MAX == CHUNKPEER_PEERS_MAX, "metrics chunk peer cap mismatch");

static size_t chunk_peer_metrics_rows(metrics_chunk_peer *out, size_t cap)
{
    if (cap > CHUNKPEER_PEERS_MAX)
        cap = CHUNKPEER_PEERS_MAX;
    struct chunkpeer_peer_stats *r = malloc(cap * sizeof *r);
    if (!r)
        return 0;
    size_t n = chunkpeer_peer_stats_get(r, cap);
    for (size_t i = 0; i < n; i++)
        out[i] = (metrics_chunk_peer){r[i].peer, r[i].reads, r[i].hedges, r[i].avoids, r[i].decoded_cells,
                                      r[i].read_avoid, r[i].p99_ms, r[i].hedge_ms};
    free(r);
    return n;
}

static void snap_metrics(metrics_snap *out)
{
    struct rsnap_stats s;
    rsnap_get_stats(&s);
    *out = (metrics_snap){s.asked, s.sent, s.received, s.refused_space, s.failed, s.busy, s.bytes_sent,
                          s.bytes_received, (double)s.last_ms / 1000, s.installed, s.refused_stale,
                          (double)s.install_ms / 1000};
}

_Static_assert(METRICS_PACE_CLASSES == PACE_CLS_MAX, "metrics pace class count mismatch");

static void pace_metrics(metrics_pace *out)
{
    struct pace_stats ps;
    pace_stats(&ps);
    out->halved = ps.halved;
    for (int d = 0; d < 2; d++) {
        out->rate_bytes_s[d] = ps.rate_bytes_s[d] == PACE_RATE_UNLIMITED ? 0 : ps.rate_bytes_s[d];
        for (int c = 0; c < METRICS_PACE_CLASSES; c++)
            out->bytes[d][c] = ps.class_bytes[d][c];
    }
}

/* R14 (r14-report, D22): cluster metric collectors registered into server/creport.h.
 * Every collector reads only lock-free or short-lock snapshots (cluster_metrics_get, cluster_copy_get,
 * chunksrv_cluster_hold, creport_repld_lag) and emits into the snapshot sink before metrics.c renders. */
extern atomic_uint_fast64_t settle_done, settle_failed, settle_abandoned; /* src/settle.c */

static bool crep_vol_held(const struct cluster_copy_vol *v, uint32_t self)
{
    if (!self)
        return false;
    for (uint32_t k = 0; k < v->nrep; k++)
        if (v->rep[k].node == self)
            return true;
    return false;
}

static void crep_raft_term(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    creport_sink_put_u64(sink, NULL, 0, cm.raft_term);
}

static void crep_raft_leader(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    creport_sink_put_u64(sink, NULL, 0, cm.raft_leader);
}

static void crep_raft_commit_lag(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    creport_sink_put_u64(sink, NULL, 0, cm.raft_commit_lag);
}

static void crep_raft_quorum(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    creport_sink_put_u64(sink, NULL, 0, cm.raft_quorum);
}

static void crep_member_state(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp)
        return;
    for (uint32_t i = 0; i < cp->nmembers; i++) {
        char idbuf[16];
        snprintf(idbuf, sizeof idbuf, "%u", (unsigned)cp->members[i].id);
        struct creport_label lbl = {"node", idbuf};
        creport_sink_put_u64(sink, &lbl, 1, cp->members[i].state);
    }
    cluster_copy_put(cp);
}

enum {
    CREP_V_ROLE = 0,
    CREP_V_EPOCH,
    CREP_V_ISR_SIZE,
    CREP_V_MIN_ISR,
    CREP_V_REPLICAS,
    CREP_V_EC_M,
    CREP_V_YOUNG_MARGIN,
    CREP_V_SETTLED_MARGIN,
    CREP_V_HEALTH,
    CREP_V_DIVERGED,
    CREP_V_LAG_POS,
    CREP_V_LAG_MS,
    CREP_V_UNAVAIL,
};

static void crep_held_vol(void *ctx, struct creport_sink *sink)
{
    int kind = (int)(intptr_t)ctx;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp || !cp->self) {
        cluster_copy_put(cp);
        return;
    }
    struct cold_hook ch = {0};
    if (kind == CREP_V_YOUNG_MARGIN || kind == CREP_V_SETTLED_MARGIN || kind == CREP_V_EC_M || kind == CREP_V_UNAVAIL)
        cold_hook_read(&ch);
    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (!crep_vol_held(v, cp->self))
            continue; /* volumes this server does not hold MUST be absent, never 0 */
        char vbuf[16];
        snprintf(vbuf, sizeof vbuf, "%u", (unsigned)v->number);
        struct creport_label vlbl = {"volume", vbuf};
        switch (kind) {
        case CREP_V_ROLE:
            creport_sink_put_i64(sink, &vlbl, 1, cluster_copy_role(v, cp->self));
            break;
        case CREP_V_EPOCH:
            creport_sink_put_u64(sink, &vlbl, 1, v->epoch);
            break;
        case CREP_V_ISR_SIZE:
            creport_sink_put_u64(sink, &vlbl, 1, v->nisr);
            break;
        case CREP_V_MIN_ISR:
            creport_sink_put_u64(sink, &vlbl, 1, v->min_isr);
            break;
        case CREP_V_REPLICAS: {
            uint32_t target_rep = 0;
            for (uint32_t k = 0; k < v->nrep; k++)
                if (!v->rep[k].learner && !v->rep[k].replaces)
                    target_rep++;
            creport_sink_put_u64(sink, &vlbl, 1, target_rep);
            break;
        }
        case CREP_V_EC_M: {
            struct margins m;
            margins_of(cp, v, ch.destroyed, ch.nd, v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]),
                       margin_mutant, &m);
            creport_sink_put_u64(sink, &vlbl, 1, m.ec_m);
            break;
        }
        case CREP_V_YOUNG_MARGIN: {
            struct margins m;
            margins_of(cp, v, ch.destroyed, ch.nd, v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]),
                       margin_mutant, &m);
            if (!m.young_na)
                creport_sink_put_i64(sink, &vlbl, 1, m.young);
            break;
        }
        case CREP_V_SETTLED_MARGIN: {
            struct margins m;
            margins_of(cp, v, ch.destroyed, ch.nd, v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]),
                       margin_mutant, &m);
            if (m.tier != MARGIN_TIER_NONE)
                creport_sink_put_i64(sink, &vlbl, 1, m.settled);
            break;
        }
        case CREP_V_HEALTH: {
            uint8_t h = CL_HEALTH_OK;
            if (cvol_vol_installing(v->number)) {
                h = CL_HEALTH_RECOVERING;
            } else if (repld_failed(v->number) || vol_diverged(v->number, NULL)) {
                h = CL_HEALTH_LOCAL_FAULT;
            } else {
                int d = dom_of(v->number);
                tsdb_domain_info di;
                if ((d >= 0 && dom.health && tsdb_health_info(dom.health, d, &di) == 0 && di.state == TSDB_DOM_DOWN) ||
                    dom_disk_state_of_vol(v->number, NULL) == TSDB_DOM_DOWN)
                    h = CL_HEALTH_DOMAIN_FAULT;
                else if (scrubd_vol_damaged(v->number))
                    h = CL_HEALTH_DAMAGED;
            }
            creport_sink_put_u64(sink, &vlbl, 1, h);
            break;
        }
        case CREP_V_DIVERGED:
            creport_sink_put_u64(sink, &vlbl, 1, vol_diverged(v->number, NULL) ? 1 : 0);
            break;
        case CREP_V_LAG_POS: {
            uint64_t pos = 0, ms = 0;
            creport_repld_lag(v->number, &pos, &ms);
            creport_sink_put_u64(sink, &vlbl, 1, pos);
            break;
        }
        case CREP_V_LAG_MS: {
            uint64_t pos = 0, ms = 0;
            creport_repld_lag(v->number, &pos, &ms);
            creport_sink_put_u64(sink, &vlbl, 1, ms);
            break;
        }
        case CREP_V_UNAVAIL: {
            const char *why = NULL;
            if (vol_diverged(v->number, NULL)) {
                why = why_name(TSDB_WHY_DIVERGED);
            } else if (cvol_no_owner(v->number)) {
                why = why_name(TSDB_WHY_NO_OWNER);
            } else {
                struct margins m;
                margins_of(cp, v, ch.destroyed, ch.nd,
                           v->number < TSDB_VOL_ANY && atomic_load(&vol_corrupt[v->number]), margin_mutant, &m);
                if (m.tier == MARGIN_TIER_LOST)
                    why = why_name(TSDB_WHY_LOST);
                else if (m.tier == MARGIN_TIER_UNAVAILABLE)
                    why = why_name(TSDB_WHY_UNREACHABLE);
                else if (repld_failed(v->number))
                    why = why_name(TSDB_WHY_STUCK);
                else {
                    int cw = cvol_why(v->number);
                    if (cw >= 0 && cw != TSDB_WHY_FENCED)
                        why = why_name((unsigned)cw);
                    else if (repld_leading(v->number, NULL) == 1 && repld_isr_short(v->number))
                        why = why_name(TSDB_WHY_UNREACHABLE);
                    else {
                        int d = dom_of(v->number);
                        tsdb_domain_info di;
                        if (d >= 0 && dom.health && tsdb_health_info(dom.health, d, &di) == 0 &&
                            di.state == TSDB_DOM_DOWN)
                            why = why_name(TSDB_WHY_NFS_DOWN);
                    }
                }
            }
            if (why) {
                struct creport_label lbl[2] = {{"volume", vbuf}, {"why", why}};
                creport_sink_put_u64(sink, lbl, 2, 1);
            }
            break;
        }
        default: break;
        }
    }
    cluster_copy_put(cp);
}

static void crep_chunk_store_state(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct chunksrv *cs = chunksrv_cluster_hold();
    if (!cs)
        return;
    chunk_backend *be = chunksrv_backend(cs);
    if (be) {
        int ns = chunk_be_nstores(be);
        for (int i = 0; i < ns; i++) {
            int st = chunk_be_store_state(be, i);
            if (st < 0)
                continue;
            char sbuf[16];
            snprintf(sbuf, sizeof sbuf, "%d", i);
            struct creport_label lbl = {"store", sbuf};
            creport_sink_put_i64(sink, &lbl, 1, st);
        }
    }
    chunksrv_cluster_release();
}

static void crep_out_guard_passed(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    creport_sink_put_u64(sink, NULL, 0, cluster_out_guard_passed());
}

static void crep_transfers(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    static const char *const ev[10] = {"started", "done",          "timed_out", "cancelled", "fallback",
                                       "balance", "drain_timed_out", "blind",   "ready",     "cuts"};
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    repld_transfer_counts(cm.tr);
    for (int i = 0; i < 10; i++) {
        struct creport_label lbl = {"event", ev[i]};
        creport_sink_put_u64(sink, &lbl, 1, cm.tr[i]);
    }
}

static void crep_moves(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct cluster_metrics_snap cm;
    cluster_metrics_get(&cm);
    struct creport_label l0 = {"event", "started"};
    struct creport_label l1 = {"event", "done"};
    struct creport_label l2 = {"event", "cancelled"};
    creport_sink_put_u64(sink, &l0, 1, cm.tr[CL_TR_MV_STARTED]);
    creport_sink_put_u64(sink, &l1, 1, cm.tr[CL_TR_MV_DONE]);
    creport_sink_put_u64(sink, &l2, 1, cm.tr[CL_TR_MV_CANCELLED]);
}

static void crep_settles(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct creport_label l0 = {"result", "done"};
    struct creport_label l1 = {"result", "failed"};
    struct creport_label l2 = {"result", "abandoned"};
    creport_sink_put_u64(sink, &l0, 1, atomic_load_explicit(&settle_done, memory_order_relaxed));
    creport_sink_put_u64(sink, &l1, 1, atomic_load_explicit(&settle_failed, memory_order_relaxed));
    creport_sink_put_u64(sink, &l2, 1, atomic_load_explicit(&settle_abandoned, memory_order_relaxed));
}

/* R14 (r14-progress, D23): lock-safe local progress collection for HBS_PROGRESS and progress Prometheus metrics.
 * Never takes db->lock or t->lock: reads only lock-free cluster_copy_get() and leaf-locked caches/getters
 * (snapinst, rsnap, sfill, settle backlog cache, scrub hooks), so it is safe on the cluster heartbeat thread. */
static uint64_t crep_wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull;
}

static void crep_fill_vol_progress(uint32_t vol, const struct snapinst_progress *sp, uint32_t nsp,
                                   const struct rsnap_progress *rp, uint32_t nrp, const struct sfill_progress *fp,
                                   uint32_t nfp, uint64_t now_wall, int zero_tot, struct creport_vol_progress *out)
{
    struct creport_vol_progress ent = {.volume = vol};
    int found_reb = 0;
    /* Check snapinst BEFORE rsnap so an active install's live verification progress overrides rsnap's episode state,
     * while preserving the transfer episode's started_ms when rsnap is still tracking it. */
    for (uint32_t k = 0; k < nsp; k++) {
        if (sp[k].volume == vol) {
            ent.role = CREPORT_REBUILD_SNAP_DST;
            ent.bytes_done = sp[k].bytes_done;
            ent.bytes_total = zero_tot ? 0 : sp[k].bytes_total;
            ent.started_ms = sp[k].started_ms;
            for (uint32_t j = 0; j < nrp; j++) {
                if (rp[j].volume == vol && rp[j].started_ms > 0) {
                    ent.started_ms = rp[j].started_ms;
                    break;
                }
            }
            ent.last_progress_ms = sp[k].last_progress_ms;
            found_reb = 1;
            break;
        }
    }
    if (!found_reb) {
        for (uint32_t k = 0; k < nrp; k++) {
            if (rp[k].volume == vol) {
                ent.role = rp[k].role == 1 ? CREPORT_REBUILD_SNAP_SRC : CREPORT_REBUILD_SNAP_DST;
                ent.bytes_done = rp[k].bytes_done;
                ent.bytes_total = zero_tot ? 0 : rp[k].bytes_total;
                ent.started_ms = rp[k].started_ms;
                ent.last_progress_ms = rp[k].last_progress_ms;
                found_reb = 1;
                break;
            }
        }
    }
    if (!found_reb) {
        for (uint32_t k = 0; k < nfp; k++) {
            if (fp[k].volume != vol)
                continue;
            if (!found_reb) {
                ent.role = CREPORT_REBUILD_FILL;
                ent.started_ms = fp[k].started_ms;
                ent.last_progress_ms = fp[k].last_progress_ms;
                found_reb = 1;
            } else {
                if (fp[k].started_ms < ent.started_ms)
                    ent.started_ms = fp[k].started_ms;
                if (fp[k].last_progress_ms < ent.last_progress_ms)
                    ent.last_progress_ms = fp[k].last_progress_ms;
            }
            ent.bytes_done += fp[k].bytes_done;
            if (!zero_tot)
                ent.bytes_total += fp[k].bytes_total;
        }
    }
    ecpolicy_cluster_backlog_get(vol, &ent.settle_keys_waiting, &ent.settle_oldest_wait_s);
    ent.young_scrub_age_s = creport_progress_query_young_scrub(vol);
    ent.stalled = creport_progress_is_stalled(ent.role, now_wall, ent.last_progress_ms, 0, 0);
    *out = ent;
}

static uint32_t crep_progress_vols(void *arg, struct creport_vol_progress *out, uint32_t cap)
{
    (void)arg;
    if (!out || cap == 0)
        return 0;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp || !cp->self) {
        cluster_copy_put(cp);
        return 0;
    }

    struct snapinst_progress sp[32];
    struct rsnap_progress *rp = calloc(CLUSTER_REPORT_VOLS, sizeof *rp);
    struct sfill_progress *fp = calloc(CLUSTER_REPORT_VOLS, sizeof *fp);
    uint32_t nsp = snapinst_get_progress(sp, 32);
    uint32_t nrp = rp ? rsnap_get_progress(rp, CLUSTER_REPORT_VOLS) : 0;
    uint32_t nfp = fp ? sfill_cluster_progress(fp, CLUSTER_REPORT_VOLS) : 0;
    uint64_t now_wall = crep_wall_ms();
    uint32_t n = 0;

    for (uint32_t i = 0; i < cp->nvolumes && n < cap; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (!crep_vol_held(v, cp->self))
            continue;
        struct creport_vol_progress ent;
        crep_fill_vol_progress(v->number, sp, nsp, rp, nrp, fp, nfp, now_wall, 0, &ent);
        /* Omit idle held volumes from HBS_PROGRESS heartbeats. */
        if (ent.role == CREPORT_REBUILD_NONE && ent.settle_keys_waiting == 0 && ent.young_scrub_age_s == 0)
            continue;
        out[n++] = ent;
    }

    /* Also include active stripe-fill jobs for volumes whose log this server does not hold. */
    for (uint32_t k = 0; k < nfp && n < cap; k++) {
        uint32_t vol = fp[k].volume;
        int seen = 0;
        for (uint32_t idx = 0; idx < n; idx++) {
            if (out[idx].volume == vol) {
                seen = 1;
                break;
            }
        }
        if (seen)
            continue;
        struct creport_vol_progress ent;
        crep_fill_vol_progress(vol, sp, nsp, rp, nrp, fp, nfp, now_wall, 0, &ent);
        out[n++] = ent;
    }

    free(rp);
    free(fp);
    cluster_copy_put(cp);
    return n;
}

static uint32_t crep_progress_stores(void *arg, struct creport_store_progress *out, uint32_t cap)
{
    (void)arg;
    if (!out || cap == 0)
        return 0;
    struct chunksrv *cs = chunksrv_cluster_hold();
    if (!cs)
        return 0;
    uint32_t n = 0;
    chunk_backend *be = chunksrv_backend(cs);
    if (be) {
        int ns = chunk_be_nstores(be);
        for (int i = 0; i < ns && n < cap; i++) {
            uint64_t scrub_age = 0, drain_left = 0;
            creport_progress_query_store_extra((uint32_t)i, &scrub_age, &drain_left);
            if (scrub_age == 0 && drain_left == 0)
                continue;
            out[n++] = (struct creport_store_progress){
                .store = (uint32_t)i,
                .scrub_age_s = scrub_age,
                .drain_bytes_left = drain_left,
            };
        }
    }
    chunksrv_cluster_release();
    return n;
}

enum {
    CREP_P_BYTES_DONE = 0,
    CREP_P_BYTES_TOTAL,
    CREP_P_STALLED,
    CREP_P_SETTLE_KEYS,
    CREP_P_SETTLE_OLDEST,
};

static void crep_emit_progress_sample(int kind, const struct creport_vol_progress *vp, struct creport_sink *sink)
{
    char vbuf[16];
    snprintf(vbuf, sizeof vbuf, "%u", (unsigned)vp->volume);
    struct creport_label vlbl = {"volume", vbuf};
    switch (kind) {
    case CREP_P_BYTES_DONE:
        creport_sink_put_u64(sink, &vlbl, 1, vp->bytes_done);
        break;
    case CREP_P_BYTES_TOTAL:
        creport_sink_put_u64(sink, &vlbl, 1, vp->bytes_total);
        break;
    case CREP_P_STALLED:
        creport_sink_put_u64(sink, &vlbl, 1, vp->stalled);
        break;
    case CREP_P_SETTLE_KEYS:
        creport_sink_put_u64(sink, &vlbl, 1, vp->settle_keys_waiting);
        break;
    case CREP_P_SETTLE_OLDEST:
        creport_sink_put_u64(sink, &vlbl, 1, vp->settle_oldest_wait_s);
        break;
    default: break;
    }
}

static void crep_progress_metric(void *ctx, struct creport_sink *sink)
{
    int kind = (int)(intptr_t)ctx;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp || !cp->self) {
        cluster_copy_put(cp);
        return;
    }
    struct snapinst_progress sp[32];
    struct rsnap_progress *rp = calloc(CLUSTER_REPORT_VOLS, sizeof *rp);
    struct sfill_progress *fp = calloc(CLUSTER_REPORT_VOLS, sizeof *fp);
    uint32_t nsp = snapinst_get_progress(sp, 32);
    uint32_t nrp = rp ? rsnap_get_progress(rp, CLUSTER_REPORT_VOLS) : 0;
    uint32_t nfp = fp ? sfill_cluster_progress(fp, CLUSTER_REPORT_VOLS) : 0;
    uint64_t now_wall = crep_wall_ms();
    int zero_tot = creport_progress_zero_total();

    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (!crep_vol_held(v, cp->self))
            continue;
        struct creport_vol_progress ent;
        crep_fill_vol_progress(v->number, sp, nsp, rp, nrp, fp, nfp, now_wall, zero_tot, &ent);
        crep_emit_progress_sample(kind, &ent, sink);
    }

    /* Emit active stripe-fill volumes not held in the log replica set (deduplicated per volume). */
    for (uint32_t k = 0; k < nfp; k++) {
        uint32_t vol = fp[k].volume;
        int dup = 0;
        for (uint32_t p = 0; p < k; p++) {
            if (fp[p].volume == vol) {
                dup = 1;
                break;
            }
        }
        if (dup)
            continue;
        const struct cluster_copy_vol *cv = cluster_copy_vol(cp, vol);
        if (cv && crep_vol_held(cv, cp->self))
            continue;
        struct creport_vol_progress ent;
        crep_fill_vol_progress(vol, sp, nsp, rp, nrp, fp, nfp, now_wall, zero_tot, &ent);
        crep_emit_progress_sample(kind, &ent, sink);
    }

    free(rp);
    free(fp);
    cluster_copy_put(cp);
}

static void crep_node_full(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    int nf = cluster_fill_override_active() ? cluster_self_full() : (cluster_self_full() || disks_any_full());
    creport_sink_put_u64(sink, NULL, 0, nf ? 1u : 0u);
}

static void crep_vol_full(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp || !cp->self) {
        cluster_copy_put(cp);
        return;
    }
    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (!crep_vol_held(v, cp->self))
            continue;
        char vbuf[16];
        snprintf(vbuf, sizeof vbuf, "%u", (unsigned)v->number);
        struct creport_label vlbl = {"volume", vbuf};
        creport_sink_put_u64(sink, &vlbl, 1, repld_vol_full(v->number) ? 1u : 0u);
    }
    cluster_copy_put(cp);
}

static void crep_full_refusals(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp || !cp->self) {
        cluster_copy_put(cp);
        return;
    }
    for (uint32_t i = 0; i < cp->nvolumes; i++) {
        const struct cluster_copy_vol *v = &cp->volumes[i];
        if (!crep_vol_held(v, cp->self))
            continue;
        char vbuf[16];
        snprintf(vbuf, sizeof vbuf, "%u", (unsigned)v->number);
        struct creport_label vlbl = {"volume", vbuf};
        creport_sink_put_u64(sink, &vlbl, 1, repld_full_refusals(v->number));
    }
    cluster_copy_put(cp);
}

static void crep_builds_mixed_seconds(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    creport_sink_put(sink, NULL, 0, cluster_builds_mixed_seconds());
}

static void crep_peer_clock_offset(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    struct cluster_peer_clock rows[256];
    size_t n = cluster_peer_clock_offsets(rows, sizeof rows / sizeof rows[0]);
    for (size_t i = 0; i < n; i++) {
        char pbuf[16];
        snprintf(pbuf, sizeof pbuf, "%u", (unsigned)rows[i].peer);
        struct creport_label lbl = {"peer", pbuf};
        creport_sink_put(sink, &lbl, 1, (double)rows[i].offset_ns * 1e-9);
    }
}

static void crep_backup_last_complete(void *arg, struct creport_sink *sink)
{
    (void)arg;
    struct cbackup_metrics bm;
    cbackup_metrics_get(&bm);
    creport_sink_put_u64(sink, NULL, 0, bm.last_complete_seconds);
}

static void crep_backup_bytes(void *arg, struct creport_sink *sink)
{
    (void)arg;
    struct cbackup_metrics bm;
    cbackup_metrics_get(&bm);
    creport_sink_put_u64(sink, NULL, 0, bm.bytes_total);
}

static void crep_backup_vols_failed(void *arg, struct creport_sink *sink)
{
    (void)arg;
    struct cbackup_metrics bm;
    cbackup_metrics_get(&bm);
    creport_sink_put_u64(sink, NULL, 0, bm.volumes_failed_total);
}

static void register_cluster_metrics(void)
{
    creport_progress_set_providers(crep_progress_vols, NULL, crep_progress_stores, NULL);
    creport_metric_collector("tsdb_cluster_raft_term", CREPORT_GAUGE, "Current metadata Raft term known to this server.",
                             crep_raft_term, NULL);
    creport_metric_collector("tsdb_cluster_raft_leader", CREPORT_GAUGE,
                             "1 while this server is the metadata Raft leader, else 0.", crep_raft_leader, NULL);
    creport_metric_collector("tsdb_cluster_raft_commit_lag", CREPORT_GAUGE,
                             "Metadata Raft entries committed ahead of this server's applied index.",
                             crep_raft_commit_lag, NULL);
    creport_metric_collector("tsdb_cluster_raft_quorum", CREPORT_GAUGE,
                             "1 while metadata Raft quorum holds from this server's view, else 0.", crep_raft_quorum,
                             NULL);
    creport_metric_collector("tsdb_cluster_member_state", CREPORT_GAUGE,
                             "Cluster member state in the metadata copy: 0 up, 1 down, 2 draining, 3 out, 4 destroyed.",
                             crep_member_state, NULL);
    creport_metric_collector("tsdb_cluster_volume_role", CREPORT_GAUGE,
                             "Role of this server for a volume it holds: 1 owner (leader), 2 standby (in ISR), 3 follower.",
                             crep_held_vol, (void *)(intptr_t)CREP_V_ROLE);
    creport_metric_collector("tsdb_cluster_volume_epoch", CREPORT_GAUGE,
                             "Current leadership epoch of a volume this server holds.", crep_held_vol,
                             (void *)(intptr_t)CREP_V_EPOCH);
    creport_metric_collector("tsdb_cluster_volume_isr_size", CREPORT_GAUGE,
                             "Current in-sync replica count of a volume this server holds.", crep_held_vol,
                             (void *)(intptr_t)CREP_V_ISR_SIZE);
    creport_metric_collector("tsdb_cluster_volume_min_isr", CREPORT_GAUGE,
                             "Configured min_isr of a volume this server holds.", crep_held_vol,
                             (void *)(intptr_t)CREP_V_MIN_ISR);
    creport_metric_collector("tsdb_cluster_volume_replicas", CREPORT_GAUGE,
                             "Target log replica count (excluding learners and move replacements) of a volume this server holds.",
                             crep_held_vol, (void *)(intptr_t)CREP_V_REPLICAS);
    creport_metric_collector("tsdb_cluster_volume_ec_m", CREPORT_GAUGE,
                             "Minimum active erasure-coding parity count m of a volume this server holds (0 when no EC geometry is active).",
                             crep_held_vol, (void *)(intptr_t)CREP_V_EC_M);
    creport_metric_collector("tsdb_cluster_peer_clock_offset_seconds", CREPORT_GAUGE,
                             "Estimated wall-clock offset of peer minus local clock in seconds (min-RTT sample over 60 s).",
                             crep_peer_clock_offset, NULL);
    creport_metric_collector("tsdb_cluster_volume_young_margin", CREPORT_GAUGE,
                             "Young-tier fault-tolerance margin (ISR size minus 1) of a volume this server holds.",
                             crep_held_vol, (void *)(intptr_t)CREP_V_YOUNG_MARGIN);
    creport_metric_collector("tsdb_cluster_volume_settled_margin", CREPORT_GAUGE,
                             "Settled-tier fault-tolerance margin (present stripe positions minus k) of an EC volume this server holds.",
                             crep_held_vol, (void *)(intptr_t)CREP_V_SETTLED_MARGIN);
    creport_metric_collector("tsdb_cluster_volume_health", CREPORT_GAUGE,
                             "Local health of a volume this server holds: 0 ok, 1 local_fault, 2 domain_fault, 3 damaged.",
                             crep_held_vol, (void *)(intptr_t)CREP_V_HEALTH);
    creport_metric_collector("tsdb_cluster_volume_diverged", CREPORT_GAUGE,
                             "1 while a volume this server holds is DIVERGED, else 0.", crep_held_vol,
                             (void *)(intptr_t)CREP_V_DIVERGED);
    creport_metric_collector("tsdb_cluster_volume_lag_positions", CREPORT_GAUGE,
                             "Replication lag in log positions of a volume this server holds.", crep_held_vol,
                             (void *)(intptr_t)CREP_V_LAG_POS);
    creport_metric_collector("tsdb_cluster_volume_lag_ms", CREPORT_GAUGE,
                             "Replication lag in milliseconds of a volume this server holds.", crep_held_vol,
                             (void *)(intptr_t)CREP_V_LAG_MS);
    creport_metric_collector("tsdb_cluster_volume_unavailable", CREPORT_GAUGE,
                             "1 while a volume this server holds is unavailable, labelled by reason (why).",
                             crep_held_vol, (void *)(intptr_t)CREP_V_UNAVAIL);
    creport_metric_collector("tsdb_chunk_store_state", CREPORT_GAUGE,
                             "Local chunk store state: 0 up, 1 missing, 2 other_id, 3 damaged, 4 ioerr, 5 replacing.",
                             crep_chunk_store_state, NULL);
    creport_metric_collector("tsdb_cluster_out_guard_passed_total", CREPORT_COUNTER,
                             "Times automatic member OUT proceeded past the mass-OUT guard bound.",
                             crep_out_guard_passed, NULL);
    creport_metric_collector("tsdb_cluster_transfers_total", CREPORT_COUNTER,
                             "Planned leadership transfer events since process start.", crep_transfers, NULL);
    creport_metric_collector("tsdb_cluster_moves_total", CREPORT_COUNTER,
                             "Replica move lifecycle events since process start (on the Raft leader).", crep_moves,
                             NULL);
    creport_metric_collector("tsdb_cluster_settles_total", CREPORT_COUNTER,
                             "EC part settle outcomes since process start (done, failed, abandoned).", crep_settles,
                             NULL);
    creport_metric_collector("tsdb_cluster_rebuild_bytes_done", CREPORT_GAUGE,
                             "Bytes completed so far by an active snapshot or stripe rebuild for a volume this server holds.",
                             crep_progress_metric, (void *)(intptr_t)CREP_P_BYTES_DONE);
    creport_metric_collector("tsdb_cluster_rebuild_bytes_total", CREPORT_GAUGE,
                             "Total bytes expected by an active snapshot or stripe rebuild for a volume this server holds.",
                             crep_progress_metric, (void *)(intptr_t)CREP_P_BYTES_TOTAL);
    creport_metric_collector("tsdb_cluster_rebuild_stalled", CREPORT_GAUGE,
                             "1 while an active snapshot or stripe rebuild for a held volume has made no progress for 15 minutes, else 0.",
                             crep_progress_metric, (void *)(intptr_t)CREP_P_STALLED);
    creport_metric_collector("tsdb_settle_backlog_keys", CREPORT_GAUGE,
                             "Partition keys currently due to settle and waiting on this server for a held volume.",
                             crep_progress_metric, (void *)(intptr_t)CREP_P_SETTLE_KEYS);
    creport_metric_collector("tsdb_settle_backlog_oldest_seconds", CREPORT_GAUGE,
                             "Seconds the oldest waiting partition key has waited past settle eligibility on this server.",
                             crep_progress_metric, (void *)(intptr_t)CREP_P_SETTLE_OLDEST);
    creport_metric_collector("tsdb_cluster_node_full", CREPORT_GAUGE,
                             "1 while this server is in FULL backpressure state (fill_pct >= young_high_pct), else 0.",
                             crep_node_full, NULL);
    creport_metric_collector("tsdb_volume_full", CREPORT_GAUGE,
                             "1 while this held volume is FULL (>= young_high_pct, refusing inserts with WHY_FULL), else 0.",
                             crep_vol_full, NULL);
    creport_metric_collector("tsdb_cluster_full_refusals_total", CREPORT_COUNTER,
                             "Write requests refused with UNAVAILABLE FULL for a volume this server holds since process start.",
                             crep_full_refusals, NULL);
    creport_metric_collector("tsdb_cluster_builds_mixed_seconds", CREPORT_GAUGE,
                             "Seconds UP cluster members have reported mixed build strings via HBS_BUILD (0 when homogeneous).",
                             crep_builds_mixed_seconds, NULL);
    creport_metric_collector("tsdb_cluster_backup_last_complete_seconds", CREPORT_GAUGE,
                             "Unix timestamp in seconds of the last complete cluster backup (0 if none).",
                             crep_backup_last_complete, NULL);
    creport_metric_collector("tsdb_cluster_backup_bytes_total", CREPORT_COUNTER,
                             "Total physical backup bytes copied across completed volumes on the Raft leader since process start.",
                             crep_backup_bytes, NULL);
    creport_metric_collector("tsdb_cluster_backup_volumes_failed_total", CREPORT_COUNTER,
                             "Volume backup attempts failed or timed out on the Raft leader since process start.",
                             crep_backup_vols_failed, NULL);
}

static void fwd_close_client(conn *c) /* an outcome nobody knows (D12): the client learns it from the closed connection */
{
    atomic_store(&c->closing, true);
    shutdown(c->fd, SHUT_RDWR);
}

static void fwd_unav(conn *c, req *r, uint32_t v, uint8_t why, uint32_t ms)
{
    rmv.on = true;
    rmv.u = (tsdb_unavail){.vol = (uint16_t)v, .reason = why, .retry_after_ms = unav_jitter(ms)};
    reply_error(c, r->id, r->op, TSDB_ERR_UNAVAILABLE);
    rmv.on = false;
}

/* the entry node's world for fwdr_run */
struct fwd_ectx {
    conn *c;
    struct fwd *f;
};
static int64_t fe_now(void *a) { (void)a; return now_ns(); }
static void fe_sleep(void *a, int ms)
{
    (void)a;
    struct timespec d = {ms / 1000, (long)(ms % 1000) * 1000000};
    nanosleep(&d, NULL);
}
static void fe_waits(void *a, int delta)
{
    (void)a;
    if (fwdx_mutant != FWM_NOWAIT)
        worker_waits(delta);
}
static void fe_stall(void *a)
{
    (void)a;
    while (test_fwd_stall && access(test_fwd_stall, F_OK) == 0)
        fe_sleep(NULL, 10);
}
static bool fe_gone(void *a)
{
    conn *c = ((struct fwd_ectx *)a)->c;
    if (fwdx_mutant == FWM_GONE)
        return false;
    if (atomic_load_explicit(&c->closing, memory_order_acquire) ||
        atomic_load_explicit(&c->peer_eof, memory_order_acquire))
        return true;
    if (atomic_load_explicit(&c->recv_armed, memory_order_acquire))
        return false;
    /* recv is paused/parked (e.g. PIPE_CAP, MULTI_QUEUED, memory budget): check the socket directly */
    struct pollfd pf = {.fd = c->fd, .events = POLLRDHUP};
    return poll(&pf, 1, 0) > 0 && (pf.revents & (POLLRDHUP | POLLHUP | POLLERR | POLLNVAL));
}
static int fe_send(void *a, uint32_t peer, int kind, const void *p, size_t n, uint64_t id, uint64_t dl)
{
    struct fwd_msg m = {.kind = kind, .p = p, .n = n};
    return fwd_send(((struct fwd_ectx *)a)->f, peer, &m, id, dl);
}
static int fe_sendv(void *a, uint32_t peer, int kind, const void *hdr, size_t hn, const void *p, size_t n, uint64_t id,
                    uint64_t dl)
{
    return fwd_sendv(((struct fwd_ectx *)a)->f, peer, kind, hdr, hn, p, n, id, dl);
}
static int fe_cancel(void *a, uint32_t peer, uint64_t id) { return fwd_cancel(((struct fwd_ectx *)a)->f, peer, id); }
static int fe_credit(void *a, uint32_t peer, uint64_t id, uint32_t k)
{
    return fwd_credit(((struct fwd_ectx *)a)->f, peer, id, k);
}
static bool fe_relay(void *a, const uint8_t *p, size_t n)
{
    struct iovec v = {(void *)p, n};
    return out_put(((struct fwd_ectx *)a)->c, &v, 1);
}

/* route_decide's forward branch: 1 when the request was answered here (forwarded and relayed, or refused), 0 to answer
 * it with route_moved (no leader UP that another member is, no forwarding links, a frame above the link's size). */
static int fwd_entry(req *r, uint32_t v)
{
    struct fwd *f = fwd_cluster();
    const struct cluster_copy *cp = route_copy();
    uint32_t node = 0;
    uint64_t epoch = 0;
    if (fwd_off || !f || !fwd_tab || cluster_copy_vol_owner(cp, v, &node, &epoch, NULL, 0) != 1 ||
        epoch >= META_EPOCH_LIMIT)
        return 0;
    conn *c = r->c;
    size_t n = FWDR_ENV + FWDR_INNER + r->len;
    if (n > FWD_MSG_MAX || auth_is_ext(&c->auth))
        return 0; /* MOVED: the client goes to the leader itself (ext uids are local to entry) */
    while (fwd_knob("prestall"))
        fe_sleep(NULL, 10);
    if (fwd_knob("epoch"))
        epoch++;
    uint8_t env[FWDR_ENV + FWDR_INNER];
    uint32_t uid = auth_uid(&c->auth);
    struct fwdr_env e = {.epoch = (uint32_t)epoch, .hops = 1,
                         .flags = (uint16_t)((uid ? FWDR_F_USER : 0) | (c->has_session ? FWDR_F_SESSION : 0)),
                         .origin = cp->self, .uid = uid, .proto = atomic_load(&c->proto),
                         .vol = (uint16_t)v, .users_applied = auth_users_applied(), .id = r->id, .op = r->op};
    if (c->has_session)
        memcpy(e.session, c->session, TSDB_SESSION_LEN);
    fwdr_env_encode(env, &e);
    if (fwd_knob("badenv"))
        env[0] ^= 0xff; /* another magic */
    bool rd = !(auth_ops[r->op].need & R_MUTATE);
    if (fwd_knob("opkind"))
        rd = !rd; /* as a flipped op would arrive: the owner must refuse it on this link */
    uint32_t c0 = fwd_credit0(f);
    struct fwdr_req q = {.peer = node, .kind = rd ? PL_KIND_FWDQ : PL_KIND_FWD, .msg = env, .n = sizeof env,
                         .payload = r->payload, .payload_len = r->len, .credit_batch = c0 >= 2 ? c0 / 2 : 1,
                         .frame_id = atomic_fetch_add(&fwd_seq, 1) + 1,
                         .arrival_ns = fwdx_mutant == FWM_ARRIVAL ? now_ns() : r->t_arr,
                         .max_age_ms = fwd_max_age_ms, .wait_ms = fwd_wait_ms, .reply_ms = fwd_reply_ms,
                         .mut_noage = fwdx_mutant == FWM_OLDFRAME, .mut_retry = fwdx_mutant == FWM_RETRY,
                         .mut_unavonbreak = fwdx_mutant == FWM_UNAVONBREAK};
    struct fwd_ectx x = {c, f};
    struct fwdr_ops o = {.arg = &x, .now_ns = fe_now, .sleep_ms = fe_sleep, .waits = fe_waits,
                         .stall = test_fwd_stall ? fe_stall : NULL, .client_gone = fe_gone, .send = fe_send,
                         .sendv = fe_sendv, .cancel = fe_cancel, .credit = fe_credit, .relay = fe_relay};
    struct fwdr_tail tl;
    uint64_t hop = 0;
    atomic_fetch_add(&fwd_inflight, 1);
    int res = fwdr_run(&o, fwd_tab, &q, &tl, &hop);
    atomic_fetch_sub(&fwd_inflight, 1);
    switch (res) {
    case FWDR_DONE:
        fwd_peer_note(node, n, hop);
        if (tl.flags & FWDR_T_STATS) {
            fwd_st.on = true;
            fwd_st.st = tl.st;
        }
        req_acc.status = tl.flags & FWDR_T_CLOSE ? TSDB_ERR_INDETERMINATE : FWDR_T_STATUS_OF(tl.flags);
        if (tl.flags & FWDR_T_NOBODY && req_acc.status)
            tn_error(c, req_acc.status, false);
        if (req_acc.status == 0 && r->len >= 4 &&
            (r->op == TSDB_OP_INSERT || r->op == TSDB_OP_INSERT_VALUES || r->op == TSDB_OP_REPLACE_RANGE))
            memcpy(&req_acc.rows, r->payload, 4); /* for the event: the owner checked them, and counted them */
        if ((tl.flags & FWDR_T_CLOSE) && fwdx_mutant != FWM_TAILCLOSE)
            fwd_close_client(c);
        break;
    case FWDR_TOOBIG:
        return 0;
    case FWDR_OLD: /* never sent: not applied (definite); the client retries */
        fwd_unav(c, r, v, TSDB_WHY_UNREACHABLE, 200);
        break;
    case FWDR_UNREACH: /* no byte reached the owner: definite */
        fwd_unav(c, r, v, TSDB_WHY_UNREACHABLE, 1000);
        break;
    case FWDR_GONE: /* nobody to answer */
        break;
    default: /* FWDR_INDET */
        req_acc.status = TSDB_ERR_INDETERMINATE;
        fwd_close_client(c);
    }
    return 1;
}

/* Sink relay for status-only forwards (SET_RETENTION_ALL): discards any reply payload body. */
static bool fe_sink_relay(void *arg, const uint8_t *p, size_t n)
{
    (void)arg;
    (void)p;
    (void)n;
    return true;
}

/* Synchronous status-only forward for multi-volume server fan-out (SET_RETENTION_ALL). */
static int fwd_sync_status(conn *c, req *r, uint32_t v, uint8_t op, const uint8_t *payload, size_t len)
{
    struct fwd *f = fwd_cluster();
    const struct cluster_copy *cp = route_copy();
    uint32_t node = 0;
    uint64_t epoch = 0;
    if (fwd_off || !f || !fwd_tab || cluster_copy_vol_owner(cp, v, &node, &epoch, NULL, 0) != 1 ||
        epoch >= META_EPOCH_LIMIT || auth_is_ext(&c->auth))
        return TSDB_ERR_UNAVAILABLE;
    size_t n = FWDR_ENV + FWDR_INNER + len;
    if (n > FWD_MSG_MAX)
        return TSDB_ERR_INVALID;
    uint8_t env[FWDR_ENV + FWDR_INNER];
    uint32_t uid = auth_uid(&c->auth);
    struct fwdr_env e = {.epoch = (uint32_t)epoch, .hops = 1,
                         .flags = (uint16_t)((uid ? FWDR_F_USER : 0) | (c->has_session ? FWDR_F_SESSION : 0)),
                         .origin = cp->self, .uid = uid, .proto = atomic_load(&c->proto),
                         .vol = (uint16_t)v, .users_applied = auth_users_applied(), .id = r->id, .op = op};
    if (c->has_session)
        memcpy(e.session, c->session, TSDB_SESSION_LEN);
    fwdr_env_encode(env, &e);
    bool rd = !(auth_ops[op].need & R_MUTATE);
    uint32_t c0 = fwd_credit0(f);
    struct fwdr_req q = {.peer = node, .kind = rd ? PL_KIND_FWDQ : PL_KIND_FWD, .msg = env, .n = sizeof env,
                         .payload = payload, .payload_len = len, .credit_batch = c0 >= 2 ? c0 / 2 : 1,
                         .frame_id = atomic_fetch_add(&fwd_seq, 1) + 1,
                         .arrival_ns = r->t_arr,
                         .max_age_ms = fwd_max_age_ms, .wait_ms = fwd_wait_ms, .reply_ms = fwd_reply_ms};
    struct fwd_ectx x = {c, f};
    struct fwdr_ops o = {.arg = &x, .now_ns = fe_now, .sleep_ms = fe_sleep, .waits = fe_waits,
                         .stall = test_fwd_stall ? fe_stall : NULL, .client_gone = fe_gone, .send = fe_send,
                         .sendv = fe_sendv, .cancel = fe_cancel, .credit = fe_credit, .relay = fe_sink_relay};
    struct fwdr_tail tl;
    uint64_t hop = 0;
    atomic_fetch_add(&fwd_inflight, 1);
    int res = fwdr_run(&o, fwd_tab, &q, &tl, &hop);
    atomic_fetch_sub(&fwd_inflight, 1);
    switch (res) {
    case FWDR_DONE:
        fwd_peer_note(node, n, hop);
        if (tl.flags & FWDR_T_CLOSE)
            return TSDB_ERR_INDETERMINATE;
        return FWDR_T_STATUS_OF(tl.flags);
    case FWDR_OLD:
    case FWDR_UNREACH:
        return TSDB_ERR_UNAVAILABLE;
    case FWDR_GONE:
        return TSDB_ERR_STOPPED;
    default:
        return TSDB_ERR_INDETERMINATE;
    }
}

/* Relay callback that captures forwarded reply body bytes (P6: LOSSY_RULE_LIST fan-out). */
struct fwd_cap_ctx {
    conn *c;
    struct fwd *f;
    uint8_t *buf;
    size_t len, cap;
    bool oom;
};

static bool fe_cap_relay(void *arg, const uint8_t *p, size_t n)
{
    struct fwd_cap_ctx *x = arg;
    if (n == 0)
        return true;
    if (x->oom)
        return false;
    if (x->len + n > x->cap) {
        size_t nc = x->cap ? x->cap * 2 : 256;
        while (nc < x->len + n)
            nc *= 2;
        uint8_t *nb = realloc(x->buf, nc);
        if (!nb) {
            x->oom = true;
            return false;
        }
        x->buf = nb;
        x->cap = nc;
    }
    memcpy(x->buf + x->len, p, n);
    x->len += n;
    return true;
}

static int fwd_sync_reply(conn *c, req *r, uint32_t v, uint8_t op, const uint8_t *payload, size_t len, uint8_t **out,
                          size_t *out_len)
{
    *out = NULL;
    *out_len = 0;
    struct fwd *f = fwd_cluster();
    const struct cluster_copy *cp = route_copy();
    uint32_t node = 0;
    uint64_t epoch = 0;
    if (fwd_off || !f || !fwd_tab || cluster_copy_vol_owner(cp, v, &node, &epoch, NULL, 0) != 1 ||
        epoch >= META_EPOCH_LIMIT || auth_is_ext(&c->auth))
        return TSDB_ERR_UNAVAILABLE;
    size_t n = FWDR_ENV + FWDR_INNER + len;
    if (n > FWD_MSG_MAX)
        return TSDB_ERR_INVALID;
    uint8_t env[FWDR_ENV + FWDR_INNER];
    uint32_t uid = auth_uid(&c->auth);
    struct fwdr_env e = {.epoch = (uint32_t)epoch, .hops = 1,
                         .flags = (uint16_t)((uid ? FWDR_F_USER : 0) | (c->has_session ? FWDR_F_SESSION : 0)),
                         .origin = cp->self, .uid = uid, .proto = atomic_load(&c->proto),
                         .vol = (uint16_t)v, .users_applied = auth_users_applied(), .id = r->id, .op = op};
    if (c->has_session)
        memcpy(e.session, c->session, TSDB_SESSION_LEN);
    fwdr_env_encode(env, &e);
    bool rd = !(auth_ops[op].need & R_MUTATE);
    uint32_t c0 = fwd_credit0(f);
    struct fwdr_req q = {.peer = node, .kind = rd ? PL_KIND_FWDQ : PL_KIND_FWD, .msg = env, .n = sizeof env,
                         .payload = payload, .payload_len = len, .credit_batch = c0 >= 2 ? c0 / 2 : 1,
                         .frame_id = atomic_fetch_add(&fwd_seq, 1) + 1,
                         .arrival_ns = r->t_arr,
                         .max_age_ms = fwd_max_age_ms, .wait_ms = fwd_wait_ms, .reply_ms = fwd_reply_ms};
    struct fwd_cap_ctx x = {.c = c, .f = f};
    struct fwdr_ops o = {.arg = &x, .now_ns = fe_now, .sleep_ms = fe_sleep, .waits = fe_waits,
                         .stall = test_fwd_stall ? fe_stall : NULL, .client_gone = fe_gone, .send = fe_send,
                         .sendv = fe_sendv, .cancel = fe_cancel, .credit = fe_credit, .relay = fe_cap_relay};
    struct fwdr_tail tl;
    uint64_t hop = 0;
    atomic_fetch_add(&fwd_inflight, 1);
    int res = fwdr_run(&o, fwd_tab, &q, &tl, &hop);
    atomic_fetch_sub(&fwd_inflight, 1);
    if (x.oom) {
        free(x.buf);
        return TSDB_ERR_NOMEM;
    }
    switch (res) {
    case FWDR_DONE:
        fwd_peer_note(node, n, hop);
        if (tl.flags & FWDR_T_CLOSE) {
            free(x.buf);
            return TSDB_ERR_INDETERMINATE;
        }
        if (FWDR_T_STATUS_OF(tl.flags) != 0) {
            free(x.buf);
            return FWDR_T_STATUS_OF(tl.flags);
        }
        *out = x.buf;
        *out_len = x.len;
        return 0;
    case FWDR_OLD:
    case FWDR_UNREACH:
        free(x.buf);
        return TSDB_ERR_UNAVAILABLE;
    case FWDR_GONE:
        free(x.buf);
        return TSDB_ERR_STOPPED;
    default:
        free(x.buf);
        return TSDB_ERR_INDETERMINATE;
    }
}

/* ---- the owner */
struct fwdo {
    struct fwd *f;
    struct fwd_from from;
    uint64_t frame_id;
    int kind;
};

static int fwdo_chunk(struct fwdo *o, const uint8_t *p, size_t n, int last);

/* out_put of a pseudo-connection: a write's reply is kept for one REP (fwdo_finish); a read's goes in chunks as it
 * grows past one, each under the entry node's credit. */
static bool fwdo_put(conn *c, const struct iovec *iov, int n)
{
    struct fwdo *o = c->fwdo;
    size_t room = (o->kind == PL_KIND_FWDQ ? FWD_CHUNK_MAX : FWD_MSG_MAX) - FWDR_TAIL;
    for (int i = 0; i < n; i++) {
        const uint8_t *p = iov[i].iov_base;
        size_t left = iov[i].iov_len;
        while (left) {
            if (atomic_load(&c->closing))
                return false;
            size_t take = room + 1 - (c->out.len < room + 1 ? c->out.len : room + 1);
            if (take > left)
                take = left;
            if (buf_reserve(&c->out, take) != 0) {
                atomic_store(&c->closing, true);
                return false;
            }
            memcpy(c->out.p + c->out.len, p, take);
            c->out.len += take;
            p += take;
            left -= take;
            if (c->out.len <= room)
                continue;
            if (o->kind != PL_KIND_FWDQ) { /* a write's reply above a frame: never (they are a few bytes) */
                atomic_store(&c->closing, true);
                return false;
            }
            if (fwdo_chunk(o, c->out.p, room, 0) != FWD_OK) {
                atomic_store(&c->closing, true);
                return false;
            }
            memmove(c->out.p, c->out.p + room, c->out.len - room);
            c->out.len -= room;
        }
    }
    return true;
}

static atomic_bool fwd_stop;

static int fwdo_chunk(struct fwdo *o, const uint8_t *p, size_t n, int last)
{
    int64_t until = mono_ms() + 2LL * send_timeout_s * 1000; /* a backstop: a dead entry node ends the link first */
    int rc;
    if (fwdx_mutant != FWM_CHUNKNOWAIT)
        worker_waits(1);
    do
        rc = fwd_chunk(o->f, &o->from, o->frame_id, p, n, last, 1000);
    while ((rc == FWD_E_TIMEOUT || rc == FWD_E_FULL) && !atomic_load(&fwd_stop) && mono_ms() < until);
    if (fwdx_mutant != FWM_CHUNKNOWAIT)
        worker_waits(-1);
    return rc;
}

static void fwdo_finish(conn *c, struct fwdr_tail *tl)
{
    struct fwdo *o = c->fwdo;
    if (atomic_load(&c->closing)) {
        c->out.len = 0; /* what went wrong is told by closing the client's connection: the outcome is unknown */
        if (fwdx_mutant != FWM_OWNERCLOSE)
            tl->flags = FWDR_T_CLOSE;
    }
    uint8_t t[FWDR_TAIL];
    fwdr_tail_encode(t, tl);
    if (buf_reserve(&c->out, FWDR_TAIL) != 0) {
        c->out.len = 0;
        tl->flags = FWDR_T_CLOSE;
        fwdr_tail_encode(t, tl);
        if (o->kind == PL_KIND_FWDQ)
            fwdo_chunk(o, t, FWDR_TAIL, 1);
        else
            fwd_reply(o->f, &o->from, o->frame_id, t, FWDR_TAIL);
        return;
    }
    memcpy(c->out.p + c->out.len, t, FWDR_TAIL);
    c->out.len += FWDR_TAIL;
    if (o->kind == PL_KIND_FWDQ)
        fwdo_chunk(o, c->out.p, c->out.len, 1);
    else
        fwd_reply(o->f, &o->from, o->frame_id, c->out.p, c->out.len);
}

#define FJOB_FIELDS                                                                                                    \
    struct fjob *next;                                                                                                 \
    struct fwd_from from;                                                                                              \
    uint64_t frame_id;                                                                                                 \
    int kind;                                                                                                          \
    int64_t t_in; /* when the dispatcher queued it (ns) */                                                             \
    size_t n;

struct fjob_fields {
    FJOB_FIELDS
};
struct fjob {
    FJOB_FIELDS
    /* Pad so p + FWDR_ENV + FWDR_INNER (45) is 16-byte aligned when malloc returns 16-byte aligned memory, allowing
     * fwd_serve to pass e.payload directly as r.payload with zero copy while keeping aligned casts valid under UBSan. */
    uint8_t align_pad[16 - ((sizeof(struct fjob_fields) + FWDR_ENV + FWDR_INNER) % 16)];
    uint8_t p[];
};
_Static_assert((offsetof(struct fjob, p) + FWDR_ENV + FWDR_INNER) % 16 == 0, "fjob payload must be 16-byte aligned");
#define FWD_Q_MAX_REQS 4096u
#define FWD_Q_MAX_BYTES ((size_t)128u << 20)
static size_t fwd_q_max_reqs = FWD_Q_MAX_REQS, fwd_q_max_bytes = FWD_Q_MAX_BYTES;
static pthread_mutex_t fwd_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t fwd_cv = PTHREAD_COND_INITIALIZER, fwd_gone_cv = PTHREAD_COND_INITIALIZER;
static struct fjob *fq_head, *fq_tail;
static size_t fq_count, fq_bytes;
static int fwd_running, fwd_waiting;
static void *fwd_worker_main(void *arg);
static void fwd_serve(struct fjob *j);

/* Best-effort non-blocking UNAVAILABLE reply from the forwarding dispatcher thread when the owner queue is full:
 * when the link send queue has room (and for FWDQ, stream credit), the entry returns retryable UNAVAILABLE without
 * closing the client connection; if the non-blocking send cannot queue, the entry times out as on OOM. */
static void fwd_reject_full(const struct fwd_ev *ev)
{
    struct fwd *f = fwd_cluster();
    struct fwdr_env e;
    if (!f || fwdr_env_decode(ev->p, ev->n, &e) != 0)
        return;
    if (((auth_ops[e.op].need & R_MUTATE) != 0) != (ev->kind == PL_KIND_FWD) && fwdx_mutant != FWM_OPKIND &&
        !(fwdx_mutant == FWM_OPKINDREAD && ev->kind == PL_KIND_FWD)) {
        fwd_refuse(f, &ev->from);
        return;
    }
    conn pc;
    memset(&pc, 0, sizeof pc);
    pc.fd = -1;
    struct fwdo o = {.f = f, .from = ev->from, .frame_id = ev->frame_id, .kind = ev->kind};
    pc.fwdo = &o;
    atomic_store(&pc.proto, e.proto);
    if (e.flags & FWDR_F_SESSION) {
        pc.has_session = true;
        memcpy(pc.session, e.session, TSDB_SESSION_LEN);
    }
    atomic_store(&pc.authed, true);
    req r = {.c = &pc, .id = e.id, .op = e.op};
    memset(&req_acc, 0, sizeof req_acc);
    lguard.on = false;
    rmv.on = false;
    unav_full = false;
    unav_partcap = false;
    fwd_unav(&pc, &r, e.vol, TSDB_WHY_UNREACHABLE, 200);
    /* disp_main is not a tenant worker (tn_worker == false), so tn_error did not populate req_acc; stamp the tail
     * explicitly so the entry node's tenant/status accounting matches fwd_serve's UNAVAILABLE refusals. */
    struct fwdr_tail tl = {.flags = FWDR_T_STATUS(TSDB_ERR_UNAVAILABLE) | (auth_enabled() ? FWDR_T_NOBODY : 0)};
    uint8_t t[FWDR_TAIL];
    fwdr_tail_encode(t, &tl);
    if (!atomic_load(&pc.closing) && buf_reserve(&pc.out, FWDR_TAIL) == 0) {
        memcpy(pc.out.p + pc.out.len, t, FWDR_TAIL);
        pc.out.len += FWDR_TAIL;
        int src = o.kind == PL_KIND_FWDQ ? fwd_chunk(f, &o.from, o.frame_id, pc.out.p, pc.out.len, 1, 0)
                                         : fwd_reply_nowait(f, &o.from, o.frame_id, pc.out.p, pc.out.len);
        if (src != FWD_OK) {
            static atomic_ulong send_fail_said;
            if (atomic_fetch_add(&send_fail_said, 1) % 1000 == 0)
                fprintf(stderr, "tsdbd: fwd: owner queue-full refusal reply not sent (rc=%d)\n", src);
        }
    }
    free(pc.out.p);
}

static void fwd_spawn(bool extra) /* fwd_lock held */
{
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
#ifdef __APPLE__
    pthread_attr_setstacksize(&at, TSDB_THREAD_STACK);
#endif
    pthread_t t;
    if (pthread_create(&t, &at, fwd_worker_main, extra ? (void *)1 : NULL) == 0)
        fwd_running++;
    pthread_attr_destroy(&at);
}

static void fwd_pool_waits(int delta)
{
    pthread_mutex_lock(&fwd_lock);
    fwd_waiting += delta;
    if (delta < 0 && fwd_running > fwd_base && fwd_running - fwd_waiting > 1)
        pthread_cond_broadcast(&fwd_cv);
    if (delta > 0 && fwd_running == fwd_waiting && fwd_running < fwd_base + MAX_EXTRA_WORKERS &&
        !atomic_load(&fwd_stop))
        fwd_spawn(true);
    pthread_mutex_unlock(&fwd_lock);
}

/* The forwarding links' events (their dispatcher thread: never blocks). */
static void fwd_on_event(void *arg, const struct fwd_ev *ev)
{
    if (ev->type == FWD_EV_LINK) {
        fwd_cluster_log_event(arg, ev);
        return;
    }
    if (ev->type != FWD_EV_REQUEST) {
        fwdr_on_event(fwd_tab, ev);
        return;
    }
    if (fwdx_mutant == FWM_INLINE) { /* served on the dispatcher, which also delivers the chunks this node awaits */
        struct fjob *j = malloc(sizeof *j + ev->n);
        if (!j) {
            fprintf(stderr, "tsdbd: fwd: a forwarded request dropped (out of memory)\n");
            return;
        }
        *j = (struct fjob){.from = ev->from, .frame_id = ev->frame_id, .kind = ev->kind, .t_in = now_ns(), .n = ev->n};
        memcpy(j->p, ev->p, ev->n);
        fwd_owner = true;
        fwd_serve(j);
        fwd_owner = false;
        free(j);
        return;
    }
    size_t job_bytes = sizeof(struct fjob) + ev->n;
    pthread_mutex_lock(&fwd_lock);
    bool full = fq_count > 0 && (fq_count >= fwd_q_max_reqs || job_bytes > fwd_q_max_bytes ||
                                 fq_bytes > fwd_q_max_bytes - job_bytes);
    size_t cur_cnt = fq_count, cur_bytes = fq_bytes;
    pthread_mutex_unlock(&fwd_lock);
    if (full) {
        static atomic_ulong qfull_said;
        if (atomic_fetch_add(&qfull_said, 1) % 1000 == 0)
            fprintf(stderr, "tsdbd: fwd: owner queue full (%zu reqs, %zu bytes): refusing forwarded request\n",
                    cur_cnt, cur_bytes);
        fwd_reject_full(ev);
        return;
    }
    struct fjob *j = malloc(job_bytes);
    if (!j) { /* no reply: the entry node closes its client's connection when the link times the frame out */
        fprintf(stderr, "tsdbd: fwd: a forwarded request dropped (out of memory)\n");
        return;
    }
    *j = (struct fjob){.from = ev->from, .frame_id = ev->frame_id, .kind = ev->kind, .t_in = now_ns(), .n = ev->n};
    memcpy(j->p, ev->p, ev->n);
    pthread_mutex_lock(&fwd_lock);
    if (fq_tail)
        fq_tail->next = j;
    else
        fq_head = j;
    fq_tail = j;
    fq_count++;
    fq_bytes += job_bytes;
    pthread_cond_signal(&fwd_cv);
    pthread_mutex_unlock(&fwd_lock);
}

/* One forwarded request on its owner. */
static void fwd_serve(struct fjob *j)
{
    conn pc;
    memset(&pc, 0, sizeof pc);
    pc.fd = -1;
    auth_conn_init(&pc.auth);
    query_stats_forget();
    memset(&req_acc, 0, sizeof req_acc);
    struct fwdo o = {.f = fwd_cluster(), .from = j->from, .frame_id = j->frame_id, .kind = j->kind};
    pc.fwdo = &o; /* pc.lock/pc.cv are never used when pc.fwdo != NULL */
    struct fwdr_tail tl = {0};
    struct fwdr_env e;
    req r = {.c = &pc, .t_arr = j->t_in};
    if (fwdr_env_decode(j->p, j->n, &e) != 0) {
        atomic_store(&pc.closing, true); /* not ours to read: the entry node closes its client's connection */
        goto done;
    }
    if (((auth_ops[e.op].need & R_MUTATE) != 0) != (j->kind == PL_KIND_FWD) && fwdx_mutant != FWM_OPKIND &&
        !(fwdx_mutant == FWM_OPKINDREAD && j->kind == PL_KIND_FWD)) {
        /* a write on the read link or a read on the write link: the entry chose the kind by the op (fwd_entry), so
         * the op or the kind is not what it sent (the link's frame check is off by default). Neither is trusted:
         * the connection ends, nothing runs and no reply goes, so the entry's frames on it are WRITTEN and lost */
        static atomic_ulong said;
        if (atomic_fetch_add(&said, 1) % 1000 == 0)
            fprintf(stderr, "tsdbd: a forward from node %u with op %u on its %s link: refused, the link reset\n",
                    j->from.peer, e.op, j->kind == PL_KIND_FWD ? "write" : "read");
        fwd_refuse(o.f, &j->from);
        o.f = NULL; /* no fwdo_finish: nothing is sent */
        goto done;
    }
    atomic_store(&pc.proto, e.proto);
    if (e.flags & FWDR_F_SESSION) {
        pc.has_session = true;
        memcpy(pc.session, e.session, TSDB_SESSION_LEN);
    }
    atomic_store(&pc.authed, true);
    /* e.payload points into j->p + FWDR_ENV + FWDR_INNER (16-byte aligned by fjob.align_pad) and is read-only. */
    r.id = e.id, r.op = e.op, r.len = e.len, r.payload = (uint8_t *)e.payload;
    unav_vol = e.vol;
    while (fwd_knob("ownerstall"))
        fe_sleep(NULL, 10);
    uint64_t waited_ms = (uint64_t)(now_ns() - j->t_in) / 1000000;
    lguard.on = false;
    rmv.on = false;
    unav_full = false;
    unav_partcap = false;
    if (e.hops != 1) {
        reply_error(&pc, r.id, r.op, TSDB_ERR_INVALID);
    } else if (fwdx_mutant != FWM_OLDFRAME && fwdx_mutant != FWM_OWNERAGE &&
               (uint64_t)e.age_ms + waited_ms > fwd_max_age_ms) {
        fwd_unav(&pc, &r, e.vol, TSDB_WHY_UNREACHABLE, 200); /* too old to apply: its client may have resent it */
    } else if (auth_enabled() && fwdx_mutant != FWM_NOUSER && !(e.flags & FWDR_F_USER)) {
        reply_error(&pc, r.id, r.op, TSDB_ERR_DENIED);
    } else if (auth_enabled() && fwdx_mutant != FWM_NOUSER && fwdx_mutant != FWM_AUTHLAG &&
               cluster_users_through() < e.users_applied) {
        fwd_unav(&pc, &r, e.vol, TSDB_WHY_RELOADING, 200); /* this server's users are behind the entry node's */
    } else if (auth_enabled() && fwdx_mutant != FWM_NOUSER && auth_check_as(&pc.auth, e.uid) != 0) {
        reply_error(&pc, r.id, r.op, fwdx_mutant == FWM_AUTHLAG ? TSDB_ERR_AUTH : TSDB_ERR_DENIED);
    } else {
        uint16_t v = req_volume(r.op, r.payload, r.len);
        uint64_t le = 0;
        if (fwdx_mutant != FWM_EPOCH && v != TSDB_VOL_ANY && cvol_lead(v, &le) && le && e.epoch && le != e.epoch) {
            route_moved(&pc, &r, v); /* led here at another epoch: MOVED, or UNAVAILABLE while this server's copy
                                     * names itself (route_fill); not applied, the client resends and the entry routes again */
        } else {
            if (!auth_enabled() || fwdx_mutant == FWM_NOUSER)
                pc.auth.state = AS_IN; /* --no-auth: nothing is checked (a->au NULL) */
            handle(&r);
            if (query_op(r.op)) {
                tsdb_last_query_stats(&tl.st); /* this worker ran it, or nothing did */
                tl.flags |= FWDR_T_STATS;
            } else if (req_acc.lat) {
                tl.st = req_acc.st;
                tl.flags |= FWDR_T_STATS;
            }
            if ((tl.flags & FWDR_T_STATS) && unav_vol != TSDB_VOL_ANY) {
                uint64_t yb = req_acc.lat ? req_acc.young_bytes : eng_last_query_young_bytes();
                if (yb > 0)
                    disks_io_vol_read_bytes(unav_vol, yb); /* mmap young bytes only: keep read_ops/read_wait undiluted */
            }
        }
    }
done:
    tl.flags |= FWDR_T_STATUS(req_acc.status) | (req_acc.nobody ? FWDR_T_NOBODY : 0);
    if (o.f)
        fwdo_finish(&pc, &tl);
    auth_conn_free(&pc.auth);
    free(pc.out.p);
}

static void *fwd_worker_main(void *arg)
{
    bool extra = arg != NULL;
    fwd_owner = true;
    tn_worker = true;
    for (;;) {
        pthread_mutex_lock(&fwd_lock);
        while (!fq_head && !atomic_load(&fwd_stop) && (!extra || fwd_running - fwd_waiting <= 1))
            pthread_cond_wait(&fwd_cv, &fwd_lock);
        if (!fq_head || atomic_load(&fwd_stop)) {
            worker_scratch_free();
            if (--fwd_running == 0)
                pthread_cond_broadcast(&fwd_gone_cv);
            pthread_mutex_unlock(&fwd_lock);
            route_release();
            return NULL;
        }
        struct fjob *j = fq_head;
        if (!(fq_head = j->next))
            fq_tail = NULL;
        fq_count--;
        fq_bytes -= sizeof *j + j->n;
        pthread_mutex_unlock(&fwd_lock);
        fwd_serve(j);
        free(j);
    }
}

static int fwd_start(void)
{
    if (!(fwd_tab = fwdr_tab_new()))
        return -1;
    pthread_mutex_lock(&fwd_lock);
    for (int i = 0; i < fwd_base; i++)
        fwd_spawn(false);
    pthread_mutex_unlock(&fwd_lock);
    return 0;
}

/* Before fwd_cluster_free: no reserved worker runs any more (one in a chunk's credit wait leaves within 1 s). */
static void fwd_join(void)
{
    pthread_mutex_lock(&fwd_lock);
    atomic_store(&fwd_stop, true);
    pthread_cond_broadcast(&fwd_cv);
    while (fwd_running > 0)
        pthread_cond_wait(&fwd_gone_cv, &fwd_lock);
    for (struct fjob *j = fq_head, *n; j; j = n) {
        n = j->next;
        free(j);
    }
    fq_head = fq_tail = NULL;
    fq_count = 0;
    fq_bytes = 0;
    pthread_mutex_unlock(&fwd_lock);
}

/* ---------------------------------------------------------- event loop */

/*
 * Two backends move the bytes; everything else (framing, dispatch, replies,
 * closing) is shared. With io_uring a recv or send is submitted to the ring and
 * completes later. With epoll, for kernels or policies without io_uring (RHEL
 * and AlmaLinux 10 ship it disabled: kernel.io_uring_disabled=2), the same
 * operation is wanted until the socket is ready and then done with a
 * non-blocking call. Both end in on_recv and on_send, and recv_inflight and
 * send_inflight mean "a recv / send is pending" in both, so the order of
 * replies, back-pressure and closing cannot differ between them.
 *
 * epoll is edge-triggered: a socket is added once, with EPOLLIN, EPOLLOUT and
 * EPOLLRDHUP, and never modified, so a connection changing between reading
 * and writing costs no epoll_ctl, and a client that hangs up while its request
 * runs is reported once rather than on every wait (level-triggered, EPOLLHUP
 * cannot be masked). Events only mark a connection readable or writable. A
 * recv or send that returns EAGAIN clears the mark; so does a short read, since
 * data arriving later raises a new edge, unless the peer has already shut
 * down (EPOLLRDHUP: no edge will announce the end of stream). Connections with
 * a wanted operation on a ready socket wait in the ready list, worked through
 * in rounds of at most one recv and one send each, like one batch of
 * completions: a client that sends without pause cannot hold the loop.
 * Events carry the descriptor, not the connection: an event for a connection
 * freed earlier in the same batch finds nothing in fd_conn, or the connection
 * that has the number since, for which it is a spurious wakeup.
 */
typedef enum { IO_AUTO, IO_URING, IO_EPOLL } io_kind;
static io_kind io = IO_AUTO;
static int epfd = -1;
static conn **fd_conn; /* epoll: connections by descriptor */
static size_t fd_conn_cap;
static conn *ready_head, *ready_tail; /* epoll: connections that can make progress */
static size_t nready;
static conn *park_head, *park_tail; /* not read from until request memory frees */
static int tick_fd = -1;           /* a timerfd: once a second, the frame deadlines */
#ifdef __APPLE__ /* no timerfd: a kqueue holding a one second timer, which the main kqueue can watch for reading */
#define TICK_WHAT "kqueue timer"
static int tick_open(void)
{
    int kq = kqueue();
    struct kevent t;
    EV_SET(&t, 1, EVFILT_TIMER, EV_ADD | EV_ENABLE, 0, 1000 /* ms */, NULL);
    if (kq < 0 || kevent(kq, &t, 1, NULL, 0, NULL) < 0) {
        if (kq >= 0)
            close(kq);
        return -1;
    }
    fcntl(kq, F_SETFD, FD_CLOEXEC);
    return kq;
}
static void tick_drain(void)
{
    struct kevent ev[4];
    struct timespec zero = {0, 0};
    kevent(tick_fd, NULL, 0, ev, 4, &zero);
}
#else
#define TICK_WHAT "timerfd"
static int tick_open(void)
{
    int fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    struct itimerspec second = {{1, 0}, {1, 0}};
    if (fd < 0 || timerfd_settime(fd, 0, &second, NULL) != 0) {
        if (fd >= 0)
            close(fd);
        return -1;
    }
    return fd;
}
static void tick_drain(void)
{
    uint64_t v;
    if (read(tick_fd, &v, 8) < 0 && errno != EAGAIN)
        perror("tsdbd: timerfd");
}
#endif

static int64_t mono_s(void)
{
    struct timespec t;
#ifdef CLOCK_MONOTONIC_COARSE /* whole seconds only: the coarse clock is enough, and cheaper */
    clock_gettime(CLOCK_MONOTONIC_COARSE, &t);
#else
    clock_gettime(CLOCK_MONOTONIC, &t);
#endif
    return (int64_t)t.tv_sec;
}

/* The send timeout counts in ms: whole seconds would close a connection anywhere from T to T + 2 s after its
 * output stopped (a send started late in one second, the tick early in another); this way T to T + 1 s. */
static int64_t mono_ms(void)
{
    struct timespec t;
#ifdef CLOCK_MONOTONIC_COARSE
    clock_gettime(CLOCK_MONOTONIC_COARSE, &t);
#else
    clock_gettime(CLOCK_MONOTONIC, &t);
#endif
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

/* The socket's unsent and unacknowledged bytes: SIOCOUTQ on Linux, SO_NWRITE on macOS. */
static int sock_outq(int fd, int *q)
{
#ifdef __APPLE__
    socklen_t len = sizeof *q;
    return getsockopt(fd, SOL_SOCKET, SO_NWRITE, q, &len);
#else
    return ioctl(fd, SIOCOUTQ, q);
#endif
}

/* The send-progress window of one connection (on_tick; tests/test_out_send.c): `acked` is what the client has consumed
 * so far (bytes handed to the socket minus SIOCOUTQ). The first reading is the baseline; a window that has seen
 * timeout_s x SEND_MIN_RATE bytes starts again; and a window that is timeout_s old without that has expired. The
 * count of bytes, not any change of the queue, is progress: a client taking a few bytes whenever its small window
 * opens changes the queue all the time and moves nothing worth a worker. */
static void send_window_note(int64_t *t0, int64_t *base, int64_t acked, int64_t now_ms, int timeout_s)
{
    if (*base < 0)
        *base = acked;
    else if (acked - *base >= (int64_t)timeout_s * SEND_MIN_RATE) {
        *t0 = now_ms;
        *base = acked;
    }
}

static bool send_window_expired(int64_t t0, int64_t now_ms, int timeout_s)
{
    return now_ms - t0 >= timeout_s * 1000LL;
}

/* What c's receive buffer counts in req_held: all of it once grown past IN_KEEP. */
static void in_account(conn *c)
{
    size_t now = c->in.cap > IN_KEEP ? c->in.cap : 0;
    if (now > c->in_charged)
        atomic_fetch_add(&req_mem.held, now - c->in_charged);
    else if (now < c->in_charged)
        atomic_fetch_sub(&req_mem.held, c->in_charged - now);
    c->in_charged = now;
}

/* Ensures c->in has room for `extra` bytes beyond c->in_pad + c->in.len. */
static int in_reserve(conn *c, size_t extra)
{
    size_t used = (size_t)c->in_pad + c->in.len;
    if (used + extra <= c->in.cap)
        return 0;
    size_t cap = c->in.cap ? c->in.cap : 4096;
    while (cap < used + extra)
        cap *= 2;
    uint8_t *p = realloc(c->in.p, cap);
    if (!p)
        return -1;
    c->in.p = p;
    c->in.cap = cap;
    return 0;
}

/* Gives back a receive buffer grown for a large frame, unless one is being received into it. No recv may be in
 * flight. */
static void in_shrink(conn *c)
{
    uint32_t flen;
    if (c->in.cap <= IN_KEEP || c->in.len > IN_KEEP / 2 ||
        (c->in.len >= 4 && (memcpy(&flen, c->in.p + c->in_pad, 4), 4 + (size_t)flen > IN_KEEP)))
        return;
    if (rx_pool.limit > 0 && rx_pool_exact(c->in.cap) >= 0) {
        uint8_t *p = malloc(IN_KEEP);
        if (p) {
            if (c->in.len)
                memcpy(p, c->in.p + c->in_pad, c->in.len);
            rx_buf_free(c->in.p, c->in.cap);
            c->in.p = p;
            c->in.cap = IN_KEEP;
            c->in_pad = 0;
        }
        in_account(c);
        return;
    }
    if (c->in_pad && c->in.len)
        memmove(c->in.p, c->in.p + c->in_pad, c->in.len);
    c->in_pad = 0;
    uint8_t *p = realloc(c->in.p, IN_KEEP);
    if (p) {
        c->in.p = p;
        c->in.cap = IN_KEEP;
    }
    in_account(c);
}

static void park(conn *c, bool for_frame)
{
    c->parked = true;
    c->held = true;
    c->park_frame = for_frame;
    c->park_next = NULL;
    c->park_prev = park_tail;
    if (park_tail)
        park_tail->park_next = c;
    else
        park_head = c;
    park_tail = c;
}

static void unpark(conn *c)
{
    if (!c->parked)
        return;
    c->parked = false;
    if (c->park_prev)
        c->park_prev->park_next = c->park_next;
    else
        park_head = c->park_next;
    if (c->park_next)
        c->park_next->park_prev = c->park_prev;
    else
        park_tail = c->park_prev;
    c->park_prev = c->park_next = NULL;
}

#ifndef TSDBD_NO_URING
typedef struct {
    ev *e;
    int32_t res;
    uint32_t flags;
} uring_ev;

static uring_ev *uring_defer;
static size_t uring_defer_n, uring_defer_cap;

/* Moves ready CQEs out of the kernel ring into uring_defer and advances the CQ head immediately.
 * Called both from uring_loop() and from sqe_get() when io_uring_submit() hits -EBUSY (CQ full). */
static unsigned uring_drain_cq(void)
{
    unsigned total = 0;
    struct io_uring_cqe *cqes[256];
    for (;;) {
        unsigned n = io_uring_peek_batch_cqe(&ring, cqes, 256);
        if (n == 0)
            break;
        if (uring_defer_n + n > uring_defer_cap) {
            size_t need = uring_defer_n + n;
            if (need > SIZE_MAX / sizeof *uring_defer)
                break;
            size_t ncap = uring_defer_cap ? uring_defer_cap : 256;
            while (ncap < need) {
                if (ncap > SIZE_MAX / 2 / sizeof *uring_defer) {
                    ncap = need;
                    break;
                }
                ncap *= 2;
            }
            uring_ev *np = realloc(uring_defer, ncap * sizeof *np);
            if (!np)
                break;
            uring_defer = np;
            uring_defer_cap = ncap;
        }
        for (unsigned i = 0; i < n; i++)
            uring_defer[uring_defer_n++] =
                (uring_ev){.e = io_uring_cqe_get_data(cqes[i]), .res = cqes[i]->res, .flags = cqes[i]->flags};
        io_uring_cq_advance(&ring, n);
        total += n;
    }
    return total;
}

static struct io_uring_sqe *sqe_get(void)
{
    struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
    if (sqe)
        return sqe;
    for (int attempt = 0; attempt < 64; attempt++) {
        int rc = io_uring_submit(&ring);
        if (rc == -EINTR)
            continue;
        if (rc == -EBUSY || rc == -EAGAIN) {
            if (uring_drain_cq() == 0 && rc == -EBUSY)
                break;
            continue;
        }
        if (rc < 0)
            break;
        sqe = io_uring_get_sqe(&ring);
        if (sqe)
            return sqe;
        if (uring_drain_cq() == 0 && rc == 0)
            break;
    }
    return io_uring_get_sqe(&ring);
}

static void sqe_log_exhausted(const char *op)
{
    static time_t last;
    time_t t = time(NULL);
    if (t != last) {
        last = t;
        fprintf(stderr, "tsdbd: io_uring: no SQE available for %s; closing connection\n", op);
    }
}
#endif

/* epoll: queues c for the next round if a wanted operation can proceed. */
static void ep_want(conn *c)
{
    if (c->rdma_active)
        return;
    if (c->in_ready || !((c->recv_inflight && c->readable) || (c->send_inflight && c->writable)))
        return;
    c->in_ready = true;
    c->ready_next = NULL;
    if (ready_tail)
        ready_tail->ready_next = c;
    else
        ready_head = c;
    ready_tail = c;
    nready++;
}

static void conn_close(conn *c);
static void on_recv(conn *c, ssize_t res);
static void on_send(conn *c, ssize_t res);

static void rdma_queue_ready(conn *c)
{
    if (c->rdma_in_ready || c->closed || !c->rdma_active)
        return;
    c->rdma_in_ready = true;
    c->rdma_ready_next = NULL;
    if (rdma_ready_tail)
        rdma_ready_tail->rdma_ready_next = c;
    else
        rdma_ready_head = c;
    rdma_ready_tail = c;
    nrdma_ready++;
}

static bool rdma_arm_anchor(conn *c)
{
#ifndef TSDBD_NO_URING
    if (io == IO_URING && !c->anchor_poll_armed && !c->closed) {
        struct io_uring_sqe *sqe = sqe_get();
        if (!sqe) {
            sqe_log_exhausted("rdma-anchor");
            return false;
        }
        io_uring_prep_poll_add(sqe, c->fd, POLLIN | POLLRDHUP | POLLHUP | POLLERR);
        io_uring_sqe_set_data(sqe, &c->anchor_ev);
        c->anchor_poll_armed = true;
    }
#else
    (void)c;
#endif
    return true;
}

static void rdma_queue_dirty(conn *c)
{
    if (c->rdma_in_dirty || c->closed || c->dead || !c->rdma_active)
        return;
    c->rdma_in_dirty = true;
    c->rdma_dirty_next = NULL;
    if (rdma_dirty_tail)
        rdma_dirty_tail->rdma_dirty_next = c;
    else
        rdma_dirty_head = c;
    rdma_dirty_tail = c;
    nrdma_dirty++;
}

static int rdma_want(const conn *c)
{
    int want = 0;
    if (!c->rdma_ready) {
        if (c->rdma_probe_len < TSDB_RDMA_PROBE_LEN)
            want |= PL_TR_IN;
        else
            want |= PL_TR_OUT;
    } else {
        if (c->recv_inflight)
            want |= PL_TR_IN;
        if (c->send_inflight)
            want |= PL_TR_OUT;
    }
    return want;
}

static void rdma_arm_dirty(void)
{
    for (size_t n = nrdma_dirty; n > 0 && rdma_dirty_head; n--) {
        conn *c = rdma_dirty_head;
        rdma_dirty_head = c->rdma_dirty_next;
        if (!rdma_dirty_head)
            rdma_dirty_tail = NULL;
        nrdma_dirty--;
        c->rdma_in_dirty = false;
        if (c->dead) {
            if (!c->in_ready && !c->rdma_in_ready && !c->rdma_in_step)
                free(c);
            continue;
        }
        if (c->closed || !c->rdma_active || !c->rdma || c->rdma_in_ready)
            continue;
        int ready = plr_conn_arm_try(c->rdma, rdma_want(c));
        if (ready == -2) {
            /* Worker currently holds QP lock for direct TX: defer arming without blocking the event loop. */
            rdma_queue_ready(c);
            continue;
        }
        if (ready < 0) {
            conn_close(c);
            continue;
        }
        if (ready != 0) {
            rdma_queue_ready(c);
            continue;
        }
#ifndef TSDBD_NO_URING
        if (io == IO_URING && !c->rdma_poll_armed) {
            struct io_uring_sqe *sqe = sqe_get();
            if (!sqe) {
                sqe_log_exhausted("rdma-poll");
                conn_close(c);
                continue;
            }
            io_uring_prep_poll_add(sqe, c->rdma_fd, POLLIN);
            io_uring_sqe_set_data(sqe, &c->rdma_ev);
            c->rdma_poll_armed = true;
        }
#endif
    }
}

static void take_notes(void);

#ifndef TSDBD_NO_URING
/* True if io_uring has ready CQEs or deferred kernel task work (the ring is created with IORING_SETUP_TASKRUN_FLAG
 * alongside IORING_SETUP_DEFER_TASKRUN so the kernel sets IORING_SQ_TASKRUN in sq.kflags whenever TCP/tick/wake
 * completions are ready to be flushed on the next io_uring_enter). */
static bool uring_has_pending(void)
{
    if (io_uring_cq_ready(&ring) > 0)
        return true;
#ifdef IORING_SQ_TASKRUN
    if (ring.sq.kflags && (IO_URING_READ_ONCE(*ring.sq.kflags) & (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW)))
        return true;
#endif
    return false;
}
#endif

/* Bounded adaptive busy-poll over recently active (dirty) client RDMA connections and note_stack before arming
 * CQ interrupts and sleeping. Exits immediately on any RDMA CQE, worker note, new connection, io_uring CQE/taskrun,
 * or epoll readiness so TCP clients and ticks are not delayed. Only entered after an RDMA-active round (0% idle CPU). */
static void rdma_busy_poll(void)
{
    int64_t until = now_ns() + (int64_t)crdma_poll_us * 1000;
    unsigned spins = 0;
    while (!stopping && rdma_dirty_head) {
        if (atomic_load_explicit(&new_conns.has_fds, memory_order_relaxed)) {
            take_notes();
            return;
        }
        if (atomic_load_explicit(&note_stack.top, memory_order_relaxed)) {
            take_notes();
            if (rdma_ready_head || ready_head)
                return;
#ifndef TSDBD_NO_URING
            if (io == IO_URING && io_uring_sq_ready(&ring) > 0)
                return;
#endif
        }
#ifndef TSDBD_NO_URING
        if (io == IO_URING && uring_has_pending())
            return;
#endif
        bool any_live = false;
        for (conn *c = rdma_dirty_head; c; c = c->rdma_dirty_next) {
            if (c->closed || c->dead || !c->rdma_active || !c->rdma)
                continue;
            any_live = true;
            int r = plr_conn_poll_try(c->rdma, rdma_want(c));
            if (r < 0)
                conn_close(c);
            else if (r != 0)
                rdma_queue_ready(c);
        }
        if (!any_live || rdma_ready_head)
            return;
        spins++;
        if (nrdma_dirty >= 16 || (spins & 15u) == 0) {
            if (io == IO_EPOLL) {
                struct pollfd pf = {.fd = epfd, .events = POLLIN};
                if (poll(&pf, 1, 0) > 0)
                    return; /* TCP socket, tick_fd, wake_fd, or armed RDMA CQ event is ready */
            }
            if (now_ns() >= until)
                return;
        }
        tsdbd_cpu_relax();
    }
}

static void rdma_step_check_more(conn *c)
{
    if (c->closed || c->dead || !c->rdma_active || !c->rdma)
        return;
    int r = plr_conn_poll_try(c->rdma, rdma_want(c));
    if (r < 0)
        conn_close(c);
    else if (r != 0)
        rdma_queue_ready(c);
    else
        rdma_queue_dirty(c);
}

static int submit_recv(conn *c);

#define RDMA_DRAIN_MAX 16
static void rdma_step(conn *c)
{
    if (c->closed || c->dead || !c->rdma_active || !c->rdma_tr)
        return;
    rdma_active_round = true;
    if (!c->rdma_ready) {
        while (c->rdma_probe_len < TSDB_RDMA_PROBE_LEN) {
            ssize_t r = c->rdma_tr->ops->read(c->rdma_tr, c->rdma_probe + c->rdma_probe_len,
                                              TSDB_RDMA_PROBE_LEN - c->rdma_probe_len);
            if (r > 0) {
                c->rdma_probe_len += (uint8_t)r;
                if (c->rdma_probe_len == TSDB_RDMA_PROBE_LEN) {
                    uint32_t magic = 0, kind = 0;
                    memcpy(&magic, c->rdma_probe, 4);
                    memcpy(&kind, c->rdma_probe + 4, 4);
                    if (magic != TSDB_RDMA_PROBE_MAGIC || kind != 0 ||
                        !tsdb_ct_equal(c->rdma_probe + 8, c->rdma_token, TSDB_RDMA_TOKEN_LEN)) {
                        conn_close(c);
                        return;
                    }
                    uint32_t rkind = 1;
                    memcpy(c->rdma_ready_buf, &magic, 4);
                    memcpy(c->rdma_ready_buf + 4, &rkind, 4);
                    memcpy(c->rdma_ready_buf + 8, c->rdma_token, TSDB_RDMA_TOKEN_LEN);
                    c->rdma_ready_off = 0;
                }
            } else if (r < 0 && errno == EINTR) {
                continue;
            } else if (r < 0 && errno == EAGAIN) {
                break;
            } else {
                conn_close(c);
                return;
            }
        }
        while (c->rdma_probe_len == TSDB_RDMA_PROBE_LEN && c->rdma_ready_off < TSDB_RDMA_PROBE_LEN) {
            struct iovec iv = {c->rdma_ready_buf + c->rdma_ready_off, TSDB_RDMA_PROBE_LEN - c->rdma_ready_off};
            ssize_t w = c->rdma_tr->ops->writev(c->rdma_tr, &iv, 1);
            if (w > 0) {
                c->rdma_ready_off += (uint8_t)w;
                if (c->rdma_ready_off == TSDB_RDMA_PROBE_LEN) {
                    c->rdma_ready = true;
                    pthread_mutex_lock(&c->lock);
                    c->rdma_direct_tr = c->rdma_tr;
                    atomic_store_explicit(&c->no_direct_send, false, memory_order_release);
                    pthread_mutex_unlock(&c->lock);
                    int sr = submit_recv(c);
                    if (sr == 0) {
                        conn_close(c);
                        return;
                    }
                    if (sr < 0)
                        return;
                }
            } else if (w < 0 && errno == EINTR) {
                continue;
            } else if (w < 0 && errno == EAGAIN) {
                break;
            } else {
                conn_close(c);
                return;
            }
        }
        if (!c->rdma_ready) {
            rdma_step_check_more(c);
            return;
        }
    }
    for (int iter = 0; iter < RDMA_DRAIN_MAX && !c->closed && !c->dead && c->recv_inflight; iter++) {
        size_t room = c->in.cap - (size_t)c->in_pad - c->in.len;
        uint32_t flen;
        if (c->in.len >= 4 && (memcpy(&flen, c->in.p + c->in_pad, 4), 4 + (size_t)flen > IN_KEEP) &&
            4 + (size_t)flen > c->in.len) {
            size_t rest = 4 + (size_t)flen - c->in.len;
            if (rest < room)
                room = rest;
        }
        ssize_t r = c->rdma_tr->ops->read(c->rdma_tr, c->in.p + c->in_pad + c->in.len, room);
        if (r > 0) {
            on_recv(c, r);
            continue;
        }
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0 && errno == EAGAIN)
            break;
        on_recv(c, r < 0 ? -errno : 0);
        break;
    }
    for (int iter = 0; iter < RDMA_DRAIN_MAX && !c->closed && !c->dead && c->send_inflight; iter++) {
        struct iovec iv = {c->sending.p + c->sent, c->sending.len - c->sent};
        ssize_t w = c->rdma_tr->ops->writev(c->rdma_tr, &iv, 1);
        if (w > 0) {
            on_send(c, w);
            continue;
        }
        if (w < 0 && errno == EINTR)
            continue;
        if (w < 0 && errno == EAGAIN)
            break;
        on_send(c, w < 0 ? -errno : -EPIPE);
        break;
    }
    rdma_step_check_more(c);
}

/* rdma_step with the connection pinned: a close inside it (a bad frame, a queue pair error, the last send drained)
 * leaves the memory to this function, as ep_round keeps in_ready set; the step reads the connection after the close. */
static void rdma_run(conn *c)
{
    c->rdma_in_step = true;
    rdma_step(c);
    c->rdma_in_step = false;
    if (c->dead && !c->in_ready && !c->rdma_in_ready && !c->rdma_in_dirty)
        free(c);
}

static void rdma_drain_ready(void)
{
    for (size_t n = nrdma_ready; n > 0 && rdma_ready_head; n--) {
        conn *c = rdma_ready_head;
        rdma_ready_head = c->rdma_ready_next;
        if (!rdma_ready_head)
            rdma_ready_tail = NULL;
        nrdma_ready--;
        c->rdma_in_ready = false;
        if (c->dead) {
            if (!c->in_ready && !c->rdma_in_dirty && !c->rdma_in_step)
                free(c);
            continue;
        }
        if (!c->closed && c->rdma_active)
            rdma_run(c);
    }
}

/* Switches the connection to the queue pair. False: it could not (pr is freed); the caller closes the connection, once:
 * closing it here as well freed it twice (a byte pipelined behind RDMA_UPGRADE, tests/test_rdma_server.sh). */
static bool rdma_activate(conn *c, struct plr_conn *pr)
{
    int rfd = plr_conn_fd(pr);
    if (rfd < 0 || c->in.len > 0 || c->closed) {
        plr_conn_free(pr);
        return false;
    }
    if (io == IO_EPOLL) {
        if ((size_t)rfd >= fd_conn_cap) {
            size_t cap = fd_conn_cap ? fd_conn_cap : 1024;
            while (cap <= (size_t)rfd)
                cap *= 2;
            conn **t = realloc(fd_conn, cap * sizeof *t);
            if (!t) {
                plr_conn_free(pr);
                return false;
            }
            memset(t + fd_conn_cap, 0, (cap - fd_conn_cap) * sizeof *t);
            fd_conn = t;
            fd_conn_cap = cap;
        }
        struct epoll_event e = {.events = EPOLLIN, .data.fd = rfd};
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, rfd, &e) != 0) {
            plr_conn_free(pr);
            return false;
        }
        fd_conn[rfd] = c;
    }
    plr_conn_enable_mt(pr);
    c->rdma = pr;
    c->rdma_tr = plr_conn_transport(pr, NULL);
    c->rdma_fd = rfd;
    c->rdma_active = true;
    c->rdma_ready = false;
    c->rdma_probe_len = 0;
    c->rdma_ready_off = 0;
    c->recv_inflight = false;
    c->send_inflight = false;
    atomic_store_explicit(&c->recv_armed, false, memory_order_release);
    if (!rdma_arm_anchor(c))
        return false;
    rdma_active_round = true;
    rdma_queue_ready(c);
    return true;
}

static size_t pre_queued(const conn *c);
static tsdb_tls_ctx *g_tls;
static tsdb_tls_ctx *g_metrics_tls;
static tsdb_tls_ctx *g_peer_tls_srv;
static tsdb_tls_ctx *g_peer_tls_cli;
static bool tls_pump_in(conn *c);

/* Bytes to pass to recv()/io_uring_prep_recv(): cap to the exact remainder of a large (> IN_KEEP) frame
 * so a larger rx_pool slab never pulls bytes from the next pipelined frame and breaks zero-copy handoff. */
static size_t recv_room(const conn *c)
{
    size_t room = c->in.cap - (size_t)c->in_pad - c->in.len;
    if (c->in.len >= 4) {
        uint32_t flen;
        memcpy(&flen, c->in.p + c->in_pad, 4);
        size_t need = 4 + (size_t)flen;
        if (need > IN_KEEP && need > c->in.len) {
            size_t rest = need - c->in.len;
            if (rest < room)
                room = rest;
        }
    }
    return room;
}

/* Arms the next recv (or drains buffered TLS plaintext first).
 * Returns: 1 = ok (c is alive), 0 = error (c is alive; caller must call conn_close(c)),
 * -1 = c was already closed (and possibly freed) or marked eof-draining by tls_pump_in; caller MUST NOT touch c. */
static int submit_recv(conn *c)
{
    if (c->recv_inflight || c->closed || c->eof || c->parked)
        return 1;
    if (c->rdma_hold || (c->rdma_active && !c->rdma_ready)) {
        c->held = true;
        return 1;
    }
    if (c->q_bytes > PIPE_CAP || c->q_multi >= MULTI_QUEUED ||
        (!atomic_load(&c->authed) && (c->auth_hold || pre_queued(c) >= 2))) {
        c->held = true;
        return 1; /* on_wake resumes it as its requests run */
    }
    if (c->q_head && atomic_load_explicit(&req_mem.held, memory_order_relaxed) > req_budget) {
        park(c, false); /* its requests waiting are memory enough: read again once memory frees */
        return 1;
    }
    if (__builtin_expect(c->tls != NULL, 0)) {
        /* Drain any records already buffered inside OpenSSL before arming another raw socket recv. */
        if (tsdb_tls_handshake_done(c->tls) && tsdb_tls_has_pending_in(c->tls)) {
            if (!tls_pump_in(c))
                return -1; /* tls_pump_in already closed (and may have freed) c or marked eof-draining */
            if (c->recv_inflight || c->closed || c->eof || c->parked)
                return 1;
            if (c->q_bytes > PIPE_CAP || c->q_multi >= MULTI_QUEUED ||
                (!atomic_load(&c->authed) && (c->auth_hold || pre_queued(c) >= 2))) {
                c->held = true;
                return 1;
            }
            if (c->q_head && atomic_load_explicit(&req_mem.held, memory_order_relaxed) > req_budget) {
                park(c, false);
                return 1;
            }
        }
        if (c->held) {
            c->held = false;
            if (c->frame_t0)
                c->frame_t0 = mono_s();
        }
        c->recv_inflight = true;
        if (io == IO_EPOLL) {
            atomic_store_explicit(&c->recv_armed, true, memory_order_release);
            ep_want(c);
            return 1;
        }
#ifndef TSDBD_NO_URING
        struct io_uring_sqe *sqe = sqe_get();
        if (!sqe) {
            c->recv_inflight = false;
            sqe_log_exhausted("recv");
            return 0;
        }
        size_t enc_cap = 0;
        uint8_t *enc_buf = tsdb_tls_enc_in_buf(c->tls, &enc_cap);
        atomic_store_explicit(&c->recv_armed, true, memory_order_release);
        io_uring_prep_recv(sqe, c->fd, enc_buf, enc_cap, 0);
        io_uring_sqe_set_data(sqe, &c->recv_ev);
#endif
        return 1;
    }
    in_shrink(c);
    size_t want = RECV_MIN_FREE;
    uint32_t flen;
    if (c->in.len >= 4 && (memcpy(&flen, c->in.p + c->in_pad, 4), 4 + (size_t)flen > c->in.len)) {
        size_t rest = 4 + (size_t)flen - c->in.len;
        /* a large frame: the rest, into the buffer reserved for it; a small one: room for at least its rest,
         * which parse reserved, so the buffer never grows past IN_KEEP uncounted */
        want = 4 + (size_t)flen > IN_KEEP || rest < want ? rest : want;
    }
    if (in_reserve(c, want) != 0)
        return 1;
    in_account(c);
    if (c->held) { /* the wait was the server's: the client gets the whole deadline again */
        c->held = false;
        if (c->frame_t0)
            c->frame_t0 = mono_s();
    }
    c->recv_inflight = true;
    if (c->rdma_active) {
        atomic_store_explicit(&c->recv_armed, true, memory_order_release);
        rdma_queue_ready(c);
        return 1;
    }
    if (io == IO_EPOLL) {
        atomic_store_explicit(&c->recv_armed, true, memory_order_release);
        ep_want(c);
        return 1;
    }
#ifndef TSDBD_NO_URING
    struct io_uring_sqe *sqe = sqe_get();
    if (!sqe) {
        c->recv_inflight = false;
        sqe_log_exhausted("recv");
        return 0;
    }
    atomic_store_explicit(&c->recv_armed, true, memory_order_release);
    io_uring_prep_recv(sqe, c->fd, c->in.p + c->in_pad + c->in.len, recv_room(c), 0);
    io_uring_sqe_set_data(sqe, &c->recv_ev);
#endif
    return 1;
}

static bool submit_send(conn *c)
{
    if (c->send_inflight || c->closed)
        return true;
    if (__builtin_expect(c->tls != NULL, 0)) {
        if (tsdb_tls_handshake_done(c->tls) && !tsdb_tls_has_pending_out(c->tls)) {
            if (c->sent == c->sending.len) {
                pthread_mutex_lock(&c->lock);
                if (c->out.len > 0) {
                    buf t = c->sending;
                    c->sending = c->out;
                    c->out = t;
                    c->out.len = 0;
                } else {
                    c->sending.len = 0;
                }
                c->notified = false;
                c->tx_loop = c->sending.len > 0;
                atomic_store_explicit(&c->out_pending, false, memory_order_relaxed);
                if (c->out_waiters > 0)
                    pthread_cond_broadcast(&c->cv);
                pthread_mutex_unlock(&c->lock);
                c->sent = 0;
            }
            if (c->sent < c->sending.len) {
                /* Encrypt up to 256 KiB per send batch so huge replies stream with bounded ciphertext memory. */
                size_t left = c->sending.len - c->sent;
                size_t chunk = left > (256u << 10) ? (256u << 10) : left;
                ssize_t w = tsdb_tls_write(c->tls, c->sending.p + c->sent, chunk);
                if (w > 0)
                    c->sent += (size_t)w;
                else if (w == TSDB_TLS_ERR)
                    return false;
            }
        }
        if (tsdb_tls_drain_wbio(c->tls) != 0)
            return false;
        size_t out_len = 0;
        const uint8_t *out_ptr = tsdb_tls_enc_out_ptr(c->tls, &out_len);
        (void)out_ptr; /* unused when TSDBD_NO_URING */
        if (out_len == 0) {
            if (c->sent == c->sending.len)
                buf_shrink(&c->sending);
            return true;
        }
        c->send_inflight = true;
        if (!c->tx_win) {
            c->tx_win = true;
            c->tx_t0 = mono_ms();
            c->tx_base = -1;
        }
        if (io == IO_EPOLL) {
            ep_want(c);
            return true;
        }
#ifndef TSDBD_NO_URING
        struct io_uring_sqe *sqe = sqe_get();
        if (!sqe) {
            c->send_inflight = false;
            sqe_log_exhausted("send");
            return false;
        }
        io_uring_prep_send(sqe, c->fd, out_ptr, out_len, MSG_NOSIGNAL);
        io_uring_sqe_set_data(sqe, &c->send_ev);
#endif
        return true;
    }
    if (c->sent == c->sending.len) {
        struct plr_conn *activate_rdma = NULL;
        /* take whatever the worker produced since the last send */
        pthread_mutex_lock(&c->lock);
        if (c->tx_worker) {
            /* the worker is sending `out` itself; it tells us of whatever it leaves */
            c->notified = false;
            c->tx_loop = false;
            pthread_mutex_unlock(&c->lock);
            c->sent = c->sending.len = 0;
            return true;
        }
        if (c->out.len > 0) {
            buf t = c->sending;
            c->sending = c->out;
            c->out = t;
            c->out.len = 0;
        } else {
            c->sending.len = 0;
            if (c->pending_rdma) {
                activate_rdma = c->pending_rdma;
                c->pending_rdma = NULL;
                memcpy(c->rdma_token, c->pending_rdma_token, TSDB_RDMA_TOKEN_LEN);
            }
        }
        c->notified = false;
        c->tx_loop = c->sending.len > 0;
        atomic_store_explicit(&c->out_pending, false, memory_order_relaxed);
        if (c->out_waiters > 0)
            pthread_cond_broadcast(&c->cv);
        pthread_mutex_unlock(&c->lock);
        c->sent = 0;
        if (activate_rdma) {
            buf_shrink(&c->sending);
            c->rdma_hold = false;
            return rdma_activate(c, activate_rdma); /* false: the caller closes, once */
        }
        if (c->sending.len == 0) {
            buf_shrink(&c->sending);
            return true;
        }
    }
    c->send_inflight = true;
    if (!c->tx_win) { /* the window runs across sends: a send that took a few bytes is not progress by itself */
        c->tx_win = true;
        c->tx_t0 = mono_ms();
        c->tx_base = -1; /* the first tick's reading is the baseline, not progress */
    }
    if (c->rdma_active) {
        rdma_queue_ready(c);
        return true;
    }
    if (io == IO_EPOLL) {
        ep_want(c);
        return true;
    }
#ifndef TSDBD_NO_URING
    struct io_uring_sqe *sqe = sqe_get();
    if (!sqe) {
        c->send_inflight = false;
        sqe_log_exhausted("send");
        return false;
    }
    io_uring_prep_send(sqe, c->fd, c->sending.p + c->sent, c->sending.len - c->sent, MSG_NOSIGNAL);
    io_uring_sqe_set_data(sqe, &c->send_ev);
#endif
    return true;
}

static void dispatch(conn *c)
{
    if (c->busy || !c->q_head)
        return;
    req *r = c->q_head;
    c->q_head = r->next;
    if (!c->q_head)
        c->q_tail = NULL;
    r->next = NULL;
    c->q_bytes -= PIPE_COST(r);
    if (cancelable(r->op)) { /* the queue's order, so it is the first of them */
        c->mq_head = r->mnext;
        if (!c->mq_head)
            c->mq_tail = NULL;
        r->mnext = NULL;
        c->q_multi--;
    }
    c->busy = true;
    c->run_id = r->id;
    c->run_op = r->op;
    atomic_store(&c->cancel_running, r->cancelled || (c->eof && r->op == TSDB_OP_FEED_SUBSCRIBE));
    pthread_mutex_lock(&workq.lock);
    if (workq.tail)
        workq.tail->next = r;
    else
        workq.head = r;
    workq.tail = r;
    pthread_mutex_unlock(&workq.lock);
    /* after the unlock: a worker woken while the lock is held blocks on it at once, and the unlock must wake it a
     * second time (with many short requests a quarter of the event loop's time) */
    pthread_cond_signal(&workq.cv);
}

/* Closes the descriptor and frees c. A connection still in the epoll ready
 * list is only marked dead: ep_round frees it when it comes out. */
static void conn_free(conn *c)
{
    nconns--;
    metrics_conn_closed();
    if (c->tn_conn_on) {
        tn_conn_close(c->tn_conn_slot);
        c->tn_conn_on = false;
    }
    if (c->hook_conn_on) {
        if (g_hooks && g_hooks->on_conn_close)
            g_hooks->on_conn_close(g_hooks->ctx, c->hook_conn_slot);
        c->hook_conn_on = false;
    }
    if (c->prev)
        c->prev->next = c->next;
    else
        conns = c->next;
    if (c->next)
        c->next->prev = c->prev;
    while (c->q_head) {
        req *r = c->q_head;
        c->q_head = r->next;
        req_free(r);
    }
    c->q_tail = c->mq_head = c->mq_tail = NULL;
    c->q_multi = 0;
    unpark(c);
    rx_buf_free(c->in.p, c->in.cap);
    c->in = (buf){0};
    c->in_pad = 0;
    in_account(c);
    if (io == IO_EPOLL && c->rdma_fd >= 0) {
        epoll_ctl(epfd, EPOLL_CTL_DEL, c->rdma_fd, NULL);
        if ((size_t)c->rdma_fd < fd_conn_cap)
            fd_conn[c->rdma_fd] = NULL;
    }
    if (c->rdma) {
        plr_conn_free(c->rdma);
        c->rdma = NULL;
        c->rdma_tr = NULL;
        c->rdma_fd = -1;
    }
    if (c->pending_rdma) {
        plr_conn_free(c->pending_rdma);
        c->pending_rdma = NULL;
    }
    if (c->tls) {
        tsdb_tls_conn_free(c->tls);
        c->tls = NULL;
    }
    if (io == IO_EPOLL && (size_t)c->fd < fd_conn_cap)
        fd_conn[c->fd] = NULL; /* before close: the number may come back for the next connection */
    close(c->fd);
    free(c->out.p);
    free(c->sending.p);
    auth_conn_free(&c->auth); /* no lock: the event loop never waits for auth_mu */
    pthread_mutex_destroy(&c->lock);
    pthread_cond_destroy(&c->cv);
    if (c->in_ready || c->rdma_in_ready || c->rdma_in_dirty || c->rdma_in_step)
        c->dead = true;
    else
        free(c);
}

/* Starts closing; the memory goes once nothing refers to it any more. Requests
 * already received still run, one by one, with their replies dropped: a client
 * that pipelines inserts and closes without reading the acknowledgements should
 * not lose them depending on how far the server had got. */
static void conn_close(conn *c)
{
    if (!c->closed) {
        c->closed = true;
        pthread_mutex_lock(&c->lock);
        atomic_store(&c->closing, true);
        if (c->out_waiters > 0)
            pthread_cond_broadcast(&c->cv); /* a worker waiting for output space gives up */
        pthread_mutex_unlock(&c->lock);
        shutdown(c->fd, SHUT_RDWR); /* completes the outstanding recv / anchor poll (io_uring) */
        if (io == IO_EPOLL) {
            c->recv_inflight = c->send_inflight = false; /* only wanted: nothing in the kernel to complete */
            atomic_store_explicit(&c->recv_armed, false, memory_order_release);
        } else if (c->rdma_active) {
            c->recv_inflight = c->send_inflight = false;
            atomic_store_explicit(&c->recv_armed, false, memory_order_release);
#ifndef TSDBD_NO_URING
            if (c->rdma_poll_armed) {
                struct io_uring_sqe *sqe = sqe_get();
                if (sqe) {
                    io_uring_prep_poll_remove(sqe, (uint64_t)(uintptr_t)&c->rdma_ev);
                    io_uring_sqe_set_data(sqe, &nop_ev);
                }
            }
#endif
        }
    }
    dispatch(c);
    if (!c->busy && !c->q_head && !c->recv_inflight && !c->send_inflight &&
        !c->rdma_poll_armed && !c->anchor_poll_armed)
        conn_free(c);
}

/* After the client's end of stream: close once every request has been answered. */
static void finish_if_drained(conn *c)
{
    if (c->eof && c->busy && c->run_op == TSDB_OP_FEED_SUBSCRIBE)
        atomic_store(&c->cancel_running, true); /* it would never be answered in full: nobody is there to stop it */
    if (c->eof && !c->closed && !c->busy && !c->q_head && !c->send_inflight &&
        (!c->tls || (c->sent == c->sending.len && !tsdb_tls_has_pending_out(c->tls))))
        conn_close(c);
}

/* Splits received bytes into requests. Returns 0, -1 on a protocol error, or 1 when the frame begun needs a
 * buffer that the request memory cannot have yet (the connection is then parked, unread). */
/* CANCEL: the QUERY_MULTI with that id ends after the series in flight, whether a worker runs it or it waits in
 * the connection's queue. Main thread. */
static void cancel_multi(conn *c, uint32_t id)
{
    for (req *r = c->mq_head; r; r = r->mnext)
        if (r->id == id)
            r->cancelled = true;
    if (c->busy && cancelable(c->run_op) && c->run_id == id)
        atomic_store(&c->cancel_running, true);
}

/* Requests waiting on a connection that has not logged in: at most two (A5), so a short walk. */
static size_t pre_queued(const conn *c)
{
    size_t n = 0;
    for (const req *r = c->q_head; r && n < 2; r = r->next)
        n++;
    return n;
}

static int parse(conn *c)
{
    size_t off = 0;
    int rc = 0;
    bool consumed = false;
    if (atomic_load(&c->auth_end)) {
        /* A worker set auth_end before it sent TSDB_ERR_AUTH (a failed login, a dropped user), so a client that
         * has read that answer cannot have a frame parsed any more: the connection closes, as take_notes does
         * once the worker's done note arrives. Without this the frame sent in the window between the reply and
         * the note was answered AUTH again, and the connection stayed open as long as the client kept sending. */
        c->eof = true;
        c->in.len = 0;
        c->in_pad = 0;
        c->frame_t0 = 0;
        return 0;
    }
    while (c->in.len - off >= 4) {
        uint8_t *base = c->in.p + c->in_pad;
        uint32_t flen;
        memcpy(&flen, base + off, 4);
        if (flen < 5 || flen > TSDB_MAX_FRAME)
            return -1;
        bool pre = !atomic_load(&c->authed); /* before login (A5) */
        if (pre && 4 + (size_t)flen > TSDB_PRELOGIN_MAX) {
            metrics_login(METRICS_LOGIN_REFUSED); /* closed before any of it is buffered */
            return -1;
        }
        if (pre && (c->auth_hold || pre_queued(c) >= 2))
            break; /* read on once the login has moved on (on_wake) */
        size_t need = 4 + (size_t)flen;
        if (c->in.len - off < need) {
            /* make room for the whole frame up front: exactly (+ IN_HDR_PAD for 16-byte payload alignment), for a
             * large one, which request memory counts */
            if (off) {
                memmove(base, base + off, c->in.len - off);
                c->in.len -= off;
                off = 0;
            }
            if ((size_t)c->in_pad + need > c->in.cap) {
                if (need > IN_KEEP) {
                    size_t alloc_sz = IN_HDR_PAD + need;
                    size_t held = atomic_load_explicit(&req_mem.held, memory_order_relaxed) - c->in_charged;
                    if (held && held + alloc_sz > req_budget) {
                        rc = 1;
                        break;
                    }
                    size_t new_cap = 0;
                    uint8_t *p = rx_buf_alloc(alloc_sz, &new_cap, held);
                    if (!p)
                        return -1;
                    if (c->in.len)
                        memcpy(p + IN_HDR_PAD, c->in.p + c->in_pad, c->in.len);
                    rx_buf_free(c->in.p, c->in.cap);
                    c->in.p = p;
                    c->in.cap = new_cap;
                    c->in_pad = IN_HDR_PAD;
                } else if (in_reserve(c, need - c->in.len) != 0) {
                    return -1;
                }
                in_account(c);
            }
            break;
        }
        if (pre && base[off + 8] == TSDB_OP_CANCEL) {
            metrics_login(METRICS_LOGIN_REFUSED); /* nothing to cancel before login: a client that does not speak it */
            return -1;
        }
        if (base[off + 8] == TSDB_OP_CANCEL) { /* no reply, and it must not wait behind the query it stops */
            if (flen == 9) {
                uint32_t target;
                memcpy(&target, base + off + 9, 4);
                cancel_multi(c, target);
            } else {
                metrics_error(TSDB_ERR_INVALID); /* no reply to send it in, but a client's bug shows */
            }
            metrics_request_end(TSDB_OP_CANCEL, metrics_request_begin(TSDB_OP_CANCEL));
            off += need;
            consumed = true;
            continue;
        }
        size_t plen = (size_t)flen - 5;
        uint32_t rid;
        memcpy(&rid, base + off + 4, 4);
        uint8_t rop = base[off + 8];
        req *r;
        bool zerocopy = need > IN_KEEP && off == 0 && c->in.len == need &&
                        ((uintptr_t)(base + 9) & 15u) == 0;
        if (zerocopy) {
            /* Transfer ownership of the whole large receive buffer directly to r with zero copy. */
            r = malloc(sizeof *r);
            if (!r)
                return -1;
            *r = (req){.c = c, .id = rid, .op = rop, .payload = base + 9,
                       .owned_buf = c->in.p, .owned_cap = c->in.cap, .len = plen, .t_arr = now_ns()};
            c->in = (buf){0};
            c->in_pad = 0;
            size_t cost = REQ_COST(r);
            if (cost >= c->in_charged)
                atomic_fetch_add_explicit(&req_mem.held, cost - c->in_charged, memory_order_relaxed);
            else
                atomic_fetch_sub_explicit(&req_mem.held, c->in_charged - cost, memory_order_relaxed);
            c->in_charged = 0;
            c->q_bytes += PIPE_COST(r);
        } else {
            /* Single allocation with inline 16-byte aligned payload for normal and pipelined frames. */
            r = malloc(sizeof *r + (plen ? plen : 1));
            if (!r)
                return -1;
            *r = (req){.c = c, .id = rid, .op = rop, .payload = r->inline_data, .len = plen, .t_arr = now_ns()};
            if (plen)
                memcpy(r->payload, base + off + 9, plen);
            size_t cost = REQ_COST(r);
            atomic_fetch_add_explicit(&req_mem.held, cost, memory_order_relaxed);
            c->q_bytes += PIPE_COST(r);
        }
        if (c->q_tail)
            c->q_tail->next = r;
        else
            c->q_head = r;
        c->q_tail = r;
        if (cancelable(r->op)) {
            if (c->mq_tail)
                c->mq_tail->mnext = r;
            else
                c->mq_head = r;
            c->mq_tail = r;
            c->q_multi++;
        }
        consumed = true;
        if (!zerocopy)
            off += need;
        if ((r->op == TSDB_OP_HELLO && hello_refused(r->payload, r->len)) ||
            (pre && r->op != TSDB_OP_HELLO && r->op != TSDB_OP_AUTH_START && r->op != TSDB_OP_AUTH_CONTINUE)) {
            /* an older client: nothing it sends after this can be read right. It hears INVALID, then the
             * connection closes as at its end of stream (finish_if_drained). An op before login likewise hears
             * TSDB_ERR_AUTH (the worker's auth_check), and nothing after it is read. */
            c->eof = true;
            off = c->in.len;
            break;
        }
        if (pre && r->op == TSDB_OP_AUTH_CONTINUE) {
            c->auth_hold = true; /* what follows is read as the login's outcome allows */
            break;
        }
        if (r->op == TSDB_OP_RDMA_UPGRADE && !c->rdma_active && !c->tls) {
            c->rdma_hold = true; /* hold TCP recv until RDMA_UPGRADE reply finishes or fails */
            break;
        }
        if (zerocopy)
            break;
    }
    if (off) {
        if (c->in.len > off)
            memmove(c->in.p + c->in_pad, c->in.p + c->in_pad + off, c->in.len - off);
        else
            c->in_pad = 0;
        c->in.len -= off;
    }
    /* the deadline runs from the first byte of each frame */
    c->frame_t0 = c->in.len == 0 ? 0 : consumed || !c->frame_t0 ? mono_s() : c->frame_t0;
    return rc;
}

/* Before login, frames received past the two queued ones (A5) wait in c->in, and no more bytes may come to have
 * them parsed: they are parsed as a dispatch opens the window, so a third pipelined frame is answered (one past
 * the window: AUTH, then the close) instead of waiting for --login-timeout. Never while a recv may still write into
 * c->in. parse's result. */
static int pre_reparse(conn *c)
{
    if (atomic_load(&c->authed) || c->auth_hold || c->eof || c->closed || c->recv_inflight || c->in.len < 4 ||
        pre_queued(c) >= 2)
        return 0;
    int pr = parse(c);
    if (pr > 0)
        park(c, true);
    if (pr >= 0)
        dispatch(c);
    return pr;
}

/* Pumps TLS handshake and decrypted plaintext from c->tls into c->in / parse() / dispatch().
 * Returns true if the connection remains open, false if it was closed or marked eof-draining for an alert. */
static bool tls_pump_in(conn *c)
{
    if (!tsdb_tls_handshake_done(c->tls)) {
        int hr = tsdb_tls_handshake(c->tls);
        if (hr == TSDB_TLS_ERR) {
            if (getenv("TSDBD_DEBUG")) {
                char te[256];
                tsdb_tls_last_error(te, sizeof te);
                fprintf(stderr, "tsdbd: connection %d: TLS handshake failed: %s\n", c->fd, te);
            }
            /* Flush any TLS alert OpenSSL queued into wbio before closing. */
            c->eof = true;
            atomic_store_explicit(&c->peer_eof, true, memory_order_release);
            if (!submit_send(c)) {
                conn_close(c);
                return false;
            }
            finish_if_drained(c);
            return false;
        }
        if (!submit_send(c)) {
            conn_close(c);
            return false;
        }
        if (hr != TSDB_TLS_OK)
            return true;
        const uint8_t *cb = NULL;
        size_t cbl = tsdb_tls_channel_binding(c->tls, &cb);
        auth_conn_set_tls_cb(&c->auth, cb, cbl);
    }
    while (!c->closed && !c->eof && !c->parked) {
        if (c->q_bytes > PIPE_CAP || c->q_multi >= MULTI_QUEUED ||
            (!atomic_load(&c->authed) && (c->auth_hold || pre_queued(c) >= 2))) {
            c->held = true;
            break;
        }
        if (c->q_head && atomic_load_explicit(&req_mem.held, memory_order_relaxed) > req_budget) {
            park(c, false);
            break;
        }
        in_shrink(c);
        size_t want = RECV_MIN_FREE;
        uint32_t flen;
        if (c->in.len >= 4 && (memcpy(&flen, c->in.p + c->in_pad, 4), 4 + (size_t)flen > c->in.len)) {
            size_t rest = 4 + (size_t)flen - c->in.len;
            want = 4 + (size_t)flen > IN_KEEP || rest < want ? rest : want;
        }
        if (in_reserve(c, want) != 0)
            break;
        in_account(c);
        size_t room = recv_room(c);
        ssize_t n = tsdb_tls_read(c->tls, c->in.p + c->in_pad + c->in.len, room);
        if (!c->send_inflight && tsdb_tls_has_pending_out(c->tls)) {
            if (!submit_send(c)) {
                conn_close(c);
                return false;
            }
        }
        if (n > 0) {
            c->in.len += (size_t)n;
            int pr = parse(c);
            if (pr < 0) {
                if (getenv("TSDBD_DEBUG"))
                    fprintf(stderr, "tsdbd: connection %d: protocol error\n", c->fd);
                conn_close(c);
                return false;
            }
            if (pr > 0) {
                park(c, true);
                break;
            }
            in_shrink(c);
            dispatch(c);
            if (pre_reparse(c) < 0) {
                conn_close(c);
                return false;
            }
            continue;
        }
        if (n == 0) {
            c->eof = true;
            atomic_store_explicit(&c->peer_eof, true, memory_order_release);
            finish_if_drained(c);
            return false; /* c may have been freed by finish_if_drained; never read c after this */
        }
        if (n == TSDB_TLS_WANT_READ || n == TSDB_TLS_WANT_WRITE)
            break;
        /* TLS record / protocol error: flush any alert and close. */
        if (getenv("TSDBD_DEBUG")) {
            char te[256];
            tsdb_tls_last_error(te, sizeof te);
            fprintf(stderr, "tsdbd: connection %d: TLS read error: %s\n", c->fd, te);
        }
        c->eof = true;
        atomic_store_explicit(&c->peer_eof, true, memory_order_release);
        if (!submit_send(c)) {
            conn_close(c);
            return false;
        }
        finish_if_drained(c);
        return false;
    }
    return true;
}

/* A recv finished: res bytes arrived (0: end of stream), or -errno. */
static void on_recv(conn *c, ssize_t res)
{
    c->recv_inflight = false;
    atomic_store_explicit(&c->recv_armed, false, memory_order_release);
    if (res == 0 && !c->closed) { /* end of stream: what was received still gets its replies */
        if (getenv("TSDBD_DEBUG"))
            fprintf(stderr, "tsdbd: connection %d: recv end\n", c->fd);
        c->eof = true;
        atomic_store_explicit(&c->peer_eof, true, memory_order_release);
        finish_if_drained(c);
        return;
    }
    if (res < 0 || c->closed) {
        if (getenv("TSDBD_DEBUG") && !c->closed)
            fprintf(stderr, "tsdbd: connection %d: recv %s\n", c->fd, strerror((int)-res));
        conn_close(c);
        return;
    }
    if (__builtin_expect(c->tls != NULL, 0)) {
        if (tsdb_tls_feed_enc_in(c->tls, (size_t)res) != 0) {
            conn_close(c);
            return;
        }
        if (!tls_pump_in(c))
            return;
        if (submit_recv(c) == 0)
            conn_close(c);
        return;
    }
    c->in.len += (size_t)res;
    int pr = parse(c);
    if (pr < 0) {
        if (getenv("TSDBD_DEBUG"))
            fprintf(stderr, "tsdbd: connection %d: protocol error\n", c->fd);
        conn_close(c);
        return;
    }
    if (pr > 0)
        park(c, true);
    in_shrink(c); /* a large frame's buffer goes once the frame is parsed */
    dispatch(c);
    if (pre_reparse(c) < 0) {
        conn_close(c);
        return;
    }
    if (submit_recv(c) == 0)
        conn_close(c);
}

/* Reads again from parked connections while request memory allows: each at most once a call (one that still
 * cannot have its frame's buffer goes back to the end). */
static void unpark_some(void)
{
    conn *last = park_tail;
    while (park_head && atomic_load_explicit(&req_mem.held, memory_order_relaxed) < req_budget) {
        conn *c = park_head;
        bool frame = c->park_frame, end = c == last;
        unpark(c);
        int pr = frame ? parse(c) : 0;
        if (pr < 0) {
            conn_close(c);
        } else {
            if (pr > 0)
                park(c, true);
            dispatch(c);
            if (submit_recv(c) == 0)
                conn_close(c);
        }
        if (end)
            break;
    }
}

/* Bytes a TCP connection's socket buffers would have taken without a reader; an RDMA connection has no such buffer
 * (its credits are a few receive slots), so on_tick leaves its output unwatched while no more than this waits. */
#define RDMA_UNREAD_SLACK (256u << 10)

/* The reply bytes waiting on rdma-active c: what is being sent and what the workers queued. Event loop thread. */
static bool rdma_unread_small(conn *c)
{
    pthread_mutex_lock(&c->lock);
    size_t pending = (c->sending.len - c->sent) + c->out.len;
    pthread_mutex_unlock(&c->lock);
    return pending <= RDMA_UNREAD_SLACK;
}

/* Once a second: closes connections whose frame was started frame_timeout_s ago and is still incomplete while
 * the server waits for its bytes (not one parked or held back by its own pipeline), and those whose output has
 * not moved for send_timeout_s. Run after the events that came with it (ep_loop, uring_loop). */
static const char *test_loop_stall; /* TSDBD_TEST_LOOP_STALL: the loop stalls in on_tick while this file exists */

static void on_tick(void)
{
    tick_drain();
#ifdef TSDB_TEST_HOOKS
    test_leak_tick();
#endif
    while (test_loop_stall && access(test_loop_stall, F_OK) == 0 && !stopping) { /* tests: a hung serving loop */
        struct timespec d = {0, 50000000};
        nanosleep(&d, NULL);
    }
    int64_t now = mono_s(), now_ms = mono_ms();
    static int64_t logged;
    static int64_t login_logged;
    static int64_t send_logged;
    /* Ticks come every second. A longer gap means the server itself did not run (SIGSTOP, a frozen cgroup such as
     * `podman pause`, a stalled host): that time is not the client's, so every deadline moves on by it, as time
     * the server held a connection unread does not count against its frame. Otherwise the first tick after a
     * stall longer than a timeout would close every connection in mid-reply or mid-frame, before the loop has
     * even seen what their clients did meanwhile. */
    static int64_t last_tick;
    int64_t stall = last_tick && now - last_tick > 2 ? now - last_tick - 1 : 0;
    last_tick = now;
    if (start_ppid && getppid() != start_ppid && !stopping) { /* reparented: the parent is gone */
        fprintf(stderr, "tsdbd: --exit-with-parent: parent %d exited, stopping\n", (int)start_ppid);
        stopping = 1; /* as SIGTERM: the loop ends, requests in progress finish, the memtable is flushed */
        wake_signal();
    }
    for (conn *c = conns, *next; c; c = next) {
        next = c->next;
        if (stall) {
            c->t_open += stall;
            c->tx_t0 += stall * 1000;
            if (c->frame_t0)
                c->frame_t0 += stall;
        }
        if (!c->closed && (!atomic_load(&c->authed) || (c->tls && !tsdb_tls_handshake_done(c->tls))) &&
            now - c->t_open >= login_timeout_s) {
            if (login_logged != now) {
                login_logged = now;
                fprintf(stderr, "tsdbd: connection closed: not logged in after %d s\n", login_timeout_s);
            }
            metrics_login(METRICS_LOGIN_TIMEOUT);
            conn_close(c);
            continue;
        }
        if (c->frame_t0 && c->recv_inflight && !c->closed && now - c->frame_t0 > frame_timeout_s) {
            if (logged != now) {
                logged = now;
                fprintf(stderr, "tsdbd: connection closed: a frame incomplete after %d s\n", frame_timeout_s);
            }
            conn_close(c);
            continue;
        }
        /* Output that is not being read: the one place that decides, for a worker waiting for output space
         * (out_wait, which this wakes through conn_close) and for a reply that fit whole in the two buffers alike
         * (which would otherwise hold up to 2 x (OUT_CAP + OUT_PIECE) for as long as the client keeps the socket
         * open). A send completes (io_uring) or the socket turns writable (epoll) only once about a third of its
         * send buffer is free, over a megabyte when the kernel has grown it, so a client reading slowly but
         * steadily moves no send for long: what the client has consumed is asked of the socket instead (bytes
         * handed to it minus SIOCOUTQ, its unsent and unacknowledged bytes). A window of --send-timeout seconds
         * must see at least SEND_MIN_RATE bytes a second consumed, else the connection is closed; a window that
         * has seen that starts again. Any change of the queue used to count, so a client reading a few bytes a
         * minute held a worker (and up to 18 MB of buffers) as long as it liked (review m1). */
        if (c->send_inflight && !c->closed && c->rdma_active && rdma_unread_small(c)) {
            /* A client over RDMA holds at most its receive slots (4 to 8 replies), where a TCP socket buffer absorbs
             * hundreds of kilobytes: one that pipelined a batch and works on before it reads it must not lose its
             * connection for that. The window starts again when the backlog grows past a socket buffer's worth. */
            c->tx_t0 = now_ms;
            c->tx_base = -1;
        } else if (c->send_inflight && !c->closed) {
            int q;
            if (sock_outq(c->fd, &q) == 0) {
                int64_t acked = atomic_load_explicit(&c->tx_total, memory_order_relaxed) - q;
                send_window_note(&c->tx_t0, &c->tx_base, acked, now_ms, send_timeout_s);
            }
        } else
            c->tx_win = false;
        if (c->send_inflight && !c->closed && send_window_expired(c->tx_t0, now_ms, send_timeout_s)) {
            if (send_logged != now) {
                send_logged = now;
                fprintf(stderr, "tsdbd: connection closed: its output did not move for %d s\n", send_timeout_s);
            }
            conn_close(c);
            continue;
        }
        int64_t qdl = atomic_load_explicit(&c->query_deadline_ms, memory_order_relaxed);
        if (qdl > 0 && now_ms >= qdl)
            atomic_store_explicit(&c->cancel_running, true, memory_order_relaxed);
    }
    unpark_some();
}

/* A send finished: res bytes went out, or -errno. */
static void on_send(conn *c, ssize_t res)
{
    c->send_inflight = false;
    if (res < 0 || c->closed) {
        if (getenv("TSDBD_DEBUG") && res < 0)
            fprintf(stderr, "tsdbd: connection %d: send %s\n", c->fd, strerror((int)-res));
        conn_close(c);
        return;
    }
    if (__builtin_expect(c->tls != NULL, 0))
        tsdb_tls_enc_out_advance(c->tls, (size_t)res);
    else
        c->sent += (size_t)res;
    atomic_fetch_add_explicit(&c->tx_total, (int64_t)res, memory_order_relaxed);
    if (!submit_send(c)) {
        conn_close(c);
        return;
    }
    finish_if_drained(c);
}

/* A new connection closed for want of memory or of epoll watches: the client
 * only sees it closed, so say why here, at most once a second (a shortage hits
 * every connection of a burst). Event loop thread only. */
static void drop_new_conn(int fd, const char *what, int err)
{
    static time_t last;
    time_t t = time(NULL);
    if (t != last) {
        last = t;
        fprintf(stderr, "tsdbd: connection refused: %s: %s\n", what, strerror(err));
    }
    close(fd);
}

static void on_accept(int fd)
{
    if (nconns >= max_conns) {
        close(fd); /* over the limit: the client sees the connection closed */
        metrics_conn_rejected();
        return;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    conn *c = conn_alloc();
    if (!c) {
        drop_new_conn(fd, "connection", ENOMEM);
        return;
    }
    atomic_store(&c->proto, TSDB_PROTOCOL_MIN);
    if (io == IO_EPOLL) {
        if ((size_t)fd >= fd_conn_cap) {
            size_t cap = fd_conn_cap ? fd_conn_cap : 1024;
            while (cap <= (size_t)fd)
                cap *= 2;
            conn **t = realloc(fd_conn, cap * sizeof *t);
            if (!t) {
                free(c);
                drop_new_conn(fd, "descriptor table", ENOMEM);
                return;
            }
            memset(t + fd_conn_cap, 0, (cap - fd_conn_cap) * sizeof *t);
            fd_conn = t;
            fd_conn_cap = cap;
        }
        struct epoll_event e = {.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET, .data.fd = fd};
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &e) != 0) {
            int err = errno;
            free(c);
            drop_new_conn(fd, "epoll_ctl", err); /* ENOSPC: fs.epoll.max_user_watches */
            return;
        }
        fd_conn[fd] = c;
        c->readable = c->writable = true; /* until a call says otherwise */
    }
    c->fd = fd;
    c->rdma_fd = -1;
    c->n_out = (note){NULL, c, false};
    c->n_done = (note){NULL, c, true};
    c->recv_ev = (ev){EV_RECV, c};
    c->send_ev = (ev){EV_SEND, c};
    c->rdma_ev = (ev){EV_RDMA, c};
    c->anchor_ev = (ev){EV_ANCHOR, c};
    pthread_mutex_init(&c->lock, NULL);
    conn_cv_init(&c->cv);
    auth_conn_init(&c->auth);
    atomic_store(&c->authed, c->auth.state == AS_IN); /* --no-auth: logged in from the start */
    c->t_open = mono_s();
    if (g_tls) {
        c->tls = tsdb_tls_conn_new(g_tls);
        if (!c->tls) {
            pthread_mutex_destroy(&c->lock);
            pthread_cond_destroy(&c->cv);
            auth_conn_free(&c->auth);
            if (io == IO_EPOLL && (size_t)fd < fd_conn_cap)
                fd_conn[fd] = NULL;
            free(c);
            drop_new_conn(fd, "TLS connection", ENOMEM);
            return;
        }
        atomic_store_explicit(&c->no_direct_send, true, memory_order_release);
    }
    c->next = conns;
    if (conns)
        conns->prev = c;
    conns = c;
    nconns++;
    metrics_conn_opened();
    if (submit_recv(c) == 0)
        conn_close(c);
}

static void take_notes(void)
{
    note *top = atomic_exchange_explicit(&note_stack.top, NULL, memory_order_acquire), *batch = NULL;
    while (top) { /* into the order of the pushes */
        note *next = top->next;
        top->next = batch;
        batch = top;
        top = next;
    }
    if (atomic_load_explicit(&new_conns.has_fds, memory_order_acquire)) {
        pthread_mutex_lock(&new_conns.lock);
        int *fds = new_conns.fds;
        size_t nfds = new_conns.n;
        new_conns.fds = NULL;
        new_conns.n = new_conns.cap = 0;
        atomic_store_explicit(&new_conns.has_fds, false, memory_order_relaxed);
        pthread_mutex_unlock(&new_conns.lock);
        for (size_t i = 0; i < nfds; i++)
            on_accept(fds[i]);
        free(fds);
    }
    for (note *nt = batch, *next; nt; nt = next) {
        next = nt->next; /* nt may be pushed again once handled */
        conn *c = nt->c;
        bool done = nt->done;
        if (done)
            c->busy = false;
        else
            atomic_store(&c->out_queued, false);
        if (c->closed) {
            conn_close(c);
            continue;
        }
        if (done && atomic_load(&c->auth_end))
            c->eof = true; /* a failed login or a dropped user: answer what was received, then close */
        if (done && c->auth_hold && c->run_op == TSDB_OP_AUTH_CONTINUE) {
            c->auth_hold = false; /* the login's outcome is set: what the client sent behind it is read now */
            int pr = c->eof ? 0 : parse(c);
            if (pr < 0) {
                conn_close(c);
                continue;
            }
            if (pr > 0)
                park(c, true);
        }
        if (c->rdma_active) {
            rdma_active_round = true;
            rdma_queue_dirty(c);
        }
        if (done && c->rdma_hold && c->run_op == TSDB_OP_RDMA_UPGRADE &&
            !atomic_load_explicit(&c->rdma_upgraded, memory_order_acquire)) {
            c->rdma_hold = false; /* upgrade refused: parse any pipelined TCP frames behind it */
            int pr = c->eof ? 0 : parse(c);
            if (pr < 0) {
                conn_close(c);
                continue;
            }
            if (pr > 0)
                park(c, true);
        }
        /* Fast path on n_done: when no send is in flight, no buffered bytes remain in sending, and the worker did not
         * leave pending bytes in c->out (out_pending is release-stored under c->lock before notify(c, true)), skip
         * submit_send() completely — avoiding c->lock and cv broadcast on every worker-sent reply. */
        if (!c->send_inflight &&
            (!done || c->sent < c->sending.len ||
             atomic_load_explicit(&c->out_pending, memory_order_acquire))) {
            if (!submit_send(c)) {
                conn_close(c);
                continue;
            }
        }
        if (done) {
            dispatch(c);
            if (pre_reparse(c) < 0) {
                conn_close(c);
                continue;
            }
            int sr = submit_recv(c); /* its pipeline may have room again */
            if (sr == 0) {
                conn_close(c);
                continue;
            }
            if (sr < 0)
                continue; /* tls_pump_in already closed (and possibly freed) or marked eof-draining */
        }
        finish_if_drained(c);
    }
    if (park_head)
        unpark_some();
}

static void on_wake(void)
{
    wake_drain();
    take_notes();
}

/* Only the push onto an empty stack writes the eventfd (notify), so a worker preempted between its push and that
 * write would hold up every note pushed after it. The main thread therefore also takes the notes after each round
 * of events when the stack is not empty (one load per round), so the notes that came during a round wait for no
 * such write. The eventfd is left alone here: a count it holds only makes a later on_wake find less to do. */
static void notes_pending(void)
{
    if (atomic_load_explicit(&note_stack.top, memory_order_relaxed))
        take_notes();
}

#ifndef TSDBD_NO_URING
static bool uring_arm_poll(int fd, ev *e, bool *armed)
{
    struct io_uring_sqe *sqe = sqe_get();
    if (!sqe)
        return false;
    io_uring_prep_poll_multishot(sqe, fd, POLLIN);
    io_uring_sqe_set_data(sqe, e);
    *armed = true;
    return true;
}

static void uring_loop(void)
{
    bool wake_armed = false, tick_armed = false;
    while (!stopping) {
        if (!wake_armed && !uring_arm_poll(wake_fd, &wake_ev, &wake_armed)) {
            fprintf(stderr, "tsdbd: io_uring: cannot arm wake poll\n");
            stopping = 1;
            break;
        }
        if (!tick_armed && !uring_arm_poll(tick_fd, &tick_ev, &tick_armed)) {
            fprintf(stderr, "tsdbd: io_uring: cannot arm tick poll\n");
            stopping = 1;
            break;
        }
        if (uring_defer_n == 0) {
            int rc = rdma_ready_head ? io_uring_submit(&ring) : io_uring_submit_and_wait(&ring, 1);
            cluster_loop_stamp(); /* the loop runs: heartbeats may go out (D8) */
            if (rc < 0) {
                if (rc == -EINTR)
                    continue;
                if (rc == -EAGAIN) {
                    if (io_uring_cq_ready(&ring) == 0 && !rdma_ready_head) {
                        struct timespec nap = {0, 1000000L};
                        nanosleep(&nap, NULL);
                        continue;
                    }
                } else if (rc != -EBUSY) {
                    fprintf(stderr, "tsdbd: io_uring_submit_and_wait: %s\n", strerror(-rc));
                    stopping = 1;
                    break;
                }
            }
        } else {
            cluster_loop_stamp();
        }
        uring_drain_cq();
        size_t n = uring_defer_n, bcap = uring_defer_cap;
        uring_ev *batch = uring_defer;
        uring_defer = NULL;
        uring_defer_n = uring_defer_cap = 0;
        bool tick = false;
        for (size_t i = 0; i < n; i++) {
            ev *e = batch[i].e;
            switch (e->type) {
            case EV_WAKE:
                on_wake();
                if (!(batch[i].flags & IORING_CQE_F_MORE)) {
                    wake_armed = false;
                    (void)uring_arm_poll(wake_fd, &wake_ev, &wake_armed);
                }
                break;
            case EV_TICK:
                tick = true;
                if (!(batch[i].flags & IORING_CQE_F_MORE)) {
                    tick_armed = false;
                    (void)uring_arm_poll(tick_fd, &tick_ev, &tick_armed);
                }
                break;
            case EV_RECV: on_recv(e->c, batch[i].res); break;
            case EV_SEND: on_send(e->c, batch[i].res); break;
            case EV_RDMA: {
                conn *rc_c = e->c;
                rc_c->rdma_poll_armed = false;
                rdma_active_round = true;
                if (rc_c->closed || !rc_c->rdma_active) {
                    conn_close(rc_c);
                } else if (plr_conn_take_events(rc_c->rdma) < 0) {
                    conn_close(rc_c);
                } else {
                    rdma_run(rc_c);
                }
                break;
            }
            case EV_ANCHOR: {
                conn *ac = e->c;
                ac->anchor_poll_armed = false;
                if (ac->closed) {
                    conn_close(ac);
                } else {
                    uint8_t b;
                    ssize_t r = recv(ac->fd, &b, 1, MSG_DONTWAIT);
                    if (r < 0 && (errno == EAGAIN || errno == EINTR)) {
                        if (!rdma_arm_anchor(ac))
                            conn_close(ac);
                    } else {
                        /* TCP anchor EOF, error, or illegal byte on anchor: end RDMA connection */
                        if (r == 0) {
                            ac->eof = true;
                            atomic_store_explicit(&ac->peer_eof, true, memory_order_release);
                        }
                        conn_close(ac);
                    }
                }
                break;
            }
            case EV_NOP: break;
            }
        }
        if (!uring_defer) {
            uring_defer = batch;
            uring_defer_cap = bcap;
        } else {
            free(batch);
        }
        rdma_drain_ready();
        if (tick) /* after the batch, as in ep_loop: sends and recvs completed with it count */
            on_tick();
        notes_pending();
        rdma_drain_ready();
        if (!stopping && rdma_dirty_head) {
            if (uring_defer_n == 0 && !rdma_ready_head && !uring_has_pending() &&
                io_uring_sq_ready(&ring) == 0 && crdma_poll_us > 0 && rdma_active_round)
                rdma_busy_poll();
            if (rdma_dirty_head)
                rdma_arm_dirty();
            if (!rdma_ready_head && uring_defer_n == 0 && !uring_has_pending())
                rdma_active_round = false;
        }
    }
    free(uring_defer);
    uring_defer = NULL;
    uring_defer_n = uring_defer_cap = 0;
}
#endif

/* epoll: one round over the connections that were ready when it started.
 * Each ready socket drains up to EP_DRAIN_MAX non-blocking recv/send calls until EAGAIN, short recv,
 * backpressure (recv_inflight/send_inflight cleared) or close, amortizing epoll_wait without starving others.
 * in_ready stays set while one is handled, so it is not queued twice and a close leaves the freeing to this loop. */
#define EP_DRAIN_MAX 8
static void ep_round(void)
{
    for (size_t n = nready; n > 0 && ready_head; n--) {
        conn *c = ready_head;
        ready_head = c->ready_next;
        if (!ready_head)
            ready_tail = NULL;
        nready--;
        for (int iter = 0; iter < EP_DRAIN_MAX && !c->dead && !c->rdma_active && c->recv_inflight && c->readable; iter++) {
            size_t room;
            uint8_t *dst;
            if (__builtin_expect(c->tls != NULL, 0)) {
                dst = tsdb_tls_enc_in_buf(c->tls, &room);
            } else {
                room = recv_room(c);
                dst = c->in.p + c->in_pad + c->in.len;
            }
            ssize_t r = recv(c->fd, dst, room, MSG_DONTWAIT);
            int err = errno;
            if (r < 0 && (err == EAGAIN || err == EWOULDBLOCK)) {
                c->readable = false;
                break;
            }
            if (r < 0 && err == EINTR)
                continue;
            if (r == 0 || (r > 0 && (size_t)r < room && !c->rdhup))
                c->readable = false;
            on_recv(c, r < 0 ? -err : r);
        }
        for (int iter = 0; iter < EP_DRAIN_MAX && !c->dead && !c->rdma_active && c->send_inflight && c->writable; iter++) {
            size_t slen;
            const uint8_t *src;
            if (__builtin_expect(c->tls != NULL, 0)) {
                src = tsdb_tls_enc_out_ptr(c->tls, &slen);
            } else {
                src = c->sending.p + c->sent;
                slen = c->sending.len - c->sent;
            }
            ssize_t r = send(c->fd, src, slen, MSG_NOSIGNAL | MSG_DONTWAIT);
            int err = errno;
            if (r < 0 && (err == EAGAIN || err == EWOULDBLOCK)) {
                c->writable = false;
                break;
            }
            if (r < 0 && err == EINTR)
                continue;
            on_send(c, r < 0 ? -err : r);
        }
        c->in_ready = false;
        if (c->dead) {
            if (!c->rdma_in_ready && !c->rdma_in_dirty && !c->rdma_in_step)
                free(c);
        } else
            ep_want(c);
    }
}

static void ep_loop(void)
{
    struct epoll_event evs[256];
    while (!stopping) {
        int n = epoll_wait(epfd, evs, 256, (ready_head || rdma_ready_head) ? 0 : -1);
        bool tick = false;
        cluster_loop_stamp(); /* the loop runs: heartbeats may go out (D8) */
        if (n < 0) {
            if (errno != EINTR) {
                perror("tsdbd: epoll_wait");
                stopping = 1;
            }
            continue;
        }
        for (int i = 0; i < n; i++) {
            int fd = evs[i].data.fd;
            if (fd == wake_fd) {
                on_wake();
                continue;
            }
            if (fd == tick_fd) {
                tick = true;
                continue;
            }
            conn *c = (size_t)fd < fd_conn_cap ? fd_conn[fd] : NULL;
            if (!c)
                continue;
            if (c->rdma_active && fd == c->rdma_fd) {
                rdma_active_round = true;
                if (plr_conn_take_events(c->rdma) < 0)
                    conn_close(c);
                else
                    rdma_queue_ready(c);
                continue;
            }
            uint32_t m = evs[i].events;
            if (c->rdma_active) {
                /* TCP anchor event: EOF, error, or unexpected data byte closes the upgraded connection. */
                uint8_t b;
                ssize_t r = recv(c->fd, &b, 1, MSG_DONTWAIT);
                if (r >= 0 || (errno != EAGAIN && errno != EINTR) || (m & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))) {
                    if (r == 0 || (m & (EPOLLRDHUP | EPOLLHUP))) {
                        c->eof = true;
                        atomic_store_explicit(&c->peer_eof, true, memory_order_release);
                    }
                    conn_close(c);
                }
                continue;
            }
            if (m & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                c->rdhup = true; /* recv no longer blocks, and no further edge may come */
                atomic_store_explicit(&c->peer_eof, true, memory_order_release);
            }
            if (m & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR))
                c->readable = true;
            if (m & (EPOLLOUT | EPOLLHUP | EPOLLERR))
                c->writable = true;
            ep_want(c);
        }
        ep_round();
        rdma_drain_ready();
        /* the deadlines after the round: what this epoll_wait reported (a socket drained, a frame's bytes) counts */
        if (tick)
            on_tick();
        notes_pending();
        rdma_drain_ready();
        if (!stopping && rdma_dirty_head) {
            if (!ready_head && !rdma_ready_head && crdma_poll_us > 0 && rdma_active_round)
                rdma_busy_poll();
            if (rdma_dirty_head)
                rdma_arm_dirty();
            if (!rdma_ready_head && !ready_head)
                rdma_active_round = false;
        }
    }
}

static size_t workers_now(void)
{
    pthread_mutex_lock(&workq.lock);
    size_t n = (size_t)workq.running_workers;
    pthread_mutex_unlock(&workq.lock);
    return n;
}

/* Accepts connections until the listening socket is shut down. */
static void *accept_main(void *arg)
{
    int lfd = *(int *)arg;
#ifdef __APPLE__ /* shutdown() does not wake an accept() there: poll, and look at `stopping` between the waits */
    fcntl(lfd, F_SETFL, fcntl(lfd, F_GETFL) | O_NONBLOCK);
#endif
    for (;;) {
#ifdef __APPLE__
        struct pollfd pf = {.fd = lfd, .events = POLLIN};
        if (stopping)
            return NULL;
        int pr = poll(&pf, 1, 100);
        if (pr < 0 && errno != EINTR)
            return NULL;
        if (pr <= 0)
            continue;
        if (pf.revents & (POLLHUP | POLLERR | POLLNVAL))
            return NULL;
#endif
#ifdef __APPLE__ /* MSG_DONTWAIT does not stop a send on a blocking socket there: the event loop would wait for a client
                  * that does not read. The sockets themselves must be non-blocking. */
        int fd = accept4(lfd, NULL, NULL, SOCK_CLOEXEC | SOCK_NONBLOCK);
#else
        int fd = accept4(lfd, NULL, NULL, SOCK_CLOEXEC);
#endif
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED)
                continue;
#ifdef __APPLE__
            if (errno == EAGAIN)
                continue;
#endif
            if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
                struct timespec d = {0, 10000000}; /* out of descriptors: let some close */
                nanosleep(&d, NULL);
                continue;
            }
            return NULL; /* EINVAL: shut down */
        }
        pthread_mutex_lock(&new_conns.lock);
        if (new_conns.n == new_conns.cap) {
            new_conns.cap = new_conns.cap ? new_conns.cap * 2 : 64;
            new_conns.fds = realloc(new_conns.fds, new_conns.cap * sizeof *new_conns.fds);
            if (!new_conns.fds)
                abort();
        }
        new_conns.fds[new_conns.n++] = fd;
        atomic_store_explicit(&new_conns.has_fds, true, memory_order_release);
        pthread_mutex_unlock(&new_conns.lock);
        wake_signal();
    }
}

static atomic_bool db_failed;
#ifdef TSDB_TEST_HOOKS
static char fail_root_path[4200]; /* TSDB_CLUSTER_TEST fail_root_file=1: <dir>/failroot triggers root fail-stop */
#endif

/* Polls tsdb_failed: a failure can come from any worker or from a background
 * thread of the library, with no request to report it. */
static void *failwatch_main(void *arg)
{
    int lfd = *(int *)arg;
    char msg[512];
    while (!stopping) {
        int triggered = dom_failwatch(msg, sizeof msg);
#ifdef TSDB_TEST_HOOKS
        if (!triggered && fail_root_path[0] && access(fail_root_path, F_OK) == 0) {
            snprintf(msg, sizeof msg, "injected root EIO (%.400s)", fail_root_path);
            triggered = 1;
        }
#endif
        if (triggered) {
            fprintf(stderr, "tsdbd: storage failure, exiting: %s\n", msg);
            atomic_store(&db_failed, true);
            if (lfd >= 0)
                shutdown(lfd, SHUT_RDWR); /* new clients go elsewhere; ends the accept thread */
            cluster_failstop_beat(100); /* R9 (D5): one last beat (<= 100 ms) so leader marks DOWN/failstop at once */
            struct timespec grace = {0, 200000000}; /* replies in flight (TSDB_ERR_IO for writes) go out */
            nanosleep(&grace, NULL);
            stopping = 1;
            wake_signal();
            return NULL;
        }
        struct timespec d = {0, 20000000};
        nanosleep(&d, NULL);
    }
    return NULL;
}

static int tsdbd_eng_io_obs(uint32_t vol, int kind, uint64_t bytes, int64_t val)
{
    switch (kind) {
    case ENG_IO_WRITE:
        disks_io_vol_write(vol, bytes, val > 0 ? (uint64_t)val : 0);
        return 0;
    case ENG_IO_SYNC:
        disks_io_vol_sync(vol, val > 0 ? (uint64_t)val : 0);
        return 0;
    case ENG_IO_ACTIVE_WRITE_BEGIN:
        return disks_io_vol_depth_enter(vol, DISK_IO_ACTIVE_WRITE);
    case ENG_IO_ACTIVE_WRITE_END:
        disks_io_depth_leave((int)val, DISK_IO_ACTIVE_WRITE);
        return 0;
    default:
        return -1;
    }
}

static void on_hup(int sig)
{
    (void)sig;
    tn_hup();
}

static void on_signal(int sig)
{
    (void)sig;
    stopping = 1;
    wake_signal();
}

/* Blocking wait loop for nodes that run no client event loop (--witness and --role storage). Sets `stopping` on
 * --exit-with-parent so auxiliary threads such as failwatch_main exit cleanly instead of blocking shutdown. */
static void wait_until_stop(pid_t start_ppid)
{
    while (!atomic_load(&stopping)) {
        if (start_ppid && getppid() != start_ppid) {
            fprintf(stderr, "tsdbd: --exit-with-parent: parent %d exited, stopping\n", (int)start_ppid);
            atomic_store(&stopping, 1);
            break;
        }
        struct timespec d = {0, 50000000};
        nanosleep(&d, NULL);
    }
}

#ifdef TSDB_TEST_RDMAFAKE
/* build/tsdbd-rdmafake: the client RDMA path on the fake fabric, with a client thread of the same process
 * (tests/test_rdma_server.sh) */
#ifndef TSDB_TEST_HOOKS
#error "TSDB_TEST_RDMAFAKE requires TSDB_TEST_HOOKS (never allowed in release builds)"
#endif
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-function"
#include "../tests/tsdbd_rdmafake.h"
#pragma GCC diagnostic pop
#endif

#ifdef TSDB_TEST_HOOKS
static int apply_plrdma_test(struct plr_pool_cfg *pc, int verbose)
{
    const char *env = getenv("TSDB_PLRDMA_TEST");
    if (!env || !*env)
        return 0;
    char *copy = strdup(env);
    if (!copy) {
        fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: out of memory\n");
        return -1;
    }
    int rc = 0;
    for (char *p = copy;;) {
        char *comma = strchr(p, ',');
        if (comma)
            *comma = '\0';
        char *eq = strchr(p, '=');
        if (!*p || !eq || eq == p) {
            fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: malformed token '%s'\n", p);
            rc = -1;
            break;
        }
        *eq = '\0';
        const char *key = p;
        const char *val = eq + 1;
        if (!strcmp(key, "qperr") || !strcmp(key, "qperr_file")) {
            /* handled in server/plrdma.c */
        } else {
            if (val[0] < '0' || val[0] > '9') {
                fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: invalid value for '%s': '%s'\n", key, val);
                rc = -1;
                break;
            }
            errno = 0;
            char *end = NULL;
            unsigned long v = strtoul(val, &end, 10);
            if (errno == ERANGE || !end || *end != '\0') {
                fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: invalid value for '%s': '%s'\n", key, val);
                rc = -1;
                break;
            }
            if (!strcmp(key, "rnr_retry")) {
                if (v > 7) {
                    fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: rnr_retry=%lu out of range (0..7)\n", v);
                    rc = -1;
                    break;
                }
                pc->rnr_retry = (uint8_t)v;
            } else if (!strcmp(key, "slot")) {
                if (v < 1024 || v > (16u << 20) || (v % 64) != 0) {
                    fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: slot=%lu out of range (1024..16777216, multiple of 64)\n",
                            v);
                    rc = -1;
                    break;
                }
                pc->slot = (uint32_t)v;
            } else if (!strcmp(key, "data_slots")) {
                if (v < 1 || v > 65535) {
                    fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: data_slots=%lu out of range (1..65535)\n", v);
                    rc = -1;
                    break;
                }
                pc->data_slots = (uint16_t)v;
            } else if (!strcmp(key, "ctl_slots")) {
                if (v < PLR_CTL_MIN || v > PLR_CTL_MAX) {
                    fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: ctl_slots=%lu out of range (%u..%u)\n", v,
                            (unsigned)PLR_CTL_MIN, (unsigned)PLR_CTL_MAX);
                    rc = -1;
                    break;
                }
                pc->ctl_slots = (uint16_t)v;
            } else if (!strcmp(key, "send_slots")) {
                if (v < 2 || v > 65535) {
                    fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: send_slots=%lu out of range (2..65535)\n", v);
                    rc = -1;
                    break;
                }
                pc->send_slots = (uint16_t)v;
            } else {
                fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST: unknown key '%s'\n", key);
                rc = -1;
                break;
            }
        }
        if (!comma)
            break;
        p = comma + 1;
    }
    free(copy);
    if (rc != 0)
        return -1;
    if (verbose)
        fprintf(stderr, "tsdbd: TSDB_PLRDMA_TEST=%s (slot=%u data=%u ctl=%u send=%u rnr_retry=%u)\n", env,
                (unsigned)pc->slot, (unsigned)pc->data_slots, (unsigned)pc->ctl_slots, (unsigned)pc->send_slots,
                (unsigned)pc->rnr_retry);
    return 0;
}
#endif

static int rdma_mode_to_metrics(int pl_mode)
{
    if (pl_mode == PL_RDMA_ON)
        return METRICS_RDMA_ON;
    if (pl_mode == PL_RDMA_AUTO)
        return METRICS_RDMA_AUTO;
    return METRICS_RDMA_OFF;
}

/* Immutable startup RDMA config snapshot populated once before metrics_start() for /api/cluster UI. */
static struct {
    int mode;
    int cm_configured;
    uint64_t pool_mb;
    int client_mode;
    char devices[128];
} g_rdma_ui_cfg;

static void tsdbd_peer_rdma_metrics(metrics_peer_rdma *out)
{
    peerlink_up_by_transport(out->up);
    peerlink_rdma_fallbacks(out->fallbacks);
    struct plr_global_stats gs;
    plr_global_stats(&gs);
    out->credit_stalls = gs.credit_stalls;
    out->rnr_retries = gs.rnr_retries;
    out->qp_errors = gs.qp_errors;
    struct pl_rdma_status rs;
    peerlink_rdma_status(&rs);
    out->mode = rs.set ? rdma_mode_to_metrics(rs.mode) : g_rdma_ui_cfg.mode;
    out->cm_configured = g_rdma_ui_cfg.cm_configured;
    out->cm_active = rs.cm;
    out->npools = rs.npools;
    out->link_layer = rs.link_layer;
    out->mtu = rs.mtu;
    out->pool_mb = g_rdma_ui_cfg.pool_mb;
    out->client_mode = g_rdma_ui_cfg.client_mode;
    out->compiled = rs.compiled;
    out->cm_compiled = rs.cm_compiled;
    snprintf(out->devices, sizeof out->devices, "%s", g_rdma_ui_cfg.devices);
}

_Static_assert(METRICS_PL_NKINDS == PL_NKINDS, "metrics and peerlink kind counts must match");

enum {
    ROLE_COMPUTE = 1u << 0,
    ROLE_STORAGE = 1u << 1,
    ROLE_COORDINATOR = 1u << 2,
};

static int parse_role_mask(const char *arg, unsigned *mask)
{
    if (!arg || !*arg || !mask)
        return -1;
    unsigned m = 0;
    const char *p = arg;
    for (;;) {
        const char *c = p;
        while (*c && *c != ',' && *c != '+')
            c++;
        const char *tok = p;
        size_t n = (size_t)(c - p);
        while (n && (*tok == ' ' || *tok == '\t'))
            tok++, n--;
        while (n && (tok[n - 1] == ' ' || tok[n - 1] == '\t'))
            n--;
        if (!n)
            return -1;
        if (n == 7 && memcmp(tok, "compute", 7) == 0)
            m |= ROLE_COMPUTE;
        else if (n == 7 && memcmp(tok, "storage", 7) == 0)
            m |= ROLE_STORAGE;
        else if (n == 11 && memcmp(tok, "coordinator", 11) == 0)
            m |= ROLE_COORDINATOR;
        else if (n == 4 && memcmp(tok, "both", 4) == 0)
            m |= ROLE_COMPUTE | ROLE_STORAGE | ROLE_COORDINATOR;
        else
            return -1;
        if (!*c)
            break;
        p = c + 1;
    }
    if (!m)
        return -1;
    *mask |= m;
    return 0;
}

static const char *role_mask_name(unsigned mask)
{
    switch (mask & (ROLE_COMPUTE | ROLE_STORAGE | ROLE_COORDINATOR)) {
    case ROLE_COMPUTE: return "compute";
    case ROLE_STORAGE: return "storage";
    case ROLE_COORDINATOR: return "coordinator";
    case ROLE_COMPUTE | ROLE_STORAGE: return "compute,storage";
    case ROLE_COMPUTE | ROLE_COORDINATOR: return "compute,coordinator";
    case ROLE_STORAGE | ROLE_COORDINATOR: return "storage,coordinator";
    case ROLE_COMPUTE | ROLE_STORAGE | ROLE_COORDINATOR: return "compute,storage,coordinator";
    default: return "none";
    }
}

static int parse_rdma_kind_name(const char *s, size_t n)
{
    static const char *const names[PL_NKINDS] = {"meta", "log", "bulk", "fwd", "fwdq", "snap", "chunk", "chunkb",
                                                 "chunkr"};
    for (int k = 1; k < PL_NKINDS; k++)
        if (strlen(names[k]) == n && memcmp(names[k], s, n) == 0)
            return k;
    return -1;
}

static int parse_rdma_kinds(const char *arg, unsigned *mask)
{
    if (!arg || !*arg)
        return -1;
    const char *p = arg;
    for (;;) {
        const char *c = strchr(p, ',');
        size_t n = c ? (size_t)(c - p) : strlen(p);
        while (n && (*p == ' ' || *p == '\t'))
            p++, n--;
        while (n && (p[n - 1] == ' ' || p[n - 1] == '\t'))
            n--;
        int k = parse_rdma_kind_name(p, n);
        if (k < 0)
            return -1;
        *mask |= 1u << k;
        if (!c)
            break;
        p = c + 1;
    }
    return 0;
}

static int parse_rdma_sl(const char *arg, uint8_t sl[PL_NKINDS])
{
    if (!arg || !*arg)
        return -1;
    const char *p = arg;
    for (;;) {
        const char *c = strchr(p, ',');
        size_t n = c ? (size_t)(c - p) : strlen(p);
        while (n && (*p == ' ' || *p == '\t'))
            p++, n--;
        while (n && (p[n - 1] == ' ' || p[n - 1] == '\t'))
            n--;
        if (!n)
            return -1;
        const char *eq = memchr(p, '=', n);
        if (eq) {
            int k = parse_rdma_kind_name(p, (size_t)(eq - p));
            if (k < 0)
                return -1;
            char num[16];
            size_t vn = (size_t)(p + n - (eq + 1));
            if (!vn || vn >= sizeof num)
                return -1;
            memcpy(num, eq + 1, vn);
            num[vn] = 0;
            char *end = NULL;
            long v = strtol(num, &end, 10);
            if (*end || v < 0 || v > 15)
                return -1;
            sl[k] = (uint8_t)v;
        } else {
            char num[16];
            if (n >= sizeof num)
                return -1;
            memcpy(num, p, n);
            num[n] = 0;
            char *end = NULL;
            long v = strtol(num, &end, 10);
            if (*end || v < 0 || v > 15)
                return -1;
            for (int k = 1; k < PL_NKINDS; k++)
                sl[k] = (uint8_t)v;
        }
        if (!c)
            break;
        p = c + 1;
    }
    return 0;
}

struct rdma_dev_spec {
    char name[64];
    int port;
};

static int parse_rdma_devices(const char *arg, struct rdma_dev_spec *out, int *cnt, int max)
{
    if (!arg || !*arg)
        return -1;
    const char *p = arg;
    for (;;) {
        const char *c = strchr(p, ',');
        size_t n = c ? (size_t)(c - p) : strlen(p);
        while (n && (*p == ' ' || *p == '\t'))
            p++, n--;
        while (n && (p[n - 1] == ' ' || p[n - 1] == '\t'))
            n--;
        if (!n || *cnt >= max)
            return -1;
        const char *col = memchr(p, ':', n);
        size_t nl = col ? (size_t)(col - p) : n;
        int port = 0;
        if (!nl || nl >= sizeof out[0].name)
            return -1;
        if (col) {
            char ps[16];
            size_t pn = (size_t)(p + n - (col + 1));
            if (!pn || pn >= sizeof ps)
                return -1;
            memcpy(ps, col + 1, pn);
            ps[pn] = 0;
            char *end = NULL;
            long v = strtol(ps, &end, 10);
            if (*end || v < 1 || v > 255)
                return -1;
            port = (int)v;
        }
        memcpy(out[*cnt].name, p, nl);
        out[*cnt].name[nl] = 0;
        out[*cnt].port = port;
        (*cnt)++;
        if (!c)
            break;
        p = c + 1;
    }
    return 0;
}

/* Binds and listens; *port_p is updated to the port actually bound, which is the kernel's choice for port 0. */
static int listen_on(const char *addr, int *port_p)
{
    int port = *port_p;
    int fd = tsdb_socket_cloexec(AF_INET6, SOCK_STREAM, 0);
    struct sockaddr_in6 sa6 = {.sin6_family = AF_INET6, .sin6_port = htons((uint16_t)port)};
    struct sockaddr_in sa4 = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    struct sockaddr *sa;
    socklen_t salen;
    if (inet_pton(AF_INET, addr, &sa4.sin_addr) == 1) {
        close(fd);
        fd = tsdb_socket_cloexec(AF_INET, SOCK_STREAM, 0);
        sa = (struct sockaddr *)&sa4;
        salen = sizeof sa4;
    } else if (inet_pton(AF_INET6, addr, &sa6.sin6_addr) == 1) {
        sa = (struct sockaddr *)&sa6;
        salen = sizeof sa6;
    } else {
        fprintf(stderr, "tsdbd: bad listen address %s\n", addr);
        return -1;
    }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    if (bind(fd, sa, salen) != 0 || listen(fd, 1024) != 0) {
        fprintf(stderr, "tsdbd: cannot listen on %s:%d: %s\n", addr, port, strerror(errno));
        close(fd);
        return -1;
    }
    struct sockaddr_storage bound;
    socklen_t bl = sizeof bound;
    if (getsockname(fd, (struct sockaddr *)&bound, &bl) == 0)
        *port_p = ntohs(bound.ss_family == AF_INET ? ((struct sockaddr_in *)&bound)->sin_port
                                                   : ((struct sockaddr_in6 *)&bound)->sin6_port);
    return fd;
}

/* "PORT PID [METRICS_PORT]\n", written to a temporary file and renamed once the listener is up, so a reader sees
 * all of it or none (a half-written pid would read as another server's, and the harness would refuse a good one). A stale file is removed at startup: whoever finds one now knows this server wrote it. */
static int write_port_file(const char *path, int port, int mport, int pport)
{
    /* A name nobody can guess, created new (mkostemp: O_EXCL, so never through a link planted there): the directory
     * may be shared. */
    char tmp[4096];
    if (snprintf(tmp, sizeof tmp, "%s.tmp.XXXXXX", path) >= (int)sizeof tmp)
        return -1;
#ifdef __APPLE__
    int fd = mkstemp(tmp);
    if (fd >= 0)
        fcntl(fd, F_SETFD, FD_CLOEXEC);
#else
    int fd = mkostemp(tmp, O_CLOEXEC);
#endif
    if (fd >= 0 && fchmod(fd, 0644) != 0) {
        close(fd);
        unlink(tmp);
        return -1;
    }
    FILE *f = fd < 0 ? NULL : fdopen(fd, "w");
    if (!f) {
        if (fd >= 0) {
            close(fd);
            unlink(tmp);
        }
        return -1;
    }
    int ok = fprintf(f, "%d %d", port, (int)getpid()) > 0;
    if (mport || pport)
        ok = (fprintf(f, " %d", mport) > 0 && ok);
    if (pport)
        ok = (fprintf(f, " %d", pport) > 0 && ok);
    ok = (fputc('\n', f) != EOF && ok);
    ok = (fflush(f) == 0 && ok);
    ok = (fclose(f) == 0 && ok);
    if (!ok || rename(tmp, path) != 0) {
        unlink(tmp);
        return -1;
    }
    return 0;
}

/* A numeric flag: all of `s` a decimal integer within [lo, hi], or a message and exit status 2. */
static struct cfg g_cfg; /* the configuration file, if any: the arguments it gave are named in errors */
#define CONFIG_DEFAULT "/etc/tsdb/tsdbd.properties"

static long long num_arg(const char *flag, const char *s, long long lo, long long hi)
{
    char *end;
    errno = 0;
    long long v = strtoll(s, &end, 10);
    if (!*s || *end || errno == ERANGE || v < lo || v > hi) {
        char wb[512];
        const char *w = cfg_where(&g_cfg, s, wb, sizeof wb);
        if (w) { /* the value came from the file: say which line (docs/config.md) */
            fprintf(stderr, "tsdbd: %s: %s: in the unit of --%s (docs/config.md) a whole number from %lld to %lld\n", w, s,
                    flag, lo, hi);
            exit(2);
        }
        fprintf(stderr, "tsdbd: --%s %s: expected a whole number from %lld to %lld\n", flag, s, lo, hi);
        exit(2);
    }
    return v;
}

/* Without --verify-checksums a damaged or misdirected data block decodes to wrong values unless the storage checks
 * its data itself (ZFS, btrfs). ext2/3/4 and XFS do not, and statfs names them; NFS hides what is behind it, so it
 * gets no line (production: ZFS behind NFS). One line per volume on such a file system, at startup. */
static void fs_warn(tsdb *t, int verify)
{
    if (verify)
        return;
    for (uint32_t i = 0; i < tsdb_volume_count(t); i++) {
        const char *p = tsdb_volume_path(t, i);
        struct statfs sf;
        if (!p || statfs(p, &sf) != 0)
            continue;
#ifdef __APPLE__ /* f_type is only an index there; the name says it, and neither APFS nor HFS+ checksums data */
        const char *fs = !strcmp(sf.f_fstypename, "apfs") ? "APFS" : !strcmp(sf.f_fstypename, "hfs") ? "HFS+" : NULL;
#else
        const char *fs = sf.f_type == 0xEF53 ? "ext4" : sf.f_type == 0x58465342 ? "XFS" : NULL;
#endif
        if (fs)
            fprintf(stderr, "tsdbd: %s is on %s, which keeps no checksums of its data, and --verify-checksums is off: "
                            "a damaged or misdirected data block would be read as wrong values. Turn on "
                            "--verify-checksums, or use a file system that checks its data (ZFS)\n", p, fs);
    }
}

struct tier_cfg_entry {
    char path[PATH_MAX];
    uint8_t cls;
};

static int parse_tier_spec(const char *spec, struct tier_cfg_entry *out)
{
    if (!spec || !*spec)
        return -1;
    const char *slash = strrchr(spec, '/');
    const char *colon = strrchr(spec, ':');
    size_t plen;
    uint8_t cls = TSDB_TIER_CLASS_UNKNOWN;
    if (colon && (!slash || colon > slash)) {
        if (!colon[1] || tiers_class_parse(colon + 1, &cls) != 0)
            return -1;
        plen = (size_t)(colon - spec);
    } else {
        plen = strlen(spec);
    }
    if (plen == 0 || plen >= sizeof out->path)
        return -1;
    memcpy(out->path, spec, plen);
    out->path[plen] = '\0';
    while (plen > 1 && out->path[plen - 1] == '/')
        out->path[--plen] = '\0';
    if (tiers_path_valid(out->path) != 0)
        return -1;
    out->cls = cls;
    return 0;
}

/* R15 D17: storage.tiers checks against TIERS's non-lost stores (path and class) and never adds a store. */
static int check_storage_tiers(const char *dir, const struct tier_cfg_entry *entries, int nentries)
{
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0) {
        fprintf(stderr, "tsdbd: %s: storage.tiers lists %d store(s), but cannot open directory %s (%s; "
                        "storage.tiers checks against %s and never adds stores)\n",
                dir, nentries, dir, strerror(errno), TIERS_FILE);
        return -1;
    }
    tiers_view tv;
    int rc = tiers_load(dfd, false, false, &tv);
    close(dfd);
    if (rc != 0) {
        fprintf(stderr, "tsdbd: %s: cannot load %s to verify storage.tiers (%s)\n", dir, TIERS_FILE,
                tsdb_strerror(rc));
        tiers_view_free(&tv);
        return -1;
    }
    if (!tv.exists || tv.nstores == 0) {
        fprintf(stderr, "tsdbd: %s: storage.tiers lists %d store(s) (first: %s), but %s has no stores recorded in %s "
                        "(storage.tiers never adds stores; run 'tsdb %s tier add' first)\n",
                dir, nentries, entries[0].path, dir, TIERS_FILE, dir);
        tiers_view_free(&tv);
        return -1;
    }
    bool matched[TIERS_STORES_MAX] = {false};
    char (*canons)[PATH_MAX] = calloc((size_t)nentries, sizeof *canons);
    if (!canons) {
        tiers_view_free(&tv);
        return -1;
    }
    int err = 0;
    for (int i = 0; i < nentries && !err; i++) {
        if (!realpath(entries[i].path, canons[i]))
            snprintf(canons[i], sizeof canons[i], "%s", entries[i].path);
        for (int k = 0; k < i; k++) {
            if (strcmp(canons[k], canons[i]) == 0) {
                fprintf(stderr, "tsdbd: %s: storage.tiers lists %s twice\n", dir, entries[i].path);
                err = -1;
                break;
            }
        }
        if (err)
            break;
        size_t found = tv.nstores;
        for (size_t j = 0; j < tv.nstores; j++) {
            if (strcmp(tv.stores[j].path, canons[i]) == 0) {
                found = j;
                if (tiers_state_is_active(tv.stores[j].state))
                    break;
            }
        }
        if (found == tv.nstores) {
            fprintf(stderr, "tsdbd: %s: storage.tiers lists %s, which is not in %s (storage.tiers never adds stores)\n",
                    dir, entries[i].path, TIERS_FILE);
            err = -1;
        } else if (!tiers_state_is_active(tv.stores[found].state)) {
            const char *sname = tv.stores[found].state == TIERS_STATE_SHRINKING ? "SHRINKING"
                              : tv.stores[found].state == TIERS_STATE_REMOVED ? "REMOVED" : "LOST";
            fprintf(stderr, "tsdbd: %s: storage.tiers lists %s, which is marked %s in %s\n", dir, entries[i].path,
                    sname, TIERS_FILE);
            err = -1;
        } else if (tv.stores[found].cls != entries[i].cls) {
            fprintf(stderr, "tsdbd: %s: storage.tiers mismatch for %s: %s records class %s, storage.tiers gives %s\n",
                    dir, entries[i].path, TIERS_FILE, tiers_class_name(tv.stores[found].cls),
                    tiers_class_name(entries[i].cls));
            err = -1;
        } else {
            matched[found] = true;
        }
    }
    for (size_t j = 0; j < tv.nstores && !err; j++) {
        if (tiers_state_is_active(tv.stores[j].state) && !matched[j]) {
            fprintf(stderr, "tsdbd: %s: storage.tiers is missing store %s (%s) recorded in %s\n", dir,
                    tv.stores[j].path, tiers_class_name(tv.stores[j].cls), TIERS_FILE);
            err = -1;
        }
    }
    free(canons);
    tiers_view_free(&tv);
    return err;
}

/* <dir>/ID's text (one short line) into out, or nothing. */
static void read_db_id(const char *dir, char *out, size_t cap)
{
    char p[PATH_MAX + 8];
    snprintf(p, sizeof p, "%s/ID", dir);
    FILE *f = fopen(p, "re");
    if (!f)
        return;
    if (!fgets(out, (int)cap, f))
        out[0] = '\0';
    out[strcspn(out, "\r\n \t")] = '\0';
    fclose(f);
}

static void free_tls_sni(tsdb_tls_sni_spec **sni, char ***bufs, size_t *n)
{
    if (*bufs) {
        for (size_t i = 0; i < *n; i++)
            free((*bufs)[i]);
        free(*bufs);
        *bufs = NULL;
    }
    free(*sni);
    *sni = NULL;
    *n = 0;
}

int tsdbd_run(int argc, char **argv, const tsdbd_hooks *hooks)
{
    g_hooks = hooks;
    const char *prog = (hooks && hooks->prog_name) ? hooks->prog_name : "tsdbd";
    const char *dir = NULL, *addr = "127.0.0.1", *port_file = NULL;
    int port = TSDB_DEFAULT_PORT, nworkers = (int)sysconf(_SC_NPROCESSORS_ONLN);
    tsdb_options o;
    tsdb_options_init(&o);
    o.stats = 1;          /* statistics follow the open (docs/design-stats.md); --no-stats turns them off */
    o.create_volumes = 0; /* a client names a volume an operator added (tsdb-cli volume add), never a new one */
    static struct option opts[] = {{"dir", required_argument, 0, 'd'},        {"listen", required_argument, 0, 'l'},
                                   {"port", required_argument, 0, 'p'},       {"workers", required_argument, 0, 'w'},
                                   {"wal-sync-ms", required_argument, 0, 's'}, {"no-fsync", no_argument, 0, 'F'},
                                   {"read-only", no_argument, 0, 'r'},        {"follow", no_argument, 0, 'f'},
                                   {"refresh-ms", required_argument, 0, 'R'}, {"max-connections", required_argument, 0, 'm'},
                                   {"wal-max-batch-rows", required_argument, 0, 'B'},
                                   {"partition-ms", required_argument, 0, 'P'},
                                   {"partition-classes", required_argument, 0, 'K'},
                                   {"granule-rows", required_argument, 0, 'g'},
                                   {"merge-idle-s", required_argument, 0, 'G'},
                                   {"insert-zstd-level", required_argument, 0, 'Z'},
                                   {"flush-interval-ms", required_argument, 0, 'H'},
                                   {"buffer-rows", required_argument, 0, 0x126},
                                   {"send-timeout", required_argument, 0, 'T'},
                                   {"io", required_argument, 0, 'I'},
                                   {"verify-checksums", no_argument, 0, 'V'},
                                   {"pin-index", no_argument, 0, 'J'},
                                   {"metrics-port", required_argument, 0, 'M'},
                                   {"metrics-bind", required_argument, 0, 'b'},
                                   {"metrics-ui", no_argument, 0, 0x13e},
                                   {"metrics-tls-cert", required_argument, 0, 0x161},
                                   {"metrics-tls-key", required_argument, 0, 0x162},
                                   {"metrics-tls-ca", required_argument, 0, 0x163},
                                   {"metrics-tls-client-auth", required_argument, 0, 0x164},
                                   {"metrics-tls-min-version", required_argument, 0, 0x165},
                                   {"peer-tls-cert", required_argument, 0, 0x166},
                                   {"peer-tls-key", required_argument, 0, 0x167},
                                   {"peer-tls-ca", required_argument, 0, 0x168},
                                   {"peer-tls-min-version", required_argument, 0, 0x169},
                                   {"port-file", required_argument, 0, 'Q'},
                                   {"max-request-memory", required_argument, 0, 'X'},
                                   {"frame-timeout", required_argument, 0, 'D'},
                                   {"query-threads", required_argument, 0, 'q'},
                                   {"request-threads", required_argument, 0, 'L'},
                                   {"multi-max-rows", required_argument, 0, 'U'},
                                   {"feed-streams", required_argument, 0, 0x160},
                                   {"lttb-max-threshold", required_argument, 0, 'W'},
                                   {"version", no_argument, 0, 'v'},
                                   {"compat", no_argument, 0, 0x12d},
                                   {"no-auth", no_argument, 0, 'A'},
                                   {"login-timeout", required_argument, 0, 'O'},
                                   {"tls-cert", required_argument, 0, 0x138},
                                   {"tls-key", required_argument, 0, 0x139},
                                   {"tls-ca", required_argument, 0, 0x13a},
                                   {"tls-client-auth", required_argument, 0, 0x13b},
                                   {"tls-sni", required_argument, 0, 0x13c},
                                   {"tls-min-version", required_argument, 0, 0x13d},
                                   {"exit-with-parent", optional_argument, 0, 'E'},
                                   {"health-domain", required_argument, 0, 0x100},
                                   {"no-stats", no_argument, 0, 0x101},
                                   {"latest-cache", required_argument, 0, 0x107},
                                   {"tenants", required_argument, 0, 0x10c},
                                   {"tenants-settle", required_argument, 0, 0x10d},
                                   {"cluster", no_argument, 0, 'c'},
                                   {"peer-port", required_argument, 0, 'y'},
                                   {"peer-listen", required_argument, 0, 'Y'},
                                   {"advertise", required_argument, 0, 'a'},
                                   {"peer-advertise", required_argument, 0, 0x10e},
                                   {"fwd-wait-ms", required_argument, 0, 0x110},
                                   {"fwd-max-age-ms", required_argument, 0, 0x111},
                                   {"fwd-reply-ms", required_argument, 0, 0x112},
                                   {"fwd-workers", required_argument, 0, 0x113},
                                   {"forward", required_argument, 0, 0x114},
                                   {"peer-check", required_argument, 0, 0x11c},
                                   {"peer-rdma", required_argument, 0, 0x11d},
                                   {"peer-rdma-device", required_argument, 0, 0x11e},
                                   {"peer-rdma-kinds", required_argument, 0, 0x11f},
                                   {"peer-rdma-pool-mb", required_argument, 0, 0x120},
                                   {"peer-rdma-sl", required_argument, 0, 0x121},
                                   {"peer-rdma-retry-s", required_argument, 0, 0x122},
                                   {"peer-rdma-poll-us", required_argument, 0, 0x123},
                                   {"peer-rdma-cm", no_argument, 0, 0x125},
                                   {"peer-allow-ipoib", no_argument, 0, 0x124},
                                   {"client-rdma", required_argument, 0, 0x131},
                                   {"client-rdma-device", required_argument, 0, 0x132},
                                   {"client-rdma-pool-mb", required_argument, 0, 0x133},
                                   {"client-rdma-poll-us", required_argument, 0, 0x135},
                                   {"disk", required_argument, 0, 0x129},
                                   {"role", required_argument, 0, 0x12a},
                                   {"allow-shared-device", no_argument, 0, 0x12b},
                                   {"adopt", required_argument, 0, 0x12c},
                                   {"chunk-rate-mb-s", required_argument, 0, 0x116},
                                   {"ec-settle-grace-s", required_argument, 0, 0x117},
                                   {"ec-settle-keep-s", required_argument, 0, 0x118},
                                   {"ec-settle-force-s", required_argument, 0, 0x119},
                                   {"ec-settle-wait-max-s", required_argument, 0, 0x11a},
                                   {"ec-settle-workers", required_argument, 0, 0x134},
                                   {"ec-cache-mb", required_argument, 0, 0x11b},
                                   {"tier", required_argument, 0, 0x127},
                                   {"tier-cache-mb", required_argument, 0, 0x128},
                                   {"rack", required_argument, 0, 'k'},
                                   {"cluster-secret-file", required_argument, 0, 'S'},
                                   {"state-dir", required_argument, 0, 0x102},
                                   {"power-feed", required_argument, 0, 0x103},
                                   {"bmc", required_argument, 0, 0x104},
                                   {"witness", no_argument, 0, 0x105},
                                   {"read-barrier", required_argument, 0, 0x106},
                                   {"config", required_argument, 0, 0x108},
                                   {"no-config", no_argument, 0, 0x109},
                                   {"check-config", no_argument, 0, 0x10a},
                                   {"config-keys", no_argument, 0, 0x10b},
                                   {0, 0, 0, 0}};
    int ch, metrics_port = 0, metrics_on = 0, metrics_ui = 0, no_auth = 0, cluster_on = 0, peer_port = -1, cluster_opts = 0;
    int witness = 0, rb_off = 0, allow_ipoib = 0, rdma_cm = 0;
    int rdma_mode = PL_RDMA_AUTO, rdma_ndevs = 0, rdma_kinds_set = 0;
    unsigned rdma_kinds = 0;
    uint64_t rdma_pool_mb = 64;
    uint8_t rdma_sl[PL_NKINDS] = {0};
    uint32_t rdma_retry_s = 600, rdma_poll_us = 0;
    int rdma_retry_set = 0;
    struct rdma_dev_spec rdma_devs[PL_RDMA_POOLS_MAX];
    struct plr_pool *rdma_pools[PL_RDMA_POOLS_MAX] = {0};
    int rdma_npools = 0;
    struct plr_cm_listener *rdma_cm_lis = NULL;
    int crdma_mode = PL_RDMA_OFF, crdma_ndevs = 0;
    uint64_t crdma_pool_mb = 256;
    struct rdma_dev_spec crdma_devs[PL_RDMA_POOLS_MAX];
    char *health_domains[DOM_MAX];
    int nhealth = 0;
    struct disk_spec *disk_specs = NULL;
    int ndisks = 0;
    uint8_t cluster_role = META_ROLE_BOTH;
    unsigned role_mask = 0;
    int role_set = 0, allow_shared_device = 0;
    uint32_t adopt_old = 0;
    struct tier_cfg_entry *tier_cfg_entries = NULL;
    int ntier_cfg = 0;
    uint64_t tier_cache_mb = 0;
    uint64_t chunk_rate = 0; /* bytes/s; 0: unlimited (PL_RATE_UNLIMITED) */
    const char *peer_addr = NULL, *advertise = NULL, *peer_advertise = NULL, *rack = "", *secret_file = NULL;
    const char *state_dir = NULL, *power_feed = "", *bmc = "";
    const char *metrics_addr = NULL, *tenants_file = NULL;
    int tenants_settle = 30;
    const char *tls_cert = NULL, *tls_key = NULL, *tls_ca = NULL;
    int tls_client_auth = TSDB_TLS_CLIENT_NONE, tls_min_version = TSDB_TLS_MIN_1_2;
    int tls_client_auth_set = 0, tls_min_version_set = 0;
    const char *mtls_cert = NULL, *mtls_key = NULL, *mtls_ca = NULL;
    int mtls_client_auth = TSDB_TLS_CLIENT_NONE, mtls_min_version = TSDB_TLS_MIN_1_2;
    int mtls_client_auth_set = 0, mtls_min_version_set = 0;
    const char *ptls_cert = NULL, *ptls_key = NULL, *ptls_ca = NULL;
    int ptls_min_version = TSDB_TLS_MIN_1_2, ptls_min_version_set = 0;
    tsdb_tls_sni_spec *tls_sni = NULL;
    char **tls_sni_bufs = NULL;
    size_t tls_nsni = 0, tls_sni_cap = 0;
    long pages = sysconf(_SC_PHYS_PAGES), page = sysconf(_SC_PAGESIZE);
    if (pages > 0 && page > 0 && (size_t)pages / 8 * (size_t)page > req_budget)
        req_budget = (size_t)pages / 8 * (size_t)page; /* 1024 MB slowed 32 connections loading at full speed */
    /* The configuration file (docs/config.md): its settings become option arguments in front of the real command line,
     * for the options the command line does not carry, so the command line wins by order and by omission. */
    int check_config = 0, orig_argc = argc;
    char **orig_argv = argv;
    /* Merge base options/keys with optional hook extensions (kept alive for the process lifetime). */
    const struct option *use_opts = opts;
    const struct cfg_key *use_keys = tsdbd_keys;
    size_t use_nkeys = TSDBD_NKEYS;
    static struct option *volatile keep_opts;
    static struct cfg_key *volatile keep_keys;
    if (hooks && hooks->extra_opts && hooks->extra_nopts > 0) {
        size_t base_n = sizeof opts / sizeof opts[0] - 1;
        for (size_t i = 0; i < hooks->extra_nopts; i++) {
            const struct option *eo = &hooks->extra_opts[i];
            if (!eo->name || !eo->name[0] || eo->flag != NULL || eo->val < 0x200) {
                fprintf(stderr,
                        "%s: invalid hook extra_opts[%zu] (name='%s', flag=%p, val=0x%x; must have name, flag == NULL, and val >= 0x200)\n",
                        prog, i, eo->name ? eo->name : "", (void *)eo->flag, eo->val);
                return 2;
            }
            for (size_t j = 0; j < base_n; j++) {
                if (opts[j].name && strcmp(opts[j].name, eo->name) == 0) {
                    fprintf(stderr, "%s: hook extra_opts '%s' collides with built-in option\n", prog, eo->name);
                    return 2;
                }
            }
            for (size_t j = 0; j < i; j++) {
                if (strcmp(hooks->extra_opts[j].name, eo->name) == 0) {
                    fprintf(stderr, "%s: duplicate hook extra_opts '%s'\n", prog, eo->name);
                    return 2;
                }
            }
        }
        struct option *m = calloc(base_n + hooks->extra_nopts + 1, sizeof *m);
        if (!m) {
            fprintf(stderr, "%s: out of memory\n", prog);
            return 1;
        }
        memcpy(m, opts, base_n * sizeof *m);
        memcpy(m + base_n, hooks->extra_opts, hooks->extra_nopts * sizeof *m);
        keep_opts = m;
        use_opts = m;
    }
    if (hooks && hooks->extra_keys && hooks->extra_nkeys > 0) {
        struct cfg_key *mk = calloc(TSDBD_NKEYS + hooks->extra_nkeys, sizeof *mk);
        if (!mk) {
            fprintf(stderr, "%s: out of memory\n", prog);
            return 1;
        }
        memcpy(mk, tsdbd_keys, TSDBD_NKEYS * sizeof *mk);
        memcpy(mk + TSDBD_NKEYS, hooks->extra_keys, hooks->extra_nkeys * sizeof *mk);
        keep_keys = mk;
        use_keys = mk;
        use_nkeys = TSDBD_NKEYS + hooks->extra_nkeys;
    }
    (void)keep_opts;
    (void)keep_keys;
    {
        const char *cfg_path = NULL;
        int no_config = 0, harness = 0;
        for (int i = 1; i < argc && strcmp(argv[i], "--"); i++) {
            if (!strcmp(argv[i], "--config-keys")) {
                cfg_print_markdown(stdout, use_keys, use_nkeys);
                return 0;
            }
            if (!strcmp(argv[i], "--compat")) {
                char cbuf[256];
#ifdef TSDB_TEST_LEVEL2
                tsdb_compat_format(cbuf, sizeof cbuf, TSDB_BUILD_VERSION "+level2");
#else
                tsdb_compat_format(cbuf, sizeof cbuf, TSDB_BUILD_VERSION);
#endif
                printf("%s\n", cbuf);
                return 0;
            }
            if (!strcmp(argv[i], "--config") && i + 1 < argc)
                cfg_path = argv[++i];
            else if (!strncmp(argv[i], "--config=", 9))
                cfg_path = argv[i] + 9;
            else if (!strcmp(argv[i], "--no-config"))
                no_config = 1;
            else if (!strcmp(argv[i], "--exit-with-parent") || !strncmp(argv[i], "--exit-with-parent=", 19))
                harness = 1;
        }
        if (no_config)
            cfg_path = NULL;
        else if (!cfg_path && harness) {
            /* A file that exists and is not read must be seen: a service started with the harness flag by mistake would
             * run on defaults without a word. One line, naming the file and the way to use it. */
#ifdef TSDB_TEST_HOOKS
            const char *dflt = getenv("TSDBD_DEFAULT_CONFIG");
            if (!dflt || !*dflt)
                dflt = CONFIG_DEFAULT;
#else
            const char *dflt = CONFIG_DEFAULT;
#endif
            struct stat cst;
            if (stat(dflt, &cst) == 0)
                fprintf(stderr, "tsdbd: --exit-with-parent: %s exists and is not read (a test server reads no default "
                                "file); pass it with --config %s to use it\n", dflt, dflt);
        } else if (!cfg_path && !harness) {
            /* The place the unit reads. Not under --exit-with-parent, the flag of the test harnesses (AGENTS.md): a
             * test's server must not take the metrics port, the login, the fsync or the cluster of the service that is
             * installed on the machine; a harness that wants a file names it. */
#ifdef TSDB_TEST_HOOKS
            const char *dflt = getenv("TSDBD_DEFAULT_CONFIG"); /* where the tests put one without /etc */
            if (!dflt || !*dflt)
                dflt = CONFIG_DEFAULT;
#else
            const char *dflt = CONFIG_DEFAULT;
#endif
            struct stat cst;
            if (stat(dflt, &cst) == 0)
                cfg_path = dflt;
            else if (errno != ENOENT && errno != ENOTDIR) { /* unreadable is not absent: it would run on defaults */
                fprintf(stderr, "tsdbd: %s: %s\n", dflt, strerror(errno));
                return 2;
            }
        }
        char err[1024];
        if (cfg_path && cfg_load_file(cfg_path, use_keys, use_nkeys, &g_cfg, err, sizeof err) != 0) {
            fprintf(stderr, "tsdbd: %s\n", err);
            return 2;
        }
        /* --cluster=false turns the cluster off whatever the file says: its other cluster.* settings would be refused
         * (they need the cluster), so they are left out, with a line that names them. */
        const char *cv = NULL;
        for (size_t i = 0; cfg_path && i < use_nkeys; i++) {
            if (use_keys[i].key && !strcmp(use_keys[i].key, "cluster.enabled") &&
                cfg_on_cmdline(argc, argv, &use_keys[i], &cv) && !strcmp(cv, "false")) {
                char names[512];
                if (cfg_drop(&g_cfg, "cluster.", "cluster.enabled", names, sizeof names))
                    fprintf(stderr, "tsdbd: --cluster=false: the cluster settings of %s are ignored (%s)\n",
                            g_cfg.path, names);
            }
        }
        /* nv lives until the process ends (optarg points into it); the static keeps it reachable for LeakSanitizer.
         * The strings of the file's options belong to g_cfg, which is never freed. */
        static char **volatile keep_nv;
        int nargc = 0;
        char **nv = cfg_argv(cfg_path ? &g_cfg : NULL, argc, argv, use_opts, use_keys, use_nkeys, &nargc, err, sizeof err);
        if (!nv) {
            fprintf(stderr, "tsdbd: %s\n", err);
            return 2;
        }
        keep_nv = nv;
        (void)keep_nv;
        argv = nv;
        argc = nargc;
    }
    optind = 1;
    while ((ch = getopt_long(argc, argv, "", use_opts, NULL)) != -1) {
        switch (ch) {
        case 0x108: case 0x109: case 0x10b: break; /* read above */
        case 0x10a: check_config = 1; break;
        case 0x12d: {
            char cbuf[256];
#ifdef TSDB_TEST_LEVEL2
            tsdb_compat_format(cbuf, sizeof cbuf, TSDB_BUILD_VERSION "+level2");
#else
            tsdb_compat_format(cbuf, sizeof cbuf, TSDB_BUILD_VERSION);
#endif
            printf("%s\n", cbuf);
            return 0;
        }
        case 'v': printf("%s %s (build %s)\n", prog, tsdb_version(), TSDB_BUILD_VERSION); return 0;
        case 'd': dir = optarg; break;
        case 0x100:
            if (nhealth >= DOM_MAX) {
                fprintf(stderr, "tsdbd: at most %d --health-domain\n", DOM_MAX);
                return 2;
            }
            health_domains[nhealth++] = optarg;
            break;
        case 'l': addr = optarg; break;
        case 'p': port = (int)num_arg("port", optarg, 0, 65535); break; /* 0: any free port, told by --port-file and the banner */
        case 'Q': port_file = optarg; break;
        case 'w': nworkers = (int)num_arg("workers", optarg, 1, 4096); break;
        case 's': o.wal_sync_ms = (int)num_arg("wal-sync-ms", optarg, -1, 3600000); break; /* -1: no WAL */
        case 'F': o.fsync = 0; break;
        case 'V': o.verify_checksums = 1; break;
        case 'J': o.pin_index = 1; break;
        case 'M': {
            if (!strcmp(optarg, "auto")) { /* a port the kernel chooses; the port file names it */
                metrics_on = 1;
                metrics_port = 0;
                break;
            }
            metrics_on = 1;
            metrics_port = (int)num_arg("metrics-port", optarg, 1, 65535);
            break;
        }
        case 'b': metrics_addr = optarg; break;
        case 0x13e: metrics_ui = 1; break;
        case 'r': o.read_only = 1; break;
        case 'f': o.follow = 1; break;
        case 'R': o.refresh_ms = (int)num_arg("refresh-ms", optarg, 1, 3600000); break;
        case 'm': max_conns = (size_t)num_arg("max-connections", optarg, 1, 10000000); break;
        case 'B': o.wal_max_batch_rows = (size_t)num_arg("wal-max-batch-rows", optarg, 1, (long long)1 << 32); break;
        case 'P': /* only when the database is created */
            o.partition_ms = num_arg("partition-ms", optarg, 1, (long long)1 << 50);
            break;
        case 'K': /* only when the database is created: 0 keeps every series in base partitions */
            o.partition_classes = (int)num_arg("partition-classes", optarg, 0, 1);
            break;
        case 'g': /* only when the database is created */
            o.granule_rows = (uint32_t)num_arg("granule-rows", optarg, 1, 1 << 20);
            break;
        case 'G': o.merge_idle_s = (int)num_arg("merge-idle-s", optarg, -1, 86400 * 365); break;
        case 'Z': o.insert_zstd_level = (int)num_arg("insert-zstd-level", optarg, -1, 22); break;
        case 'H': o.flush_interval_ms = (int)num_arg("flush-interval-ms", optarg, 1, 86400000); break;
        case 0x126: o.buffer_rows = (size_t)num_arg("buffer-rows", optarg, 1, (long long)TSDB_BUFFER_ROWS_MAX); break;
        case 'T': send_timeout_s = (int)num_arg("send-timeout", optarg, 1, 86400); break;
        case 'q': o.query_threads = (int)num_arg("query-threads", optarg, 1, 4096); break;
        case 'L': o.request_threads = (int)num_arg("request-threads", optarg, 1, 4096); break;
        case 0x160: feed_streams_max = (int)num_arg("feed-streams", optarg, 0, 200); break;
        case 'U': multi_max_rows = (uint64_t)num_arg("multi-max-rows", optarg, 1, LLONG_MAX); break;
        case 'W': lttb_max_threshold = (uint64_t)num_arg("lttb-max-threshold", optarg, 3, LLONG_MAX); break;
        case 'D': frame_timeout_s = (int)num_arg("frame-timeout", optarg, 1, 86400); break;
        case 'A': no_auth = 1; break;
        case 0x101: o.stats = -1; break;
        case 0x10c: tenants_file = optarg; break;
        case 0x10d: tenants_settle = (int)num_arg("tenants-settle", optarg, 0, 86400); break;
        case 0x107: o.latest_cache = (size_t)num_arg("latest-cache", optarg, 0, LLONG_MAX); break;
        case 'c': cluster_on = 1; break;
        case 'y': peer_port = (int)num_arg("peer-port", optarg, 0, 65535); cluster_opts = 1; break;
        case 'Y': peer_addr = optarg; cluster_opts = 1; break;
        case 'a': advertise = optarg; cluster_opts = 1; break;
        case 0x10e: peer_advertise = optarg; cluster_opts = 1; break;
        case 0x110: fwd_wait_ms = (uint32_t)num_arg("fwd-wait-ms", optarg, 1, 3600000); cluster_opts = 1; break;
        case 0x111: /* the clients' 3 s floor minus room for the reply's way back: an older frame may be resent (D-S3) */
            fwd_max_age_ms = (uint32_t)num_arg("fwd-max-age-ms", optarg, 1, FWD_MAX_AGE_CAP_MS);
            cluster_opts = 1;
            break;
        case 0x112: fwd_reply_ms = (uint32_t)num_arg("fwd-reply-ms", optarg, 0, 86400000); cluster_opts = 1; break;
        case 0x113: fwd_base = (int)num_arg("fwd-workers", optarg, 1, 4096); cluster_opts = 1; break;
        case 0x114:
            if (!strcmp(optarg, "off"))
                fwd_off = 1;
            else if (strcmp(optarg, "on")) {
                fprintf(stderr, "tsdbd: --forward %s: expected on or off\n", optarg);
                return 2;
            }
            cluster_opts = 1;
            break;
        case 0x11c: { /* the data links' frame check level (server/plcheck.h): every peerlink of this process */
            int lv = peerlink_check_parse(optarg);
            if (lv < 0) {
                fprintf(stderr, "tsdbd: --peer-check %s: expected none, header or full\n", optarg);
                return 2;
            }
            peerlink_set_check_level(lv);
            cluster_opts = 1;
            break;
        }
        case 0x11d:
            if (!strcmp(optarg, "off"))
                rdma_mode = PL_RDMA_OFF;
            else if (!strcmp(optarg, "auto"))
                rdma_mode = PL_RDMA_AUTO;
            else if (!strcmp(optarg, "on"))
                rdma_mode = PL_RDMA_ON;
            else {
                fprintf(stderr, "tsdbd: --peer-rdma %s: expected off, auto or on\n", optarg);
                return 2;
            }
            cluster_opts = 1;
            break;
        case 0x11e:
            if (parse_rdma_devices(optarg, rdma_devs, &rdma_ndevs, PL_RDMA_POOLS_MAX) != 0) {
                fprintf(stderr, "tsdbd: --peer-rdma-device %s: expected NAME[:PORT] (at most %d)\n", optarg,
                        PL_RDMA_POOLS_MAX);
                return 2;
            }
            cluster_opts = 1;
            break;
        case 0x11f:
            if (parse_rdma_kinds(optarg, &rdma_kinds) != 0) {
                fprintf(stderr, "tsdbd: --peer-rdma-kinds %s: expected data kinds (log,bulk,fwd,fwdq,snap,chunk,chunkb,chunkr; "
                                "meta always stays TCP)\n", optarg);
                return 2;
            }
            rdma_kinds_set = 1;
            cluster_opts = 1;
            break;
        case 0x120:
            rdma_pool_mb = (uint64_t)num_arg("peer-rdma-pool-mb", optarg, 1, 16384);
            cluster_opts = 1;
            break;
        case 0x121:
            if (parse_rdma_sl(optarg, rdma_sl) != 0) {
                fprintf(stderr, "tsdbd: --peer-rdma-sl %s: expected SL (0..15) or KIND=SL,...\n", optarg);
                return 2;
            }
            cluster_opts = 1;
            break;
        case 0x122:
            rdma_retry_s = (uint32_t)num_arg("peer-rdma-retry-s", optarg, 0, 86400 * 365);
            rdma_retry_set = 1;
            cluster_opts = 1;
            break;
        case 0x123:
            rdma_poll_us = (uint32_t)num_arg("peer-rdma-poll-us", optarg, 0, 10000);
            cluster_opts = 1;
            break;
        case 0x125:
            rdma_cm = 1;
            cluster_opts = 1;
            break;
        case 0x124:
            allow_ipoib = 1;
            cluster_opts = 1;
            break;
        case 0x131:
            if (!strcmp(optarg, "off"))
                crdma_mode = PL_RDMA_OFF;
            else if (!strcmp(optarg, "auto"))
                crdma_mode = PL_RDMA_AUTO;
            else if (!strcmp(optarg, "on"))
                crdma_mode = PL_RDMA_ON;
            else {
                fprintf(stderr, "tsdbd: --client-rdma %s: expected off, auto or on\n", optarg);
                return 2;
            }
            break;
        case 0x132:
            if (parse_rdma_devices(optarg, crdma_devs, &crdma_ndevs, PL_RDMA_POOLS_MAX) != 0) {
                fprintf(stderr, "tsdbd: --client-rdma-device %s: expected DEV[:PORT][,...] (at most %d)\n", optarg,
                        PL_RDMA_POOLS_MAX);
                return 2;
            }
            break;
        case 0x133:
            crdma_pool_mb = (uint64_t)num_arg("client-rdma-pool-mb", optarg, 1, 16384);
            break;
        case 0x135:
            crdma_poll_us = (uint32_t)num_arg("client-rdma-poll-us", optarg, 0, 10000);
            break;
        case 0x129: {
            if (ndisks >= DISKS_MAX) {
                fprintf(stderr, "tsdbd: at most %d --disk entries\n", DISKS_MAX);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            if (!disk_specs && !(disk_specs = calloc(DISKS_MAX, sizeof *disk_specs))) {
                fprintf(stderr, "tsdbd: out of memory\n");
                free(tier_cfg_entries);
                return 1;
            }
            char derr[256];
            if (disks_parse_spec(optarg, &disk_specs[ndisks], derr, sizeof derr) != 0) {
                fprintf(stderr, "tsdbd: %s\n", derr);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            ndisks++;
            break;
        }
        case 0x12a:
            if (parse_role_mask(optarg, &role_mask) != 0) {
                fprintf(stderr,
                        "tsdbd: --role %s: expected comma- or +-separated list of compute, storage, coordinator (or alias both)\n",
                        optarg);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            role_set = 1;
            cluster_opts = 1;
            break;
        case 0x12b:
            allow_shared_device = 1;
            cluster_opts = 1;
            break;
        case 0x12c:
            adopt_old = (uint32_t)num_arg("adopt", optarg, 0, UINT32_MAX);
            if (adopt_old > 0)
                cluster_opts = 1;
            break;
        case 0x116: chunk_rate = (uint64_t)num_arg("chunk-rate-mb-s", optarg, 0, 1 << 20) << 20; cluster_opts = 1; break;
        case 0x117: g_ec_cfg.settle_grace_s = (uint32_t)num_arg("ec-settle-grace-s", optarg, 0, 86400 * 365); break;
        case 0x118: g_ec_cfg.settle_keep_s = (uint32_t)num_arg("ec-settle-keep-s", optarg, 0, 86400 * 365); break;
        case 0x119: g_ec_cfg.settle_force_s = (uint32_t)num_arg("ec-settle-force-s", optarg, 0, 86400 * 365); break;
        case 0x11a: g_ec_cfg.settle_wait_max_s = (uint32_t)num_arg("ec-settle-wait-max-s", optarg, 0, 86400 * 365); break;
        case 0x134: g_ec_cfg.settle_workers = (uint32_t)num_arg("ec-settle-workers", optarg, 1, ECSETTLE_WORKERS_MAX); break;
        case 0x11b: g_ec_cfg.cache_bytes = (uint64_t)num_arg("ec-cache-mb", optarg, 0, 1ll << 30) << 20; break;
        case 0x127: {
            if (ntier_cfg >= TIERS_STORES_MAX) {
                fprintf(stderr, "tsdbd: at most %d --tier entries\n", TIERS_STORES_MAX);
                free(tier_cfg_entries);
                return 2;
            }
            if (!tier_cfg_entries && !(tier_cfg_entries = calloc(TIERS_STORES_MAX, sizeof *tier_cfg_entries))) {
                fprintf(stderr, "tsdbd: out of memory\n");
                return 1;
            }
            if (parse_tier_spec(optarg, &tier_cfg_entries[ntier_cfg]) != 0) {
                fprintf(stderr, "tsdbd: --tier '%s': expected absolute PATH[:nvme|ssd|hdd|unknown]\n", optarg);
                free(tier_cfg_entries);
                return 2;
            }
            for (int ti = 0; ti < ntier_cfg; ti++) {
                if (strcmp(tier_cfg_entries[ti].path, tier_cfg_entries[ntier_cfg].path) == 0) {
                    fprintf(stderr, "tsdbd: --tier '%s': duplicate store path\n", optarg);
                    free(tier_cfg_entries);
                    return 2;
                }
            }
            ntier_cfg++;
            break;
        }
        case 0x128: tier_cache_mb = (uint64_t)num_arg("tier-cache-mb", optarg, 0, 1ll << 30); break;
        case 'k': rack = optarg; cluster_opts = 1; break;
        case 'S': secret_file = optarg; cluster_opts = 1; break;
        case 0x102: state_dir = optarg; cluster_opts = 1; break;
        case 0x103: power_feed = optarg; cluster_opts = 1; break;
        case 0x104: bmc = optarg; cluster_opts = 1; break;
        case 0x105: witness = 1; cluster_opts = 1; break;
        case 0x106:
            if (!strcmp(optarg, "off"))
                rb_off = 1;
            else if (strcmp(optarg, "on")) {
                fprintf(stderr, "tsdbd: --read-barrier %s: expected on or off\n", optarg);
                return 2;
            }
            cluster_opts = 1;
            break;
        case 'E':
            start_ppid = getppid();
            if (start_ppid == 1) { /* the parent is gone already (or never was one to follow) */
                fprintf(stderr, "tsdbd: --exit-with-parent: the parent has already exited\n");
                return 2;
            }
            /* =PID: the harness's own pid. Without it a launcher that dies between fork and here (a shell that
             * exits, a test killed in that window) hands tsdbd to a subreaper (systemd --user), which getppid()
             * then names as the parent to follow, and the server outlives its test. */
            if (optarg && start_ppid != (pid_t)num_arg("exit-with-parent", optarg, 2, INT_MAX)) {
                fprintf(stderr, "tsdbd: --exit-with-parent=%s: the parent is %d, not %s: it has exited\n", optarg,
                        (int)start_ppid, optarg);
                return 2;
            }
            break;
        case 'O': login_timeout_s = (int)num_arg("login-timeout", optarg, 1, 86400); break;
        case 0x138: tls_cert = optarg; break;
        case 0x139: tls_key = optarg; break;
        case 0x13a: tls_ca = optarg; break;
        case 0x13b:
            if (!strcmp(optarg, "none"))
                tls_client_auth = TSDB_TLS_CLIENT_NONE;
            else if (!strcmp(optarg, "optional"))
                tls_client_auth = TSDB_TLS_CLIENT_OPTIONAL;
            else if (!strcmp(optarg, "require"))
                tls_client_auth = TSDB_TLS_CLIENT_REQUIRE;
            else {
                fprintf(stderr, "tsdbd: --tls-client-auth %s: expected none, optional or require\n", optarg);
                return 2;
            }
            tls_client_auth_set = 1;
            break;
        case 0x13c: {
            char *copy = strdup(optarg);
            char *eq = copy ? strchr(copy, '=') : NULL;
            char *colon = eq ? strrchr(eq + 1, ':') : NULL;
            if (!copy || !eq || !colon || eq == copy || colon == eq + 1 || colon[1] == 0) {
                fprintf(stderr, "tsdbd: --tls-sni '%s': expected HOST=CERT:KEY\n", optarg);
                free(copy);
                free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            *eq = 0;
            *colon = 0;
            if (tls_nsni == tls_sni_cap) {
                size_t nc = tls_sni_cap ? tls_sni_cap * 2 : 8;
                tsdb_tls_sni_spec *ns = realloc(tls_sni, nc * sizeof *ns);
                if (ns)
                    tls_sni = ns;
                char **nb = ns ? realloc(tls_sni_bufs, nc * sizeof *nb) : NULL;
                if (nb)
                    tls_sni_bufs = nb;
                if (!ns || !nb) {
                    free(copy);
                    free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                    free(disk_specs);
                    free(tier_cfg_entries);
                    fprintf(stderr, "tsdbd: out of memory\n");
                    return 1;
                }
                tls_sni_cap = nc;
            }
            tls_sni_bufs[tls_nsni] = copy;
            tls_sni[tls_nsni++] = (tsdb_tls_sni_spec){.host = copy, .cert = eq + 1, .key = colon + 1};
            break;
        }
        case 0x13d:
            if (!strcmp(optarg, "1.2"))
                tls_min_version = TSDB_TLS_MIN_1_2;
            else if (!strcmp(optarg, "1.3"))
                tls_min_version = TSDB_TLS_MIN_1_3;
            else {
                fprintf(stderr, "tsdbd: --tls-min-version %s: expected 1.2 or 1.3\n", optarg);
                free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            tls_min_version_set = 1;
            break;
        case 0x161: mtls_cert = optarg; break;
        case 0x162: mtls_key = optarg; break;
        case 0x163: mtls_ca = optarg; break;
        case 0x164:
            if (!strcmp(optarg, "none"))
                mtls_client_auth = TSDB_TLS_CLIENT_NONE;
            else if (!strcmp(optarg, "optional"))
                mtls_client_auth = TSDB_TLS_CLIENT_OPTIONAL;
            else if (!strcmp(optarg, "require"))
                mtls_client_auth = TSDB_TLS_CLIENT_REQUIRE;
            else {
                fprintf(stderr, "tsdbd: --metrics-tls-client-auth %s: expected none, optional or require\n", optarg);
                free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            mtls_client_auth_set = 1;
            break;
        case 0x165:
            if (!strcmp(optarg, "1.2"))
                mtls_min_version = TSDB_TLS_MIN_1_2;
            else if (!strcmp(optarg, "1.3"))
                mtls_min_version = TSDB_TLS_MIN_1_3;
            else {
                fprintf(stderr, "tsdbd: --metrics-tls-min-version %s: expected 1.2 or 1.3\n", optarg);
                free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            mtls_min_version_set = 1;
            break;
        case 0x166: ptls_cert = optarg; cluster_opts = 1; break;
        case 0x167: ptls_key = optarg; cluster_opts = 1; break;
        case 0x168: ptls_ca = optarg; cluster_opts = 1; break;
        case 0x169:
            if (!strcmp(optarg, "1.2"))
                ptls_min_version = TSDB_TLS_MIN_1_2;
            else if (!strcmp(optarg, "1.3"))
                ptls_min_version = TSDB_TLS_MIN_1_3;
            else {
                fprintf(stderr, "tsdbd: --peer-tls-min-version %s: expected 1.2 or 1.3\n", optarg);
                free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            ptls_min_version_set = 1;
            cluster_opts = 1;
            break;
        case 'X': req_budget = (size_t)num_arg("max-request-memory", optarg, 1, (long long)1 << 24) << 20; break;
        case 'I':
            if (strcmp(optarg, "auto") == 0)
                io = IO_AUTO;
            else if (strcmp(optarg, "uring") == 0)
                io = IO_URING;
            else if (strcmp(optarg, "epoll") == 0)
                io = IO_EPOLL;
            else {
                fprintf(stderr, "tsdbd: --io %s: expected auto, uring or epoll\n", optarg);
                free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                free(disk_specs);
                free(tier_cfg_entries);
                return 2;
            }
            break;
        default:
            if (ch >= 0x200 && hooks && hooks->on_opt) {
                int hrc = hooks->on_opt(hooks->ctx, ch, optarg);
                if (hrc != 0) {
                    free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
                    free(disk_specs);
                    free(tier_cfg_entries);
                    return hrc > 0 ? hrc : 2;
                }
                break;
            }
            goto usage;
        }
    }
#ifdef TSDB_TEST_HOOKS
    /* For tests only (the client suites start tsdbd themselves and cannot all take a flag): the backend of a start
     * without --io. production runs epoll on RHEL-family systems and io_uring elsewhere; both are tested. */
    const char *test_io = getenv("TSDBD_TEST_IO");
    if (test_io && io == IO_AUTO) {
        if (strcmp(test_io, "epoll") == 0)
            io = IO_EPOLL;
        else if (strcmp(test_io, "uring") == 0)
            io = IO_URING;
        else {
            fprintf(stderr, "tsdbd: TSDBD_TEST_IO is epoll or uring\n");
            free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
            free(disk_specs);
            free(tier_cfg_entries);
            return 2;
        }
    }
#endif
    if (cluster_opts && !cluster_on) { /* name what asked for the cluster, and where it was set */
        char list[768];
        size_t lw = 0;
        list[0] = 0;
        for (size_t i = 0; i < TSDBD_NKEYS && lw < sizeof list - 1; i++) {
            const struct cfg_key *k = &tsdbd_keys[i];
            char wb[256];
            if (!k->key || k->kind == CFG_RESERVED || strncmp(k->key, "cluster.", 8) || !strcmp(k->opt, "cluster"))
                continue;
            if (cfg_on_cmdline(orig_argc, orig_argv, k, NULL))
                str_appendf(list, sizeof list, &lw, "%s--%s", lw ? ", " : "", k->opt);
            else if (cfg_where_opt(g_cfg.path ? &g_cfg : NULL, orig_argc, orig_argv, k->opt, wb, sizeof wb))
                str_appendf(list, sizeof list, &lw, "%s%s", lw ? ", " : "", wb);
        }
        fprintf(stderr, "tsdbd: cluster settings are given (%s) but the cluster is off: add --cluster (cluster.enabled "
                        "= true), or remove them\n", list);
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (cluster_on && (!secret_file || !state_dir || o.read_only || o.follow)) {
        fprintf(stderr, "tsdbd: --cluster needs --cluster-secret-file and --state-dir (a local disk, never --dir), "
                        "and a writer (not --read-only or --follow)\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (cluster_on && o.wal_sync_ms != 0) { /* design-cluster.md §5.1: a periodic sync acknowledges before durability */
        fprintf(stderr, "tsdbd: --cluster needs --wal-sync-ms 0 (every write synced before it is acknowledged), not "
                        "%d\n", o.wal_sync_ms);
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (!cluster_on && ndisks > 0) {
        fprintf(stderr, "tsdbd: --disk (storage.disks) is for --cluster\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (cluster_on && ntier_cfg) {
        fprintf(stderr, "tsdbd: --tier (storage.tiers) is for a single-server tier, not --cluster\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (cluster_on && !witness && !role_set) {
        fprintf(stderr,
                "tsdbd: --cluster requires --role (compute, storage, coordinator; combine with , or +) or --witness\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (witness && role_set && role_mask != ROLE_COORDINATOR) {
        fprintf(stderr, "tsdbd: --witness conflicts with --role %s (--witness is an alias for --role coordinator)\n",
                role_mask_name(role_mask));
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (witness && !role_set)
        role_mask = ROLE_COORDINATOR;
    int has_compute = cluster_on && (role_mask & ROLE_COMPUTE) != 0;
    int has_storage = cluster_on && (role_mask & ROLE_STORAGE) != 0;
    int has_coord = cluster_on && (role_mask & ROLE_COORDINATOR) != 0;
    int coord_only = cluster_on && role_mask == ROLE_COORDINATOR;
    int no_vote = cluster_on && !has_coord;
    if (has_compute && has_storage)
        cluster_role = META_ROLE_BOTH;
    else if (has_compute)
        cluster_role = META_ROLE_COMPUTE;
    else if (has_storage)
        cluster_role = META_ROLE_STORAGE;
    else
        cluster_role = META_ROLE_BOTH;
    if (coord_only && (dir || ndisks || ntier_cfg || allow_shared_device || adopt_old)) {
        fprintf(stderr, "tsdbd: %s is a cluster coordinator without volumes: it needs --cluster, and takes no "
                        "--dir, no --disk, no --allow-shared-device, no --adopt and no --tier\n",
                witness ? "--witness" : "--role coordinator");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (coord_only && crdma_mode == PL_RDMA_ON) {
        fprintf(stderr, "tsdbd: %s serves metadata Raft only (no client gateway): --client-rdma on is not valid\n",
                witness ? "--witness" : "--role coordinator");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (coord_only && tls_cert) {
        fprintf(stderr, "tsdbd: %s serves metadata Raft only (no client gateway): --tls-cert is not valid\n",
                witness ? "--witness" : "--role coordinator");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    int storage_only = cluster_on && !has_compute && has_storage;
    if (storage_only && crdma_mode == PL_RDMA_ON) {
        fprintf(stderr, "tsdbd: --role storage serves internal cluster traffic only (no client gateway): "
                        "--client-rdma on is not valid\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (storage_only && tls_cert) {
        fprintf(stderr, "tsdbd: --role storage serves internal cluster traffic only (no client gateway): "
                        "--tls-cert is not valid\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (metrics_ui && !metrics_on) {
        fprintf(stderr, "tsdbd: --metrics-ui requires --metrics-port\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (metrics_ui && (!cluster_on || (!has_compute && !has_coord))) {
        fprintf(stderr, "tsdbd: --metrics-ui is only supported on cluster gateway or coordinator nodes "
                        "(--cluster with compute or coordinator in --role, or --witness)\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if ((!dir && !coord_only && !(cluster_on && ndisks > 0)) || nworkers < 1 || send_timeout_s < 1 || metrics_port < 0 ||
        metrics_port > 65535 || (metrics_addr && !metrics_on) || (cluster_opts && !cluster_on)) {
    usage:
        fprintf(stderr, "usage: tsdbd --version\n"
                        "       tsdbd --compat\n"
                        "       tsdbd [--config FILE | --no-config] [--check-config] [any option below]\n"
                        "             (settings from a .properties file, /etc/tsdb/tsdbd.properties when present; the\n"
                        "             command line wins; --config-keys prints the keys: docs/config.md)\n"
                        "       tsdbd --dir DIR [--listen ADDR] [--port %d|0] [--port-file FILE] [--workers N]\n"
                        "             [--wal-sync-ms MS] [--wal-max-batch-rows 65536] [--partition-ms MS] [--partition-classes 1|0]\n"
                        "             [--granule-rows 8192] (at creation)\n"
                        "             [--no-fsync] [--read-only | --follow [--refresh-ms 100]] [--max-connections 10000]\n"
                        "             [--send-timeout 60] [--io auto|uring|epoll] [--verify-checksums] [--pin-index]\n"
                        "             [--metrics-port N|auto [--metrics-bind ADDR] [--metrics-ui]\n"
                        "              [--metrics-tls-cert CERT --metrics-tls-key KEY [--metrics-tls-ca CA]\n"
                        "               [--metrics-tls-client-auth none|optional|require] [--metrics-tls-min-version 1.2|1.3]]]\n"
                        "             [--max-request-memory MB] [--frame-timeout 60]\n"
                        "             [--query-threads N] [--request-threads N] [--multi-max-rows N] [--feed-streams N]\n"
                        "             [--lttb-max-threshold 16777216]\n"
                        "             [--merge-idle-s 300|-1] [--flush-interval-ms 5000] [--buffer-rows 1048576] [--insert-zstd-level 0|-1|N]\n"
                        "             [--no-auth] [--login-timeout 10] [--exit-with-parent[=PID]]\n"
                        "             [--tls-cert CERT --tls-key KEY [--tls-ca CA] [--tls-client-auth none|optional|require]\n"
                        "              [--tls-sni HOST=CERT:KEY]... [--tls-min-version 1.2|1.3]]\n"
                        "             [--health-domain PREFIX]... [--no-stats] [--latest-cache BYTES]\n"
                        "             [--tenants FILE] [--tenants-settle 30]\n"
                        "             [--cluster --cluster-secret-file F --state-dir DIR [--peer-port %d|0]\n"
                        "              [--peer-listen ADDR] [--advertise HOST] [--peer-advertise HOST:PORT] [--rack NAME]\n"
                        "              [--power-feed NAME]\n"
                        "              [--bmc ADDR] [--read-barrier on|off] [--forward on|off] [--fwd-wait-ms 2000]\n"
                        "              [--peer-check none|header|full] [--peer-rdma off|auto|on]\n"
                        "              [--peer-rdma-device DEV[:PORT]] [--peer-rdma-kinds KINDS]\n"
                        "              [--peer-rdma-pool-mb 64] [--peer-rdma-sl 0|KIND=SL,...]\n"
                        "              [--peer-rdma-retry-s 600] [--peer-rdma-poll-us 0] [--peer-rdma-cm]\n"
                        "              [--peer-allow-ipoib]\n"
                        "              [--fwd-max-age-ms 1000] [--fwd-reply-ms 30000] [--fwd-workers 4]\n"
                        "              [--disk PATH[:CLASS]]... --role compute|storage|coordinator[,...] [--allow-shared-device]\n"
                        "              [--adopt OLD] [--chunk-rate-mb-s 0]]\n"
                        "             [--ec-settle-grace-s 3600] [--ec-settle-keep-s 86400] [--ec-settle-force-s 3600]\n"
                        "             [--ec-settle-wait-max-s 7200] [--ec-settle-workers 4] [--ec-cache-mb MB]\n"
                        "             [--tier PATH[:CLASS]]... [--tier-cache-mb MB]\n"
                        "       tsdbd --role coordinator --cluster --cluster-secret-file F --state-dir DIR [--peer-port %d|0]\n"
                        "             [--peer-listen ADDR] [--advertise HOST] [--peer-advertise HOST:PORT] [--rack NAME]\n"
                        "             [--power-feed NAME] [--bmc ADDR] [--peer-check none|header|full]\n"
                        "             [--metrics-port N|auto [--metrics-bind ADDR] [--metrics-ui]\n"
                        "              [--metrics-tls-cert CERT --metrics-tls-key KEY [--metrics-tls-ca CA]\n"
                        "               [--metrics-tls-client-auth none|optional|require] [--metrics-tls-min-version 1.2|1.3]]]\n"
                        "             [--port-file FILE] [--exit-with-parent[=PID]]\n",
                TSDB_DEFAULT_PORT, TSDB_DEFAULT_PORT + 1, TSDB_DEFAULT_PORT + 1);
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (tls_cert && !*tls_cert)
        tls_cert = NULL;
    if (tls_key && !*tls_key)
        tls_key = NULL;
    if (tls_ca && !*tls_ca)
        tls_ca = NULL;
    if ((tls_cert != NULL) != (tls_key != NULL)) {
        fprintf(stderr, "tsdbd: --tls-cert and --tls-key must be given together\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (!tls_cert && (tls_ca || tls_nsni > 0 || (tls_client_auth_set && tls_client_auth != TSDB_TLS_CLIENT_NONE) ||
                      tls_min_version_set)) {
        fprintf(stderr, "tsdbd: TLS options require --tls-cert and --tls-key\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (tls_client_auth != TSDB_TLS_CLIENT_NONE && !tls_ca) {
        fprintf(stderr, "tsdbd: --tls-client-auth %s requires --tls-ca\n",
                tls_client_auth == TSDB_TLS_CLIENT_REQUIRE ? "require" : "optional");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (tls_ca && !tls_client_auth_set) {
        fprintf(stderr, "tsdbd: --tls-ca requires --tls-client-auth optional|require (or explicit --tls-client-auth none)\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (mtls_cert && !*mtls_cert)
        mtls_cert = NULL;
    if (mtls_key && !*mtls_key)
        mtls_key = NULL;
    if (mtls_ca && !*mtls_ca)
        mtls_ca = NULL;
    if ((mtls_cert != NULL) != (mtls_key != NULL)) {
        fprintf(stderr, "tsdbd: --metrics-tls-cert and --metrics-tls-key must be given together\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (!mtls_cert && (mtls_ca || (mtls_client_auth_set && mtls_client_auth != TSDB_TLS_CLIENT_NONE) ||
                       mtls_min_version_set)) {
        fprintf(stderr, "tsdbd: --metrics-tls-* options require --metrics-tls-cert and --metrics-tls-key\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (mtls_cert && !metrics_on) {
        fprintf(stderr, "tsdbd: --metrics-tls-cert requires --metrics-port\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (mtls_client_auth != TSDB_TLS_CLIENT_NONE && !mtls_ca) {
        fprintf(stderr, "tsdbd: --metrics-tls-client-auth %s requires --metrics-tls-ca\n",
                mtls_client_auth == TSDB_TLS_CLIENT_REQUIRE ? "require" : "optional");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (mtls_ca && !mtls_client_auth_set) {
        fprintf(stderr, "tsdbd: --metrics-tls-ca requires --metrics-tls-client-auth optional|require "
                        "(or explicit --metrics-tls-client-auth none)\n");
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 2;
    }
    if (ptls_cert && !*ptls_cert)
        ptls_cert = NULL;
    if (ptls_key && !*ptls_key)
        ptls_key = NULL;
    if (ptls_ca && !*ptls_ca)
        ptls_ca = NULL;
    if (ptls_cert || ptls_key || ptls_ca || ptls_min_version_set) {
        if (!ptls_cert || !ptls_key || !ptls_ca) {
            fprintf(stderr, "tsdbd: peer TLS requires --peer-tls-cert, --peer-tls-key, and --peer-tls-ca together (strict mTLS)\n");
            free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
            free(disk_specs);
            free(tier_cfg_entries);
            return 2;
        }
        if (rdma_mode == PL_RDMA_ON) {
            fprintf(stderr, "tsdbd: --peer-rdma on cannot be combined with --peer-tls-* (peer TLS runs over TCP)\n");
            free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
            free(disk_specs);
            free(tier_cfg_entries);
            return 2;
        }
        if (rdma_mode == PL_RDMA_AUTO)
            fprintf(stderr, "tsdbd: peer TLS enabled; disabling automatic peer RDMA upgrade (peer TLS runs over TCP)\n");
        rdma_mode = PL_RDMA_OFF;
    }
    if (check_config) { /* the file and the command line are well-formed: what tsdbd would run with */
        int mbind_dflt = metrics_ui && !metrics_addr;
        char *mbuf = NULL;
        size_t mlen = 0;
        FILE *mf = (role_set || mbind_dflt) ? open_memstream(&mbuf, &mlen) : NULL;
        if (mf) {
            cfg_print_effective(mf, g_cfg.path ? &g_cfg : NULL, use_keys, use_nkeys, orig_argc, orig_argv);
            fclose(mf);
            const char *p = mbuf, *end = mbuf + mlen;
            while (p < end) {
                const char *nl = memchr(p, '\n', (size_t)(end - p));
                size_t ll = nl ? (size_t)(nl - p) : (size_t)(end - p);
                if (mbind_dflt && ll == 9 && memcmp(p, "# not set", 9) == 0 && nl && nl + 1 < end) {
                    const char *p2 = nl + 1;
                    const char *nl2 = memchr(p2, '\n', (size_t)(end - p2));
                    size_t ll2 = nl2 ? (size_t)(nl2 - p2) : (size_t)(end - p2);
                    if (ll2 == 15 && memcmp(p2, "#metrics.bind =", 15) == 0) {
                        fputs("# default\nmetrics.bind = 127.0.0.1\n", stdout);
                        p = nl2 ? nl2 + 1 : end;
                        continue;
                    }
                }
                if (role_set && ll >= 15 && memcmp(p, "cluster.role = ", 15) == 0)
                    fprintf(stdout, "cluster.role = %s\n", role_mask_name(role_mask));
                else
                    fwrite(p, 1, nl ? ll + 1 : ll, stdout);
                p = nl ? nl + 1 : end;
            }
            free(mbuf);
        } else {
            cfg_print_effective(stdout, g_cfg.path ? &g_cfg : NULL, use_keys, use_nkeys, orig_argc, orig_argv);
        }
        free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
        free(disk_specs);
        free(tier_cfg_entries);
        return 0;
    }
    if (tls_cert) {
        char terr[512];
        tsdb_tls_config tcfg = {
            .cert = tls_cert,
            .key = tls_key,
            .ca = tls_ca,
            .client_auth = tls_client_auth,
            .min_version = tls_min_version,
            .sni = tls_sni,
            .nsni = tls_nsni,
        };
        g_tls = tsdb_tls_ctx_new(&tcfg, terr, sizeof terr);
        if (!g_tls) {
            fprintf(stderr, "tsdbd: %s\n", terr);
            free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
            free(disk_specs);
            free(tier_cfg_entries);
            return 1;
        }
        fprintf(stderr, "tsdbd: TLS enabled (min TLS %s, client auth %s, %zu SNI cert%s)\n",
                tls_min_version == TSDB_TLS_MIN_1_3 ? "1.3" : "1.2",
                tls_client_auth == TSDB_TLS_CLIENT_REQUIRE ? "require" :
                tls_client_auth == TSDB_TLS_CLIENT_OPTIONAL ? "optional" : "none",
                tls_nsni, tls_nsni == 1 ? "" : "s");
    }
    free_tls_sni(&tls_sni, &tls_sni_bufs, &tls_nsni);
    if (mtls_cert) {
        char terr[512];
        tsdb_tls_config mcfg = {
            .cert = mtls_cert,
            .key = mtls_key,
            .ca = mtls_ca,
            .client_auth = mtls_client_auth,
            .min_version = mtls_min_version,
        };
        g_metrics_tls = tsdb_tls_ctx_new(&mcfg, terr, sizeof terr);
        if (!g_metrics_tls) {
            fprintf(stderr, "tsdbd: metrics %s\n", terr);
            if (g_tls) {
                tsdb_tls_ctx_free(g_tls);
                g_tls = NULL;
            }
            free(disk_specs);
            free(tier_cfg_entries);
            return 1;
        }
        fprintf(stderr, "tsdbd: metrics TLS enabled (min TLS %s, client auth %s)\n",
                mtls_min_version == TSDB_TLS_MIN_1_3 ? "1.3" : "1.2",
                mtls_client_auth == TSDB_TLS_CLIENT_REQUIRE ? "require" :
                mtls_client_auth == TSDB_TLS_CLIENT_OPTIONAL ? "optional" : "none");
    }
    if (ptls_cert) {
        char terr[512];
        tsdb_tls_config pscfg = {
            .cert = ptls_cert,
            .key = ptls_key,
            .ca = ptls_ca,
            .client_auth = TSDB_TLS_CLIENT_REQUIRE,
            .min_version = ptls_min_version,
        };
        tsdb_tls_client_config pccfg = {
            .ca = ptls_ca,
            .cert = ptls_cert,
            .key = ptls_key,
            .min_version = ptls_min_version,
        };
        g_peer_tls_srv = tsdb_tls_ctx_new(&pscfg, terr, sizeof terr);
        if (!g_peer_tls_srv) {
            fprintf(stderr, "tsdbd: peer %s\n", terr);
            if (g_tls) { tsdb_tls_ctx_free(g_tls); g_tls = NULL; }
            if (g_metrics_tls) { tsdb_tls_ctx_free(g_metrics_tls); g_metrics_tls = NULL; }
            free(disk_specs);
            free(tier_cfg_entries);
            return 1;
        }
        g_peer_tls_cli = tsdb_tls_client_ctx_new(&pccfg, terr, sizeof terr);
        if (!g_peer_tls_cli) {
            fprintf(stderr, "tsdbd: peer %s\n", terr);
            tsdb_tls_ctx_free(g_peer_tls_srv);
            g_peer_tls_srv = NULL;
            if (g_tls) { tsdb_tls_ctx_free(g_tls); g_tls = NULL; }
            if (g_metrics_tls) { tsdb_tls_ctx_free(g_metrics_tls); g_metrics_tls = NULL; }
            free(disk_specs);
            free(tier_cfg_entries);
            return 1;
        }
        fprintf(stderr, "tsdbd: cluster peer mTLS enabled (min TLS %s)\n",
                ptls_min_version == TSDB_TLS_MIN_1_3 ? "1.3" : "1.2");
    }
    /* Snapshot RDMA config once (single-threaded, before metrics_start) for /api/cluster monitoring UI. */
    g_rdma_ui_cfg.mode = rdma_mode_to_metrics(coord_only ? PL_RDMA_OFF : rdma_mode);
    g_rdma_ui_cfg.cm_configured = coord_only ? 0 : rdma_cm;
    g_rdma_ui_cfg.pool_mb = rdma_pool_mb;
    g_rdma_ui_cfg.client_mode = rdma_mode_to_metrics((coord_only || storage_only) ? PL_RDMA_OFF : crdma_mode);
    if (rdma_ndevs == 0) {
        snprintf(g_rdma_ui_cfg.devices, sizeof g_rdma_ui_cfg.devices, "auto");
    } else {
        size_t pos = 0;
        bool trunc = false;
        g_rdma_ui_cfg.devices[0] = '\0';
        for (int i = 0; i < rdma_ndevs; i++) {
            size_t rem = sizeof g_rdma_ui_cfg.devices - pos;
            if (rem <= 4) {
                trunc = true;
                break;
            }
            int w;
            if (rdma_devs[i].port)
                w = snprintf(g_rdma_ui_cfg.devices + pos, rem, "%s%s:%d", i ? "," : "", rdma_devs[i].name,
                             rdma_devs[i].port);
            else
                w = snprintf(g_rdma_ui_cfg.devices + pos, rem, "%s%s", i ? "," : "", rdma_devs[i].name);
            if (w <= 0)
                break;
            if ((size_t)w >= rem) {
                trunc = true;
                break;
            }
            pos += (size_t)w;
        }
        if (trunc) {
            size_t tail = sizeof g_rdma_ui_cfg.devices - 4;
            memcpy(g_rdma_ui_cfg.devices + tail, "...", 4);
        }
    }
#ifdef TSDB_TEST_HOOKS
    /* Parse and validate mutant / test env hooks before opening the database or spawning background threads so an
     * unknown mutant name exits cleanly with status 2 under ASan/LSan and TSan. */
    test_loop_stall = getenv("TSDBD_TEST_LOOP_STALL");
    test_read_stall = getenv("TSDBD_TEST_READ_STALL");
    test_route_moved = getenv("TSDBD_TEST_ROUTE_MOVED") ? atoi(getenv("TSDBD_TEST_ROUTE_MOVED")) : 0;
    test_cold = getenv("TSDBD_TEST_COLD") && *getenv("TSDBD_TEST_COLD") ? getenv("TSDBD_TEST_COLD") : NULL;
    if ((margin_mutant = margin_mutant_parse(getenv("TSDBD_MARGIN_MUTANT"))) < 0) {
        fprintf(stderr, "tsdbd: TSDBD_MARGIN_MUTANT=%s: no such mutant\n", getenv("TSDBD_MARGIN_MUTANT"));
        return 2;
    }
    if (margin_mutant)
        fprintf(stderr, "tsdbd: TSDBD_MARGIN_MUTANT=%s\n", getenv("TSDBD_MARGIN_MUTANT"));
    if (tier_mutant_env_init() != 0)
        return 2;
    test_query_status = getenv("TSDBD_TEST_QUERY_STATUS") ? atoi(getenv("TSDBD_TEST_QUERY_STATUS")) : 0;
    if (getenv("TSDB_ROUTE_MUTANT") && *getenv("TSDB_ROUTE_MUTANT")) { /* "" is unset (an exported empty name) */
        static const char *const names[] = {"",           "rightsbeforeroute", "movedoffcopy",
                                            "replicaread", "spanaccepted",      "nocopyserved"};
        for (int i = 1; i < (int)(sizeof names / sizeof names[0]); i++)
            if (strcmp(getenv("TSDB_ROUTE_MUTANT"), names[i]) == 0)
                route_mutant = i;
        if (!route_mutant) {
            fprintf(stderr, "tsdbd: TSDB_ROUTE_MUTANT=%s: no such mutant\n", getenv("TSDB_ROUTE_MUTANT"));
            return 2;
        }
        fprintf(stderr, "tsdbd: TSDB_ROUTE_MUTANT=%s\n", names[route_mutant]);
    }
    if ((feed_mutant = getenv("TSDBD_FEED_MUTANT")) != NULL && *feed_mutant) {
        static const char *const names[] = {"norights", "staleauth", "nocap", "nocancel", "nopark", "latepos",
                                            "nofirstpos", "nomidpos", "posgroup", "nomem", "slowopen", "earlypos"};
        size_t i = 0;
        while (i < sizeof names / sizeof names[0] && strcmp(feed_mutant, names[i]))
            i++;
        if (i == sizeof names / sizeof names[0]) {
            fprintf(stderr, "tsdbd: TSDBD_FEED_MUTANT=%s: no such mutant\n", feed_mutant);
            return 2;
        }
        fprintf(stderr, "tsdbd: TSDBD_FEED_MUTANT=%s\n", feed_mutant);
    }
    if (getenv("TSDBD_TEST_FEED_POS_MS")) /* tests: 0, a position after every event */
        feed_pos_ms = atoi(getenv("TSDBD_TEST_FEED_POS_MS"));
    if (getenv("TSDBD_FWD_MUTANT") && *getenv("TSDBD_FWD_MUTANT")) {
        static const char *const names[] = {"",        "fwdtwice", "fwdoldframe", "fwdunavonbreak", "fwdnouser",
                                            "fwdretry", "fwdnolease", "fwdnowait", "fwdauthlag",
                                            "fwdchunknowait", "fwdinline", "fwdownerage", "fwdarrival",
                                            "fwdgone", "fwdownerclose", "fwdtailclose", "fwdepoch",
                                            "fwdcreateread", "fwdopkind", "fwdopkindread"};
        for (int i = 1; i < (int)(sizeof names / sizeof names[0]); i++)
            if (strcmp(getenv("TSDBD_FWD_MUTANT"), names[i]) == 0)
                fwdx_mutant = i;
        if (!fwdx_mutant) {
            fprintf(stderr, "tsdbd: TSDBD_FWD_MUTANT=%s: no such mutant\n", getenv("TSDBD_FWD_MUTANT"));
            return 2;
        }
        fprintf(stderr, "tsdbd: TSDBD_FWD_MUTANT=%s\n", names[fwdx_mutant]);
    }
    test_fwd_stall = getenv("TSDBD_TEST_FWD_STALL") && *getenv("TSDBD_TEST_FWD_STALL") ? getenv("TSDBD_TEST_FWD_STALL")
                                                                                          : NULL;
    test_fwd_knobs = getenv("TSDBD_TEST_FWD_KNOBS") && *getenv("TSDBD_TEST_FWD_KNOBS") ? getenv("TSDBD_TEST_FWD_KNOBS")
                                                                                        : NULL;
    if (getenv("TSDBD_TEST_FWD_Q_MAX") && *getenv("TSDBD_TEST_FWD_Q_MAX")) {
        unsigned long long v = strtoull(getenv("TSDBD_TEST_FWD_Q_MAX"), NULL, 10);
        if (v > 0)
            fwd_q_max_reqs = (size_t)v;
    }
    /* also as TSDB_REPLD_MUTANT names, so that tests/repld_mutants.sh plants them like the driver's */
    const char *rmu = getenv("TSDB_REPLD_MUTANT");
    test_no_moved = getenv("TSDBD_TEST_NO_MOVED") != NULL || (rmu && !strcmp(rmu, "nomoved"));
    test_depose_moved = getenv("TSDBD_TEST_DEPOSE_MOVED") != NULL || (rmu && !strcmp(rmu, "deposemoved"));
    test_lead_now = rmu && !strcmp(rmu, "leadnow");
    if (getenv("TSDBD_TEST_AUTH_DELAY_MS"))
        test_auth_delay_ms = atoi(getenv("TSDBD_TEST_AUTH_DELAY_MS"));
    {
        struct plr_pool_cfg pc_chk = PLR_POOL_CFG_DEFAULT;
        if (apply_plrdma_test(&pc_chk, 0) != 0)
            return 2;
    }
#endif
    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t secret_len = 0;
    if (cluster_on) {
        char err[512];
        if (cluster_read_secret(secret_file, secret, sizeof secret, &secret_len, err, sizeof err) != 0) {
            fprintf(stderr, "tsdbd: %s\n", err);
            return 1;
        }
        const char *host = advertise ? advertise : addr;
        if (!strcmp(host, "0.0.0.0") || !strcmp(host, "::")) {
            fprintf(stderr, "tsdbd: --cluster on a wildcard --listen needs --advertise HOST\n");
            return 2;
        }
    }
    if (peer_advertise) {
        const char *colon = strrchr(peer_advertise, ':');
        char *end = NULL;
        long pp = colon ? strtol(colon + 1, &end, 10) : 0;
        if (!colon || colon == peer_advertise || !colon[1] || *end || pp < 1 || pp > 65535 || strlen(peer_advertise) >= META_ADDR_MAX) {
            fprintf(stderr, "tsdbd: --peer-advertise wants HOST:PORT, not '%s'\n", peer_advertise);
            return 1;
        }
    }
    const char *mbind = metrics_addr ? metrics_addr : (metrics_ui ? "127.0.0.1" : addr);
    if (coord_only) {
        /* A coordinator / witness (design-ha-modes.md §7.1 item 7): the cluster thread (and optional metrics/UI port)
         * and nothing else. No --dir, no engine, no client port, volumes_ok 0 (never in placement); a voter candidate
         * on any small machine with a local disk. The port file names the peer port first ("PEER PID MPORT PEER"), so
         * a harness that waits for the first number finds a server that serves. */
        peerlink_set_allow_ipoib(allow_ipoib);
        if (peer_port < 0)
            peer_port = TSDB_DEFAULT_PORT + 1;
        if (port_file)
            unlink(port_file);
        int wfd = listen_on(peer_addr ? peer_addr : addr, &peer_port);
        if (wfd < 0)
            return 1;
        char ierr[256];
        if (peerlink_check_ipoib_fd(wfd, ierr, sizeof ierr) != 0 ||
            (advertise && peerlink_check_ipoib_addr(advertise, ierr, sizeof ierr) != 0) ||
            (peer_advertise && peerlink_check_ipoib_addr(peer_advertise, ierr, sizeof ierr) != 0)) {
            fprintf(stderr, "tsdbd: %s\n", ierr);
            close(wfd);
            return 1;
        }
        int mfd = -1;
        if (metrics_on) {
            metrics_enable();
            if ((mfd = listen_on(mbind, &metrics_port)) < 0) {
                close(wfd);
                return 1;
            }
        }
        signal(SIGINT, on_signal);
        signal(SIGTERM, on_signal);
        signal(SIGPIPE, SIG_IGN);
        signal(SIGHUP, SIG_IGN);
        const char *host = advertise ? advertise : addr;
        const char *lb = strchr(host, ':') ? "[" : "", *rb = strchr(host, ':') ? "]" : "";
        char cadv[256], padv[256];
        snprintf(cadv, sizeof cadv, "%s%s%s:0", lb, host, rb);
        snprintf(padv, sizeof padv, "%s%s%s:%d", lb, host, rb, peer_port);
        if (peer_advertise)
            snprintf(padv, sizeof padv, "%s", peer_advertise);
        if (mfd >= 0) {
            register_cluster_metrics();
            metrics_cfg mc = {.db = NULL,
                              .listen_fd = mfd,
                              .io = "none",
                              .role = "coordinator",
                              .max_conns = 0,
                              .workers = workers_now,
                              .request_memory = request_memory_now,
                              .request_memory_limit = req_budget,
                              .margins = metrics_margins,
                              .peer_links = peerlink_up_by_check,
                              .peer_rdma = tsdbd_peer_rdma_metrics,
                              .pace = pace_metrics,
                              .cluster_snap = creport_snap_take,
                              .cluster_snap_free = creport_snap_free,
                              .tls = g_metrics_tls};
            if (metrics_ui) {
                struct cluster_ui_cfg ucfg = {.start_time = time(NULL),
                                              .role = "coordinator",
                                              .margins = metrics_margins,
                                              .vol_diverged = NULL,
                                              .peer_rdma = tsdbd_peer_rdma_metrics,
                                              .pace = pace_metrics,
                                              .fwd_peers = NULL,
                                              .chunk_peers = NULL};
                cluster_ui_hb_enable();
                cluster_ui_init(&ucfg);
                mc.ui_html = cluster_ui_html(&mc.ui_html_len);
                mc.ui_json = cluster_ui_render_json;
            }
            int mrc = metrics_start(&mc);
            if (mrc != 0) {
                fprintf(stderr, "tsdbd: metrics thread: %s\n", strerror(-mrc));
                close(mfd);
                close(wfd);
                return 1;
            }
            if (metrics_ui && !metrics_addr && strcmp(addr, "127.0.0.1") != 0 && strcmp(addr, "::1") != 0 &&
                strcmp(addr, "localhost") != 0)
                fprintf(stderr,
                        "tsdbd: metrics: --metrics-ui defaulted bind to 127.0.0.1 (pass --metrics-bind to expose remotely)\n");
            fprintf(stderr, "tsdbd: metrics on %s:%d%s%s\n", mbind, metrics_port,
                    g_metrics_tls ? " (TLS)" : "", mc.ui_html ? " (UI enabled)" : "");
        }
        struct cluster_cfg wc = {.state_dir = state_dir, .peer_fd = wfd, .advertise = cadv, .peer_advertise = padv,
                                 .rack = rack, .power_feed = power_feed, .bmc = bmc, .witness = 1,
                                 .secret = secret, .secret_len = secret_len,
                                 .peer_tls_srv = g_peer_tls_srv, .peer_tls_cli = g_peer_tls_cli};
        if (cluster_start(&wc) != 0) {
            if (mfd >= 0) {
                metrics_stop();
                creport_reset();
            }
            return 1;
        }
        tsdb_wipe(secret, sizeof secret);
        fprintf(stderr, "tsdbd: %s: cluster peer port on %s:%d (advertised as %s), no volumes\n",
                witness ? "witness" : "coordinator", peer_addr ? peer_addr : addr, peer_port, padv);
        if (port_file && write_port_file(port_file, peer_port, metrics_on ? metrics_port : 0, peer_port) != 0) {
            fprintf(stderr, "tsdbd: cannot write %s: %s\n", port_file, strerror(errno));
            if (mfd >= 0)
                metrics_stop();
            cluster_stop();
            if (mfd >= 0)
                creport_reset();
            return 1;
        }
        wait_until_stop(start_ppid);
        fprintf(stderr, "tsdbd: shutting down\n");
        if (mfd >= 0)
            metrics_stop();
        cluster_stop();
        if (mfd >= 0)
            creport_reset();
        if (g_metrics_tls) {
            tsdb_tls_ctx_free(g_metrics_tls);
            g_metrics_tls = NULL;
        }
        if (g_peer_tls_srv) {
            tsdb_tls_ctx_free(g_peer_tls_srv);
            g_peer_tls_srv = NULL;
        }
        if (g_peer_tls_cli) {
            tsdb_tls_ctx_free(g_peer_tls_cli);
            g_peer_tls_cli = NULL;
        }
        return 0;
    }
    if (port_file)
        unlink(port_file);
    if (cluster_on) {
        /* R13 (E47, E58): validate --disk / --dir DISK metadata and st_dev before opening the database or state dir. */
        struct disk_spec *all_specs = calloc(DISKS_MAX, sizeof *all_specs);
        if (!all_specs) {
            fprintf(stderr, "tsdbd: out of memory\n");
            free(disk_specs);
            free(tier_cfg_entries);
            return 1;
        }
        int nall = 0;
        for (int i = 0; i < ndisks && nall < DISKS_MAX; i++)
            all_specs[nall++] = disk_specs[i];
        free(disk_specs);
        disk_specs = NULL;
        if (dir) {
            if (nall >= DISKS_MAX) {
                fprintf(stderr, "tsdbd: at most %d disks including --dir\n", DISKS_MAX);
                free(all_specs);
                free(tier_cfg_entries);
                return 2;
            }
            struct disk_spec ds = {0};
            snprintf(ds.path, sizeof ds.path, "%s", dir);
            ds.stated_class = DISK_CLASS_NONE;
            ds.from_dir = 1;
            all_specs[nall++] = ds;
        }
        struct disks_cfg dcfg = {.specs = all_specs,
                                 .nspecs = nall,
                                 .state_dir = state_dir,
                                 .role = cluster_role,
                                 .allow_shared_device = allow_shared_device,
                                 .adopt_old = adopt_old};
        char derr[512];
        int drc = disks_prepare(&dcfg, derr, sizeof derr);
        free(all_specs);
        if (drc != 0) {
            fprintf(stderr, "tsdbd: %s\n", derr);
            free(tier_cfg_entries);
            return 1;
        }
        if (!dir) {
            dir = disks_primary_dir();
            if (!dir) {
                fprintf(stderr, "tsdbd: no usable disk directory found\n");
                free(tier_cfg_entries);
                return 1;
            }
        }
    } else {
        free(disk_specs);
        disk_specs = NULL;
    }
    /* The tenants (docs/design-stats.md 4): the engine opens with the list, so it counts under it from the start */
    char **tn_list = NULL;
    size_t tn_n = 0;
    if (tn_init(dir, tenants_file, !no_auth, tenants_settle, &tn_list, &tn_n) != 0)
        return 1;
    o.tenants = (const char *const *)tn_list;
    o.ntenants = tn_n;
    /* R15 D17: when storage.tiers (--tier) is given, verify it matches TIERS's non-lost stores before opening. */
    if (ntier_cfg > 0) {
        int trc = check_storage_tiers(dir, tier_cfg_entries, ntier_cfg);
        free(tier_cfg_entries);
        tier_cfg_entries = NULL;
        if (trc != 0) {
            tn_free_list(tn_list, tn_n);
            return 1;
        }
    } else {
        free(tier_cfg_entries);
        tier_cfg_entries = NULL;
    }
    if (tier_cache_mb > 0)
        tsdb_tier_set_cache_bytes((size_t)(tier_cache_mb << 20));
    ecsettle_set_workers(g_ec_cfg.settle_workers);
    /* r8f: the cluster ec volumes' cold side (server/chunkpeer.h), before tsdb_open opens the tier it hooks into */
    if (cluster_on && !witness && chunkpeer_cluster_start(dir) != 0) {
        fprintf(stderr, "tsdbd: the peer cold ops do not start\n");
        return 1;
    }
    /* a read error under a part's mapping fails that request with TSDB_ERR_IO and marks the part, never the whole
     * process (src/busguard.h); before the open, whose threads (merges, statistics) read parts too */
    int bgrc = tsdb_sigbus_guard_install();
    if (bgrc != 0)
        fprintf(stderr, "tsdbd: the SIGBUS guard is not installed (%s): a read error under a part's mapping ends the "
                        "process%s\n", tsdb_strerror(bgrc),
                bgrc == TSDB_ERR_INVALID
                    ? " (AddressSanitizer: ASAN_OPTIONS=handle_sigbus=0; ThreadSanitizer: not supported)"
                    : "");
#ifdef TSDB_TEST_HOOKS
    if (getenv("TSDBD_TEST_NO_MERGES") && atoi(getenv("TSDBD_TEST_NO_MERGES")) != 0)
        o.merge_threads = 0;
#endif
    int rc = tsdb_open(dir, &o, &db);
    tn_free_list(tn_list, tn_n);
    if (rc) {
        fprintf(stderr, "tsdbd: %s: %s\n", dir, tsdb_strerror(rc));
        return 1;
    }
    if (cluster_on && (rc = tsdb_cvol_mode(db)) != 0) { /* DECISION D2: the root holds USERS only; it names what */
        fprintf(stderr, "tsdbd: %s cannot be a cluster node's data directory: %s\n", dir, tsdb_strerror(rc));
        tsdb_close(db);
        return 1;
    }
    if (tn_start(db) != 0) {
        tsdb_close(db);
        return 1;
    }
    char start_id[33] = "";
    uint32_t start_node_id = 0;
    {
        uint8_t raw[16];
        if (cluster_on && state_dir && cluster_peek_node(state_dir, raw, &start_node_id)) {
            for (int k = 0; k < 16; k++)
                snprintf(start_id + k * 2, 3, "%02x", raw[k]);
        } else if (!cluster_on) {
            read_db_id(dir, start_id, sizeof start_id);
        }
    }
    tsdbd_start_info sinfo = {
        .db = db,
        .dir = dir,
        .state_dir = state_dir,
        .cluster_id = *start_id ? start_id : cluster_on ? "none" : "standalone",
        .node_id = start_node_id,
        .cluster_on = cluster_on != 0,
        .read_only = o.read_only != 0,
        .follow = o.follow != 0,
        .no_auth = no_auth != 0,
        .stats_enabled = o.stats >= 0,
    };
    if (hooks && hooks->on_open) {
        int hrc = hooks->on_open(hooks->ctx, &sinfo);
        if (hrc != 0) {
            tn_stop();
            tsdb_close(db);
            return hrc > 0 ? hrc : 1;
        }
    }
    if (hooks && hooks->ext_auth)
        auth_set_ext(hooks->ext_auth);
    /* A13: login unless --no-auth, and then a superuser must exist; USERS is read before anyone connects */
    if (no_auth && !storage_only) {
        char wb[512];
        const char *w = cfg_where_opt(g_cfg.path ? &g_cfg : NULL, orig_argc, orig_argv, "no-auth", wb, sizeof wb);
        fprintf(stderr, "tsdbd: %s%s: no login, every client may read and write every series (user admin ops "
                        "are refused, A28): listen on a trusted interface only%s\n",
                w ? "" : "--no-auth", w ? w : "",
                w ? "; set by the configuration file (--no-auth=false on the command line turns login back on)" : "");
    }
    g_reader_only = o.read_only || o.follow;
    static const auth_group_ops group_users = {cluster_set_users_watch, cluster_users_caught_up, cluster_user_propose,
                                               cluster_user_sync, cluster_users_through};
    if (cluster_on) /* S2-1: the users are the metadata group's, never the root's USERS */
        auth_set_group(&group_users);
    if (auth_init(dir, !no_auth && !storage_only, !o.read_only && !o.follow, db) != 0) {
        tn_stop();
        tsdb_close(db);
        return 1;
    }
    tsdb_set_write_wait_hook(db, write_on_wait, NULL); /* before the workers start */
    if (dom_init(db, health_domains, nhealth, dom_waits) != 0) {
        tn_stop();
        tsdb_close(db);
        return 1;
    }
#ifdef TSDB_TEST_HOOKS
    if (getenv("TSDBD_TEST_HOLD_LARGE_MS") && (hold_large_ms = atoi(getenv("TSDBD_TEST_HOLD_LARGE_MS"))) > 0)
        tsdb_test_precommit(db, hold_large, NULL);
    if (getenv("TSDBD_TEST_PARTS_CAP")) {
        long pc = strtol(getenv("TSDBD_TEST_PARTS_CAP"), NULL, 10);
        if (pc > 0)
            atomic_store(&parts_to_throw_insert, (size_t)pc);
    }
#endif
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max; /* one descriptor per connection */
#ifdef __APPLE__ /* the hard limit is "infinity", which setrlimit refuses: the kernel's own cap */
        if (rl.rlim_cur > OPEN_MAX)
            rl.rlim_cur = OPEN_MAX;
#endif
        setrlimit(RLIMIT_NOFILE, &rl);
    }
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY && max_conns + 64 > rl.rlim_cur) {
        max_conns = rl.rlim_cur > 64 ? rl.rlim_cur - 64 : 1;
        fprintf(stderr, "tsdbd: descriptor limit %llu: at most %zu connections\n", (unsigned long long)rl.rlim_cur,
                max_conns);
    }
    /* static: the accept and failwatch threads read it through a pointer, and a startup failure after they began
     * (the port file) returns from main while they may not have read it yet */
    static int lfd = -1;
    if (cluster_on && peer_port < 0) /* by default the client port + 1; with --port 0 one the kernel chooses */
        peer_port = port == 0 || port == 65535 ? 0 : port + 1;
    if (storage_only) {
        if (port > 0 && port != TSDB_DEFAULT_PORT)
            fprintf(stderr, "tsdbd: --role storage: ignoring --port %d (storage nodes serve internal cluster traffic only)\n",
                    port);
        lfd = -1;
        port = 0;
    } else {
        lfd = listen_on(addr, &port);
        if (lfd < 0)
            return 1;
    }
    int pfd = -1;
    if (cluster_on) {
        peerlink_set_allow_ipoib(allow_ipoib);
        if ((pfd = listen_on(peer_addr ? peer_addr : addr, &peer_port)) < 0)
            return 1;
        char ierr[256];
        if (peerlink_check_ipoib_fd(pfd, ierr, sizeof ierr) != 0 ||
            (advertise && peerlink_check_ipoib_addr(advertise, ierr, sizeof ierr) != 0) ||
            (peer_advertise && peerlink_check_ipoib_addr(peer_advertise, ierr, sizeof ierr) != 0)) {
            fprintf(stderr, "tsdbd: %s\n", ierr);
            close(pfd);
            return 1;
        }
    }
    int mfd = -1;
    if (metrics_on || cluster_on) {
        metrics_enable(); /* before any connection: histograms feed /metrics and §8.4 p99 halving */
        eng_set_wal_sync_observer(metrics_wal_sync);
        if (cluster_on)
            eng_set_io_observer(tsdbd_eng_io_obs);
    }
    if (metrics_on && (mfd = listen_on(mbind, &metrics_port)) < 0)
        return 1;
    if (!storage_only) {
        wake_fd = wake_open();
        if (wake_fd < 0) {
            fprintf(stderr, "tsdbd: wake-up descriptor: %s\n", strerror(errno));
            return 1;
        }
#ifdef TSDBD_NO_URING
        if (io == IO_URING) {
            fprintf(stderr, "tsdbd: io_uring: not in this build (NO_URING=1)\n");
            return 1;
        }
        io = IO_EPOLL;
#else
        if (io != IO_EPOLL) {
            struct io_uring_params params = {
                .flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN
#ifdef IORING_SETUP_TASKRUN_FLAG
                         | IORING_SETUP_TASKRUN_FLAG
#endif
            };
            if ((rc = io_uring_queue_init_params(4096, &ring, &params)) < 0) {
                params = (struct io_uring_params){.flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN};
                rc = io_uring_queue_init_params(4096, &ring, &params);
            }
            if (rc < 0) {
                params = (struct io_uring_params){0}; /* older kernels */
                rc = io_uring_queue_init_params(4096, &ring, &params);
            }
            /* Under auto every error falls back, the reason logged: EPERM is policy
             * (kernel.io_uring_disabled, seccomp), ENOSYS a kernel without it, EINVAL
             * one too old for what we ask, EACCES a security module, ENOMEM a locked
             * memory limit; epoll serves the same clients in all of these. */
            if (rc < 0 && io == IO_URING) {
                fprintf(stderr, "tsdbd: io_uring: %s\n", strerror(-rc));
                return 1;
            }
            if (rc < 0)
                fprintf(stderr, "tsdbd: io_uring unavailable (%s%s), using epoll\n", strerror(-rc),
                        rc == -EPERM ? ": see sysctl kernel.io_uring_disabled" : "");
            io = rc < 0 ? IO_EPOLL : IO_URING;
        }
#endif
        tick_fd = tick_open();
        if (tick_fd < 0) {
            fprintf(stderr, "tsdbd: " TICK_WHAT ": %s\n", strerror(errno));
            return 1;
        }
        if (io == IO_EPOLL) {
            struct epoll_event e = {.events = EPOLLIN, .data.fd = wake_fd}, t = {.events = EPOLLIN, .data.fd = tick_fd};
            if ((epfd = epoll_create1(EPOLL_CLOEXEC)) < 0 || epoll_ctl(epfd, EPOLL_CTL_ADD, wake_fd, &e) != 0 ||
                epoll_ctl(epfd, EPOLL_CTL_ADD, tick_fd, &t) != 0) {
                fprintf(stderr, "tsdbd: epoll: %s\n", strerror(errno));
                return 1;
            }
        }
    }
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN); /* a client that went away is a send error, not a death */
    /* SIGHUP reads the --tenants file again; without one there is nothing to reload, and a closing terminal must not
     * take the server down */
    signal(SIGHUP, tenants_file ? on_hup : SIG_IGN);
    pthread_t *workers = NULL;
    if (!storage_only) {
        workers = calloc((size_t)nworkers, sizeof *workers);
        workq.base_workers = workq.running_workers = nworkers;
        /* Scale per-worker retained insert_packed scratch (4 arrays: raw, ts, vals, series) against req_budget
         * so many workers or a small --max-request-memory never permanently pin more than a quarter of it, while
         * large-RAM hosts retain full 1M-row batch buffers without per-call mmap/munmap TLB shootdowns. */
        size_t max_w = (size_t)nworkers + (size_t)(cluster_on ? fwd_base : 0);
        if (max_w < 1)
            max_w = 1;
        size_t dyn = req_budget / (16 * max_w);
        pack_keep.raw = dyn < PACK_RAW_MAX ? dyn : PACK_RAW_MAX;
        pack_keep.arr = dyn < PACK_ARR_MAX ? dyn : PACK_ARR_MAX;
        if (req_budget >= (256u << 20)) {
            size_t lim = req_budget / 8;
            if (lim > ((size_t)1024 << 20))
                lim = (size_t)1024 << 20;
            rx_pool.limit = lim;
        }
    }
    if (mfd >= 0 || cluster_on) {
        if (cluster_on)
            register_cluster_metrics();
        metrics_cfg mc = {.db = db,
                          .listen_fd = mfd,
                          .io = storage_only ? "none" : (io == IO_URING ? "io_uring" : "epoll"),
                          .role = storage_only ? "storage" : o.follow ? "follower" : o.read_only ? "read-only" : "writer",
                          .max_conns = storage_only ? 0 : max_conns,
                          .workers = workers_now,
                          .request_memory = request_memory_now,
                          .request_memory_limit = req_budget,
                          .fwd_peers = (cluster_on && !storage_only) ? fwd_metrics_rows : NULL,
                          .snap = cluster_on ? snap_metrics : NULL,
                          .vol_diverged = metrics_vol_diverged,
                          .margins = cluster_on ? metrics_margins : NULL,
                          .peer_links = cluster_on ? peerlink_up_by_check : NULL,
                          .peer_rdma = cluster_on ? tsdbd_peer_rdma_metrics : NULL,
                          .chunk_peers = cluster_on ? chunk_peer_metrics_rows : NULL,
                          .pace = cluster_on ? pace_metrics : NULL,
                          .on_p99_halved = cluster_on ? pace_set_p99_halved : NULL,
                          .cluster_snap = cluster_on ? creport_snap_take : NULL,
                          .cluster_snap_free = cluster_on ? creport_snap_free : NULL,
                          .tier = (!cluster_on && dom.tier) ? tsdbd_tier_metrics : NULL,
                          .storage_domains = tsdbd_storage_domain_metrics,
                          .tls = g_metrics_tls};
        if (metrics_ui && mfd >= 0 && cluster_on && (has_compute || has_coord)) {
            struct cluster_ui_cfg ucfg = {.start_time = time(NULL),
                                          .role = role_mask_name(role_mask),
                                          .margins = metrics_margins,
                                          .vol_diverged = metrics_vol_diverged,
                                          .peer_rdma = tsdbd_peer_rdma_metrics,
                                          .pace = pace_metrics,
                                          .fwd_peers = !storage_only ? fwd_metrics_rows : NULL,
                                          .chunk_peers = chunk_peer_metrics_rows};
            cluster_ui_hb_enable();
            cluster_ui_init(&ucfg);
            mc.ui_html = cluster_ui_html(&mc.ui_html_len);
            mc.ui_json = cluster_ui_render_json;
        }
        int mrc = metrics_start(&mc);
        if (mrc != 0) { /* the operator asked for it: a monitoring gap must not be silent */
            fprintf(stderr, "tsdbd: metrics thread: %s\n", strerror(-mrc));
            return 1;
        }
        if (mfd >= 0) {
            if (metrics_ui && !metrics_addr && strcmp(addr, "127.0.0.1") != 0 && strcmp(addr, "::1") != 0 &&
                strcmp(addr, "localhost") != 0)
                fprintf(stderr,
                        "tsdbd: metrics: --metrics-ui defaulted bind to 127.0.0.1 (pass --metrics-bind to expose remotely)\n");
            fprintf(stderr, "tsdbd: metrics on %s:%d%s%s\n", mbind, metrics_port,
                    g_metrics_tls ? " (TLS)" : "", mc.ui_html ? " (UI enabled)" : "");
        }
    }
    pthread_t acceptor, failwatch;
    if (!storage_only) {
        for (int i = 0; i < nworkers; i++) {
            if ((rc = tsdb_thread_create(&workers[i], worker_main, NULL)) != 0) {
                fprintf(stderr, "tsdbd: cannot start worker %d: %s\n", i + 1, strerror(rc));
                return 1;
            }
        }
    }
#ifdef TSDB_TEST_HOOKS
    {
        const char *ct = getenv("TSDB_CLUSTER_TEST");
        if (ct && strstr(ct, "fail_root_file=1"))
            snprintf(fail_root_path, sizeof fail_root_path, "%s/failroot", dir);
    }
#endif
    if (!storage_only && (rc = tsdb_thread_create(&acceptor, accept_main, &lfd)) != 0) {
        fprintf(stderr, "tsdbd: cannot start a thread: %s\n", strerror(rc));
        return 1;
    }
    if ((rc = tsdb_thread_create(&failwatch, failwatch_main, &lfd)) != 0) {
        fprintf(stderr, "tsdbd: cannot start a thread: %s\n", strerror(rc));
        return 1;
    }
    if (!storage_only && (rc = auth_start_reload()) != 0) {
        fprintf(stderr, "tsdbd: cannot start the USERS reload thread: %s\n", strerror(rc));
        return 1;
    }
    if (cluster_on) {
        struct pl_rdma_cfg rcfg = {0};
        rcfg.mode = rdma_mode;
        rcfg.kinds = rdma_kinds_set ? rdma_kinds : 0;
        memcpy(rcfg.sl, rdma_sl, sizeof rcfg.sl);
        rcfg.retry_ms = rdma_retry_set ? (rdma_retry_s == 0 ? UINT64_MAX : (uint64_t)rdma_retry_s * 1000ull) : 600000ull;
        rcfg.poll_us = rdma_poll_us;
        if (rdma_mode != PL_RDMA_OFF) {
            char rerr[256];
            const struct plr_ops *rops = NULL;
            const struct plr_cm_ops *cm_ops = NULL;
            if (rdma_cm) {
                cm_ops = plrdma_cm(rerr, sizeof rerr);
                if (!cm_ops) {
                    if (rdma_mode == PL_RDMA_ON) {
                        fprintf(stderr, "tsdbd: --peer-rdma on --peer-rdma-cm: %s\n", rerr);
                        return 1;
                    }
                    fprintf(stderr, "tsdbd: %s; data links stay on TCP\n", rerr);
                } else {
                    rops = cm_ops->verbs;
                }
            } else {
                rops = plrdma_verbs(rerr, sizeof rerr);
                if (!rops) {
                    if (rdma_mode == PL_RDMA_ON) {
                        fprintf(stderr, "tsdbd: --peer-rdma on: %s\n", rerr);
                        return 1;
                    }
                    fprintf(stderr, "tsdbd: %s; data links stay on TCP\n", rerr);
                }
            }
            if (rops) {
                int nd = rdma_ndevs ? rdma_ndevs : 1;
                for (int i = 0; i < nd; i++) {
                    struct plr_pool_cfg pc = PLR_POOL_CFG_DEFAULT;
                    pc.dev = rdma_ndevs ? rdma_devs[i].name : NULL;
                    pc.port = rdma_ndevs ? rdma_devs[i].port : 0;
                    plr_pool_shape((uint32_t)rdma_pool_mb, &pc);
#ifdef TSDB_TEST_HOOKS
                    if (apply_plrdma_test(&pc, 1) != 0) {
                        for (int j = 0; j < rdma_npools; j++)
                            plr_pool_close(rdma_pools[j]);
                        return 2;
                    }
#endif
                    struct plr_pool *pool = plr_pool_open(rops, &pc, rerr, sizeof rerr);
                    if (!pool) {
                        if (rdma_mode == PL_RDMA_ON) {
                            fprintf(stderr, "tsdbd: --peer-rdma on: %s\n", rerr);
                            for (int j = 0; j < rdma_npools; j++)
                                plr_pool_close(rdma_pools[j]);
                            return 1;
                        }
                        fprintf(stderr, "tsdbd: %s\n", rerr);
                        continue;
                    }
                    rdma_pools[rdma_npools++] = pool;
                    rcfg.pools[rcfg.npools++] = pool;
                }
                if (rcfg.npools == 0) {
                    fprintf(stderr, "tsdbd: no RDMA pool opened; data links stay on TCP\n");
                } else {
                    int have_test_slots = 0;
#ifdef TSDB_TEST_HOOKS
                    for (const char *tp = getenv("TSDB_PLRDMA_TEST"); tp && *tp;) {
                        const char *cm = strchr(tp, ',');
                        size_t tl = cm ? (size_t)(cm - tp) : strlen(tp);
                        if ((tl > 5 && !strncmp(tp, "slot=", 5)) || (tl > 5 && !strncmp(tp, "data=", 5)) ||
                            (tl > 4 && !strncmp(tp, "ctl=", 4)) || (tl > 5 && !strncmp(tp, "send=", 5)) ||
                            (tl > 11 && !strncmp(tp, "data_slots=", 11)) ||
                            (tl > 10 && !strncmp(tp, "ctl_slots=", 10)) ||
                            (tl > 11 && !strncmp(tp, "send_slots=", 11))) {
                            have_test_slots = 1;
                            break;
                        }
                        if (!cm)
                            break;
                        tp = cm + 1;
                    }
#endif
                    if (!have_test_slots && rdma_pool_mb >= 64 && rdma_pool_mb < 256) {
                        /* Larger credit windows for bulk/streaming kinds (24+4+24: 768 KiB at 32 KiB slots for
                         * 64-127 MiB pools, 1.5 MiB at 64 KiB slots for 128-255 MiB pools) while latency/control
                         * kinds (LOG, FWD, CHUNK, CHUNKR) keep pool defaults (12+4+16 at 32 KiB / 16+4+16 at 64 KiB).
                         * A link gets the larger window only while the pool still holds every other link's share
                         * (plr_pool_expect); pools < 64 MiB keep compact defaults; >= 256 MiB has >= 128 KiB slots. */
                        static const int bulk_kinds[] = {PL_KIND_BULK, PL_KIND_SNAP, PL_KIND_CHUNKB, PL_KIND_FWDQ};
                        for (size_t bk = 0; bk < sizeof bulk_kinds / sizeof bulk_kinds[0]; bk++) {
                            rcfg.data_slots[bulk_kinds[bk]] = 24;
                            rcfg.send_slots[bulk_kinds[bk]] = 24;
                        }
                    }
                }
                if (rcfg.npools > 0 && rdma_cm) {
                    struct plr_cm_addr bind = {0};
                    for (int j = 0; j < rdma_npools && !bind.af; j++) {
                        const struct plr_port *pp = plr_pool_port(rdma_pools[j]);
                        if (pp && pp->cm_af)
                            bind.af = pp->cm_af;
                    }
                    if (!bind.af) {
                        const char *pa = peer_addr ? peer_addr : addr;
                        bind.af = (pa && strchr(pa, ':')) ? 6 : 4;
                    }
                    rdma_cm_lis = plr_cm_listen(cm_ops, &bind, rerr, sizeof rerr);
                    if (!rdma_cm_lis) {
                        if (rdma_mode == PL_RDMA_ON) {
                            fprintf(stderr, "tsdbd: --peer-rdma on --peer-rdma-cm: %s\n", rerr);
                            for (int j = 0; j < rdma_npools; j++)
                                plr_pool_close(rdma_pools[j]);
                            return 1;
                        }
                        fprintf(stderr, "tsdbd: %s; data links stay on TCP\n", rerr);
                        for (int j = 0; j < rdma_npools; j++)
                            plr_pool_close(rdma_pools[j]);
                        rdma_npools = 0;
                        rcfg.npools = 0;
                    } else {
                        struct plr_cm_addr bound;
                        plr_cm_listener_addr(rdma_cm_lis, &bound);
                        fprintf(stderr, "tsdbd: rdma_cm listener on port %u\n", (unsigned)bound.port);
                        rcfg.cm = 1;
                        rcfg.cm_ops = cm_ops;
                        rcfg.cm_lis = rdma_cm_lis;
                    }
                }
            }
        }
        peerlink_set_rdma(&rcfg);
        peerlink_set_tls(g_peer_tls_cli);
        const char *host = advertise ? advertise : addr;
        const char *lb = strchr(host, ':') ? "[" : "", *rb = strchr(host, ':') ? "]" : "";
        char cadv[256], padv[256];
        if (storage_only)
            snprintf(cadv, sizeof cadv, "%s%s%s:0", lb, host, rb);
        else
            snprintf(cadv, sizeof cadv, "%s%s%s:%d", lb, host, rb, port);
        snprintf(padv, sizeof padv, "%s%s%s:%d", lb, host, rb, peer_port);
        if (peer_advertise) /* what the metadata says, not the real peer port (a proxy in front of it, a NAT) */
            snprintf(padv, sizeof padv, "%s", peer_advertise);
        struct cluster_cfg cc = {.state_dir = state_dir, .data_dir = dir, .peer_fd = pfd, .advertise = cadv,
                                 .peer_advertise = padv, .rack = rack, .power_feed = power_feed, .bmc = bmc,
                                 .no_vote = no_vote, .read_barrier_off = rb_off, .secret = secret,
                                 .secret_len = secret_len, .loop_gated = storage_only ? 0 : 1,
                                 .refuse_log_replicas = storage_only,
                                 .peer_tls_srv = g_peer_tls_srv, .peer_tls_cli = g_peer_tls_cli};
        if (scrubd_start(db, dir) != 0)
            return 1;
        eccache_set_corrupt_hook(on_ec_corrupt);
        ecgc_set_pinned_cb(tsdbd_volume_backup_pinned, NULL);
        cvol_set_storage_only(storage_only);
        cluster_set_shared_ack_div_fn(tsdbd_shvol_ack_div);
        if (cvol_start(db, dir) != 0 || shvol_start(db, state_dir, rb_off, tsdbd_shvol_dom_health) != 0 ||
            cluster_start(&cc) != 0 ||
            (!storage_only && (fwd_start() != 0 || fwd_cluster_start(fwd_on_event, NULL) != 0))) {
            atomic_store(&stopping, 1);
            if (lfd >= 0) {
                shutdown(lfd, SHUT_RDWR);
                pthread_join(acceptor, NULL);
            }
            pthread_join(failwatch, NULL);
            if (lfd >= 0)
                close(lfd);
            if (mfd >= 0 || cluster_on)
                metrics_stop();
            eng_set_wal_sync_observer(NULL);
            eng_set_io_observer(NULL);
            scrubd_stop();
            cluster_stop();
            creport_reset();
            chunkpeer_cluster_stop();
            shvol_stop();
            cvol_stop();
            ecgc_set_pinned_cb(NULL, NULL);
            peerlink_set_rdma(NULL);
            peerlink_set_tls(NULL);
            plr_cm_listener_close(rdma_cm_lis);
            rdma_cm_lis = NULL;
            for (int i = 0; i < rdma_npools; i++)
                plr_pool_close(rdma_pools[i]);
            if (!storage_only && workers) {
                pthread_mutex_lock(&workq.lock);
                workq.stop = true;
                pthread_cond_broadcast(&workq.cv);
                pthread_mutex_unlock(&workq.lock);
                for (int i = 0; i < nworkers; i++)
                    pthread_join(workers[i], NULL);
                free(workers);
                pthread_mutex_lock(&workq.lock);
                while (workq.running_workers > 0)
                    pthread_cond_wait(&workq.gone_cv, &workq.lock);
                pthread_mutex_unlock(&workq.lock);
            }
            auth_shutdown();
            auth_set_ext(NULL);
            tn_stop();
            dom_shutdown();
            tsdb_close(db);
            chunkpeer_quiesce();
            tsdb_wipe(secret, sizeof secret);
            return 1;
        }
        char cerr[512];
        if (disks_start(cerr, sizeof cerr) != 0) {
            fprintf(stderr, "tsdbd: %s\n", cerr);
            scrubd_stop();
            cluster_stop();
            fwd_cluster_stop();
            shvol_stop();
            cvol_stop();
            return 1;
        }
        cvol_disks_ready();
        const char *chunk_paths[CHUNKSRV_DIRS_MAX];
        int chunk_prefs[CHUNKSRV_DIRS_MAX];
        bool chunk_draining[CHUNKSRV_DIRS_MAX];
        int chunk_classes[CHUNKSRV_DIRS_MAX];
        int nchunk = 0;
        disks_chunk_layout_ex(chunk_paths, chunk_prefs, chunk_draining, chunk_classes, CHUNKSRV_DIRS_MAX, &nchunk);
        if (chunksrv_cluster_start_ex2(chunk_paths, chunk_prefs, chunk_draining, chunk_classes, nchunk, chunk_rate,
                                       cerr, sizeof cerr) != 0) {
            fprintf(stderr, "tsdbd: %s\n", cerr);
            disks_stop();
            scrubd_stop();
            cluster_stop();
            fwd_cluster_stop();
            shvol_stop();
            cvol_stop();
            return 1;
        }
        if (disks_drain_start() != 0) {
            fprintf(stderr, "tsdbd: cannot start the local chunk drain driver\n");
            chunksrv_cluster_stop();
            disks_stop();
            scrubd_stop();
            cluster_stop();
            fwd_cluster_stop();
            shvol_stop();
            cvol_stop();
            return 1;
        }
        struct disk_usage_hooks du_hooks = {
            .vol_disk = cvol_vol_disk,
            .vols_on_disk = cvol_vols_on_disk,
            .wake_vol = repld_wake_vol,
        };
        if (disk_usage_start(db, &du_hooks) != 0) {
            fprintf(stderr, "tsdbd: cannot start per-disk usage accounting\n");
            disks_drain_stop();
            chunksrv_cluster_stop();
            disks_stop();
            scrubd_stop();
            cluster_stop();
            fwd_cluster_stop();
            shvol_stop();
            cvol_stop();
            return 1;
        }
        if (dom_disk_init(cerr, sizeof cerr) != 0) {
            fprintf(stderr, "tsdbd: %s\n", cerr);
            disk_usage_stop();
            disks_drain_stop();
            chunksrv_cluster_stop();
            disks_stop();
            scrubd_stop();
            cluster_stop();
            fwd_cluster_stop();
            shvol_stop();
            cvol_stop();
            return 1;
        }
        if (!witness && sfill_cluster_start(db, state_dir) != 0) {
            fprintf(stderr, "tsdbd: cannot start the stripe fill worker\n");
            dom_disk_shutdown();
            disk_usage_stop();
            disks_drain_stop();
            chunksrv_cluster_stop();
            disks_stop();
            scrubd_stop();
            cluster_stop();
            fwd_cluster_stop();
            shvol_stop();
            cvol_stop();
            return 1;
        }
        crash_point(CP_CLUSTER_STARTED); /* the harness restarts the node and counts the hit (tests/jepsen) */
        tsdb_wipe(secret, sizeof secret);
        fprintf(stderr, "tsdbd: cluster peer port on %s:%d (advertised as %s)\n", peer_addr ? peer_addr : addr,
                peer_port, padv);
    }
    if (!storage_only && crdma_mode != PL_RDMA_OFF) {
        char rerr[256];
#ifdef TSDB_TEST_RDMAFAKE
        const struct plr_ops *crops = rdmafake_start(port);
#else
        const struct plr_ops *crops = plrdma_verbs(rerr, sizeof rerr);
#endif
        if (!crops) {
            if (crdma_mode == PL_RDMA_ON) {
                fprintf(stderr, "tsdbd: --client-rdma on: %s\n", rerr);
                return 1;
            }
            fprintf(stderr, "tsdbd: client rdma: %s; client connections stay on TCP\n", rerr);
        } else {
            int nd = crdma_ndevs ? crdma_ndevs : 1;
            for (int i = 0; i < nd; i++) {
                struct plr_pool_cfg pc = PLR_POOL_CFG_DEFAULT;
                pc.dev = crdma_ndevs ? crdma_devs[i].name : NULL;
                pc.port = crdma_ndevs ? crdma_devs[i].port : 0;
                pc.pool_bytes = (size_t)crdma_pool_mb << 20;
                if (crdma_pool_mb <= 2) {
                    pc.slot = 2048;
                    pc.data_slots = 4;
                    pc.ctl_slots = 4;
                    pc.send_slots = 8;
                } else if (crdma_pool_mb < 16) {
                    pc.slot = 8192;
                    pc.data_slots = 6;
                    pc.ctl_slots = 4;
                    pc.send_slots = 10;
                } else if (crdma_pool_mb >= 1024) {
                    pc.slot = 262144;
                    pc.data_slots = 16;
                    pc.ctl_slots = 4;
                    pc.send_slots = 16;
                } else if (crdma_pool_mb >= 256) {
                    pc.slot = 131072;
                    pc.data_slots = 24;
                    pc.ctl_slots = 4;
                    pc.send_slots = 24;
                } else if (crdma_pool_mb >= 128) {
                    pc.slot = 65536;
                    pc.data_slots = 16;
                    pc.ctl_slots = 4;
                    pc.send_slots = 16;
                }
                struct plr_pool *pool = plr_pool_open(crops, &pc, rerr, sizeof rerr);
                if (!pool) {
                    if (crdma_mode == PL_RDMA_ON) {
                        fprintf(stderr, "tsdbd: --client-rdma on: %s\n", rerr);
                        for (int j = 0; j < client_rdma_npools; j++)
                            plr_pool_close(client_rdma_pools[j]);
                        client_rdma_npools = 0;
                        return 1;
                    }
                    fprintf(stderr, "tsdbd: client rdma: %s\n", rerr);
                    continue;
                }
                client_rdma_pools[client_rdma_npools++] = pool;
            }
            if (client_rdma_npools > 0)
                fprintf(stderr, "tsdbd: client RDMA enabled (%d pool%s, %" PRIu64 " MiB/pool)\n",
                        client_rdma_npools, client_rdma_npools == 1 ? "" : "s", crdma_pool_mb);
            else
                fprintf(stderr, "tsdbd: no client RDMA pool opened; client connections stay on TCP\n");
        }
    }
    if (hooks && hooks->on_start && hooks->on_start(hooks->ctx, &sinfo) != 0) {
        fprintf(stderr, "%s: extension start failed\n", prog);
        return 1;
    }
    fs_warn(db, o.verify_checksums);
    if (storage_only) {
        fprintf(stderr, "tsdbd: storage node serving %s on peer %s:%d, no client gateway, simd %s\n", dir,
                peer_addr ? peer_addr : addr, peer_port, tsdb_simd_level());
        /* Like --witness, write the peer port first ("PEER PID MPORT PEER") so harnesses waiting on port_file see a
         * positive port; metadata advertises client addr HOST:0 because no client port is opened. */
        if (port_file && write_port_file(port_file, peer_port, metrics_on ? metrics_port : 0, peer_port) != 0) {
            fprintf(stderr, "tsdbd: cannot write %s: %s\n", port_file, strerror(errno));
            return 1;
        }
        crash_point(CP_SERVING);
        wait_until_stop(start_ppid);
    } else {
        /* io stays last: scripts read it from the end of this line (bench-tsdb.sh, test_stability) */
        fprintf(stderr, "tsdbd: serving %s%s on %s:%d, %d workers, up to %zu connections, %s, simd %s, io %s\n", dir,
                o.follow ? " (following its writer)" : o.read_only ? " (read only)" : "", addr, port, nworkers,
                max_conns, no_auth ? "no login (--no-auth)" : "login required", tsdb_simd_level(),
                io == IO_URING ? "io_uring" : "epoll");
        if (port_file && write_port_file(port_file, port, metrics_on ? metrics_port : 0,
                                          cluster_on ? peer_port : 0) != 0) { /* last: whoever reads it finds a server that serves */
            fprintf(stderr, "tsdbd: cannot write %s: %s\n", port_file, strerror(errno));
            return 1;
        }
        crash_point(CP_SERVING); /* the node is known to its clients now: the harness sees it end while it serves */
#ifndef TSDBD_NO_URING
        if (io == IO_URING)
            uring_loop();
        else
#endif
            ep_loop();
    }

    fprintf(stderr, "tsdbd: shutting down\n");
    if (hooks && hooks->on_closing)
        hooks->on_closing(hooks->ctx);
    if (lfd >= 0) {
        shutdown(lfd, SHUT_RDWR); /* stops listening, and ends the accept thread's accept() */
        pthread_join(acceptor, NULL);
    }
    pthread_join(failwatch, NULL);
    if (lfd >= 0)
        close(lfd);
    if (mfd >= 0 || cluster_on)
        metrics_stop(); /* before tsdb_close: it reads the database */
    eng_set_wal_sync_observer(NULL);
    eng_set_io_observer(NULL);
    if (cluster_on) {
        scrubd_stop();
        dom_disk_shutdown(); /* stop per-disk probes & recovery threads before cluster/cvol/chunksrv close */
        cluster_stop();
        chunksrv_cluster_abort_calls(); /* wake outbound chunk calls so sfill/drain/cvol workers join promptly;
                                         * remaining shutdown-time remote reads return TSDB_ERR_UNAVAILABLE at once */
        cvol_backup_stop();   /* stops volume backup workers while chunk server & db are still open */
        sfill_cluster_stop(); /* stops fill workers while chunk server & db are still open */
        disks_drain_stop();   /* stops local chunk drain driver while chunk server is still open */
        disk_usage_stop();    /* stops per-disk usage sampler while db & cvol are still open */
        creport_reset();
        if (!storage_only)
            fwd_cluster_stop(); /* after the cluster thread: it hands the forwarding links no socket any more; freed below */
        chunksrv_cluster_stop(); /* likewise for the chunk links; freed below */
        disks_stop(); /* release disk locks and unregister HBS_DISKS / disk metrics */
        chunkpeer_cluster_stop(); /* its installer thread names the chunk server: before that is freed */
        shvol_stop(); /* release shared-mode OFD locks cleanly after cluster thread stops */
        cvol_stop(); /* after the cluster thread: no push or report reaches it any more */
        ecgc_set_pinned_cb(NULL, NULL); /* clear backup-pin hook after all cluster volumes closed */
    }
    if (!storage_only) {
        pthread_mutex_lock(&workq.lock);
        workq.stop = true;
        pthread_cond_broadcast(&workq.cv);
        pthread_mutex_unlock(&workq.lock);
        for (conn *c = conns; c; c = c->next) { /* wake workers waiting for output space */
            pthread_mutex_lock(&c->lock);
            atomic_store(&c->closing, true);
            if (c->out_waiters > 0)
                pthread_cond_broadcast(&c->cv);
            pthread_mutex_unlock(&c->lock);
        }
        for (int i = 0; i < nworkers; i++)
            pthread_join(workers[i], NULL);
        free(workers);
        pthread_mutex_lock(&workq.lock); /* and the extra ones, which are detached */
        while (workq.running_workers > 0)
            pthread_cond_wait(&workq.gone_cv, &workq.lock);
        pthread_mutex_unlock(&workq.lock);
    }
    bool peer_links_ended = true;
    if (cluster_on) {
        if (!storage_only) {
            fwd_join(); /* the reserved workers of forwarded requests */
            fwd_cluster_free(); /* no worker can call into the forwarding links any more */
        }
        peer_links_ended = chunksrv_cluster_free(); /* nor into the chunk server; its stores are closed (the flocks released) */
        peerlink_set_rdma(NULL);
        peerlink_set_tls(NULL);
        if (peer_links_ended) { /* beside a hung disk its links run on, and may be using the listener and the pools, or about to */
            plr_cm_listener_close(rdma_cm_lis);
            rdma_cm_lis = NULL;
            for (int i = 0; i < rdma_npools; i++)
                plr_pool_close(rdma_pools[i]);
        }
        if (!storage_only) {
            fwdr_tab_free(fwd_tab);
            fwd_tab = NULL;
        }
    }
    if (!storage_only) {
#ifndef TSDBD_NO_URING
        if (io == IO_URING)
            io_uring_queue_exit(&ring);
        else
#endif
            close(epfd);
    }
    while (conns)
        conn_free(conns);
    if (g_tls) {
        tsdb_tls_ctx_free(g_tls);
        g_tls = NULL;
    }
    if (g_metrics_tls) {
        tsdb_tls_ctx_free(g_metrics_tls);
        g_metrics_tls = NULL;
    }
    if (peer_links_ended) {
        if (g_peer_tls_srv) {
            tsdb_tls_ctx_free(g_peer_tls_srv);
            g_peer_tls_srv = NULL;
        }
        if (g_peer_tls_cli) {
            tsdb_tls_ctx_free(g_peer_tls_cli);
            g_peer_tls_cli = NULL;
        }
    }
    for (int i = 0; i < client_rdma_npools; i++)
        plr_pool_close(client_rdma_pools[i]);
    client_rdma_npools = 0;
    rx_pool_drain();
    while (ready_head) { /* only dead ones are left */
        conn *c = ready_head;
        ready_head = c->ready_next;
        c->in_ready = false;
        if (!c->rdma_in_ready && !c->rdma_in_dirty)
            free(c);
    }
    while (rdma_ready_head) { /* only dead ones are left */
        conn *c = rdma_ready_head;
        rdma_ready_head = c->rdma_ready_next;
        c->rdma_in_ready = false;
        if (!c->rdma_in_dirty)
            free(c);
    }
    while (rdma_dirty_head) { /* only dead ones are left */
        conn *c = rdma_dirty_head;
        rdma_dirty_head = c->rdma_dirty_next;
        c->rdma_in_dirty = false;
        free(c);
    }
    free(fd_conn);
    auth_shutdown(); /* after the connections, whose states it frees */
    auth_set_ext(NULL);
    if (hooks && hooks->on_stop)
        hooks->on_stop(hooks->ctx); /* after the last request; before what it reads goes */
    tn_stop(); /* before the engine it sets tenants on */
    for (size_t i = 0; i < new_conns.n; i++)
        close(new_conns.fds[i]);
    free(new_conns.fds);
    dom_shutdown();
    /* A cluster volume its driver stopped on an engine failure (D13) is no failure of the server: it is closed first
     * (repld_close_failed), so that tsdb_close's result is the other volumes' alone. (tsdb_volume_failed is no test
     * of the others: a slot with no engine, such as a cluster volume refused at its open, answers TSDB_ERR_INVALID.) */
    repld_close_failed();
    rc = tsdb_close(db);
    if (cluster_on)
        chunkpeer_quiesce(); /* wait for any detached fan, primary or hedge threads before process exit */
    if (atomic_load(&db_failed))
        return 1; /* close failed too, by design: nothing more was written */
    if (rc)
        fprintf(stderr, "tsdbd: close: %s\n", tsdb_strerror(rc));
    return rc ? 1 : 0;
}

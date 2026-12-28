/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The verbs transport under peerlink (docs/design-rdma.md §4, D5, D7-D9; track rd-verbs): a `struct pl_transport`
 * (server/pltransport.h) over one RC queue pair per link connection, SEND/RECV only, no remote key ever handed out.
 *
 * Layers. plrdma.c knows nothing of libibverbs: it calls the verbs it needs through `struct plr_ops`, a table of a
 * dozen operations in its own small types, so that the transport compiles and is tested everywhere (tests/plr_fake.h
 * is an in-memory fabric behind the same table, tests/test_plrdma.c runs peerlink over it), and so that the real table
 * (server/plrdma_dl.c, built only where rdma-core's headers are, TSDB_RDMA) loads libibverbs with dlopen at its first
 * use: tsdbd links no RDMA library and runs on hosts without rdma-core.
 *
 * The pool (D7): one per tsdbd and device, shared by its peerlinks and their threads: one protection domain, one
 * region of `pool_bytes` registered once at start (registration on the data path costs tens of µs and fails
 * unpredictably under a memlock limit, which the open checks first and names), cut into slots of one size. A
 * connection takes all its slots at creation and gives them back only after its queue pair was drained and destroyed
 * (below), so a connection that exists can always send and receive, and the pool's size bounds the links that upgrade.
 *
 * One slot size, per-connection receive rings (the choice §4 left to this track). A receive queue, or a shared one,
 * hands each incoming SEND the next posted buffer whatever its size: one queue pair cannot have receives of two sizes
 * that a sender chooses between (that needs XRC), so the 4 KiB / 64 KiB split of §4 is not possible with one QP per
 * connection, and every receive slot is the size of the largest message. Per-connection rings then cost what an SRQ
 * per peerlink would (16 slots of 32 KiB to receive and 16 to send: 1 MiB, 64 links in the default 64 MiB pool) and
 * make the credit rule exact: the credits a side holds are slots the peer posted for this queue pair alone.
 *
 * Shares. The pool is told how many connections are to come (plr_pool_expect: tsdbd says it from the cluster's member
 * list, two per other server and link kind), and divides its slots by them: a connection takes the window it asks for
 * while the others' shares stay free, else its share (at most the configured window), else the smallest window there is.
 * When servers join, the connections still missing may not fit beside those that took more: then every connection above
 * the new share shrinks where it is, one slot at a time as they come free, without a word to the peer (retire_rx,
 * shrink_tx in plrdma.c). Without this the first links to come up took all slots of a cluster of 7 servers and the
 * last ones, the logs', were refused for good. A connection does not grow again before its next connect.
 *
 * Messages. Every SEND carries an 8-byte header and up to slot - 8 bytes of the link's byte stream: frames are split
 * over slots and joined again in order (an RC queue pair delivers in order or fails). Header: type (DATA 1, CREDIT 2),
 * the control and data credits it returns, the payload length. The bytes of a slot are handed to the link thread as
 * it reads them; a data slot is posted again once its last byte was read, and the credit goes back to the peer in the
 * header of the next message.
 *
 * Credits (§4 "Flow control"). A SEND that finds no posted receive is an error here, never a stall: the tests run
 * with rnr_retry 0, and the fake fails the queue pair at once, as iWARP does. So a side sends only while it holds a
 * credit. Data credits: one per data slot of the peer's ring; every DATA message takes one; a reader that does not read
 * (plink_pause) posts nothing again and so returns none, which stops the sender as a closed TCP window does (held back:
 * slow, not silent). Control credits: K slots more in each ring, for CREDIT messages only, which carry no stream bytes
 * and are posted again the moment they arrive, also on a paused link: a side that owes a quarter of the peer's data
 * window sends a CREDIT (on a control credit); one that owes only control credits sends one only when it owes K/2, so
 * that an exchange of credits dies out instead of answering itself. Peerlink's PING and PONG are stream bytes like
 * any frame (the transport does not look into the stream): a paused side keeps sending its PINGs on data credits that
 * the reading side returns by CREDIT, and the reading side's PONGs wait in its write buffer as they would behind a shut
 * TCP window; the paused side never counts its peer dead (peerlink.h), and its peer hears its PINGs.
 *
 * Written (D5). Bytes that writev took were posted: WRITTEN from that moment, whatever completion comes back later. A
 * flushed completion is no statement about what the peer received and changes nothing.
 *
 * Completions in the link's poll. One completion channel and one CQ per connection; poll_fds drains the CQ, and only
 * when the connection is not already ready for `want` does it arm the CQ and drain it again (an entry that came between
 * the two raises no event), returning the channel's descriptor and the anchor's, the TCP connection of the handshake,
 * kept in the poll set so that its end is the end of the connection (design-rdma.md §5.1 step 8). The anchor carries
 * nothing once the link is on the queue pair: a byte on it is an error.
 *
 * Signalled sends. Every n-th send is signalled (and always the one that takes the last free send slot, so that a
 * completion always comes back to free them): a send slot goes back to the connection's free ring only at the next
 * signalled completion after it, never at its own post.
 *
 * Fencing and the drain (§4 "Fencing"). close moves the queue pair to the error state, posts a signalled marker on
 * each queue and waits until both markers' completions came back (every work request posted before them then has
 * completed, flushed or not: the ib_drain_qp pattern), destroys the queue pair and its CQ, and only then returns the
 * slots to the pool: nothing an old connection posted can land in memory a newer one uses. A drain that does not
 * finish within PLR_DRAIN_MS keeps the slots out of the pool for the life of the process (one line), never reused.
 *
 * Threads. A connection belongs to one link thread (pltransport.h); the pool's free list has its own mutex (a leaf).
 */
#ifndef TSDB_PLRDMA_H
#define TSDB_PLRDMA_H

#include <stddef.h>
#include <stdint.h>

#include "pltransport.h"

#define PLR_HDR 8          /* bytes of the header of every message */
#define PLR_EP_LEN 40      /* an encoded endpoint (plr_ep_encode) */
#define PLR_CM_ADDR_LEN 20 /* an encoded rdma_cm address (af, pad, port, ip[16]) */
#define PLR_CM_PD_LEN 44   /* rdma_cm private_data: magic(4) + nonce(8) + HMAC-SHA256 tag(32) */
#define PLR_CM_PD_MAX 56   /* IB CM REQ MAD private_data maximum (trailing zero padding allowed up to 56 B) */
#define PLR_CM_PD_MAGIC 0x314d4354u /* "TCM1" */
#define PLR_EP_F_CM 0x01u  /* plr_ep.flags: connect via rdma_cm (Option C) instead of direct verbs */
#define PLR_DRAIN_MS 5000  /* the most close waits for the drain's markers */
/* Control slots of a connection (K) and of a peer: at least 4, so that a CREDIT is sent for K/2 >= 2 owed control
 * credits. With a threshold of 1 every CREDIT sent only to return control credits makes the peer owe one, which it
 * returns at once, and so on: an idle link exchanges thousands of CREDITs a second. At most 255 (one header byte). */
#define PLR_CTL_MIN 4
#define PLR_CTL_MAX 255
#define PLR_WC_BATCH 64 /* max CQ completions polled in one call (plrdma.c and plrdma_dl.c) */
#define PLR_INLINE_CAPS_INIT {256u, 128u, 0u}

static inline int plr_should_inline(uint32_t n, uint32_t max_inline_data)
{
    return n > 0 && n <= max_inline_data;
}

struct plr_dev; /* an open device and port with its protection domain (the ops' own) */
struct plr_qp;  /* one RC queue pair with its CQ and completion channel (the ops' own) */
struct plr_mr;  /* a registered region (the ops' own) */

enum { PLR_LL_IB = 1, PLR_LL_ETH = 2 }; /* a port's link layer */

/* what a device's port says of itself */
struct plr_port {
    uint16_t lid;
    uint8_t gid[16];
    uint8_t mtu; /* the active MTU as verbs number it: 1 = 256 ... 5 = 4096 */
    uint8_t link_layer;
    uint8_t port;
    uint8_t cm_af;     /* 4 = IPv4, 6 = IPv6, 0 = none (netdev IP for rdma_cm Option C) */
    uint8_t cm_ip[16]; /* IPv4 in [0..3], or IPv6 in [0..15] */
};

/* the peer's numbers for a queue pair's move to RTR and RTS */
struct plr_qp_attr {
    uint16_t lid;
    uint8_t gid[16];
    int use_gid; /* a global route (RoCE, another subnet); InfiniBand within one subnet addresses by LID */
    uint32_t qpn, rq_psn, sq_psn; /* the peer's queue pair; the first PSN of each direction */
    uint8_t mtu, sl, rnr_retry, retry_cnt, timeout;
};

enum { PLR_WC_SEND = 1, PLR_WC_RECV = 2 };
enum { PLR_WC_OK = 0, PLR_WC_FLUSH = 1, PLR_WC_ERR = 2 };
struct plr_wc {
    uint64_t wr_id;
    int op;     /* PLR_WC_SEND, PLR_WC_RECV */
    int status; /* PLR_WC_* */
    uint32_t byte_len;
    int vendor; /* the provider's status, for the log */
    uint8_t rnr; /* 1 when RNR retry limit was exceeded */
};

struct plr_send_wr {
    uint64_t id;
    const void *p;
    uint32_t n;
    uint32_t lkey;
    int signaled;
};

struct plr_recv_wr {
    uint64_t id;
    void *p;
    uint32_t n;
    uint32_t lkey;
};

/* The verbs, as the transport uses them. Every call is made by one thread at a time per queue pair (the link
 * thread's), dev_open, reg and dereg by the pool's opener. -1 with errno, or NULL with errno, on failure. */
struct plr_ops {
    const char *name;
    /* dev NULL: the first active port whose link layer is InfiniBand (D10: RoCE and iWARP only when named) */
    int (*dev_open)(const char *dev, int port, struct plr_dev **d, struct plr_port *pi, char *err, size_t errlen);
    void (*dev_close)(struct plr_dev *d);
    struct plr_mr *(*reg)(struct plr_dev *d, void *p, size_t n, uint32_t *lkey);
    void (*dereg)(struct plr_mr *mr);
    /* a completion channel, a CQ of sq + rq + 2 entries, an RC queue pair in INIT with room for sq sends and rq
     * receives of one scatter entry each */
    struct plr_qp *(*qp_new)(struct plr_dev *d, int sq, int rq, uint32_t *qpn);
    int (*qp_rts)(struct plr_qp *q, const struct plr_qp_attr *a); /* INIT -> RTR -> RTS */
    int (*qp_err)(struct plr_qp *q);                               /* -> ERR: everything posted is flushed */
    void (*qp_free)(struct plr_qp *q);                             /* the queue pair, its CQ and channel */
    int (*fd)(struct plr_qp *q);                                   /* the completion channel's, non-blocking */
    int (*arm)(struct plr_qp *q);                                  /* an event for the next completion */
    int (*take_events)(struct plr_qp *q);                          /* events taken and acknowledged (0: none) */
    int (*poll)(struct plr_qp *q, struct plr_wc *wc, int n);       /* completions taken, 0 none */
    /* n 0 and p NULL: a marker with no scatter entry */
    int (*post_send)(struct plr_qp *q, uint64_t id, const void *p, uint32_t n, uint32_t lkey, int signaled);
    int (*post_recv)(struct plr_qp *q, uint64_t id, void *p, uint32_t n, uint32_t lkey);
    /* Optional batched posting (NULL falls back to post_send/post_recv): chains WRs into one doorbell.
     * Returns the count of WRs successfully posted (0..count); if < count, errno holds the failure cause. */
    int (*post_send_batch)(struct plr_qp *q, const struct plr_send_wr *wrs, int count);
    int (*post_recv_batch)(struct plr_qp *q, const struct plr_recv_wr *wrs, int count);
};

struct plr_pool_cfg {
    const char *dev; /* "mlx4_0" or NULL (see dev_open) */
    int port;        /* 0: the device's first active port */
    size_t pool_bytes;
    uint32_t slot;        /* bytes of every slot (a multiple of 64, at least 1 KiB) */
    uint16_t data_slots;  /* receive slots of a connection for DATA: the peer's data credits */
    uint16_t ctl_slots;   /* receive slots of a connection for CREDIT: the peer's control credits (K) */
    uint16_t send_slots;  /* send slots of a connection */
    uint8_t sl, rnr_retry, retry_cnt, timeout; /* the queue pairs' (rnr_retry 0 in tests: no receive is an error) */
    uint16_t min_conns;   /* connections of the configured window that larger per-kind windows leave room for, until
                           * plr_pool_expect says how many come (0: a larger window is granted when it fits) */
};
#define PLR_POOL_CFG_DEFAULT                                                                                   \
    {.dev = NULL, .port = 0, .pool_bytes = (size_t)64 << 20, .slot = 32768u, .data_slots = 12u,                \
     .ctl_slots = 4u, .send_slots = 16u, .sl = 0, .rnr_retry = 3, .retry_cnt = 7, .timeout = 14,               \
     .min_conns = 0}

struct plr_pool;
/* pc's slot size, slots per connection and min_conns for a pool of `mb` MiB (cluster.peer.rdma.pool_mb): larger pools
 * have larger slots, not more connections. The other fields stay. */
void plr_pool_shape(uint32_t mb, struct plr_pool_cfg *pc);
/* the smallest pool in MiB, 64 or more, whose shape holds `conns` connections at their smallest window */
uint32_t plr_pool_mb_for(uint32_t conns);
/* Opens the device, checks RLIMIT_MEMLOCK against pool_bytes (a line naming both, ENOMEM), maps and registers the
 * region. NULL with a line in err on failure. */
struct plr_pool *plr_pool_open(const struct plr_ops *ops, const struct plr_pool_cfg *cfg, char *err, size_t errlen);
/* With a connection of the pool still open it does nothing but say so: the connection's thread goes on using the region
 * and the slots. The call can be made again once it is closed. */
void plr_pool_close(struct plr_pool *p);
struct plr_pool_stats {
    uint32_t slots, free, lost; /* lost: kept out for good after a drain that did not finish */
    uint32_t conns;
};
void plr_pool_stats(struct plr_pool *p, struct plr_pool_stats *st);
/* How many connections the pool is to hold in all ("Shares" above); spare: room kept on top of them for connections
 * that overlap (a link redialed while its old queue pair drains) and for one more server. Can change at any time:
 * connections that are open keep what they have unless the ones still missing would not fit, and then shrink where they
 * are. 0: unknown again. Returns `conns`, or fewer: how many fit at the smallest window. */
struct plr_pool_plan {
    uint32_t slots;           /* of the pool */
    uint16_t data, ctl, send; /* what every connection can count on */
};
uint32_t plr_pool_expect(struct plr_pool *p, uint32_t conns, uint32_t spare, struct plr_pool_plan *plan);
const struct plr_port *plr_pool_port(const struct plr_pool *p);
/* tests: called with each slot the pool takes back, before it is free again */
void plr_pool_test_on_free(struct plr_pool *p, void (*fn)(void *arg, const void *slot, size_t n), void *arg);

/* What one side tells the other to connect a queue pair (the payload of rd-upgrade's OFFER and ACCEPT). */
struct plr_ep {
    uint16_t lid;
    uint8_t gid[16];
    uint32_t qpn, psn;
    uint8_t mtu, link_layer, port;
    uint32_t slot;       /* its receive slots' size: the most one of my messages may carry */
    uint16_t data, ctl;  /* its receive slots: my credits */
    uint8_t flags;       /* 0: direct verbs (Option D); PLR_EP_F_CM: rdma_cm (Option C) */
};
void plr_ep_encode(const struct plr_ep *e, uint8_t out[PLR_EP_LEN]);
/* -1 (EPROTO) for numbers no peer of this code sends (a slot below 1 KiB, no credits, a QPN above 2^24) */
int plr_ep_decode(struct plr_ep *e, const uint8_t *in, size_t n);
/* Fills `out` with pool's port, slot, credit parameters and `flags` (qpn=0, psn=0; used by rdma_cm OFFER/ACCEPT). */
void plr_pool_ep(const struct plr_pool *p, uint8_t flags, struct plr_ep *out);
/* Same, with optional per-connection data/ctl/send slot overrides (0 uses the pool's default). */
void plr_pool_ep_sized(const struct plr_pool *p, uint8_t flags, uint16_t data_slots, uint16_t ctl_slots,
                       uint16_t send_slots, struct plr_ep *out);
/* Atomically resolves and reserves slots for an in-flight CM upgrade before OFFER/ACCEPT is sent, enforcing
 * the other connections' shares ("Shares" above) across concurrent upgrades. Returns the reserved slot count (> 0), or 0
 * if the pool cannot hold even the smallest window. Caller must pass &reserved to plr_conn_new_cm_sized or call
 * plr_pool_unreserve_slots on abort/cleanup. */
uint32_t plr_pool_reserve_slots(struct plr_pool *p, uint16_t req_data, uint16_t req_ctl, uint16_t req_send,
                                uint16_t *out_data, uint16_t *out_ctl, uint16_t *out_send);
void plr_pool_unreserve_slots(struct plr_pool *p, uint32_t reserved);

/* 1 if peer's link layer and (for InfiniBand) 8-byte GID subnet prefix match local port, else 0. */
int plr_port_subnet_match(const struct plr_port *local, const struct plr_ep *peer);

/* ---- Option C: rdma_cm connection setup (docs/design-rdma.md §5.1, §5.2, §5.5; track rd-cm) */

struct plr_cm_addr {
    uint8_t af;     /* 4 = IPv4, 6 = IPv6, 0 = unset */
    uint16_t port;  /* host byte order */
    uint8_t ip[16]; /* IPv4 in [0..3] (rest 0), or IPv6 in [0..15]; all-zero = wildcard */
};
void plr_cm_addr_encode(const struct plr_cm_addr *a, uint8_t out[PLR_CM_ADDR_LEN]);
int plr_cm_addr_decode(struct plr_cm_addr *a, const uint8_t *in, size_t n);

enum {
    PLR_CM_EV_NONE = 0,
    PLR_CM_EV_ADDR_RESOLVED = 1,
    PLR_CM_EV_ROUTE_RESOLVED = 2,
    PLR_CM_EV_CONNECT_REQUEST = 3,
    PLR_CM_EV_ESTABLISHED = 4,
    PLR_CM_EV_DISCONNECTED = 5,
    PLR_CM_EV_REJECTED = 6,
    PLR_CM_EV_ERR = 7,
};

struct plr_cm_id; /* one rdma_cm_id and its own non-blocking event channel (the ops' own) */

struct plr_cm_ev {
    int type; /* PLR_CM_EV_* */
    int status;
    struct plr_cm_id *req_id; /* PLR_CM_EV_CONNECT_REQUEST only: child id migrated to its own channel */
    uint8_t pd[64];           /* private_data copied out before ack_cm_event */
    uint16_t pd_len;          /* untruncated private_data_len from the CM event */
};

/* The rdma_cm operations behind a table, so server/plrdma.c and server/peerlink.c compile without rdma_cma.h and
 * tests run over the fake fabric (tests/plr_fake.h). Real implementation in server/plrdma_dl.c via dlopen. */
struct plr_cm_ops {
    const char *name;
    /* Verbs ops whose dev_open uses librdmacm's shared device contexts (rdma_get_devices), so pool PDs match
     * rdma_cm_id->verbs when rdma_create_qp runs. */
    const struct plr_ops *verbs;
    struct plr_cm_id *(*listen)(const struct plr_cm_addr *bind, struct plr_cm_addr *bound, char *err, size_t errlen);
    struct plr_cm_id *(*dial)(const struct plr_cm_addr *dst, int timeout_ms, char *err, size_t errlen);
    int (*resolve_route)(struct plr_cm_id *id, int timeout_ms);
    struct plr_qp *(*qp_create)(struct plr_cm_id *id, struct plr_dev *d, int sq, int rq, uint32_t *qpn);
    int (*connect)(struct plr_cm_id *id, const void *pd, uint8_t pd_len, uint8_t rnr_retry, uint8_t retry_cnt);
    int (*accept)(struct plr_cm_id *id, uint8_t rnr_retry);
    void (*reject)(struct plr_cm_id *id);
    int (*fd)(struct plr_cm_id *id);
    int (*next_event)(struct plr_cm_id *id, struct plr_cm_ev *ev);
    int (*disconnect)(struct plr_cm_id *id);
    void (*destroy)(struct plr_cm_id *id);
    int (*set_sl)(struct plr_cm_id *id, uint8_t sl);
};

struct plr_cm_listener;
struct plr_cm_token;
/* Binds and listens with rdma_cm on `bind` (NULL or zero ip/port: 0.0.0.0:0) and starts the CM listener thread. */
struct plr_cm_listener *plr_cm_listen(const struct plr_cm_ops *ops, const struct plr_cm_addr *bind, char *err,
                                      size_t errlen);
void plr_cm_listener_close(struct plr_cm_listener *lis);
void plr_cm_listener_addr(const struct plr_cm_listener *lis, struct plr_cm_addr *out);
uint64_t plr_cm_listener_rejected(const struct plr_cm_listener *lis);
/* Registers a single-use authentication token (nonce + 32-byte HMAC tag) verified constant-time before accept. */
struct plr_cm_token *plr_cm_expect(struct plr_cm_listener *lis, uint64_t nonce, const uint8_t tag[32],
                                   void (*wake_fn)(void *), void *wake_arg);
/* Non-blocking: returns the authenticated cm_id if arrived (freeing tok), else NULL. */
struct plr_cm_id *plr_cm_take(struct plr_cm_listener *lis, struct plr_cm_token *tok);
/* Cancels a pending token (rejecting and destroying any already-arrived cm_id cleanly). */
void plr_cm_cancel(struct plr_cm_listener *lis, struct plr_cm_token *tok);

struct plr_conn;
/* A queue pair in INIT with every receive posted, its slots taken from the pool. NULL with a line in err. */
struct plr_conn *plr_conn_new(struct plr_pool *p, char *err, size_t errlen);
/* Same, with optional per-connection (data, ctl, send) slot overrides (0 uses pool default); if a larger window does
 * not fit in the pool's free slots, falls back gracefully to the pool's default slot counts before returning ENOBUFS. */
struct plr_conn *plr_conn_new_sized(struct plr_pool *p, uint16_t data_slots, uint16_t ctl_slots, uint16_t send_slots,
                                    char *err, size_t errlen);
void plr_conn_ep(const struct plr_conn *c, struct plr_ep *out);
/* RTR and RTS with the peer's numbers. -1 with a line. */
int plr_conn_start(struct plr_conn *c, const struct plr_ep *peer, char *err, size_t errlen);
/* RTR and RTS with per-connection service level (0..15) and busy-poll duration before sleeping (us). */
int plr_conn_start_opt(struct plr_conn *c, const struct plr_ep *peer, uint8_t sl, uint32_t poll_us, char *err,
                       size_t errlen);
/* The transport of a started connection; it takes over `anchor` (if non-NULL: polled for its end, closed with it)
 * and the connection (closed by the transport's close). */
struct pl_transport *plr_conn_transport(struct plr_conn *c, struct pl_transport *anchor);
/* Attaches the TCP anchor to a transport created with anchor == NULL (used when an upgrade settles on RDMA). */
void plr_conn_set_anchor(struct plr_conn *c, struct pl_transport *anchor);
/* A connection that never became a transport: drained and freed (its slots back to the pool). */
void plr_conn_free(struct plr_conn *c);
/* Option C (rdma_cm): creates a connection on `cm_id` (taking slots, creating QP via cm_ops->qp_create, posting all
 * receives BEFORE connect/accept). Takes ownership of `cm_id` on success; on failure caller destroys/rejects `cm_id`. */
struct plr_conn *plr_conn_new_cm(struct plr_pool *p, const struct plr_cm_ops *cm_ops, struct plr_cm_id *cm_id,
                                 const struct plr_ep *peer, uint32_t poll_us, char *err, size_t errlen);
/* Same, with optional per-connection (data, ctl, send) slot overrides (0 uses pool default; exact match with OFFER/ACCEPT)
 * and optional pointer to slots reserved via plr_pool_reserve_slots (consumed and zeroed atomically on slot take). */
struct plr_conn *plr_conn_new_cm_sized(struct plr_pool *p, const struct plr_cm_ops *cm_ops, struct plr_cm_id *cm_id,
                                       const struct plr_ep *peer, uint32_t poll_us, uint16_t data_slots,
                                       uint16_t ctl_slots, uint16_t send_slots, uint32_t *res_slots, char *err,
                                       size_t errlen);
int plr_conn_cm_connect(struct plr_conn *c, const void *pd, uint8_t pd_len, char *err, size_t errlen);
int plr_conn_cm_accept(struct plr_conn *c, char *err, size_t errlen);
void plr_conn_cm_established(struct plr_conn *c);
int plr_conn_cm_fd(const struct plr_conn *c);
int plr_conn_cm_poll(struct plr_conn *c);
/* tests and stats: what the connection did */
struct plr_conn_stats {
    uint64_t msgs_out, msgs_in, credit_out, credit_in, bytes_out, bytes_in;
    uint64_t stalls; /* writev found no data credit */
    uint64_t credits; /* the data credits it holds now (the peer's free data slots as last heard) */
};
void plr_conn_stats(const struct pl_transport *t, struct plr_conn_stats *st);
/* Nonzero if this RDMA transport ended because the peer closed/reset its TCP anchor (process exit/crash)
 * rather than a fabric/QP or protocol error. When a completion failed and the anchor has said nothing yet, it reads the
 * anchor once more without waiting (one byte at most): call it only once the link is done with the transport. */
int plr_conn_peer_closed(struct pl_transport *t);
/* Direct event-loop helpers for non-peerlink callers (e.g. tsdbd client RDMA connections):
 * - plr_conn_enable_mt: enables per-connection mutex serialization so a worker thread may call writev concurrently
 *   with the event-loop thread calling read / take_events / poll_try / arm. Must be called before concurrent access.
 * - plr_conn_fd: returns the non-blocking CQ completion-channel descriptor.
 * - plr_conn_take_events: drains and acknowledges CQ events and pumps completions.
 * - plr_conn_poll_try: non-blocking CQ pump + credit flush returning ready_mask(want) without arming CQ notifications
 *   (in mt mode uses trylock and returns 0 if a worker currently holds the connection lock).
 * - plr_conn_arm: pumps completions, sends owed credits, and arms CQ notification only if ready_mask(want) == 0
 *   (then re-pumps once so no completion between drain and arm is lost; blocking in mt mode, used by tests).
 * - plr_conn_arm_try: event-loop entry point; same as plr_conn_arm, but in mt mode uses trylock and returns -2
 *   (without blocking) if a worker currently holds the connection lock so the event loop can defer arming. */
void plr_conn_enable_mt(struct plr_conn *c);
int plr_conn_fd(const struct plr_conn *c);
int plr_conn_take_events(struct plr_conn *c);
int plr_conn_poll_try(struct plr_conn *c, int want);
int plr_conn_arm(struct plr_conn *c, int want);
int plr_conn_arm_try(struct plr_conn *c, int want);
/* process-wide cumulative counters across all RDMA connections (for Prometheus metrics) */
struct plr_global_stats {
    uint64_t credit_stalls;
    uint64_t rnr_retries;
    uint64_t qp_errors;
};
void plr_global_stats(struct plr_global_stats *st);

/* tests/test_plrdma.c: planted bugs (docs/design-rdma.md §8) */
enum {
    PLR_MUT_NONE,
    PLR_MUT_WRITTENCQE, /* bytes reported taken only once their send completed (WRITTEN on completion) */
    PLR_MUT_NOCTL,      /* a CREDIT takes a data credit: no credits reserved for control */
    PLR_MUT_CTLSTORM,   /* a CREDIT sent for a single owed control credit: credits answer themselves */
    PLR_MUT_PAUSECTL,   /* a CREDIT's slot posted again only when the link reads: a pause withholds control credits */
    PLR_MUT_NODRAIN,    /* slots back to the pool before the drain's completions (and the queue pair destroyed) */
    PLR_MUT_UNSIGEARLY, /* an unsignalled send's slot reused at once */
    PLR_MUT_NOCREDIT,   /* DATA sent without a data credit */
    PLR_MUT_SPLITOFF,   /* a frame split over slots loses a byte at the slot's end */
    PLR_MUT_ROOM,       /* a message as long as this side's slot, the peer's ignored */
    PLR_MUT_CROWN,      /* data credits counted from this side's data slots, the peer's ignored */
    PLR_MUT_NORECVMARK, /* the drain waits for the send marker only (the receive queue may still be flushing) */
    PLR_MUT_NOREARM,    /* poll_fds does not look again after arming: a completion in between is a lost wakeup */
    PLR_MUT_ANCHORBYTE, /* a byte on the anchor is ignored */
    PLR_MUT_CM_NOAUTH,  /* rdma_cm listener skips private_data nonce/HMAC verification before rdma_accept */
    PLR_MUT_NOFAILBYTE, /* a failed queue pair closes its anchor without the byte that reports the failure */
    PLR_MUT_FAILBYTEALWAYS, /* every close writes that byte: a clean restart of the peer counts as a failure */
    PLR_MUT_CLOSENOEOF, /* a clean close drains its queue pair before its anchor's EOF: a peer's send that fails on it
                         * meanwhile takes the restart for a queue pair failure */
    PLR_MUT_NOLOOK,     /* plr_conn_peer_closed decides on what the link thread last read of the anchor, no last look */
    PLR_MUT_ERRASEXIT,  /* a completion in error counts as the peer's exit, its anchor neither ended nor spoke */
    PLR_MUT_NOHEADROOM, /* ignore the others' claims when granting oversize per-kind windows */
    PLR_MUT_NOSHARE,    /* plr_pool_expect is not heard: every connection takes the configured window while it can */
    PLR_MUT_NOSHRINK,   /* open connections keep their slots when more connections are to come than fit beside them */
    PLR_MUT_SHRINKCREDIT, /* a data slot given back still returns its credit: the peer sends into nothing */
    PLR_MUT_SHRINKLIVE, /* the send ring loses its tail while sends there are in flight */
    PLR_MUT_OLDQUARTER, /* a shrunk connection returns credits at a quarter of its first ring: maybe never */
};
extern int plrdma_mutant;
extern int plrdma_drain_ms; /* tests: PLR_DRAIN_MS */

/* server/plrdma_dl.c: libibverbs through dlopen (NULL with a line where it is not built or not installed) */
const struct plr_ops *plrdma_verbs(char *err, size_t errlen);
/* server/plrdma_dl.c: librdmacm + libibverbs through dlopen (NULL with a line where not built or not installed;
 * absence of librdmacm does not affect plrdma_verbs) */
const struct plr_cm_ops *plrdma_cm(char *err, size_t errlen);

#endif

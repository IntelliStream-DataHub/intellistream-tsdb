/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Data links between servers (docs/design-cluster.md C25, section 5.1): per pair of servers a **log link** (small
 * frames, latency first, zstd-1) and a **bulk link** (part files in throttled chunks) of their own, each its own TCP
 * connection to the peer port, so a 100 MB part never delays a small insert. Transport only: the frames are typed
 * opaque payloads of the driver (r3d-stream); nothing here knows a replication message.
 *
 * Wire (server/cluster.c's header has the metadata side): the dialer sends the cluster HELLO with its link kind
 * (PL_KIND_LOG or PL_KIND_BULK; the metadata kind is 0) after the peer address and then the frame check types it
 * offers (u8 bit set: those at or above its level, plcheck.h), the acceptor answers HELLO_ACK with the type it chose
 * (the stronger of the two levels), the dialer AUTH, the MACs exactly as there but under their own labels
 * ("tsdb-link-..."), so a metadata link's MAC is never a data link's: the cluster secret is proven both ways once per
 * connection. From AUTH on every frame is [u32 len][u8 type][payload][check], len counting all after itself, the check
 * as long as its type says: none (the default) 0 bytes, header 8 (XXH3-64 of the length, the type and the payload's
 * first PL_CHECK_SPAN bytes), full 16 (XXH3-128 of type | payload), both seeded with the direction's salt (from the
 * handshake) ^ seq, seq counting from 0 per direction: under them a frame that was changed (in what they cover),
 * dropped, repeated or reordered, or comes from another connection, ends the link. Without a check the wire is trusted
 * to Ethernet's and TCP's checksums, the payloads carry their own (verified by the drivers), and every receive path
 * bounds and cross-checks the fields it acts on (docs/design-rdma.md §6, D1). Integrity only, never a MAC.
 *
 * Frame types: 1..0x6f the driver's (opaque, at most PL_FRAME_MAX); 0x70.. are the link's own (BEGIN, RESUME, CHUNK,
 * END, DONE, PING, PONG; peerlink.c lists them). Bit 0x80 on a frame of any kind but BULK says its payload is [u32 raw
 * length][zstd frame] (raw length at most PL_FRAME_MAX, and the decoded size must equal it).
 *
 * Threads. One I/O thread per link connection (never the cluster thread): the cluster thread's acceptor reads the
 * HELLO, checks the claims it can (uuid, member, identity), and hands the socket over (peerlink_adopt); the thread
 * answers the handshake. Callbacks run on that thread: a slow one stops the reads, TCP stops the peer, and the peer's
 * bounded queue answers PL_E_FULL: a slow peer never grows memory without bound. A peer that is being held back that
 * way (its bytes wait in our socket, the window shut) is not counted silent, so a callback of any length is fine while
 * the peer has more to send. When it has nothing queued it hears nothing back (a callback sends no PONG), and a
 * callback that blocks longer than dead_ms ends the link: the driver's callbacks must not block that long (a slow
 * disk gets a queue and a thread of the driver's own). The receiver never counts its own callbacks' time against
 * the peer. A host that vanishes while the sender is held back by its shut window is found only by the kernel's own
 * retransmission limit (minutes), since from outside that looks the same as a slow reader.
 *
 * Accepting. The handshake is answered first, before the connection touches anything (a peer that fails AUTH changes
 * nothing, whatever id it claims). Then it takes the (peer, kind) link over from the connection that runs it, which
 * leaves; a connection of the same peer that is still waiting for the link is closed by the newer one, so a stuck
 * callback costs one thread and one descriptor, never one per redial. No thread joins another.
 *
 * Shutdown order: stop what hands sockets over (cluster_set_peerlink(NULL) and the cluster thread stopped, or
 * cluster_stop) before peerlink_free; peerlink_free waits for the adopt threads it knows of and refuses new ones, but
 * a peerlink_adopt that starts after it returned would use freed memory. A callback must return for peerlink_free
 * to return.
 *
 * A dialed link (peerlink_dial) is persistent: it connects, and after any failure or a silent peer (PING, dead_ms)
 * reconnects with backoff, until peerlink_free. An accepted link is one connection; a new connection of the same
 * (peer, kind) replaces it. The queue of a link that went down is dropped (the driver's protocol resumes from its own
 * state, on_link tells it); bulk jobs stay and are retried from the receiver's offset.
 */
#ifndef TSDB_PEERLINK_H
#define TSDB_PEERLINK_H

#include <stddef.h>
#include <stdint.h>

#define PL_CL_MAGIC 0x43445354u /* "TSDC": the cluster HELLO's magic (cluster.c) */
#define PL_CL_VERSION 16        /* the cluster protocol version; 4 adds the link kind to HELLO, 5 the lease in
                                 * HB and HB_ACK (r3e-leases), 6 the replication messages' set version and replay
                                 * start (replwire RW_VERSION 2, r4-core): a peer of 5 would drop every frame unheard;
                                 * 7 R4's F_VOLCMD and VOLMSG READY (r4-iface): a peer of 6 drops the connection that
                                 * carries Raft at the first VOLCMD; 8 the data links' frame check (XXH3-128 in place
                                 * of HMAC-SHA256, its type negotiated in HELLO and HELLO_ACK; rd-mac), and the
                                 * capability byte after it in both (rd-seam); 9 the check an option of three levels
                                 * (none by default: no check bytes; rd-nocheck): an 8 peer is refused naming both;
                                 * 10 the replication driver's own check on every driver message, whatever the level
                                 * (replwire RW_VERSION 3, rd-drvcheck): a 9 peer is refused naming both; 11 columnar WAL
                                 * records (WAL_KIND_COL, disk format 10) in APPEND: a 10 peer would pass HELLO and
                                 * then refuse every such record as unlike its descriptor, stalling the volume;
                                 * 12 compat triple (disk, meta, peer) + build string in HELLO and F_HELLO_REJECT on
                                 * mismatch (E37, E41, P1); 13 v0.12.0 protocol 16 client ops (TSDB_IDEMP, SERIES_FLAGS,
                                 * SERIES_LIST, TSDB_COUNTER); 14 protocol 17 lossy ops (55-60, TSDB_EXACT) and 120-byte
                                 * FWDR_TAIL with lossy error bounds; 15 protocol 18 client ops (QUERY_RESAMPLE, the value
                                 * filter, first and last), which a 14 owner would refuse when they are forwarded to it;
                                 * 16 protocol 19 durable feed slots (ops 42-45, FEED_SUBSCRIBE slot_len) and TOPOLOGY
                                 * per-volume redundancy margin trailer */
#if (defined(TSDB_TEST_PEER_BUMP) || defined(TSDB_TEST_BUMP_FORMAT_PEER)) && \
    (!defined(TSDB_TEST_HOOKS) || defined(RELEASE) || defined(TSDB_RELEASE))
#error "TSDB_TEST_PEER_BUMP / TSDB_TEST_BUMP_FORMAT_PEER must not be enabled in release builds (requires TSDB_TEST_HOOKS)"
#endif
#if defined(TSDB_TEST_PEER_BUMP) || defined(TSDB_TEST_BUMP_FORMAT_PEER)
enum { PL_CL_VERSION_BUMPED = PL_CL_VERSION + 1 };
#undef PL_CL_VERSION
# define PL_CL_VERSION PL_CL_VERSION_BUMPED
#endif
#define PL_F_HELLO_REJECT 19 /* pre-AUTH rejection frame on version/triple mismatch (peer ver >= 12) */
/* The capability bits of a data link's HELLO and HELLO_ACK (one byte after the check types; bits a build does not know
 * are ignored, so a later build of the same cluster version adds one without a version bump). PL_CAP_RDMA: this build
 * decodes RDMA_OFFER (docs/design-rdma.md §5.1 step 1); rd-upgrade sets it, a build before it sends 0 and is never
 * offered an upgrade. */
#define PL_CAP_RDMA 0x01u
#define PL_CAP_RDMA_TRY 0x02u  /* dialer HELLO: intends to send an initial RDMA_OFFER right after AUTH */
#define PL_CAP_BULK_PIPE 0x04u /* supports pipelined PLT_BEGIN+CHUNK+END for PL_JOB_NO_RESUME bulk jobs */
#define PL_CAPS (PL_CAP_RDMA | PL_CAP_BULK_PIPE) /* bits this build always sets */

/* LOG and BULK are the replication driver's (server/repld.c); FWD (forwarded requests and their replies) and FWDQ
 * (forwarded queries and their streamed replies under CREDIT) are server/fwd.c's, on a peerlink of its own, so a
 * forwarded insert never waits behind replication traffic (ha.md 9.1). The kinds need no new cluster version: a
 * server of this version that does not know a kind refuses its HELLO with a line (cluster.c's acceptor table,
 * peerlink_adopt), and the dialer redials with backoff. */
/* CHUNK (requests to a member's chunk stores and their answers) and CHUNKB (chunk puts as bulk files, under a rate cap
 * of their own) are server/chunksrv.c's, on a peerlink of its own as well (design-cluster-data.md §5.7, R8 D10); 5 is
 * R4's snapshot transfer; 8 (CHUNKR) is R9's rebuild reads (D11, D18, D20), isolated from foreground CHUNK traffic. */
/* SNAP carries snapshots only (R4 plan D7: a COMMIT's file never waits behind a snapshot's), on the replication
 * driver's peerlink (repld.c hands its frames and files to server/rsnap.c). */
enum { PL_KIND_META = 0, PL_KIND_LOG = 1, PL_KIND_BULK = 2, PL_KIND_FWD = 3, PL_KIND_FWDQ = 4, PL_KIND_SNAP = 5,
       PL_KIND_CHUNK = 6, PL_KIND_CHUNKB = 7, PL_KIND_CHUNKR = 8 };
#define PL_KIND_DATA_MAX PL_KIND_CHUNKR /* data kinds are 1 .. this */

enum {
    PL_OK = 0,
    PL_E_FULL = -1,    /* the queue is full (nothing was queued) */
    PL_E_DOWN = -2,    /* no connection now */
    PL_E_TOOBIG = -3,  /* payload above PL_FRAME_MAX */
    PL_E_INVALID = -4, /* a bad argument, or a type the driver may not use */
    PL_E_HASH = -5,    /* the file's xxh64 did not match at the receiver */
    PL_E_REFUSED = -6, /* the receiver refused the file */
    PL_E_IO = -7,      /* reading or writing the file failed */
    PL_E_CLOSED = -8,  /* the link or the peerlink is being closed */
    PL_E_GIVEUP = -9,  /* the job failed in max_attempts connections */
};

#define PL_USER_TYPE_MAX 0x6f
#define PL_FRAME_MAX (8u << 20)       /* a payload, raw */
#define PL_BULK_CHUNK (512u << 10)    /* default chunk of a resumable file (1 MiB for PL_JOB_NO_RESUME) */
#define PL_META_MAX 4096              /* the opaque meta of a bulk file */
#define PL_QUEUE_BYTES (8u << 20)     /* default queue bound per link */
/* The bulk rate is a node-wide cap per kind: every bulk link of one kind shares a token bucket, and each kind has its
 * own (R4 D7: kind 5's snapshots never hold kind 2's COMMIT files). peerlink_set_bulk_rate sets the rate of every kind
 * without one of its own (peerlink_set_kind_rate). */
#define PL_BULK_RATE_DEFAULT (256ull << 20)
#define PL_RATE_UNLIMITED (~0ull)

struct peerlink;
struct plink;
struct tsdb_tls_ctx;
struct tsdb_tls_conn;

struct pl_self {
    uint32_t id;
    uint8_t uuid[16];
    uint8_t ident[16];
};

/* The receiving side of bulk files, called on the link's thread. */
struct pl_bulk_in {
    /* A file begins (or begins again after a reconnect). Set *resume to the bytes the receiver already holds of it
     * from offset 0 (they are hashed by reading `*prefix_fd`, which must stay valid until end; -1 with *resume > 0
     * starts over), return 0, or a negative value to refuse it. */
    int (*open)(void *arg, struct plink *l, uint64_t file, const void *meta, size_t meta_len, uint64_t total,
                uint64_t *resume, int *prefix_fd);
    /* The bytes [off, off + n) of the file, in order. A negative return aborts the transfer (PL_E_IO to the sender, which stops;
     * bytes still in flight for the file are ignored). */
    int (*data)(void *arg, struct plink *l, uint64_t file, uint64_t off, const void *p, size_t n);
    /* The file ended: status PL_OK (every byte and its xxh64 arrived) or why not (PL_E_HASH, a lost link: PL_E_DOWN). */
    void (*end)(void *arg, struct plink *l, uint64_t file, int status);
};

/* RDMA upgrade modes (docs/design-rdma.md §5.2, cluster.peer.rdma) */
enum {
    PL_RDMA_AUTO = 0, /* upgrade where both ends can, else TCP */
    PL_RDMA_OFF = 1,  /* never offer; decline incoming offers with 'off' */
    PL_RDMA_ON = 2,   /* require RDMA on enabled kinds: end connection instead of falling back to TCP */
};

#define PL_NKINDS 9
#define PL_RDMA_POOLS_MAX 8

struct plr_pool;
struct plr_cm_ops;
struct plr_cm_listener;
struct sockaddr;

struct pl_rdma_cfg {
    int mode;                                /* PL_RDMA_AUTO, PL_RDMA_OFF, PL_RDMA_ON */
    unsigned kinds;                          /* bitmask (1u << PL_KIND_*); 0: all data kinds (1..PL_KIND_DATA_MAX) */
    uint8_t sl[PL_NKINDS];                   /* InfiniBand service level per kind (0..15) */
    uint16_t data_slots[PL_NKINDS];          /* per-kind receive data slots override (0: pool default) */
    uint16_t send_slots[PL_NKINDS];          /* per-kind send slots override (0: pool default) */
    uint64_t retry_ms;                       /* re-offer interval on live TCP link (0: 600000 ms; UINT64_MAX: never) */
    uint32_t poll_us;                        /* busy-poll CQ before sleeping (0: none) */
    struct plr_pool *pools[PL_RDMA_POOLS_MAX]; /* registered memory pools, shared across peerlinks (D7) */
    int npools;
    int cm;                                  /* 1: Option C rdma_cm setup (cluster.peer.rdma.cm / --peer-rdma-cm) */
    const struct plr_cm_ops *cm_ops;         /* rdma_cm ops table when cm=1 (plrdma_cm() or fake) */
    struct plr_cm_listener *cm_lis;          /* process-wide rdma_cm listener when cm=1 */
    /* test overrides (0: design-rdma.md §5 defaults: 2000, 4000, 60000, 60000, 600000 ms) */
    uint32_t offer_timeout_ms;
    uint32_t accept_timeout_ms;
    uint32_t stable_ms;
    uint32_t backoff_min_ms;
    uint32_t backoff_max_ms;
    int test_not_built; /* tests: answer RDMA_DECLINE{not_built} even when built with TSDB_RDMA */
};

struct pl_cfg {
    struct pl_self self;
    const uint8_t *secret; /* the cluster secret (copied) */
    size_t secret_len;
    char advertise[128]; /* this server's peer address, for the HELLO ("" if none) */
    void *arg;
    /* a data link came up or went down (on its thread) */
    void (*on_link)(void *arg, struct plink *l, int up);
    /* a frame of the driver's (on the link's thread; the payload is valid during the call) */
    void (*on_frame)(void *arg, struct plink *l, uint8_t type, const uint8_t *p, size_t n);
    struct pl_bulk_in bulk;
    uint32_t queue_bytes; /* per link; 0: PL_QUEUE_BYTES */
    uint32_t bulk_chunk;  /* 0: PL_BULK_CHUNK */
    uint64_t bulk_rate;   /* bytes/s across the bulk links of one kind (each kind has its bucket, so the kinds together
                           * may move a multiple of it); 0: PL_BULK_RATE_DEFAULT */
    uint32_t ping_ms;     /* an idle link sends a PING this often; 0: 1000 */
    uint32_t dead_ms;     /* nothing heard for this long ends a link; 0: 5000 */
    uint32_t backoff_min_ms, backoff_max_ms; /* redial gap, doubled up to the max; 0: 50 and 2000 */
    uint32_t hs_ms;                          /* the handshake's deadline; 0: 5000 */
    /* A tracked frame of plink_sendv left the link: written 1 once the first of its bytes reached the socket (whether
     * the peer got it is then unknown), 0 when none ever did (the link went down or the peerlink closed with the
     * frame queued or still wholly in the write buffer, or its deadline passed in the queue): that is definite. Once
     * per tracked frame, on the link's thread, with the connection number it was queued on; must not block. */
    void (*on_sent)(void *arg, struct plink *l, uint64_t token, uint64_t gen, int written);
    int sock_buf; /* SO_SNDBUF and SO_RCVBUF of every connection (0: OS default / TCP autotuning) */
    int check;    /* the frame check level this end asks for (PL_CHECK_* of plcheck.h; 0: PL_CHECK_NONE); a link runs
                   * at the stronger of its two ends' */
    int has_rdma; /* 1: use `rdma` below instead of the process-wide peerlink_set_rdma() config */
    struct pl_rdma_cfg rdma;
};

struct peerlink *peerlink_new(const struct pl_cfg *cfg);
/* Process-wide RDMA upgrade configuration (tsdbd sets before starting peerlinks; tests override via pl_cfg.has_rdma). */
void peerlink_set_rdma(const struct pl_rdma_cfg *cfg);
/* The number of other servers this one has links to (the cluster's members but the destroyed ones; the cluster thread
 * says it whenever the member list changes): the process-wide pools are divided among that many (plr_pool_expect). */
void peerlink_rdma_expect(uint32_t npeers);
/* Thread-safe snapshot of the process-wide RDMA setup (for monitoring UI). */
struct pl_rdma_status {
    int set;         /* 1 after peerlink_set_rdma(non-NULL), 0 before or after peerlink_set_rdma(NULL) */
    int mode;        /* PL_RDMA_AUTO(0), PL_RDMA_OFF(1), PL_RDMA_ON(2) */
    int cm;          /* 1 when Option C rdma_cm is active */
    int npools;      /* number of open RDMA device pools */
    int link_layer;  /* PLR_LL_IB(1), PLR_LL_ETH(2), or 0 */
    uint32_t mtu;    /* active MTU in bytes (256..4096), or 0 */
    int compiled;    /* 1 if built with TSDB_RDMA */
    int cm_compiled; /* 1 if built with TSDB_RDMA_CM */
};
void peerlink_rdma_status(struct pl_rdma_status *out);
/* Process-wide cluster.peer.allow_ipoib setting (0 by default: refuse peer addresses on ARPHRD_INFINIBAND interfaces). */
void peerlink_set_allow_ipoib(int allow);
/* IPoIB check (design-rdma.md §5.3, D12): returns 0 if allowed, -1 if refused (with interface name in err). */
int peerlink_check_ipoib_sa(const struct sockaddr *sa, char *err, size_t errlen);
int peerlink_check_ipoib_fd(int fd, char *err, size_t errlen);
int peerlink_check_ipoib_addr(const char *addr, char *err, size_t errlen);
/* The frame check level (PL_CHECK_*) of every peerlink whose cfg.check is 0, this process's (tsdbd's --peer-check);
 * set before any peerlink runs a handshake. 0: PL_CHECK_NONE. */
void peerlink_set_check_level(int level);
int peerlink_check_parse(const char *s); /* "none", "header", "full" -> the level; -1 for anything else */
const char *peerlink_check_name(int type); /* the level's word ("?" for none known, 0 included) */
/* Connections up now in this process, of every peerlink instance, by link kind and frame check type (index PL_KIND_*,
 * PL_CHECK_*; 0 unused): what STATUS's "peer links" line and the metric tsdb_peer_links say. */
void peerlink_up_by_check(uint64_t out[PL_NKINDS][4]);
/* Connections up now by link kind and transport (0: tcp, 1: rdma). */
void peerlink_up_by_transport(uint64_t out[PL_NKINDS][2]);
/* Fallback reasons counted in tsdb_peer_rdma_fallbacks_total{reason}. */
enum {
    PL_RDMA_FB_NOT_BUILT = 0,
    PL_RDMA_FB_OFF = 1,
    PL_RDMA_FB_KIND = 2,
    PL_RDMA_FB_SUBNET = 3,
    PL_RDMA_FB_POOL = 4,
    PL_RDMA_FB_QP = 5,
    PL_RDMA_FB_TIMEOUT = 6,
    PL_RDMA_FB_AUTH = 7,
    PL_RDMA_FB_QP_ERROR = 8,
    PL_RDMA_FB_BACKOFF = 9,
    PL_RDMA_FB_BAD = 10,
    PL_RDMA_FB_MAX = 11,
};
void peerlink_rdma_fallbacks(uint64_t out[PL_RDMA_FB_MAX]);
const char *peerlink_rdma_fb_name(int reason);
/* the "peer links" lines of STATUS into buf (a line per kind with a connection up, "" when none): 0, or -1 if cut */
int peerlink_links_status(char *buf, size_t n);
/* Stops every link, joins their threads and frees everything (a pending bulk job is completed with PL_E_CLOSED). */
void peerlink_free(struct peerlink *pl);
void peerlink_set_bulk_rate(struct peerlink *pl, uint64_t bytes_per_s);
/* The rate of one data kind's bucket (bytes/s; 0: the peerlink's rate, PL_RATE_UNLIMITED: none); PL_E_INVALID for a
 * kind that is not a data kind */
int peerlink_set_kind_rate(struct peerlink *pl, int kind, uint64_t bytes_per_s);
/* Optional per-kind rate hook (R9 D18, r9-pace): when installed on a data kind (e.g. PL_KIND_SNAP, PL_KIND_CHUNKR),
 * bulk sends on that kind delegate to `fn(arg, kind, n)` instead of peerlink's fixed-rate bucket.
 * `fn` must be non-blocking and return 0 when `n` bytes are admitted, or nanoseconds to wait before retrying. */
typedef uint64_t (*pl_pace_fn)(void *arg, int kind, size_t n);
int peerlink_set_kind_pacer(struct peerlink *pl, int kind, pl_pace_fn fn, void *arg);

/* A link to `addr` (host:port, the peer's peer port), persistent. want_id: the node id the peer must answer as (0:
 * any). The result lives until peerlink_free. */
struct plink *peerlink_dial(struct peerlink *pl, uint32_t want_id, const char *addr, int kind);
/* A dialed link's new address (the peer came back on another peer port): its next connection attempt dials it; a
 * connection that is up stays until it fails. -1 for an accepted link or an address that does not fit. */
int plink_set_addr(struct plink *l, const char *addr);

/* Process-wide client TLS context for dialed peerlink data links (NULL: plaintext TCP). */
void peerlink_set_tls(struct tsdb_tls_ctx *cli_ctx);

/* The cluster thread's hand-off: `fd` (nonblocking, accepted) whose HELLO frame body (after [len][type]) is `hello`.
 * `self` is what the HELLO_ACK says. peerlink_adopt_tls hands over an already-handshaked TLS connection alongside fd.
 * 0: the link owns fd (and tc); -1: the caller retains ownership and closes them. Never blocks. */
int peerlink_adopt(struct peerlink *pl, int fd, const uint8_t *hello, size_t hello_len, const struct pl_self *self);
int peerlink_adopt_tls(struct peerlink *pl, int fd, struct tsdb_tls_conn *tc, const uint8_t *hello, size_t hello_len,
                       const struct pl_self *self);
/* The kind a HELLO body asks for (PL_KIND_*), or -1 when it is not a well formed HELLO. */
int peerlink_hello_kind(const uint8_t *hello, size_t len);

/* The accepted link of (peer, kind), or NULL. */
struct plink *peerlink_find(struct peerlink *pl, uint32_t peer, int kind);

/* A standalone listener (tests, tools): accepts on 127.0.0.1:port (0: any; the port is returned), reads each HELLO
 * itself and adopts. -1 on failure. The cluster's acceptor does this in tsdbd. */
int peerlink_listen(struct peerlink *pl, int port);

uint32_t plink_peer(const struct plink *l); /* the peer's node id, once connected */
int plink_kind(const struct plink *l);
int plink_check(const struct plink *l); /* the frame check type its connection runs (plcheck.h); 0 while down */
int plink_is_rdma(const struct plink *l); /* 1 while settled on RDMA, 0 on TCP or down */
const char *plink_transport(const struct plink *l); /* "rdma", "tcp", or "" while down */
int plink_up(const struct plink *l); /* 1 once sends are open (after on_link(up) returns; or on its IO thread inside it) */
uint64_t plink_gen(const struct plink *l); /* counts connections of this link (from 1); valid from on_link(up) on, even while plink_up() is still 0 on other threads */
uint64_t plink_up_gen(const struct plink *l); /* plink_gen(l) if connected (valid from on_link(up) on, before sends open), else 0 */
void plink_set_arg(struct plink *l, void *arg);
void *plink_arg(const struct plink *l);

/* Queues a frame. The payload is copied. timeout_ms 0: PL_E_FULL at once when the queue is full; else waits that
 * long for room. PL_E_DOWN while there is no connection. Safe from any thread. */
int plink_send(struct plink *l, uint8_t type, const void *p, size_t n, int timeout_ms);
/* The same, for connection number `gen` only (plink_gen, or the one on_link(up) ran for): PL_E_DOWN when the link is on
 * another connection now or none, so a frame of the driver's protocol state at gen G never goes out on G + 1. gen 0 is
 * PL_E_INVALID. Sends are PL_E_DOWN until on_link(up) has returned, except from the thread inside it (the link's own
 * thread), so the driver's resume logic in on_link goes first on a new connection. */
int plink_send_gen(struct plink *l, uint64_t gen, uint8_t type, const void *p, size_t n, int timeout_ms);
/* plink_send_gen (gen 0: whatever connection is up) of the payload hdr[0, hn) followed by p[0, n) (at most
 * PL_FRAME_MAX together), copied once. tracked: on PL_OK on_sent runs once for the frame, with `token`; deadline_ns
 * (CLOCK_MONOTONIC, 0: none): a frame still queued then leaves unwritten (on_sent 0). Any other return: nothing was
 * queued and on_sent never runs. */
#define PL_SEND_NOCOMP 0x01u /* skip zstd attempt on this frame (payload is already compressed) */

int plink_sendv(struct plink *l, uint64_t gen, uint8_t type, const void *hdr, size_t hn, const void *p, size_t n,
                int timeout_ms, int tracked, uint64_t token, uint64_t deadline_ns);
int plink_sendv_flags(struct plink *l, uint64_t gen, uint8_t type, const void *hdr, size_t hn, const void *p, size_t n,
                      int timeout_ms, int tracked, uint64_t token, uint64_t deadline_ns, unsigned flags);
/* Ends the link's current connection (a dialed link redials, an accepted one waits for the peer's next): what
 * was queued is dropped as when the peer goes. Tests call it, and chunksrv for a frame that does not parse (a late
 * reply is never a reason). */
void plink_reset(struct plink *l);
/* plink_reset of connection `gen` only (0: whatever is up); a later connection stays. */
void plink_reset_gen(struct plink *l, uint64_t gen);
/* A dialed link that is no longer wanted (its member left): its connection ends and it dials no more; the link
 * stays valid (sends are PL_E_DOWN) until peerlink_free. */
void plink_stop(struct plink *l);
/* Stops (1) or resumes (0) reading the link's socket, on every connection of the link until resumed: TCP pushes back
 * on the peer. The link's thread goes on writing and sends PINGs on its own clock, so the peer does not count it dead,
 * and it does not count the peer dead while it is not reading. Frames already read are still delivered after the
 * pause. A hangup or a socket error is still read. Any thread, also from inside on_frame. */
void plink_pause(struct plink *l, int paused);
/* Takes the tracked frame `token` out of the queue if no link thread has taken it yet: 1 (no byte of it will be
 * written, and its on_sent never runs), else 0 (on_sent runs or ran for it). */
int plink_unqueue(struct plink *l, uint64_t token);
/* bytes now queued (for the driver's own decisions) */
size_t plink_queued(struct plink *l);

#define PL_JOB_NO_RESUME 0x01u /* caller guarantees receiver answers resume==0: stream BEGIN+CHUNK+END without RTT wait */

struct pl_job {
    uint64_t file;           /* the driver's id of this file, unique per link while the job lives */
    int fd;                  /* read with pread; the caller keeps it open until done is called */
    uint64_t base, length;   /* the file is fd[base, base + length) */
    const void *meta;        /* opaque to the link (a name, a volume): at most PL_META_MAX, copied */
    size_t meta_len;
    int max_attempts;        /* connections the job may use; 0: 5 */
    uint32_t flags;          /* PL_JOB_* bitmask */
    void (*done)(void *arg, uint64_t file, int status, uint64_t sent);
    void *arg;
};
/* Queues a file for the link's receiver. Asynchronous; `done` runs once, on the link's thread. A call that returns
 * PL_E_FULL, PL_E_CLOSED (also: the link was stopped by plink_stop, whose queued jobs are completed with PL_E_CLOSED)
 * or PL_E_INVALID did not queue the job and never calls `done`. One file at a time per link, in
 * order. A failure of the receiver's data callback is PL_E_IO to `done` at once (the job is not retried: the receiver's
 * disk is not a link fault); a lost link retries the job from the receiver's offset, max_attempts times. */
int plink_bulk_send(struct plink *l, const struct pl_job *job);

struct pl_stats {
    uint64_t frames_out, frames_in, bytes_out, bytes_in; /* wire bytes of the driver's frames, all links */
    uint64_t raw_out;                                    /* the same frames' payloads before zstd */
    uint64_t connects, drops, auth_failures;
    uint64_t bulk_files, bulk_bytes; /* files finished, payload bytes sent by this side */
    uint64_t handshakes;             /* accepted connections in their handshake now (a gauge, bounded) */
    uint64_t up_check[4];            /* connections up now per frame check type (index PL_CHECK_*; a gauge) */
};
void peerlink_stats(struct peerlink *pl, struct pl_stats *st);
/* The payload bytes the bulk links of one data kind took from their kind's bucket, chunk by chunk as they go to the
 * socket, in this process (every peerlink: in tsdbd each kind belongs to one, so this is that peerlink's). A count at
 * the bucket, not at the end of a file: test_cluster snaplarge weighs what kinds 2 and 5 moved in a window against
 * what one bucket at rebuild_mb_s lets through (D7). Kept outside the peerlink so a reader never races its free. */
uint64_t peerlink_kind_bytes(int kind);

/* ---------------------------------------------------------------- wire (exported for the tests and the fuzzer) */

enum {
    PLT_BEGIN = 0x70,  /* tx->rx: u64 file, u64 total, u32 meta_len, meta */
    PLT_RESUME = 0x71, /* rx->tx: u64 file, i32 status, u64 offset */
    PLT_CHUNK = 0x72,  /* tx->rx: u64 file, u64 offset, bytes */
    PLT_END = 0x73,    /* tx->rx: u64 file, u64 total, u64 xxh64 */
    PLT_DONE = 0x74,   /* rx->tx: u64 file, i32 status */
    PLT_PING = 0x75,
    PLT_PONG = 0x76,
    PLT_RDMA_OFFER = 0x77,   /* dialer->acceptor on TCP: [PLR_EP_LEN ep][u64 nonce] */
    PLT_RDMA_ACCEPT = 0x78,  /* acceptor->dialer on TCP: [PLR_EP_LEN ep] */
    PLT_RDMA_DECLINE = 0x79, /* acceptor->dialer on TCP: [u8 reason] */
    PLT_RDMA_HELLO = 0x7a,   /* dialer->acceptor on QP: [u64 nonce][u8 mac 32] (no seq consumed) */
    PLT_RDMA_READY = 0x7b,   /* acceptor->dialer on QP: [u64 nonce][u8 mac 32] (no seq consumed) */
    PLT_RDMA_GO = 0x7c,      /* dialer->acceptor on QP: empty */
    PLT_RDMA_ABORT = 0x7d,   /* dialer->acceptor on TCP: empty */
};

enum {
    PL_RDMA_DECL_NOT_BUILT = 1,
    PL_RDMA_DECL_OFF = 2,
    PL_RDMA_DECL_KIND = 3,
    PL_RDMA_DECL_SUBNET = 4,
    PL_RDMA_DECL_POOL = 5,
    PL_RDMA_DECL_QP = 6,
    PL_RDMA_DECL_BAD = 7,
};

struct pl_msg {
    uint8_t type; /* without the compression bit */
    const uint8_t *p;
    size_t n; /* the payload (decompressed) */
    uint64_t file, a, b, c;
    int32_t status;
    const uint8_t *data; /* BEGIN: meta; CHUNK: the bytes */
    size_t data_len;
};

/* Decodes one frame's body (type and payload, tag already checked): decompresses when bit 0x80 is set into *own (a
 * malloc'ed buffer the caller frees; NULL when not needed) and parses the link's own types. 0, or -1 when the body is
 * not well formed (a frame of another length than its type has, a bad zstd frame, a raw length that is not the
 * decoded size). Reads exactly n bytes of p. */
int pl_msg_decode(uint8_t type, const uint8_t *p, size_t n, struct pl_msg *m, uint8_t **own);
/* Encodes a driver frame: [u32 len][type][payload][check] into *out (malloc'ed); compresses when `compress` and it
 * pays. check (a PL_CHECK_ type of plcheck.h: the check's length follows it, 0 for none), salt and seq as a link's
 * direction; returns the length, or 0 on failure. Used by the tests. */
size_t pl_frame_encode(int check, uint64_t salt, uint64_t *seq, int compress, uint8_t type, const void *p, size_t n,
                       uint8_t **out);

/* A streaming splitter of the frames of one direction (what a link's reader does): feed bytes, each complete frame is
 * verified against its check of type `check` (none: no check bytes; unless skip_tag, for the fuzzer) and passed on. */
struct pl_reader;
struct pl_reader *pl_reader_new(int check, uint64_t salt, int skip_tag);
void pl_reader_free(struct pl_reader *r);
/* 0 while the stream is good; -1 once it is not (a bad length, tag or body, or fn returned negative): nothing more is
 * accepted. Frames are decoded through pl_msg_decode and handed to fn (m is valid during the call). */
int pl_reader_feed(struct pl_reader *r, const uint8_t *p, size_t n, int (*fn)(void *arg, const struct pl_msg *m),
                   void *arg);

/* A streaming xxh64 (the one-shot is xxh64() of src/internal.h; they agree). */
struct pl_xxh {
    uint64_t v[4], total;
    uint8_t buf[32];
    size_t nbuf;
};
void pl_xxh_init(struct pl_xxh *s);
void pl_xxh_update(struct pl_xxh *s, const void *p, size_t n);
uint64_t pl_xxh_final(const struct pl_xxh *s);

/* test hooks: a planted bug (tests/test_peerlink.c --mutant) */
enum {
    PL_MUT_NONE = 0,
    PL_MUT_NOTAG = 1, /* a frame whose check is wrong is accepted */
    PL_MUT_SHAREDSOCKET = 2,
    PL_MUT_NOBACKPRESSURE = 3,
    PL_MUT_ACCAUTH = 4,     /* the acceptor does not check AUTH */
    PL_MUT_UUID = 5,        /* the acceptor does not compare the cluster uuid */
    PL_MUT_ENDHASH = 6,     /* the file's xxh64 is not compared */
    PL_MUT_NOTHROTTLE = 7,  /* the token bucket lets everything through */
    PL_MUT_ZSTDSIZE = 8,    /* a zstd frame whose size is not the declared raw length is accepted */
    PL_MUT_CHUNKOFF = 9,    /* a CHUNK at another offset than the next is accepted */
    PL_MUT_RESUMEBOUND = 10, /* a receiver's resume offset beyond the file is accepted */
    PL_MUT_NOKICK = 11,     /* a new connection of the same peer does not take the accepted link over */
    PL_MUT_QUEUEDASUNSENT = 12, /* a frame only partly written when its link went down is reported unwritten */
    PL_MUT_KINDSHARED = 13,     /* a FWD link is the LOG link's socket to that peer */
    PL_MUT_WBWRITTEN = 14,      /* at a cut, every tracked frame in the write buffer is reported written */
    PL_MUT_PAUSEDEAD = 15,      /* a paused link keeps its dead_ms check and PINGs only when it hears nothing */
    PL_MUT_KINDBUCKET = 16,     /* every kind shares one bucket at the peerlink's rate (no per-kind rate) */
    PL_MUT_NOSEQ = 17,          /* the frame check leaves the sequence number out (a reorder or repeat passes) */
    PL_MUT_NOSALT = 18,         /* the frame check leaves the connection's salt out (an old connection's frame passes) */
    PL_MUT_CHECKTYPE = 19,      /* the acceptor takes a HELLO that offers no check type it runs at its level */
    PL_MUT_SAMESALT = 20,       /* both directions of a connection derive one salt (a reflected frame passes) */
    PL_MUT_NOTRANSCRIPT = 21,   /* the salts leave the transcript out: one per secret, an old connection's frame passes */
    PL_MUT_DIALANYTYPE = 22,    /* the dialer runs whatever check type HELLO_ACK names, below its level too */
    PL_MUT_NOTYPE = 23,         /* the frame check leaves the type byte out */
    PL_MUT_HALFCMP = 24,        /* the reader compares half of the check's bytes */
    PL_MUT_SEQ8 = 25,           /* the seed takes the low 8 bits of the sequence number (a frame 256 back passes) */
    PL_MUT_NOREADY = 26,        /* the link thread sleeps in poll although its transport said it holds what it wants */
    PL_MUT_CLOSEFIRST = 27,     /* the transport is closed before on_link(down) */
    PL_MUT_WNOSHORT = 28,       /* a short write counts the whole write buffer as written (WRITTEN for untaken frames) */
    PL_MUT_NHANDALL = 29,       /* a connection that never was in a handshake (the test attach) is taken off nhand */
    PL_MUT_DONESTATUS = 30,     /* a DONE or RESUME status that is no PL_* code is taken as it came */
    PL_MUT_STATUSNEG = 31,      /* a status below the lowest PL_E_* code is taken as it came (the upper end checked) */
    PL_MUT_UPDOWNLEAK = 32,     /* a link going down leaves the process's gauge of links by check level as it was */
    PL_MUT_RDMA_SETTLEREADY = 33, /* acceptor settles on QP at READY instead of waiting for GO */
    PL_MUT_RDMA_NOAUTH = 34,      /* RDMA_HELLO / RDMA_READY accepted without nonce/MAC verification */
    PL_MUT_RDMA_KEEPQUEUE = 35,   /* a failed RDMA connection leaves its queued frames for the next connection */
    PL_MUT_RDMA_SEQBUMP = 36,     /* RDMA_HELLO / RDMA_READY bumps the stream sequence number (breaks TCP fallback) */
    PL_MUT_RDMA_NOBACKOFF = 37,   /* RDMA upgrade backoff after 3 failures is ignored */
    PL_MUT_NOIPOIB = 38,          /* IPoIB interface check is skipped */
    PL_MUT_RDMA_CM_NOFALLBACK = 39, /* rdma_cm failure fails to fall back to TCP in auto mode */
    PL_MUT_HELLOIGNOREVER = 40,   /* acceptor ignores HELLO cluster version and compat triple mismatch (P1) */
    PL_MUT_STOPJOBS = 41,         /* a stopped link keeps its queued bulk jobs (and their files) and takes new ones */
    PL_MUT_RDMA_GONOEOF = 42,     /* an acceptor in UP_A_WAIT_GO that stops drains its queue pair before the EOF */
    PL_MUT_RDMA_GONOBYTE = 43,    /* an acceptor whose upgrade failed in UP_A_WAIT_GO closes without the failure byte */
    PL_MUT_RDMA_EAGERREDIAL = 44, /* a connection that ended before it was up resets the redial gap */
    PL_MUT_RDMA_SAYALL = 45,      /* every refused upgrade writes its lines */
    PL_MUT_UPSTATLEAK = 46,       /* a link going down leaves its peerlink's own gauge (pl_stats.up_check) as it was */
};
/* Queues any frame type (a link's own ones too) on an open link, for the tests that play a peer that holds the secret
 * and misbehaves. */
int plink_test_ctl(struct plink *l, uint8_t type, const void *p, size_t n);
extern int peerlink_mutant;
/* Test seam for IPoIB check: when non-NULL, returns the ARPHRD_* type of `ifname` instead of reading sysfs. */
extern int (*peerlink_test_iftype)(const char *ifname);
/* Test hooks for RDMA upgrade fault injection (tests/test_plrdma.c) */
extern int peerlink_test_rdma_hold_ready_ms;   /* acceptor delays sending READY by this many ms */
extern int peerlink_test_rdma_abort_before_hello; /* dialer sends ABORT right after ACCEPT without posting HELLO */
extern int peerlink_test_rdma_fail_after_hello;   /* dialer posts HELLO on QP then sends ABORT on TCP */
extern int peerlink_test_rdma_skip_go;            /* dialer neither sends GO nor ABORT after READY (tests acceptor timeout) */
extern int peerlink_test_rdma_bad_auth; /* 1: bad HELLO mac, 2: bad READY mac, 3: bad HELLO nonce, 4: bad READY nonce,
                                        * 5: the dialer sends a READY where GO belongs */
extern int peerlink_test_rdma_cm_bad_pd;          /* 1: bad CM private_data tag, 2: bad nonce, 3: empty private_data */
extern uint64_t peerlink_test_rdma_offers;        /* atomic counter of RDMA_OFFER frames sent */
/* Test hook (rsnap's TSDB_REPLD_TEST=snapcutdone): > 0 cuts the connection of a kind-5 link once, at the n-th file
 * that ends whole, after the receiver's end callback and before its DONE goes out (a DONE lost to a reconnect). */
extern int peerlink_test_cut_end;
/* Test hook (test_peerlink donestatus): nonzero replaces the status of the next DONE a receiver sends with this value,
 * once (what a flipped bit in an unchecked frame looks like to the sender) */
extern int32_t peerlink_test_done_status;
/* Test hook (test_peerlink salts): when set, called at the end of each connection's handshake with its salts, those of
 * the frames it sends and of those it reads (dialer: 1 on the dialing end) */
extern void (*peerlink_test_salts)(int dialer, uint64_t out, uint64_t in);
/* Test hook (test_peerlink `fake`, over tests/pl_fake.h's in-memory transport; server/pltransport.h): run one
 * connection of the accepted link (peer, kind) on `t` as if a handshake with that peer had passed, with transcript
 * `tr` (both ends give the same bytes and opposite `dialer`: their salts then match as a handshake's do; the check
 * type is this peerlink's level, cfg.check: both ends' peerlinks must have the same). It takes the link over as a new accepted connection does, on a thread of its
 * own, and owns `t` from the call on (closed when the connection ends, or at once on failure). 0, or -1. */
struct pl_transport;
int peerlink_test_attach(struct peerlink *pl, uint32_t peer, int kind, int dialer, const uint8_t *tr, size_t trlen,
                         struct pl_transport *t);

#endif

/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's cluster thread (docs/design-cluster.md §2; step 1 of §14): the metadata group on the peer port.
 *
 * One thread with its own poll loop, like metrics.c, beside the request loop; it shares nothing with the engine in
 * step 1. It drives the Raft core copied from intellistream-objects (src/raft) over the metadata state machine
 * (meta.c), and serves three kinds of peers on one listening socket: other members (Raft messages, heartbeats, the
 * watch stream, JOIN), and `tsdb cluster` (the admin ops).
 *
 * Files, under <dir>/meta/:
 *   NODE      text: cluster=<uuid hex>, node=<id>, incarnation=<n>, seeds=<peer,...>. Written at INIT or JOIN, and
 *             again with incarnation + 1 at every start (tmp, fsync, rename, directory fsync): the incarnation tells
 *             a restarted server from one that only paused.
 *   raft/     the core's log and hard state (raft_log.c), opened only on a server that holds a core.
 *   snapshot  the state machine's image (meta_snapshot_encode) at an applied index, written every SNAP_EVERY
 *             entries and at every RESTORE (tmp, fsync, rename, directory fsync) before the core compacts its log.
 *
 * Roles. A server that is in the Raft configuration (a voter or a learner) holds a core: it boots one from its files
 * at start, or on the first Raft message an authenticated member sends it (the leader added it as a learner). Every
 * other member keeps the state in memory from a **watch stream**: WATCH{from} to a core server, which answers with
 * the committed entries from `from` (from a ring of the last RING applied) or, when those are gone, a snapshot of its
 * state first and the entries after it. An entry whose index does not follow is a broken stream: reconnect. A core
 * server that has known no leader for NOLEADER_PROBE_NS (one booted from its files at start: until its own state
 * holds it) watches as well (into a second state); if what it sees is a configuration without itself, it was removed
 * while away, and it drops its core (its files stay) and goes on as a watcher. So does a core whose own configuration
 * has not held it for NOTMEMBER_DROP_NS.
 *
 * Durability: every action of the core is done inline, in its order (the hard state saved and synced, the log synced
 * through raft_log_sync_prepare / raft_log_sync_run, sends, applies). Metadata changes are rare (tens a minute), so
 * an fsync in the loop costs nothing that matters. A store fault, a hard state that cannot be saved, a sync that
 * fails, an entry this build cannot decode or a snapshot that cannot be installed is fail-stop: tsdbd exits with
 * status 1 and a line naming it (AGENTS.md, fail-stop).
 *
 * Heartbeats: every member sends HB{id, incarnation, applied} to every voter each heartbeat_ms (in memory, never an
 * entry); every voter records when it last heard each member. The Raft leader, once it has led for node_timeout,
 * proposes MEMBER_STATE down for an up member not heard for node_timeout, and up (with the new incarnation) for a down
 * member heard again or an up member that restarted; one proposal per member at a time.
 *
 * Liveness and leases (§6.1, §7.1). This thread is not the loop that serves the volumes, so the serving loop stamps a
 * monotonic atomic every round and every tick (cluster_loop_stamp); while the stamp is older than
 * CLUSTER_LOOP_STALE_MS a server with cfg.loop_gated sends no heartbeat at all (nor records itself, nor extends its
 * own lease), so a hung I/O loop makes the member go down although this thread runs. The stamp is the I/O loop's
 * only: workers that all hang inside requests (a stuck NFS call, a lock) while the loop runs keep the member up. A heartbeat carries the
 * report sections: HBS_NODE (address, rack, flags), HBS_VOLUMES (led volumes with their epochs, failed volumes: a
 * volume that r3d's fail-stop stopped is LOCAL_FAULT in the next beat), HBS_DOMAINS, HBS_LEASE {u64 send_ns, the
 * sender's iso_now_ns, CLOCK_BOOTTIME} and HBS_UNREACH {u32 n, n x {u32 node, u32 age_ms}} (peers this server shares a
 * replicated volume with and has not heard on any data link for a second; at most CLUSTER_REPORT_UNREACH) and HBS_ISR
 * {u32 n, n x {u32 vol, u64 epoch, u64 isr_version (the record the request is based on), u64 commit, u32 nisr, nisr x
 * {u32 node, u64 rid}}} (the ISR changes the volumes it leads ask for, at most CLUSTER_REPORT_ISR; a new one
 * makes the next heartbeat go at the next duty round). The Raft leader proposes each as a conditional ISR_CHANGE
 * (propose_isr: only from the record's leader, only while the record's epoch and ISR version are the request's basis,
 * again after a second). Each
 * section is [u16 type][u32 len][body]; an unknown type is skipped. HB_ACK is {u32 leader, u64 term, u64 commit, u64
 * echo (the HB's send_ns), u8 granted, u32 lease_ms, u32 drift_ppm}. The Raft leader grants only while the core's
 * own check-quorum lease holds (raft_read_lease: no other Raft leader can exist yet) on the clock read as the HB is
 * handled (the core answers against the last time it was given, which after a stall of this thread is from before
 * it), shortened to the cluster's drift_ppm where the core was booted with less (core_lease_until), and records when
 * it last granted to each member; a server extends its lease to echo + lease_ms * (1 - drift) on its own clock, only
 * from an ack whose sender is the Raft leader it names, in a term no older than any it has heard. promote_safe_ns(X) = max(leader_since, last grant to X) + lease_ms *
 * (1 + drift) is the earliest time a promotion away from X is safe; a new Raft leader declares nobody down before it
 * (and before max(node_timeout, lease) of its own leadership). While its lease has run out, a server answers every
 * request on a cluster volume it leads UNAVAILABLE (WHY UNREACHABLE, retry_after 200 ms) and repld admits no write.
 * What a lease is worth follows from what the Raft leader looked at when it gave it, the report in the same heartbeat
 * against its applied record and its promotions. So it gives none before it has applied an entry of its own term
 * (lease_to_give), a promotion with a proposed grant stays until that is applied (promote_duty), and the lease counts only
 * for the volumes that this heartbeat or an earlier one said this server leads (cluster_lease_covers, cvol_why).
 * The leases of the data links (repld's heartbeats, L1) are about those links only: they never extend this lease.
 * Promotion (design-cluster.md 6.2): FENCE {u32 vol, u64 fence} goes from the Raft leader to each ISR member of a
 * volume whose leader is down, reported it LOCAL_FAULT or resigned; the member's driver saves the fence in REPL
 * (fdatasync) before it answers VOLMSG {u8 kind (1 FENCE_REPLY, 2 RESIGN), u32 vol, u64 epoch, durable, last_epoch,
 * rid, start} to the Raft leader, which proposes a conditional VOLUME_LEADER once every fresh member answered or after
 * 500 ms with one answer (promo_step). These frames ride on version 6 (s2b's bump), not on a version of their own.
 *
 * Voters (§2.2), on the leader once a second while no configuration change is in flight: if the leader itself was
 * started without the coordinator role (C.no_vote), transfer leadership to a healthy voter_ok peer (rate-limited to
 * once per second; until voter_replace_s removes it, a demoted voter may still campaign and hand off again). Target
 * size is meta_voter_target over eligible (voter_ok) UP members when at least 3 exist (else all UP members so a 2+1
 * cluster with a disk-full non-voter keeps 2 voters). Promote a caught-up learner; else, while fewer voters than
 * target have been heard within voter_replace_s, add an eligible up non-voter as a learner (distinct rack, then power
 * feed, then dedicated coordinator); else gracefully swap in a dedicated coordinator when replacing a data-plane voter
 * preserves rack/feed diversity; else remove a voter unheard for voter_replace_s while voters > target, or remove a
 * healthy data-plane voter after a swap-in (strictly gated on voters == target + 1 and all current voters UP and
 * freshly heard so transient member flaps never churn healthy voters); a learner unheard for voter_replace_s goes too.
 * Never removes itself.
 *
 * Frames: [u32 len][u8 type][payload], len counting the type and the payload, at most FRAME_MAX (HS_FRAME_MAX before
 * AUTH). Little endian. The dialer sends HELLO{magic, version, its node id (0: the CLI or a server in no cluster),
 * cluster uuid (zero when none), its identity (meta/IDENT; zero for the CLI), nonce_c[32], its peer address}; the
 * acceptor answers HELLO_ACK{id, uuid, identity, nonce_s[32], HMAC(secret, "tsdb-cluster-s" | transcript)}, the
 * transcript being HELLO's body and HELLO_ACK's fields before the MAC; the dialer checks it and sends
 * AUTH{HMAC(secret, "tsdb-cluster-c" | transcript | that MAC)}. Every claim of either side is under the MACs, so a
 * relay that alters one fails. From AUTH on, every frame carries a tag: HMAC(key, sequence | type | payload) after
 * its payload (len counts it), with a key per direction from the secret and the transcript ("tsdb-cluster-k>" from
 * the dialer, "tsdb-cluster-k<" to it) and a sequence number per direction from 0: a relay that passed the
 * handshake on unchanged can read the link but not write, reorder or replay into it. Two known uuids that differ end
 * the connection, and so does a server that claims a member id whose record names another identity (claim_ok).
 * The secret is the cluster's (--cluster-secret-file, a file only its owner may read; `tsdb cluster secret` makes
 * one); it is never sent.
 *
 * Data links (server/peerlink.h, design-cluster.md C25, section 5.1): HELLO ends with a u8 link kind (0 metadata, 1
 * log, 2 bulk; protocol version 4). A HELLO of kind 1 or 2 gets the same checks (uuid, member id, identity) and is
 * then handed, socket and HELLO body, to peerlink_adopt: from there a thread of the data link answers the handshake
 * (under its own labels "tsdb-link-...", so no key is shared with a metadata link) and runs the connection. This
 * thread never reads or writes a data link after the hand-off.
 *
 * NODE_ADD (admin_node_add): PROBE to the new server (its identity), MEMBER_ADD committed with the next id and that
 * identity, then JOIN{uuid, id, identity}, on which the new server writes NODE. An id exists in the log before any
 * server holds it, so a leader that fails part way never lets the next one hand the same id to another server.
 */
#define _GNU_SOURCE
#include "cluster.h"
#include "cluster_int.h"

#include "cbackup.h"
#include "clockinfo.h"
#include "../src/shlock.h"
#include "common/crc32c.h"
#include "crashpt.h"
#include "credund.h"
#include "cprepare.h"
#include "creport.h"
#include "disks.h"
#include "meta.h"
#include "pace.h"
#include "peerlink.h"
#include "place.h"
#include "repl.h"
#include "raft/raft.h"
#include "raft/raft_log.h"
#include "raft/raft_wire.h"
#include "restore.h"
#include "statever.h"
#include "tls.h"
#include "tsdb_crypto.h"
#include "tsdb_protocol.h"
#include "../src/compat_triple.h"
#include "../src/ondisk.h"

_Static_assert(CLUSTER_BUILD_MAX == TSDB_COMPAT_BUILD_MAX, "CLUSTER_BUILD_MAX and TSDB_COMPAT_BUILD_MAX must match");

#ifndef TSDB_BUILD_VERSION
#define TSDB_BUILD_VERSION "dev"
#endif
#ifdef TSDB_TEST_LEVEL2
#define CLUSTER_SELF_BUILD TSDB_BUILD_VERSION "+level2"
#else
#define CLUSTER_SELF_BUILD TSDB_BUILD_VERSION
#endif

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
#include <sys/stat.h>
#ifdef __linux__
#include <sys/statfs.h>
#endif
#include <sys/statvfs.h>
#include <time.h>
#include <unistd.h>

#define FRAME_MAX (16u << 20)
#define WB_MAX (64u << 20) /* queued to one peer; beyond it the link is dropped (Raft resends) */
#define CL_MAGIC PL_CL_MAGIC /* "TSDC" */
#define CL_VERSION PL_CL_VERSION /* 2: heartbeat sections, flags in PROBE_REPLY; 3: the R3 settings in INIT, VOLUME_ADD; 4: the link
                      * kind in HELLO (data links, peerlink.h); 5: HBS_LEASE, HBS_UNREACH and
                      * the lease fields of HB_ACK; 6: replwire RW_VERSION 2; 7: R4's F_VOLCMD and VOLMSG
                      * READY (one release: dev clusters are initialised again); 8: the data links' frame check
                      * (peerlink.h, plcheck.h); 9: the check an option of three levels, none by default
                      * (rd-nocheck); 10: the replication driver's own check on every driver message
                      * (replwire RW_VERSION 3, rd-drvcheck); peers of another version are refused with a line
                      * naming both (no mixed versions) */
#define RING 4096
#define RING_BYTES (64ull << 20) /* the ring's entries hold at most this many bytes (a user's blob is up to 1 MiB, and every
                                  * grant puts it again): the oldest go first, a watcher behind them gets a snapshot */
#define SNAP_EVERY 1000
#define SYNC_STALL_NS (2000ull * 1000000) /* M11: a leader whose own sync is outstanding this long hands leadership on */
#define LOOP_STOP_NS (250ull * 1000000) /* a loop pass this late: the thread did not run (SIGSTOP, a VM pause, a stall) */
#define MS 1000000ull
#define HANDSHAKE_NS (5000 * MS)
#define DIAL_GAP_NS (250 * MS)
#define JOIN_NS (10000 * MS)
#define NOLEADER_PROBE_NS (10000 * MS)
#define NOTMEMBER_DROP_NS (10000 * MS)
#define MAX_CONNS 4096
#define TAG 32 /* HMAC-SHA256 under the link's key, on every frame after AUTH */
/* before AUTH only HELLO, HELLO_ACK and AUTH pass, all short: a longer frame ends the connection before it is
 * buffered (a peer without the secret must not make this server hold 16 MiB per connection) */
#define HS_FRAME_MAX 512
#define HS_TR_MAX (HS_FRAME_MAX + 128) /* the handshake's transcript: HELLO's body, HELLO_ACK's fields, its MAC */
#define READ_ROUND (4u << 20) /* bytes read from one peer per loop round, for fairness */

enum {
    F_HELLO = 1,
    F_HELLO_ACK,
    F_AUTH,
    F_RAFT,
    F_HB,
    F_HB_ACK,
    F_WATCH,
    F_WATCH_SNAP,
    F_WATCH_ENTRY,
    F_ADMIN,
    F_ADMIN_REPLY,
    F_JOIN,
    F_JOIN_REPLY,
    F_PROBE,
    F_PROBE_REPLY,
    F_FENCE,  /* Raft leader -> member: u32 volume, u64 fence (promotion, 6.2) */
    F_VOLMSG, /* member -> Raft leader (or the fence's sender): cluster_vmsg */
    F_VOLCMD, /* Raft leader -> member: struct cluster_volcmd (R4: transfer, a move's drop, cancel) */
    F_HELLO_REJECT = PL_F_HELLO_REJECT, /* pre-AUTH rejection on version/triple mismatch (peer ver >= 12) */
};

/* the sections of a heartbeat (after its address fields) */
enum { HBS_NODE = 1, HBS_VOLUMES = 2, HBS_DOMAINS = 3, HBS_LEASE = 4, HBS_UNREACH = 5, HBS_ISR = 6, HBS_STORES = 7,
       HBS_FILL = 8, HBS_LIVE_OBJS = 9, HBS_ISR_EPOCH = 16 };
#define FREE_MIN_DEFAULT (1ull << 30) /* a state directory below this is not voter_ok (M11) */

/* ------------------------------------------------------------------ bytes */

struct buf {
    uint8_t *p;
    size_t off, len, cap; /* data is p[off, len) */
};

static void oom(void)
{
    fputs("tsdbd: cluster: out of memory: stopping (fail-stop)\n", stderr);
    _exit(1);
}

static void buf_reserve(struct buf *b, size_t extra)
{
    if (b->off && b->off == b->len)
        b->off = b->len = 0;
    if (b->len + extra <= b->cap)
        return;
    if (b->off) {
        memmove(b->p, b->p + b->off, b->len - b->off);
        b->len -= b->off;
        b->off = 0;
        if (b->len + extra <= b->cap)
            return;
    }
    size_t cap = b->cap ? b->cap : 4096;
    while (cap < b->len + extra)
        cap *= 2;
    uint8_t *p = realloc(b->p, cap);
    if (!p)
        oom();
    b->p = p;
    b->cap = cap;
}

static void buf_free(struct buf *b)
{
    free(b->p);
    *b = (struct buf){0};
}

static void put(struct buf *b, const void *d, size_t n)
{
    if (!n)
        return;
    buf_reserve(b, n);
    memcpy(b->p + b->len, d, n);
    b->len += n;
}

static void put8(struct buf *b, uint8_t v) { put(b, &v, 1); }

static void put32(struct buf *b, uint32_t v)
{
    uint8_t x[4] = {(uint8_t)v, (uint8_t)(v >> 8), (uint8_t)(v >> 16), (uint8_t)(v >> 24)};
    put(b, x, 4);
}

static void put64(struct buf *b, uint64_t v)
{
    put32(b, (uint32_t)v);
    put32(b, (uint32_t)(v >> 32));
}

static void putstr(struct buf *b, const char *s)
{
    size_t n = strlen(s);
    if (n > 0xffff)
        n = 0xffff;
    uint8_t x[2] = {(uint8_t)n, (uint8_t)(n >> 8)};
    put(b, x, 2);
    put(b, s, n);
}

static uint32_t le32(const uint8_t *p)
{
    return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}

struct rd {
    const uint8_t *p;
    size_t len, off;
    int bad;
};

static int need(struct rd *r, size_t n)
{
    if (r->bad || r->len - r->off < n) {
        r->bad = 1;
        return 0;
    }
    return 1;
}

static uint8_t get8(struct rd *r) { return need(r, 1) ? r->p[r->off++] : 0; }

static void getbytes(struct rd *r, void *dst, size_t n)
{
    if (!need(r, n)) {
        memset(dst, 0, n);
        return;
    }
    memcpy(dst, r->p + r->off, n);
    r->off += n;
}

static uint32_t get32(struct rd *r)
{
    if (!need(r, 4))
        return 0;
    uint32_t v = le32(r->p + r->off);
    r->off += 4;
    return v;
}

static uint64_t get64(struct rd *r)
{
    uint64_t lo = get32(r);
    return lo | (uint64_t)get32(r) << 32;
}

static void getn(struct rd *r, void *d, size_t n)
{
    if (need(r, n)) {
        memcpy(d, r->p + r->off, n);
        r->off += n;
    } else {
        memset(d, 0, n);
    }
}

static void getstr(struct rd *r, char *d, size_t cap)
{
    d[0] = 0;
    if (!need(r, 2))
        return;
    size_t n = (size_t)r->p[r->off] | (size_t)r->p[r->off + 1] << 8;
    r->off += 2;
    if (n >= cap || !need(r, n)) {
        r->bad = 1;
        return;
    }
    memcpy(d, r->p + r->off, n);
    d[n] = 0;
    r->off += n;
    if (memchr(d, 0, n))
        r->bad = 1; /* no NUL inside a name or an address */
}

static void frame_begin(struct buf *b, uint8_t type)
{
    b->off = b->len = 0;
    put32(b, 0);
    put8(b, type);
}

static void frame_end(struct buf *b)
{
    uint32_t n = (uint32_t)(b->len - 4);
    b->p[0] = (uint8_t)n;
    b->p[1] = (uint8_t)(n >> 8);
    b->p[2] = (uint8_t)(n >> 16);
    b->p[3] = (uint8_t)(n >> 24);
}

void cluster_hmac_parts(const uint8_t *key, size_t klen, int n, const void *const *part, const size_t *len,
                        uint8_t out[32])
{
    uint8_t k[64] = {0}, pad[64], ih[32];
    if (klen > 64)
        tsdb_sha256_buf(key, klen, k);
    else if (klen)
        memcpy(k, key, klen);
    tsdb_sha256 c;
    for (int i = 0; i < 64; i++)
        pad[i] = k[i] ^ 0x36;
    tsdb_sha256_init(&c);
    tsdb_sha256_update(&c, pad, 64);
    for (int i = 0; i < n; i++)
        tsdb_sha256_update(&c, part[i], len[i]);
    tsdb_sha256_final(&c, ih);
    for (int i = 0; i < 64; i++)
        pad[i] = k[i] ^ 0x5c;
    tsdb_sha256_init(&c);
    tsdb_sha256_update(&c, pad, 64);
    tsdb_sha256_update(&c, ih, 32);
    tsdb_sha256_final(&c, out);
    explicit_bzero(k, sizeof k);
    explicit_bzero(pad, sizeof pad);
    explicit_bzero(&c, sizeof c);
}

/* A handshake MAC or a link key: HMAC(secret, label | transcript). The transcript is the dialer's HELLO body, then
 * HELLO_ACK's fields before its MAC (and, for AUTH and the keys, that MAC): every claim either side made (ids, uuid,
 * identity, peer address, both nonces) is covered, so a relay that changes one of them is caught, and one that
 * changes nothing gets a link it cannot write into (the keys are the secret's, the frames are tagged). */
static void hs_mac(const uint8_t *secret, size_t slen, const char *label, const uint8_t *tr, size_t trlen,
                   uint8_t out[32])
{
    const void *part[2] = {label, tr};
    size_t len[2] = {strlen(label), trlen};
    cluster_hmac_parts(secret, slen, 2, part, len, out);
}

/* the tag of one frame after AUTH: its sequence number in that direction, its type and its payload */
static void frame_tag(const uint8_t key[32], uint64_t seq, const uint8_t *body, size_t n, uint8_t out[32])
{
    uint8_t s[8];
    for (int i = 0; i < 8; i++)
        s[i] = (uint8_t)(seq >> (8 * i));
    const void *part[2] = {s, body};
    size_t len[2] = {8, n};
    cluster_hmac_parts(key, 32, 2, part, len, out);
}

/* the same when the type byte is separate from the payload (no copy to join them) */
static void frame_tag_tp(const uint8_t key[32], uint64_t seq, uint8_t type, const uint8_t *payload, size_t n,
                         uint8_t out[32])
{
    uint8_t s[8];
    for (int i = 0; i < 8; i++)
        s[i] = (uint8_t)(seq >> (8 * i));
    const void *part[3] = {s, &type, payload};
    size_t len[3] = {8, 1, n};
    cluster_hmac_parts(key, 32, n ? 3 : 2, part, len, out);
}

/* an untagged frame ([len][type][payload]) appended to `to` with its tag */
static void put_tagged(struct buf *to, const uint8_t key[32], uint64_t *seq, const uint8_t *frame, size_t flen)
{
    uint8_t t[TAG];
    frame_tag(key, (*seq)++, frame + 4, flen - 4, t);
    put32(to, (uint32_t)(flen - 4 + TAG));
    put(to, frame + 4, flen - 4);
    put(to, t, TAG);
}

static int zero16(const uint8_t *u)
{
    for (int i = 0; i < 16; i++)
        if (u[i])
            return 0;
    return 1;
}

/* host:port or [v6]:port into a connected-in-progress (nonblock) or connected (block) socket; -1 with errno. */
static int dial(const char *addr, int nonblock)
{
    char host[META_ADDR_MAX], port[16];
    const char *colon = strrchr(addr, ':');
    if (!colon || !colon[1] || (size_t)(colon - addr) >= sizeof host || strlen(colon + 1) >= sizeof port) {
        errno = EINVAL;
        return -1;
    }
    size_t hl = (size_t)(colon - addr);
    memcpy(host, addr, hl);
    host[hl] = 0;
    if (hl >= 2 && host[0] == '[' && host[hl - 1] == ']') {
        memmove(host, host + 1, hl - 2);
        host[hl - 2] = 0;
    }
    snprintf(port, sizeof port, "%s", colon + 1);
    struct addrinfo hints = {.ai_family = AF_UNSPEC, .ai_socktype = SOCK_STREAM, .ai_flags = AI_NUMERICSERV};
    struct addrinfo *ai = NULL;
    if (getaddrinfo(host, port, &hints, &ai) != 0 || !ai) {
        errno = EHOSTUNREACH;
        return -1;
    }
    int fd = socket(ai->ai_family, SOCK_STREAM | SOCK_CLOEXEC | (nonblock ? SOCK_NONBLOCK : 0), 0);
    if (fd < 0) {
        freeaddrinfo(ai);
        return -1;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    if (connect(fd, ai->ai_addr, ai->ai_addrlen) != 0 && !(nonblock && (errno == EINPROGRESS || errno == EINTR))) {
        int e = errno;
        freeaddrinfo(ai);
        close(fd);
        errno = e;
        return -1;
    }
    freeaddrinfo(ai);
    return fd;
}

static int dial_deadline(const char *addr, int64_t deadline_ms)
{
    int fd = dial(addr, 1);
    if (fd < 0)
        return -1;
    for (;;) {
        int64_t left = deadline_ms - (int64_t)(iso_now_ns() / MS);
        if (left <= 0) {
            close(fd);
            errno = ETIMEDOUT;
            return -1;
        }
        struct pollfd pf = {fd, POLLOUT, 0};
        int pr = poll(&pf, 1, left > INT_MAX ? INT_MAX : (int)left);
        if (pr == 0) {
            close(fd);
            errno = ETIMEDOUT;
            return -1;
        }
        if (pr < 0) {
            if (errno == EINTR)
                continue;
            int e = errno;
            close(fd);
            errno = e;
            return -1;
        }
        int err = 0;
        socklen_t el = sizeof err;
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &el) != 0)
            err = errno;
        if (err != 0) {
            close(fd);
            errno = err;
            return -1;
        }
        return fd;
    }
}

/* ------------------------------------------------------------------ the shared parts (CLI and server) */

const char *cluster_strerror(int rc)
{
    switch (rc) {
    case 0: return "ok";
    case CLUSTER_ERR_NOTLEADER: return "not the Raft leader";
    case CLUSTER_ERR_EXISTS: return "the server is already in a cluster";
    case CLUSTER_ERR_UNREACHABLE: return "the new server did not answer";
    case CLUSTER_ERR_REFUSED: return "the new server belongs to another cluster or has another id";
    case CLUSTER_ERR_RETRY: return "the outcome is unknown (the leader changed); look at the status and retry";
    case CLUSTER_ERR_STATE: return "the server is in no cluster";
    case CLUSTER_ERR_FEW: return "fewer live members take volumes than the volume has replicas";
    default: return meta_strerror(rc);
    }
}

size_t cluster_settings_encode(const struct meta_settings *s, int mode, uint8_t *out)
{
    const uint32_t v[META_SETTINGS_WORDS + 1] = {
        s->replication,       s->min_isr,             s->node_timeout_ms,    s->heartbeat_ms,       s->isr_lag_ms,
        s->rebuild_after_s,   s->voter_replace_s,     s->voters,             s->volumes_per_server, s->failover,
        s->read_barrier,      s->lease_s,             s->lease_ms,           s->drift_ppm,          s->unanswered_ms,
        s->commit_interval_ms, s->repl_retain_mb,     s->repl_retain_s,      s->idle_seal_ms,       s->rebuild_mb_s,
        s->rebuild_max,       s->transfer_wait_ms,    s->leader_balance_s,   s->opening_hold_s,     s->failstop_out_s,
        s->out_guard_pct,     s->out_guard_hold_s,    s->repl_retain_down_gb, s->young_high_pct,    s->balance_mb_s,
        s->rebuild_concurrency, s->scrub_days,        s->scrub_mb_s,         s->scrub_out_count,    s->log_on_hdd,
        s->young_warn_pct,    s->young_move_pct,      s->disk_stall_s,       s->balance,            (uint32_t)mode};
    for (int i = 0; i <= META_SETTINGS_WORDS; i++)
        for (int j = 0; j < 4; j++)
            out[i * 4 + j] = (uint8_t)(v[i] >> (8 * j));
    return 4 * (META_SETTINGS_WORDS + 1);
}

static int settings_decode(struct rd *r, struct meta_settings *s, int *mode)
{
    uint32_t v[META_SETTINGS_WORDS + 1];
    for (int i = 0; i <= META_SETTINGS_WORDS; i++)
        v[i] = get32(r);
    *s = (struct meta_settings){.replication = v[0], .min_isr = v[1], .node_timeout_ms = v[2], .heartbeat_ms = v[3],
                                .isr_lag_ms = v[4], .rebuild_after_s = v[5], .voter_replace_s = v[6], .voters = v[7],
                                .volumes_per_server = v[8], .failover = (uint8_t)v[9],
                                .read_barrier = (uint8_t)v[10], .lease_s = v[11], .lease_ms = v[12],
                                .drift_ppm = v[13], .unanswered_ms = v[14], .commit_interval_ms = v[15],
                                .repl_retain_mb = v[16], .repl_retain_s = v[17], .idle_seal_ms = v[18],
                                .rebuild_mb_s = v[19], .rebuild_max = v[20], .transfer_wait_ms = v[21],
                                .leader_balance_s = v[22], .opening_hold_s = v[23], .failstop_out_s = v[24],
                                .out_guard_pct = v[25], .out_guard_hold_s = v[26], .repl_retain_down_gb = v[27],
                                .young_high_pct = v[28], .balance_mb_s = v[29], .rebuild_concurrency = v[30],
                                .scrub_days = v[31], .scrub_mb_s = v[32], .scrub_out_count = v[33],
                                .log_on_hdd = (uint8_t)v[34], .young_warn_pct = v[35], .young_move_pct = v[36],
                                .disk_stall_s = v[37], .balance = (uint8_t)v[38]};
    *mode = (int)v[META_SETTINGS_WORDS];
    return r->bad || v[9] > 255 || v[10] > 255 || v[34] > 255 || v[38] > 255 ? -1 : 0;
}

size_t cluster_settings_set_encode(uint64_t expected_version, const struct meta_settings *s, uint8_t *out)
{
    for (int j = 0; j < 8; j++)
        out[j] = (uint8_t)(expected_version >> (8 * j));
    uint8_t tmp[4 * (META_SETTINGS_WORDS + 1)];
    cluster_settings_encode(s, 0, tmp);
    memcpy(out + 8, tmp, 4 * META_SETTINGS_WORDS);
    return 8 + 4 * META_SETTINGS_WORDS;
}

int cluster_settings_set_decode(const uint8_t *p, size_t n, uint64_t *expected_version, struct meta_settings *s)
{
    if (!p || n != 8 + 4 * META_SETTINGS_WORDS)
        return -1;
    struct rd r = {p, n, 0, 0};
    uint64_t ver = get64(&r);
    uint8_t tmp[4 * (META_SETTINGS_WORDS + 1)];
    memcpy(tmp, p + 8, 4 * META_SETTINGS_WORDS);
    memset(tmp + 4 * META_SETTINGS_WORDS, 0, 4);
    struct rd sr = {tmp, sizeof tmp, 0, 0};
    int mode = 0;
    if (r.bad || settings_decode(&sr, s, &mode) != 0)
        return -1;
    *expected_version = ver;
    return 0;
}

void cluster_status_free(struct cluster_status *st)
{
    for (uint32_t i = 0; st->heard && i < st->nheard; i++) {
        free(st->heard[i].vols);
        free(st->heard[i].doms);
        free(st->heard[i].sections);
        free(st->heard[i].fills);
        free(st->heard[i].progress_vols);
        free(st->heard[i].progress_stores);
        free(st->heard[i].live_objs);
    }
    free(st->heard);
    st->heard = NULL;
}

const char *cluster_fault_reason_name(uint8_t r)
{
    switch (r) {
    case CL_FAULT_NONE: return "none";
    case CL_FAULT_FAILSTOP: return "failstop";
    case CL_FAULT_CORRUPT_OPEN: return "corrupt-open";
    case CL_FAULT_REFUSED: return "refused";
    default: return "?";
    }
}

int cluster_status_parse(const uint8_t *body, size_t len, struct cluster_status *st)
{
    struct rd r = {body, len, 0, 0};
    memset(st, 0, sizeof *st);
    st->self = get32(&r);
    st->mode = get8(&r);
    st->role = get8(&r);
    st->stale = get8(&r);
    st->term = get64(&r);
    st->leader = get32(&r);
    st->commit = get64(&r);
    st->applied = get64(&r);
    st->nheard = get32(&r);
    if (r.bad || st->nheard > 1u << 20 || (size_t)st->nheard * 20 > len)
        return -1;
    st->heard = calloc(st->nheard ? st->nheard : 1, sizeof *st->heard);
    if (!st->heard)
        return -1;
    for (uint32_t i = 0; i < st->nheard && !r.bad; i++) {
        struct cluster_heard *h = &st->heard[i];
        h->id = get32(&r);
        h->ago_ms = get64(&r);
        h->incarnation = get64(&r);
        h->flags = get8(&r);
        h->core_dropped = get8(&r);
        h->read_barrier = get8(&r);
        h->opening = get8(&r);
        h->failstop = get8(&r);
        h->fill_pct = get8(&r);
        h->state_free = get64(&r);
        h->nvols = get32(&r);
        if (r.bad || h->nvols > CLUSTER_REPORT_VOLS)
            break;
        h->vols = calloc(h->nvols ? h->nvols : 1, sizeof *h->vols);
        if (!h->vols)
            break;
        for (uint32_t j = 0; j < h->nvols; j++) {
            struct cluster_vol_report *v = &h->vols[j].v;
            v->volume = get32(&r);
            v->role = get8(&r);
            v->health = get8(&r);
            v->fault_reason = get8(&r);
            v->epoch = get64(&r);
            getstr(&r, v->domain, sizeof v->domain);
            v->series_len = get64(&r);
            v->states_len = get64(&r);
            v->fenced_age_ms = get64(&r);
            v->wal_seg = get64(&r);
            v->wal_off = get64(&r);
            v->rid = get64(&r);
            v->open_gen = get64(&r);
            v->open_nonce = get64(&r);
            getbytes(&r, v->store_id, 16);
            h->vols[j].local_fault_s = get64(&r);
        }
        h->ndoms = get32(&r);
        if (r.bad || h->ndoms > CLUSTER_REPORT_DOMS)
            break;
        h->doms = calloc(h->ndoms ? h->ndoms : 1, sizeof *h->doms);
        if (!h->doms)
            break;
        for (uint32_t j = 0; j < h->ndoms; j++) {
            getstr(&r, h->doms[j].name, sizeof h->doms[j].name);
            h->doms[j].state = get8(&r);
        }
        h->nunreach = get32(&r);
        if (h->nunreach > CLUSTER_REPORT_UNREACH)
            r.bad = 1; /* the array holds that many: a longer list is a malformed reply, never read past */
        if (r.bad)
            break;
        for (uint32_t j = 0; j < h->nunreach; j++) {
            h->unreach[j].node = get32(&r);
            h->unreach[j].age_ms = get32(&r);
        }
        h->answered_ms = get64(&r);
        h->lease_left_ms = (int64_t)get64(&r);
        uint32_t slen = get8(&r);
        slen |= (uint32_t)get8(&r) << 8;
        if (r.bad || !need(&r, slen)) {
            r.bad = 1;
            break;
        }
        if (slen > 0) {
            h->sections = malloc((size_t)slen + 1);
            if (!h->sections) {
                r.bad = 1;
                break;
            }
            memcpy(h->sections, r.p + r.off, slen);
            h->sections[slen] = '\0';
            r.off += slen;
        }
        h->nfills = get32(&r);
        if (r.bad || h->nfills > CLUSTER_REPORT_FILLS) {
            r.bad = 1;
            break;
        }
        if (h->nfills) {
            h->fills = calloc(h->nfills, sizeof *h->fills);
            if (!h->fills) {
                r.bad = 1;
                break;
            }
            for (uint32_t j = 0; j < h->nfills; j++) {
                h->fills[j].volume = get32(&r);
                h->fills[j].pos = get32(&r);
                h->fills[j].version = get64(&r);
                h->fills[j].done = get64(&r);
                h->fills[j].total = get64(&r);
                h->fills[j].whole = get8(&r);
            }
        }
        h->nlive_objs = get32(&r);
        if (r.bad || h->nlive_objs > CLUSTER_REPORT_LIVE_VOLS) {
            r.bad = 1;
            break;
        }
        if (h->nlive_objs) {
            h->live_objs = calloc(h->nlive_objs, sizeof *h->live_objs);
            if (!h->live_objs) {
                r.bad = 1;
                break;
            }
            for (uint32_t j = 0; j < h->nlive_objs && !r.bad; j++) {
                struct cluster_live_objs_report *lo = &h->live_objs[j];
                lo->volume = get32(&r);
                lo->epoch = get64(&r);
                lo->stripe_version = get64(&r);
                lo->overflow = get8(&r);
                lo->nsv = get32(&r);
                if (r.bad || lo->overflow > 1 || lo->nsv > META_LIVE_SV_MAX) {
                    r.bad = 1;
                    break;
                }
                for (uint32_t k = 0; k < lo->nsv; k++) {
                    lo->sv[k].stripe_version = get64(&r);
                    lo->sv[k].count = get64(&r);
                }
            }
        }
    }
    st->users_caught_up = r.bad ? 0 : get8(&r);
    st->ntr = r.bad ? 0 : get32(&r);
    if (st->ntr > sizeof st->tr / sizeof st->tr[0])
        r.bad = 1;
    for (uint32_t i = 0; i < st->ntr && !r.bad; i++)
        st->tr[i] = get64(&r);
    if (!r.bad)
        getstr(&r, st->moves, sizeof st->moves);
    if (!r.bad)
        getstr(&r, st->links, sizeof st->links);
    st->wall_ms = r.bad ? 0 : get64(&r);
    uint32_t il = r.bad ? 0 : get32(&r);
    if (r.bad || !need(&r, il)) {
        cluster_status_free(st);
        return -1;
    }
    st->image = body + r.off;
    st->image_len = il;
    r.off += il;
    /* Optional appended progress block (R14, r14-progress; D23): strict bounds & exact-length check. */
    if (r.off < r.len) {
        uint32_t pmagic = get32(&r);
        uint8_t pver = get8(&r);
        uint32_t pn = get32(&r);
        if (r.bad || pmagic != 0x50524f47u || pver != 1u || pn > st->nheard) {
            cluster_status_free(st);
            return -1;
        }
        uint8_t *seen = st->nheard ? calloc(st->nheard, 1) : NULL;
        if (st->nheard && !seen) {
            cluster_status_free(st);
            return -1;
        }
        for (uint32_t i = 0; i < pn && !r.bad; i++) {
            uint32_t mid = get32(&r);
            uint32_t nv = get32(&r);
            if (r.bad || nv > CREPORT_PROGRESS_VOLS_MAX || (size_t)nv * 58u > r.len - r.off) {
                r.bad = 1;
                break;
            }
            struct creport_vol_progress *vols = nv ? calloc(nv, sizeof *vols) : NULL;
            if (nv && !vols) {
                r.bad = 1;
                break;
            }
            for (uint32_t j = 0; j < nv && !r.bad; j++) {
                vols[j].volume = get32(&r);
                vols[j].role = get8(&r);
                vols[j].stalled = get8(&r);
                vols[j].bytes_done = get64(&r);
                vols[j].bytes_total = get64(&r);
                vols[j].started_ms = get64(&r);
                vols[j].last_progress_ms = get64(&r);
                vols[j].settle_keys_waiting = get32(&r);
                vols[j].settle_oldest_wait_s = get64(&r);
                vols[j].young_scrub_age_s = get64(&r);
                if (vols[j].role > CREPORT_REBUILD_FILL || vols[j].stalled > 1)
                    r.bad = 1;
            }
            uint32_t ns = r.bad ? 0 : get32(&r);
            if (r.bad || ns > CREPORT_PROGRESS_STORES_MAX || (size_t)ns * 20u > r.len - r.off) {
                free(vols);
                r.bad = 1;
                break;
            }
            struct creport_store_progress *stores = ns ? calloc(ns, sizeof *stores) : NULL;
            if (ns && !stores) {
                free(vols);
                r.bad = 1;
                break;
            }
            for (uint32_t j = 0; j < ns && !r.bad; j++) {
                stores[j].store = get32(&r);
                stores[j].scrub_age_s = get64(&r);
                stores[j].drain_bytes_left = get64(&r);
            }
            if (r.bad) {
                free(vols);
                free(stores);
                break;
            }
            struct cluster_heard *dst = NULL;
            uint32_t dst_idx = 0;
            for (uint32_t k = 0; k < st->nheard; k++) {
                if (st->heard[k].id == mid) {
                    dst = &st->heard[k];
                    dst_idx = k;
                    break;
                }
            }
            if (!dst || seen[dst_idx]) {
                free(vols);
                free(stores);
                r.bad = 1;
                break;
            }
            seen[dst_idx] = 1;
            dst->nprogress_vols = nv;
            dst->progress_vols = vols;
            dst->nprogress_stores = ns;
            dst->progress_stores = stores;
        }
        free(seen);
        if (r.bad || r.off != r.len) {
            cluster_status_free(st);
            return -1;
        }
    }
    return 0;
}

int cluster_read_secret(const char *path, uint8_t *out, size_t cap, size_t *len, char *err, size_t errn)
{
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) {
        snprintf(err, errn, "cannot open the secret file %s: %s", path, strerror(errno));
        if (fd >= 0)
            close(fd);
        return -1;
    }
    if (!S_ISREG(st.st_mode) || (st.st_mode & 077)) {
        snprintf(err, errn, "the secret file %s is %s: refused (chmod 600 %s; `tsdb cluster secret FILE` makes one)",
                 path, S_ISREG(st.st_mode) ? "open to its group or to others" : "not a regular file", path);
        close(fd);
        return -1;
    }
    FILE *f = fdopen(fd, "rb");
    if (!f) {
        snprintf(err, errn, "cannot open the secret file %s: %s", path, strerror(errno));
        close(fd);
        return -1;
    }
    size_t n = fread(out, 1, cap, f);
    int bad = ferror(f), more = fgetc(f) != EOF;
    fclose(f);
    if (bad) {
        snprintf(err, errn, "cannot read the secret file %s", path);
        return -1;
    }
    if (more) {
        snprintf(err, errn, "the secret file %s is longer than %zu bytes", path, cap);
        return -1;
    }
    if (n && out[n - 1] == '\n')
        n--;
    if (n && out[n - 1] == '\r')
        n--;
    if (n < CLUSTER_SECRET_MIN) {
        snprintf(err, errn, "the secret in %s has %zu bytes; it needs %d at least", path, n, CLUSTER_SECRET_MIN);
        return -1;
    }
    *len = n;
    return 0;
}

int cluster_make_secret(const char *path, char *err, size_t errn)
{
    uint8_t raw[32];
    char text[2 * sizeof raw + 2];
    if (tsdb_random(raw, sizeof raw) != 0) {
        snprintf(err, errn, "no random bytes: %s", strerror(errno));
        return -1;
    }
    for (size_t i = 0; i < sizeof raw; i++)
        sprintf(text + 2 * i, "%02x", raw[i]);
    explicit_bzero(raw, sizeof raw);
    text[2 * sizeof raw] = '\n';
    size_t n = 2 * sizeof raw + 1;
    int fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) {
        snprintf(err, errn, "cannot make %s: %s", path, strerror(errno));
        return -1;
    }
    int ok = fchmod(fd, 0600) == 0 && write(fd, text, n) == (ssize_t)n && fsync(fd) == 0;
    int e = errno;
    explicit_bzero(text, sizeof text);
    if (close(fd) != 0 && ok) {
        ok = 0;
        e = errno;
    }
    if (!ok) {
        unlink(path);
        snprintf(err, errn, "cannot write %s: %s", path, strerror(e));
        return -1;
    }
    char dir[4096];
    snprintf(dir, sizeof dir, "%s", path);
    char *slash = strrchr(dir, '/');
    if (slash)
        *(slash == dir ? slash + 1 : slash) = 0;
    else
        snprintf(dir, sizeof dir, ".");
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0 || fsync(dfd) != 0) {
        snprintf(err, errn, "cannot sync the directory of %s: %s", path, strerror(errno));
        if (dfd >= 0)
            close(dfd);
        return -1;
    }
    close(dfd);
    return 0;
}

/* ---- the CLI's side: one blocking request */

/* write_all and read_all leave errno as the cause: ETIMEDOUT when the deadline passed, ECONNRESET for an end of file
 * (the peer closed the link), else the call's own (the admin client's message names it: a slow server and a closed
 * link look alike without it). */
static int write_all(int fd, const uint8_t *p, size_t n, int64_t deadline_ms)
{
    while (n) {
        struct pollfd pf = {fd, POLLOUT, 0};
        int64_t left = deadline_ms - (int64_t)(iso_now_ns() / MS);
        if (left <= 0) {
            errno = ETIMEDOUT;
            return -1;
        }
        int pr = poll(&pf, 1, (int)left);
        if (pr == 0) {
            errno = ETIMEDOUT;
            return -1;
        }
        if (pr < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        ssize_t w = write(fd, p, n);
        if (w < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
            continue;
        if (w <= 0)
            return -1;
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

static int read_all(int fd, uint8_t *p, size_t n, int64_t deadline_ms)
{
    while (n) {
        struct pollfd pf = {fd, POLLIN, 0};
        int64_t left = deadline_ms - (int64_t)(iso_now_ns() / MS);
        if (left <= 0) {
            errno = ETIMEDOUT;
            return -1;
        }
        int pr = poll(&pf, 1, (int)left);
        if (pr == 0) {
            errno = ETIMEDOUT;
            return -1;
        }
        if (pr < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        ssize_t got = read(fd, p, n);
        if (got < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
            continue;
        if (got == 0)
            errno = ECONNRESET;
        if (got <= 0)
            return -1;
        p += got;
        n -= (size_t)got;
    }
    return 0;
}

static _Atomic(tsdb_tls_ctx *) g_admin_tls;

void cluster_set_admin_tls(struct tsdb_tls_ctx *cli_ctx)
{
    atomic_store_explicit(&g_admin_tls, cli_ctx, memory_order_release);
}

static int admin_rem_ms(int64_t deadline_ms)
{
    int64_t now = (int64_t)(iso_now_ns() / MS);
    if (now >= deadline_ms)
        return 0;
    int64_t rem = deadline_ms - now;
    return rem > INT32_MAX ? INT32_MAX : (int)rem;
}

/* One frame: its type and payload (malloc'ed). Valid frames are >= 5 bytes (u32 len >= 1 plus u8 type), so a
 * malformed peer sending only 4 bytes with len == 0 or > FRAME_MAX hits deadline/EOF instead of EPROTO. 0 or -1. */
static int read_frame(int fd, tsdb_tls_conn *tc, int64_t deadline_ms, uint8_t *type, uint8_t **payload, size_t *len)
{
    uint8_t h[5];
    if (tc ? tsdb_tls_nb_read_all(tc, fd, h, 5, admin_rem_ms(deadline_ms), NULL) != 0
           : read_all(fd, h, 5, deadline_ms) != 0)
        return -1;
    uint32_t n = le32(h);
    if (n == 0 || n > FRAME_MAX) {
        errno = EPROTO;
        return -1;
    }
    uint8_t *p = malloc(n);
    if (!p)
        return -1;
    if (tc ? tsdb_tls_nb_read_all(tc, fd, p, n - 1, admin_rem_ms(deadline_ms), NULL) != 0
           : read_all(fd, p, n - 1, deadline_ms) != 0) {
        free(p);
        return -1;
    }
    *type = h[4];
    *payload = p;
    *len = n - 1;
    return 0;
}

static int parse_hello_reject(const uint8_t *p, size_t n, uint8_t *ver, struct tsdb_compat_triple *triple,
                              char *build, size_t bsz)
{
    if (n < 4 + 1 + 12 + 2 || le32(p) != CL_MAGIC)
        return -1;
    *ver = p[4];
    if (*ver < 12)
        return -1;
    triple->disk = le32(p + 5);
    triple->meta = le32(p + 9);
    triple->peer = le32(p + 13);
    size_t bl = (size_t)p[17] | ((size_t)p[18] << 8);
    int len_ok = (*ver == 12) ? (n == 19 + bl) : (n >= 19 + bl);
    if (bl > TSDB_COMPAT_BUILD_MAX || !len_ok || !tsdb_compat_build_valid(p + 19, bl))
        return -1;
    if (build && bsz > 0) {
        size_t copy = bl < bsz - 1 ? bl : bsz - 1;
        memcpy(build, p + 19, copy);
        build[copy] = '\0';
    }
    return 0;
}

int cluster_admin(const char *addr, const uint8_t *secret, size_t secret_len, int op, const void *req,
                  size_t req_len, int timeout_ms, int *rc, uint8_t **reply, size_t *reply_len, char *err,
                  size_t errn)
{
    int64_t deadline = (int64_t)(iso_now_ns() / MS) + (timeout_ms > 0 ? timeout_ms : 0);
    int fd = dial_deadline(addr, deadline);
    if (fd < 0) {
        snprintf(err, errn, "cannot connect to %s: %s", addr, strerror(errno));
        return -1;
    }
    tsdb_tls_conn *tc = NULL;
    tsdb_tls_ctx *tctx = atomic_load_explicit(&g_admin_tls, memory_order_acquire);
    if (tctx) {
        char thost[META_ADDR_MAX];
        tsdb_tls_extract_host(addr, thost, sizeof thost);
        tc = tsdb_tls_client_conn_new(tctx, thost);
        if (!tc || tsdb_tls_nb_handshake(tc, fd, admin_rem_ms(deadline), NULL) != 0) {
            int saved_errno = errno;
            char terr[256] = "";
            if (!tc || saved_errno == EPROTO)
                tsdb_tls_last_error(terr, sizeof terr);
            snprintf(err, errn, "TLS handshake with %s failed: %s", addr,
                     terr[0] ? terr : strerror(saved_errno ? saved_errno : EPROTO));
            tsdb_tls_conn_free(tc);
            close(fd);
            return -1;
        }
    }
    struct buf b = {0};
    uint8_t nc[32], m[32], want[32], kout[32], kin[32], tr[HS_TR_MAX], *p = NULL;
    uint64_t seq_in = 0, seq_out = 0;
    uint8_t type;
    size_t n, trlen;
    int ret = -1;
    tsdb_random(nc, sizeof nc);
    uint8_t zero[16] = {0};
    frame_begin(&b, F_HELLO);
    put32(&b, CL_MAGIC);
    put8(&b, CL_VERSION);
    put32(&b, 0);
    put(&b, zero, 16);
    put(&b, zero, 16); /* no identity: not a server */
    put(&b, nc, 32);
    putstr(&b, "");
    put8(&b, PL_KIND_META);
    put32(&b, TSDB_COMPAT_DISK);
    put32(&b, TSDB_COMPAT_META);
    put32(&b, TSDB_COMPAT_PEER);
    {
        size_t bl = tsdb_compat_build_len(TSDB_BUILD_VERSION);
        put8(&b, (uint8_t)bl);
        put8(&b, (uint8_t)(bl >> 8));
        put(&b, TSDB_BUILD_VERSION, bl);
    }
    frame_end(&b);
    trlen = b.len - 5;
    memcpy(tr, b.p + 5, trlen);
    if ((tc ? tsdb_tls_nb_write_all(tc, fd, b.p, b.len, admin_rem_ms(deadline), NULL) : write_all(fd, b.p, b.len, deadline)) != 0 ||
        read_frame(fd, tc, deadline, &type, &p, &n) != 0) {
        snprintf(err, errn, "%s did not answer as a tsdbd cluster peer port (%s)", addr, strerror(errno));
        goto out;
    }
    if (type == F_HELLO_REJECT) {
        uint8_t pver = 0;
        struct tsdb_compat_triple pt = {0};
        char pbuild[TSDB_COMPAT_BUILD_MAX + 1] = "";
        if (parse_hello_reject(p, n, &pver, &pt, pbuild, sizeof pbuild) == 0) {
            snprintf(err, errn,
                     "compat mismatch with %s: server has compat %" PRIu32 " %" PRIu32 " %" PRIu32
                     " (cluster version %u, build %s), this client has compat %" PRIu32 " %" PRIu32 " %" PRIu32
                     " (cluster version %u, build %s)",
                     addr, pt.disk, pt.meta, pt.peer, (unsigned)pver, pbuild[0] ? pbuild : "?", TSDB_COMPAT_DISK,
                     TSDB_COMPAT_META, TSDB_COMPAT_PEER, (unsigned)CL_VERSION, TSDB_BUILD_VERSION);
            ret = -2;
            goto out;
        }
    }
    /* HELLO_ACK: id, uuid, identity, nonce, then the MAC over the transcript so far */
    if (type != F_HELLO_ACK || n != 4 + 16 + 16 + 32 + 32) {
        snprintf(err, errn, "%s is not a cluster peer port with this secret", addr);
        goto out;
    }
    memcpy(tr + trlen, p, n - 32);
    trlen += n - 32;
    hs_mac(secret, secret_len, "tsdb-cluster-s", tr, trlen, want);
    if (!tsdb_ct_equal(p + n - 32, want, 32)) {
        snprintf(err, errn, "%s is not a cluster peer port with this secret", addr);
        goto out;
    }
    memcpy(tr + trlen, p + n - 32, 32);
    trlen += 32;
    free(p);
    p = NULL;
    hs_mac(secret, secret_len, "tsdb-cluster-c", tr, trlen, m);
    hs_mac(secret, secret_len, "tsdb-cluster-k>", tr, trlen, kout);
    hs_mac(secret, secret_len, "tsdb-cluster-k<", tr, trlen, kin);
    frame_begin(&b, F_AUTH);
    put(&b, m, 32);
    frame_end(&b);
    uint32_t reqid = 1;
    struct buf a = {0};
    frame_begin(&a, F_ADMIN);
    put8(&a, (uint8_t)op);
    put32(&a, reqid);
    put(&a, req, req_len);
    frame_end(&a);
    put_tagged(&b, kout, &seq_out, a.p, a.len);
    int wr = tc ? tsdb_tls_nb_write_all(tc, fd, b.p, b.len, admin_rem_ms(deadline), NULL) : write_all(fd, b.p, b.len, deadline);
    buf_free(&a);
    if (wr) {
        snprintf(err, errn, "%s closed the connection (a wrong secret?): %s", addr, strerror(errno));
        goto out;
    }
    for (;;) {
        if (read_frame(fd, tc, deadline, &type, &p, &n) != 0) {
            snprintf(err, errn, "no answer from %s within %d ms (a wrong secret closes the connection): %s", addr,
                     timeout_ms, strerror(errno));
            goto out;
        }
        uint8_t t[TAG];
        if (n < TAG) {
            snprintf(err, errn, "a frame from %s is too short", addr);
            goto out;
        }
        frame_tag_tp(kin, seq_in++, type, p, n - TAG, t);
        if (!tsdb_ct_equal(t, p + n - TAG, TAG)) {
            snprintf(err, errn, "a frame from %s does not authenticate", addr);
            goto out;
        }
        n -= TAG;
        if (type == F_ADMIN_REPLY) {
            struct rd q = {p, n, 0, 0};
            uint32_t id = get32(&q);
            int32_t res = (int32_t)get32(&q);
            if (q.bad) {
                snprintf(err, errn, "a reply from %s does not decode", addr);
                goto out;
            }
            if (id == reqid) {
                *rc = res;
                *reply_len = n - q.off;
                *reply = malloc(*reply_len ? *reply_len : 1);
                if (!*reply)
                    goto out;
                memcpy(*reply, p + q.off, *reply_len);
                ret = 0;
                goto out;
            }
        }
        free(p); /* a heartbeat answer or the like: not ours */
        p = NULL;
    }
out:
    free(p);
    buf_free(&b);
    tsdb_tls_conn_free(tc);
    close(fd);
    explicit_bzero(kin, sizeof kin);
    explicit_bzero(kout, sizeof kout);
    return ret;
}

/* ------------------------------------------------------------------ the server: state */

enum { CS_CONNECTING, CS_TLS_HS, CS_HELLO_SENT, CS_WAIT_HELLO, CS_WAIT_AUTH, CS_READY };

struct conn {
    int fd, state, out, dead;
    tsdb_tls_conn *tls;
    uint64_t serial, opened_ns;
    uint32_t id;      /* the remote node id (0: the CLI, or a server in no cluster) */
    uint32_t want_id; /* dialed to reach this node id (0: dialed by address) */
    char peer[META_ADDR_MAX];
    uint8_t ident[16]; /* the remote server's identity, as its HELLO or HELLO_ACK claimed it */
    uint8_t nc[32];
    uint8_t tr[HS_TR_MAX]; /* the handshake's transcript (hs_mac) */
    size_t trlen;
    uint8_t kin[32], kout[32]; /* the link's keys, from AUTH on */
    uint64_t seq_in, seq_out;
    struct buf rb, wb, q; /* q: frames queued before AUTH (untagged; tagged as they move to wb) */
    int handoff;          /* a data link's HELLO passed the checks: conn_read hands the socket to peerlink */
    uint8_t kind;         /* and its kind (PL_KIND_*): the peerlink it goes to */
    int watch_served;     /* it watches this server */
    int watch_ours;       /* this server's watch stream */
    int join;             /* NODE_ADD: 1 a PROBE sent, 2 a JOIN sent, not yet answered */
    uint64_t join_cli;
    uint32_t join_reqid, join_id;
};

struct ring_e {
    uint64_t index, term;
    uint8_t type;
    uint32_t len;
    uint8_t *data;
};

struct heard {
    uint32_t id;
    uint64_t ns, inc, applied;
    uint64_t stop_at; /* C.stopped_ns when `ns` was set: the stops of this thread since are not the member's silence */
    char addr[META_ADDR_MAX], peer[META_ADDR_MAX]; /* as the member's heartbeat advertises them */
    uint64_t moved_ns; /* when the leader last proposed these addresses for the record */
    /* the heartbeat's sections (item 1) */
    int have_flags;
    uint8_t flags, core_dropped, read_barrier;
    uint64_t state_free;
    uint64_t bad_ns; /* since when its flags say it is not voter_ok or its core was dropped; 0: well */
    uint64_t flags_ns; /* when the leader last proposed these flags for the record */
    uint32_t nvols, ndoms;
    struct cluster_vol_status *vols;
    struct cluster_dom_report *doms;
    uint32_t nunreach;
    struct cluster_unreach unreach[CLUSTER_REPORT_UNREACH];
    uint64_t send_ns;     /* HBS_LEASE of its last heartbeat: its clock when it sent it (0: none) */
    uint64_t answered_ns; /* the Raft leader: when it last granted it a lease (its own clock; 0: never) */
    uint32_t nisr;        /* HBS_ISR of its last heartbeat: the ISR changes the volumes it leads ask for */
    struct cluster_isr_req isr[CLUSTER_REPORT_ISR];
    int have_stores;       /* HBS_STORES in its last heartbeat (R8): */
    uint32_t chunk_stores; /* its chunk stores that are UP (an EC volume's stripe group is picked among those with 1+) */
    /* R9: HBS_NODE extensions (D5, D17; filled by r9-hb) and HBS_FILL (D10, D11) */
    uint8_t opening;  /* 1 while the member is still running its first volume opens */
    uint8_t failstop; /* 1 sent once in a last-gasp beat before fail-stop exit */
    uint8_t fill_pct; /* 0..100 data-dir fill percentage (0xff: unknown) */
    uint32_t nfills;
    struct cluster_fill_report *fills;
    /* R10 (D26, D28): HBS_LIVE_OBJS per-led-volume live EC object counts per stripe_version */
    uint32_t nlive_objs;
    struct cluster_live_objs_report *live_objs;
    /* R14: custom registered heartbeat sections decoded via server/creport.h */
    struct creport_heard_secs ext;
};

struct addr_e {
    uint32_t id;
    char peer[META_ADDR_MAX];
    uint64_t last_dial;
};

/* an entry this server proposed: an admin op's reply, or a member's state */
struct pend {
    uint64_t conn; /* 0: no reply */
    uint32_t reqid, member;
    uint64_t index, term;
    uint64_t join; /* a NODE_ADD's MEMBER_ADD: the link to the new server, which gets JOIN once it applied */
    uint32_t volume; /* a VOLUME_ADD: its number + 1, the reply's body once committed (0: none) */
    struct upend *user; /* a USER_PUT or USER_DEL (malloc'ed; NULL: none) */
    int is_out;      /* 1 for an automatic MEMBER_STATE OUT proposal (fires CP_OUT_PROPOSED on commit) */
    int is_settings; /* 1 for a CLUSTER_OP_SETTINGS proposal (formats applied version or STALE message) */
    char *text;      /* optional reply text sent on rc == 0 (malloc'ed; NULL: empty body; r9-ops) */
};

/* A user op's pending reply (S2-1): once applied it waits in C.uwait until every member reported an applied index at
 * or above it, or wait_ms passed (design-ha-modes.md :916) */
struct upend {
    char name[META_USER_NAME_MAX];
    uint32_t uid; /* a USER_DEL's: the dropped user's, read before it was proposed */
    uint32_t wait_ms;
};
struct uwait {
    uint64_t conn;
    uint32_t reqid, uid;
    uint64_t index, deadline;
};


/* ------------------------------------------------------------------ the disk worker's jobs */
#define DW_Q 8
enum { DJ_SYNC = 1, DJ_SNAP, DJ_COPY };
struct djob {
    int kind;
    uint64_t gen;
    raft_log_sync sync; /* DJ_SYNC: the descriptors a prepare handed out */
    uint8_t *img;       /* DJ_SNAP: the image, handed back in the result */
    size_t len;
    uint64_t index, term, rgen; /* rgen: DJ_COPY, the restore generation of the image */
    raft_config cfg;
    int fail_dirsync;
};
struct dres {
    int kind;
    uint64_t gen;
    int rc, err; /* DJ_SYNC: rc != 0 failed; DJ_SNAP: write_durable's result (-2: the directory sync failed) */
    uint64_t index, term, rgen;
    uint8_t *img;
    size_t len;
    raft_config cfg;
};
static struct {
    char dir[4096], metadir[1040], logdir[1060], nodefile[1060], snapfile[1060], identfile[1060], pendfile[1060];
    char copyfile[1060], retiredfile[1060];
    uint64_t pend_index; /* the install image kept in pendfile (keep_install), 0 for none */
    char adv[META_ADDR_MAX], padv[META_ADDR_MAX], rack[META_RACK_MAX], feed[META_FEED_MAX], bmc[META_BMC_MAX];
    int witness, no_vote, rb_off;
    int retired;        /* the state directory holds `retired`: this identity's core was dropped (§5.6) */
    int core_dropped;   /* the core was dropped in this run, or a log fault ended the voter role (voter_ok 0) */
    int copy_stale;     /* the sm is the persisted copy of an earlier run: no watch stream has confirmed it yet */
    int copy_dirty;     /* the watch stream moved sm since the copy file was written */
    uint64_t copy_next; /* not before this time (ns) */
    int copy_out;       /* a DJ_COPY job is on the disk worker */
    uint64_t copy_applied, copy_gen; /* what the copy file holds (applied index, restore generation): never written lower */
    struct meta_state cpy; /* a voter's persisted copy that is ahead of what its core has applied since the restart, or
                            * the state a member served before core_boot started its core */
    int cpy_on;
    int fail_copy_dirsync, fail_pend_dirsync;
    int img_shared; /* an image this run saw (an install) says shared mode: a learner's own state is empty until then */
    uint64_t free_min;  /* bytes the state directory must have free for voter_ok */
    unsigned nk_vols, nk_doms; /* TSDB_CLUSTER_TEST report knobs: what the heartbeat's sections carry in tests */
    struct cluster_vol_report k_vols[4];
    struct cluster_dom_report k_doms[4];
    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t secret_len;
    int lfd, stop_pipe[2];
    tsdb_tls_ctx *peer_tls_srv, *peer_tls_cli;
    pthread_t th;
    int running;
    union { atomic_int stop; uint64_t stop_word_; };
    union { atomic_int claim_bad; uint64_t claim_bad_word_; }; /* cluster_set_claim_ok(0) */
    int loop_gated;       /* cfg.loop_gated */
    int mutant;           /* TSDB_CLUSTER_MUTANT (tests only): enum cl_mutant */

    int have_node;
    uint8_t ident[16]; /* this server's own identity (meta/IDENT), made at its first start, never changed */
    uint8_t uuid[16];
    uint32_t id;
    uint64_t incarnation;
    char seeds[1024];

    struct meta_state sm; /* the applied state: the core's, or the watch stream's */
    raft *r;
    raft_log *log;
    int role;
    uint64_t leader_since, leader_seen, notmember_since;
    int probe_at_start; /* booted from its files at start and no leader seen since: watch at once (watch_duty) */
    uint8_t *snap; /* the image the core's log was last compacted to (sent as SNAPSHOT) */
    size_t snaplen;
    uint64_t snap_index;
    struct meta_state wsm; /* a core server's probe: the state a watch stream shows while it knows no leader */
    int wsm_on;

    struct ring_e ring[RING];
    uint64_t ring_first, ring_last; /* indexes held; 0 when none */
    uint64_t ring_bytes, ring_max;  /* the bytes of the entries held; their bound (RING_BYTES, test knob ring_bytes) */
    int ring_said;                  /* the bound dropped an entry once in this run (logged once) */

    struct conn **conns;
    size_t nconns, capconns;
    uint64_t next_serial;
    struct heard *heard;
    size_t nheard, capheard;
    struct addr_e *addrs;
    size_t naddrs, capaddrs;
    struct pend *pend;
    size_t npend, cappend;

    int init_pending;
    uint64_t init_conn;
    uint32_t init_reqid;
    struct meta_settings init_set;
    int init_mode;
    uint32_t reserved_id;
    uint64_t pend_join; /* set around propose() by a NODE_ADD: the new server's link (struct pend) */
    uint32_t pend_volume; /* set around propose() by a VOLUME_ADD: its number + 1 (struct pend) */
    struct upend *pend_user; /* set around propose() by a USER_PUT or USER_DEL (struct pend owns it after) */
    char *pend_text;         /* set around propose() by cl_propose_reply (struct pend owns it after) */
    int pend_settings;       /* set around propose() by admin_settings_set (struct pend owns it after) */
    struct uwait *uwait;     /* applied user ops waiting for the members (users_duty) */
    size_t nuwait, capuwait;
    uint32_t *div_acked;     /* shared volumes acked in the current leader term's META_DOM_ROLLED_BACK episode */
    size_t ndiv_acked, div_acked_cap;
    uint64_t div_acked_term;
    uint64_t users_floor;    /* a Raft leader's commit index heard in this run (cluster_users_caught_up); 0: none */
    uint64_t uw_n, uw_max;   /* the users' count and highest version last pushed to the users watch */
    uint64_t uw_at;          /* the applied index whose users the watch has taken (the barrier waits for it) */
    uint64_t uw_rgen;        /* the restore generation of the copy at uw_at */
    uint64_t uw_seen;        /* C.sm.applied at the last users_push (the loop pushes when it moved) */
    int uw_said;
    uint64_t out_at, out_rgen; /* the newest state handed out (hand_out): its applied index and restore generation */
    int out_any, out_held;     /* something was handed out; the state is being held now (said once per rebuild) */

    uint64_t hb_ns; /* when the last heartbeat was sent (cluster_beat_now) */
    uint64_t next_hb, next_manage, next_duty, watch_conn, watch_next_try;
    int balance_armed, balance_override, balance_was_rebuilding, balance_cap_logged;
    uint64_t balance_sig, balance_override_term;
    unsigned watch_rot;
    uint32_t hint_leader;
    uint64_t hint_term, hint_commit;
    uint64_t core_e;     /* the core's election_min_ns and max_clock_drift_ppm, as booted (core_lease_until) */
    uint32_t core_drift;
    uint64_t watch_behind_since; /* when the watch stream first stayed behind hint_commit; 0: it does not */

    /* TSDB_CLUSTER_TEST (tests only): snap_every=N, snap_retain=N, seg_bytes=N, fail_snap_dirsync=1 (every snapshot's
     * directory fsync fails; =2: only while <state-dir>/faildirsync exists, test_cluster exitthreads),
     * hold_install_ms=N (installs dropped until N ms after the first arrived: a slow one), ring_bytes=N (the watch
     * ring's byte bound, C.ring_max) */
    uint64_t snap_every, snap_retain, seg_bytes;
    int fail_snap_dirsync;
    uint64_t hold_install_ns, hold_from;

    /* The disk worker (M11, item 2): the fdatasyncs of a log sync round and the durable write of a snapshot run on
     * their own thread, so a disk that stalls leaves the heartbeats, the watch streams and the Raft messages alone.
     * The core thread prepares a round (descriptors), the worker syncs, the core thread hears the result through
     * dw_pipe and tells the core. dw_gen: results of an older generation (the core was stopped or restored since)
     * are dropped. */
    pthread_t dw_th;
    int dw_on, dw_stop, dw_busy, dw_pipe[2];
    pthread_mutex_t dw_mu;
    pthread_cond_t dw_cv, dw_idle;
    struct djob dw_q[DW_Q];
    size_t dw_nq;
    struct dres dw_r[DW_Q];
    size_t dw_nr;
    uint64_t dw_gen;
    int sync_again;      /* core thread: the core asked for a sync while one was out; run another when it returns */
    uint64_t sync_since; /* core thread: when the sync round now outstanding was handed to the worker; 0: none */
    int snap_out;        /* core thread: a snapshot write is outstanding */
    uint64_t stall_ns, xfer_for, xfer_next; /* a leader whose sync is outstanding this long hands leadership on */
    uint64_t stopped_ns; /* cluster thread: the time it did not run (loop_check; heard_at, leader_settled) */
    uint64_t loop_due;   /* cluster thread: when it is due to run on (its poll's deadline, else its last check) */
    uint64_t leader_stop_at; /* C.stopped_ns when leader_since was set */
    int hold_opens;      /* TSDB_CLUSTER_TEST hold_opens_file=1: no REPLICA_OPEN proposed while <state-dir>/holdopens is */
    int hold_isr;        /* TSDB_CLUSTER_TEST hold_isr_file=1: no ISR_CHANGE proposed while <state-dir>/holdisr is */
    int isr_replay;      /* TSDB_CLUSTER_TEST isr_replay=1: every ISR request proposed once is proposed again, with its
                          * old basis, after the record moved past it (a late duplicate: the apply must refuse it) */
    char holdisrfile[1100];
    int drop_fence;      /* TSDB_CLUSTER_TEST drop_fence_file=1: while <state-dir>/dropfence is, a FENCE received is dropped
                          * and a volume led here is passed on as led here whatever epoch the record moves to (test_cluster
                          * oneway: an old leader that hears nothing of its deposition, but still heartbeats and gets
                          * leases) */
    char dropfencefile[1100];
    int vol_trace;       /* TSDB_CLUSTER_TEST vol_trace=1: <state-dir>/voltrace, a line per changed volume (cmove_trace) */
    char voltracefile[1100];
    int drop_hb;         /* TSDB_CLUSTER_TEST drop_hb_file=1: while <state-dir>/drophb is, a heartbeat received from the node
                          * it names (a decimal id) is dropped unanswered (test_cluster balancehb: a one-way cut of one
                          * member's heartbeats from the Raft leader, its data links untouched) */
    char drophbfile[1100];
    int lose_ready;      /* TSDB_CLUSTER_TEST lose_ready_file=1: while <state-dir>/loseready is, a READY received is dropped
                          * and a timed-out transfer's CANCEL is not sent (both lost on the link: test_cluster
                          * transferstale, a volume leader holding a READY its Raft leader no longer knows) */
    char losereadyfile[1100];
    unsigned long long hold_grant_ms; /* TSDB_CLUSTER_TEST hold_grant_ms=N: the Raft leader proposes a transfer's grant
                                       * (one with a target) N ms after it decided it (test_cluster transfergrant: a grant
                                       * whose commit comes past PROMO_MOVE_NS, as on a slow Raft quorum) */
    int hold_reply;      /* TSDB_CLUSTER_TEST hold_reply_file=1: while <state-dir>/holdreply is, a copy of each FENCE_REPLY sent
                          * is kept; while <state-dir>/replayreply is, the copies are sent again every round (test_cluster
                          * oneway2: a late answer to an earlier fence of the volume must not count for the promotion now) */
    char holdreplyfile[1100], replayreplyfile[1100];
    int volcmd_file;     /* TSDB_CLUSTER_TEST volcmd_file=1: the Raft leader sends the VOLCMDs that <state-dir>/volcmd lists
                          * ("TO KIND VOLUME EPOCH NODE ARG" per line) and removes the file once every one went out
                          * (test_cluster volcmd: the frame, its self-delivery and repld's routing, until R4's tracks send) */
    char volcmdfile[1100];
    int setop_file;      /* TSDB_CLUSTER_TEST setop_file=1: the Raft leader proposes <state-dir>/setop (cset.c) */
    char setopfile[1100];
    int hb_opening_file;  /* TSDB_CLUSTER_TEST hb_opening_file=1: HBS_NODE.opening=1 while <state-dir>/hbopening exists */
    char hbopeningfile[1100];
    int hb_failstop_file; /* TSDB_CLUSTER_TEST hb_failstop_file=1: HBS_NODE.failstop=1 while <state-dir>/hbfailstop exists */
    char hbfailstopfile[1100];
    int node_hold_file;    /* TSDB_CLUSTER_TEST node_hold_file=1: leader proposes NODE_HOLD lines in <state-dir>/nodehold */
    char nodeholdfile[1100];
    int stripe_whole_file; /* TSDB_CLUSTER_TEST stripe_whole_file=1: leader proposes STRIPE_WHOLE lines in <state-dir>/stripewhole */
    char stripewholefile[1100];
    int live_objs_test; /* TSDB_CLUSTER_TEST live_objs_test=1: publish test HBS_LIVE_OBJS entries and self-check cl_heard_live_objs */
    int versions_mixed_file; /* TSDB_CLUSTER_TEST versions_mixed_file=1: cluster_versions_mixed() returns 1 while <state-dir>/versionsmixed exists */
    int no_hbs_clock;        /* TSDB_CLUSTER_TEST no_hbs_clock=1: disable HBS_CLOCK registration & clock ack echo */
    int clock_delay_file;    /* TSDB_CLUSTER_TEST clock_delay_file=1: sleep 200 ms in on_hb while <state-dir>/clockdelay exists */
    char clockdelayfile[1100];
    struct {
        uint64_t send_mono_ns;
        uint64_t seq;
    } clock_sent[8];
    unsigned clock_sent_idx;
    int stall_file;      /* TSDB_CLUSTER_TEST sync_stall_file=1: the worker holds a sync while <state-dir>/stall exists */
    char stallfile[1100];
    char holdopensfile[1100];
    int hold_raft;       /* TSDB_CLUSTER_TEST hold_raft_file=1: the Raft core is neither ticked nor given a message while
                          * <state-dir>/holdraft exists (heartbeats go on: test_cluster users widens a catch-up with it);
                          * 2: nor does it take an entry (a held leader sends one it took, so the others go on hearing
                          * a leader and hold no election) */
    char holdraftfile[1100];
    int hold_term;       /* TSDB_CLUSTER_TEST hold_term_file=1: drop entry-bearing AppendEntries from a new leader before
                          * its first commit of the term while <state-dir>/holdterm exists (test_cluster userlease) */
    char holdtermfile[1100];
    int hold_apply;      /* TSDB_CLUSTER_TEST hold_apply_file=1: the entries the core hands out to apply are kept, not
                          * applied, while <state-dir>/holdapply exists (the log goes on: test_cluster forcestale makes
                          * a new Raft leader whose state machine is behind its log with it) */
    char holdapplyfile[1100];
    raft_entry *held;    /* hold_apply: the batch kept, data copied (held_data), applied once the file is gone */
    unsigned nheld;
    uint8_t **held_data;
    int hold_copy;       /* TSDB_CLUSTER_TEST hold_copy_file=1: no new metadata copy is published while <state-dir>/holdcopy
                          * exists (test_cluster fwddepose: an entry node's copy names a leader deposed since) */
    char holdcopyfile[1100];
    int hold_recs;       /* TSDB_CLUSTER_TEST hold_recs_file=1: no volume record is pushed to the volume manager while
                          * <state-dir>/holdrecs exists (test_cluster lateappend: a message of a new epoch reaches a
                          * driver before the record of that epoch) */
    char holdrecsfile[1100];
    char faildirsyncfile[1100]; /* fail_snap_dirsync=2 */
    int stall_loop;      /* TSDB_CLUSTER_TEST stall_loop_file=1: the cluster thread's loop stalls while <state-dir>/stallloop
                          * exists (test_cluster copycaught: cluster_copy_caught_up read on another thread) */
    char stallloopfile[1100];
    int copy_probe;      /* TSDB_CLUSTER_TEST copy_probe=1: a thread of its own writes <state-dir>/copyprobe every 20 ms:
                          * cluster_copy_caught_up and the published copy's erasure-coded volumes (copy_probe_main) */
    pthread_t copy_probe_th;
    uint64_t copy_lag_ns; /* TSDB_CLUSTER_TEST copy_lag_ms=N: the main loop publishes no copy for N ms after a push to the
                           * volume manager (test_cluster removereplica: the manager judges a removal by a copy at least as
                           * new as the push, which vol_watch_duty publishes first) */
    uint64_t pushed_ns;
    int hold_users;      /* TSDB_CLUSTER_TEST hold_users_file=1: the users watch is given nothing while
                          * <state-dir>/holdusers exists (test_cluster forward: an owner whose users lag the entry's) */
    char holdusersfile[1100];
    int users_probe;     /* TSDB_CLUSTER_TEST users_probe=1: a users watch that writes <state-dir>/userswatch, and drops a
                          * user named probe-drop through cluster_user_propose from another thread (test_cluster users) */
    int push_every_apply; /* TSDB_CLUSTER_TEST push_every_apply=1: the users watch is given the copy at every loop pass
                           * that applied something, as while a read barrier waits (test_cluster userreplay: a held
                           * older list would otherwise go out only if a heartbeat fell inside the replay), and the
                           * volume manager its records (voterreplay, for the same reason) */
    int ul_tick_stale;   /* TSDB_CLUSTER_TEST ul_tick_stale=1: the 100 ms duty does not move cluster_user_propose's address
                          * once it names a leader; only a role change does (test_cluster userlease: a new leader that
                          * sent its own users' change to the deposed one would do so every time, not in a 100 ms window) */
    unsigned sync_delay_ms; /* TSDB_CLUSTER_TEST sync_delay_ms=N: the worker waits N ms before each sync round */
    unsigned copy_hold;  /* TSDB_CLUSTER_TEST copy_hold=N: cc_hold_main holds a snapshot across N more */
    unsigned copy_noleader; /* TSDB_CLUSTER_TEST copy_noleader=V (test_cluster route): the copy shows volume V with no
                             * leader (R3 never leaves a record without one), so routing answers NO_OWNER for it */
    atomic_uint copy_drive; /* nonzero while cc_hold_main wants the Raft leader to publish more snapshots */
    pthread_t copy_hold_th;
    int fail_file;       /* TSDB_CLUSTER_TEST fail_sync_file=1: a sync fails with EIO while <state-dir>/failsync exists */
    char failfile[1100];
    int fill_pct_override; /* TSDB_CLUSTER_TEST fill_pct=N (-1: real statvfs) */
    int fill_pct_file;     /* TSDB_CLUSTER_TEST fill_pct_file=1: live fill_pct from <state-dir>/fillpct */
    char fillpctfile[1100];
    int nogasp;            /* TSDB_CLUSTER_TEST nogasp=1: planted mutant skipping fail-stop last-gasp beat */
    pthread_t fill_th;     /* dedicated background thread polling statvfs(C.dir) once/s (off cluster loop) */
    int fill_th_on;
    union { atomic_int gasp_req; uint64_t gasp_req_word_; };   /* 1 when cluster_failstop_beat asked for an immediate failstop beat */
    int gasp_done;         /* protected by g_gasp_mu */
    int in_failstop;       /* cluster thread is sending its last-gasp beat inside fail_stop() */
    uint64_t gasp_wait_ns, gasp_wait_deadline;
    uint32_t gasp_wait_lead;

    struct buf fb; /* the frame being built; never held across a call that builds another */
    raft_entry ents[RAFT_WIRE_MAX_ENTRIES];
    struct {
        uint32_t id;
        char peer[META_ADDR_MAX];
        uint64_t last_ns;
    } compat_rl[64];
    size_t ncompat_rl;
} C;

static pthread_mutex_t g_gasp_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_gasp_cv;
static pthread_once_t g_gasp_once = PTHREAD_ONCE_INIT;
static int g_gasp_running;

static pthread_mutex_t g_fill_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_fill_cv;
static pthread_once_t g_fill_once = PTHREAD_ONCE_INIT;
static int g_fill_stop;

static void fill_cv_init(void)
{
#ifndef __APPLE__
    pthread_condattr_t a;
    pthread_condattr_init(&a);
    pthread_condattr_setclock(&a, CLOCK_MONOTONIC);
    pthread_cond_init(&g_fill_cv, &a);
    pthread_condattr_destroy(&a);
#else
    pthread_cond_init(&g_fill_cv, NULL);
#endif
}

static void gasp_cv_init(void)
{
#ifndef __APPLE__
    pthread_condattr_t a;
    pthread_condattr_init(&a);
    pthread_condattr_setclock(&a, CLOCK_MONOTONIC);
    pthread_cond_init(&g_gasp_cv, &a);
    pthread_condattr_destroy(&a);
#else
    pthread_cond_init(&g_gasp_cv, NULL);
#endif
}

static void gasp_finish(void)
{
    C.gasp_wait_ns = 0;
    C.gasp_wait_deadline = 0;
    C.gasp_wait_lead = 0;
    pthread_mutex_lock(&g_gasp_mu);
    C.gasp_done = 1;
    pthread_cond_broadcast(&g_gasp_cv);
    pthread_mutex_unlock(&g_gasp_mu);
}

static uint8_t my_flags(void);
static void fail_stop_gasp(void);
static void fail_stop(const char *fmt, ...) __attribute__((format(printf, 1, 2), noreturn));
static void fail_stop(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    flockfile(stderr);
    fputs("tsdbd: cluster: ", stderr);
    vfprintf(stderr, fmt, ap);
    fputs(": stopping (fail-stop)\n", stderr);
    fflush(stderr);
    funlockfile(stderr);
    va_end(ap);
    fail_stop_gasp();
    _exit(1);
}

static void fail_stop_level(uint32_t need) __attribute__((noreturn));
static void fail_stop_level(uint32_t need)
{
    fprintf(stderr,
            "tsdbd: cluster: this tsdbd (level %u, build %s) is older than the cluster's version %" PRIu32
            ": install a build that runs %" PRIu32 "\n",
            (unsigned)META_LEVEL, CLUSTER_SELF_BUILD, need, need);
    fflush(stderr);
    fail_stop_gasp();
    _exit(1);
}

static void say(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void say(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    flockfile(stderr);
    fputs("tsdbd: cluster: ", stderr);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    funlockfile(stderr);
    va_end(ap);
}

/* how long ago `t` was: times are taken at different moments of a round, so a later one may lie past `now` */
static uint64_t since(uint64_t now, uint64_t t) { return now > t ? now - t : 0; }

static const struct meta_settings *settings(void)
{
    static struct meta_settings def;
    if (C.sm.initialised)
        return &C.sm.set;
    meta_settings_default(&def);
    return &def;
}

/* ------------------------------------------------------------------ files */

static int fsync_dir(const char *d)
{
    int fd = open(d, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    int rc = fsync(fd);
    close(fd);
    return rc;
}

/* The names in directory d are on the disk before this start relies on them (ondisk.h; `what` for its planted bug). */
static int settle_dir(const char *d, const char *what)
{
    int fd = open(d, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    int rc = ondisk_dir(fd, what);
    close(fd);
    return rc;
}

/* tmp, fsync, rename, directory fsync. 0; -1 when nothing was renamed; -2 when the new name is in place and the
 * directory fsync failed: the caller must stop (a later fsync on another descriptor does not report that error) */
static int write_durable(const char *path, const void *data, size_t len)
{
    char tmp[1100];
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    unlink(tmp);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0)
        return -1;
    if (fchmod(fd, 0600) != 0) {
        close(fd);
        unlink(tmp);
        return -1;
    }
    const uint8_t *p = data;
    size_t n = len;
    while (n) {
        ssize_t w = write(fd, p, n);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0) {
            close(fd);
            unlink(tmp);
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    if (fsync(fd) != 0) {
        close(fd);
        unlink(tmp);
        return -1;
    }
    close(fd);
    if (rename(tmp, path) != 0) {
        unlink(tmp);
        return -1;
    }
    return fsync_dir(C.metadir) == 0 ? 0 : -2;
}

static void hex16(const uint8_t *u, char *out)
{
    for (int i = 0; i < 16; i++)
        sprintf(out + 2 * i, "%02x", u[i]);
}

static int unhex16(const char *s, uint8_t *u)
{
    if (strlen(s) != 32)
        return -1;
    for (int i = 0; i < 16; i++) {
        unsigned v;
        if (sscanf(s + 2 * i, "%2x", &v) != 1)
            return -1;
        u[i] = (uint8_t)v;
    }
    return 0;
}

int cluster_peek_node(const char *state_dir, uint8_t uuid_out[16], uint32_t *id_out)
{
    if (!state_dir || !*state_dir)
        return 0;
    char path[1200];
    if (snprintf(path, sizeof path, "%s/NODE", state_dir) >= (int)sizeof path)
        return 0;
    FILE *f = fopen(path, "r");
    if (!f)
        return 0;
    char line[1200];
    uint8_t u[16] = {0};
    uint32_t nid = 0;
    int got = 0;
    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\n")] = 0;
        if (!strncmp(line, "cluster=", 8) && unhex16(line + 8, u) == 0)
            got |= 1;
        else if (!strncmp(line, "node=", 5) && (nid = (uint32_t)strtoul(line + 5, NULL, 10)) != 0)
            got |= 2;
    }
    fclose(f);
    if ((got & 3) != 3)
        return 0;
    if (uuid_out)
        memcpy(uuid_out, u, 16);
    if (id_out)
        *id_out = nid;
    return 1;
}

#define NODE_FILE_VERSION 1u
#define RAFT_SEG_VERSION_EXPECT 2u
#define RAFT_HARD_VERSION_EXPECT 1u

enum cl_mutant {
    CLM_NONE = 0,
    CLM_LEASEANYVOTER = 1,
    CLM_NODRIFT = 2,
    CLM_STAMPIGNORED = 3,
    CLM_NOQUORUM = 4,
    CLM_NOCORECLOCK = 5,
    CLM_NOPROMOTEWAIT = 6,
    CLM_SHRINKNOCOND = 7, /* an ISR request is proposed on the record's current epoch and ISR version, not its own basis */
    CLM_SNAPFREEHELD = 8,
    CLM_ROLESSWAP = 9,
    CLM_SELFONE = 10,
    CLM_MOVEDPEERADDR = 11,
    CLM_KINDALL = 12,
    CLM_CCNOWAIT = 13,  /* cc_swap drops the old snapshot at once, readers taking a reference or not */
    CLM_CCONESLOT = 14, /* cc_swap waits until the current parity's counter is 0: one counter for every reader, which
                         * continuous readers never leave at 0 (the cluster thread starves) */
    CLM_OWNERSELF = 15, /* cluster_vol_owner says 1 (elsewhere) for a leader that is this server */
    CLM_DROPNOTCOMMITTED = 16, /* a user op is answered OK when proposed, before it commits */
    CLM_CAUGHTUPEARLY = 17,    /* cluster_users_caught_up says 1 from the start */
    CLM_FLOORNOAPPLIED = 18,   /* cluster_users_caught_up says 1 once a floor is known, before the copy applied it */
    CLM_LEASESTALE = 19,   /* a node that reports itself the writer of a volume another leads still gets a lease */
    CLM_UPWAITS = 20,      /* a new Raft leader proposes a restarted member up only after node_timeout */
    CLM_CUTSHRINKS = 21,  /* a leader cut from its replicas shrinks the ISR to itself instead of stepping aside */
    CLM_PROBELATE = 22,   /* a core restarted from its files watches only after NOLEADER_PROBE_NS without a leader */
    CLM_PROBEINIT = 23,   /* a watched state below the core's own log end (the INIT entry replayed) may drop the core */
    CLM_DEPOSEDSTUCK = 24, /* a record's leader deposed by a fence no promotion followed is never taken as resigned */
    CLM_FENCELEASE = 25,   /* an old leader whose fence answer a promotion waits for still gets leases (review R1) */
    CLM_OLDPASS = 26,      /* a promotion goes ahead without the old leader's fence answer or the end of its lease (R3) */
    CLM_MOVEGIVEUP = 27,   /* a move gives up at PROMO_MOVE_NS, and any promotion at PROMO_GIVEUP_NS, though a replica
                            * answered and only the old leader's lease is awaited */
    CLM_ANYEPOCH = 28,     /* a FENCE_REPLY of any epoch counts for the promotion of its volume (review R2) */
    CLM_NOCUTHOLD = 29,    /* a shrink below 2 goes ahead before the member it drops reported the cut (review R13) */
    CLM_FORCEUP = 30,      /* force-leader goes ahead while an ISR member is up (review R6) */
    CLM_PUSHREBUILD = 31,  /* the users watch is given the copy while it is rebuilt (a promotion's core_boot) */
    CLM_HOLDEMPTY = 32,    /* that hold only while the rebuilt copy has no users: an older list goes out (review F6) */
    CLM_SYNCNOLEASE = 33,  /* USER_SYNC answered by a leader without its lease (review F7) */
    CLM_ULADDRTICK = 34,   /* cluster_user_propose's leader address moved only by the 100 ms duty, not at a role change */
    CLM_BOOTEMPTY = 35,    /* core_boot drops the state the member served: STATUS shows an empty image until the core
                            * catches up (test_cluster userpromote) */
    CLM_COPYNODEADLINE = 36, /* cluster_copy_caught_up ignores the deadline of the floor it heard (a stalled loop) */
    CLM_COPYNOFLOOR = 37,    /* cluster_copy_caught_up does not compare the published copy with the floor */
    CLM_NOGASP = 38,         /* cluster_failstop_beat skips sending the fail-stop last-gasp heartbeat (test_cluster failgasp) */
    CLM_FAILSTOPPROMO = 39,  /* promo_step skips promote_safe_ns for a META_DOWN_FAILSTOP old leader (test_cluster failgasp) */
    CLM_SETTINGSANY = 40,    /* admin_settings_set skips D25 init-only whitelist (test_cluster settings) */
    CLM_SETTINGSNOCAS = 41,  /* admin_settings_set skips settings_version CAS (test_cluster settings) */
    CLM_NODEVERSIONSKIP = 42, /* node_check_file skips meta/NODE version= check (test_statever / test_cluster statever) */
    CLM_NOHBLOG = 43,         /* P1: omits HBS_BUILD from heartbeats (test_cluster compat) */
    CLM_DONEBEFOREALL = 44,   /* cbackup writes MANIFEST + commits BACKUP_DONE after first volume (test_cluster backup) */
    CLM_BUMPEARLY = 45,       /* P2: test_bump_rules_mask applies rule bit 0 at cluster version 1 (before finish) */
    CLM_PREPARENOHEARD = 46,  /* cl_raft_quorum_without counts a voter that never answered this leader (test_cluster preparequorum) */
    CLM_STOPSILENCE = 47,     /* the time the cluster loop did not run counts as the members' silence (loopstall) and
                               * as the new leader's time to hear them (leader_settled) */
    CLM_UNHEARDOLD = 48,      /* promo_step keeps p->old in g.reply[] on META_GR_UNHEARD (failoverhb) */
    CLM_PROMOOUTPICK = 49,    /* promo_step treats META_OUT as routable/live alongside UP/DRAINING (failoverhb) */
    CLM_REPORTSMAPPLIED = 50, /* users_enforced_applied reports C.sm.applied even when users_push failed (userstale) */
    CLM_COPYREBUILD = 51,     /* the copy is published while C.sm is rebuilt below it (hand_out; voterreplay) */
    CLM_VOLREBUILD = 52,      /* the volume manager is given the records of such a state (voterreplay) */
    CLM_BOTHREBUILD = 53,     /* both: a running member made a voter deletes a replica the group names (voterreplay) */
    CLM_SILENTLEAD = 54,      /* a leader that is up and does not name its volume is never taken as resigned */
    CLM_OWNFENCE = 55,        /* the Raft leader renews its own lease while a promotion waits for its answer (ownlease) */
    CLM_OWNSTALE = 56,        /* ... and while it reports itself the writer of a volume another leads (staleraft) */
    CLM_OPENSPIN = 57,        /* a leader elected while it is DOWN is replaced at every round, by itself (openspin) */
    CLM_DOWNPASS = 58,        /* promo_step takes DOWN for the end of the old leader's lease (downlease) */
    CLM_LEASENOCAND = 59,     /* no lease for the old leader of a promotion that has nobody to promote (openlease) */
    CLM_NAMEDOPEN = 60,       /* a volume named in a member's report counts as open there (openspin2) */
    CLM_OLDFAULT = 61,        /* a leader is replaced for a failure of its copy that it reported long ago (oldfault) */
    CLM_GRANTGIVEUP = 62,     /* a promotion is given up at PROMO_GIVEUP_NS with its grant in the Raft log (grantlate) */
    CLM_LEASEUNAPPLIED = 63,  /* leases before the Raft leader has applied an entry of its own term (leaseterm) */
    CLM_LEASEANYBEAT = 64,    /* a lease counts for a volume whatever the heartbeat that earned it said (leadlate) */
    CLM_FAULTLEASE = 65,      /* a promotion for a failed copy never waits for the old leader's lease, nor holds one back,
                               * although that one leads the volume again (faultback) */
    CLM_FAULTEARLY = 66,      /* nor does one that a new Raft leader begins, although an earlier one may have given the old
                               * leader a lease after its copy worked again (faultraft) */
    CLM_DAMAGEDOPEN = 70,     /* like CLM_NAMEDOPEN for a volume reported DAMAGED, which the start loads before any open (openspin3) */
    CLM_DEADSHRINK = 71,      /* propose_isr / cut_move act on a dead or unconfirmed leader's ISR shrink (CR-D-32) */
    CLM_FORCEEPOCH = 72       /* promo_step compares forced leader's end with v->isr_commit by position only (CR-5) */
};

static int cl_mutant(void);

static int node_save(void)
{
    char u[33], text[2048];
    hex16(C.uuid, u);
    int n = snprintf(text, sizeof text, "version=%u\ncluster=%s\nnode=%" PRIu32 "\nincarnation=%" PRIu64 "\nseeds=%s\n",
                     NODE_FILE_VERSION, u, C.id, C.incarnation, C.seeds);
    return write_durable(C.nodefile, text, (size_t)n);
}

/* Parse and validate <nodefile> without modifying anything.
 * Returns 1 if loaded (filling non-NULL outputs), 0 if ENOENT, -1 on error/version mismatch (with err). */
static int node_check_file(const char *nodefile, uint8_t uuid_out[16], uint32_t *id_out, uint64_t *inc_out,
                           char *seeds_out, size_t seeds_cap, char *err, size_t errn)
{
    FILE *f = fopen(nodefile, "r");
    if (!f) {
        if (errno == ENOENT)
            return 0;
        snprintf(err, errn, "cannot open %s: %s", nodefile, strerror(errno));
        return -1;
    }
    char line[1200];
    uint8_t u[16] = {0};
    uint32_t nid = 0;
    uint64_t inc = 0;
    char seeds[1024] = "";
    int got = 0;
    int have_ver = 0, bad_ver_syntax = 0;
    uint64_t ver = 0;
    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\n")] = 0;
        if (!strncmp(line, "version=", 8)) {
            const char *vp = line + 8;
            if (have_ver) {
                bad_ver_syntax = 1;
            } else if (*vp >= '0' && *vp <= '9') {
                char *end = NULL;
                errno = 0;
                unsigned long long v = strtoull(vp, &end, 10);
                if (errno == 0 && end && *end == '\0') {
                    ver = (uint64_t)v;
                    have_ver = 1;
                } else {
                    bad_ver_syntax = 1;
                }
            } else {
                bad_ver_syntax = 1;
            }
        } else if (!strncmp(line, "cluster=", 8) && unhex16(line + 8, u) == 0)
            got |= 1;
        else if (!strncmp(line, "node=", 5) && (nid = (uint32_t)strtoul(line + 5, NULL, 10)) != 0)
            got |= 2;
        else if (!strncmp(line, "incarnation=", 12)) {
            inc = strtoull(line + 12, NULL, 10);
            got |= 4;
        } else if (!strncmp(line, "seeds=", 6))
            snprintf(seeds, sizeof seeds, "%.1000s", line + 6);
    }
    int bad = ferror(f);
    fclose(f);
    int skip_ver = 0;
#ifdef TSDB_TEST_HOOKS
    skip_ver = (cl_mutant() == CLM_NODEVERSIONSKIP);
#endif
    if (!skip_ver) {
        if (have_ver && !bad_ver_syntax && ver != NODE_FILE_VERSION) {
            snprintf(err, errn, "%s: meta/NODE: version %" PRIu64 ", this build reads %u — " STATEVER_WINDOW_MSG,
                     nodefile, ver, NODE_FILE_VERSION);
            return -1;
        }
        if (!have_ver && !bad_ver_syntax && !bad && got == 7) {
            snprintf(err, errn,
                     "%s: meta/NODE: missing version, this build reads %u (written before 0.11.0?) — "
                     STATEVER_WINDOW_MSG,
                     nodefile, NODE_FILE_VERSION);
            return -1;
        }
    }
    if (bad || bad_ver_syntax || got != 7) {
        snprintf(err, errn, "%s is damaged (it needs cluster=, node= and incarnation=)", nodefile);
        return -1;
    }
    if (uuid_out)
        memcpy(uuid_out, u, 16);
    if (id_out)
        *id_out = nid;
    if (inc_out)
        *inc_out = inc;
    if (seeds_out && seeds_cap > 0)
        snprintf(seeds_out, seeds_cap, "%s", seeds);
    return 1;
}

/* 1: loaded, 0: none, -1: damaged or version mismatch (err says how) */
static int node_load(char *err, size_t errn)
{
    return node_check_file(C.nodefile, C.uuid, &C.id, &C.incarnation, C.seeds, sizeof C.seeds, err, errn);
}

/* meta/IDENT: this server's identity, made once. A server whose meta/ is gone is a new server (the member record of
 * the old one keeps refusing it, claim_ok). 0, or -1 with err. */
static int ident_load(char *err, size_t errn)
{
    FILE *f = fopen(C.identfile, "r");
    if (f) {
        char line[128] = "";
        int ok = fgets(line, sizeof line, f) != NULL && !strncmp(line, "ident=", 6);
        int bad = ferror(f);
        fclose(f);
        line[strcspn(line, "\n")] = 0;
        if (bad || !ok || unhex16(line + 6, C.ident) != 0 || zero16(C.ident)) {
            snprintf(err, errn, "%s is damaged (it needs ident=<32 hex digits>)", C.identfile);
            return -1;
        }
        return 0;
    }
    if (errno != ENOENT) {
        snprintf(err, errn, "cannot open %s: %s", C.identfile, strerror(errno));
        return -1;
    }
    do
        tsdb_random(C.ident, sizeof C.ident);
    while (zero16(C.ident));
    char u[33], text[64];
    hex16(C.ident, u);
    int n = snprintf(text, sizeof text, "ident=%s\n", u);
    if (write_durable(C.identfile, text, (size_t)n) != 0) {
        snprintf(err, errn, "cannot write %s: %s", C.identfile, strerror(errno));
        return -1;
    }
    return 0;
}

static void test_knobs(void)
{
    C.snap_every = SNAP_EVERY;
    C.ring_max = RING_BYTES;
    C.free_min = FREE_MIN_DEFAULT;
    C.stall_ns = SYNC_STALL_NS;
    C.fill_pct_override = -1;
#ifdef TSDB_TEST_HOOKS
    const char *t = getenv("TSDB_CLUSTER_TEST");
    for (const char *p = t; p && *p;) {
        unsigned long long v = 0;
        unsigned a = 0, b = 0, c = 0, ep = 0;
        char dn[META_DOMAIN_MAX] = "";
        if (sscanf(p, "claim_ok=%llu", &v) == 1)
            atomic_store(&C.claim_bad, v == 0);
        else if (sscanf(p, "free_min=%llu", &v) == 1)
            C.free_min = v;
        else if (sscanf(p, "vol=%u/%u/%u/%u/%63[^,]", &a, &b, &c, &ep, dn) >= 4 && C.nk_vols < 4) {
            /* volume/role/health/epoch/domain: a volume this server reports as owning */
            struct cluster_vol_report *v2 = &C.k_vols[C.nk_vols++];
            v2->volume = a;
            v2->role = (uint8_t)b;
            v2->health = (uint8_t)c;
            v2->epoch = ep;
            snprintf(v2->domain, sizeof v2->domain, "%s", dn);
        } else if (sscanf(p, "dom=%63[^/]/%u", dn, &a) == 2 && C.nk_doms < 4) {
            snprintf(C.k_doms[C.nk_doms].name, META_DOMAIN_MAX, "%s", dn);
            C.k_doms[C.nk_doms++].state = (uint8_t)a;
        } else if (sscanf(p, "snap_every=%llu", &v) == 1 && v)
            C.snap_every = v;
        else if (sscanf(p, "ring_bytes=%llu", &v) == 1 && v)
            C.ring_max = v;
        else if (sscanf(p, "snap_retain=%llu", &v) == 1)
            C.snap_retain = v;
        else if (sscanf(p, "seg_bytes=%llu", &v) == 1)
            C.seg_bytes = v;
        else if (sscanf(p, "fail_snap_dirsync=%llu", &v) == 1)
            C.fail_snap_dirsync = v > 2 ? 1 : (int)v;
        else if (sscanf(p, "fail_copy_dirsync=%llu", &v) == 1)
            C.fail_copy_dirsync = v != 0;
        else if (sscanf(p, "fail_pend_dirsync=%llu", &v) == 1)
            C.fail_pend_dirsync = v != 0;
        else if (sscanf(p, "hold_opens_file=%llu", &v) == 1)
            C.hold_opens = v != 0;
        else if (sscanf(p, "hold_raft_file=%llu", &v) == 1)
            C.hold_raft = (int)v;
        else if (sscanf(p, "hold_term_file=%llu", &v) == 1)
            C.hold_term = v != 0;
        else if (sscanf(p, "hold_apply_file=%llu", &v) == 1)
            C.hold_apply = v != 0;
        else if (sscanf(p, "hold_copy_file=%llu", &v) == 1)
            C.hold_copy = v != 0;
        else if (sscanf(p, "hold_recs_file=%llu", &v) == 1)
            C.hold_recs = v != 0;
        else if (sscanf(p, "copy_lag_ms=%llu", &v) == 1)
            C.copy_lag_ns = v * MS;
        else if (sscanf(p, "stall_loop_file=%llu", &v) == 1)
            C.stall_loop = v != 0;
        else if (sscanf(p, "copy_probe=%llu", &v) == 1)
            C.copy_probe = v != 0;
        else if (sscanf(p, "hold_users_file=%llu", &v) == 1)
            C.hold_users = v != 0;
        else if (sscanf(p, "push_every_apply=%llu", &v) == 1)
            C.push_every_apply = v != 0;
        else if (sscanf(p, "ul_tick_stale=%llu", &v) == 1)
            C.ul_tick_stale = v != 0;
        else if (sscanf(p, "users_probe=%llu", &v) == 1)
            C.users_probe = v != 0;
        else if (sscanf(p, "hold_isr_file=%llu", &v) == 1)
            C.hold_isr = v != 0;
        else if (sscanf(p, "drop_fence_file=%llu", &v) == 1)
            C.drop_fence = v != 0;
        else if (sscanf(p, "vol_trace=%llu", &v) == 1)
            C.vol_trace = v != 0;
        else if (sscanf(p, "drop_hb_file=%llu", &v) == 1)
            C.drop_hb = v != 0;
        else if (sscanf(p, "hold_grant_ms=%llu", &v) == 1)
            C.hold_grant_ms = v;
        else if (sscanf(p, "lose_ready_file=%llu", &v) == 1)
            C.lose_ready = v != 0;
        else if (sscanf(p, "hold_reply_file=%llu", &v) == 1)
            C.hold_reply = v != 0;
        else if (sscanf(p, "volcmd_file=%llu", &v) == 1)
            C.volcmd_file = v != 0;
        else if (sscanf(p, "setop_file=%llu", &v) == 1)
            C.setop_file = v != 0;
        else if (sscanf(p, "hb_opening_file=%llu", &v) == 1)
            C.hb_opening_file = v != 0;
        else if (sscanf(p, "hb_failstop_file=%llu", &v) == 1)
            C.hb_failstop_file = v != 0;
        else if (sscanf(p, "node_hold_file=%llu", &v) == 1)
            C.node_hold_file = v != 0;
        else if (sscanf(p, "stripe_whole_file=%llu", &v) == 1)
            C.stripe_whole_file = v != 0;
        else if (sscanf(p, "isr_replay=%llu", &v) == 1)
            C.isr_replay = v != 0;
        else if (sscanf(p, "sync_stall_file=%llu", &v) == 1)
            C.stall_file = v != 0;
        else if (sscanf(p, "sync_delay_ms=%llu", &v) == 1)
            C.sync_delay_ms = (unsigned)v;
        else if (sscanf(p, "fail_sync_file=%llu", &v) == 1)
            C.fail_file = v != 0;
        else if (sscanf(p, "stall_ms=%llu", &v) == 1 && v)
            C.stall_ns = v * 1000000ull;
        else if (sscanf(p, "hold_install_ms=%llu", &v) == 1)
            C.hold_install_ns = v * 1000000ull;
        else if (sscanf(p, "copy_hold=%llu", &v) == 1)
            C.copy_hold = (unsigned)v;
        else if (sscanf(p, "copy_noleader=%llu", &v) == 1)
            C.copy_noleader = (unsigned)v;
        else if (sscanf(p, "fill_pct=%llu", &v) == 1 && (v <= 100 || v == 255))
            C.fill_pct_override = (int)v;
        else if (sscanf(p, "fill_pct_file=%llu", &v) == 1)
            C.fill_pct_file = v != 0;
        else if (sscanf(p, "nogasp=%llu", &v) == 1)
            C.nogasp = v != 0;
        else if (sscanf(p, "live_objs_test=%llu", &v) == 1)
            C.live_objs_test = v != 0;
        else if (sscanf(p, "versions_mixed_file=%llu", &v) == 1)
            C.versions_mixed_file = v != 0;
        else if (sscanf(p, "no_hbs_clock=%llu", &v) == 1)
            C.no_hbs_clock = v != 0;
        else if (sscanf(p, "clock_delay_file=%llu", &v) == 1)
            C.clock_delay_file = v != 0;
        p = strchr(p, ',');
        if (p)
            p++;
    }
#endif
}

static int exists(const char *p)
{
    struct stat st;
    return stat(p, &st) == 0;
}

/* ------------------------------------------------------------------ connections */

static struct conn *conn_new(int fd, int out)
{
    if (C.nconns == C.capconns) {
        size_t cap = C.capconns ? C.capconns * 2 : 16;
        struct conn **p = realloc(C.conns, cap * sizeof *p);
        if (!p)
            oom();
        C.conns = p;
        C.capconns = cap;
    }
    struct conn *c = calloc(1, sizeof *c);
    if (!c)
        oom();
    c->fd = fd;
    c->out = out;
    c->serial = ++C.next_serial;
    c->opened_ns = iso_now_ns();
    c->state = out ? CS_CONNECTING : (C.peer_tls_srv ? CS_TLS_HS : CS_WAIT_HELLO);
    if (!out && C.peer_tls_srv) {
        c->tls = tsdb_tls_conn_new(C.peer_tls_srv);
        if (!c->tls)
            c->dead = 1;
    }
    C.conns[C.nconns++] = c;
    return c;
}

static struct conn *conn_by_serial(uint64_t s)
{
    if (!s)
        return NULL;
    for (size_t i = 0; i < C.nconns; i++)
        if (C.conns[i]->serial == s && !C.conns[i]->dead)
            return C.conns[i];
    return NULL;
}

/* the frame in C.fb to `c`: before AUTH into its queue unless `hs` (a handshake frame); after it tagged */
static void conn_send_buf(struct conn *c, const struct buf *f, int hs)
{
    if (c->dead)
        return;
    struct buf *to = hs || c->state == CS_READY ? &c->wb : &c->q;
    if (to->len - to->off + f->len + TAG > WB_MAX) {
        say("the link to node %" PRIu32 " (%s) has %u MiB queued; dropping it", c->id, c->peer, WB_MAX >> 20);
        c->dead = 1;
        return;
    }
    if (!hs && c->state == CS_READY)
        put_tagged(to, c->kout, &c->seq_out, f->p, f->len);
    else
        put(to, f->p, f->len);
}

/* AUTH passed: the link's keys from the transcript, and what was queued goes out tagged */
static void conn_ready(struct conn *c)
{
    const char *kd = c->out ? "tsdb-cluster-k>" : "tsdb-cluster-k<", *ku = c->out ? "tsdb-cluster-k<" : "tsdb-cluster-k>";
    hs_mac(C.secret, C.secret_len, kd, c->tr, c->trlen, c->kout);
    hs_mac(C.secret, C.secret_len, ku, c->tr, c->trlen, c->kin);
    c->state = CS_READY;
    for (size_t off = c->q.off; off + 4 <= c->q.len;) {
        size_t fl = 4 + (size_t)le32(c->q.p + off);
        put_tagged(&c->wb, c->kout, &c->seq_out, c->q.p + off, fl);
        off += fl;
    }
    buf_free(&c->q);
}

static void conn_send(struct conn *c, int hs) { conn_send_buf(c, &C.fb, hs); }

static void addr_learn(uint32_t id, const char *peer)
{
    if (!id || !peer[0])
        return;
    for (size_t i = 0; i < C.naddrs; i++)
        if (C.addrs[i].id == id) {
            snprintf(C.addrs[i].peer, sizeof C.addrs[i].peer, "%s", peer);
            return;
        }
    if (C.naddrs == C.capaddrs) {
        C.capaddrs = C.capaddrs ? C.capaddrs * 2 : 16;
        C.addrs = realloc(C.addrs, C.capaddrs * sizeof *C.addrs);
        if (!C.addrs)
            oom();
    }
    C.addrs[C.naddrs] = (struct addr_e){.id = id};
    snprintf(C.addrs[C.naddrs].peer, sizeof C.addrs[C.naddrs].peer, "%s", peer);
    C.naddrs++;
}

static struct addr_e *addr_entry(uint32_t id)
{
    for (size_t i = 0; i < C.naddrs; i++)
        if (C.addrs[i].id == id)
            return &C.addrs[i];
    return NULL;
}

static const struct meta_state *peer_state(void);

static const char *peer_of(uint32_t id)
{
    const struct meta_state *s = peer_state();
    const struct meta_member *m = meta_member(s, id);
    if (m && m->peer[0]) {
        addr_learn(id, m->peer); /* keeps the dial clock in one place */
        return m->peer;
    }
    if (s != &C.sm) {
        m = meta_member(&C.sm, id);
        if (m && m->peer[0]) {
            addr_learn(id, m->peer);
            return m->peer;
        }
    }
    if (C.wsm_on && s != &C.wsm) {
        m = meta_member(&C.wsm, id);
        if (m && m->peer[0]) {
            addr_learn(id, m->peer);
            return m->peer;
        }
    }
    struct addr_e *a = addr_entry(id);
    return a ? a->peer : NULL;
}

static struct conn *dial_conn(const char *peer, uint32_t want_id)
{
    if (C.nconns >= MAX_CONNS)
        return NULL;
    int fd = dial(peer, 1);
    if (fd < 0)
        return NULL;
    struct conn *c = conn_new(fd, 1);
    c->want_id = want_id;
    snprintf(c->peer, sizeof c->peer, "%s", peer);
    return c;
}

/* A link to node `id`: an authenticated one either way, one being dialed, or a new dial (at most every
 * DIAL_GAP_NS per node). NULL when there is none to be had now (the message is dropped; Raft resends). */
static struct conn *conn_to(uint32_t id)
{
    if (!id || id == C.id)
        return NULL;
    struct conn *pending = NULL;
    for (size_t i = 0; i < C.nconns; i++) {
        struct conn *c = C.conns[i];
        if (c->dead)
            continue;
        if (c->state == CS_READY && c->id == id)
            return c;
        if (c->out && c->want_id == id && !pending)
            pending = c;
    }
    if (pending)
        return pending;
    const char *peer = peer_of(id);
    if (!peer)
        return NULL;
    struct addr_e *a = addr_entry(id);
    uint64_t now = iso_now_ns();
    if (a && a->last_dial && since(now, a->last_dial) < DIAL_GAP_NS)
        return NULL;
    if (a)
        a->last_dial = now;
    return dial_conn(peer, id);
}

/* 1 if there is currently an authenticated (CS_READY), live connection to `id` (or id == C.id); never dials. */
static int peer_conn_ready(uint32_t id)
{
    if (!id)
        return 0;
    if (id == C.id)
        return 1;
    for (size_t i = 0; i < C.nconns; i++) {
        const struct conn *c = C.conns[i];
        if (!c->dead && c->state == CS_READY && c->id == id)
            return 1;
    }
    return 0;
}

static int cl_compat_log_allow(uint32_t id, const char *peer)
{
    const char *p = (peer && peer[0]) ? peer : "";
    uint64_t now = iso_now_ns();
    size_t oldest = 0;
    uint64_t oldest_ns = UINT64_MAX;
    for (size_t i = 0; i < C.ncompat_rl; i++) {
        if (C.compat_rl[i].id == id && strcmp(C.compat_rl[i].peer, p) == 0) {
            if (now >= C.compat_rl[i].last_ns && now - C.compat_rl[i].last_ns < 60ull * 1000000000ull)
                return 0;
            C.compat_rl[i].last_ns = now;
            return 1;
        }
        if (C.compat_rl[i].last_ns < oldest_ns) {
            oldest_ns = C.compat_rl[i].last_ns;
            oldest = i;
        }
    }
    size_t slot = C.ncompat_rl < sizeof C.compat_rl / sizeof C.compat_rl[0] ? C.ncompat_rl++ : oldest;
    C.compat_rl[slot].id = id;
    snprintf(C.compat_rl[slot].peer, sizeof C.compat_rl[slot].peer, "%s", p);
    C.compat_rl[slot].last_ns = now;
    return 1;
}

static void conn_tls_flush(struct conn *c);

static void send_hello_reject(struct conn *c)
{
    frame_begin(&C.fb, F_HELLO_REJECT);
    put32(&C.fb, CL_MAGIC);
    put8(&C.fb, CL_VERSION);
    put32(&C.fb, TSDB_COMPAT_DISK);
    put32(&C.fb, TSDB_COMPAT_META);
    put32(&C.fb, TSDB_COMPAT_PEER);
    size_t bl = tsdb_compat_build_len(CLUSTER_SELF_BUILD);
    put8(&C.fb, (uint8_t)bl);
    put8(&C.fb, (uint8_t)(bl >> 8));
    put(&C.fb, CLUSTER_SELF_BUILD, bl);
    frame_end(&C.fb);
    if (c->tls) {
        if (tsdb_tls_write(c->tls, C.fb.p, C.fb.len) > 0)
            conn_tls_flush(c);
    } else {
        ssize_t w = send(c->fd, C.fb.p, C.fb.len, MSG_DONTWAIT | MSG_NOSIGNAL);
        (void)w;
    }
}

static void send_hello(struct conn *c)
{
    tsdb_random(c->nc, sizeof c->nc);
    uint8_t zero[16] = {0};
    frame_begin(&C.fb, F_HELLO);
    put32(&C.fb, CL_MAGIC);
    put8(&C.fb, CL_VERSION);
    put32(&C.fb, C.have_node ? C.id : 0);
    put(&C.fb, C.have_node ? C.uuid : zero, 16);
    put(&C.fb, C.ident, 16);
    put(&C.fb, c->nc, 32);
    putstr(&C.fb, C.padv);
    put8(&C.fb, PL_KIND_META);
    put32(&C.fb, TSDB_COMPAT_DISK);
    put32(&C.fb, TSDB_COMPAT_META);
    put32(&C.fb, TSDB_COMPAT_PEER);
    {
        size_t bl = tsdb_compat_build_len(CLUSTER_SELF_BUILD);
        put8(&C.fb, (uint8_t)bl);
        put8(&C.fb, (uint8_t)(bl >> 8));
        put(&C.fb, CLUSTER_SELF_BUILD, bl);
    }
    frame_end(&C.fb);
    c->trlen = C.fb.len - 5;
    memcpy(c->tr, C.fb.p + 5, c->trlen);
    conn_send(c, 1);
    c->state = CS_HELLO_SENT;
}

static void admin_reply(uint64_t conn, uint32_t reqid, int32_t rc, const void *body, size_t len)
{
    struct conn *c = conn_by_serial(conn);
    if (!c)
        return;
    struct buf b = {0};
    frame_begin(&b, F_ADMIN_REPLY);
    put32(&b, reqid);
    put32(&b, (uint32_t)rc);
    put(&b, body, len);
    frame_end(&b);
    conn_send_buf(c, &b, 0);
    buf_free(&b);
}

/* ------------------------------------------------------------------ heard, pending */

static struct heard *heard_get(uint32_t id)
{
    for (size_t i = 0; i < C.nheard; i++)
        if (C.heard[i].id == id)
            return &C.heard[i];
    return NULL;
}

/* addr, peer: what the member advertises now (NULL: not said here, keep what was heard) */
/* The cluster thread at time t: a check LOOP_STOP_NS or more past C.loop_due means it did not run meanwhile (a stop of
 * the process, a VM pause, a stall), which C.stopped_ns adds up for heard_at and leader_settled. It runs at every
 * point where the thread goes on: the loop's top, before and right after its poll, and as a heartbeat is recorded, so
 * a stop is counted before anything heard after it (counted later, a heartbeat read at the resume was credited the
 * stop again: a member that died right after it looked alive for as long again; test_cluster loopstall), and a stop in
 * the work half of a pass is not lost to the poll's new deadline. `next`: when it is due again. */
static void loop_check(uint64_t t, uint64_t next)
{
    if (C.loop_due && t > C.loop_due + LOOP_STOP_NS)
        C.stopped_ns += t - C.loop_due;
    C.loop_due = next;
}

static void heard_set(uint32_t id, uint64_t now, uint64_t inc, uint64_t applied, const char *addr, const char *peer)
{
    uint64_t t = iso_now_ns();
    loop_check(t, t);
    struct heard *h = heard_get(id);
    if (!h) {
        if (C.nheard == C.capheard) {
            C.capheard = C.capheard ? C.capheard * 2 : 16;
            C.heard = realloc(C.heard, C.capheard * sizeof *C.heard);
            if (!C.heard)
                oom();
        }
        h = &C.heard[C.nheard++];
        *h = (struct heard){.id = id, .fill_pct = 0xff};
    }
    h->ns = t > now ? t : now; /* after loop_check: a stop between the caller's clock read and t is not silence */
    h->stop_at = C.stopped_ns;
    h->inc = inc;
    h->applied = applied;
    if (addr && peer) {
        snprintf(h->addr, sizeof h->addr, "%s", addr);
        snprintf(h->peer, sizeof h->peer, "%s", peer);
    }
}

static cluster_report_fn g_reporter;
static void *g_reporter_arg;

/* ---- liveness and leases (the header's "Liveness and leases") */
/* Mutants (TSDB_CLUSTER_MUTANT, tests only): enum cl_mutant is defined above beside NODE_FILE_VERSION. */
static int cl_mutant(void)
{
#ifdef TSDB_TEST_HOOKS
    static atomic_int m = -1; /* parsed once; a race parses the same string twice */
    int v = atomic_load_explicit(&m, memory_order_relaxed);
    if (v < 0) {
        const char *e = getenv("TSDB_CLUSTER_MUTANT");
        v = !e                            ? CLM_NONE
            : !strcmp(e, "leaseanyvoter") ? CLM_LEASEANYVOTER
            : !strcmp(e, "nodrift")       ? CLM_NODRIFT
            : !strcmp(e, "stampignored")  ? CLM_STAMPIGNORED
            : !strcmp(e, "noquorum")      ? CLM_NOQUORUM
            : !strcmp(e, "nocoreclock")   ? CLM_NOCORECLOCK
            : !strcmp(e, "nopromotewait") ? CLM_NOPROMOTEWAIT
            : !strcmp(e, "shrinknocond")  ? CLM_SHRINKNOCOND
            : !strcmp(e, "snapfreeheld")  ? CLM_SNAPFREEHELD
            : !strcmp(e, "rolesswap")     ? CLM_ROLESSWAP
            : !strcmp(e, "selfone")       ? CLM_SELFONE
            : !strcmp(e, "ccnowait")      ? CLM_CCNOWAIT
            : !strcmp(e, "cconeslot")     ? CLM_CCONESLOT
            : !strcmp(e, "ownerself")     ? CLM_OWNERSELF
            : !strcmp(e, "movedpeeraddr") ? CLM_MOVEDPEERADDR
            : !strcmp(e, "kindall")       ? CLM_KINDALL
            : !strcmp(e, "dropnotcommitted") ? CLM_DROPNOTCOMMITTED
            : !strcmp(e, "caughtupearly") ? CLM_CAUGHTUPEARLY
            : !strcmp(e, "floornoapplied") ? CLM_FLOORNOAPPLIED
            : !strcmp(e, "leasestale")    ? CLM_LEASESTALE
            : !strcmp(e, "upwaits")       ? CLM_UPWAITS
            : !strcmp(e, "cutshrinks")    ? CLM_CUTSHRINKS
            : !strcmp(e, "probelate")     ? CLM_PROBELATE
            : !strcmp(e, "probeinit")     ? CLM_PROBEINIT
            : !strcmp(e, "deposedstuck")  ? CLM_DEPOSEDSTUCK
            : !strcmp(e, "silentlead")    ? CLM_SILENTLEAD
            : !strcmp(e, "ownfence")      ? CLM_OWNFENCE
            : !strcmp(e, "ownstale")      ? CLM_OWNSTALE
            : !strcmp(e, "openspin")      ? CLM_OPENSPIN
            : !strcmp(e, "downpass")      ? CLM_DOWNPASS
            : !strcmp(e, "leasenocand")   ? CLM_LEASENOCAND
            : !strcmp(e, "namedopen")     ? CLM_NAMEDOPEN
            : !strcmp(e, "damagedopen")   ? CLM_DAMAGEDOPEN
            : !strcmp(e, "oldfault")      ? CLM_OLDFAULT
            : !strcmp(e, "grantgiveup")   ? CLM_GRANTGIVEUP
            : !strcmp(e, "leaseunapplied") ? CLM_LEASEUNAPPLIED
            : !strcmp(e, "leaseanybeat")  ? CLM_LEASEANYBEAT
            : !strcmp(e, "faultlease")    ? CLM_FAULTLEASE
            : !strcmp(e, "faultearly")    ? CLM_FAULTEARLY
            : !strcmp(e, "fencelease")    ? CLM_FENCELEASE
            : !strcmp(e, "oldpass")       ? CLM_OLDPASS
            : !strcmp(e, "movegiveup")    ? CLM_MOVEGIVEUP
            : !strcmp(e, "anyepoch")      ? CLM_ANYEPOCH
            : !strcmp(e, "nocuthold")     ? CLM_NOCUTHOLD
            : !strcmp(e, "forceup")       ? CLM_FORCEUP
            : !strcmp(e, "pushrebuild")   ? CLM_PUSHREBUILD
            : !strcmp(e, "holdempty")     ? CLM_HOLDEMPTY
            : !strcmp(e, "syncnolease")   ? CLM_SYNCNOLEASE
            : !strcmp(e, "uladdrtick")    ? CLM_ULADDRTICK
            : !strcmp(e, "bootempty")     ? CLM_BOOTEMPTY
            : !strcmp(e, "copynodeadline") ? CLM_COPYNODEADLINE
            : !strcmp(e, "copynofloor")   ? CLM_COPYNOFLOOR
            : !strcmp(e, "nogasp")        ? CLM_NOGASP
            : !strcmp(e, "failstoppromo") ? CLM_FAILSTOPPROMO
            : !strcmp(e, "settingsany")   ? CLM_SETTINGSANY
            : !strcmp(e, "settingsnocas") ? CLM_SETTINGSNOCAS
            : !strcmp(e, "nohblog")         ? CLM_NOHBLOG
            : !strcmp(e, "nodeversionskip") ? CLM_NODEVERSIONSKIP
            : !strcmp(e, "donebeforeall")   ? CLM_DONEBEFOREALL
            : !strcmp(e, "bumpearly")       ? CLM_BUMPEARLY
            : !strcmp(e, "preparenoheard")  ? CLM_PREPARENOHEARD
            : !strcmp(e, "stopsilence")     ? CLM_STOPSILENCE
            : !strcmp(e, "unheardold")      ? CLM_UNHEARDOLD
            : !strcmp(e, "promooutpick")    ? CLM_PROMOOUTPICK
            : !strcmp(e, "reportsmapplied") ? CLM_REPORTSMAPPLIED
            : !strcmp(e, "copyrebuild")     ? CLM_COPYREBUILD
            : !strcmp(e, "volrebuild")      ? CLM_VOLREBUILD
            : !strcmp(e, "bothrebuild")     ? CLM_BOTHREBUILD
            : !strcmp(e, "deadshrink")      ? CLM_DEADSHRINK
            : !strcmp(e, "forceepoch")      ? CLM_FORCEEPOCH
                                            : CLM_NONE;
        atomic_store_explicit(&m, v, memory_order_relaxed);
    }
    return v;
#else
    return CLM_NONE;
#endif
}

static int cl_hello_ignore_ver(void)
{
#ifdef TSDB_TEST_HOOKS
    static atomic_int v = -1;
    int r = atomic_load_explicit(&v, memory_order_relaxed);
    if (r < 0) {
        const char *e = getenv("TSDB_PEERLINK_MUTANT");
        r = (e && strcmp(e, "helloignorever") == 0) ? 1 : 0;
        atomic_store_explicit(&v, r, memory_order_relaxed);
    }
    return r;
#else
    return 0;
#endif
}

#ifdef TSDB_TEST_HOOKS
int cl_mutant_donebeforeall(void) { return cl_mutant() == CLM_DONEBEFOREALL; }
#endif

/* the cluster thread's clock (CLOCK_BOOTTIME: a suspend counts), for the stamp and the lease on any thread */
static uint64_t mono_ns(void) { return iso_now_ns(); }

static _Atomic uint64_t g_stamp_ns; /* the serving loop's last stamp (0: never) */
static _Atomic uint64_t g_lease_ns; /* this server's read lease runs until this (mono_ns; 0: none) */
static _Atomic uint64_t g_lease_beat_ns; /* when the newest heartbeat that was given a lease was built (mono_ns) */
static atomic_int g_beat_soon;      /* cluster_beat_soon: send the next heartbeat at the next duty round */
static atomic_int g_beat_now;       /* cluster_beat_now: send it at once (BEAT_NOW_NS after the last one) */
#define BEAT_NOW_NS (20 * MS)       /* a server that begins to lead hundreds of volumes sends 50 heartbeats a second */

void cluster_beat_soon(void) { atomic_store_explicit(&g_beat_soon, 1, memory_order_relaxed); }

const char *cluster_vol_trace_path(void) { return C.vol_trace ? C.voltracefile : NULL; }

void cluster_loop_stamp(void) { atomic_store_explicit(&g_stamp_ns, mono_ns(), memory_order_relaxed); }

static _Atomic uint64_t g_lease_gen; /* + 1 whenever a lease begins after the last one had ended (lease_extend) */

int cluster_lease_valid(void) { return mono_ns() < atomic_load_explicit(&g_lease_ns, memory_order_acquire); }

int cluster_lease_covers(uint64_t beat_ns)
{
    if (!cluster_lease_valid())
        return 0;
    if (cl_mutant() == CLM_LEASEANYBEAT)
        return 1;
    /* loaded after the lease's end: whoever sees the lease of a heartbeat sees that heartbeat (lease_given) */
    return beat_ns && atomic_load_explicit(&g_lease_beat_ns, memory_order_acquire) >= beat_ns;
}

uint64_t cluster_lease_gen(void) { return atomic_load_explicit(&g_lease_gen, memory_order_acquire); }

int cluster_lease_still(uint64_t gen)
{
    uint64_t until = atomic_load_explicit(&g_lease_ns, memory_order_acquire); /* sees the gen of the extension */
    return mono_ns() < until && atomic_load_explicit(&g_lease_gen, memory_order_acquire) == gen;
}

uint64_t cluster_lease_end(uint64_t send_ns, uint32_t lease_ms, uint32_t drift_ppm)
{
    uint64_t l = (uint64_t)lease_ms * MS;
    if (cl_mutant() != CLM_NODRIFT)
        l -= (uint64_t)lease_ms * drift_ppm; /* lease_ms * 1e6 ns * drift_ppm / 1e6 */
    return send_ns + l;
}

uint64_t cluster_lease_safe(uint64_t answer_ns, uint32_t lease_ms, uint32_t drift_ppm)
{
    uint64_t l = (uint64_t)lease_ms * MS;
    if (cl_mutant() != CLM_NODRIFT)
        l += (uint64_t)lease_ms * drift_ppm;
    return answer_ns + l;
}

/* The lease runs to `until` unless it already runs longer (several answers may cross; it never shrinks). */
static void lease_extend(uint64_t until)
{
    uint64_t cur = atomic_load_explicit(&g_lease_ns, memory_order_relaxed);
    while (until > cur) {
        if (cur <= mono_ns()) /* it had ended: a new lease, not the old one continued (a second bump is harmless) */
            atomic_fetch_add_explicit(&g_lease_gen, 1, memory_order_release);
        if (atomic_compare_exchange_weak_explicit(&g_lease_ns, &cur, until, memory_order_release,
                                                  memory_order_relaxed))
            break;
    }
}

/* A heartbeat that this server built at beat_ns was given a lease until `until`. */
static void lease_given(uint64_t beat_ns, uint64_t until)
{
    uint64_t b = atomic_load_explicit(&g_lease_beat_ns, memory_order_relaxed);
    if (beat_ns > b) /* the cluster thread is the only writer */
        atomic_store_explicit(&g_lease_beat_ns, beat_ns, memory_order_release);
    lease_extend(until);
}

/* E(1-d)/(1+d), exactly as raft_new computes the core's lease */
static uint64_t core_lease_ns(uint64_t e, uint64_t d) { return e - e * 2 * d / (1000000 + d); }

/* How long this server, as the Raft leader, holds the core's check-quorum lease (0: not at all). The core answers
 * against the last time it was given, which is from before any stall of this thread (a pause, a long poll), so it is
 * given `now` first and its end is compared with `now` here as well. A core booted before INIT's settings were applied
 * (a joined node: on_raft -> core_boot) took the default drift; its lease is shortened to the cluster's drift_ppm, as
 * if booted with it (the lease starts at the same round either way). */
static uint64_t core_lease_until(uint64_t now)
{
    raft_lease l;
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return 0;
    if (cl_mutant() == CLM_NOQUORUM)
        return UINT64_MAX;
    if (cl_mutant() == CLM_NOCORECLOCK)
        return raft_read_lease(C.r, &l) ? l.lease_until : 0;
    raft_clock(C.r, now);
    if (!raft_read_lease(C.r, &l))
        return 0;
    uint64_t until = l.lease_until, d = settings()->drift_ppm;
    if (until != UINT64_MAX && d > C.core_drift && d < 1000000) {
        uint64_t cut = core_lease_ns(C.core_e, C.core_drift) - core_lease_ns(C.core_e, d);
        until = until > cut ? until - cut : 0;
    }
    return now < until ? until : 0;
}

static int promo_holds_lease(uint32_t node);

/* How long a lease that this Raft leader gives `node` now is covered by its own (0: none is given), the same for the
 * others (on_hb) and for this server (heartbeat). Whether a promotion or a record speaks against it is read from the
 * applied state, so this server must have applied an entry of its own term first: until then a promotion that an earlier
 * Raft leader had committed may still be ahead of it in the log (test_cluster leaseterm), and so may one that this
 * server proposed in an earlier term of its own (promote_duty forgets its promotions with the term). */
static uint64_t lease_to_give(uint32_t node, uint64_t now)
{
    if (promo_holds_lease(node))
        return 0;
    if (C.r && C.sm.applied_term != raft_get_term(C.r) && cl_mutant() != CLM_LEASEUNAPPLIED && cl_mutant() != CLM_NOQUORUM)
        return 0;
    return core_lease_until(now);
}

/* Does the serving loop run? (without the gate: always) */
static int loop_alive(uint64_t now)
{
    if (!C.loop_gated || cl_mutant() == CLM_STAMPIGNORED)
        return 1;
    uint64_t st = atomic_load_explicit(&g_stamp_ns, memory_order_relaxed);
    return st && since(now, st) <= (uint64_t)CLUSTER_LOOP_STALE_MS * MS;
}

void cluster_set_claim_ok(int ok)
{
    atomic_store(&C.claim_bad, !ok);
}

void cluster_set_reporter(cluster_report_fn fn, void *arg)
{
    g_reporter = fn;
    g_reporter_arg = arg;
}

static cluster_vol_watch_fn g_vwatch;
static void *g_vwatch_arg;
static cluster_shared_watch_fn g_shwatch;
static void *g_shwatch_arg;
static uint64_t g_shwatch_applied = UINT64_MAX;
static int g_shwatch_pushed_stale;
static uint64_t g_sh_last_grant_ns[CLUSTER_REPORT_VOLS];
static uint32_t g_sh_last_grant_vol[CLUSTER_REPORT_VOLS];
static uint32_t g_sh_nlast_grant;
static uint64_t g_sh_fault_since_ns[CLUSTER_REPORT_VOLS];
static uint32_t g_sh_fault_vol[CLUSTER_REPORT_VOLS];
static uint32_t g_sh_nfault_vol;
static void (*g_sh_ack_div_fn)(uint32_t vol);
/* where data links go, one peerlink per kind (cluster_set_peerlink_kind; [PL_KIND_META] stays NULL) */
static _Atomic(struct peerlink *) g_pl_a[CLUSTER_PL_KINDS];

static struct peerlink *pl_of_kind(unsigned kind)
{
    if (cl_mutant() == CLM_KINDALL) /* the acceptor takes any kind: to the first peerlink there is */
        for (unsigned k = 1; k < CLUSTER_PL_KINDS; k++)
            if (atomic_load(&g_pl_a[k]))
                return atomic_load(&g_pl_a[k]);
    return kind != PL_KIND_META && kind < CLUSTER_PL_KINDS ? atomic_load(&g_pl_a[kind]) : NULL;
}

int cluster_set_peerlink_kind(int kind, struct peerlink *pl)
{
    if (kind <= PL_KIND_META || kind >= CLUSTER_PL_KINDS)
        return -1;
    atomic_store(&g_pl_a[kind], pl);
    return 0;
}

void cluster_set_peerlink(struct peerlink *pl)
{
    cluster_set_peerlink_kind(PL_KIND_LOG, pl);
    cluster_set_peerlink_kind(PL_KIND_BULK, pl);
    cluster_set_peerlink_kind(PL_KIND_SNAP, pl); /* snapshots (R4 D7): repld.c hands them to rsnap.c */
}

/* ---- the metadata copy as one snapshot (cluster.h "the whole metadata copy")
 * One block per snapshot: the header, the volumes, the members. Readers take a reference without a lock: a reader
 * counts itself in cc_getting[q & 1], q being cc_phase (it checks that cc_phase did not move meanwhile, else it counts
 * itself again under the new parity), loads cc_cur, takes its reference and counts itself out. The cluster thread
 * never waits for readers (a wait for a counter that continuous readers never leave at 0 starved it, and any wait
 * lasts as long as a reader preempted inside its few instructions: test_cluster ccstress, mutant cconeslot). A
 * swapped-out snapshot goes on the retired list with the phase rp of its swap, and its published reference is dropped
 * later (cc_reclaim, every round of the cluster loop) once no reader can still be about to take one:
 * - a reader that loaded it registered at a phase q <= rp (its check of cc_phase came before its load, which came
 *   before the swap);
 * - cc_phase moves from p to p + 1 only while the counter of the parity it moves into, (p + 1) & 1, is 0, so a reader
 *   of phase q is out before the phase reaches q + 2: once the phase is rp + 1, a reader of phase rp - 1 is out, and
 *   once the counter of parity rp & 1 has been 0 after that move, so is every reader of phase rp;
 * so a retired snapshot is dropped when cc_phase >= rp + 2, or at rp + 1 with cc_getting[rp & 1] at 0. Only the
 * cluster thread (and cluster_stop after it, which does wait) swaps, reclaims and moves the phase. The checks of
 * cc_unref are always on: a count below zero or a put of a freed snapshot (poisoned by cc_unref) aborts with a line. */
#define CC_MAGIC 0x43435059u /* "YPCC" */
struct cc_snap {
    struct cluster_copy pub;
    atomic_long refs;       /* the cluster thread's while it is published, and one per reader */
    _Atomic uint32_t magic; /* CC_MAGIC until freed */
    size_t bytes;
    uint64_t sum; /* of the content, for the hold check (copy_hold) */
    struct cc_snap *next; /* on the retired list */
    unsigned long rp;     /* cc_phase when it was swapped out */
};
struct cc_pad_long {
    _Alignas(64) atomic_long v;
};
struct cc_pad_ulong {
    _Alignas(64) atomic_ulong v;
};
struct cc_pad_asnap {
    _Alignas(64) _Atomic(struct cc_snap *) v;
};
struct cc_pad_snap {
    _Alignas(64) struct cc_snap *v;
};
_Static_assert(sizeof(struct cc_pad_long) == 64, "cc_pad_long must occupy a full cache line");
_Static_assert(sizeof(struct cc_pad_ulong) == 64, "cc_pad_ulong must occupy a full cache line");
_Static_assert(sizeof(struct cc_pad_asnap) == 64, "cc_pad_asnap must occupy a full cache line");
_Static_assert(sizeof(struct cc_pad_snap) == 64, "cc_pad_snap must occupy a full cache line");
static struct cc_pad_asnap cc_cur;
static struct cc_pad_ulong cc_phase;
static struct cc_pad_long cc_getting[2];
static struct cc_pad_snap cc_retired; /* swapped out, the published reference still held; the swapping thread's */
static unsigned long cc_nretired, cc_nretired_max;
static atomic_ulong cc_builds; /* snapshots published since the start (the hold check counts them) */

static uint64_t cc_sum(const struct cc_snap *s)
{
    uint64_t h = 1469598103934665603ull;
    const uint8_t *p = (const uint8_t *)(s + 1);
    for (size_t i = 0; i < s->bytes - sizeof *s; i++)
        h = (h ^ p[i]) * 1099511628211ull;
    return h ^ s->pub.applied ^ (s->pub.applied_term << 1) ^ ((uint64_t)s->pub.nmembers << 32) ^ s->pub.nvolumes;
}

static void cc_unref(struct cc_snap *s)
{
    if (atomic_load(&s->magic) != CC_MAGIC) {
        say("copy: a snapshot was put after it was freed");
        abort();
    }
    long left = atomic_fetch_sub(&s->refs, 1) - 1;
    if (left < 0) {
        say("copy: a snapshot's reference count went below zero");
        abort();
    }
    if (left == 0 || (left == 1 && cl_mutant() == CLM_SNAPFREEHELD)) {
        memset(s, 0xdb, s->bytes); /* a reader that still held it sees the poison, not stale data */
        free(s);
    }
}

const struct cluster_copy *cluster_copy_get(void)
{
    unsigned long p;
    for (;;) {
        p = atomic_load(&cc_phase.v);
        atomic_fetch_add(&cc_getting[p & 1].v, 1);
        if (atomic_load(&cc_phase.v) == p)
            break;
        atomic_fetch_sub(&cc_getting[p & 1].v, 1); /* a swap flipped in between: count under the new parity */
    }
    struct cc_snap *s = atomic_load(&cc_cur.v);
    if (s)
        atomic_fetch_add(&s->refs, 1);
    atomic_fetch_sub(&cc_getting[p & 1].v, 1);
    return s ? &s->pub : NULL;
}

unsigned long cluster_copy_builds(void)
{
    return atomic_load_explicit(&cc_builds, memory_order_acquire);
}

void cluster_copy_put(const struct cluster_copy *c)
{
    if (c)
        cc_unref((struct cc_snap *)(void *)c); /* pub is the first member */
}

/* the swapping thread: drop the published reference of every retired snapshot no reader can still be taking one of,
 * and move the phase on while snapshots of the current one wait (never waits itself); 1 when none is left */
static int cc_reclaim(void)
{
    for (int pass = 0; pass < 2; pass++) {
        unsigned long p = atomic_load(&cc_phase.v);
        int drained = p > 0 && atomic_load(&cc_getting[(p - 1) & 1].v) == 0, current = 0;
        for (struct cc_snap **pp = &cc_retired.v; *pp;) {
            struct cc_snap *x = *pp;
            if (x->rp + 2 <= p || (x->rp + 1 == p && drained)) {
                *pp = x->next;
                cc_nretired--;
                cc_unref(x);
            } else {
                current |= x->rp == p;
                pp = &x->next;
            }
        }
        if (!current || atomic_load(&cc_getting[(p + 1) & 1].v) != 0)
            break;
        atomic_store(&cc_phase.v, p + 1); /* the readers of phase p - 1 are out: their parity can be p + 1's */
    }
    return cc_retired.v == NULL;
}

/* the cluster thread (and cluster_stop): s becomes the current snapshot (NULL: none); the old one is retired */
static void cc_swap(struct cc_snap *s)
{
    struct cc_snap *old = atomic_exchange(&cc_cur.v, s);
    if (!old)
        return;
    if (cl_mutant() == CLM_CCNOWAIT) {
        cc_unref(old);
        return;
    }
    if (cl_mutant() == CLM_CCONESLOT) { /* the old protocol: wait for the one counter every reader uses */
        while (atomic_load(&cc_getting[atomic_load(&cc_phase.v) & 1].v))
            sched_yield();
        cc_unref(old);
        return;
    }
    old->rp = atomic_load(&cc_phase.v);
    old->next = cc_retired.v;
    cc_retired.v = old;
    if (++cc_nretired > cc_nretired_max)
        cc_nretired_max = cc_nretired;
    cc_reclaim();
}

/* cluster_stop and the stress test: none current, and every retired one dropped (waits for the readers in flight) */
static void cc_clear(void)
{
    cc_swap(NULL);
    while (!cc_reclaim())
        sched_yield();
}

static _Atomic uint32_t g_cluster_version;
static void cluster_metrics_publish(uint64_t now);

/* After whatever moved the copy (an applied batch, an installed snapshot, a swap to the state file's copy, a
 * restore): a new snapshot of C.sm. The cluster thread only. */
static _Atomic uint32_t g_young_high_pct; /* 0 until cluster settings are initialised */
static void refresh_self_full(void);

#define CLUSTER_SETTINGS_WATCH_MAX 16
struct sw_slot {
    cluster_settings_watch_fn fn;
    void *arg;
    uint64_t seen_ver;
};
static pthread_mutex_t g_sw_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_sw_cv = PTHREAD_COND_INITIALIZER;
static int g_sw_busy;
static pthread_t g_sw_owner;
static struct sw_slot g_sw[CLUSTER_SETTINGS_WATCH_MAX];
static int g_set_seen;
static uint64_t g_set_ver;
static struct meta_settings g_set_last;

int cluster_add_settings_watch(cluster_settings_watch_fn fn, void *arg)
{
    if (!fn)
        return -1;
    pthread_mutex_lock(&g_sw_mu);
    for (int i = 0; i < CLUSTER_SETTINGS_WATCH_MAX; i++) {
        if (g_sw[i].fn == fn && g_sw[i].arg == arg) {
            g_sw[i].seen_ver = 0;
            pthread_mutex_unlock(&g_sw_mu);
            return 0;
        }
    }
    for (int i = 0; i < CLUSTER_SETTINGS_WATCH_MAX; i++) {
        if (!g_sw[i].fn) {
            g_sw[i] = (struct sw_slot){fn, arg, 0};
            pthread_mutex_unlock(&g_sw_mu);
            return 0;
        }
    }
    pthread_mutex_unlock(&g_sw_mu);
    return -1;
}

void cluster_del_settings_watch(cluster_settings_watch_fn fn, void *arg)
{
    if (!fn)
        return;
    pthread_mutex_lock(&g_sw_mu);
    for (int i = 0; i < CLUSTER_SETTINGS_WATCH_MAX; i++) {
        if (g_sw[i].fn == fn && g_sw[i].arg == arg) {
            g_sw[i] = (struct sw_slot){0};
            break;
        }
    }
    while (g_sw_busy > 0 && !pthread_equal(g_sw_owner, pthread_self()))
        pthread_cond_wait(&g_sw_cv, &g_sw_mu);
    pthread_mutex_unlock(&g_sw_mu);
}

/* Whether C.sm may leave the cluster thread: become the published copy, or go to the volume manager. Not while it is
 * older than a state this process handed out before.
 *
 * The group's metadata only moves forward, but this server's state machine does not. A member made a voter while it
 * runs starts its Raft core (core_boot; reseed_self inside it), and the state is built again from the snapshot, or from
 * nothing, by replaying the log in batches: C.sm stands at states the group left behind long ago, for a loop pass or
 * for seconds. Handing those out took back what the rest of the process had acted on. The worst: a state from before
 * a replica was placed here does not name this server for the volume, neither in the push nor in the copy that the
 * manager checks the push against (removed_here, cvolset_mgr.c), so the manager took it for a removal and deleted v<N>,
 * a copy the group went on counting (Specular's MC-8; test_cluster voterreplay). Settings, backup pins, epochs and
 * leaders went back as well.
 *
 * Holding delays nothing: such a state has no entry that was not handed out already. The rule is users_push's (A32)
 * and state_after's: a restore, with its higher generation, is the one way the group itself goes back, and it passes.
 * A process that starts has handed out nothing, so a restarted voter's replay is not held; its volumes wait for its own
 * incarnation (vol_watch_duty). `mutant` names the planted bug that lets this caller pass. */
static int hand_out(int mutant)
{
    if (C.out_any &&
        (C.sm.restore_gen < C.out_rgen || (C.sm.restore_gen == C.out_rgen && C.sm.applied < C.out_at))) {
        if (!C.out_held)
            say("its metadata state is rebuilt from the Raft log and stands at index %" PRIu64 ": this server goes on"
                " with the copy it has, index %" PRIu64 ", until the log is back there", C.sm.applied, C.out_at);
        C.out_held = 1;
        return cl_mutant() == mutant || cl_mutant() == CLM_BOTHREBUILD;
    }
    C.out_any = 1;
    C.out_at = C.sm.applied;
    C.out_rgen = C.sm.restore_gen;
    C.out_held = 0;
    return 1;
}

/* Gives the settings watches the settings of the published copy (g_set_last, copy_publish), never C.sm's own: a state
 * that is being rebuilt has older ones. */
static void settings_watch_duty(void)
{
    if (!g_set_seen || !g_set_ver)
        return;
    uint64_t ver = g_set_ver;
    struct meta_settings snap = g_set_last;
    struct {
        cluster_settings_watch_fn fn;
        void *arg;
    } todo[CLUSTER_SETTINGS_WATCH_MAX];
    int ntodo = 0;
    pthread_mutex_lock(&g_sw_mu);
    for (int i = 0; i < CLUSTER_SETTINGS_WATCH_MAX; i++) {
        if (g_sw[i].fn && g_sw[i].seen_ver != ver) {
            g_sw[i].seen_ver = ver;
            todo[ntodo].fn = g_sw[i].fn;
            todo[ntodo].arg = g_sw[i].arg;
            ntodo++;
        }
    }
    if (ntodo > 0) {
        g_sw_busy++;
        g_sw_owner = pthread_self();
    }
    pthread_mutex_unlock(&g_sw_mu);
    if (ntodo == 0)
        return;
    for (int i = 0; i < ntodo; i++)
        todo[i].fn(todo[i].arg, ver, &snap);
    pthread_mutex_lock(&g_sw_mu);
    if (--g_sw_busy == 0)
        pthread_cond_broadcast(&g_sw_cv);
    pthread_mutex_unlock(&g_sw_mu);
}

static void copy_publish(void)
{
    if (cc_retired.v)
        cc_reclaim();
    if (!C.sm.initialised || (C.hold_copy && access(C.holdcopyfile, F_OK) == 0) || !hand_out(CLM_COPYREBUILD))
        return;
    if (g_set_seen && C.sm.settings_version != g_set_ver) {
        char diff[512];
        meta_settings_diff_fmt(&g_set_last, &C.sm.set, diff, sizeof diff);
        say("settings updated (version %" PRIu64 "): %s", C.sm.settings_version, diff[0] ? diff : "(unchanged)");
    }
    /* Always the settings of the state just handed out, the same version or not: settings_watch_duty gives these to a
     * watch, and after a disaster restore an equal version may stand for other settings. */
    g_set_seen = 1;
    g_set_ver = C.sm.settings_version;
    g_set_last = C.sm.set;
    if (C.sm.set.young_high_pct >= 10 && C.sm.set.young_high_pct <= 99 &&
        atomic_load_explicit(&g_young_high_pct, memory_order_relaxed) != C.sm.set.young_high_pct) {
        atomic_store_explicit(&g_young_high_pct, C.sm.set.young_high_pct, memory_order_release);
        refresh_self_full();
    }
    uint32_t self = cl_mutant() == CLM_SELFONE ? 1 : C.have_node ? C.id : 0;
    struct cc_snap *cur = atomic_load(&cc_cur.v); /* ours: the published reference is the cluster thread's */
    if (cur && cur->pub.applied == C.sm.applied && cur->pub.applied_term == C.sm.applied_term &&
        cur->pub.restore_gen == C.sm.restore_gen && cur->pub.settings_version == C.sm.settings_version &&
        cur->pub.self == self)
        return;
    uint32_t nv = C.sm.nvolumes, nm = C.sm.nmembers;
    /* the data links' threads dial from the copy published below: the RDMA pools must know by then how many links
     * there will be (an OUT member may come back, a DESTROYED one never does) */
    uint32_t others = 0;
    for (uint32_t i = 0; i < nm; i++)
        others += C.sm.members[i].id != self && C.sm.members[i].state < META_DESTROYED;
    peerlink_rdma_expect(others);
    size_t bytes = sizeof(struct cc_snap) + (size_t)nv * sizeof(struct cluster_copy_vol) +
                   (size_t)nm * sizeof(struct cluster_copy_member);
    struct cc_snap *s = calloc(1, bytes);
    if (!s)
        oom();
    struct cluster_copy_vol *vols = (struct cluster_copy_vol *)(void *)(s + 1);
    struct cluster_copy_member *mem = (struct cluster_copy_member *)(void *)(vols + nv);
    for (uint32_t i = 0; i < nv; i++) {
        const struct meta_volume *v = &C.sm.volumes[i];
        struct cluster_copy_vol *o = &vols[i];
        o->number = v->number;
        snprintf(o->name, sizeof o->name, "%s", v->name);
        o->kind = v->kind;
        o->leader = C.copy_noleader && v->number == C.copy_noleader ? 0 : v->leader;
        o->epoch = v->epoch;
        o->nrep = v->nrep < META_REPLICAS_MAX ? v->nrep : META_REPLICAS_MAX;
        for (uint32_t k = 0; k < o->nrep; k++)
            o->rep[k] = (struct cluster_copy_rep){v->rep[k].node, v->rep[k].learner, v->rep[k].replaces, v->rep[k].rid};
        o->nisr = v->nisr < META_REPLICAS_MAX ? v->nisr : META_REPLICAS_MAX;
        memcpy(o->isr, v->isr, o->nisr * sizeof o->isr[0]);
        o->min_isr = v->min_isr;
        o->redundancy = v->redundancy;
        o->ec_k = v->ec_k;
        o->ec_m = v->ec_m;
        o->gc_suspended = v->gc_suspended;
        o->nstripe = v->nstripe < META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
        memcpy(o->stripe, v->stripe, o->nstripe * sizeof o->stripe[0]);
        memcpy(o->stripe_pos, v->stripe_pos, o->nstripe * sizeof o->stripe_pos[0]);
        o->stripe_version = v->stripe_version;
        o->conv = v->conv;
        o->mixed_redundancy = v->mixed_redundancy;
        o->mixed_k = v->mixed_k;
        o->mixed_m = v->mixed_m;
        o->mixed_sv_lo = v->mixed_sv_lo;
        o->mixed_sv_hi = v->mixed_sv_hi;
        o->backup_pin_id = v->backup_pin_id;
        o->backup_pin_pos = v->backup_pin_pos;
        o->backup_pin_expires_ms = v->backup_pin_expires_ms;
    }
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *m = &C.sm.members[i];
        mem[i].id = m->id;
        mem[i].replaced_by = m->replaced_by;
        mem[i].state = m->state;
        mem[i].flags = m->flags;
        mem[i].role = m->role;
        mem[i].capability = m->capability;
        mem[i].down_reason = m->down_reason;
        mem[i].incarnation = m->incarnation;
        mem[i].down_since_ms = m->down_since_ms;
        mem[i].hold_until_ms = m->hold_until_ms;
        snprintf(mem[i].addr, sizeof mem[i].addr, "%s", m->addr);
        snprintf(mem[i].peer, sizeof mem[i].peer, "%s", m->peer);
        snprintf(mem[i].rack, sizeof mem[i].rack, "%s", m->rack);
        snprintf(mem[i].power_feed, sizeof mem[i].power_feed, "%s", m->power_feed);
        mem[i].ndisks = m->ndisks < META_DISKS_MAX ? m->ndisks : META_DISKS_MAX;
        if (mem[i].ndisks)
            memcpy(mem[i].disks, m->disks, mem[i].ndisks * sizeof mem[i].disks[0]);
    }
    uint32_t cur_triple[3];
    meta_triple(&C.sm, cur_triple);
    s->pub = (struct cluster_copy){.applied = C.sm.applied, .applied_term = C.sm.applied_term,
                                   .restore_gen = C.sm.restore_gen, .settings_version = C.sm.settings_version,
                                   .self = self, .nmembers = nm, .nvolumes = nv,
                                   .rebuild_mb_s = C.sm.set.rebuild_mb_s,
                                   .balance_mb_s = C.sm.set.balance_mb_s,
                                   .rebuild_concurrency = C.sm.set.rebuild_concurrency,
                                   .scrub_days = C.sm.set.scrub_days, .scrub_mb_s = C.sm.set.scrub_mb_s,
                                   .scrub_out_count = C.sm.set.scrub_out_count,
                                   .young_warn_pct = C.sm.set.young_warn_pct,
                                   .young_move_pct = C.sm.set.young_move_pct,
                                   .young_high_pct = C.sm.set.young_high_pct,
                                   .disk_stall_s = C.sm.set.disk_stall_s,
                                   .log_on_hdd = C.sm.set.log_on_hdd,
                                   .backup_id = C.sm.backup_id,
                                   .last_backup_id = C.sm.last_backup_id,
                                   .last_backup_ms = C.sm.last_backup_ms,
                                   .triple = {cur_triple[0], cur_triple[1], cur_triple[2]},
                                   .members = mem, .volumes = vols};
    s->bytes = bytes;
    atomic_init(&s->refs, 1);
    atomic_init(&s->magic, CC_MAGIC);
    if (C.copy_hold)
        s->sum = cc_sum(s); /* only the hold check reads it: not paid on every publish */
    cc_swap(s);
    atomic_store_explicit(&g_cluster_version, meta_cluster_version(&C.sm), memory_order_release);
    atomic_fetch_add_explicit(&cc_builds, 1, memory_order_release);
    pace_configure(&(struct pace_cfg){(uint64_t)C.sm.set.rebuild_mb_s << 20, (uint64_t)C.sm.set.balance_mb_s << 20});
    settings_watch_duty();
    cluster_metrics_publish(iso_now_ns());
}

bool cluster_volume_backup_pinned(void *ctx, uint32_t volume)
{
    (void)ctx;
    const struct cluster_copy *c = cluster_copy_get();
    if (!c)
        return false;
    bool pinned = false;
    if (c->backup_id != 0) {
        const struct cluster_copy_vol *v = cluster_copy_vol(c, volume);
        if (v && v->backup_pin_id != 0 && v->backup_pin_id == c->backup_id)
            pinned = true;
    }
    cluster_copy_put(c);
    return pinned;
}

const struct cluster_copy_member *cluster_copy_member(const struct cluster_copy *c, uint32_t id)
{
    for (uint32_t i = 0; c && i < c->nmembers; i++)
        if (c->members[i].id == id)
            return &c->members[i];
    return NULL;
}

struct init_disk_rec {
    uint32_t node;
    struct meta_disk disk;
};
static pthread_mutex_t g_init_disks_mu = PTHREAD_MUTEX_INITIALIZER;
static struct init_disk_rec *g_init_disks;
static uint32_t g_ninit_disks;
static uint32_t g_init_disks_self;

/* ---- P4 (p4-clock): HBS_CLOCK = 14 section and per-peer wall-clock offset estimators ----
 * Leaf-locked (g_clock_mu) so /metrics and STATUS never contend with the cluster thread.
 * Wall-clock values and offsets never enter meta_apply() or the Raft core. */
struct cl_clock_peer {
    uint32_t peer;
    struct clock_est est;
};
static pthread_mutex_t g_clock_mu = PTHREAD_MUTEX_INITIALIZER;
static struct cl_clock_peer *g_clock_peers;
static size_t g_clock_npeers;
static size_t g_clock_cap;
static uint64_t g_clock_seq;
static uint64_t g_clock_last_seq;

static void clock_peers_clear(void)
{
    pthread_mutex_lock(&g_clock_mu);
    free(g_clock_peers);
    g_clock_peers = NULL;
    g_clock_npeers = 0;
    g_clock_cap = 0;
    pthread_mutex_unlock(&g_clock_mu);
}

static void clock_peer_sample(uint32_t peer, uint64_t peer_wall_ns, uint64_t recv_wall_ns, uint64_t rtt_ns,
                              uint64_t now_mono_ns)
{
    if (!peer)
        return;
    pthread_mutex_lock(&g_clock_mu);
    size_t pos = 0;
    while (pos < g_clock_npeers && g_clock_peers[pos].peer < peer)
        pos++;
    if (pos == g_clock_npeers || g_clock_peers[pos].peer != peer) {
        if (g_clock_npeers == g_clock_cap) {
            size_t nc = g_clock_cap ? g_clock_cap * 2 : 8;
            struct cl_clock_peer *np = realloc(g_clock_peers, nc * sizeof *np);
            if (!np) {
                pthread_mutex_unlock(&g_clock_mu);
                return;
            }
            g_clock_peers = np;
            g_clock_cap = nc;
        }
        if (pos < g_clock_npeers)
            memmove(&g_clock_peers[pos + 1], &g_clock_peers[pos],
                    (g_clock_npeers - pos) * sizeof g_clock_peers[0]);
        g_clock_peers[pos].peer = peer;
        clock_est_init(&g_clock_peers[pos].est);
        g_clock_npeers++;
    }
    clock_est_add(&g_clock_peers[pos].est, peer_wall_ns, recv_wall_ns, rtt_ns, now_mono_ns);
    pthread_mutex_unlock(&g_clock_mu);
}

size_t cluster_peer_clock_offsets(struct cluster_peer_clock *out, size_t cap)
{
    if (!out || cap == 0)
        return 0;
    uint64_t now = iso_now_ns();
    size_t n = 0;
    pthread_mutex_lock(&g_clock_mu);
    for (size_t i = 0; i < g_clock_npeers && n < cap; i++) {
        int64_t off_ns = 0;
        uint64_t rtt_ns = 0;
        if (clock_est_get(&g_clock_peers[i].est, now, &off_ns, &rtt_ns)) {
            out[n].peer = g_clock_peers[i].peer;
            out[n].offset_ns = off_ns;
            out[n].rtt_ns = rtt_ns;
            n++;
        }
    }
    pthread_mutex_unlock(&g_clock_mu);
    return n;
}

static ssize_t clock_sec_encode(uint8_t *buf, size_t cap)
{
    uint64_t seq = ++g_clock_seq;
    ssize_t n = clockinfo_hbs_encode(clockinfo_wall_ns(), seq, buf, cap);
    if (n > 0)
        g_clock_last_seq = seq;
    return n;
}

static int clock_sec_decode(uint32_t member_id, const uint8_t *data, size_t len, void **out_val)
{
    (void)member_id;
    struct hbs_clock tmp;
    if (clockinfo_hbs_decode(data, len, &tmp) != 0)
        return -1;
    struct hbs_clock *hc = malloc(sizeof *hc);
    if (!hc)
        return -1;
    *hc = tmp;
    *out_val = hc;
    return 0;
}

static void clock_sec_free(void *val) { free(val); }

static uint32_t member_holds_log_replica(const struct meta_state *st, uint32_t id, uint32_t *first_vol,
                                         char *first_name, size_t cap)
{
    uint32_t cnt = 0;
    if (!st || !st->initialised || !id)
        return 0;
    for (uint32_t i = 0; i < st->nvolumes; i++) {
        const struct meta_volume *v = &st->volumes[i];
        for (uint32_t k = 0; k < v->nrep; k++) {
            if (v->rep[k].node == id) {
                if (cnt == 0) {
                    if (first_vol)
                        *first_vol = v->number;
                    if (first_name && cap > 0)
                        snprintf(first_name, cap, "%s", v->name);
                }
                cnt++;
                break;
            }
        }
    }
    return cnt;
}

static void init_disks_capture(const struct meta_state *st, uint32_t self)
{
    uint32_t total = 0;
    if (st && st->initialised) {
        for (uint32_t i = 0; i < st->nmembers; i++)
            total += st->members[i].ndisks < META_DISKS_MAX ? st->members[i].ndisks : META_DISKS_MAX;
    }
    struct init_disk_rec *arr = total ? calloc(total, sizeof *arr) : NULL;
    uint32_t n = 0;
    if (arr && st && st->initialised) {
        for (uint32_t i = 0; i < st->nmembers; i++) {
            const struct meta_member *mb = &st->members[i];
            for (uint32_t k = 0; k < mb->ndisks && k < META_DISKS_MAX && n < total; k++) {
                arr[n].node = mb->id;
                arr[n].disk = mb->disks[k];
                n++;
            }
        }
    }
    pthread_mutex_lock(&g_init_disks_mu);
    free(g_init_disks);
    g_init_disks = arr;
    g_ninit_disks = n;
    g_init_disks_self = self;
    pthread_mutex_unlock(&g_init_disks_mu);
}

int cluster_initial_disk_lookup(const uint8_t store_id[16], uint32_t *node_out, struct meta_disk *disk_out)
{
    if (!store_id)
        return 0;
    int found = 0;
    pthread_mutex_lock(&g_init_disks_mu);
    for (uint32_t i = 0; i < g_ninit_disks; i++) {
        if (memcmp(g_init_disks[i].disk.store_id, store_id, 16) == 0) {
            if (node_out)
                *node_out = g_init_disks[i].node;
            if (disk_out)
                *disk_out = g_init_disks[i].disk;
            found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&g_init_disks_mu);
    return found;
}

uint32_t cluster_initial_self_disks(struct meta_disk *out, uint32_t cap)
{
    uint32_t n = 0;
    pthread_mutex_lock(&g_init_disks_mu);
    for (uint32_t i = 0; i < g_ninit_disks && n < cap; i++) {
        if (g_init_disks_self && g_init_disks[i].node == g_init_disks_self) {
            if (out)
                out[n] = g_init_disks[i].disk;
            n++;
        }
    }
    pthread_mutex_unlock(&g_init_disks_mu);
    return n;
}

int cluster_member_disks(uint32_t node, struct meta_disk *out, uint32_t cap, uint32_t *total_out, uint8_t *role_out,
                         uint8_t *cap_out)
{
    const struct cluster_copy *c = cluster_copy_get();
    if (!c)
        return -1;
    const struct cluster_copy_member *m = cluster_copy_member(c, node);
    if (!m) {
        cluster_copy_put(c);
        return -1;
    }
    uint32_t total = m->ndisks < META_DISKS_MAX ? m->ndisks : META_DISKS_MAX;
    uint32_t n = (out && cap) ? (total < cap ? total : cap) : 0;
    if (n)
        memcpy(out, m->disks, n * sizeof *out);
    if (total_out)
        *total_out = total;
    if (role_out)
        *role_out = m->role;
    if (cap_out)
        *cap_out = m->capability;
    cluster_copy_put(c);
    return (int)n;
}

const struct cluster_copy_vol *cluster_copy_vol(const struct cluster_copy *c, uint32_t number)
{
    uint32_t lo = 0, hi = c ? c->nvolumes : 0;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (c->volumes[mid].number < number)
            lo = mid + 1;
        else
            hi = mid;
    }
    return c && lo < c->nvolumes && c->volumes[lo].number == number ? &c->volumes[lo] : NULL;
}

const struct cluster_copy_vol *cluster_copy_vol_named(const struct cluster_copy *c, const char *name, size_t n)
{
    for (uint32_t i = 0; c && n && n < META_NAME_MAX && i < c->nvolumes; i++)
        if (memcmp(c->volumes[i].name, name, n) == 0 && c->volumes[i].name[n] == 0)
            return &c->volumes[i];
    return NULL;
}

int cluster_copy_role(const struct cluster_copy_vol *v, uint32_t node)
{
    if (!v || !node)
        return TSDB_ROLE_NONE;
    if (v->leader == node)
        return TSDB_ROLE_OWNER;
    for (uint32_t k = 0; k < v->nrep; k++) {
        if (v->rep[k].node != node)
            continue;
        for (uint32_t j = 0; j < v->nisr; j++)
            if (v->isr[j] == node)
                return TSDB_ROLE_STANDBY;
        return cl_mutant() == CLM_ROLESSWAP ? TSDB_ROLE_STANDBY : TSDB_ROLE_FOLLOWER;
    }
    return TSDB_ROLE_NONE;
}

int cluster_copy_stripe_mixed(const struct cluster_copy *c, const struct cluster_copy_vol *v)
{
    if (!c || !v || v->redundancy != META_RED_EC)
        return 0;
    uint32_t active = (uint32_t)v->ec_k + v->ec_m;
    if (active > v->nstripe)
        active = v->nstripe;
    if (active > META_STRIPE_MAX)
        active = META_STRIPE_MAX;
    uint8_t first = META_DISK_NONE;
    for (uint32_t p = 0; p < active; p++) {
        const struct cluster_copy_member *mb = cluster_copy_member(c, v->stripe[p]);
        uint8_t cls = mb ? place_disks_chunk_class(mb->disks, mb->ndisks) : META_DISK_NONE;
        if (cls == META_DISK_NONE)
            continue;
        if (first == META_DISK_NONE)
            first = cls;
        else if (cls != first)
            return 1;
    }
    return 0;
}

int cluster_copy_vol_owner(const struct cluster_copy *c, uint32_t vol, uint32_t *node, uint64_t *epoch, char *addr,
                           size_t cap)
{
    const struct cluster_copy_vol *v = cluster_copy_vol(c, vol);
    const struct cluster_copy_member *m = v && v->leader ? cluster_copy_member(c, v->leader) : NULL;
    int ok = m && (m->state == META_UP || m->state == META_DRAINING)
                 ? (c->self && m->id == c->self && cl_mutant() != CLM_OWNERSELF ? 2 : 1)
                 : 0;
    if (ok) {
        if (node)
            *node = m->id;
        if (epoch)
            *epoch = v->epoch;
        if (addr && cap)
            snprintf(addr, cap, "%s", cl_mutant() == CLM_MOVEDPEERADDR ? m->peer : m->addr);
    }
    return ok;
}

int cluster_vol_owner(uint32_t vol, uint32_t *node, uint64_t *epoch, char *addr, size_t cap)
{
    const struct cluster_copy *c = cluster_copy_get();
    int ok = cluster_copy_vol_owner(c, vol, node, epoch, addr, cap);
    cluster_copy_put(c);
    return ok;
}

/* TSDB_CLUSTER_TEST copy_hold=N (test_cluster copyhold): a reader that holds the first snapshot while N more are
 * published (the Raft leader proposes its settings again, one entry a duty round, while copy_drive is above 0), then
 * checks that what it held is unchanged and says so. */
static void *cc_hold_main(void *arg)
{
    unsigned want = (unsigned)(uintptr_t)arg;
    const struct cluster_copy *h = NULL;
    while (!atomic_load(&C.stop) && !(h = cluster_copy_get()))
        usleep(20000);
    if (!h)
        return NULL;
    const struct cc_snap *hs = (const struct cc_snap *)(const void *)h;
    uint64_t sum = hs->sum, applied = h->applied;
    unsigned long b0 = atomic_load(&cc_builds);
    say("copy hold: holds the snapshot of applied %" PRIu64, applied);
    atomic_store(&C.copy_drive, 1);
    while (!atomic_load(&C.stop) && atomic_load(&cc_builds) - b0 < want)
        usleep(5000);
    atomic_store(&C.copy_drive, 0);
    unsigned long seen = atomic_load(&cc_builds) - b0;
    if (seen < want)
        ; /* stopped first: no verdict */
    else if (atomic_load(&hs->magic) == CC_MAGIC && hs->sum == sum && cc_sum(hs) == sum && h->applied == applied)
        say("copy hold: intact after %lu batches", seen);
    else
        say("copy hold: FAILED: the held snapshot changed after %lu batches", seen);
    cluster_copy_put(h);
    return NULL;
}

/* Tests (test_cluster ccstress): the get/put/swap protocol, in-process with no cluster running, in two parts.
 * First ccst_parked: one reader stands still inside cluster_copy_get while snapshots are swapped, which is what a
 * reader preempted there looks like. No swap may wait for it (mutant cconeslot) and the snapshot it loaded must not go
 * (ccnowait); both are certain to show. Then continuous readers: `readers` threads loop get/put and check what they
 * hold; this thread publishes `publishes` synthetic snapshots through cc_swap. Readers stop at the deadline; it fails
 * when the writer did not get through or a reader saw a snapshot change or freed under it (ASan also reports the use
 * after free). The load alone does not catch cconeslot for sure: on a server with many cores it found the readers'
 * counter at 0 often enough to get through in 26 of its 30 s (2026-12-25). */
struct ccst {
    atomic_int bad;
    atomic_ulong gets;
    _Atomic uint64_t deadline_ns;
};
#define CCST_VOLS 4
static uint64_t ccst_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}
static void *ccst_reader(void *arg)
{
    struct ccst *t = arg;
    unsigned long n = 0;
    while (ccst_now() < atomic_load_explicit(&t->deadline_ns, memory_order_relaxed)) {
        const struct cluster_copy *c = cluster_copy_get();
        if (!c)
            continue;
        const struct cc_snap *s = (const struct cc_snap *)(const void *)c;
        int ok = atomic_load(&s->magic) == CC_MAGIC && c->nvolumes == CCST_VOLS;
        for (uint32_t i = 0; ok && i < CCST_VOLS; i++)
            ok = c->volumes[i].epoch == c->applied && c->volumes[i].number == i + 1;
        if (!ok || atomic_load(&s->magic) != CC_MAGIC) {
            atomic_store(&t->bad, 1); /* no put: a freed one would abort before the test says why */
            break;
        }
        cluster_copy_put(c);
        n++;
    }
    atomic_fetch_add(&t->gets, n);
    return NULL;
}

/* a synthetic snapshot whose content says n everywhere */
static struct cc_snap *ccst_snap(unsigned long n)
{
    size_t bytes = sizeof(struct cc_snap) + CCST_VOLS * sizeof(struct cluster_copy_vol);
    struct cc_snap *s = calloc(1, bytes);
    if (!s)
        oom();
    struct cluster_copy_vol *vols = (struct cluster_copy_vol *)(void *)(s + 1);
    for (uint32_t i = 0; i < CCST_VOLS; i++)
        vols[i] = (struct cluster_copy_vol){.number = i + 1, .epoch = n};
    s->pub = (struct cluster_copy){.applied = n, .nvolumes = CCST_VOLS, .volumes = vols};
    s->bytes = bytes;
    atomic_init(&s->refs, 1);
    atomic_init(&s->magic, CC_MAGIC);
    return s;
}

#define CCST_PARKED_SWAPS 100
static void *ccst_swapper(void *arg)
{
    for (unsigned long n = 2; n < 2 + CCST_PARKED_SWAPS; n++)
        cc_swap(ccst_snap(n));
    atomic_store((atomic_int *)arg, 1);
    return NULL;
}

/* This thread takes the steps of cluster_copy_get by hand and stops between the load and its reference, the worst place
 * to be preempted, while another thread swaps CCST_PARKED_SWAPS snapshots in. NULL, or what went wrong. */
static const char *ccst_parked(unsigned ms)
{
    cc_swap(ccst_snap(1));
    unsigned long p = atomic_load(&cc_phase.v); /* nobody else moves it yet: no second look is needed */
    atomic_fetch_add(&cc_getting[p & 1].v, 1);
    struct cc_snap *mine = atomic_load(&cc_cur.v);
    atomic_int through;
    atomic_init(&through, 0);
    pthread_t th;
    if (pthread_create(&th, NULL, ccst_swapper, &through) != 0) {
        atomic_fetch_sub(&cc_getting[p & 1].v, 1);
        return "no thread for the parked reader's swaps";
    }
    const uint64_t end = ccst_now() + (uint64_t)ms * 1000000ull;
    while (!atomic_load(&through) && ccst_now() < end)
        usleep(1000);
    if (!atomic_load(&through)) {
        atomic_fetch_sub(&cc_getting[p & 1].v, 1); /* the swaps end now */
        pthread_join(th, NULL);
        return "a swap waited for a reader that stood still inside cluster_copy_get";
    }
    pthread_join(th, NULL);
    /* looked for by its address: a snapshot dropped too early must not be read here */
    const struct cc_snap *x = cc_retired.v;
    while (x && x != mine)
        x = x->next;
    if (x) /* the reader goes on: its reference, then out */
        atomic_fetch_add(&mine->refs, 1);
    atomic_fetch_sub(&cc_getting[p & 1].v, 1);
    if (!x)
        return "a snapshot was dropped while a reader was about to take its reference";
    cc_clear(); /* every published reference goes; the reader's own keeps the snapshot */
    int ok = atomic_load(&mine->magic) == CC_MAGIC && mine->pub.applied == 1 && mine->pub.volumes[0].epoch == 1;
    cc_unref(mine);
    cc_nretired_max = 0; /* the load below counts its own */
    return ok ? NULL : "the snapshot a reader held changed under it";
}

int cluster_copy_stress(unsigned readers, unsigned long publishes, unsigned ms, char *why, size_t wn)
{
    if (atomic_load(&cc_cur.v)) {
        snprintf(why, wn, "a copy is published: the cluster runs in this process");
        return -1;
    }
    const char *parked = ccst_parked(ms);
    if (parked) {
        cc_clear();
        snprintf(why, wn, "%s", parked);
        return -1;
    }
    uint64_t t0 = ccst_now();
    struct ccst t;
    atomic_init(&t.bad, 0);
    atomic_init(&t.gets, 0);
    atomic_init(&t.deadline_ns, ccst_now() + (uint64_t)ms * 1000000ull);
    pthread_t *th = calloc(readers ? readers : 1, sizeof *th);
    if (!th)
        oom();
    unsigned started = 0;
    while (started < readers && pthread_create(&th[started], NULL, ccst_reader, &t) == 0)
        started++;
    unsigned long done = 0;
    uint64_t worst = 0;
    while (done < publishes && ccst_now() < atomic_load(&t.deadline_ns)) {
        struct cc_snap *s = ccst_snap(done + 1);
        uint64_t w0 = ccst_now();
        cc_swap(s);
        uint64_t w = ccst_now() - w0;
        worst = w > worst ? w : worst;
        done++;
    }
    atomic_store(&t.deadline_ns, 0); /* the readers stop */
    for (unsigned i = 0; i < started; i++)
        pthread_join(th[i], NULL);
    free(th);
    cc_clear();
    snprintf(why, wn, "%u readers, %lu of %lu publishes in %.0f ms (at most %u), %lu gets, the longest swap %.3f ms, "
             "at most %lu retired at once%s", started, done, publishes, (double)(ccst_now() - t0) / 1e6, ms,
             atomic_load(&t.gets), (double)worst / 1e6,
             cc_nretired_max, atomic_load(&t.bad) ? ": a reader saw its snapshot change or freed" : "");
    return started == readers && done == publishes && !atomic_load(&t.bad) ? 0 : -1;
}

static pthread_mutex_t self_mu = PTHREAD_MUTEX_INITIALIZER; /* C.id, C.uuid, C.have_node for cluster_self */

int cluster_self(struct cluster_self *out)
{
    memset(out, 0, sizeof *out);
    pthread_mutex_lock(&self_mu);
    out->have_node = C.have_node;
    out->id = C.have_node ? C.id : 0;
    memcpy(out->uuid, C.uuid, 16);
    pthread_mutex_unlock(&self_mu);
    memcpy(out->ident, C.ident, 16);
    memcpy(out->secret, C.secret, C.secret_len);
    out->secret_len = C.secret_len;
    snprintf(out->advertise, sizeof out->advertise, "%s", C.padv);
    return out->have_node ? 0 : -1;
}

bool cluster_self_id(uint8_t uuid[16], uint32_t *id)
{
    pthread_mutex_lock(&self_mu);
    bool have = C.have_node;
    memcpy(uuid, C.uuid, 16);
    *id = C.id;
    pthread_mutex_unlock(&self_mu);
    return have;
}

static uint64_t g_vwatch_applied = UINT64_MAX; /* the metadata index last pushed (UINT64_MAX: none yet) */

void cluster_set_volume_watch(cluster_vol_watch_fn fn, void *arg)
{
    g_vwatch = fn;
    g_vwatch_arg = arg;
}

void cluster_set_shared_watch(cluster_shared_watch_fn fn, void *arg)
{
    g_shwatch = fn;
    g_shwatch_arg = arg;
}

void cluster_set_shared_ack_div_fn(void (*fn)(uint32_t vol))
{
    g_sh_ack_div_fn = fn;
}

int cluster_shared_mode(void)
{
    return C.sm.mode == META_MODE_SHARED || C.img_shared;
}

/* ---- users (S2-1). The watch's fn and arg change together under uw_mu, which the cluster thread holds across a call
 * (the callback must not block); uw_new asks for a push of what the copy has. */
static pthread_mutex_t uw_mu = PTHREAD_MUTEX_INITIALIZER;
static cluster_users_fn g_uwatch;
static void *g_uwatch_arg;
static atomic_int g_uwatch_set;
static atomic_int g_uw_new;
static atomic_int g_users_ok; /* cluster_users_caught_up */
static _Atomic uint64_t g_users_through; /* cluster_users_through: C.uw_at, for other threads */
static _Atomic uint64_t g_uw_want;       /* the highest index a read barrier (cluster_user_sync) waits for here */
/* where cluster_user_propose sends: the Raft leader's peer address as this server last knew it ("" none) */
static pthread_mutex_t ul_mu = PTHREAD_MUTEX_INITIALIZER;
static char g_ul_addr[META_ADDR_MAX];

void cluster_set_users_watch(cluster_users_fn fn, void *arg)
{
    pthread_mutex_lock(&uw_mu);
    g_uwatch = fn;
    g_uwatch_arg = arg;
    atomic_store_explicit(&g_uwatch_set, fn != NULL, memory_order_release);
    pthread_mutex_unlock(&uw_mu);
    atomic_store(&g_uw_new, 1);
}

int cluster_users_caught_up(void) { return atomic_load_explicit(&g_users_ok, memory_order_acquire); }

/* R8 (D9): the chunk stores this server has UP (chunksrv_cluster.c), for HBS_STORES */
static _Atomic uint32_t g_chunk_stores;

void cluster_set_chunk_stores(uint32_t n) { atomic_store_explicit(&g_chunk_stores, n, memory_order_relaxed); }

/* R9 (D5, D17; filled by r9-hb): HBS_NODE extra fields */
static _Atomic int g_hb_opening;
static _Atomic int g_hb_failstop;
static _Atomic uint8_t g_hb_fill_pct = 0xff; /* 0xff: unknown until r9-hb reports statvfs fill % */
/* R9 (E30, D17): per-server FULL hysteresis state (g_young_high_pct declared above copy_publish). */
static _Atomic int g_self_full;
static _Atomic int g_fill_override_active;
static pthread_mutex_t g_disk_tot_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_disk_tot_valid;
static struct cluster_disk_class_totals g_disk_tot[META_DISK_CLASS_LAST + 1];

static void refresh_self_full(void)
{
    int cur = atomic_load_explicit(&g_self_full, memory_order_relaxed);
    for (;;) {
        /* Reload inside the CAS loop so a concurrent fill_pct or young_high_pct update never latches a stale sample.
         * A 0xff (unknown / transient statvfs error) sample conservatively preserves the current FULL state. */
        uint8_t pct = atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed);
        uint32_t hi = atomic_load_explicit(&g_young_high_pct, memory_order_acquire);
        if (pct == 0xff || hi < 10 || hi > 99)
            return;
        uint32_t lo = hi - 2;
        int next = cur;
        if (!cur && (uint32_t)pct >= hi)
            next = 1;
        else if (cur && (uint32_t)pct < lo)
            next = 0;
        if (next == cur)
            return;
        if (atomic_compare_exchange_weak_explicit(&g_self_full, &cur, next, memory_order_release,
                                                  memory_order_relaxed)) {
            if (next)
                fprintf(stderr,
                        "tsdbd: cluster: data directory fill %" PRIu8 "%% >= young_high_pct %" PRIu32
                        "%%: server FULL (backpressure active)\n",
                        pct, hi);
            else
                fprintf(stderr,
                        "tsdbd: cluster: data directory fill %" PRIu8 "%% < %" PRIu32
                        "%%: server FULL cleared\n",
                        pct, lo);
            return;
        }
    }
}

void cluster_set_opening(int opening) { atomic_store_explicit(&g_hb_opening, opening != 0, memory_order_relaxed); }
void cluster_set_failstop(int failstop) { atomic_store_explicit(&g_hb_failstop, failstop != 0, memory_order_relaxed); }
void cluster_set_fill_pct(uint8_t pct)
{
    atomic_store_explicit(&g_hb_fill_pct, pct, memory_order_relaxed);
    refresh_self_full();
}
uint8_t cluster_get_fill_pct(void) { return atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed); }
uint32_t cluster_young_high_pct(void) { return atomic_load_explicit(&g_young_high_pct, memory_order_acquire); }
int cluster_self_full(void) { return atomic_load_explicit(&g_self_full, memory_order_acquire); }
int cluster_fill_override_active(void) { return atomic_load_explicit(&g_fill_override_active, memory_order_acquire); }

/* P1 (E37, §14.1): HBS_BUILD (section 13) registered via creport_section() and thread-safe build lookup. */
static pthread_mutex_t g_builds_mu = PTHREAD_MUTEX_INITIALIZER;
struct member_build_entry {
    uint32_t id;
    struct cluster_build_info info;
};
static struct member_build_entry *g_builds;
static size_t g_nbuilds, g_capbuilds;

static void member_build_update(uint32_t id, uint64_t inc, const struct cluster_build_info *bi)
{
    pthread_mutex_lock(&g_builds_mu);
    for (size_t i = 0; i < g_nbuilds; i++) {
        if (g_builds[i].id == id) {
            if (bi) {
                g_builds[i].info = *bi;
                g_builds[i].info.incarnation = inc;
            } else {
                g_builds[i] = g_builds[--g_nbuilds];
            }
            pthread_mutex_unlock(&g_builds_mu);
            return;
        }
    }
    if (bi) {
        if (g_nbuilds == g_capbuilds) {
            size_t nc = g_capbuilds ? g_capbuilds * 2 : 16;
            struct member_build_entry *nb = realloc(g_builds, nc * sizeof *nb);
            if (!nb) {
                pthread_mutex_unlock(&g_builds_mu);
                return;
            }
            g_builds = nb;
            g_capbuilds = nc;
        }
        g_builds[g_nbuilds].id = id;
        g_builds[g_nbuilds].info = *bi;
        g_builds[g_nbuilds].info.incarnation = inc;
        g_nbuilds++;
    }
    pthread_mutex_unlock(&g_builds_mu);
}

static void member_builds_clear(void)
{
    pthread_mutex_lock(&g_builds_mu);
    free(g_builds);
    g_builds = NULL;
    g_nbuilds = 0;
    g_capbuilds = 0;
    pthread_mutex_unlock(&g_builds_mu);
}

int cluster_member_build(uint32_t node_id, struct cluster_build_info *out)
{
    pthread_mutex_lock(&g_builds_mu);
    for (size_t i = 0; i < g_nbuilds; i++) {
        if (g_builds[i].id == node_id) {
            if (out)
                *out = g_builds[i].info;
            pthread_mutex_unlock(&g_builds_mu);
            return 1;
        }
    }
    pthread_mutex_unlock(&g_builds_mu);
    return 0;
}

static _Atomic int g_builds_mixed;
static _Atomic uint64_t g_builds_mixed_since_ns;

uint32_t cluster_version(void) { return atomic_load_explicit(&g_cluster_version, memory_order_acquire); }

int cluster_builds_mixed(void) { return atomic_load_explicit(&g_builds_mixed, memory_order_acquire); }

double cluster_builds_mixed_seconds(void)
{
    if (!atomic_load_explicit(&g_builds_mixed, memory_order_acquire))
        return 0.0;
    uint64_t start = atomic_load_explicit(&g_builds_mixed_since_ns, memory_order_acquire);
    if (!start)
        return 0.0;
    uint64_t now = iso_now_ns();
    uint64_t elapsed_ns = now > start ? now - start : 1;
    return (double)elapsed_ns / 1e9;
}

static const struct meta_state *view_state(void);

static void refresh_builds_mixed(uint64_t now)
{
    const struct meta_state *sm = view_state();
    if (!sm || !sm->initialised) {
        atomic_store_explicit(&g_builds_mixed, 0, memory_order_release);
        atomic_store_explicit(&g_builds_mixed_since_ns, 0, memory_order_release);
        return;
    }
    int mixed = 0;
    char first[CLUSTER_BUILD_MAX + 1] = {0};
    for (uint32_t i = 0; i < sm->nmembers; i++) {
        const struct meta_member *mb = &sm->members[i];
        if (mb->state != META_UP)
            continue;
        struct cluster_build_info bi;
        const char *b = NULL;
        if (cluster_member_build(mb->id, &bi) && bi.incarnation >= mb->incarnation && bi.build[0]) {
            b = bi.build;
        } else if (C.have_node && mb->id == C.id) {
            b = CLUSTER_SELF_BUILD;
        }
        if (!b || !b[0])
            continue;
        if (!first[0]) {
            snprintf(first, sizeof first, "%s", b);
        } else if (strcmp(first, b) != 0) {
            mixed = 1;
            break;
        }
    }
    if (mixed) {
        if (atomic_load_explicit(&g_builds_mixed_since_ns, memory_order_relaxed) == 0)
            atomic_store_explicit(&g_builds_mixed_since_ns, now ? now : 1, memory_order_release);
        atomic_store_explicit(&g_builds_mixed, 1, memory_order_release);
    } else {
        atomic_store_explicit(&g_builds_mixed, 0, memory_order_release);
        atomic_store_explicit(&g_builds_mixed_since_ns, 0, memory_order_release);
    }
}

#ifdef TSDB_TEST_BUMP
static int g_test_bump_logged;

/* P2 (§10.6): behaviour-only test rule gated on cluster version >= 2. Runs on the cluster thread only. */
static uint32_t test_bump_rules_mask(void)
{
    uint32_t min_ver = 2u;
#ifdef TSDB_TEST_HOOKS
    if (cl_mutant() == CLM_BUMPEARLY)
        min_ver = 1u;
#endif
    if (C.sm.initialised && meta_cluster_version(&C.sm) >= min_ver) {
        if (!g_test_bump_logged) {
            g_test_bump_logged = 1;
            say("rule test-bump applied");
        }
        return 1u << 0;
    }
    return 0u;
}
#endif

static ssize_t hbs_build_encode(uint8_t *buf, size_t cap)
{
    if (cl_mutant() == CLM_NOHBLOG)
        return 0;
    size_t bl = tsdb_compat_build_len(CLUSTER_SELF_BUILD);
    size_t need = 22 + bl;
    if (cap < need)
        return -1;
    uint32_t rules = 0u;
#ifdef TSDB_TEST_BUMP
    rules = test_bump_rules_mask();
#endif
    uint32_t w[5] = {TSDB_COMPAT_DISK, TSDB_COMPAT_META, TSDB_COMPAT_PEER, META_LEVEL, rules};
    for (int i = 0; i < 5; i++) {
        buf[i * 4 + 0] = (uint8_t)(w[i]);
        buf[i * 4 + 1] = (uint8_t)(w[i] >> 8);
        buf[i * 4 + 2] = (uint8_t)(w[i] >> 16);
        buf[i * 4 + 3] = (uint8_t)(w[i] >> 24);
    }
    buf[20] = (uint8_t)(bl);
    buf[21] = (uint8_t)(bl >> 8);
    if (bl)
        memcpy(buf + 22, CLUSTER_SELF_BUILD, bl);
    return (ssize_t)need;
}

static int hbs_build_decode(uint32_t member_id, const uint8_t *data, size_t len, void **out_val)
{
    (void)member_id;
    if (!data || !out_val || len < 22)
        return -1;
    size_t bl = (size_t)data[20] | ((size_t)data[21] << 8);
    if (bl > CLUSTER_BUILD_MAX || len != 22 + bl || !tsdb_compat_build_valid(data + 22, bl))
        return -1;
    struct cluster_build_info *bi = calloc(1, sizeof *bi);
    if (!bi)
        return -1;
    bi->triple[0] = le32(data + 0);
    bi->triple[1] = le32(data + 4);
    bi->triple[2] = le32(data + 8);
    bi->max_level = le32(data + 12);
    bi->rules_mask = le32(data + 16);
    if (bl)
        memcpy(bi->build, data + 22, bl);
    bi->build[bl] = '\0';
    *out_val = bi;
    return 0;
}

static void hbs_build_free(void *val) { free(val); }

static size_t hbs_build_format(uint32_t member_id, const void *val, char *buf, size_t cap)
{
    if (!val || !buf || cap == 0)
        return 0;
    const struct cluster_build_info *bi = val;
    int n = snprintf(buf, cap,
                     "build node=%" PRIu32 " compat=%" PRIu32 ",%" PRIu32 ",%" PRIu32 " level=%" PRIu32
                     " rules=0x%" PRIx32 " build=%s\n",
                     member_id, bi->triple[0], bi->triple[1], bi->triple[2], bi->max_level, bi->rules_mask,
                     bi->build[0] ? bi->build : "?");
    if (n <= 0)
        return 0;
    return (size_t)n < cap ? (size_t)n : cap - 1;
}

int cluster_disk_usage_totals(struct cluster_disk_class_totals out[META_DISK_CLASS_LAST + 1])
{
    if (!out)
        return 0;
    pthread_mutex_lock(&g_disk_tot_mu);
    int ok = g_disk_tot_valid;
    if (ok)
        memcpy(out, g_disk_tot, sizeof g_disk_tot);
    pthread_mutex_unlock(&g_disk_tot_mu);
    return ok;
}

static uint64_t cl_add_sat(uint64_t a, uint64_t b) { return a > UINT64_MAX - b ? UINT64_MAX : a + b; }

static void refresh_disk_usage_totals(void)
{
    int is_lead = (C.r && raft_get_role(C.r) == RAFT_LEADER);
    struct cluster_disk_class_totals tot[META_DISK_CLASS_LAST + 1];
    memset(tot, 0, sizeof tot);
    if (is_lead) {
        for (size_t i = 0; i < C.nheard; i++) {
            const struct meta_member *mb = meta_member(&C.sm, C.heard[i].id);
            if (!mb || mb->state >= META_OUT)
                continue;
            const struct hbs_disks *hd = creport_heard_get(&C.heard[i].ext, HBS_DISKS);
            if (!hd)
                continue;
            for (uint32_t k = 0; k < hd->ndisks && k < DISKS_MAX; k++) {
                const struct hbs_disk_row *r = &hd->disks[k];
                if (r->state == META_STORE_DESTROYED)
                    continue;
                if (r->disk_class < META_DISK_NVME || r->disk_class > META_DISK_CLASS_LAST)
                    continue;
                struct cluster_disk_class_totals *a = &tot[r->disk_class];
                a->disks++;
                a->size_bytes = cl_add_sat(a->size_bytes, r->size_bytes);
                if (r->have_usage) {
                    uint64_t other = cl_add_sat(cl_add_sat(r->retained_bytes, r->retired_bytes),
                                                cl_add_sat(r->local_bytes, r->index_bytes));
                    uint64_t yd = r->young_bytes > other ? r->young_bytes - other : 0;
                    a->young_data_bytes = cl_add_sat(a->young_data_bytes, yd);
                    a->retained_bytes = cl_add_sat(a->retained_bytes, r->retained_bytes);
                    a->retired_bytes = cl_add_sat(a->retired_bytes, r->retired_bytes);
                    a->local_bytes = cl_add_sat(a->local_bytes, r->local_bytes);
                    a->index_bytes = cl_add_sat(a->index_bytes, r->index_bytes);
                    a->chunk_bytes = cl_add_sat(a->chunk_bytes, r->chunk_bytes);
                }
                if (r->fill_flags & HBS_DISK_F_FULL)
                    a->full_disks++;
                else if (r->fill_flags & HBS_DISK_F_MOVE)
                    a->move_disks++;
                else if (r->fill_flags & HBS_DISK_F_WARN)
                    a->warn_disks++;
            }
        }
    }
    pthread_mutex_lock(&g_disk_tot_mu);
    g_disk_tot_valid = is_lead;
    if (is_lead)
        memcpy(g_disk_tot, tot, sizeof g_disk_tot);
    pthread_mutex_unlock(&g_disk_tot_mu);
}

/* R9 (D10, D11; filled by r9-fill): HBS_FILL entries published by sfill for the heartbeat path */
static pthread_mutex_t g_hb_fills_mu = PTHREAD_MUTEX_INITIALIZER;
static struct cluster_fill_report g_hb_fills[CLUSTER_REPORT_FILLS];
static uint32_t g_hb_nfills;

void cluster_set_fills(const struct cluster_fill_report *fills, uint32_t nfills)
{
    if (!fills)
        nfills = 0;
    if (nfills > CLUSTER_REPORT_FILLS)
        nfills = CLUSTER_REPORT_FILLS;
    pthread_mutex_lock(&g_hb_fills_mu);
    if (nfills > 0)
        memcpy(g_hb_fills, fills, nfills * sizeof g_hb_fills[0]);
    g_hb_nfills = nfills;
    pthread_mutex_unlock(&g_hb_fills_mu);
}

/* R10 (D26, D28): HBS_LIVE_OBJS entries published by volume leaders for the heartbeat path */
static pthread_mutex_t g_hb_live_mu = PTHREAD_MUTEX_INITIALIZER;
static struct cluster_live_objs_report g_hb_live[CLUSTER_REPORT_LIVE_VOLS];
static uint32_t g_hb_nlive;

void cluster_set_live_objs(const struct cluster_live_objs_report *live, uint32_t nlive)
{
    if (!live)
        nlive = 0;
    if (nlive > CLUSTER_REPORT_LIVE_VOLS)
        nlive = CLUSTER_REPORT_LIVE_VOLS;
    pthread_mutex_lock(&g_hb_live_mu);
    if (nlive > 0) {
        memcpy(g_hb_live, live, nlive * sizeof g_hb_live[0]);
        for (uint32_t i = 0; i < nlive; i++) {
            g_hb_live[i].overflow = g_hb_live[i].overflow ? 1 : 0;
            if (g_hb_live[i].nsv > META_LIVE_SV_MAX) {
                g_hb_live[i].nsv = META_LIVE_SV_MAX;
                g_hb_live[i].overflow = 1;
            }
        }
    }
    g_hb_nlive = nlive;
    pthread_mutex_unlock(&g_hb_live_mu);
}

/* R9 (D4, r9-out): count of times automatic OUT proceeded past the mass-OUT guard bound (for metrics). */
static _Atomic uint64_t g_out_guard_passed;
uint64_t cluster_out_guard_passed(void) { return atomic_load_explicit(&g_out_guard_passed, memory_order_relaxed); }

/* R14 (D22): short-lock metrics snapshot published by the cluster thread for server/metrics.c (no cluster locks held
 * across rendering). */
static pthread_mutex_t g_cm_mu = PTHREAD_MUTEX_INITIALIZER;
static struct cluster_metrics_snap g_cm_snap;
static uint64_t g_cm_lease_until; /* leader's core_lease_until(now) at publish time (0: not leading / no lease) */
static int g_cm_valid;

static const struct meta_state *view_state(void);
static int config_of(const struct meta_state *m, raft_config *c);
static uint64_t heard_ns(uint32_t id, uint64_t now);
_Static_assert(CLUSTER_RAFT_MEMBERS_MAX == RAFT_MEMBERS_MAX, "CLUSTER_RAFT_MEMBERS_MAX must match RAFT_MEMBERS_MAX");

static void cluster_metrics_publish(uint64_t now)
{
    struct cluster_metrics_snap s;
    memset(&s, 0, sizeof s);
    uint64_t commit = C.r ? (uint64_t)raft_get_commit(C.r) : C.hint_commit;
    const struct meta_state *vs = view_state();
    uint64_t applied = vs->applied;
    uint64_t lease_until = 0;
    s.raft_term = C.r ? (uint64_t)raft_get_term(C.r) : C.hint_term;
    s.mode = C.r ? CLUSTER_MODE_CORE : C.have_node ? CLUSTER_MODE_WATCH : CLUSTER_MODE_NONE;
    s.raft_role = C.r ? (uint8_t)raft_get_role(C.r) : 0;
    s.raft_leader = (C.r && raft_get_role(C.r) == RAFT_LEADER) ? 1 : 0;
    s.raft_leader_id = C.r ? (uint32_t)raft_get_leader(C.r) : C.hint_leader;
    if (s.raft_leader) {
        lease_until = core_lease_until(now);
        s.raft_quorum = lease_until != 0 ? 1 : 0;
    } else {
        s.raft_quorum = (C.have_node && cluster_lease_valid()) ? 1 : 0;
    }
    s.raft_commit = commit;
    s.raft_applied = applied;
    s.raft_commit_lag = commit > applied ? commit - applied : 0;
    raft_config cfg;
    int have_cfg = 0;
    if (C.r) {
        cfg = *raft_get_config(C.r);
        have_cfg = 1;
    } else if (config_of(vs, &cfg)) {
        have_cfg = 1;
    }
    if (have_cfg) {
        for (uint32_t i = 0; i < cfg.n && i < RAFT_MEMBERS_MAX; i++) {
            if (cfg.m[i].learner) {
                if (s.nlearners < CLUSTER_RAFT_MEMBERS_MAX)
                    s.learners[s.nlearners++] = cfg.m[i].id;
            } else {
                if (s.nvoters < CLUSTER_RAFT_MEMBERS_MAX)
                    s.voters[s.nvoters++] = cfg.m[i].id;
            }
        }
    }
    struct ctr_counts cc;
    ctr_counts(&cc);
    s.tr[CL_TR_STARTED] = cc.started;
    s.tr[CL_TR_DONE] = cc.done;
    s.tr[CL_TR_TIMEDOUT] = cc.timedout;
    s.tr[CL_TR_CANCELLED] = cc.cancelled;
    s.tr[CL_TR_FALLBACK] = cc.fallback;
    s.tr[CL_TR_BALANCE] = cc.balance;
    unsigned long ms = 0, md = 0, mc = 0;
    cmove_counts(&ms, &md, &mc);
    s.tr[CL_TR_MV_STARTED] = ms;
    s.tr[CL_TR_MV_DONE] = md;
    s.tr[CL_TR_MV_CANCELLED] = mc;
    s.out_guard_passed = cluster_out_guard_passed();

    pthread_mutex_lock(&g_cm_mu);
    g_cm_snap = s;
    g_cm_lease_until = lease_until;
    g_cm_valid = 1;
    pthread_mutex_unlock(&g_cm_mu);
}

/* Leaf-locked cluster-wide heartbeat snapshot for the gateway monitoring UI (server/cluster_ui.c). */
struct ui_hb_box {
    uint32_t refs; /* protected by g_ui_hb_mu */
    struct cluster_ui_hb_snap pub;
};
_Static_assert(_Alignof(struct cluster_ui_member_hb) <= 8 && _Alignof(struct cluster_ui_disk_hb) <= 8,
               "ui_hb arrays must fit 8-byte alignment");
static pthread_mutex_t g_ui_hb_mu = PTHREAD_MUTEX_INITIALIZER;
static struct ui_hb_box *g_ui_hb_cur;
static uint64_t g_ui_hb_next_ns;
static _Atomic int g_ui_hb_on;

void cluster_ui_hb_enable(void)
{
    atomic_store_explicit(&g_ui_hb_on, 1, memory_order_release);
}

static void copy_hbs_disks(struct cluster_ui_member_hb *m, const struct hbs_disks *hd, const struct hbs_iostat *hi,
                           struct cluster_ui_disk_hb *dsks, uint32_t nd_total, uint32_t *d_off)
{
    if (!hd)
        return;
    m->allow_shared_device = hd->allow_shared_device;
    m->drain_no_space = hd->drain_no_space;
    m->class_mismatches = hd->class_mismatches;
    uint32_t nd = hd->ndisks <= META_DISKS_MAX ? hd->ndisks : META_DISKS_MAX;
    if (nd == 0 || !dsks || *d_off + nd > nd_total)
        return;
    struct cluster_ui_disk_hb *dst = &dsks[*d_off];
    for (uint32_t d = 0; d < nd; d++) {
        const struct hbs_disk_row *src = &hd->disks[d];
        memcpy(dst[d].store_id, src->store_id, 16);
        dst[d].disk_class = src->disk_class;
        dst[d].uses = src->uses;
        dst[d].state = src->state;
        dst[d].have_usage = src->have_usage;
        dst[d].fill_flags = src->fill_flags;
        dst[d].dev_flags = src->dev_flags;
        dst[d].young_fill_pct = src->young_fill_pct;
        dst[d].chunk_fill_pct = src->chunk_fill_pct;
        dst[d].size_bytes = src->size_bytes;
        dst[d].sync_us = src->sync_us;
        dst[d].young_bytes = src->young_bytes;
        dst[d].chunk_bytes = src->chunk_bytes;
        dst[d].retained_bytes = src->retained_bytes;
        dst[d].retired_bytes = src->retired_bytes;
        dst[d].local_bytes = src->local_bytes;
        dst[d].index_bytes = src->index_bytes;
        if (hi) {
            for (uint32_t k = 0; k < hi->ndisks; k++) {
                if (memcmp(hi->disks[k].store_id, src->store_id, 16) == 0) {
                    const struct hbs_iostat_row *ir = &hi->disks[k];
                    dst[d].have_iostat = 1;
                    dst[d].read_ops = ir->read_ops;
                    dst[d].write_ops = ir->write_ops;
                    dst[d].sync_ops = ir->sync_ops;
                    dst[d].read_bytes = ir->read_bytes;
                    dst[d].write_bytes = ir->write_bytes;
                    dst[d].read_wait_ns = ir->read_wait_ns;
                    dst[d].write_wait_ns = ir->write_wait_ns;
                    dst[d].sync_wait_ns = ir->sync_wait_ns;
                    dst[d].active_reads = ir->active_reads;
                    dst[d].active_writes = ir->active_writes;
                    dst[d].queued_reads = ir->queued_reads;
                    dst[d].queued_writes = ir->queued_writes;
                    break;
                }
            }
        }
    }
    m->disks = dst;
    m->ndisks = nd;
    *d_off += nd;
}

static void ui_hb_drop(struct ui_hb_box *box)
{
    if (!box)
        return;
    int last = 0;
    pthread_mutex_lock(&g_ui_hb_mu);
    if (box->refs > 0 && --box->refs == 0)
        last = 1;
    pthread_mutex_unlock(&g_ui_hb_mu);
    if (last)
        free(box);
}

static void cluster_ui_hb_publish(uint64_t now)
{
    int is_voter = 0;
    if (C.r) {
        const raft_member *rm = raft_config_find(raft_get_config(C.r), C.id);
        if (rm && !rm->learner)
            is_voter = 1;
    }
    uint8_t scope = is_voter ? 2u : (C.have_node ? 1u : 0u);
    uint32_t nm = 0, nd_total = 0;
    int self_in_heard = 0;
    if (scope == 2) {
        for (size_t i = 0; i < C.nheard; i++) {
            if (C.have_node && C.heard[i].id == C.id)
                self_in_heard = 1;
            const struct hbs_disks *hd = creport_heard_get(&C.heard[i].ext, HBS_DISKS);
            if (hd && hd->ndisks > 0)
                nd_total += hd->ndisks <= META_DISKS_MAX ? hd->ndisks : META_DISKS_MAX;
            nm++;
        }
        if (C.have_node && !self_in_heard)
            nm++;
    } else if (scope == 1) {
        nm = 1;
        struct heard *h = heard_get(C.id);
        const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
        if (hd && hd->ndisks > 0)
            nd_total = hd->ndisks <= META_DISKS_MAX ? hd->ndisks : META_DISKS_MAX;
    }
    size_t hdr_sz = (sizeof(struct ui_hb_box) + 7u) & ~(size_t)7u;
    size_t mem_sz = (size_t)nm * sizeof(struct cluster_ui_member_hb);
    size_t dsk_sz = (size_t)nd_total * sizeof(struct cluster_ui_disk_hb);
    uint8_t *raw = calloc(1, hdr_sz + mem_sz + dsk_sz);
    if (!raw)
        return;
    struct ui_hb_box *box = (struct ui_hb_box *)(void *)raw;
    struct cluster_ui_member_hb *mems = nm ? (struct cluster_ui_member_hb *)(void *)(raw + hdr_sz) : NULL;
    struct cluster_ui_disk_hb *dsks = nd_total ? (struct cluster_ui_disk_hb *)(void *)(raw + hdr_sz + mem_sz) : NULL;
    uint32_t mo = 0, d_off = 0;

    if (scope == 2) {
        for (size_t i = 0; i < C.nheard && mo < nm; i++) {
            const struct heard *h = &C.heard[i];
            struct cluster_ui_member_hb *m = &mems[mo++];
            m->id = h->id;
            if (C.have_node && h->id == C.id) {
                m->heard_age_ms = 0;
                m->opening = (uint8_t)(atomic_load_explicit(&g_hb_opening, memory_order_relaxed) != 0);
                m->failstop = (uint8_t)(atomic_load_explicit(&g_hb_failstop, memory_order_relaxed) != 0);
                m->fill_pct = atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed);
                m->chunk_stores = atomic_load_explicit(&g_chunk_stores, memory_order_relaxed);
            } else {
                uint64_t last = heard_ns(h->id, now);
                m->heard_age_ms = last ? since(now, last) / MS : UINT64_MAX;
                m->opening = h->opening;
                m->failstop = h->failstop;
                m->fill_pct = h->fill_pct;
                m->chunk_stores = h->have_stores ? h->chunk_stores : 0;
            }
            copy_hbs_disks(m, creport_heard_get(&h->ext, HBS_DISKS), creport_heard_get(&h->ext, HBS_IOSTAT), dsks,
                           nd_total, &d_off);
        }
        if (C.have_node && !self_in_heard && mo < nm) {
            struct cluster_ui_member_hb *m = &mems[mo++];
            m->id = C.id;
            m->heard_age_ms = 0;
            m->opening = (uint8_t)(atomic_load_explicit(&g_hb_opening, memory_order_relaxed) != 0);
            m->failstop = (uint8_t)(atomic_load_explicit(&g_hb_failstop, memory_order_relaxed) != 0);
            m->fill_pct = atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed);
            m->chunk_stores = atomic_load_explicit(&g_chunk_stores, memory_order_relaxed);
        }
    } else if (scope == 1 && mo < nm) {
        struct heard *h = heard_get(C.id);
        struct cluster_ui_member_hb *m = &mems[mo++];
        m->id = C.id;
        m->heard_age_ms = 0;
        m->opening = (uint8_t)(atomic_load_explicit(&g_hb_opening, memory_order_relaxed) != 0);
        m->failstop = (uint8_t)(atomic_load_explicit(&g_hb_failstop, memory_order_relaxed) != 0);
        m->fill_pct = atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed);
        m->chunk_stores = atomic_load_explicit(&g_chunk_stores, memory_order_relaxed);
        copy_hbs_disks(m, h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL,
                       h ? creport_heard_get(&h->ext, HBS_IOSTAT) : NULL, dsks, nd_total, &d_off);
    }

    box->refs = 1;
    box->pub.scope = scope;
    box->pub.nmembers = mo;
    box->pub.members = mems;

    struct ui_hb_box *old = NULL;
    pthread_mutex_lock(&g_ui_hb_mu);
    old = g_ui_hb_cur;
    g_ui_hb_cur = box;
    pthread_mutex_unlock(&g_ui_hb_mu);
    ui_hb_drop(old);
}

const struct cluster_ui_hb_snap *cluster_ui_hb_get(void)
{
    pthread_mutex_lock(&g_ui_hb_mu);
    struct ui_hb_box *box = g_ui_hb_cur;
    if (box)
        box->refs++;
    pthread_mutex_unlock(&g_ui_hb_mu);
    return box ? &box->pub : NULL;
}

void cluster_ui_hb_free(const struct cluster_ui_hb_snap *snap)
{
    if (!snap)
        return;
    struct ui_hb_box *box = (struct ui_hb_box *)((uint8_t *)(uintptr_t)snap - offsetof(struct ui_hb_box, pub));
    ui_hb_drop(box);
}

static void cluster_ui_hb_clear(void)
{
    atomic_store_explicit(&g_ui_hb_on, 0, memory_order_release);
    struct ui_hb_box *old = NULL;
    pthread_mutex_lock(&g_ui_hb_mu);
    old = g_ui_hb_cur;
    g_ui_hb_cur = NULL;
    pthread_mutex_unlock(&g_ui_hb_mu);
    ui_hb_drop(old);
    g_ui_hb_next_ns = 0;
}

void cluster_metrics_get(struct cluster_metrics_snap *out)
{
    if (!out)
        return;
    uint64_t lease_until = 0;
    int valid = 0;
    pthread_mutex_lock(&g_cm_mu);
    if (g_cm_valid) {
        *out = g_cm_snap;
        lease_until = g_cm_lease_until;
        valid = 1;
    } else {
        memset(out, 0, sizeof *out);
    }
    pthread_mutex_unlock(&g_cm_mu);
    out->out_guard_passed = cluster_out_guard_passed();
    if (valid) {
        if (out->raft_leader)
            out->raft_quorum = (lease_until == UINT64_MAX || mono_ns() < lease_until) ? 1 : 0;
        else
            out->raft_quorum = cluster_lease_valid() ? 1 : 0;
    }
}

/* R8 (D9): the floor of cluster_copy_caught_up: the Raft leader's commit index heard last and the time (iso_now_ns)
 * until which no other leader can have committed past it: the lease that heartbeat gave (from its send time, never
 * its arrival), at most 2 s. The cluster thread raises it; any thread reads it lock-free (single-writer seqlock with
 * atomic payload fields for race-free C11/TSan concurrent reads) and checks the deadline itself, so a stalled cluster
 * loop turns the answer to 0 once the lease has run out, while a new leader may commit a new epoch. */
static struct {
    _Alignas(64) _Atomic uint64_t seq;
    _Atomic uint64_t floor;
    _Atomic uint64_t until;
} cfl;
_Static_assert(sizeof(cfl) == 64, "cfl must occupy a full cache line");

static void copy_floor_note(uint64_t commit, uint64_t until)
{
    uint64_t cur_floor = atomic_load_explicit(&cfl.floor, memory_order_relaxed);
    uint64_t cur_until = atomic_load_explicit(&cfl.until, memory_order_relaxed);
    if (commit <= cur_floor && until <= cur_until)
        return;
    uint64_t s = atomic_load_explicit(&cfl.seq, memory_order_relaxed);
    atomic_store_explicit(&cfl.seq, s + 1, memory_order_relaxed);
    atomic_thread_fence(memory_order_release);
    if (commit > cur_floor) /* the leader's commit index only grows; a late ack of an older beat must not lower it */
        atomic_store_explicit(&cfl.floor, commit, memory_order_relaxed);
    if (until > cur_until)
        atomic_store_explicit(&cfl.until, until, memory_order_relaxed);
    atomic_store_explicit(&cfl.seq, s + 2, memory_order_release);
}

int cluster_copy_caught_up_at(const struct cluster_copy *c)
{
    if (!c)
        return 0;
    uint64_t floor, until;
    for (;;) {
        uint64_t s1 = atomic_load_explicit(&cfl.seq, memory_order_acquire);
        if (!(s1 & 1)) {
            floor = atomic_load_explicit(&cfl.floor, memory_order_relaxed);
            until = atomic_load_explicit(&cfl.until, memory_order_relaxed);
            atomic_thread_fence(memory_order_acquire);
            if (atomic_load_explicit(&cfl.seq, memory_order_relaxed) == s1)
                break;
        }
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__)
        __asm__ volatile("yield" ::: "memory");
#endif
    }
    if (!floor || (c->applied < floor && cl_mutant() != CLM_COPYNOFLOOR))
        return 0;
    return iso_now_ns() < until || cl_mutant() == CLM_COPYNODEADLINE;
}

int cluster_copy_caught_up(void)
{
    const struct cluster_copy *c = cluster_copy_get();
    int ok = cluster_copy_caught_up_at(c);
    if (c)
        cluster_copy_put(c);
    return ok;
}

/* The sections of a heartbeat from r->off on, into h. Sets r->bad on a malformed one. An unknown type is skipped. */
static void heard_sections(struct heard *h, struct rd *r, uint64_t now)
{
    h->have_stores = 0; /* a beat without the section (a build before R8) reports no stores */
    free(h->fills);     /* a beat without HBS_FILL reports no active fills (never retain stale entries) */
    h->fills = NULL;
    h->nfills = 0;
    free(h->live_objs); /* a beat without HBS_LIVE_OBJS reports no live-object vector */
    h->live_objs = NULL;
    h->nlive_objs = 0;
    creport_heard_clear(&h->ext); /* replace & free prior registered custom sections on each beat */
    while (!r->bad && r->off < r->len) {
        uint32_t type = get8(r);
        type |= (uint32_t)get8(r) << 8;
        uint32_t len = get32(r);
        if (r->bad || !need(r, len)) {
            r->bad = 1;
            return;
        }
        struct rd s = {r->p + r->off, len, 0, 0};
        r->off += len;
        if (type == HBS_LEASE) {
            uint64_t t = get64(&s);
            if (s.bad) {
                r->bad = 1;
                return;
            }
            h->send_ns = t;
        } else if (type == HBS_UNREACH) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_UNREACH || (size_t)n * 8 > len) {
                r->bad = 1;
                return;
            }
            for (uint32_t i = 0; i < n; i++) {
                h->unreach[i].node = get32(&s);
                h->unreach[i].age_ms = get32(&s);
            }
            if (s.bad) {
                r->bad = 1;
                return;
            }
            h->nunreach = n;
        } else if (type == HBS_STORES) {
            uint32_t n = get32(&s);
            if (s.bad) {
                r->bad = 1;
                return;
            }
            h->have_stores = 1;
            h->chunk_stores = n;
        } else if (type == HBS_ISR) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_ISR || (size_t)n * 32 > len) {
                r->bad = 1;
                return;
            }
            for (uint32_t i = 0; i < n && !s.bad; i++) {
                struct cluster_isr_req *q = &h->isr[i];
                q->volume = get32(&s);
                q->epoch = get64(&s);
                q->isr_version = get64(&s);
                q->commit = get64(&s);
                q->commit_epoch = 0;
                q->nisr = get32(&s);
                if (q->nisr > META_REPLICAS_MAX)
                    s.bad = 1;
                for (uint32_t k = 0; k < q->nisr && !s.bad; k++) {
                    q->node[k] = get32(&s);
                    q->rid[k] = get64(&s);
                }
            }
            if (s.bad) {
                h->nisr = 0;
                r->bad = 1;
                return;
            }
            h->nisr = n;
        } else if (type == HBS_ISR_EPOCH) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_ISR || (size_t)n * 8 > len) {
                r->bad = 1;
                return;
            }
            for (uint32_t i = 0; i < n && !s.bad; i++) {
                uint64_t ce = get64(&s);
                if (i < h->nisr)
                    h->isr[i].commit_epoch = ce;
            }
            if (s.bad) {
                r->bad = 1;
                return;
            }
        } else if (type == HBS_NODE) {
            uint8_t flags = get8(&s), dropped = get8(&s), rb = get8(&s);
            uint64_t fr = get64(&s);
            uint8_t opening = 0, failstop = 0, fill_pct = 0xff;
            if (!s.bad && s.off < s.len) {
                opening = get8(&s);
                failstop = get8(&s);
                fill_pct = get8(&s);
            }
            if (s.bad) {
                r->bad = 1;
                return;
            }
            h->flags = flags;
            h->core_dropped = dropped;
            h->read_barrier = rb;
            h->state_free = fr;
            h->opening = opening;
            h->failstop = failstop;
            h->fill_pct = fill_pct;
            h->have_flags = 1;
            int bad = !(flags & META_MF_VOTER_OK) || dropped;
            h->bad_ns = !bad ? 0 : h->bad_ns ? h->bad_ns : now;
        } else if (type == HBS_FILL) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_FILLS || (size_t)n * 33 > len) {
                r->bad = 1;
                return;
            }
            struct cluster_fill_report *nf = n ? calloc(n, sizeof *nf) : NULL;
            if (n && !nf)
                oom();
            for (uint32_t i = 0; i < n; i++) {
                nf[i].volume = get32(&s);
                nf[i].pos = get32(&s);
                nf[i].version = get64(&s);
                nf[i].done = get64(&s);
                nf[i].total = get64(&s);
                nf[i].whole = get8(&s);
            }
            if (s.bad) {
                free(nf);
                r->bad = 1;
                return;
            }
            free(h->fills);
            h->fills = nf;
            h->nfills = n;
        } else if (type == HBS_LIVE_OBJS) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_LIVE_VOLS || (size_t)n * 25 > len) {
                r->bad = 1;
                return;
            }
            struct cluster_live_objs_report *nl = n ? calloc(n, sizeof *nl) : NULL;
            if (n && !nl)
                oom();
            for (uint32_t i = 0; i < n && !s.bad; i++) {
                nl[i].volume = get32(&s);
                nl[i].epoch = get64(&s);
                nl[i].stripe_version = get64(&s);
                nl[i].overflow = get8(&s);
                nl[i].nsv = get32(&s);
                if (s.bad || nl[i].overflow > 1 || nl[i].nsv > META_LIVE_SV_MAX) {
                    s.bad = 1;
                    break;
                }
                for (uint32_t k = 0; k < nl[i].nsv; k++) {
                    nl[i].sv[k].stripe_version = get64(&s);
                    nl[i].sv[k].count = get64(&s);
                }
            }
            if (s.bad) {
                free(nl);
                r->bad = 1;
                return;
            }
            free(h->live_objs);
            h->live_objs = nl;
            h->nlive_objs = n;
        } else if (type == HBS_VOLUMES) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_VOLS || (size_t)n * 62 > len) {
                r->bad = 1;
                return;
            }
            struct cluster_vol_status *nv = calloc(n ? n : 1, sizeof *nv);
            if (!nv)
                oom();
            for (uint32_t i = 0; i < n; i++) {
                struct cluster_vol_report *v = &nv[i].v;
                v->volume = get32(&s);
                v->role = get8(&s);
                v->health = get8(&s);
                v->epoch = get64(&s);
                getstr(&s, v->domain, sizeof v->domain);
                v->series_len = get64(&s);
                v->states_len = get64(&s);
                v->fenced_age_ms = get64(&s);
                v->wal_seg = get64(&s);
                v->wal_off = get64(&s);
                v->rid = get64(&s);
                v->open_gen = get64(&s);
                v->open_nonce = get64(&s);
                if (v->health == CL_HEALTH_RECOVERING) {
                    /* Preserve any active local-fault timer across snapshot install/reopen so repeated failed
                     * installs cannot keep resetting fault_s and starving D6 fault escalation. */
                    for (uint32_t j = 0; j < h->nvols; j++)
                        if (h->vols[j].v.volume == v->volume && h->vols[j].fault_ns &&
                            !strcmp(h->vols[j].v.domain, v->domain))
                            nv[i].fault_ns = h->vols[j].fault_ns;
                    continue;
                }
                if (v->health != CL_HEALTH_LOCAL_FAULT && v->health != CL_HEALTH_DOMAIN_FAULT)
                    continue;
                /* the timer of a (volume, domain) fault runs from the first report of it and breaks on a report
                 * without it (M6); the leader reads it as `local_fault_s` */
                nv[i].fault_ns = now;
                for (uint32_t j = 0; j < h->nvols; j++)
                    if (h->vols[j].v.volume == v->volume && h->vols[j].fault_ns &&
                        !strcmp(h->vols[j].v.domain, v->domain))
                        nv[i].fault_ns = h->vols[j].fault_ns;
            }
            /* R9 (D6): optional trailing array of n fault_reason bytes (backward-compatible with older senders). */
            if (!s.bad && s.off < s.len) {
                for (uint32_t i = 0; i < n; i++)
                    nv[i].v.fault_reason = get8(&s);
            }
            /* R13 (D14): optional trailing array of n 16-byte disk store_ids (backward-compatible with older senders). */
            if (!s.bad && s.off < s.len) {
                for (uint32_t i = 0; i < n; i++)
                    getbytes(&s, nv[i].v.store_id, 16);
            }
            /* R9 (D13): optional trailing array of n (log_start, log_end) pairs (backward-compatible). */
            if (!s.bad && s.off < s.len) {
                for (uint32_t i = 0; i < n; i++) {
                    nv[i].v.log_start = get64(&s);
                    nv[i].v.log_end = get64(&s);
                }
            }
            if (s.bad) {
                free(nv);
                r->bad = 1;
                return;
            }
            free(h->vols);
            h->vols = nv;
            h->nvols = n;
        } else if (type == HBS_DOMAINS) {
            uint32_t n = get32(&s);
            if (s.bad || n > CLUSTER_REPORT_DOMS || (size_t)n * 3 > len) {
                r->bad = 1;
                return;
            }
            struct cluster_dom_report *nd = calloc(n ? n : 1, sizeof *nd);
            if (!nd)
                oom();
            for (uint32_t i = 0; i < n; i++) {
                getstr(&s, nd[i].name, sizeof nd[i].name);
                nd[i].state = get8(&s);
            }
            if (s.bad) {
                free(nd);
                r->bad = 1;
                return;
            }
            free(h->doms);
            h->doms = nd;
            h->ndoms = n;
        } else {
            /* Custom registered heartbeat sections (server/creport.h): unknown types (1) and malformed custom
             * payloads (-1, counted in creport_sec_decode_errors) are skipped so one module's decoder bug or
             * version skew never drops the rest of the heartbeat (lease, ISR, volumes). */
            (void)creport_sec_decode_into(&h->ext, (uint16_t)type, h->id, s.p, s.len);
        }
    }
    if (!r->bad) {
        const struct cluster_build_info *bi = creport_heard_get(&h->ext, HBS_BUILD);
        member_build_update(h->id, h->inc, bi);
        refresh_builds_mixed(now);
    }
}

/* when this server last heard `h`, 0 never, moved later by the time this thread did not run since (C.stopped_ns): a
 * stop of the process (a VM pause, SIGSTOP) or a stall of its loop is no silence of the members, whose heartbeats wait
 * unread in its sockets. Without it a Raft leader stopped for longer than node_timeout ran member_states on the first
 * pass after it, before its poll read a heartbeat, and proposed every member down: a failover for a stop of every
 * server (test_cluster jointpause, CI under TSan, 2026-12-05). Only liveness moves: a member's lease runs on its own
 * clock and promote_safe_ns still counts from the last grant (test_cluster loopstall, mutant stopsilence). */
static uint64_t heard_at(const struct heard *h, uint64_t now)
{
    if (!h || !h->ns)
        return 0;
    uint64_t t = h->ns;
    if (cl_mutant() != CLM_STOPSILENCE)
        t += C.stopped_ns - h->stop_at;
    return t < now ? t : now;
}

/* when this server last heard `id` (now for itself), 0 never (heard_at) */
static uint64_t heard_ns(uint32_t id, uint64_t now)
{
    if (id == C.id)
        return now;
    return heard_at(heard_get(id), now);
}

static void pend_add(uint64_t conn, uint32_t reqid, uint32_t member, uint64_t index, uint64_t term, int is_out)
{
    if (C.npend == C.cappend) {
        C.cappend = C.cappend ? C.cappend * 2 : 16;
        C.pend = realloc(C.pend, C.cappend * sizeof *C.pend);
        if (!C.pend)
            oom();
    }
    C.pend[C.npend++] = (struct pend){conn,        reqid,         member, index, term, C.pend_join,
                                      C.pend_volume, C.pend_user, is_out, C.pend_settings, C.pend_text};
    C.pend_user = NULL;
    C.pend_text = NULL;
    C.pend_settings = 0;
}

static void send_join(struct conn *d, uint32_t id);

/* a user op applied here as entry `index` (C.sm is at it): its reply waits for the members (users_duty) */
static void uwait_add(const struct pend *p, uint64_t index)
{
    uint32_t uid = p->user->uid;
    const struct meta_user *u = meta_user(&C.sm, p->user->name);
    if (u)
        uid = u->uid; /* a put's: assigned at this apply when the user is new */
    if (C.nuwait == C.capuwait) {
        C.capuwait = C.capuwait ? C.capuwait * 2 : 8;
        C.uwait = realloc(C.uwait, C.capuwait * sizeof *C.uwait);
        if (!C.uwait)
            oom();
    }
    C.uwait[C.nuwait++] = (struct uwait){p->conn, p->reqid, uid, index,
                                         iso_now_ns() + (uint64_t)p->user->wait_ms * MS};
}

/* entry `index` (`term`) applied with the first operation's result rc0: answer whoever waited for it */
static void pend_applied(uint64_t index, uint64_t term, int rc0)
{
    int fire_out_cp = 0;
    for (size_t i = 0; i < C.npend;) {
        struct pend *p = &C.pend[i];
        if (p->index <= index) {
            int rc = p->index == index && p->term == term ? rc0 : CLUSTER_ERR_RETRY;
            if (p->is_out && rc == 0)
                fire_out_cp = 1;
            struct conn *d = p->join ? conn_by_serial(p->join) : NULL;
            if (p->user) {
                if (p->conn && rc == 0)
                    uwait_add(p, index);
                else if (p->conn)
                    admin_reply(p->conn, p->reqid, rc, NULL, 0);
                free(p->user);
            } else if (d && rc == 0)
                send_join(d, p->member); /* committed: now the server may learn its id; it answers the CLI */
            else if (p->conn && p->volume && rc == 0) {
                uint8_t nb[4] = {(uint8_t)(p->volume - 1), (uint8_t)((p->volume - 1) >> 8),
                                 (uint8_t)((p->volume - 1) >> 16), (uint8_t)((p->volume - 1) >> 24)};
                admin_reply(p->conn, p->reqid, 0, nb, 4);
            } else if (p->conn) {
                int rcode = p->join && rc == 0 ? CLUSTER_ERR_UNREACHABLE : rc;
                if (p->is_settings) {
                    char sb[600];
                    if (rcode == 0) {
                        int n = snprintf(sb, sizeof sb, "settings updated (version %" PRIu64 "): %s",
                                         C.sm.settings_version, p->text && p->text[0] ? p->text : "(unchanged)");
                        admin_reply(p->conn, p->reqid, 0, sb, n > 0 ? ((size_t)n < sizeof sb ? (size_t)n : sizeof sb - 1) : 0);
                    } else if (rcode == META_ERR_STALE) {
                        int n = snprintf(sb, sizeof sb,
                                         "STALE: settings changed concurrently (current version is %" PRIu64 "); retry",
                                         C.sm.settings_version);
                        admin_reply(p->conn, p->reqid, rcode, sb,
                                    n > 0 ? ((size_t)n < sizeof sb ? (size_t)n : sizeof sb - 1) : 0);
                    } else {
                        admin_reply(p->conn, p->reqid, rcode, NULL, 0);
                    }
                } else {
                    const char *txt = rcode == 0 ? p->text : NULL;
                    admin_reply(p->conn, p->reqid, rcode, txt, txt ? strlen(txt) : 0);
                }
            }
            free(p->text);
            if (d && rc != 0)
                d->dead = 1;
            C.pend[i] = C.pend[--C.npend];
        } else {
            i++;
        }
    }
    if (fire_out_cp)
        crash_point(CP_OUT_PROPOSED);
}

static int pend_member(uint32_t member)
{
    for (size_t i = 0; i < C.npend; i++)
        if (C.pend[i].member == member)
            return 1;
    return 0;
}

/* ------------------------------------------------------------------ the watch ring and stream */

static void ring_reset(void)
{
    for (unsigned i = 0; i < RING; i++) {
        free(C.ring[i].data);
        C.ring[i].data = NULL;
    }
    C.ring_first = C.ring_last = 0;
    C.ring_bytes = 0;
}

static void ring_drop_first(void)
{
    struct ring_e *e = &C.ring[C.ring_first % RING];
    C.ring_bytes -= e->len;
    free(e->data);
    e->data = NULL;
    e->len = 0;
    C.ring_first++;
}

static void ring_push(uint64_t index, uint64_t term, uint8_t type, const void *data, uint32_t len)
{
    if (C.ring_last && index != C.ring_last + 1)
        ring_reset();
    if (C.ring_first && index - C.ring_first >= RING)
        ring_drop_first(); /* the slot `index` takes */
    struct ring_e *e = &C.ring[index % RING];
    free(e->data);
    e->data = NULL;
    if (len) {
        e->data = malloc(len);
        if (!e->data)
            oom();
        memcpy(e->data, data, len);
    }
    *e = (struct ring_e){index, term, type, len, e->data};
    C.ring_bytes += len;
    C.ring_last = index;
    if (!C.ring_first)
        C.ring_first = index;
    if (C.ring_bytes > C.ring_max && C.ring_first < C.ring_last && !C.ring_said) {
        C.ring_said = 1;
        say("the watch ring holds %" PRIu64 " bytes, over its %" PRIu64 ": the oldest entries go (said once)",
            C.ring_bytes, C.ring_max);
    }
    while (C.ring_bytes > C.ring_max && C.ring_first < C.ring_last)
        ring_drop_first();
}

static void send_entry(struct conn *c, uint64_t index, uint64_t term, uint8_t type, const void *data, uint32_t len)
{
    frame_begin(&C.fb, F_WATCH_ENTRY);
    put64(&C.fb, index);
    put64(&C.fb, term);
    put8(&C.fb, type);
    put(&C.fb, data, len);
    frame_end(&C.fb);
    conn_send(c, 0);
}

static void send_snap(struct conn *c)
{
    uint8_t *img;
    size_t len;
    if (meta_snapshot_encode(&C.sm, &img, &len) != META_OK)
        oom();
    frame_begin(&C.fb, F_WATCH_SNAP);
    put(&C.fb, img, len);
    frame_end(&C.fb);
    free(img);
    conn_send(c, 0);
}

static void serve_watch(struct conn *c, uint64_t from)
{
    c->watch_served = 1;
    if (from <= 1) {
        /* a server with nothing: the image, which holds what no entry does (the first configuration) */
        send_snap(c);
        return;
    }
    if (from == C.sm.applied + 1)
        return;
    if (C.ring_first && C.ring_last == C.sm.applied && from >= C.ring_first && from <= C.ring_last) {
        for (uint64_t i = from; i <= C.ring_last && !c->dead; i++) {
            struct ring_e *e = &C.ring[i % RING];
            send_entry(c, e->index, e->term, e->type, e->data, e->len);
        }
        return;
    }
    send_snap(c);
}

/* R9 (r9-return; E28, D13): tracks active EC stripe fills and log moves created while the previous holder was
 * META_OUT/META_DOWN (with replaced_by == 0), so place_return takes back only OUT/DOWN evictions and never undoes
 * intentional drains, replaces, UP operator moves, or its own take-backs. Maintained across all voters via apply_entry
 * (fast-pathed to STRIPE_SET / REPLICA_ADD entries) so leader failover preserves candidates; snapshot rebuilds seed
 * candidates whose previous holder is still META_OUT/META_DOWN. */
static struct place_return_cand *g_ret_cands;
static size_t g_nret_cands, g_cap_ret_cands;

static void ret_cands_clear(void)
{
    free(g_ret_cands);
    g_ret_cands = NULL;
    g_nret_cands = g_cap_ret_cands = 0;
}

static void ret_cands_add(uint32_t volume, uint32_t pos, uint32_t prev_node, uint64_t version, uint8_t is_log)
{
    for (size_t i = 0; i < g_nret_cands; i++) {
        const struct place_return_cand *c = &g_ret_cands[i];
        if (c->is_log == is_log && c->volume == volume && c->prev_node == prev_node && c->version == version &&
            (is_log || c->pos == pos))
            return;
    }
    if (g_nret_cands == g_cap_ret_cands) {
        size_t ncap = g_cap_ret_cands ? g_cap_ret_cands * 2 : 16;
        struct place_return_cand *nc = realloc(g_ret_cands, ncap * sizeof *nc);
        if (!nc)
            oom();
        g_ret_cands = nc;
        g_cap_ret_cands = ncap;
    }
    g_ret_cands[g_nret_cands++] = (struct place_return_cand){
        .volume = volume,
        .pos = pos,
        .prev_node = prev_node,
        .version = version,
        .is_log = is_log,
    };
}

static void ret_cands_prune(const struct meta_state *sm)
{
    size_t w = 0;
    for (size_t i = 0; i < g_nret_cands; i++) {
        struct place_return_cand c = g_ret_cands[i];
        const struct meta_volume *v = meta_volume(sm, c.volume);
        if (!v)
            continue;
        int keep = 0;
        if (c.is_log) {
            for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
                if (v->rep[k].learner && v->rep[k].replaces == c.prev_node && v->rep[k].rid == c.version) {
                    keep = 1;
                    break;
                }
            }
        } else if (v->redundancy == META_RED_EC && c.pos < v->nstripe && c.pos < META_STRIPE_MAX) {
            if (v->stripe_pos[c.pos].retired_ver == 0 && v->stripe_pos[c.pos].prev == c.prev_node &&
                v->stripe[c.pos] != c.prev_node && v->stripe_pos[c.pos].set_ver == c.version)
                keep = 1;
        }
        if (keep)
            g_ret_cands[w++] = c;
    }
    g_nret_cands = w;
}

static void ret_cands_rebuild(const struct meta_state *sm)
{
    g_nret_cands = 0;
    if (!sm || !sm->initialised)
        return;
    for (uint32_t vi = 0; vi < sm->nvolumes; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        if (v->redundancy == META_RED_EC) {
            for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                if (v->stripe_pos[p].retired_ver != 0)
                    continue;
                uint32_t prev = v->stripe_pos[p].prev;
                if (!prev || prev == v->stripe[p])
                    continue;
                const struct meta_member *mb = meta_member(sm, prev);
                if (mb && (mb->state == META_OUT || mb->state == META_DOWN) && mb->replaced_by == 0)
                    ret_cands_add(v->number, p, prev, v->stripe_pos[p].set_ver, 0);
            }
        }
        for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
            if (!v->rep[k].learner || !v->rep[k].replaces)
                continue;
            const struct meta_member *mb = meta_member(sm, v->rep[k].replaces);
            if (mb && (mb->state == META_OUT || mb->state == META_DOWN) && mb->replaced_by == 0)
                ret_cands_add(v->number, 0, v->rep[k].replaces, v->rep[k].rid, 1);
        }
    }
}

struct ret_pre_mem {
    uint32_t id;
    uint8_t state;
    uint32_t replaced_by;
};

struct ret_pre_vol {
    uint32_t number;
    uint32_t nstripe;
    uint64_t set_ver[META_STRIPE_MAX];
    uint32_t nrep;
    uint64_t rids[META_REPLICAS_MAX];
};

static int ret_pre_was_out_or_down(const struct ret_pre_mem *pm, uint32_t nm, uint32_t id)
{
    for (uint32_t i = 0; i < nm; i++)
        if (pm[i].id == id)
            return (pm[i].state == META_OUT || pm[i].state == META_DOWN) && pm[i].replaced_by == 0;
    return 0;
}

static void ret_cands_after_apply(const struct meta_state *sm, const struct ret_pre_mem *pm, uint32_t nm,
                                  const struct ret_pre_vol *pv, uint32_t nv)
{
    for (uint32_t vi = 0; vi < sm->nvolumes; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        const struct ret_pre_vol *oldv = NULL;
        for (uint32_t j = 0; j < nv; j++) {
            if (pv[j].number == v->number) {
                oldv = &pv[j];
                break;
            }
        }
        if (v->redundancy == META_RED_EC) {
            for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                if (v->stripe_pos[p].retired_ver != 0 || v->stripe_pos[p].state != META_STRIPE_FILLING)
                    continue;
                uint32_t prev = v->stripe_pos[p].prev;
                if (!prev || prev == v->stripe[p])
                    continue;
                if (oldv && p < oldv->nstripe && oldv->set_ver[p] == v->stripe_pos[p].set_ver)
                    continue;
                if (ret_pre_was_out_or_down(pm, nm, prev))
                    ret_cands_add(v->number, p, prev, v->stripe_pos[p].set_ver, 0);
            }
        }
        for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
            if (!v->rep[k].learner || !v->rep[k].replaces)
                continue;
            int existed = 0;
            for (uint32_t j = 0; oldv && j < oldv->nrep; j++) {
                if (oldv->rids[j] == v->rep[k].rid) {
                    existed = 1;
                    break;
                }
            }
            if (!existed && ret_pre_was_out_or_down(pm, nm, v->rep[k].replaces))
                ret_cands_add(v->number, 0, v->rep[k].replaces, v->rep[k].rid, 1);
        }
    }
    ret_cands_prune(sm);
}

/* the state was replaced (a RESTORE, a snapshot from the watch stream): everyone watching starts from it */
static void state_replaced(void)
{
    C.ndiv_acked = 0;
#ifdef TSDB_TEST_BUMP
    (void)test_bump_rules_mask();
#endif
    ret_cands_rebuild(&C.sm);
    cprepare_state_replaced(&C.sm);
    ring_reset();
    for (size_t i = 0; i < C.nconns; i++)
        if (C.conns[i]->watch_served && !C.conns[i]->dead)
            send_snap(C.conns[i]);
}

/* an entry to `m`; for the server's own state (`own`) also to the ring, the watchers and the waiting replies */
static void apply_entry(struct meta_state *m, int own, uint64_t index, uint64_t term, uint8_t type, const void *data,
                        uint32_t len)
{
    int rcs[8];
    for (size_t i = 0; i < sizeof rcs / sizeof rcs[0]; i++)
        rcs[i] = META_OK;
    int rc0 = CLUSTER_ERR_RETRY;
    struct ret_pre_mem *pre_m = NULL;
    struct ret_pre_vol *pre_v = NULL;
    uint32_t pre_nm = 0, pre_nv = 0;
    const uint64_t ret_op_mask = (1ull << META_OP_STRIPE_SET) | (1ull << META_OP_REPLICA_ADD);
    int may_add_ret = own && type == RAFT_ENTRY_NORMAL && m->initialised &&
                      meta_entry_has_op_mask(data, len, ret_op_mask);
    int has_dom_op = own && type == RAFT_ENTRY_NORMAL && C.ndiv_acked > 0 &&
                     meta_entry_has_op_mask(data, len, 1ull << META_OP_DOMAIN_STATE);
    if (may_add_ret) {
        pre_nm = m->nmembers;
        pre_nv = m->nvolumes;
        if (pre_nm) {
            pre_m = malloc((size_t)pre_nm * sizeof *pre_m);
            if (!pre_m)
                oom();
            for (uint32_t i = 0; i < pre_nm; i++)
                pre_m[i] = (struct ret_pre_mem){
                    .id = m->members[i].id,
                    .state = m->members[i].state,
                    .replaced_by = m->members[i].replaced_by,
                };
        }
        if (pre_nv) {
            pre_v = calloc(pre_nv, sizeof *pre_v);
            if (!pre_v)
                oom();
            for (uint32_t i = 0; i < pre_nv; i++) {
                const struct meta_volume *v = &m->volumes[i];
                pre_v[i].number = v->number;
                pre_v[i].nstripe = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
                for (uint32_t p = 0; p < pre_v[i].nstripe; p++)
                    pre_v[i].set_ver[p] = v->stripe_pos[p].set_ver;
                pre_v[i].nrep = v->nrep <= META_REPLICAS_MAX ? v->nrep : META_REPLICAS_MAX;
                for (uint32_t k = 0; k < pre_v[i].nrep; k++)
                    pre_v[i].rids[k] = v->rep[k].rid;
            }
        }
    }
    uint8_t prev_restore_active = m->restore_active;
    if (type == RAFT_ENTRY_NORMAL) {
        int arc = meta_apply(m, index, term, data, len, rcs, sizeof rcs / sizeof rcs[0]);
        if (arc != META_OK) {
            free(pre_m);
            free(pre_v);
            if (arc == META_ERR_LEVEL)
                fail_stop_level(meta_need_level(m));
            if (meta_entry_older(data, len))
                fail_stop("entry %" PRIu64 " (term %" PRIu64 ") was written by a build of metadata snapshot version %d "
                          "or older and this build reads version %d — " STATEVER_WINDOW_MSG, index, term,
                          META_SNAP_VERSION - 1, META_SNAP_VERSION);
            fail_stop("entry %" PRIu64 " (term %" PRIu64 ") does not decode: this build cannot apply it", index,
                      term);
        }
        rc0 = rcs[0];
        if (may_add_ret && m->initialised)
            ret_cands_after_apply(m, pre_m, pre_nm, pre_v, pre_nv);
        else if (own && g_nret_cands > 0 && m->initialised)
            ret_cands_prune(m);
        if (own && rc0 == META_OK && C.r && raft_get_role(C.r) == RAFT_LEADER)
            for (size_t i = 1; i < sizeof rcs / sizeof rcs[0]; i++)
                if (rcs[i] != META_OK)
                    say("entry %" PRIu64 " secondary op %zu refused: %s", index, i, meta_strerror(rcs[i]));
        if (own) {
            restore_on_applied(m, prev_restore_active);
            if (has_dom_op)
                C.ndiv_acked = 0;
        }
    } else {
        meta_apply_other(m, index, term, type == RAFT_ENTRY_CONFIG ? data : NULL,
                         type == RAFT_ENTRY_CONFIG ? len : 0);
    }
    free(pre_m);
    free(pre_v);
    if (!own)
        return;
    cprepare_observe(m);
#ifdef TSDB_TEST_BUMP
    (void)test_bump_rules_mask();
#endif
    if (C.vol_trace && type == RAFT_ENTRY_NORMAL)
        cmove_trace(m, index, C.voltracefile);
    ring_push(index, term, type, data, len);
    for (size_t i = 0; i < C.nconns; i++)
        if (C.conns[i]->watch_served && C.conns[i]->state == CS_READY && !C.conns[i]->dead)
            send_entry(C.conns[i], index, term, type, data, len);
    pend_applied(index, term, rc0);
}

/* ------------------------------------------------------------------ the core */

/* A fault of the Raft log or the hard state (item 3, M11). In a shared-mode deployment the data does not live with the
 * log, so it ends only this node's voter role: the core stops, a `retired` mark is written (this identity never boots
 * a core from these files again), the heartbeat reports core_dropped, and the node goes on as a watcher with its
 * volumes. Replicated mode keeps the fail-stop (the log and the data share disks). Returns 1 when the core was
 * dropped (the caller must not touch C.r or C.log), else it does not return. */
static int log_fault(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static int is_shared(void);

static void check_fault(void)
{
    char what[512];
    if (C.log && raft_log_fault(C.log, what, sizeof what))
        log_fault("the Raft log: %s", what);
    else if (C.r && raft_get_store_fault(C.r, what, sizeof what) != ISO_OK)
        log_fault("the Raft log: %s", what);
}

/* ------------------------------------------------------------------ the disk worker */

/* The worker takes jobs in order: a sync round's fdatasyncs (descriptors only, never the log) and a snapshot's durable
 * write. Everything that touches the log's own state (prepare, durable, compaction, the hard state) stays on the core
 * thread: the hard state's slot sequence is shared with the durable floor, which the Raft core's log does not guard. */
static void *dw_main(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&C.dw_mu);
    for (;;) {
        while (!C.dw_nq && !C.dw_stop)
            pthread_cond_wait(&C.dw_cv, &C.dw_mu);
        if (!C.dw_nq)
            break;
        struct djob j = C.dw_q[0];
        memmove(C.dw_q, C.dw_q + 1, (--C.dw_nq) * sizeof C.dw_q[0]);
        C.dw_busy = 1;
        pthread_mutex_unlock(&C.dw_mu);
        struct dres r = {.kind = j.kind, .gen = j.gen, .index = j.index, .term = j.term, .rgen = j.rgen,
                         .img = j.img, .len = j.len, .cfg = j.cfg};
        if (j.kind == DJ_SYNC) {
            while (C.stall_file && access(C.stallfile, F_OK) == 0 && !C.dw_stop)
                usleep(10000); /* a test's stalled disk */
            if (C.sync_delay_ms)
                usleep(C.sync_delay_ms * 1000u); /* a test's slow disk: appends land while a round is out */
            iso_err e = raft_log_sync_run(&j.sync);
            r.index = j.sync.index;
            r.term = j.sync.term;
            r.rc = e != ISO_OK || j.sync.err;
            r.err = j.sync.err ? j.sync.err : EIO;
            if (C.fail_file && access(C.failfile, F_OK) == 0) { /* a test's dying disk */
                r.rc = 1;
                r.err = EIO;
            }
        } else {
            r.rc = write_durable(j.kind == DJ_COPY ? C.copyfile : C.snapfile, j.img, j.len);
            r.err = errno;
            if (r.rc == 0 && j.fail_dirsync) {
                r.rc = -2;
                r.err = EIO;
            }
        }
        pthread_mutex_lock(&C.dw_mu);
        C.dw_busy = 0;
        if (C.dw_nr < DW_Q)
            C.dw_r[C.dw_nr++] = r;
        else
            free(r.img); /* cannot happen: the core thread has at most two jobs out */
        pthread_cond_broadcast(&C.dw_idle);
        ssize_t w = write(C.dw_pipe[1], "x", 1);
        (void)w;
    }
    pthread_mutex_unlock(&C.dw_mu);
    return NULL;
}

static int dw_start(void)
{
    if (C.dw_on)
        return 0;
    pthread_mutex_init(&C.dw_mu, NULL);
    pthread_cond_init(&C.dw_cv, NULL);
    pthread_cond_init(&C.dw_idle, NULL);
    if (pipe2(C.dw_pipe, O_CLOEXEC | O_NONBLOCK) != 0)
        return -1;
    C.dw_stop = 0;
    if (pthread_create(&C.dw_th, NULL, dw_main, NULL) != 0) {
        close(C.dw_pipe[0]);
        close(C.dw_pipe[1]);
        return -1;
    }
    C.dw_on = 1;
    return 0;
}

static void dw_submit(struct djob *j)
{
    j->gen = C.dw_gen;
    pthread_mutex_lock(&C.dw_mu);
    if (C.dw_nq == DW_Q)
        fail_stop("the disk worker's queue is full"); /* the core thread keeps at most two jobs out */
    C.dw_q[C.dw_nq++] = *j;
    pthread_cond_signal(&C.dw_cv);
    pthread_mutex_unlock(&C.dw_mu);
}

/* Waits until the worker has nothing queued or running (the core is about to go, or to rewrite the snapshot file:
 * what the worker holds must not land after that). Its results stay for dw_collect, which drops them by generation. */
static void dw_quiesce(void)
{
    if (!C.dw_on)
        return;
    pthread_mutex_lock(&C.dw_mu);
    while (C.dw_nq || C.dw_busy)
        pthread_cond_wait(&C.dw_idle, &C.dw_mu);
    pthread_mutex_unlock(&C.dw_mu);
}

/* The core was stopped or its log reset: what the worker was doing means nothing to the core that follows. */
static void dw_forget(void)
{
    dw_quiesce();
    C.dw_gen++;
    C.sync_since = 0;
    C.sync_again = 0;
    C.snap_out = 0;
}

static void dw_stop_thread(void)
{
    if (!C.dw_on)
        return;
    pthread_mutex_lock(&C.dw_mu);
    C.dw_stop = 1;
    pthread_cond_signal(&C.dw_cv);
    pthread_mutex_unlock(&C.dw_mu);
    pthread_join(C.dw_th, NULL);
    for (size_t i = 0; i < C.dw_nr; i++)
        free(C.dw_r[i].img);
    C.dw_nr = 0;
    close(C.dw_pipe[0]);
    close(C.dw_pipe[1]);
    C.dw_on = 0;
}

static void snap_done(struct dres *r);
static void copy_done(struct dres *r);
static void sync_round(void);

/* The results the worker has for the core thread, applied in order. */
static void dw_collect(void)
{
    if (!C.dw_on)
        return;
    char junk[64];
    while (read(C.dw_pipe[0], junk, sizeof junk) > 0)
        ;
    for (;;) {
        struct dres r;
        pthread_mutex_lock(&C.dw_mu);
        if (!C.dw_nr) {
            pthread_mutex_unlock(&C.dw_mu);
            return;
        }
        r = C.dw_r[0];
        memmove(C.dw_r, C.dw_r + 1, (--C.dw_nr) * sizeof C.dw_r[0]);
        pthread_mutex_unlock(&C.dw_mu);
        if (r.kind == DJ_COPY) { /* what the file holds is true whatever core came and went since */
            copy_done(&r);
            continue;
        }
        if (r.gen != C.dw_gen || !C.r) {
            free(r.img);
            continue;
        }
        if (r.kind == DJ_SYNC) {
            C.sync_since = 0;
            if (r.rc) {
                log_fault("syncing the Raft log in %s: %s", C.logdir, strerror(r.err));
                continue;
            }
            raft_log_durable(C.log, r.index, r.term);
            raft_persisted(C.r, r.index, r.term);
            if (C.sync_again) { /* entries were appended while this round ran, and the core asked only once */
                C.sync_again = 0;
                sync_round();
            }
        } else {
            snap_done(&r);
        }
    }
}

/* A sync round: the descriptors are taken here, the fdatasyncs run on the worker, and the core hears raft_persisted
 * from dw_collect. One round at a time: the core asks again for what was appended meanwhile. */
static void sync_round(void)
{
    if (C.sync_since) {
        C.sync_again = 1;
        return;
    }
    struct djob j = {.kind = DJ_SYNC};
    iso_err e = raft_log_sync_prepare(C.log, &j.sync);
    if (e != ISO_OK) {
        for (unsigned i = 0; i < j.sync.n; i++)
            close(j.sync.fds[i]);
        log_fault("syncing the Raft log in %s: %s", C.logdir, strerror(j.sync.err ? j.sync.err : EIO));
        return;
    }
    if (!j.sync.n && !j.sync.err) { /* nothing to sync: done at once */
        raft_log_durable(C.log, j.sync.index, j.sync.term);
        raft_persisted(C.r, j.sync.index, j.sync.term);
        return;
    }
    C.sync_since = iso_now_ns();
    dw_submit(&j);
}

static int config_of(const struct meta_state *m, raft_config *c)
{
    c->n = 0;
    return m->config_len && raft_config_decode(m->config, m->config_len, c);
}

static void take_snapshot(void)
{
    if (C.snap_out)
        return;
    struct djob j = {.kind = DJ_SNAP};
    if (!config_of(&C.sm, &j.cfg))
        return;
    if (meta_snapshot_encode(&C.sm, &j.img, &j.len) != META_OK)
        oom();
    j.index = C.sm.applied;
    j.term = C.sm.applied_term;
    j.fail_dirsync = C.fail_snap_dirsync == 1 || (C.fail_snap_dirsync == 2 && access(C.faildirsyncfile, F_OK) == 0);
    C.snap_out = 1;
    dw_submit(&j);
}

/* The worker wrote the image (or failed to): the log is compacted onto it only now, as it was when this ran inline. */
static void snap_done(struct dres *r)
{
    C.snap_out = 0;
    if (r->rc == -2) { /* the new snapshot is named, maybe not durably: compacting on it could lose the log's base */
        if (!is_shared())
            fail_stop("cannot sync %s after naming %s: %s", C.metadir, C.snapfile, strerror(r->err));
        free(r->img);
        log_fault("cannot sync %s after naming %s: %s", C.metadir, C.snapfile, strerror(r->err));
        return;
    }
    if (r->rc != 0) {
        say("cannot write %s: %s (the log is kept until a later snapshot is written)", C.snapfile, strerror(r->err));
        free(r->img);
        C.snap_index = r->index; /* try again snap_every entries later, not on every one */
        return;
    }
    free(C.snap);
    C.snap = r->img;
    C.snaplen = r->len;
    C.snap_index = r->index;
    raft_compact(C.r, r->index, r->term, &r->cfg);
}

static void send_raft(const raft_msg *m)
{
#ifdef TSDB_TEST_HOOKS
    if (C.hold_term && m->type == RAFT_MSG_APPEND && m->u.append.n > 0 && C.r &&
        raft_get_role(C.r) == RAFT_LEADER && raft_get_term_at(C.r, raft_get_commit(C.r)) != raft_get_term(C.r) &&
        access(C.holdtermfile, F_OK) == 0)
        return;
#endif
    const uint8_t *img = NULL;
    size_t il = 0;
    if (m->type == RAFT_MSG_SNAPSHOT) {
        if (!C.snap || C.snap_index != m->u.snapshot.index) {
            raft_snapshot_failed(C.r, m->to);
            return;
        }
        img = C.snap;
        il = C.snaplen;
    }
    struct conn *c = conn_to(m->to);
    if (!c) {
        if (m->type == RAFT_MSG_SNAPSHOT)
            raft_snapshot_failed(C.r, m->to);
        return;
    }
    size_t wl = raft_wire_size(m);
    frame_begin(&C.fb, F_RAFT);
    put32(&C.fb, (uint32_t)wl);
    buf_reserve(&C.fb, wl);
    if (raft_wire_encode(m, C.fb.p + C.fb.len, wl) != wl)
        fail_stop("cannot encode a Raft %s", raft_msg_type_name(m->type));
    C.fb.len += wl;
    put(&C.fb, img, il);
    if (C.fb.len - 4 + TAG > FRAME_MAX) {
        say("a Raft %s to node %" PRIu32 " is larger than a frame; not sent", raft_msg_type_name(m->type), m->to);
        if (m->type == RAFT_MSG_SNAPSHOT)
            raft_snapshot_failed(C.r, m->to);
        return;
    }
    frame_end(&C.fb);
    conn_send(c, 0);
}

static void restore(const raft_action *a)
{
    dw_forget(); /* a snapshot write still out would land over this image */
    struct meta_state t;
    meta_init(&t);
    int drc = meta_snapshot_decode(&t, a->u.snapshot.data, a->u.snapshot.len);
    if (drc == META_ERR_LEVEL) {
        uint32_t need = meta_need_level(&t);
        meta_free(&t);
        fail_stop_level(need);
    }
    if (drc != META_OK || t.applied != a->u.snapshot.index)
        fail_stop("the snapshot image from node %" PRIu32 " at %" PRIu64 " does not verify", a->u.snapshot.from,
                  a->u.snapshot.index);
    C.img_shared |= t.mode == META_MODE_SHARED;
    if (write_durable(C.snapfile, a->u.snapshot.data, a->u.snapshot.len) != 0) {
        if (!is_shared())
            fail_stop("cannot write %s: %s", C.snapfile, strerror(errno));
        meta_free(&t);
        log_fault("cannot write %s: %s", C.snapfile, strerror(errno));
        return;
    }
    if (C.pend_index) { /* the kept copy has done its work; one left behind is ignored at the next start */
        unlink(C.pendfile);
        C.pend_index = 0;
    }
    meta_free(&C.sm);
    C.sm = t;
    free(C.snap);
    C.snap = malloc(a->u.snapshot.len ? a->u.snapshot.len : 1);
    if (!C.snap)
        oom();
    memcpy(C.snap, a->u.snapshot.data, a->u.snapshot.len);
    C.snaplen = a->u.snapshot.len;
    C.snap_index = a->u.snapshot.index;
    C.copy_dirty = 1;
    pend_applied(a->u.snapshot.index, 0, CLUSTER_ERR_RETRY);
    state_replaced();
}

static void ul_addr_refresh(int tick);

/* TSDB_CLUSTER_TEST hold_apply_file: the core hands out no other batch until raft_applied, so one is kept at most */
static int apply_held(void) { return C.hold_apply && access(C.holdapplyfile, F_OK) == 0; }

static void held_keep(const raft_entry *es, unsigned n)
{
    C.held = calloc(n ? n : 1, sizeof *C.held);
    C.held_data = calloc(n ? n : 1, sizeof *C.held_data);
    if (!C.held || !C.held_data)
        oom();
    for (unsigned i = 0; i < n; i++) {
        C.held[i] = es[i];
        C.held_data[i] = malloc(es[i].len ? es[i].len : 1);
        if (!C.held_data[i])
            oom();
        if (es[i].len)
            memcpy(C.held_data[i], es[i].data, es[i].len);
        C.held[i].data = C.held_data[i];
    }
    C.nheld = n;
}

static void held_drop(void)
{
    for (unsigned i = 0; i < C.nheld; i++)
        free(C.held_data[i]);
    free(C.held);
    free(C.held_data);
    C.held = NULL;
    C.held_data = NULL;
    C.nheld = 0;
}

static void held_release(void)
{
    raft_index last = 0;
    for (unsigned i = 0; i < C.nheld; i++) {
        const raft_entry *e = &C.held[i];
        if (e->index != C.sm.applied + 1)
            fail_stop("the core applies %" PRIu64 " after %" PRIu64, e->index, C.sm.applied);
        apply_entry(&C.sm, 1, e->index, e->term, e->type, e->data, e->len);
        last = e->index;
    }
    held_drop();
    if (last) {
        C.copy_dirty = 1;
        raft_applied(C.r, last);
    }
}

static void pump(void)
{
    raft_action a;
    if (C.nheld && C.r && !apply_held())
        held_release();
    while (C.r && raft_next_action(C.r, &a)) {
        switch (a.type) {
        case RAFT_ACT_SAVE_HARD: {
            char err[2048];
            if (raft_log_hard_save(C.log, &a.u.hard, err, sizeof err) != ISO_OK) {
                log_fault("saving the Raft hard state: %s", err);
                return;
            }
            raft_hard_saved(C.r, &a.u.hard);
            break;
        }
        case RAFT_ACT_SYNC: sync_round(); break;
        case RAFT_ACT_SEND: send_raft(&a.u.msg); break;
        case RAFT_ACT_APPLY: {
            raft_index last = 0;
            if (a.u.apply.n && apply_held()) {
                held_keep(a.u.apply.entries, a.u.apply.n);
                break;
            }
            for (unsigned i = 0; i < a.u.apply.n; i++) {
                const raft_entry *e = &a.u.apply.entries[i];
                if (e->index != C.sm.applied + 1)
                    fail_stop("the core applies %" PRIu64 " after %" PRIu64, e->index, C.sm.applied);
                apply_entry(&C.sm, 1, e->index, e->term, e->type, e->data, e->len);
                last = e->index;
            }
            if (last) {
                C.copy_dirty = 1;
                raft_applied(C.r, last);
            }
            break;
        }
        case RAFT_ACT_RESTORE:
            held_drop(); /* hold_apply_file: the core starts from the snapshot, a held batch is behind it */
            restore(&a);
            break;
        case RAFT_ACT_STATE: {
            uint64_t now = iso_now_ns();
            if (a.u.state.role != C.role || a.u.state.term != C.div_acked_term) {
                C.ndiv_acked = 0;
                C.div_acked_term = a.u.state.term;
            }
            if (a.u.state.role == RAFT_LEADER && C.role != RAFT_LEADER) {
                loop_check(now, now); /* a stop before the election is no part of the leadership (leader_settled) */
                C.leader_since = now;
                C.leader_stop_at = C.stopped_ns;
                C.reserved_id = 0;
                say("node %" PRIu32 " leads the metadata group (term %" PRIu64 ")", C.id, a.u.state.term);
            }
            C.role = a.u.state.role;
            cbackup_on_role();
            if (a.u.state.leader)
                C.leader_seen = now;
            /* at once, not at the next duty: a server elected a moment ago would otherwise send its own users'
             * change to the leader it replaced, which, cut off but still taking itself for the leader, appends it and
             * never commits it (the caller's connection closes after 20 s, outcome unknown: test_cluster userlease) */
            if (cl_mutant() != CLM_ULADDRTICK)
                ul_addr_refresh(0);
            break;
        }
        default: break;
        }
        check_fault();
    }
    if (!C.r)
        return;
    check_fault();
    if (C.sm.applied >= C.snap_index + C.snap_every)
        take_snapshot();
}

/* M11: a leader whose own log sync has been outstanding for SYNC_STALL_NS cannot commit anything, and its disk may be
 * gone for hours. The heartbeats and the Raft messages still run (the worker has the sync), so it hands leadership to
 * the voter that holds most of its log (the core's transfer: TimeoutNow once that voter has everything) and steps
 * down on the higher term. Tried again every second while the same sync is out. */
static void sync_stall_check(void)
{
    /* a fresh clock: the loop's `now` was read before pump() handed a sync to the worker, so sync_since can be
     * later than it, and the unsigned difference would read as hours (a stall at every round, leadership flapping) */
    uint64_t now = iso_now_ns();
    if (!C.sync_since || C.role != RAFT_LEADER || now < C.sync_since || now - C.sync_since < C.stall_ns ||
        now < C.xfer_next)
        return;
    C.xfer_next = now + 1000 * MS;
    const raft_config *cfg = raft_get_config(C.r);
    raft_id best = 0;
    raft_index best_match = 0;
    for (unsigned i = 0; cfg && i < cfg->n; i++) {
        raft_progress pr;
        if (cfg->m[i].learner || cfg->m[i].id == C.id || !raft_get_progress(C.r, cfg->m[i].id, &pr))
            continue;
        if (!best || pr.match > best_match) {
            best = cfg->m[i].id;
            best_match = pr.match;
        }
    }
    if (!best)
        return;
    if (C.xfer_for != C.sync_since) {
        C.xfer_for = C.sync_since;
        say("node %" PRIu32 ": its Raft log sync has been outstanding for %" PRIu64 " ms; handing leadership to node %u",
            C.id, (uint64_t)((now - C.sync_since) / MS), (unsigned)best);
    }
    raft_transfer(C.r, best);
}

static void close_watches(void)
{
    for (size_t i = 0; i < C.nconns; i++)
        if (C.conns[i]->watch_served || C.conns[i]->watch_ours)
            C.conns[i]->dead = 1;
    C.watch_conn = 0;
}

/* The log begins after the snapshot's index and no kept image fits (adopt_install takes it before the open; only
 * damage gets here, as keep_install's copy is durable before the core resets the log). Entries between the two are in neither, so this
 * server could never apply again. It fences its vote at what its log holds (the log forgot what it acknowledged;
 * the fence lifts once it holds that entry again or a snapshot covers it), drops the old snapshot and empties the
 * log, so the leader sends it an image again. Each step is durable before the next, and a crash part way leaves
 * the same condition, which the next start repairs the same way. 0, or -1 with err. */
static int reseed_self(raft_hard_state *hs, char *err, size_t errn)
{
    const raft_log_ops *ops = &raft_log_file_ops;
    raft_index first = ops->first(C.log), last = ops->last(C.log);
    raft_index fi = last;
    raft_term ft = ops->term_at(C.log, last);
    say("the Raft log in %s begins at %" PRIu64 ", after the snapshot's %" PRIu64 " (an install that did not finish):"
        " fencing the vote at %" PRIu64 " and emptying the log, for a new image from the leader",
        C.logdir, (uint64_t)(first - 1), C.sm.applied, (uint64_t)fi);
    if (hs->fence_index > fi) { /* a fence from an earlier try of this, on more than the log holds now */
        fi = hs->fence_index;
        ft = hs->fence_term;
    }
    if (raft_log_hard_fence(C.log, hs->term, fi, ft, hs, err, errn) != ISO_OK)
        return -1;
    if (exists(C.snapfile) && (unlink(C.snapfile) != 0 || fsync_dir(C.metadir) != 0)) {
        snprintf(err, errn, "cannot remove %s: %s", C.snapfile, strerror(errno));
        return -1;
    }
    if (raft_log_discard(C.log, err, errn) != ISO_OK)
        return -1;
    meta_free(&C.sm);
    meta_init(&C.sm);
    free(C.snap);
    C.snap = NULL;
    C.snaplen = C.snap_index = 0;
    return 0;
}

/* An install image, kept durably in meta/snapshot.install before the core sees the message. The core resets the log
 * to the image's index inside raft_step, before it hands out RESTORE, so a crash between that reset and restore()'s
 * write of meta/snapshot would leave a log based past the snapshot; with the image kept first, the next start takes it
 * (adopt_install) and nothing is lost. An image that does not verify goes to the core as it is (restore() stops on
 * it). 1 when the core may take the message, 0 when it must not (nothing kept; the leader sends it again). */
static int keep_install(const raft_msg *m)
{
    if (m->u.snapshot.index <= C.pend_index || m->u.snapshot.index <= C.sm.applied)
        return 1; /* kept already, or the core refuses it as old */
    struct meta_state t;
    meta_init(&t);
    int drc = meta_snapshot_decode(&t, m->u.snapshot.data, m->u.snapshot.len);
    if (drc == META_ERR_LEVEL) {
        uint32_t need = meta_need_level(&t);
        meta_free(&t);
        fail_stop_level(need);
    }
    int ok = drc == META_OK && t.applied == m->u.snapshot.index && t.applied_term == m->u.snapshot.term;
    C.img_shared |= ok && t.mode == META_MODE_SHARED;
    meta_free(&t);
    if (!ok)
        return 1;
    int rc = write_durable(C.pendfile, m->u.snapshot.data, m->u.snapshot.len);
    if (rc == 0 && C.fail_pend_dirsync)
        rc = -2;
    if (rc == -2) {
        if (!is_shared())
            fail_stop("cannot sync %s after naming %s: %s", C.metadir, C.pendfile, strerror(errno));
        log_fault("cannot sync %s after naming %s: %s", C.metadir, C.pendfile, strerror(errno));
        return 0; /* the core is gone: nothing takes the message */
    }
    if (rc != 0) {
        say("cannot write %s: %s (the install waits for the leader's next try)", C.pendfile, strerror(errno));
        return 0;
    }
    C.pend_index = m->u.snapshot.index;
    return 1;
}

static void say_other_version(const char *path, uint32_t ver, char *err, size_t errn)
{
    snprintf(err, errn, "%s holds metadata of snapshot version %" PRIu32 " and this build reads version %d — "
             STATEVER_WINDOW_MSG, path, ver, META_SNAP_VERSION);
}

/* 1 (with err) when `path` is a whole image of another snapshot version; 0 otherwise (also when it cannot be read:
 * the load that follows says why) */
static int image_other_version(const char *path, char *err, size_t errn)
{
    FILE *f = fopen(path, "rb");
    if (!f)
        return 0;
    fseek(f, 0, SEEK_END);
    long n = ftell(f);
    fseek(f, 0, SEEK_SET);
    uint8_t *img = n > 0 ? malloc((size_t)n) : NULL;
    int ok = img && fread(img, 1, (size_t)n, f) == (size_t)n && !ferror(f);
    fclose(f);
    uint32_t ver = ok ? meta_snapshot_version(img, (size_t)n) : 0;
    free(img);
    if (!ver || ver == META_SNAP_VERSION)
        return 0;
    say_other_version(path, ver, err, errn);
    return 1;
}

/* 1 (with err) when `path` is a whole current-version image whose cluster version exceeds META_LEVEL; 0 otherwise. */
static int image_level_above(const char *path, char *err, size_t errn)
{
    FILE *f = fopen(path, "rb");
    if (!f)
        return 0;
    fseek(f, 0, SEEK_END);
    long n = ftell(f);
    fseek(f, 0, SEEK_SET);
    uint8_t *img = n > 0 ? malloc((size_t)n) : NULL;
    int ok = img && fread(img, 1, (size_t)n, f) == (size_t)n && !ferror(f);
    fclose(f);
    uint32_t lvl = ok ? meta_snapshot_level(img, (size_t)n) : 0;
    free(img);
    if (lvl <= (uint32_t)META_LEVEL)
        return 0;
    snprintf(err, errn,
             "this tsdbd (level %u, build %s) is older than the cluster's version %" PRIu32
             ": install a build that runs %" PRIu32,
             (unsigned)META_LEVEL, CLUSTER_SELF_BUILD, lvl, lvl);
    return 1;
}

/* Read-only check of <logdir>/hard and <logdir>/log-* segment headers against the Raft log format versions
 * (SEG_VERSION = 2, HARD_MAGIC = "ISOHARD1") without opening or modifying src/raft/.
 * Returns 1 (with err) on version mismatch, 0 otherwise. */
static uint32_t sv_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t sv_le64(const uint8_t *p)
{
    return (uint64_t)sv_le32(p) | ((uint64_t)sv_le32(p + 4) << 32);
}

static int raft_dir_other_version(const char *logdir, char *err, size_t errn)
{
    char p[1400];
    if ((size_t)snprintf(p, sizeof p, "%s/hard", logdir) < sizeof p) {
        int fd = open(p, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
        if (fd >= 0) {
            uint8_t buf[2 * 4096];
            memset(buf, 0, sizeof buf);
            size_t got = 0;
            while (got < sizeof buf) {
                ssize_t r = pread(fd, buf + got, sizeof buf - got, (off_t)got);
                if (r < 0 && errno == EINTR)
                    continue;
                if (r <= 0)
                    break;
                got += (size_t)r;
            }
            close(fd);
            /* Inspect BOTH slots before declaring a mismatch: a valid current-version slot with a higher seq
             * supersedes an older slot whose magic byte suffered a single-bit flip or tear (let raft_log_open
             * recover from the newer slot rather than misreporting a version mismatch). */
            static const uint8_t zeros7[7] = {0};
            int valid_cur[2] = {0, 0};
            uint64_t cur_seq[2] = {0, 0};
            int other[2] = {0, 0};
            unsigned other_ver[2] = {0, 0};
            uint64_t other_seq[2] = {0, 0};
            for (unsigned i = 0; i < 2; i++) {
                size_t off = (size_t)i * 4096u;
                if (got < off + 40u)
                    continue;
                const uint8_t *s = buf + off;
                if (memcmp(s, "ISOHARD", 7) != 0 || s[7] < '0' || s[7] > '9')
                    continue;
                if (sv_le32(s + 8) != iso_crc32c_buf(s + 12, 28))
                    continue;
                unsigned ver = (unsigned)(s[7] - '0');
                if (ver == RAFT_HARD_VERSION_EXPECT) {
                    valid_cur[i] = 1;
                    cur_seq[i] = sv_le64(s + 12);
                } else if ((s[32] & ~3u) == 0 && memcmp(s + 33, zeros7, 7) == 0) {
                    other[i] = 1;
                    other_ver[i] = ver;
                    other_seq[i] = sv_le64(s + 12);
                }
            }
            for (unsigned i = 0; i < 2; i++) {
                if (!other[i])
                    continue;
                unsigned j = 1u - i;
                if (valid_cur[j] && cur_seq[j] > other_seq[i])
                    continue;
                snprintf(err, errn, "%s: Raft hard-state version %u, this build reads %u — " STATEVER_WINDOW_MSG, p,
                         other_ver[i], RAFT_HARD_VERSION_EXPECT);
                return 1;
            }
        }
    }

    DIR *d = opendir(logdir);
    if (!d)
        return 0;
    struct dirent *e;
    int bad = 0;
    while (!bad && (e = readdir(d)) != NULL) {
        if (strncmp(e->d_name, "log-", 4) != 0 || strlen(e->d_name) != 24)
            continue;
        if ((size_t)snprintf(p, sizeof p, "%s/%s", logdir, e->d_name) >= sizeof p)
            continue;
        int fd = open(p, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
        if (fd < 0)
            continue;
        uint8_t h[64];
        size_t got = 0;
        while (got < sizeof h) {
            ssize_t r = pread(fd, h + got, sizeof h - got, (off_t)got);
            if (r < 0 && errno == EINTR)
                continue;
            if (r <= 0)
                break;
            got += (size_t)r;
        }
        close(fd);
        if (got != sizeof h || memcmp(h, "ISORAFT1", 8) != 0)
            continue;
        uint32_t ver = sv_le32(h + 8);
        if (ver == RAFT_SEG_VERSION_EXPECT)
            continue;
        uint32_t crc = sv_le32(h + 12);
        uint8_t copy[64];
        memcpy(copy, h, sizeof copy);
        memset(copy + 12, 0, 4);
        if (iso_crc32c_buf(copy, sizeof copy) == crc) {
            snprintf(err, errn, "%s: Raft log segment version %" PRIu32 ", this build reads %u — " STATEVER_WINDOW_MSG,
                     p, ver, RAFT_SEG_VERSION_EXPECT);
            bad = 1;
        }
    }
    closedir(d);
    return bad;
}

int cluster_check_state_versions(const char *state_dir, char *err, size_t errlen)
{
    if (!state_dir || !*state_dir)
        return 0;
    char p[1200];
    /* 1. meta/NODE MUST be read and validated FIRST, before anything else in --state-dir is opened or written. */
    if ((size_t)snprintf(p, sizeof p, "%s/NODE", state_dir) < sizeof p) {
        int nr = node_check_file(p, NULL, NULL, NULL, NULL, 0, err, errlen);
        if (nr < 0)
            return -1;
    }
    /* 2. Metadata snapshot, copy, and pending install images (META_SNAP_VERSION). */
    static const char *const imgs[] = {"snapshot", "copy", "snapshot.install"};
    for (size_t i = 0; i < sizeof imgs / sizeof imgs[0]; i++) {
        if ((size_t)snprintf(p, sizeof p, "%s/%s", state_dir, imgs[i]) < sizeof p &&
            image_other_version(p, err, errlen))
            return -1;
    }
    /* 3. Raft log segments (SEG_VERSION) and hard-state ring (HARD_MAGIC). */
    if ((size_t)snprintf(p, sizeof p, "%s/raft", state_dir) < sizeof p && raft_dir_other_version(p, err, errlen))
        return -1;
    return 0;
}

/* A whole image file decoded into *m (img and n keep its bytes). 0, META_ERR_LEVEL, or -1 with err. */
static int load_image(const char *path, struct meta_state *m, uint8_t **img_out, size_t *n_out, char *err,
                      size_t errn)
{
    FILE *f = fopen(path, "rb");
    if (!f) {
        snprintf(err, errn, "cannot open %s: %s", path, strerror(errno));
        return -1;
    }
    fseek(f, 0, SEEK_END);
    long n = ftell(f);
    fseek(f, 0, SEEK_SET);
    uint8_t *img = n > 0 ? malloc((size_t)n) : NULL;
    int ok = img && fread(img, 1, (size_t)n, f) == (size_t)n && !ferror(f);
    fclose(f);
    uint32_t ver = ok ? meta_snapshot_version(img, (size_t)n) : 0;
    int drc = ok ? meta_snapshot_decode(m, img, (size_t)n) : META_ERR_FORMAT;
    if (!ok || drc != META_OK) {
        free(img);
        if (drc == META_ERR_LEVEL) {
            uint32_t need = meta_need_level(m);
            snprintf(err, errn,
                     "this tsdbd (level %u, build %s) is older than the cluster's version %" PRIu32
                     ": install a build that runs %" PRIu32,
                     (unsigned)META_LEVEL, CLUSTER_SELF_BUILD, need, need);
            return META_ERR_LEVEL;
        }
        if (ver && ver != META_SNAP_VERSION) /* a preview cluster is initialised again, never upgraded */
            say_other_version(path, ver, err, errn);
        else
            snprintf(err, errn, "%s is damaged (it does not verify): this server's metadata cannot be read", path);
        return -1;
    }
    *img_out = img;
    *n_out = (size_t)n;
    return 0;
}

/* The image keep_install kept, when it is ahead of the snapshot: it becomes the snapshot, before the log is opened.
 * An install is the core's reset of the log to the image's index followed by restore()'s write of the snapshot,
 * and a crash anywhere in between (or a reset the crash cut part way: a prefix of the old segments, or a new
 * segment whose header is not durable) must find the store the reset was made for. The image is a leader's, so it is
 * committed state (Raft section 7): every entry it covers is in it, whatever the log still holds. An image the core
 * refused, or whose reset the log already holds, is harmless: core_boot then finds (index, term) in the log and
 * keeps its suffix. An image that does not verify, or is not ahead, is left (core_boot unlinks it).
 * 1 taken, 0 none, -1 with err. */
static int adopt_install(char *err, size_t errn)
{
    if (!exists(C.pendfile))
        return 0;
    struct meta_state t;
    meta_init(&t);
    uint8_t *img = NULL;
    size_t n = 0;
    char why[512];
    int lrc = load_image(C.pendfile, &t, &img, &n, why, sizeof why);
    if (lrc == META_ERR_LEVEL) {
        snprintf(err, errn, "%s", why);
        meta_free(&t);
        return -1;
    }
    if (lrc != 0) {
        say("%s is dropped: %s", C.pendfile, why);
        meta_free(&t);
        return 0;
    }
    if (t.applied <= C.sm.applied) {
        meta_free(&t);
        free(img);
        return 0;
    }
    if (rename(C.pendfile, C.snapfile) != 0 || fsync_dir(C.metadir) != 0) {
        snprintf(err, errn, "cannot make %s the snapshot: %s", C.pendfile, strerror(errno));
        meta_free(&t);
        free(img);
        return -1;
    }
    say("taking the install image kept in %s (index %" PRIu64 ", term %" PRIu64 ") over the snapshot's %" PRIu64,
        C.pendfile, t.applied, (uint64_t)t.applied_term, C.sm.applied);
    meta_free(&C.sm);
    C.sm = t;
    free(C.snap);
    C.snap = img;
    C.snaplen = n;
    C.snap_index = C.sm.applied;
    return 1;
}

/* The core from the files: the snapshot (or none), the log on it, the hard state. 0, or -1 with err. */
static int cpy_ahead(void);

static int core_boot(char *err, size_t errn)
{
    /* The state this member served until now (a watcher's stream, or its copy file) stays the one STATUS and the user
     * list show, marked stale, until the core has applied past it (view_state, as for a restarted voter): the core
     * starts from nothing or its snapshot, and a watcher made a learner showed an empty image until the leader's
     * install or log reached it (test_cluster setchurn read no volume there; userpromote checks the window) */
    if (C.sm.initialised && !cpy_ahead() && cl_mutant() != CLM_BOOTEMPTY) {
        if (C.cpy_on)
            meta_free(&C.cpy);
        C.cpy = C.sm;
        C.cpy_on = 1;
    } else {
        meta_free(&C.sm);
    }
    meta_init(&C.sm);
    free(C.snap);
    C.snap = NULL;
    C.snaplen = C.snap_index = 0;
    /* A name in the state directory (the snapshot, NODE) that a process which died may not have synced: what is done on it from
     * here on, the log cut below a snapshot, must not outlive it. The same for the log's segments, below. */
    if (settle_dir(C.metadir, "state") != 0) {
        snprintf(err, errn, "cannot sync the directory %s", C.metadir);
        return -1;
    }
    if (exists(C.snapfile)) {
        if (load_image(C.snapfile, &C.sm, &C.snap, &C.snaplen, err, errn) != 0)
            return -1;
        C.snap_index = C.sm.applied;
    }
    C.pend_index = 0;
    /* Before the open: the log's own rules for a reset beside a store behind it (a lone segment named for anything
     * but base + 1 is no tear) name the store the reset was made for. */
    int adopted = adopt_install(err, errn);
    if (adopted < 0)
        return -1;
    ret_cands_rebuild(&C.sm);
    cprepare_observe(&C.sm);
    raft_log_opts lo = {.segment_bytes = C.seg_bytes};
    if (raft_log_open(C.logdir, &lo, C.sm.applied, C.sm.applied_term, &C.log, err, errn) != ISO_OK)
        return -1;
    raft_hard_state hs = {0};
    iso_err e = raft_log_hard_load(C.logdir, &hs, err, errn);
    if ((e == ISO_OK || e == ISO_ERR_NOTFOUND) && settle_dir(C.logdir, "raft") != 0) {
        snprintf(err, errn, "cannot sync the directory %s", C.logdir);
        e = ISO_ERR_IO;
    }
    if (e != ISO_OK && e != ISO_ERR_NOTFOUND) {
        raft_log_close(C.log);
        C.log = NULL;
        return -1;
    }
    if (e == ISO_ERR_NOTFOUND)
        hs = (raft_hard_state){0};
    raft_index first = raft_log_file_ops.first(C.log), last = raft_log_file_ops.last(C.log);
    raft_term at = C.sm.applied ? raft_log_file_ops.term_at(C.log, C.sm.applied) : 0;
    int bad = 0;
    if (first > 1 && first - 1 > C.sm.applied) {
        bad = reseed_self(&hs, err, errn) != 0; /* damage only: the image kept for the log's base is gone */
    } else if (last < C.sm.applied || (adopted && C.sm.applied && at != C.sm.applied_term)) {
        /* The log ends below the store (a reset stopped part way, or entries above the durable floor lost), or
         * holds another entry than the leader's image at its index: everything in it is at or below the index or
         * can never commit (Log Matching), and the store holds it. The snapshot is durable. */
        say("the Raft log in %s ends at %" PRIu64 ", the snapshot is at %" PRIu64 " (term %" PRIu64 "): starting the log"
            " on it", C.logdir, (uint64_t)last, C.sm.applied, (uint64_t)C.sm.applied_term);
        bad = raft_log_rebase(C.log, C.sm.applied, C.sm.applied_term, err, errn) != ISO_OK;
    } else if (C.sm.applied && at != C.sm.applied_term) {
        snprintf(err, errn, "the Raft log in %s holds term %" PRIu64 " at the snapshot's index %" PRIu64
                 ", the snapshot says %" PRIu64 ": damage", C.logdir, (uint64_t)at, C.sm.applied,
                 (uint64_t)C.sm.applied_term);
        bad = 1;
    }
    if (bad) {
        raft_log_close(C.log);
        C.log = NULL;
        return -1;
    }
    if (exists(C.pendfile))
        unlink(C.pendfile); /* an image the log never moved to, or taken above: no longer needed */
    raft_boot b = {.hard = hs, .applied = C.sm.applied, .applied_term = C.sm.applied_term};
    config_of(&C.sm, &b.config);
    raft_opts o;
    raft_opts_defaults(&o);
    if (C.snap_retain)
        o.snapshot_retain = C.snap_retain;
    /* the core's own lease (check-quorum): the Raft leader grants read leases only while it holds (on_hb) */
    o.lease_reads = true;
    o.max_clock_drift_ppm = settings()->drift_ppm ? settings()->drift_ppm : 500;
    C.core_e = o.election_min_ns;
    C.core_drift = o.max_clock_drift_ppm;
    tsdb_random(&o.seed, sizeof o.seed);
    C.r = raft_new(C.id, &o, &raft_log_file_ops, C.log, &b, err, errn);
    if (!C.r) {
        raft_log_close(C.log);
        C.log = NULL;
        return -1;
    }
    uint64_t now = iso_now_ns();
    raft_clock(C.r, now);
    C.role = RAFT_FOLLOWER;
    C.leader_seen = now;
    C.notmember_since = 0;
    ring_reset();
    close_watches();
    if (C.wsm_on) {
        meta_free(&C.wsm);
        C.wsm_on = 0;
    }
    return 0;
}

static void core_stop(struct meta_state *next);

/* removed from the group while away: the core goes (its files stay), the state goes on from `next` (or as is) */
static void drop_core(struct meta_state *next, const char *why)
{
    say("node %" PRIu32 " is not in the metadata group's configuration (%s): it follows a watch stream now", C.id,
        why);
    core_stop(next);
}

static int is_shared(void)
{
    return C.sm.mode == META_MODE_SHARED || C.img_shared;
}

static int log_fault(const char *fmt, ...)
{
    char what[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(what, sizeof what, fmt, ap);
    va_end(ap);
    if (!is_shared())
        fail_stop("%s", what);
    say("%s: in shared mode this ends the voter role only (core_dropped, retired); the volumes go on", what);
    core_stop(NULL);
    C.core_dropped = C.retired = 1;
    /* the mark is what keeps a restart from booting a core out of these files; if it cannot be written the node
     * cannot be sure of that, and stops (the disk is gone: the log was the only thing that relied on it) */
    if (write_durable(C.retiredfile, "retired\n", 8) != 0)
        fail_stop("cannot write %s: %s (after: %s)", C.retiredfile, strerror(errno), what);
    return 1;
}

static void core_stop(struct meta_state *next)
{
    dw_forget();
    held_drop(); /* hold_apply_file: the batch was this core's */
    raft_free(C.r);
    C.r = NULL;
    raft_log_close(C.log);
    C.log = NULL;
    C.role = RAFT_FOLLOWER;
    cbackup_on_role(); /* no RAFT_ACT_STATE comes for this one */
    C.probe_at_start = 0;
    if (next) {
        meta_free(&C.sm);
        C.sm = *next;
        meta_init(next);
    }
    if (C.wsm_on) {
        meta_free(&C.wsm);
        C.wsm_on = 0;
    }
    if (cpy_ahead()) { /* the core had applied less than the file holds: the state goes on from the copy, stale */
        meta_free(&C.sm);
        C.sm = C.cpy;
        C.cpy_on = 0;
        C.copy_stale = 1;
    } else if (C.cpy_on) {
        meta_free(&C.cpy);
        C.cpy_on = 0;
    }
    for (size_t i = 0; i < C.npend; i++) {
        if (C.pend[i].conn)
            admin_reply(C.pend[i].conn, C.pend[i].reqid, CLUSTER_ERR_RETRY, NULL, 0);
        free(C.pend[i].user);
        free(C.pend[i].text);
    }
    C.npend = 0;
    C.ndiv_acked = 0;
    close_watches();
    ring_reset();
}

static int raft_held(void) { return C.hold_raft && access(C.holdraftfile, F_OK) == 0; }

/* Proposes `e` (and frees it); whoever waits for it (an admin reply on `conn`, a member's state) is registered
 * before the core runs: a single voter commits and applies inside the pump. */
static iso_err propose_ex(struct meta_entry *e, uint64_t conn, uint32_t reqid, uint32_t member, int is_out,
                          raft_index *at) /* where the entry is in the log, set before anything applies it; may be NULL */
{
    meta_entry_finish(e);
    raft_index idx = 0;
    iso_err rc = C.hold_raft == 2 && raft_held() ? ISO_ERR_BUSY : raft_propose(C.r, e->buf, e->len, &idx);
    meta_entry_free(e);
    if (rc == ISO_OK && at)
        *at = idx;
    if (rc == ISO_OK)
        pend_add(conn, reqid, member, idx, raft_get_term(C.r), is_out);
    else if (conn)
        admin_reply(conn, reqid, CLUSTER_ERR_RETRY, NULL, 0);
    pump();
    return rc;
}

static iso_err propose(struct meta_entry *e, uint64_t conn, uint32_t reqid, uint32_t member)
{
    return propose_ex(e, conn, reqid, member, 0, NULL);
}

/* ------------------------------------------------------------------ frames from peers */

static void on_raft(struct conn *c, struct rd *r)
{
    if (!C.have_node || !c->id || raft_held())
        return;
    uint32_t wl = get32(r);
    if (r->bad || wl > r->len - r->off) {
        c->dead = 1;
        return;
    }
    raft_msg m;
    if (!raft_wire_decode(r->p + r->off, wl, &m, C.ents, RAFT_WIRE_MAX_ENTRIES)) {
        say("a Raft message from node %" PRIu32 " does not decode; dropping the link", c->id);
        c->dead = 1;
        return;
    }
    if (m.to != C.id || m.from != c->id)
        return;
    if (m.type == RAFT_MSG_SNAPSHOT && C.hold_install_ns) {
        uint64_t now = iso_now_ns();
        if (!C.hold_from)
            C.hold_from = now;
        if (since(now, C.hold_from) < C.hold_install_ns)
            return; /* lost on the way, as far as the leader knows: it sends the image again */
    }
    if (m.type == RAFT_MSG_SNAPSHOT) {
        m.u.snapshot.data = r->p + r->off + wl;
        m.u.snapshot.len = r->len - r->off - wl;
        if (!keep_install(&m))
            return; /* not kept: the core must not reset the log for it; the leader sends it again */
    }
    if (!C.r) {
        if (C.retired)
            return; /* a log fault ended this identity's voter role: the leader still sends until it removes it */
        char err[2048];
        if (core_boot(err, sizeof err) != 0)
            fail_stop("cannot start the Raft core: %s", err);
        say("node %" PRIu32 " holds a Raft core now (node %" PRIu32 " sent it a %s)", C.id, c->id,
            raft_msg_type_name(m.type));
    }
    raft_clock(C.r, iso_now_ns());
    raft_step(C.r, &m);
    pump();
}

static int promo_holds_lease(uint32_t node);

/* TSDB_CLUSTER_TEST drop_hb_file: the node <state-dir>/drophb names, 0 while the file is not there */
static uint32_t hb_dropped_node(void)
{
    if (!C.drop_hb)
        return 0;
    FILE *f = fopen(C.drophbfile, "r");
    unsigned long n = 0;
    if (f) {
        if (fscanf(f, "%lu", &n) != 1)
            n = 0;
        fclose(f);
    }
    return (uint32_t)n;
}

static void on_hb(struct conn *c, struct rd *r)
{
    uint32_t node = get32(r);
    uint64_t inc = get64(r), applied = get64(r);
    char addr[META_ADDR_MAX], peer[META_ADDR_MAX];
    getstr(r, addr, sizeof addr);
    getstr(r, peer, sizeof peer);
    if (r->bad || !node || node != c->id) {
        c->dead = r->bad;
        return;
    }
    if (C.drop_hb && hb_dropped_node() == node)
        return;
    uint64_t now = iso_now_ns();
    heard_set(node, now, inc, applied, addr, peer);
    struct heard *h = heard_get(node);
    h->send_ns = 0; /* this heartbeat's own, or none */
    heard_sections(h, r, now);
    if (r->bad) { /* a malformed section: the link is dropped, as for any broken frame */
        c->dead = 1;
        return;
    }
    /* the lease (§7.1): only the Raft leader grants, and only while its own lease from the core holds (check-quorum:
     * no other Raft leader can exist before it ends), so an answer is never given after a new Raft leader began its
     * wait of one lease. A server sending a fail-stop last-gasp beat (D5) is exiting and gets no lease. */
    uint64_t until = !h->failstop && h->send_ns ? lease_to_give(node, now) : 0;
    int granted = until != 0;
    if (granted && until != UINT64_MAX && now >= until) /* only the mutants can: test_cluster lease looks for it */
        say("BUG: grants node %" PRIu32 " a lease %" PRIu64 " ms past the end of its own (term %" PRIu64 ")", node,
            (uint64_t)((now - until) / MS), raft_get_term(C.r));
    if (granted)
        h->answered_ns = now;
    const struct hbs_clock *hc = creport_heard_get(&h->ext, HBS_CLOCK);
#ifdef TSDB_TEST_HOOKS
    if (hc && C.clock_delay_file && exists(C.clockdelayfile)) {
        struct timespec d = {0, 200000000L}; /* 200 ms asymmetric delay for clocknortt mutant test */
        nanosleep(&d, NULL);
    }
#endif
    const struct meta_settings *s = settings();
    frame_begin(&C.fb, F_HB_ACK);
    put32(&C.fb, C.r ? raft_get_leader(C.r) : 0);
    put64(&C.fb, C.r ? raft_get_term(C.r) : 0);
    put64(&C.fb, C.r ? raft_get_commit(C.r) : 0);
    put64(&C.fb, h->send_ns);
    put8(&C.fb, (uint8_t)granted);
    put32(&C.fb, s->lease_ms);
    put32(&C.fb, s->drift_ppm);
    if (hc) { /* optional trailing clock echo (only when both peers speak HBS_CLOCK; skipped by older peers) */
        put64(&C.fb, clockinfo_wall_ns());
        put64(&C.fb, hc->seq);
    }
    frame_end(&C.fb);
    conn_send(c, 0);
}

static void on_hb_ack(struct conn *c, struct rd *r)
{
    uint32_t leader = get32(r);
    uint64_t term = get64(r), commit = get64(r);
    uint64_t echo = get64(r);
    uint8_t granted = get8(r);
    uint32_t lease_ms = get32(r), drift = get32(r);
    if (r->bad)
        return;
    uint64_t now = iso_now_ns();
    if (!C.no_hbs_clock && r->off + 16 <= r->len && c->id && c->id != C.id) {
        uint64_t peer_wall_ns = get64(r);
        uint64_t ack_seq = get64(r);
        if (!r->bad && echo && echo <= now && ack_seq) {
            int matched = 0;
            for (unsigned k = 0; k < 8; k++) {
                if (C.clock_sent[k].send_mono_ns == echo && C.clock_sent[k].seq == ack_seq) {
                    matched = 1;
                    break;
                }
            }
            if (matched)
                clock_peer_sample(c->id, peer_wall_ns, clockinfo_wall_ns(), now - echo, now);
        }
    }
    if (C.gasp_wait_ns && echo == C.gasp_wait_ns && (!C.gasp_wait_lead || c->id == C.gasp_wait_lead))
        gasp_finish();
    /* the lease: from the Raft leader itself, about a heartbeat this server sent (its own clock, echoed), and never
     * from a leader of a term older than one this server heard of (a deposed leader answering heartbeats it had
     * queued while it was stopped) */
    uint64_t known = C.r && raft_get_term(C.r) > C.hint_term ? raft_get_term(C.r) : C.hint_term;
    if (term < known)
        return;
    int failstopping = atomic_load_explicit(&g_hb_failstop, memory_order_relaxed) != 0;
    int from_leader = granted && leader && leader == c->id;
    if (!failstopping && (from_leader || (cl_mutant() == CLM_LEASEANYVOTER && c->id)) && echo && echo <= now &&
        drift < 1000000)
        lease_given(echo, cluster_lease_end(echo, lease_ms, drift));
    if (term > C.hint_term || leader)
        C.hint_leader = leader;
    /* the users' barrier: the commit index of the Raft leader itself, in a term no older than any heard of, and only
     * from an ack that grants the lease: the leader then holds the core's check-quorum lease, which it takes only once
     * an entry of its own term is committed (raft_read_lease), so no other leader exists and its commit index covers
     * every committed entry. A deposed leader in the same term that has not stepped down yet grants nothing. */
    if (!C.users_floor && from_leader && commit)
        C.users_floor = commit;
    /* the same leader's commit index, the latest one, good while the lease of this beat holds (from its send time):
     * cluster_copy_caught_up */
    if (!failstopping && from_leader && commit && echo && echo <= now && drift < 1000000) {
        uint64_t end = cluster_lease_end(echo, lease_ms, drift), cap = echo + 2000000000ull;
        copy_floor_note(commit, end < cap ? end : cap);
    }
    /* the highest commit any voter reported in this term: what the watch stream must reach (watch_duty) */
    if (term > C.hint_term || commit > C.hint_commit)
        C.hint_commit = commit;
    C.hint_term = term;
}

/* after the probe state moved: removed while away? */
static void check_probe(void)
{
    raft_config cfg;
    /* Only a watched state at or past everything this core holds can say it was removed: a stream replayed from index
     * 1 passes the INIT entry, whose configuration holds the first node only, and a restarted core has applied nothing
     * (C.sm.applied 0) while its log reaches past the entry that added it. */
    uint64_t own = C.sm.applied;
    if (C.r && raft_get_last(C.r) > own && cl_mutant() != CLM_PROBEINIT)
        own = raft_get_last(C.r);
    if (C.r && C.wsm_on && C.wsm.applied >= own && config_of(&C.wsm, &cfg) && cfg.n &&
        !raft_config_find(&cfg, C.id))
        drop_core(&C.wsm, "a voter's state says so");
}

static void on_watch_snap(struct conn *c, struct rd *r)
{
    if (!c->watch_ours)
        return;
    struct meta_state *to = C.r ? &C.wsm : &C.sm;
    struct meta_state t;
    meta_init(&t);
    /* An image below this state's index is a server that lags (or the copy of an earlier run, which went further
     * than that server did): never taken, not even over a persisted copy, or "never goes down" fails from this node's
     * view, and the copy file goes back with it. Only a `tsdb cluster restore` (a higher restore generation) takes
     * the state down. The link is dropped and another voter tried; the copy stays stale until one reaches it. */
    int drc = meta_snapshot_decode(&t, r->p + r->off, r->len - r->off);
    if (drc == META_ERR_LEVEL) {
        uint32_t need = meta_need_level(&t);
        meta_free(&t);
        fail_stop_level(need);
    }
    if (drc != META_OK || (t.applied < to->applied && t.restore_gen <= to->restore_gen)) {
        meta_free(&t);
        c->dead = 1; /* a damaged image, or a state behind this one: another server */
        return;
    }
    meta_free(to);
    *to = t;
    if (to == &C.sm) {
        C.copy_stale = 0;
        C.copy_dirty = 1;
        state_replaced();
    } else {
        check_probe();
    }
}

static void on_watch_entry(struct conn *c, struct rd *r)
{
    if (!c->watch_ours)
        return;
    uint64_t index = get64(r), term = get64(r);
    uint8_t type = get8(r);
    struct meta_state *to = C.r ? &C.wsm : &C.sm;
    if (r->bad || index != to->applied + 1 || type > RAFT_ENTRY_CONFIG) {
        c->dead = 1;
        return;
    }
    apply_entry(to, to == &C.sm, index, term, type, r->p + r->off, (uint32_t)(r->len - r->off));
    if (to == &C.wsm) {
        check_probe();
    } else {
        C.copy_stale = 0;
        C.copy_dirty = 1;
    }
}

/* Item 8: a member without a core keeps its copy of the metadata (the snapshot bytes, so one format) in the state
 * directory, written a moment after the watch stream moved it (tmp, fsync, rename, directory fsync), and serves from
 * it after a restart, marked stale until a stream confirms it. A failed write keeps the older copy and is tried
 * again: nothing in step 1 relies on it before a reservation does (S3). */
static int state_after(const struct meta_state *a, const struct meta_state *b)
{
    return a->restore_gen > b->restore_gen || (a->restore_gen == b->restore_gen && a->applied > b->applied);
}

/* a voter's copy file is ahead of what its core has applied since the restart */
static int cpy_ahead(void)
{
    return C.cpy_on && state_after(&C.cpy, &C.sm);
}

/* The state a status is shown from: a voter that restarted shows its persisted copy (marked stale) until its core has
 * applied that far again, and a member whose core just started (core_boot) the state it served before. */
static const struct meta_state *view_state(void)
{
    return cpy_ahead() ? &C.cpy : &C.sm;
}

/* The freshest metadata state for locating peers: C.sm, upgraded to C.cpy when ahead (unless CLM_PROBELATE is planted,
 * which tests learning peer addresses from the probe watch stream rather than local state), and upgraded to C.wsm when
 * the watch stream is ahead of that. */
static const struct meta_state *peer_state(void)
{
    const struct meta_state *s = &C.sm;
    if (C.cpy_on && cl_mutant() != CLM_PROBELATE && state_after(&C.cpy, s))
        s = &C.cpy;
    if (C.wsm_on && state_after(&C.wsm, s))
        s = &C.wsm;
    return s;
}

/* Item 8, for every member (a voter writes its copy after it applied, a watcher after its stream moved it), on the
 * disk worker. The file never goes back: an image below the file's index under the same restore generation is not
 * written (a restarted voter applies from its snapshot up, behind the copy it loaded), and an equal one is not
 * written again. */
static void copy_flush(uint64_t now, int force)
{
    if (C.cpy_on && !cpy_ahead()) {
        meta_free(&C.cpy);
        C.cpy_on = 0;
    }
    if (!C.copy_dirty || (!force && (now < C.copy_next || C.copy_out)))
        return;
    if (!C.sm.initialised) {
        C.copy_dirty = 0;
        return;
    }
    if (C.sm.restore_gen == C.copy_gen && C.sm.applied == C.copy_applied) {
        C.copy_dirty = 0;
        return;
    }
    if (C.sm.restore_gen < C.copy_gen || (C.sm.restore_gen == C.copy_gen && C.sm.applied < C.copy_applied))
        return; /* behind the file: dirty stays set, written once the state is past it */
    uint8_t *img;
    size_t len;
    if (meta_snapshot_encode(&C.sm, &img, &len) != META_OK)
        oom();
    if (!force && C.dw_on) {
        struct djob j = {.kind = DJ_COPY, .img = img, .len = len, .index = C.sm.applied, .rgen = C.sm.restore_gen,
                         .fail_dirsync = C.fail_copy_dirsync};
        C.copy_dirty = 0;
        C.copy_out = 1;
        dw_submit(&j);
        return;
    }
    if (C.dw_on)
        dw_quiesce(); /* at the end: the worker's write is done before this one */
    C.copy_dirty = 0;
    int rc = write_durable(C.copyfile, img, len);
    if (rc == 0 && C.fail_copy_dirsync)
        rc = -2;
    free(img);
    if (rc == 0) {
        C.copy_applied = C.sm.applied;
        C.copy_gen = C.sm.restore_gen;
        return;
    }
    if (rc == -2 && !is_shared())
        fail_stop("cannot sync %s after naming %s: %s", C.metadir, C.copyfile, strerror(errno));
    say("cannot %s %s: %s (the copy is not relied on)", rc == -2 ? "sync the directory of" : "write", C.copyfile,
        strerror(errno));
}

/* The worker's write of the copy is back. A failure keeps the older file and is tried again in a second. A failed
 * directory sync is fail-stop in replicated mode and a log line in shared mode: nothing relies on the copy in S1, and
 * a state-directory fault must not take the node's volumes down (§5.6). */
static void copy_done(struct dres *r)
{
    uint64_t now = iso_now_ns();
    C.copy_out = 0;
    free(r->img);
    if (r->rc == -2 && !is_shared())
        fail_stop("cannot sync %s after naming %s: %s", C.metadir, C.copyfile, strerror(r->err));
    if (r->rc != 0) {
        say("cannot %s %s: %s (tried again in 1 s; the copy is not relied on)",
            r->rc == -2 ? "sync the directory of" : "write", C.copyfile, strerror(r->err));
        C.copy_dirty = 1;
        C.copy_next = now + 1000 * MS;
        return;
    }
    C.copy_applied = r->index;
    C.copy_gen = r->rgen;
    C.copy_next = now + 200 * MS;
}

/* what a member's heartbeat last reported (the sections), after its line of the status */
static void put_heard_extra(struct buf *b, const struct heard *h, uint64_t now, int self)
{
    put8(b, h && h->have_flags ? h->flags : 0);
    put8(b, h ? h->core_dropped : 0);
    put8(b, h ? h->read_barrier : 0);
    put8(b, h ? h->opening : 0);
    put8(b, h ? h->failstop : 0);
    put8(b, h ? h->fill_pct : 0xff);
    put64(b, h && h->have_flags ? h->state_free : 0);
    put32(b, h ? h->nvols : 0);
    for (uint32_t i = 0; h && i < h->nvols; i++) {
        const struct cluster_vol_report *v = &h->vols[i].v;
        put32(b, v->volume);
        put8(b, v->role);
        put8(b, v->health);
        put8(b, v->fault_reason);
        put64(b, v->epoch);
        putstr(b, v->domain);
        put64(b, v->series_len);
        put64(b, v->states_len);
        put64(b, v->fenced_age_ms);
        put64(b, v->wal_seg);
        put64(b, v->wal_off);
        put64(b, v->rid);
        put64(b, v->open_gen);
        put64(b, v->open_nonce);
        put(b, v->store_id, 16);
        put64(b, h->vols[i].fault_ns ? since(now, h->vols[i].fault_ns) / (1000 * MS) : 0);
    }
    put32(b, h ? h->ndoms : 0);
    for (uint32_t i = 0; h && i < h->ndoms; i++) {
        putstr(b, h->doms[i].name);
        put8(b, h->doms[i].state);
    }
    put32(b, h ? h->nunreach : 0);
    for (uint32_t i = 0; h && i < h->nunreach; i++) {
        put32(b, h->unreach[i].node);
        put32(b, h->unreach[i].age_ms);
    }
    put64(b, h && h->answered_ns ? since(now, h->answered_ns) / MS : UINT64_MAX);
    int64_t left = 0;
    if (self) {
        uint64_t m = mono_ns(), until = atomic_load(&g_lease_ns);
        left = until > m ? (int64_t)((until - m) / MS) : -(int64_t)((m - until) / MS) - 1;
    }
    put64(b, (uint64_t)left);
    char secstack[12288];
    char *secbuf = malloc(32768);
    size_t seccap = secbuf ? 32768u : sizeof secstack;
    char *sp = secbuf ? secbuf : secstack;
    sp[0] = '\0';
    if (h)
        creport_heard_format(&h->ext, h->id, sp, seccap);
    putstr(b, sp);
    free(secbuf);
    put32(b, h ? h->nfills : 0);
    for (uint32_t i = 0; h && i < h->nfills; i++) {
        const struct cluster_fill_report *f = &h->fills[i];
        put32(b, f->volume);
        put32(b, f->pos);
        put64(b, f->version);
        put64(b, f->done);
        put64(b, f->total);
        put8(b, f->whole);
    }
    put32(b, h ? h->nlive_objs : 0);
    for (uint32_t i = 0; h && i < h->nlive_objs; i++) {
        const struct cluster_live_objs_report *lo = &h->live_objs[i];
        uint32_t nsv = lo->nsv <= META_LIVE_SV_MAX ? lo->nsv : META_LIVE_SV_MAX;
        put32(b, lo->volume);
        put64(b, lo->epoch);
        put64(b, lo->stripe_version);
        put8(b, lo->overflow ? 1 : 0);
        put32(b, nsv);
        for (uint32_t k = 0; k < nsv; k++) {
            put64(b, lo->sv[k].stripe_version);
            put64(b, lo->sv[k].count);
        }
    }
}

static _Atomic(cluster_drv_counts_fn) g_drv_counts;
void cluster_set_drv_counts(cluster_drv_counts_fn fn) { atomic_store_explicit(&g_drv_counts, fn, memory_order_release); }
static _Atomic(void (*)(uint32_t)) g_gc_kick;
void cluster_set_gc_kick(void (*fn)(uint32_t volume)) { atomic_store_explicit(&g_gc_kick, fn, memory_order_release); }

static void put_status(struct buf *b)
{
    uint64_t now = iso_now_ns();
    put32(b, C.have_node ? C.id : 0);
    put8(b, C.r ? CLUSTER_MODE_CORE : C.have_node ? CLUSTER_MODE_WATCH : CLUSTER_MODE_NONE);
    put8(b, C.r ? (uint8_t)raft_get_role(C.r) : 0);
    const struct meta_state *S = view_state();
    put8(b, (uint8_t)(C.copy_stale || S != &C.sm));
    put64(b, C.r ? raft_get_term(C.r) : C.hint_term);
    put32(b, C.r ? raft_get_leader(C.r) : C.hint_leader);
    put64(b, C.r ? raft_get_commit(C.r) : C.hint_commit);
    put64(b, S->applied);
    uint32_t others = 0;
    for (size_t i = 0; i < C.nheard; i++)
        others += C.heard[i].id != C.id;
    put32(b, others + (C.have_node ? 1 : 0));
    if (C.have_node) {
        put32(b, C.id);
        put64(b, 0);
        put64(b, C.incarnation);
        put_heard_extra(b, heard_get(C.id), now, 1);
    }
    for (size_t i = 0; i < C.nheard; i++) {
        if (C.heard[i].id == C.id)
            continue;
        put32(b, C.heard[i].id);
        put64(b, (since(now, C.heard[i].ns)) / MS);
        put64(b, C.heard[i].inc);
        put_heard_extra(b, &C.heard[i], now, 0);
    }
    put8(b, (uint8_t)cluster_users_caught_up());
    uint64_t tr[CL_TR_N] = {0};
    struct ctr_counts cc;
    ctr_counts(&cc);
    tr[CL_TR_STARTED] = cc.started, tr[CL_TR_DONE] = cc.done, tr[CL_TR_TIMEDOUT] = cc.timedout;
    tr[CL_TR_CANCELLED] = cc.cancelled, tr[CL_TR_FALLBACK] = cc.fallback, tr[CL_TR_BALANCE] = cc.balance;
    cluster_drv_counts_fn dc = atomic_load_explicit(&g_drv_counts, memory_order_acquire);
    unsigned long ms, md, mc;
    cmove_counts(&ms, &md, &mc);
    tr[CL_TR_MV_STARTED] = ms, tr[CL_TR_MV_DONE] = md, tr[CL_TR_MV_CANCELLED] = mc;
    if (dc)
        dc(tr);
    put32(b, CL_TR_N);
    for (int i = 0; i < CL_TR_N; i++)
        put64(b, tr[i]);
    char mv[sizeof ((struct cluster_status *)0)->moves];
    cmove_status(mv, sizeof mv, now);
    putstr(b, mv);
    char lk[sizeof ((struct cluster_status *)0)->links];
    peerlink_links_status(lk, sizeof lk); /* 8 lines of at most ~70 bytes: never cut */
    putstr(b, lk);
    put64(b, cl_wall_ms());
    if (S->applied || S->config_len) {
        uint8_t *img;
        size_t len;
        if (meta_snapshot_encode(S, &img, &len) != META_OK)
            oom();
        put32(b, (uint32_t)len);
        put(b, img, len);
        free(img);
    } else {
        put32(b, 0);
    }
    /* Appended progress block (R14, r14-progress; D23): per-member latest HBS_PROGRESS with leader-computed stalled. */
    uint32_t pn = 0;
    const struct heard *self_h = C.have_node ? heard_get(C.id) : NULL;
    if (self_h && creport_heard_get(&self_h->ext, HBS_PROGRESS))
        pn++;
    for (size_t i = 0; i < C.nheard; i++) {
        if (C.heard[i].id == C.id)
            continue;
        if (creport_heard_get(&C.heard[i].ext, HBS_PROGRESS))
            pn++;
    }
    if (pn > 0) {
        uint64_t now_mono = creport_mono_ns();
        put32(b, 0x50524f47u); /* "PROG" */
        put8(b, 1u);
        put32(b, pn);
        for (int pass = 0; pass < 2; pass++) {
            size_t count = pass == 0 ? (self_h ? 1 : 0) : C.nheard;
            for (size_t i = 0; i < count; i++) {
                const struct heard *h = pass == 0 ? self_h : &C.heard[i];
                if (pass == 1 && h->id == C.id)
                    continue;
                const struct creport_progress *pr = creport_heard_get(&h->ext, HBS_PROGRESS);
                if (!pr)
                    continue;
                uint32_t nv = pr->nvols <= CREPORT_PROGRESS_VOLS_MAX ? pr->nvols : CREPORT_PROGRESS_VOLS_MAX;
                uint32_t ns = pr->nstores <= CREPORT_PROGRESS_STORES_MAX ? pr->nstores : CREPORT_PROGRESS_STORES_MAX;
                put32(b, h->id);
                put32(b, nv);
                for (uint32_t j = 0; j < nv; j++) {
                    const struct creport_vol_progress *v = &pr->vols[j];
                    uint8_t stalled = creport_progress_is_stalled(v->role, pr->sent_wall_ms, v->last_progress_ms,
                                                                  pr->recv_mono_ns, now_mono);
                    put32(b, v->volume);
                    put8(b, v->role);
                    put8(b, stalled);
                    put64(b, v->bytes_done);
                    put64(b, v->bytes_total);
                    put64(b, v->started_ms);
                    put64(b, v->last_progress_ms);
                    put32(b, v->settle_keys_waiting);
                    put64(b, v->settle_oldest_wait_s);
                    put64(b, v->young_scrub_age_s);
                }
                put32(b, ns);
                for (uint32_t j = 0; j < ns; j++) {
                    put32(b, pr->stores[j].store);
                    put64(b, pr->stores[j].scrub_age_s);
                    put64(b, pr->stores[j].drain_bytes_left);
                }
            }
        }
    }
}

static const char *leader_peer(void)
{
    uint32_t l = C.r ? raft_get_leader(C.r) : C.hint_leader;
    if (l && l == C.id && C.padv[0])
        return C.padv;
    const struct meta_member *m = l ? meta_member(peer_state(), l) : NULL;
    return m ? m->peer : "";
}

/* The leader's address for cluster_user_propose: at every role change (pump) and every 100 ms (users_duty, `tick`:
 * a leader's member record may be applied after the election that named it). */
static void ul_addr_refresh(int tick)
{
    const char *lp = C.r && raft_get_role(C.r) == RAFT_LEADER ? C.padv : leader_peer();
    pthread_mutex_lock(&ul_mu);
    if (!tick || !C.ul_tick_stale || !g_ul_addr[0])
        snprintf(g_ul_addr, sizeof g_ul_addr, "%s", lp);
    pthread_mutex_unlock(&ul_mu);
}

size_t cluster_volume_add_encode(const char *name, uint32_t replicas, uint8_t *out)
{
    size_t n = strlen(name);
    out[0] = (uint8_t)n;
    out[1] = (uint8_t)(n >> 8);
    memcpy(out + 2, name, n);
    for (int j = 0; j < 4; j++)
        out[2 + n + j] = (uint8_t)(replicas >> (8 * j));
    return 2 + n + 4;
}

size_t cluster_volume_add_ec_encode(const char *name, uint32_t replicas, uint8_t k, uint8_t m, uint8_t *out)
{
    size_t n = cluster_volume_add_encode(name, replicas, out);
    out[n] = k;
    out[n + 1] = m;
    return n + 2;
}

static size_t sh_put_str(uint8_t *out, size_t off, size_t cap, const char *s)
{
    size_t n = s ? strlen(s) : 0;
    if (off + 2 + n > cap || n > 65535)
        return 0;
    out[off] = (uint8_t)n;
    out[off + 1] = (uint8_t)(n >> 8);
    if (n)
        memcpy(out + off + 2, s, n);
    return off + 2 + n;
}

size_t cluster_volume_add_shared_encode_num(const char *name, uint32_t ncandidates, const char *path, const char *exp,
                                            const char *fstype, const char *group, uint32_t want_num, uint8_t *out,
                                            size_t cap)
{
    size_t o = sh_put_str(out, 0, cap, name);
    if (!o || o + 4 > cap)
        return 0;
    for (int j = 0; j < 4; j++)
        out[o + j] = (uint8_t)(ncandidates >> (8 * j));
    o += 4;
    if (!(o = sh_put_str(out, o, cap, path)))
        return 0;
    if (!(o = sh_put_str(out, o, cap, exp ? exp : "")))
        return 0;
    if (!(o = sh_put_str(out, o, cap, (fstype && fstype[0]) ? fstype : "nfs4")))
        return 0;
    if (!(o = sh_put_str(out, o, cap, group ? group : "")))
        return 0;
    if (want_num) {
        if (o + 4 > cap)
            return 0;
        for (int j = 0; j < 4; j++)
            out[o + j] = (uint8_t)(want_num >> (8 * j));
        o += 4;
    }
    return o;
}

size_t cluster_volume_add_shared_encode(const char *name, uint32_t ncandidates, const char *path, const char *exp,
                                        const char *fstype, const char *group, uint8_t *out, size_t cap)
{
    return cluster_volume_add_shared_encode_num(name, ncandidates, path, exp, fstype, group, 0, out, cap);
}

size_t cluster_domain_state_encode(const char *domain, uint8_t state, uint8_t *out, size_t cap)
{
    size_t o = sh_put_str(out, 0, cap, domain);
    if (!o || o + 1 > cap)
        return 0;
    out[o++] = state;
    return o;
}

size_t cluster_volume_relocate_encode(uint32_t volume, const char *exp, uint8_t *out, size_t cap)
{
    if (cap < 6)
        return 0;
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(volume >> (8 * j));
    return sh_put_str(out, 4, cap, exp ? exp : "");
}

size_t cluster_volume_ack_div_encode(uint32_t volume, uint8_t *out)
{
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(volume >> (8 * j));
    return 4;
}

size_t cluster_volume_move_shared_encode(uint32_t volume, uint32_t target, uint32_t dead_old, const char *who,
                                         uint8_t *out, size_t cap)
{
    if (cap < 14)
        return 0;
    const uint32_t v[3] = {volume, target, dead_old};
    for (int i = 0; i < 3; i++)
        for (int j = 0; j < 4; j++)
            out[4 * i + j] = (uint8_t)(v[i] >> (8 * j));
    return sh_put_str(out, 12, cap, who ? who : "");
}

size_t cluster_volume_force_encode(uint32_t volume, uint32_t node, uint8_t *out)
{
    for (int j = 0; j < 4; j++) {
        out[j] = (uint8_t)(volume >> (8 * j));
        out[4 + j] = (uint8_t)(node >> (8 * j));
    }
    return 8;
}

size_t cluster_volume_move_encode(uint32_t volume, uint32_t from, uint32_t to, uint32_t flags, uint8_t *out)
{
    const uint32_t v[4] = {volume, from, to, flags};
    for (int i = 0; i < 4; i++)
        for (int j = 0; j < 4; j++)
            out[4 * i + j] = (uint8_t)(v[i] >> (8 * j));
    return 16;
}

int cluster_volume_force_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *node)
{
    if (n != 8)
        return -1;
    *volume = *node = 0;
    for (int j = 0; j < 4; j++) {
        *volume |= (uint32_t)p[j] << (8 * j);
        *node |= (uint32_t)p[4 + j] << (8 * j);
    }
    return 0;
}

int cluster_volume_move_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *from, uint32_t *to,
                               uint32_t *flags)
{
    if (n != 16)
        return -1;
    uint32_t v[4] = {0};
    for (int i = 0; i < 4; i++)
        for (int j = 0; j < 4; j++)
            v[i] |= (uint32_t)p[4 * i + j] << (8 * j);
    *volume = v[0], *from = v[1], *to = v[2], *flags = v[3];
    return 0;
}

size_t cluster_node_op_encode(uint32_t node, uint8_t *out)
{
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(node >> (8 * j));
    return 4;
}

int cluster_node_op_decode(const uint8_t *p, size_t n, uint32_t *node)
{
    if (n != 4)
        return -1;
    *node = le32(p);
    return 0;
}

size_t cluster_node_drain_encode(uint32_t node, uint32_t flags, uint8_t *out)
{
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(node >> (8 * j));
    if (!flags)
        return 4;
    for (int j = 0; j < 4; j++)
        out[4 + j] = (uint8_t)(flags >> (8 * j));
    return 8;
}

int cluster_node_drain_decode(const uint8_t *p, size_t n, uint32_t *node, uint32_t *flags)
{
    if (n == 4) {
        *node = le32(p);
        *flags = 0;
        return 0;
    }
    if (n == 8) {
        *node = le32(p);
        *flags = le32(p + 4);
        return 0;
    }
    return -1;
}

size_t cluster_node_hold_encode(uint32_t node, uint32_t for_s, uint32_t flags, uint8_t *out)
{
    uint32_t v[3] = {node, for_s, flags};
    for (int i = 0; i < 3; i++)
        for (int j = 0; j < 4; j++)
            out[4 * i + j] = (uint8_t)(v[i] >> (8 * j));
    return 12;
}

int cluster_node_hold_decode(const uint8_t *p, size_t n, uint32_t *node, uint32_t *for_s, uint32_t *flags)
{
    if (n != 12)
        return -1;
    *node = le32(p);
    *for_s = le32(p + 4);
    *flags = le32(p + 8);
    return 0;
}

size_t cluster_node_replace_encode(uint32_t old_node, uint32_t new_node, uint8_t *out)
{
    return cluster_volume_force_encode(old_node, new_node, out);
}

int cluster_node_replace_decode(const uint8_t *p, size_t n, uint32_t *old_node, uint32_t *new_node)
{
    return cluster_volume_force_decode(p, n, old_node, new_node);
}

size_t cluster_node_replace_cancel_encode(uint32_t old_node, uint8_t *out)
{
    uint32_t v[3] = {old_node, 0, CLUSTER_REPLACE_CANCEL};
    for (int i = 0; i < 3; i++)
        for (int j = 0; j < 4; j++)
            out[4 * i + j] = (uint8_t)(v[i] >> (8 * j));
    return 12;
}

int cluster_node_replace_decode_ex(const uint8_t *p, size_t n, uint32_t *old_node, uint32_t *new_node, uint32_t *flags)
{
    if (n == 8) {
        *old_node = le32(p);
        *new_node = le32(p + 4);
        *flags = 0;
        return 0;
    }
    if (n == 12) {
        *old_node = le32(p);
        *new_node = le32(p + 4);
        *flags = le32(p + 8);
        return 0;
    }
    return -1;
}

size_t cluster_volume_move_pos_encode(uint32_t volume, uint32_t pos, uint32_t to, uint8_t *out)
{
    uint32_t v[3] = {volume, pos, to};
    for (int i = 0; i < 3; i++)
        for (int j = 0; j < 4; j++)
            out[4 * i + j] = (uint8_t)(v[i] >> (8 * j));
    return 12;
}

int cluster_volume_move_pos_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *pos, uint32_t *to)
{
    if (n != 12)
        return -1;
    *volume = le32(p);
    *pos = le32(p + 4);
    *to = le32(p + 8);
    return 0;
}

size_t cluster_balance_encode(uint32_t flags, uint8_t *out)
{
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(flags >> (8 * j));
    return 4;
}

int cluster_balance_decode(const uint8_t *p, size_t n, uint32_t *flags)
{
    if (!p || n != 4)
        return -1;
    *flags = le32(p);
    return 0;
}

size_t cluster_disk_op_encode(uint32_t node, const uint8_t store_id[16], uint8_t *out)
{
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(node >> (8 * j));
    memcpy(out + 4, store_id, 16);
    return 20;
}

int cluster_disk_op_decode(const uint8_t *p, size_t n, uint32_t *node, uint8_t store_id[16])
{
    if (!p || n != 20)
        return -1;
    *node = le32(p);
    memcpy(store_id, p + 4, 16);
    return 0;
}

size_t cluster_disk_replace_encode(uint32_t node, const uint8_t store_id[16], uint32_t flags, uint8_t *out)
{
    size_t n = cluster_disk_op_encode(node, store_id, out);
    if (flags == 0)
        return n;
    for (int j = 0; j < 4; j++)
        out[n + j] = (uint8_t)(flags >> (8 * j));
    return n + 4;
}

int cluster_disk_replace_decode(const uint8_t *p, size_t n, uint32_t *node, uint8_t store_id[16], uint32_t *flags)
{
    if (!p || (n != 20 && n != 24))
        return -1;
    *flags = n == 24 ? le32(p + 20) : 0;
    if (*flags & ~(uint32_t)CLUSTER_DISK_REPLACE_FORCE)
        return -1;
    return cluster_disk_op_decode(p, 20, node, store_id);
}

size_t cluster_disk_class_encode(uint32_t node, const uint8_t store_id[16], uint8_t disk_class, uint8_t *out)
{
    cluster_disk_op_encode(node, store_id, out);
    out[20] = disk_class;
    return 21;
}

int cluster_disk_class_decode(const uint8_t *p, size_t n, uint32_t *node, uint8_t store_id[16], uint8_t *disk_class)
{
    if (!p || n != 21)
        return -1;
    *node = le32(p);
    memcpy(store_id, p + 4, 16);
    *disk_class = p[20];
    return 0;
}

size_t cluster_volume_redundancy_encode(uint32_t volume, const struct meta_redundancy_target *target, uint32_t flags,
                                        uint8_t *out)
{
    for (int j = 0; j < 4; j++)
        out[j] = (uint8_t)(volume >> (8 * j));
    out[4] = target ? target->redundancy : 0;
    out[5] = target ? target->ec_k : 0;
    out[6] = target ? target->ec_m : 0;
    out[7] = 0;
    uint32_t rep = target ? target->replicas : 0;
    for (int j = 0; j < 4; j++)
        out[8 + j] = (uint8_t)(rep >> (8 * j));
    for (int j = 0; j < 4; j++)
        out[12 + j] = (uint8_t)(flags >> (8 * j));
    return 16;
}

int cluster_volume_redundancy_decode(const uint8_t *p, size_t n, uint32_t *volume,
                                     struct meta_redundancy_target *target, uint32_t *flags)
{
    if (!p || n != 16 || p[7] != 0)
        return -1;
    *volume = le32(p);
    memset(target, 0, sizeof *target);
    target->redundancy = p[4];
    target->ec_k = p[5];
    target->ec_m = p[6];
    target->replicas = le32(p + 8);
    *flags = le32(p + 12);
    return 0;
}

#ifdef TSDB_TEST_HOOKS
static pthread_mutex_t g_vm_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_vm_on;
static char g_vm_file[1100];
#endif

int cluster_versions_mixed(void)
{
#ifdef TSDB_TEST_HOOKS
    char path[1100];
    int on = 0;
    pthread_mutex_lock(&g_vm_mu);
    on = g_vm_on;
    if (on)
        snprintf(path, sizeof path, "%s", g_vm_file);
    pthread_mutex_unlock(&g_vm_mu);
    if (on && access(path, F_OK) == 0)
        return 1;
#endif
    return cluster_builds_mixed();
}

size_t cluster_volume_salvage_encode(uint32_t volume, uint32_t flags, uint8_t *out)
{
    for (int j = 0; j < 4; j++) {
        out[j] = (uint8_t)(volume >> (8 * j));
        out[4 + j] = (uint8_t)(flags >> (8 * j));
    }
    return 8;
}

int cluster_volume_salvage_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *flags)
{
    if (!p || n != 8)
        return -1;
    *volume = le32(p);
    *flags = le32(p + 4);
    return 0;
}

static int salvage_dir_valid(const char *s, size_t len)
{
    if (!s || len == 0 || len >= META_BACKUP_DIR_MAX)
        return 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c < 0x20 || c == 0x7f)
            return 0;
    }
    /* Reject path traversal ("..") components. */
    size_t i = 0;
    while (i < len) {
        while (i < len && s[i] == '/')
            i++;
        size_t start = i;
        while (i < len && s[i] != '/')
            i++;
        if (i - start == 2 && s[start] == '.' && s[start + 1] == '.')
            return 0;
    }
    return 1;
}

size_t cluster_volume_salvage_encode_ex(const struct cluster_salvage_req *req, uint8_t *out, size_t cap)
{
    if (!req || !out || cap < 8)
        return 0;
    if (!(req->flags & CLUSTER_SALVAGE_FROM_BACKUP)) {
        if (req->backup_dir[0] != '\0' || req->has_uuid)
            return 0;
        return cluster_volume_salvage_encode(req->volume, req->flags, out);
    }
    size_t dlen = strlen(req->backup_dir);
    if (!salvage_dir_valid(req->backup_dir, dlen))
        return 0;
    size_t need = 8 + 2 + dlen + 1 + 16;
    if (cap < need)
        return 0;
    cluster_volume_salvage_encode(req->volume, req->flags, out);
    size_t o = 8;
    out[o++] = (uint8_t)(dlen & 0xffu);
    out[o++] = (uint8_t)((dlen >> 8) & 0xffu);
    memcpy(out + o, req->backup_dir, dlen);
    o += dlen;
    out[o++] = req->has_uuid ? 1u : 0u;
    if (req->has_uuid)
        memcpy(out + o, req->cluster_uuid, 16);
    else
        memset(out + o, 0, 16);
    o += 16;
    return o;
}

int cluster_volume_salvage_decode_ex(const uint8_t *p, size_t n, struct cluster_salvage_req *out)
{
    if (!p || !out || n < 8)
        return -1;
    memset(out, 0, sizeof *out);
    out->volume = le32(p);
    out->flags = le32(p + 4);
    if (!(out->flags & CLUSTER_SALVAGE_FROM_BACKUP))
        return n == 8 ? 0 : -1;
    if (n < 8 + 2 + 1 + 16)
        return -1;
    uint16_t dlen = (uint16_t)p[8] | ((uint16_t)p[9] << 8);
    if (dlen == 0 || dlen >= META_BACKUP_DIR_MAX || (size_t)8 + 2 + dlen + 1 + 16 != n)
        return -1;
    if (!salvage_dir_valid((const char *)(p + 10), dlen))
        return -1;
    memcpy(out->backup_dir, p + 10, dlen);
    out->backup_dir[dlen] = '\0';
    size_t o = 10 + dlen;
    out->has_uuid = p[o++];
    if (out->has_uuid > 1)
        return -1;
    memcpy(out->cluster_uuid, p + o, 16);
    if (!out->has_uuid) {
        for (int i = 0; i < 16; i++)
            if (out->cluster_uuid[i] != 0)
                return -1;
    }
    return 0;
}

/* A volume's name: what clients name it by (letters, digits, '_', '-', '.'; not "." or ".."). */
static int text_ok_cl(const char *s)
{
    if (!strcmp(s, ".") || !strcmp(s, ".."))
        return 0;
    for (; *s; s++)
        if (!((*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') || (*s >= '0' && *s <= '9') || *s == '_' ||
              *s == '-' || *s == '.'))
            return 0;
    return 1;
}

/* Build a place_member (and optional place_fill) snapshot of the Raft leader's heartbeat view, shared by
 * cl_place_volume, cl_place_stripe, and place_duty so all three see identical member liveness, disk usage and store
 * counts. Per-member disk usage rows are packed in the same allocation after pm[0..nm) so free(pm) releases all. */
static struct place_member *build_place_members(uint64_t now, uint32_t *nm_out, struct place_fill **pf_out,
                                                uint32_t *nf_out)
{
    _Static_assert(_Alignof(struct place_member) >= _Alignof(struct place_disk_usage),
                   "place_disk_usage alignment after place_member array");
    uint32_t nm = C.sm.nmembers;
    *nm_out = nm;
    if (pf_out)
        *pf_out = NULL;
    if (nf_out)
        *nf_out = 0;
    uint32_t total_fills = 0, nf = 0;
    struct place_fill *pf = NULL;
    if (pf_out && nf_out) {
        for (size_t i = 0; i < C.nheard; i++)
            total_fills += C.heard[i].nfills;
        if (total_fills) {
            pf = calloc(total_fills, sizeof *pf);
            if (!pf)
                oom();
        }
    }
    uint32_t total_disks = 0;
    for (uint32_t i = 0; i < nm; i++) {
        struct heard *h = heard_get(C.sm.members[i].id);
        const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
        if (hd && hd->ndisks > 0)
            total_disks += hd->ndisks <= META_DISKS_MAX ? hd->ndisks : META_DISKS_MAX;
    }
    size_t pm_bytes = (size_t)nm * sizeof(struct place_member);
    size_t du_bytes = (size_t)total_disks * sizeof(struct place_disk_usage);
    struct place_member *pm = nm ? calloc(1, pm_bytes + du_bytes) : NULL;
    if (nm && !pm)
        oom();
    struct place_disk_usage *du_pool = total_disks ? (struct place_disk_usage *)((uint8_t *)pm + pm_bytes) : NULL;
    uint32_t du_off = 0;
    for (uint32_t i = 0; i < nm; i++) {
        uint32_t id = C.sm.members[i].id;
        struct heard *h = heard_get(id);
        pm[i].id = id;
        pm[i].fill_pct = 0xff; /* unknown unless reported in HBS_NODE */
        uint64_t last = heard_ns(id, now);
        pm[i].heard_age_ms = last ? since(now, last) / MS : UINT64_MAX;
        if (id == C.id) {
            pm[i].opening = (uint8_t)(atomic_load_explicit(&g_hb_opening, memory_order_relaxed) != 0);
            pm[i].failstop = (uint8_t)(atomic_load_explicit(&g_hb_failstop, memory_order_relaxed) != 0);
            pm[i].fill_pct = atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed);
            pm[i].chunk_stores = atomic_load_explicit(&g_chunk_stores, memory_order_relaxed);
            pm[i].adopt_old = disks_adopt_info(NULL);
            pm[i].heard_age_ms = 0;
        }
        if (h) {
            pm[i].opening = h->opening;
            pm[i].failstop = h->failstop;
            pm[i].fill_pct = h->fill_pct;
            if (id != C.id)
                pm[i].chunk_stores = h->have_stores ? h->chunk_stores : 0;
            const struct hbs_disks *hd = creport_heard_get(&h->ext, HBS_DISKS);
            if (hd)
                pm[i].adopt_old = hd->adopt_old;
            if (hd && hd->ndisks > 0 && du_pool) {
                uint32_t nd = hd->ndisks <= META_DISKS_MAX ? hd->ndisks : META_DISKS_MAX;
                if (du_off + nd <= total_disks) {
                    struct place_disk_usage *dst = &du_pool[du_off];
                    for (uint32_t d = 0; d < nd; d++) {
                        memcpy(dst[d].store_id, hd->disks[d].store_id, 16);
                        dst[d].disk_class = hd->disks[d].disk_class;
                        dst[d].uses = hd->disks[d].uses;
                        dst[d].state = hd->disks[d].state;
                        dst[d].have_usage = hd->disks[d].have_usage;
                        dst[d].no_local_room = (hd->disks[d].dev_flags & HBS_DISK_DF_NO_LOCAL_ROOM) != 0 ? 1u : 0u;
                        dst[d].size_bytes = hd->disks[d].size_bytes;
                        dst[d].young_bytes = hd->disks[d].young_bytes;
                        dst[d].chunk_bytes = hd->disks[d].chunk_bytes;
                        dst[d].young_peak_7d = hd->disks[d].young_peak_7d;
                    }
                    pm[i].disks = dst;
                    pm[i].ndisks = nd;
                    du_off += nd;
                }
            }
            if (pf_out) {
                for (uint32_t j = 0; j < h->nvols && pm[i].nfaults < PLACE_FAULTS_MAX; j++) {
                    if (h->vols[j].v.health == CL_HEALTH_LOCAL_FAULT && h->vols[j].fault_ns) {
                        pm[i].faults[pm[i].nfaults].volume = h->vols[j].v.volume;
                        pm[i].faults[pm[i].nfaults].fault_s = since(now, h->vols[j].fault_ns) / (1000 * MS);
                        pm[i].nfaults++;
                    }
                }
                for (uint32_t j = 0; j < h->nfills && nf < total_fills; j++) {
                    pf[nf].node = id;
                    pf[nf].volume = h->fills[j].volume;
                    pf[nf].pos = h->fills[j].pos;
                    pf[nf].stripe_version = h->fills[j].version;
                    pf[nf].done = h->fills[j].done;
                    pf[nf].total = h->fills[j].total;
                    pf[nf].whole = h->fills[j].whole;
                    nf++;
                }
            }
        }
    }
    if (pf_out)
        *pf_out = pf;
    if (nf_out)
        *nf_out = nf;
    return pm;
}

/* Collect active `node replace OLD NEW` intents from metadata (member.replaced_by != 0) for place_in.replaces[]. */
static struct place_replace *build_place_replaces(uint32_t *nr_out)
{
    *nr_out = 0;
    uint32_t nr = 0;
    for (uint32_t i = 0; i < C.sm.nmembers; i++)
        if (C.sm.members[i].replaced_by)
            nr++;
    if (!nr)
        return NULL;
    struct place_replace *pr = calloc(nr, sizeof *pr);
    if (!pr)
        oom();
    uint32_t k = 0;
    for (uint32_t i = 0; i < C.sm.nmembers; i++)
        if (C.sm.members[i].replaced_by)
            pr[k++] = (struct place_replace){.old_node = C.sm.members[i].id, .new_node = C.sm.members[i].replaced_by};
    *nr_out = k;
    return pr;
}

static int heard_fresh(uint32_t id, uint64_t now);

/* Collect per-member volume WAL log bounds from fresh heartbeats for place_return log-move cancel (E28, D13). */
static struct place_vol_log *build_place_vol_logs(uint64_t now, uint32_t *nvl_out)
{
    *nvl_out = 0;
    uint32_t total = 0;
    for (uint32_t i = 0; i < C.sm.nmembers; i++) {
        uint32_t id = C.sm.members[i].id;
        if (id != C.id && !heard_fresh(id, now))
            continue;
        struct heard *h = heard_get(id);
        if (h)
            total += h->nvols;
    }
    if (!total)
        return NULL;
    struct place_vol_log *vl = calloc(total, sizeof *vl);
    if (!vl)
        oom();
    uint32_t k = 0;
    for (uint32_t i = 0; i < C.sm.nmembers; i++) {
        uint32_t id = C.sm.members[i].id;
        if (id != C.id && !heard_fresh(id, now))
            continue;
        struct heard *h = heard_get(id);
        if (!h)
            continue;
        for (uint32_t j = 0; j < h->nvols && k < total; j++) {
            const struct cluster_vol_report *rv = &h->vols[j].v;
            vl[k++] = (struct place_vol_log){
                .node = id,
                .volume = rv->volume,
                .rid = rv->rid,
                .epoch = rv->epoch,
                .log_start = rv->log_start,
                .log_end = rv->log_end,
                .is_leader = (uint8_t)(rv->role == CL_ROLE_OWNER),
                .healthy = (uint8_t)(rv->health == CL_HEALTH_OK),
            };
        }
    }
    *nvl_out = k;
    return vl;
}

/* Initial log-replica placement for VOLUME_ADD / VOLUME_RESTORE: delegates to pure server/place.c (r9-plan, r13-place). */
int cl_place_volume(uint32_t n, uint64_t now, uint32_t *nodes)
{
    uint32_t nm = 0, nr = 0;
    struct place_member *pm = build_place_members(now, &nm, NULL, NULL);
    struct place_replace *pr = build_place_replaces(&nr);
    struct place_in in = {
        .sm = &C.sm,
        .members = pm,
        .nmembers = nm,
        .mono_ms = now / MS,
        .self_id = C.id,
        .mutant = place_mutant_env(),
        .replaces = pr,
        .nreplaces = nr,
    };
    place_settings_default(&in.set);
    in.set.young_move_pct = C.sm.set.young_move_pct;
    in.set.young_high_pct = C.sm.set.young_high_pct;
    int rc = place_volume(&in, n, nodes);
    free(pr);
    free(pm);
    return rc;
}

/* Initial EC stripe-group placement for VOLUME_ADD_EC / VOLUME_RESTORE: delegates to pure server/place.c. */
int cl_place_stripe(uint32_t ns, uint64_t now, uint32_t *stripe, uint32_t *qualify)
{
    uint32_t nm = 0, nr = 0;
    struct place_member *pm = build_place_members(now, &nm, NULL, NULL);
    struct place_replace *pr = build_place_replaces(&nr);
    struct place_in in = {
        .sm = &C.sm,
        .members = pm,
        .nmembers = nm,
        .mono_ms = now / MS,
        .self_id = C.id,
        .mutant = place_mutant_env(),
        .replaces = pr,
        .nreplaces = nr,
    };
    place_settings_default(&in.set);
    in.set.young_move_pct = C.sm.set.young_move_pct;
    in.set.young_high_pct = C.sm.set.young_high_pct;
    int rc = place_stripe(&in, ns, stripe, qualify);
    free(pr);
    free(pm);
    return rc;
}

static void admin_volume_add(struct conn *c, uint32_t reqid, struct rd *r, int ec)
{
    struct meta_volume_add a = {0};
    getstr(r, a.name, sizeof a.name);
    uint32_t n = get32(r);
    uint8_t ek = 0, em = 0; /* R8: k + m of an erasure-coded volume (CLUSTER_OP_VOLUME_ADD_EC); 0: replicas */
    if (ec) {
        ek = get8(r);
        em = get8(r);
        if (!r->bad && (ek < 1 || ek > META_EC_K_MAX || em < 1 || em > META_EC_M_MAX))
            r->bad = 1;
    }
    if (!r->bad && r->off != r->len) /* a VOLUME_ADD with k and m is a client's error, never a replicas volume */
        r->bad = 1;
    if (r->bad || !a.name[0] || !text_ok_cl(a.name)) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    if (!n)
        n = ek ? (uint32_t)em + 1 : C.sm.set.replication;
    if (C.sm.mode != META_MODE_REPLICATED || n < 1 || n > META_REPLICAS_MAX) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    /* an EC volume's log group is m + 1 replicas (E3); fewer only in the test mode of TSDB_CLUSTER_WRITES=1 (cvol.c),
     * so that a 1-replica EC volume can be tested */
#ifdef TSDB_TEST_HOOKS
    const char *tw = getenv("TSDB_CLUSTER_WRITES");
    if (ek && n != (uint32_t)em + 1 && !(n < (uint32_t)em + 1 && tw && !strcmp(tw, "1"))) {
#else
    if (ek && n != (uint32_t)em + 1) {
#endif
        char msg[160];
        int ml = snprintf(msg, sizeof msg, "an ec=%u+%u volume has %u replicas (m + 1), not %" PRIu32, ek, em, em + 1, n);
        say("volume add %s: %s", a.name, msg);
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, (size_t)ml);
        return;
    }
    for (uint32_t i = 0; i < C.sm.nvolumes; i++)
        if (!strcmp(C.sm.volumes[i].name, a.name)) {
            admin_reply(c->serial, reqid, META_ERR_EXISTS, NULL, 0);
            return;
        }
    /* the next free number; 0 is never a cluster volume's (a node's root keeps volume 0 for its USERS) */
    a.number = C.sm.next_volume ? C.sm.next_volume : 1;
    if (a.number > META_VOLUME_MAX) {
        admin_reply(c->serial, reqid, META_ERR_RANGE, NULL, 0);
        return;
    }
    if (cl_place_volume(n, iso_now_ns(), a.nodes) != 0) {
        say("volume add %s: fewer than %" PRIu32 " live members take volumes", a.name, n);
        admin_reply(c->serial, reqid, CLUSTER_ERR_FEW, NULL, 0);
        return;
    }
    if (ek) {
        uint32_t qualify = 0;
        if (cl_place_stripe((uint32_t)ek + em, iso_now_ns(), a.stripe, &qualify) != 0) {
            char msg[160];
            int ml = snprintf(msg, sizeof msg,
                              "%" PRIu32 " members qualify for an ec=%u+%u stripe group of %u (live, taking volumes, a "
                              "chunk store up)", qualify, ek, em, ek + em);
            say("volume add %s: %s", a.name, msg);
            admin_reply(c->serial, reqid, CLUSTER_ERR_FEW, msg, (size_t)ml);
            return;
        }
        a.redundancy = META_RED_EC;
        a.ec_k = ek;
        a.ec_m = em;
        a.nstripe = (uint32_t)ek + em;
        uint8_t first_cls = META_DISK_NONE;
        int mixed = 0;
        for (uint32_t i = 0; i < a.nstripe; i++) {
            uint8_t cls = place_member_chunk_class(meta_member(&C.sm, a.stripe[i]));
            if (cls == META_DISK_NONE)
                continue;
            if (first_cls == META_DISK_NONE)
                first_cls = cls;
            else if (cls != first_cls)
                mixed = 1;
        }
        if (mixed)
            say("volume add %s: warning: ec=%u+%u stripe group spans mixed disk classes (fewer than %u same-class "
                "storage members qualified)", a.name, ek, em, ek + em);
    }
    a.n = n;
    a.kind = META_VOL_REPLICATED;
    a.min_isr = meta_volume_min_isr(a.redundancy, a.ec_m, n, C.sm.set.min_isr);
    tsdb_random(a.uuid, sizeof a.uuid);
    for (uint32_t i = 0; i < n; i++) {
        int dup;
        do {
            tsdb_random(&a.rid[i], sizeof a.rid[i]);
            dup = !a.rid[i];
            for (uint32_t j = 0; j < i; j++)
                dup |= a.rid[j] == a.rid[i];
        } while (dup);
    }
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_volume_add(&e, &a);
    C.pend_volume = a.number + 1;
    propose(&e, c->serial, reqid, 0);
    C.pend_volume = 0;
}

static void admin_volume_add_shared(struct conn *c, uint32_t reqid, struct rd *r)
{
    struct meta_volume_add a = {0};
    getstr(r, a.name, sizeof a.name);
    uint32_t n = get32(r);
    getstr(r, a.st.path, sizeof a.st.path);
    getstr(r, a.st.export, sizeof a.st.export);
    getstr(r, a.st.fstype, sizeof a.st.fstype);
    getstr(r, a.st.group, sizeof a.st.group);
    uint32_t want_num = 0;
    if (!r->bad && r->off < r->len)
        want_num = get32(r);
    if (!r->bad && r->off != r->len)
        r->bad = 1;
    if (r->bad || !a.name[0] || !text_ok_cl(a.name) || a.st.path[0] != '/') {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    /* MUST-FIX 6: validate every meta_apply condition BEFORE mutating disk (shlock_prepare_vol_dir)! */
    if (!a.st.export[0]) {
        const char *msg = "shared volume requires --export SERVER:/EXPORT";
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, strlen(msg));
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE, lp,
                    strlen(lp));
        return;
    }
    if (C.sm.mode != META_MODE_SHARED) {
        const char *msg = "deployment is not in shared mode (use --mode shared at cluster init)";
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, strlen(msg));
        return;
    }
    if (!n)
        n = C.sm.set.replication;
    if (n < 1 || n > META_REPLICAS_MAX) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!a.st.fstype[0])
        snprintf(a.st.fstype, sizeof a.st.fstype, "nfs4");
    for (uint32_t i = 0; i < C.sm.nvolumes; i++) {
        if (!strcmp(C.sm.volumes[i].name, a.name) ||
            (C.sm.volumes[i].kind == META_VOL_SHARED && !strcmp(C.sm.volumes[i].st.path, a.st.path)) ||
            (want_num && C.sm.volumes[i].number == want_num)) {
            admin_reply(c->serial, reqid, META_ERR_EXISTS, NULL, 0);
            return;
        }
    }
    a.number = want_num ? want_num : (C.sm.next_volume ? C.sm.next_volume : 1);
    if (a.number == 0 || a.number > META_VOLUME_MAX) {
        admin_reply(c->serial, reqid, META_ERR_RANGE, NULL, 0);
        return;
    }
    if (cl_place_volume(n, iso_now_ns(), a.nodes) != 0) {
        say("shared volume add %s: fewer than %" PRIu32 " live members take volumes", a.name, n);
        admin_reply(c->serial, reqid, CLUSTER_ERR_FEW, NULL, 0);
        return;
    }
    a.n = n;
    a.kind = META_VOL_SHARED;
    a.min_isr = 1;
    tsdb_random(a.uuid, sizeof a.uuid);
    /* Shared volumes keep rid[i] == 0 (meta.c invariant). Directory preparation (META + FNO + LOCK) runs on
     * the candidate compute node's shvol_main worker thread (never on the Raft event loop, so witness leaders
     * work and NFS hangs never stall Raft). */
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_volume_add(&e, &a);
    C.pend_volume = a.number + 1;
    propose(&e, c->serial, reqid, 0);
    C.pend_volume = 0;
}

static void admin_domain_state(struct conn *c, uint32_t reqid, struct rd *r)
{
    char dname[META_DOMAIN_MAX];
    getstr(r, dname, sizeof dname);
    uint8_t st = get8(r);
    if (!r->bad && r->off != r->len)
        r->bad = 1;
    if (r->bad || !dname[0] || st > META_DOM_ROLLED_BACK) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!cl_leading()) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE, lp,
                    strlen(lp));
        return;
    }
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_domain_state(&e, dname, (int)st);
    const char *st_s = st == META_DOM_MAINTENANCE ? "maintenance" : st == META_DOM_ROLLED_BACK ? "rolled-back" : "normal";
    char msg[256];
    snprintf(msg, sizeof msg, "domain %s state set to %s\n", dname, st_s);
    free(C.pend_text);
    C.pend_text = strdup(msg);
    if (propose(&e, c->serial, reqid, 0) != ISO_OK) {
        free(C.pend_text);
        C.pend_text = NULL;
    }
}

static void admin_volume_relocate(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t vol = get32(r);
    char exp[META_PATH_MAX];
    getstr(r, exp, sizeof exp);
    if (!r->bad && r->off != r->len)
        r->bad = 1;
    if (r->bad || !exp[0]) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!cl_leading()) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE, lp,
                    strlen(lp));
        return;
    }
    const struct meta_volume *v = meta_volume(&C.sm, vol);
    if (!v || v->kind != META_VOL_SHARED) {
        admin_reply(c->serial, reqid, v ? META_ERR_INVALID : META_ERR_NOTFOUND, NULL, 0);
        return;
    }
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_volume_relocate(&e, vol, v->epoch, exp);
    char msg[256];
    snprintf(msg, sizeof msg, "volume %" PRIu32 " relocated export to %s\n", vol, exp);
    free(C.pend_text);
    C.pend_text = strdup(msg);
    if (propose(&e, c->serial, reqid, 0) != ISO_OK) {
        free(C.pend_text);
        C.pend_text = NULL;
    }
}

static void vmsg_send(const struct cluster_vmsg *m, uint32_t to);

static int div_acked_has(uint32_t vol)
{
    for (size_t i = 0; i < C.ndiv_acked; i++)
        if (C.div_acked[i] == vol)
            return 1;
    return 0;
}

static void div_acked_add(uint32_t vol)
{
    if (div_acked_has(vol))
        return;
    if (C.ndiv_acked == C.div_acked_cap) {
        size_t ncap = C.div_acked_cap ? C.div_acked_cap * 2 : 16;
        uint32_t *p = realloc(C.div_acked, ncap * sizeof *p);
        if (!p)
            oom();
        C.div_acked = p;
        C.div_acked_cap = ncap;
    }
    C.div_acked[C.ndiv_acked++] = vol;
}

static void admin_volume_ack_divergence(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t vol = get32(r);
    if (!r->bad && r->off != r->len)
        r->bad = 1;
    if (r->bad) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!cl_leading()) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE, lp,
                    strlen(lp));
        return;
    }
    const struct meta_volume *v = meta_volume(&C.sm, vol);
    if (!v || v->kind != META_VOL_SHARED) {
        admin_reply(c->serial, reqid, v ? META_ERR_INVALID : META_ERR_NOTFOUND, NULL, 0);
        return;
    }
    /* MUST-FIX 7: broadcast per-volume CL_VMSG_SH_ACK_DIV to EVERY candidate of volume `vol`
     * (including non-Raft-leader volume owners!) so ONLY volume `vol` clears its DIVERGED flag. */
    struct cluster_vmsg am = {.kind = CL_VMSG_SH_ACK_DIV, .volume = vol, .epoch = v->epoch};
    for (uint32_t k = 0; k < v->nrep; k++)
        vmsg_send(&am, v->rep[k].node);
    /* Clear any cached LOCAL_FAULT for `vol` in heard right away so fast back-to-back acks on
     * sibling volumes do not see a stale heartbeat before shvol's fresh heartbeat arrives. */
    struct heard *vh = heard_get(v->leader);
    if (vh) {
        for (uint32_t j = 0; j < vh->nvols; j++) {
            if (vh->vols[j].v.volume == vol && vh->vols[j].v.health == CL_HEALTH_LOCAL_FAULT)
                vh->vols[j].v.health = CL_HEALTH_OK;
        }
    }
    /* Reset domain metadata from ROLLED_BACK -> NORMAL only if no other un-acked volume in that
     * domain is still reporting LOCAL_FAULT; C.div_acked is only populated while in ROLLED_BACK
     * and cleared on applied META_OP_DOMAIN_STATE, Raft role/term change, snapshot restore, or stop. */
    const char *dkey = v->st.group[0] ? v->st.group : v->st.path;
    const struct meta_domain *md = meta_domain(&C.sm, dkey);
    if (md && md->state == META_DOM_ROLLED_BACK) {
        div_acked_add(vol);
        int others_diverged = 0;
        for (uint32_t i = 0; i < C.sm.nvolumes; i++) {
            const struct meta_volume *ov = &C.sm.volumes[i];
            if (ov->kind != META_VOL_SHARED || ov->number == vol || div_acked_has(ov->number))
                continue;
            const char *okey = ov->st.group[0] ? ov->st.group : ov->st.path;
            if (strcmp(okey, dkey) != 0)
                continue;
            const struct heard *oh = heard_get(ov->leader);
            if (oh) {
                for (uint32_t j = 0; j < oh->nvols; j++) {
                    if (oh->vols[j].v.volume == ov->number && oh->vols[j].v.health == CL_HEALTH_LOCAL_FAULT)
                        others_diverged = 1;
                }
            }
        }
        if (!others_diverged) {
            struct meta_entry e;
            meta_entry_init(&e);
            meta_op_domain_state(&e, dkey, META_DOM_NORMAL);
            char msg[512];
            snprintf(msg, sizeof msg, "volume %" PRIu32 " divergence acknowledged (domain %s reset to normal)\n", vol,
                     dkey);
            free(C.pend_text);
            C.pend_text = strdup(msg);
            if (propose(&e, c->serial, reqid, 0) != ISO_OK) {
                free(C.pend_text);
                C.pend_text = NULL;
            }
            return;
        }
    }
    char msg[128];
    int ml = snprintf(msg, sizeof msg, "volume %" PRIu32 " divergence acknowledged\n", vol);
    admin_reply(c->serial, reqid, 0, msg, (size_t)ml);
}

static void admin_volume_move_shared(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t vol = get32(r);
    uint32_t target = get32(r);
    uint32_t dead_old = get32(r);
    char who[META_NAME_MAX];
    getstr(r, who, sizeof who);
    if (!r->bad && r->off != r->len)
        r->bad = 1;
    if (r->bad || !target) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!cl_leading()) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE, lp,
                    strlen(lp));
        return;
    }
    const struct meta_volume *v = meta_volume(&C.sm, vol);
    if (!v || v->kind != META_VOL_SHARED) {
        admin_reply(c->serial, reqid, v ? META_ERR_INVALID : META_ERR_NOTFOUND, NULL, 0);
        return;
    }
    if (dead_old && dead_old != v->leader) {
        char msg[160];
        int ml = snprintf(msg, sizeof msg, "volume %" PRIu32 " is owned by node %" PRIu32 ", not %" PRIu32, vol,
                          v->leader, dead_old);
        admin_reply(c->serial, reqid, META_ERR_STALE, msg, (size_t)ml);
        return;
    }
    if (!meta_replica(v, target)) {
        const char *msg = "target node is not a candidate of this shared volume";
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, strlen(msg));
        return;
    }
    struct meta_grant g = {0};
    g.number = vol;
    g.epoch = v->epoch;
    g.isr_version = v->isr_version;
    uint64_t next_ep = (target == v->leader) ? v->epoch + 1 : v->epoch + 2;
    if (v->highest_seen >= next_ep)
        next_ep = v->highest_seen + 1;
    if (next_ep + 1 >= META_EPOCH_LIMIT) {
        admin_reply(c->serial, reqid, META_ERR_RANGE, NULL, 0);
        return;
    }
    g.new_epoch = next_ep;
    g.leader = target;
    g.pos = v->pos;
    if (dead_old) {
        g.reason = META_GR_UNHEARD;
        g.att.kind = META_ATT_OPERATOR;
        snprintf(g.att.who, sizeof g.att.who, "%s", who[0] ? who : "operator");
        struct timespec wts;
        clock_gettime(CLOCK_REALTIME, &wts);
        g.att.ms = (uint64_t)wts.tv_sec * 1000ULL + (uint64_t)wts.tv_nsec / 1000000ULL;
    } else {
        g.reason = META_GR_PLANNED;
    }
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_volume_leader(&e, &g);
    char msg[192];
    snprintf(msg, sizeof msg, "volume %" PRIu32 " granted to node %" PRIu32 " at epoch %" PRIu64 "%s\n", vol, target,
             next_ep, dead_old ? " (operator attested)" : " (planned handoff)");
    free(C.pend_text);
    C.pend_text = strdup(msg);
    if (propose(&e, c->serial, reqid, 0) != ISO_OK) {
        free(C.pend_text);
        C.pend_text = NULL;
    }
}

/* ---- users (S2-1): USER_PUT, USER_DEL through the Raft leader, answered after commit with the members still below
 * the entry (users_duty); USER_GET from any copy */

static int uname_ok(const char *s)
{
    if (!s[0])
        return 0;
    for (; *s; s++)
        if ((unsigned char)*s < 0x20 || *s == 0x7f)
            return 0;
    return 1;
}

static void admin_user_change(struct conn *c, uint32_t reqid, struct rd *r, int del)
{
    struct upend *u = calloc(1, sizeof *u);
    if (!u)
        oom();
    getstr(r, u->name, sizeof u->name);
    uint64_t version = get64(r);
    u->wait_ms = get32(r);
    uint32_t blen = del ? 0 : get32(r);
    const uint8_t *blob = r->p + r->off;
    if (!r->bad && (blen > META_USER_BLOB_MAX || !need(r, blen)))
        r->bad = 1;
    if (!r->bad)
        r->off += blen;
    char actor[META_USER_NAME_MAX] = ""; /* the actor guard (meta_op_user_put_as): tsdbd's admin ops send it */
    uint64_t aver = 0;
    if (!r->bad && r->off < r->len) {
        getstr(r, actor, sizeof actor);
        aver = get64(r);
        if (!r->bad && (r->off != r->len || !uname_ok(actor)))
            r->bad = 1;
    }
    if (r->bad || !uname_ok(u->name) || (!del && blen < META_USER_UID_LEN) || u->wait_ms > 3600000) {
        free(u);
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        free(u);
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    const struct meta_user *cur = meta_user(&C.sm, u->name);
    if (del && !cur) {
        free(u);
        admin_reply(c->serial, reqid, META_ERR_NOTFOUND, NULL, 0);
        return;
    }
    u->uid = cur ? cur->uid : 0;
    struct meta_entry e;
    meta_entry_init(&e);
    if (del)
        meta_op_user_del_as(&e, u->name, actor, aver);
    else
        meta_op_user_put_as(&e, u->name, version, blob, blen, actor, aver);
    int early = cl_mutant() == CLM_DROPNOTCOMMITTED;
    C.pend_user = u;
    iso_err rc = propose(&e, early ? 0 : c->serial, reqid, 0);
    if (C.pend_user) { /* not proposed: propose() answered RETRY */
        free(C.pend_user);
        C.pend_user = NULL;
    } else if (early && rc == ISO_OK) { /* the mutant: OK before the entry commits */
        uint8_t b[16] = {0};
        for (int j = 0; j < 4; j++)
            b[8 + j] = (uint8_t)(u->uid >> (8 * j));
        admin_reply(c->serial, reqid, 0, b, sizeof b);
    }
}

static void uwait_reply(const struct uwait *w, const struct cluster_laggard *lag, uint32_t nl);
static uint32_t user_laggards(uint64_t index, struct cluster_laggard *lag);

/* USER_SYNC (cluster_user_sync): the read barrier. The commit index is every committed entry only while the leader
 * holds its check-quorum lease (users_floor's rule); without it the member is told to try again. */
static void admin_user_sync(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t wait_ms = get32(r);
    if (r->bad || r->off != r->len || wait_ms > 3600000) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    uint64_t now = iso_now_ns();
    raft_index commit = raft_get_commit(C.r);
    int lease = core_lease_until(now) != 0 || cl_mutant() == CLM_SYNCNOLEASE;
    if (!lease || raft_get_term_at(C.r, commit) != raft_get_term(C.r)) {
        admin_reply(c->serial, reqid, CLUSTER_ERR_STATE, NULL, 0);
        return;
    }
    struct uwait w = {c->serial, reqid, 0, commit, now + (uint64_t)wait_ms * MS};
    struct cluster_laggard lag[CLUSTER_LAGGARDS_MAX];
    uint32_t nl = user_laggards(commit, lag);
    if (!nl || !wait_ms) {
        uwait_reply(&w, lag, nl);
        return;
    }
    if (C.nuwait == C.capuwait) {
        C.capuwait = C.capuwait ? C.capuwait * 2 : 8;
        C.uwait = realloc(C.uwait, C.capuwait * sizeof *C.uwait);
        if (!C.uwait)
            oom();
    }
    C.uwait[C.nuwait++] = w;
}

static void admin_user_get(struct conn *c, uint32_t reqid, struct rd *r)
{
    char name[META_USER_NAME_MAX];
    getstr(r, name, sizeof name);
    if (r->bad) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    const struct meta_state *S = view_state();
    struct buf b = {0};
    if (!name[0]) {
        put32(&b, S->nusers);
        for (uint32_t i = 0; i < S->nusers; i++) {
            putstr(&b, S->users[i].name);
            put32(&b, S->users[i].uid);
            put64(&b, S->users[i].version);
        }
    } else {
        const struct meta_user *u = meta_user(S, name);
        if (!u) {
            admin_reply(c->serial, reqid, META_ERR_NOTFOUND, NULL, 0);
            return;
        }
        put64(&b, u->version);
        put32(&b, u->uid);
        put(&b, u->blob, u->len);
    }
    admin_reply(c->serial, reqid, 0, b.p, b.len);
    buf_free(&b);
}

/* TSDB_CLUSTER_TEST users_probe=1 (tests only): the users watch and cluster_user_propose seen from outside. The watch
 * writes <state-dir>/userswatch ("applied A" and a line per user); a user named probe-drop is dropped once through
 * cluster_user_propose on a thread of its own (it must not run on the cluster thread), the result in userpropose. */
static void probe_write(const char *name, const char *text)
{
    char path[1200], tmp[1210];
    snprintf(path, sizeof path, "%s/%s", C.metadir, name);
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    unlink(tmp);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    FILE *f = fd >= 0 ? fdopen(fd, "w") : NULL;
    if (!f) {
        if (fd >= 0) {
            close(fd);
            unlink(tmp);
        }
        return;
    }
    fputs(text, f);
    if (fclose(f) == 0)
        rename(tmp, path);
    else
        unlink(tmp);
}

static void *probe_drop(void *arg)
{
    (void)arg;
    uint64_t index = 0;
    uint32_t uid = 0, nlag = 0;
    struct cluster_laggard lag[CLUSTER_LAGGARDS_MAX];
    int rc = cluster_user_propose(CLUSTER_USER_DEL, "probe-drop", NULL, 0, 0, NULL, 0, 5000, &index, &uid, lag, &nlag);
    char t[128];
    snprintf(t, sizeof t, "rc %d index %" PRIu64 " uid %" PRIu32 "\n", rc, index, uid);
    probe_write("userpropose", t);
    return NULL;
}

static int users_probe_watch(void *arg, const struct cluster_user_rec *u, uint32_t n, uint64_t applied)
{
    (void)arg;
    static int dropping;
    struct buf b = {0};
    char line[300];
    snprintf(line, sizeof line, "applied %" PRIu64 "\n", applied);
    put(&b, line, strlen(line));
    for (uint32_t i = 0; i < n; i++) {
        snprintf(line, sizeof line, "user %s uid %" PRIu32 " version %" PRIu64 "\n", u[i].name, u[i].uid, u[i].version);
        put(&b, line, strlen(line));
        pthread_t t;
        if (!strcmp(u[i].name, "probe-drop") && !dropping && pthread_create(&t, NULL, probe_drop, NULL) == 0) {
            dropping = 1;
            pthread_detach(t);
        }
    }
    put(&b, "", 1);
    probe_write("userswatch", (const char *)b.p);
    buf_free(&b);
    return 0;
}

/* TSDB_CLUSTER_TEST copy_probe=1 (tests only): what another thread of tsdbd (a chunk server's, r8e) reads, seen from
 * outside. Every 20 ms, on this thread and never on the cluster thread (whose loop test_cluster stalls), it writes
 * <state-dir>/copyprobe: "caught C applied A" (cluster_copy_caught_up_at of the published copy), then a line per
 * erasure-coded volume of that copy (test_cluster copycaught, ecadd). */
static void *copy_probe_main(void *arg)
{
    (void)arg;
    while (!atomic_load(&C.stop)) {
        const struct cluster_copy *c = cluster_copy_get();
        struct buf b = {0};
        char line[600];
        line[0] = '\0';
        snprintf(line, sizeof line, "caught %d applied %" PRIu64 "\n", cluster_copy_caught_up_at(c),
                 c ? c->applied : 0);
        put(&b, line, strlen(line));
        for (uint32_t i = 0; c && i < c->nvolumes; i++) {
            const struct cluster_copy_vol *v = &c->volumes[i];
            if (v->redundancy != META_RED_EC)
                continue;
            line[0] = '\0';
            int r = snprintf(line, sizeof line, "vol %s k %u m %u stripe_version %" PRIu64 " gc %u stripe", v->name,
                             v->ec_k, v->ec_m, v->stripe_version, v->gc_suspended);
            size_t n = r > 0 ? ((size_t)r < sizeof line ? (size_t)r : sizeof line - 1) : 0;
            for (uint32_t k = 0; k < v->nstripe && n + 1 < sizeof line; k++) {
                r = snprintf(line + n, sizeof line - n, " %" PRIu32, v->stripe[k]);
                if (r > 0)
                    n += (size_t)r < sizeof line - n ? (size_t)r : sizeof line - n - 1;
            }
            put(&b, line, strlen(line));
            put(&b, "\n", 1);
        }
        if (c)
            cluster_copy_put(c);
        put(&b, "", 1);
        probe_write("copyprobe", (const char *)b.p);
        buf_free(&b);
        usleep(20000);
    }
    return NULL;
}

/* The users watch, given the copy's users when they changed. Called before every heartbeat, so the applied index a
 * heartbeat reports is one the watch has been given (a leader's "no member lags" then means every member's watch has
 * the change), and before the leader answers waiting user ops. */
static void users_push(void)
{
    C.uw_seen = C.sm.applied; /* also while held below: the loop asks again only once the copy moves */
    if (C.hold_users && access(C.holdusersfile, F_OK) == 0)
        return; /* a test's lagging watch: nothing given, cluster_users_through stays where it was */
    /* A copy below what the watch was given is being rebuilt (a learner promoted to voter: core_boot starts it from
     * nothing or its snapshot, then the log replays): the watch keeps the users it has until the copy is back at
     * them, or logins on this server meet an empty or older list and its sessions end (A32). A restore (a higher
     * restore generation) is the one way the group itself goes back: a copy below the generation the watch has
     * (rebuilt from nothing, or from a snapshot older than the restore) is held as well (state_after's order). */
    int older = C.sm.restore_gen < C.uw_rgen || (C.sm.restore_gen == C.uw_rgen && C.sm.applied < C.uw_at);
    if (C.uw_said && older && cl_mutant() != CLM_PUSHREBUILD && (cl_mutant() != CLM_HOLDEMPTY || !C.sm.nusers))
        return;
    uint64_t umax = 0;
    for (uint32_t i = 0; i < C.sm.nusers; i++)
        if (C.sm.users[i].version > umax)
            umax = C.sm.users[i].version;
    /* (count, highest version) changes with every change of the set: a put raises the highest version unless its
     * user is dropped again, which leaves the set as it was */
    int force = atomic_exchange(&g_uw_new, 0), taken = 1;
    if (force || C.sm.nusers != C.uw_n || umax != C.uw_max || (!C.uw_said && C.sm.nusers)) {
        pthread_mutex_lock(&uw_mu);
        if (g_uwatch && (C.sm.nusers || C.uw_said)) {
            struct cluster_user_rec *recs = calloc(C.sm.nusers ? C.sm.nusers : 1, sizeof *recs);
            if (!recs)
                oom();
            for (uint32_t i = 0; i < C.sm.nusers; i++) {
                const struct meta_user *u = &C.sm.users[i];
                recs[i] = (struct cluster_user_rec){u->name, u->uid, u->version, u->blob, u->len};
            }
            if (g_uwatch(g_uwatch_arg, recs, C.sm.nusers, C.sm.applied) != 0) {
                taken = 0;
                atomic_store(&g_uw_new, 1); /* not taken (out of memory): again on the next tick */
            }
            free(recs);
            C.uw_said = 1;
        }
        pthread_mutex_unlock(&uw_mu);
        C.uw_n = C.sm.nusers;
        C.uw_max = umax;
    }
    /* a watch set meanwhile (g_uw_new) has not been given these yet */
    if (taken && !atomic_load(&g_uw_new)) {
        C.uw_at = C.sm.applied;
        C.uw_rgen = C.sm.restore_gen;
        atomic_store_explicit(&g_users_through, C.uw_at, memory_order_release);
    }
}

uint64_t cluster_users_through(void) { return atomic_load_explicit(&g_users_through, memory_order_acquire); }

/* The applied index whose users this server's users watch has actually taken (or C.sm.applied when no watch is
 * registered): reported in heartbeats and used by user_laggards so a failed users push (OOM) is never reported as
 * caught up to the leader. */
static uint64_t users_enforced_applied(void)
{
    if (cl_mutant() == CLM_REPORTSMAPPLIED || !atomic_load_explicit(&g_uwatch_set, memory_order_acquire))
        return C.sm.applied;
    if (C.uw_rgen != C.sm.restore_gen)
        return 0;
    return C.uw_at < C.sm.applied ? C.uw_at : C.sm.applied;
}

/* the applied index member `id` last reported (its heartbeat; this server's own enforced users index for itself), 0 never */
static uint64_t member_applied(uint32_t id)
{
    if (id == C.id)
        return users_enforced_applied();
    struct heard *h = heard_get(id);
    return h ? h->applied : 0;
}

/* the members (neither OUT nor DESTROYED) whose last reported applied index is below `index` */
static uint32_t user_laggards(uint64_t index, struct cluster_laggard *lag)
{
    uint32_t nl = 0;
    for (uint32_t k = 0; k < C.sm.nmembers && nl < CLUSTER_LAGGARDS_MAX; k++) {
        const struct meta_member *m = &C.sm.members[k];
        uint64_t a = m->state >= META_OUT ? UINT64_MAX : member_applied(m->id);
        if (a < index)
            lag[nl++] = (struct cluster_laggard){m->id, a};
    }
    return nl;
}

static void uwait_reply(const struct uwait *w, const struct cluster_laggard *lag, uint32_t nl)
{
    struct buf b = {0};
    put64(&b, w->index);
    put32(&b, w->uid);
    put32(&b, nl);
    for (uint32_t k = 0; k < nl; k++) {
        put32(&b, lag[k].id);
        put64(&b, lag[k].applied);
    }
    admin_reply(w->conn, w->reqid, 0, b.p, b.len);
    buf_free(&b);
}

/* Every 100 ms on the cluster thread: the users' barrier, the waiting user replies, the users watch, and the leader's
 * address for cluster_user_propose. */
static void users_duty(uint64_t now)
{
    if (C.r && raft_get_role(C.r) == RAFT_LEADER) {
        raft_index commit = raft_get_commit(C.r);
        /* a leader's own commit index covers every earlier term only once an entry of its own term is committed */
        if (!C.users_floor && commit && raft_get_term_at(C.r, commit) == raft_get_term(C.r))
            C.users_floor = commit;
        raft_lease l;
        /* the leader's own commit index, good while its read lease holds (cluster_copy_caught_up, R8 D9) */
        if (commit && raft_get_term_at(C.r, commit) == raft_get_term(C.r) && raft_read_lease(C.r, &l)) {
            uint64_t cap = now + 2000000000ull;
            copy_floor_note(commit, l.lease_until < cap ? l.lease_until : cap);
        }
    }
    /* before the replies: a member this server counts as caught up has its watch given the change; and before the
     * barrier opens, so a login it lets in finds the users the copy has at the floor, not the ones from before */
    users_push();
    /* and only once the watch has taken the users at the floor: a push it failed (out of memory) keeps it closed */
    if (C.users_floor &&
        ((C.sm.applied >= C.users_floor && C.uw_at >= C.users_floor) || cl_mutant() == CLM_FLOORNOAPPLIED) &&
        !atomic_load(&g_users_ok))
        atomic_store_explicit(&g_users_ok, 1, memory_order_release);

    for (size_t i = 0; i < C.nuwait;) {
        struct uwait *w = &C.uwait[i];
        struct cluster_laggard lag[CLUSTER_LAGGARDS_MAX];
        uint32_t nl = user_laggards(w->index, lag);
        if (nl && now < w->deadline) {
            i++;
            continue;
        }
        uwait_reply(w, lag, nl);
        *w = C.uwait[--C.nuwait];
    }

    ul_addr_refresh(1);
}

static int user_admin_send(int aop, const uint8_t *q, size_t qn, int wait_ms, uint64_t *index, uint32_t *uid,
                           struct cluster_laggard *lag, uint32_t *nlag);

int cluster_user_propose(int op, const char *name, const void *blob, uint32_t len, uint64_t version,
                         const char *actor, uint64_t actor_version, int wait_ms, uint64_t *index, uint32_t *uid,
                         struct cluster_laggard *lag, uint32_t *nlag)
{
    *index = 0;
    *uid = 0;
    *nlag = 0;
    size_t nl = strlen(name), al = actor ? strlen(actor) : 0;
    if ((op != CLUSTER_USER_PUT && op != CLUSTER_USER_DEL) || nl >= META_USER_NAME_MAX || al >= META_USER_NAME_MAX ||
        wait_ms < 0 || (op == CLUSTER_USER_PUT && (len < META_USER_UID_LEN || len > META_USER_BLOB_MAX)))
        return META_ERR_INVALID;
    if (op == CLUSTER_USER_DEL)
        len = 0;
    size_t qn = 2 + nl + 8 + 4 + (op == CLUSTER_USER_PUT ? 4 + (size_t)len : 0) + (al ? 2 + al + 8 : 0);
    uint8_t *q = malloc(qn), *p = q;
    if (!q)
        return CLUSTER_ERR_RETRY;
    *p++ = (uint8_t)nl;
    *p++ = (uint8_t)(nl >> 8);
    memcpy(p, name, nl);
    p += nl;
    for (int j = 0; j < 8; j++)
        *p++ = (uint8_t)(version >> (8 * j));
    for (int j = 0; j < 4; j++)
        *p++ = (uint8_t)((uint32_t)wait_ms >> (8 * j));
    if (op == CLUSTER_USER_PUT) {
        for (int j = 0; j < 4; j++)
            *p++ = (uint8_t)(len >> (8 * j));
        memcpy(p, blob, len);
        p += len;
    }
    if (al) {
        *p++ = (uint8_t)al;
        *p++ = (uint8_t)(al >> 8);
        memcpy(p, actor, al);
        p += al;
        for (int j = 0; j < 8; j++)
            *p++ = (uint8_t)(actor_version >> (8 * j));
    }
    int ret = user_admin_send(op == CLUSTER_USER_PUT ? CLUSTER_OP_USER_PUT : CLUSTER_OP_USER_DEL, q, qn, wait_ms,
                              index, uid, lag, nlag);
    free(q);
    return ret;
}

/* Sends a user op to the Raft leader as this server knows it, following one NOTLEADER; parses a META_OK reply. */
static int user_admin_send(int aop, const uint8_t *q, size_t qn, int wait_ms, uint64_t *index, uint32_t *uid,
                           struct cluster_laggard *lag, uint32_t *nlag)
{
    char addr[META_ADDR_MAX];
    pthread_mutex_lock(&ul_mu);
    snprintf(addr, sizeof addr, "%s", g_ul_addr);
    pthread_mutex_unlock(&ul_mu);
    int ret = CLUSTER_ERR_NOTLEADER;
    for (int hop = 0; hop < 2 && addr[0]; hop++) {
        int rc;
        uint8_t *rep = NULL;
        size_t rn = 0;
        char err[256];
        if (cluster_admin(addr, C.secret, C.secret_len, aop, q, qn, wait_ms + 15000, &rc, &rep, &rn, err,
                          sizeof err) != 0) {
            ret = CLUSTER_ERR_RETRY; /* sent or not: the outcome is unknown */
            break;
        }
        if (rc == CLUSTER_ERR_NOTLEADER) { /* follow the leader it names, once */
            snprintf(addr, sizeof addr, "%.*s", (int)(rn < sizeof addr ? rn : sizeof addr - 1), (char *)rep);
            free(rep);
            ret = CLUSTER_ERR_NOTLEADER;
            continue;
        }
        ret = rc;
        if (rc == META_OK) {
            struct rd r = {rep, rn, 0, 0};
            *index = get64(&r);
            *uid = get32(&r);
            uint32_t n = get32(&r);
            for (uint32_t k = 0; k < n && !r.bad; k++) {
                uint32_t id = get32(&r);
                uint64_t a = get64(&r);
                if (k < CLUSTER_LAGGARDS_MAX)
                    lag[(*nlag)++] = (struct cluster_laggard){id, a};
            }
            if (r.bad)
                ret = CLUSTER_ERR_RETRY;
        }
        free(rep);
        break;
    }
    return ret;
}

int cluster_user_sync(int wait_ms, uint64_t *index, struct cluster_laggard *lag, uint32_t *nlag)
{
    *index = 0;
    *nlag = 0;
    if (wait_ms < 0)
        return META_ERR_INVALID;
    uint8_t q[4] = {(uint8_t)wait_ms, (uint8_t)((uint32_t)wait_ms >> 8), (uint8_t)((uint32_t)wait_ms >> 16),
                    (uint8_t)((uint32_t)wait_ms >> 24)};
    uint32_t uid;
    int rc = user_admin_send(CLUSTER_OP_USER_SYNC, q, sizeof q, wait_ms, index, &uid, lag, nlag);
    uint64_t w = atomic_load(&g_uw_want);
    while (rc == META_OK && *index > w && !atomic_compare_exchange_weak(&g_uw_want, &w, *index))
        ;
    return rc;
}

static void admin_init(struct conn *c, uint32_t reqid, struct rd *r)
{
    struct meta_settings s;
    int mode;
    if (settings_decode(r, &s, &mode) != 0) {
        admin_reply(c->serial, reqid, META_ERR_FORMAT, NULL, 0);
        return;
    }
    if (C.no_vote) {
        static const char msg[] =
            "this node is not a Raft coordinator (add coordinator to --role or use a coordinator node to initialise the cluster)";
        admin_reply(c->serial, reqid, CLUSTER_ERR_REFUSED, msg, sizeof msg - 1);
        return;
    }
    /* NODE is written first; a crash before the snapshot left NODE of id 1 and nothing else: an init to finish */
    int unfinished = C.have_node && C.id == 1 && !C.r && !C.sm.initialised && !exists(C.snapfile) &&
                     !exists(C.logdir);
    if (C.have_node && !unfinished && (C.sm.initialised || !C.r || C.id != 1 || C.init_pending)) {
        admin_reply(c->serial, reqid, CLUSTER_ERR_EXISTS, NULL, 0);
        return;
    }
    if (unfinished)
        say("finishing an init that stopped before its first snapshot");
    if (!C.have_node || unfinished) {
        /* the first server: id 1, a configuration of itself, written before the core starts on it */
        pthread_mutex_lock(&self_mu);
        tsdb_random(C.uuid, sizeof C.uuid);
        C.id = 1;
        pthread_mutex_unlock(&self_mu);
        C.incarnation = 1;
        snprintf(C.seeds, sizeof C.seeds, "%s", C.padv);
        if (node_save() != 0)
            fail_stop("cannot write %s: %s", C.nodefile, strerror(errno));
        pthread_mutex_lock(&self_mu);
        C.have_node = 1;
        pthread_mutex_unlock(&self_mu);
        meta_free(&C.sm);
        meta_init(&C.sm);
        raft_config cfg = {.n = 1, .m = {{.id = 1, .learner = false}}};
        uint8_t cb[RAFT_CONFIG_WIRE_MAX];
        size_t cl = raft_config_encode(&cfg, cb, sizeof cb);
        meta_apply_other(&C.sm, 0, 0, cb, cl);
        uint8_t *img;
        size_t len;
        if (meta_snapshot_encode(&C.sm, &img, &len) != META_OK)
            oom();
        if (write_durable(C.snapfile, img, len) != 0)
            fail_stop("cannot write %s: %s", C.snapfile, strerror(errno));
        free(img);
        char err[2048];
        if (core_boot(err, sizeof err) != 0)
            fail_stop("cannot start the Raft core: %s", err);
        raft_campaign(C.r);
        pump();
        say("node 1 starts a cluster");
    }
    /* INIT is proposed once this server leads (a single voter elects itself) */
    C.init_pending = 1;
    C.init_conn = c->serial;
    C.init_reqid = reqid;
    C.init_set = s;
    C.init_mode = mode;
}

/* NODE_ADD (§2.2), on the leader. The new server's id comes from the log, never from this leader's memory: PROBE asks
 * the server for its identity; MEMBER_ADD commits the next id with that identity; only then does JOIN tell the
 * server its id, which it writes to NODE. A leader that loses its office part way leaves either nothing or a
 * committed member the server has not heard of yet; `node add` again finds that member by the identity and sends
 * the JOIN. So one id is never handed to two servers, and claim_ok refuses a server that claims another's. */
static void admin_node_add(struct conn *c, uint32_t reqid, struct rd *r)
{
    char addr[META_ADDR_MAX];
    getstr(r, addr, sizeof addr);
    if (r->bad || !addr[0]) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    struct conn *d = dial_conn(addr, 0);
    if (!d) {
        admin_reply(c->serial, reqid, CLUSTER_ERR_UNREACHABLE, NULL, 0);
        return;
    }
    d->join = 1;
    d->join_cli = c->serial;
    d->join_reqid = reqid;
    frame_begin(&C.fb, F_PROBE);
    put(&C.fb, C.uuid, 16);
    frame_end(&C.fb);
    conn_send(d, 0);
}

/* the leader's JOIN: the committed id, and the identity it was committed with */
static void send_join(struct conn *d, uint32_t id)
{
    /* the seeds: the voters' peer addresses, where the new server finds a watch stream */
    char seeds[1024] = "";
    raft_config cfg;
    config_of(&C.sm, &cfg);
    for (unsigned i = 0; i < cfg.n; i++) {
        const struct meta_member *m = meta_member(&C.sm, cfg.m[i].id);
        /* For ourselves, prefer C.padv over C.sm so a leader restarted on a new port never hands a joining node its
         * stale pre-restart address before MEMBER_ADDR commits. */
        const char *peer = (cfg.m[i].id == C.id && C.padv[0]) ? C.padv : (m ? m->peer : "");
        if (!cfg.m[i].learner && peer[0] && strlen(seeds) + strlen(peer) + 2 < sizeof seeds) {
            if (seeds[0])
                strcat(seeds, ",");
            strcat(seeds, peer);
        }
    }
    d->join = 2;
    d->join_id = id;
    struct buf b = {0}; /* not C.fb: this runs inside an apply */
    frame_begin(&b, F_JOIN);
    put(&b, C.uuid, 16);
    put32(&b, id);
    put(&b, d->ident, 16);
    putstr(&b, seeds);
    frame_end(&b);
    conn_send_buf(d, &b, 0);
    buf_free(&b);
}

/* on the new server: who it is, and whether it is free to join this cluster */
static void on_probe(struct conn *c, struct rd *r)
{
    uint8_t uuid[16];
    getn(r, uuid, 16);
    if (r->bad || zero16(uuid)) {
        c->dead = 1;
        return;
    }
    int32_t rc = C.have_node && memcmp(uuid, C.uuid, 16) != 0 ? CLUSTER_ERR_REFUSED : 0;
    frame_begin(&C.fb, F_PROBE_REPLY);
    put32(&C.fb, (uint32_t)rc);
    put32(&C.fb, C.have_node ? C.id : 0);
    put64(&C.fb, C.have_node ? C.incarnation : 1);
    putstr(&C.fb, C.adv);
    putstr(&C.fb, C.padv);
    putstr(&C.fb, C.rack);
    putstr(&C.fb, C.feed);
    putstr(&C.fb, C.bmc);
    put8(&C.fb, my_flags());
    frame_end(&C.fb);
    conn_send(c, 0);
}

static const struct meta_member *member_by_ident(const uint8_t ident[16])
{
    for (uint32_t i = 0; i < C.sm.nmembers; i++)
        if (C.sm.members[i].state != META_DESTROYED && !memcmp(C.sm.members[i].ident, ident, 16))
            return &C.sm.members[i];
    return NULL;
}

static void on_probe_reply(struct conn *c, struct rd *r)
{
    if (c->join != 1)
        return;
    struct meta_member mb = {0};
    int32_t rc = (int32_t)get32(r);
    uint32_t has = get32(r);
    mb.incarnation = get64(r);
    getstr(r, mb.addr, sizeof mb.addr);
    getstr(r, mb.peer, sizeof mb.peer);
    getstr(r, mb.rack, sizeof mb.rack);
    getstr(r, mb.power_feed, sizeof mb.power_feed);
    getstr(r, mb.bmc, sizeof mb.bmc);
    mb.flags = get8(r); /* what the new server says it is: a witness holds no volumes, a full disk no vote */
    c->join = 0;
    if (r->bad)
        rc = CLUSTER_ERR_UNREACHABLE;
    if (!rc && (!C.r || raft_get_role(C.r) != RAFT_LEADER)) {
        const char *lp = leader_peer();
        admin_reply(c->join_cli, c->join_reqid, CLUSTER_ERR_NOTLEADER, lp, strlen(lp));
        c->dead = 1;
        return;
    }
    const struct meta_member *known = rc ? NULL : member_by_ident(c->ident);
    if (!rc && known && (!has || has == known->id)) {
        send_join(c, known->id); /* committed before, its JOIN never arrived: the same id again */
        return;
    }
    if (!rc && has)
        rc = CLUSTER_ERR_REFUSED; /* it holds an id that no live member of this cluster has with its identity */
    if (rc) {
        admin_reply(c->join_cli, c->join_reqid, rc, NULL, 0);
        c->dead = 1;
        return;
    }
    mb.id = C.sm.next_member > C.reserved_id ? C.sm.next_member : C.reserved_id;
    if (!mb.id)
        mb.id = 1;
    C.reserved_id = mb.id + 1; /* two adds in flight: the second asks for the next id (the log decides either way) */
    mb.state = META_UP;
    memcpy(mb.ident, c->ident, 16);
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_member_add(&e, &mb);
    heard_set(mb.id, iso_now_ns(), mb.incarnation, 0, NULL, NULL); /* not down before it heard its JOIN */
    C.pend_join = c->serial;
    if (propose(&e, c->join_cli, c->join_reqid, mb.id) != ISO_OK)
        c->dead = 1;
    C.pend_join = 0;
}

/* `tsdb cluster volume force-leader` (design-cluster.md 6.2): with every ISR member down, the group cannot promote
 * (NO_OWNER). The operator names a replica that is up; it joins the ISR (an ISR_CHANGE with the record's leader still
 * in it), so the promotion that is waiting fences it and, as the only one to answer, picks it. Unclean: writes the old
 * ISR acknowledged past the replica's log end are lost, and its own extra records are cut from the others when they
 * return. The promotion's log line compares the replica's durable end with the last shrink's commit point. */
/* The proposer's memory per volume (cluster thread): one entry per volume of C.sm, ascending by number as C.sm.volumes
 * is, so a lookup is a binary search; vs_sync follows the record's list whenever a volume is not found. Fixed tables of
 * 16 lost entries once more volumes than that failed over at once (review F4): a deposed leader's timer, overwritten
 * at random each round, could then never reach DEPOSED_HOLD_NS, and that volume stayed without a writer. Never hold a
 * pointer across a call that may look up a volume C.sm does not list (it reallocates). */
struct vstate {
    uint32_t vol;
    uint32_t promo;                     /* 1 + the index of its promotion in g_promo: a hint promo_find checks */
    uint8_t cut_held, cut_confirmed, shrink_held, dep_seen, cut_failed, forced, resigned;
    uint64_t cut_epoch, cut_version, cut_ns; /* cut_move: when a shrink of this basis was first held */
    uint64_t shrink_epoch, shrink_version, shrink_hb_ns; /* propose_isr: first leader beat carrying a shrink < 2 */
    uint32_t dep_leader;                /* leader_deposed: since when this leader of this epoch does not lead, or */
    uint64_t dep_epoch, dep_ns;         /* names no such volume */
    uint64_t fail_epoch, fail_version;  /* a move given up for this basis: the shrink goes ahead */
    uint32_t forced_node;               /* force-leader, so that the promotion's log line can compare */
    uint64_t forced_epoch;
    uint64_t down_epoch;                /* promo_step: the last epoch given to a member that was DOWN (0: none) */
    uint32_t resign_from;               /* a RESIGN of the record's leader heard since the last duty round */
    uint64_t resign_epoch;
};
static struct vstate *g_vs;
static uint32_t g_nvs;

static void vs_sync(void)
{
    struct vstate *n = calloc(C.sm.nvolumes ? C.sm.nvolumes : 1, sizeof *n);
    if (!n)
        oom();
    for (uint32_t i = 0, j = 0; i < C.sm.nvolumes; i++) {
        uint32_t num = C.sm.volumes[i].number;
        while (j < g_nvs && g_vs[j].vol < num)
            j++;
        if (j < g_nvs && g_vs[j].vol == num)
            n[i] = g_vs[j];
        else
            n[i].vol = num;
    }
    free(g_vs);
    g_vs = n;
    g_nvs = C.sm.nvolumes;
}

/* NULL: C.sm has no such volume */
static struct vstate *vs_find(uint32_t vol)
{
    for (int pass = 0; pass < 2; pass++) {
        uint32_t lo = 0, hi = g_nvs;
        while (lo < hi) {
            uint32_t mid = lo + (hi - lo) / 2;
            if (g_vs[mid].vol < vol)
                lo = mid + 1;
            else
                hi = mid;
        }
        if (lo < g_nvs && g_vs[lo].vol == vol)
            return &g_vs[lo];
        if (pass == 0)
            vs_sync();
    }
    return NULL;
}

static void admin_volume_force(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t number = get32(r), node = get32(r);
    char text[512];
    if (r->bad) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    /* A new Raft leader's state machine may lack entries its log holds: what the old leader committed, followers
     * learn with its next append, and one killed before it is applied here only with the first entry of this term.
     * Until then the record says nothing current (the ISR before a shrink, a dead member still UP): a refusal from it
     * would be wrong, and the operator is told to try again (test_cluster forcestale, ecadd). */
    if (C.sm.applied_term != raft_get_term(C.r)) {
        int n = snprintf(text, sizeof text, "the leader of the metadata group has not applied an entry of its term "
                         "(%" PRIu64 ") yet: try again", (uint64_t)raft_get_term(C.r));
        admin_reply(c->serial, reqid, CLUSTER_ERR_STATE, text, (size_t)n);
        return;
    }
    const struct meta_volume *v = meta_volume(&C.sm, number);
    if (!v) {
        admin_reply(c->serial, reqid, META_ERR_NOTFOUND, NULL, 0);
        return;
    }
    int x = -1;
    for (uint32_t i = 0; i < v->nrep; i++)
        if (v->rep[i].node == node)
            x = (int)i;
    const struct meta_member *nm = meta_member(&C.sm, node);
    if (v->kind != META_VOL_REPLICATED || x < 0 || !nm || nm->state != META_UP || meta_volume_in_isr(v, node)) {
        int n = snprintf(text, sizeof text, "node %" PRIu32 " is not an up replica of volume %" PRIu32
                         " outside its ISR", node, number);
        admin_reply(c->serial, reqid, META_ERR_INVALID, text, (size_t)n);
        return;
    }
    for (uint32_t i = 0; i < v->nisr; i++) {
        const struct meta_member *m = meta_member(&C.sm, v->isr[i]);
        if (m && m->state == META_UP && cl_mutant() != CLM_FORCEUP) {
            int n = snprintf(text, sizeof text, "ISR member %" PRIu32 " of volume %" PRIu32 " is up: the promotion "
                             "does not need an operator", v->isr[i], number);
            admin_reply(c->serial, reqid, CLUSTER_ERR_STATE, text, (size_t)n);
            return;
        }
    }
    /* an EC volume's orphan collection is suspended in the same entry, before the ISR change (E14, §5.7) */
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_volume_force(&e, v, node);
    if (propose(&e, 0, 0, 0) != ISO_OK) {
        admin_reply(c->serial, reqid, CLUSTER_ERR_RETRY, NULL, 0);
        return;
    }
    struct vstate *vs = vs_find(number);
    if (vs)
        vs->forced = 1, vs->forced_node = node, vs->forced_epoch = v->epoch;
    uint64_t want_epoch = v->isr_commit ? (v->isr_commit_epoch ? v->isr_commit_epoch : v->epoch) : 0;
    int tl = snprintf(text, sizeof text, "volume %" PRIu32 ": node %" PRIu32 " joins the ISR of epoch %" PRIu64
                      " and is promoted (unclean). The last shrink's commit point is %" PRIu64 " (epoch %" PRIu64
                      "); writes acknowledged past node %" PRIu32 "'s log end are lost (the promotion's log line "
                      "compares epoch and position)%s",
                      number, node, v->epoch, v->isr_commit, want_epoch, node,
                      v->redundancy == META_RED_EC ? ". Orphan collection is suspended until `tsdb cluster volume gc "
                                                     "resume`" : "");
    say("%s", text);
    admin_reply(c->serial, reqid, 0, text, (size_t)tl);
}

/* `tsdb cluster volume gc resume`: GC_RESUME of an erasure-coded volume (E14), answered once committed */
static void admin_volume_gc_resume(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t number = get32(r);
    if (r->bad || r->off != r->len) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    const struct meta_volume *v = meta_volume(&C.sm, number);
    if (!v || (v->redundancy != META_RED_EC && v->nstripe == 0 && !v->gc_suspended)) {
        admin_reply(c->serial, reqid, v ? META_ERR_INVALID : META_ERR_NOTFOUND, NULL, 0);
        return;
    }
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_gc_resume(&e, number);
    propose(&e, c->serial, reqid, 0);
}

/* R14 (D25): CLUSTER_OP_SETTINGS on the Raft leader. Enforces settings_version CAS, D25 live-only whitelist,
 * and value ranges both here at the proposer and again at meta_apply. */
static void admin_settings_set(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint64_t expected_ver = 0;
    struct meta_settings s;
    if (cluster_settings_set_decode(r->p + r->off, r->len - r->off, &expected_ver, &s) != 0) {
        static const char msg[] = "settings set: malformed request body";
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    char why[256];
    if (cl_mutant() != CLM_SETTINGSNOCAS && expected_ver != C.sm.settings_version) {
        int n = snprintf(why, sizeof why, "STALE: settings version %" PRIu64 " != current %" PRIu64 "; retry",
                         expected_ver, C.sm.settings_version);
        admin_reply(c->serial, reqid, META_ERR_STALE, why, n > 0 ? ((size_t)n < sizeof why ? (size_t)n : sizeof why - 1) : 0);
        return;
    }
    if (cl_mutant() != CLM_SETTINGSANY && !meta_settings_live_ok(&C.sm.set, &s, why, sizeof why)) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, why, strlen(why));
        return;
    }
    if (!meta_settings_valid_why(&s, why, sizeof why)) {
        admin_reply(c->serial, reqid, META_ERR_INVALID, why, strlen(why));
        return;
    }
    char diff[512];
    meta_settings_diff_fmt(&C.sm.set, &s, diff, sizeof diff);
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_settings(&e, &s, expected_ver);
    free(C.pend_text);
    C.pend_text = diff[0] ? strdup(diff) : NULL;
    if (diff[0] && !C.pend_text)
        oom();
    C.pend_settings = 1;
    iso_err rc = propose(&e, c->serial, reqid, 0);
    if (rc != ISO_OK) {
        free(C.pend_text);
        C.pend_text = NULL;
        C.pend_settings = 0;
    }
}

static void admin_balance(struct conn *c, uint32_t reqid, struct rd *r);

/* R14 (E15, §5.8, D26): async admin reply queue for volume-leader ops (CLUSTER_OP_VOLUME_SALVAGE) that run off the
 * cluster thread so MK_DROP_OBJ commit and fsync never stall Raft heartbeats or elections. */
struct cl_async_reply {
    uint64_t conn;
    uint32_t reqid;
    int32_t rc;
    char *text;
    struct cl_async_reply *next;
};
static pthread_mutex_t g_async_mu = PTHREAD_MUTEX_INITIALIZER;
static struct cl_async_reply *g_async_head, *g_async_tail;
static int g_async_running;
static cluster_salvage_fn g_salvage_fn;
static void *g_salvage_arg;

void cluster_set_salvage_handler(cluster_salvage_fn fn, void *arg)
{
    pthread_mutex_lock(&g_async_mu);
    g_salvage_fn = fn;
    g_salvage_arg = arg;
    pthread_mutex_unlock(&g_async_mu);
}

static void async_reply_post(uint64_t conn, uint32_t reqid, int32_t rc, const char *text)
{
    struct cl_async_reply *item = calloc(1, sizeof *item);
    if (!item)
        return;
    item->conn = conn;
    item->reqid = reqid;
    item->rc = rc;
    if (text && *text) {
        item->text = strdup(text);
        if (!item->text) {
            free(item);
            return;
        }
    }
    pthread_mutex_lock(&g_async_mu);
    if (!g_async_running) {
        pthread_mutex_unlock(&g_async_mu);
        free(item->text);
        free(item);
        return;
    }
    if (g_async_tail)
        g_async_tail->next = item;
    else
        g_async_head = item;
    g_async_tail = item;
    ssize_t w = write(C.stop_pipe[1], "a", 1);
    (void)w;
    pthread_mutex_unlock(&g_async_mu);
}

void cluster_beat_now(void)
{
    if (atomic_exchange(&g_beat_now, 1))
        return; /* asked for already: the loop has been woken for it */
    pthread_mutex_lock(&g_async_mu); /* the pipe is open for as long as g_async_running says so */
    if (g_async_running) {
        ssize_t w = write(C.stop_pipe[1], "b", 1);
        (void)w;
    }
    pthread_mutex_unlock(&g_async_mu);
}

static void async_reply_drain(void)
{
    pthread_mutex_lock(&g_async_mu);
    struct cl_async_reply *list = g_async_head;
    g_async_head = g_async_tail = NULL;
    pthread_mutex_unlock(&g_async_mu);
    while (list) {
        struct cl_async_reply *next = list->next;
        admin_reply(list->conn, list->reqid, list->rc, list->text, list->text ? strlen(list->text) : 0);
        free(list->text);
        free(list);
        list = next;
    }
}

struct salvage_cb_ctx {
    uint64_t conn;
    uint32_t reqid;
};

static void salvage_done_cb(void *cb_arg, int32_t rc, const char *text)
{
    struct salvage_cb_ctx *sc = cb_arg;
    if (!sc)
        return;
    async_reply_post(sc->conn, sc->reqid, rc, text);
    free(sc);
}

static int meta_vol_holds_ec(const struct meta_volume *v)
{
    return v && (v->redundancy == META_RED_EC ||
                 ((v->conv.phase == META_CONV_REENCODE || v->conv.phase == META_CONV_DROP) &&
                  v->conv.orig_redundancy == META_RED_EC) ||
                 v->mixed_redundancy == META_RED_EC);
}

static void admin_volume_salvage(struct conn *c, uint32_t reqid, struct rd *r)
{
    struct cluster_salvage_req req;
    if (cluster_volume_salvage_decode_ex(r->p + r->off, r->len - r->off, &req) != 0) {
        static const char msg[] = "volume salvage: invalid request body";
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    uint32_t vol = req.volume, flags = req.flags;
    if (flags & ~(CLUSTER_SALVAGE_FORCE | CLUSTER_SALVAGE_FROM_BACKUP)) {
        char msg[128];
        int l = snprintf(msg, sizeof msg, "volume salvage: unknown flags 0x%" PRIx32, flags);
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, l > 0 ? (size_t)l : 0);
        return;
    }
    if (!C.sm.initialised) {
        static const char msg[] = "volume salvage: cluster is not initialised";
        admin_reply(c->serial, reqid, CLUSTER_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    const struct meta_volume *v = meta_volume(&C.sm, vol);
    if (!v) {
        char msg[128];
        int l = snprintf(msg, sizeof msg, "volume salvage: volume %" PRIu32 " does not exist", vol);
        admin_reply(c->serial, reqid, META_ERR_NOTFOUND, msg, l > 0 ? (size_t)l : 0);
        return;
    }
    if (!meta_vol_holds_ec(v)) {
        char msg[160];
        int l = snprintf(msg, sizeof msg, "volume salvage: volume %" PRIu32 " (%s) holds no erasure-coded objects", vol,
                         v->name);
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, l > 0 ? (size_t)l : 0);
        return;
    }

    /* Check if the whole log group was destroyed (every replica member is META_DESTROYED, §5.8 / D26). */
    int all_log_destroyed = v->nrep > 0;
    for (uint32_t i = 0; i < v->nrep; i++) {
        const struct meta_member *rm = meta_member(&C.sm, v->rep[i].node);
        if (!rm || rm->state != META_DESTROYED) {
            all_log_destroyed = 0;
            break;
        }
    }
    if (all_log_destroyed) {
        if (!cl_leading()) {
            const char *lp = leader_peer();
            admin_reply(c->serial, reqid, CLUSTER_ERR_NOTLEADER, lp, strlen(lp));
            return;
        }
        uint64_t max_pos = v->isr_commit;
        if (v->grant_min_end > max_pos)
            max_pos = v->grant_min_end;
        if (v->nhist > 0 && v->hist[v->nhist - 1].start > max_pos)
            max_pos = v->hist[v->nhist - 1].start;
        for (size_t i = 0; i < C.nheard; i++) {
            const struct heard *h = &C.heard[i];
            for (uint32_t k = 0; k < h->nvols; k++)
                if (h->vols[k].v.volume == vol && h->vols[k].v.log_end > max_pos)
                    max_pos = h->vols[k].v.log_end;
        }
        uint32_t dest_stripe = 0;
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            const struct meta_member *sm = meta_member(&C.sm, v->stripe[p]);
            if (sm && sm->state == META_DESTROYED)
                dest_stripe++;
        }
        char text[512];
        int tl = snprintf(text, sizeof text,
                          "volume %" PRIu32 " (%s): whole log group destroyed (all %" PRIu32
                          " log replicas destroyed); 0 objects dropped (no surviving log replica); highest known log "
                          "position %" PRIu64 " (unsettled writes up to this position cannot be accounted for; %" PRIu32
                          "/%" PRIu32 " stripe positions destroyed)",
                          vol, v->name, v->nrep, max_pos, dest_stripe, v->nstripe);
        say("%s", text);
        admin_reply(c->serial, reqid, 0, text, tl > 0 ? (size_t)tl : 0);
        return;
    }

    if (v->leader == 0) {
        char msg[160];
        int l = snprintf(msg, sizeof msg, "volume salvage: volume %" PRIu32 " (%s) has no leader", vol, v->name);
        admin_reply(c->serial, reqid, META_ERR_STATE, msg, l > 0 ? (size_t)l : 0);
        return;
    }
    if (v->leader != C.id) {
        const struct meta_member *lm = meta_member(&C.sm, v->leader);
        if (!lm || lm->state != META_UP || !lm->peer[0]) {
            char msg[160];
            int l = snprintf(msg, sizeof msg, "volume salvage: leader node %" PRIu32 " of volume %" PRIu32 " is not up",
                             v->leader, vol);
            admin_reply(c->serial, reqid, META_ERR_STATE, msg, l > 0 ? (size_t)l : 0);
            return;
        }
        admin_reply(c->serial, reqid, CLUSTER_ERR_NOTLEADER, lm->peer, strlen(lm->peer));
        return;
    }

    pthread_mutex_lock(&g_async_mu);
    cluster_salvage_fn fn = g_salvage_fn;
    void *fn_arg = g_salvage_arg;
    pthread_mutex_unlock(&g_async_mu);
    if (!fn) {
        static const char msg[] = "volume salvage: volume manager is not active";
        admin_reply(c->serial, reqid, CLUSTER_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    struct salvage_cb_ctx *sc = calloc(1, sizeof *sc);
    if (!sc)
        oom();
    if ((flags & CLUSTER_SALVAGE_FROM_BACKUP) && !req.has_uuid) {
        memcpy(req.cluster_uuid, C.sm.uuid, 16);
        req.has_uuid = 1;
    }
    sc->conn = c->serial;
    sc->reqid = reqid;
    fn(fn_arg, &req, salvage_done_cb, sc);
}

/* R4's admin ops (cluster_int.h): only the Raft leader hands them on; a follower answers NOTLEADER with the leader's
 * peer address, as every op that proposes does (the CLI follows none of them) */
static void r4_admin(struct conn *c, uint32_t reqid, struct rd *r,
                     void (*fn)(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n))
{
    if (!cl_leading()) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    fn(c->serial, reqid, r->p + r->off, r->len - r->off);
}

static void on_admin(struct conn *c, struct rd *r)
{
    uint8_t op = get8(r);
    uint32_t reqid = get32(r);
    if (r->bad) {
        c->dead = 1;
        return;
    }
    switch (op) {
    case CLUSTER_OP_INIT: admin_init(c, reqid, r); break;
    case CLUSTER_OP_NODE_ADD: admin_node_add(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_ADD: admin_volume_add(c, reqid, r, 0); break;
    case CLUSTER_OP_VOLUME_ADD_EC: admin_volume_add(c, reqid, r, 1); break;
    case CLUSTER_OP_USER_PUT: admin_user_change(c, reqid, r, 0); break;
    case CLUSTER_OP_USER_DEL: admin_user_change(c, reqid, r, 1); break;
    case CLUSTER_OP_USER_GET: admin_user_get(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_FORCE: admin_volume_force(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_GC_RESUME: admin_volume_gc_resume(c, reqid, r); break;
    case CLUSTER_OP_USER_SYNC: admin_user_sync(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_TRANSFER: r4_admin(c, reqid, r, ctr_admin); break;
    case CLUSTER_OP_VOLUME_MOVE: r4_admin(c, reqid, r, cmove_admin); break;
    case CLUSTER_OP_REPLICA_RESET: r4_admin(c, reqid, r, cset_admin); break;
    case CLUSTER_OP_NODE_HOLD: r4_admin(c, reqid, r, cnode_hold_admin); break;
    case CLUSTER_OP_NODE_OUT: r4_admin(c, reqid, r, cnode_out_admin); break;
    case CLUSTER_OP_NODE_DRAIN: r4_admin(c, reqid, r, cnode_drain_admin); break;
    case CLUSTER_OP_NODE_REPLACE: r4_admin(c, reqid, r, cnode_replace_admin); break;
    case CLUSTER_OP_NODE_DESTROYED: r4_admin(c, reqid, r, cnode_destroyed_admin); break;
    case CLUSTER_OP_VOLUME_MOVE_POS: r4_admin(c, reqid, r, cnode_move_pos_admin); break;
    case CLUSTER_OP_SETTINGS: admin_settings_set(c, reqid, r); break;
    case CLUSTER_OP_BALANCE: admin_balance(c, reqid, r); break;
    case CLUSTER_OP_DISK_OUT: r4_admin(c, reqid, r, cnode_disk_out_admin); break;
    case CLUSTER_OP_DISK_REPLACE: r4_admin(c, reqid, r, cnode_disk_replace_admin); break;
    case CLUSTER_OP_DISK_CLASS: r4_admin(c, reqid, r, cnode_disk_class_admin); break;
    case CLUSTER_OP_VOLUME_REDUNDANCY: r4_admin(c, reqid, r, credund_admin); break;
    case CLUSTER_OP_VOLUME_SALVAGE: admin_volume_salvage(c, reqid, r); break;
    case CLUSTER_OP_UPGRADE_STATUS: {
        if (!cl_leading()) {
            const char *lp = leader_peer();
            if (lp && lp[0]) {
                admin_reply(c->serial, reqid, CLUSTER_ERR_NOTLEADER, lp, strlen(lp));
                break;
            }
        }
        cupgrade_status_admin(c->serial, reqid, r->p + r->off, r->len - r->off);
        break;
    }
    case CLUSTER_OP_UPGRADE_FINISH: r4_admin(c, reqid, r, cupgrade_finish_admin); break;
    case CLUSTER_OP_NODE_PREPARE: r4_admin(c, reqid, r, cprepare_admin); break;
    case CLUSTER_OP_BACKUP: r4_admin(c, reqid, r, cbackup_admin_start); break;
    case CLUSTER_OP_BACKUP_STATUS: r4_admin(c, reqid, r, cbackup_admin_status); break;
    case CLUSTER_OP_RESTORE: r4_admin(c, reqid, r, restore_admin); break;
    case CLUSTER_OP_BACKUP_ABORT: r4_admin(c, reqid, r, cbackup_admin_abort); break;
    case CLUSTER_OP_RESTORE_STATUS: r4_admin(c, reqid, r, restore_status_admin); break;
    case CLUSTER_OP_VOLUME_ADD_SHARED: admin_volume_add_shared(c, reqid, r); break;
    case CLUSTER_OP_DOMAIN_STATE: admin_domain_state(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_RELOCATE: admin_volume_relocate(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_ACK_DIVERGENCE: admin_volume_ack_divergence(c, reqid, r); break;
    case CLUSTER_OP_VOLUME_MOVE_SHARED: admin_volume_move_shared(c, reqid, r); break;
    case CLUSTER_OP_STATUS: {
        struct buf b = {0};
        put_status(&b);
        admin_reply(c->serial, reqid, 0, b.p, b.len);
        buf_free(&b);
        break;
    }
    default: admin_reply(c->serial, reqid, META_ERR_INVALID, NULL, 0); break;
    }
}

static void on_join(struct conn *c, struct rd *r)
{
    uint8_t uuid[16], ident[16];
    getn(r, uuid, 16);
    uint32_t id = get32(r);
    getn(r, ident, 16);
    char seeds[1024];
    getstr(r, seeds, sizeof seeds);
    int32_t rc = 0;
    if (r->bad || !id || zero16(uuid)) {
        c->dead = 1;
        return;
    }
    if (memcmp(ident, C.ident, 16) != 0) {
        rc = CLUSTER_ERR_REFUSED; /* the id was committed for another server */
    } else if (!C.have_node) {
        pthread_mutex_lock(&self_mu);
        memcpy(C.uuid, uuid, 16);
        C.id = id;
        pthread_mutex_unlock(&self_mu);
        C.incarnation = 1;
        snprintf(C.seeds, sizeof C.seeds, "%s", seeds);
        if (node_save() != 0)
            fail_stop("cannot write %s: %s", C.nodefile, strerror(errno));
        pthread_mutex_lock(&self_mu);
        C.have_node = 1;
        pthread_mutex_unlock(&self_mu);
        say("joined the cluster as node %" PRIu32, id);
    } else if (memcmp(uuid, C.uuid, 16) != 0 || id != C.id) {
        rc = CLUSTER_ERR_REFUSED;
    }
    frame_begin(&C.fb, F_JOIN_REPLY);
    put32(&C.fb, (uint32_t)rc);
    frame_end(&C.fb);
    conn_send(c, 0);
}

static void on_join_reply(struct conn *c, struct rd *r)
{
    if (c->join != 2)
        return;
    int32_t rc = (int32_t)get32(r);
    c->join = 0;
    c->dead = 1; /* it knew no id when it answered the handshake; the members link again by id */
    if (r->bad)
        rc = CLUSTER_ERR_UNREACHABLE;
    if (!rc)
        heard_set(c->join_id, iso_now_ns(), 1, 0, NULL, NULL);
    admin_reply(c->join_cli, c->join_reqid, rc, NULL, 0);
}

/* A server that claims member `id` with identity `ident` (HELLO, HELLO_ACK): refused when it is this server itself
 * (a handshake reflected back) or when the member record names another server. Two servers must never act as one
 * member: each would hold its own log and vote. A record this server does not know yet passes (the id was committed
 * with the identity before JOIN named it, so a server that knows the record checks it). */
static int claim_ok(uint32_t id, const uint8_t ident[16])
{
    if (!memcmp(ident, C.ident, 16))
        return 0;
    if (!id)
        return 1;
    if (zero16(ident))
        return 0;
    const struct meta_member *m = meta_member(&C.sm, id);
    if (!m && C.wsm_on)
        m = meta_member(&C.wsm, id);
    return !m || zero16(m->ident) || !memcmp(m->ident, ident, 16);
}

/* the metadata (or its watched copy) names `id` as the server with this identity */
static int member_ident_ok(uint32_t id, const uint8_t ident[16])
{
    const struct meta_member *m = meta_member(&C.sm, id);
    if (!m && C.wsm_on)
        m = meta_member(&C.wsm, id);
    return m && !zero16(m->ident) && !memcmp(m->ident, ident, 16);
}

static void handshake(struct conn *c, uint8_t type, struct rd *r)
{
    uint8_t uuid[16], ident[16], m[32], want[32], ns[32];
    if (c->state == CS_WAIT_HELLO && type == F_HELLO) {
        memcpy(c->tr, r->p, r->len); /* r->len <= HS_FRAME_MAX (conn_read) */
        c->trlen = r->len;
        uint32_t magic = get32(r);
        uint8_t ver = get8(r);
        if (r->bad || magic != CL_MAGIC) {
            c->dead = 1;
            return;
        }
        uint32_t id = get32(r);
        getn(r, uuid, 16);
        getn(r, ident, 16);
        getn(r, c->nc, 32);
        getstr(r, c->peer, sizeof c->peer);
        uint8_t kind = get8(r);
        if (!r->bad && kind != PL_KIND_META) {
            (void)get8(r); /* data link: offered frame check bitmask */
            (void)get8(r); /* data link: PL_CAP_* */
        }
        int has_triple = 0;
        struct tsdb_compat_triple pt = {0};
        char pbuild[TSDB_COMPAT_BUILD_MAX + 1] = "";
        if (!r->bad && ver >= 12 && r->off < r->len) {
            pt.disk = get32(r);
            pt.meta = get32(r);
            pt.peer = get32(r);
            uint32_t bl = get8(r);
            bl |= (uint32_t)get8(r) << 8;
            int len_ok = (ver == 12) ? (r->off + bl == r->len) : (r->off + bl <= r->len);
            if (!r->bad && bl <= TSDB_COMPAT_BUILD_MAX && need(r, bl) && len_ok &&
                tsdb_compat_build_valid(r->p + r->off, bl)) {
                memcpy(pbuild, r->p + r->off, bl);
                pbuild[bl] = '\0';
                r->off += bl;
                has_triple = 1;
            }
        }
        struct tsdb_compat_triple self = tsdb_compat_self();
        int ignore_ver = cl_hello_ignore_ver();
        int ver_mismatch = (!ignore_ver && ver != CL_VERSION);
        int triple_mismatch = (!ignore_ver && !ver_mismatch && has_triple && !tsdb_compat_equal(&pt, &self));
        if (ver_mismatch || triple_mismatch) {
            if (cl_compat_log_allow(id, c->peer)) {
                char speer[META_ADDR_MAX];
                tsdb_compat_sanitize_log(r->bad ? "" : c->peer, speer, sizeof speer);
                if (has_triple) {
                    say("refused a peer of compat %" PRIu32 " %" PRIu32 " %" PRIu32
                        " (cluster version %u, build %s, node %" PRIu32 ", %s): this server speaks %u (compat %" PRIu32
                        " %" PRIu32 " %" PRIu32 ", build %s)",
                        pt.disk, pt.meta, pt.peer, (unsigned)ver, pbuild[0] ? pbuild : "?", id, speer,
                        (unsigned)CL_VERSION, self.disk, self.meta, self.peer, TSDB_BUILD_VERSION);
                } else {
                    say("refused a peer of cluster version %u (node %" PRIu32 ", %s): this server speaks %u (compat %" PRIu32
                        " %" PRIu32 " %" PRIu32 ")",
                        (unsigned)ver, id, speer, (unsigned)CL_VERSION, self.disk, self.meta, self.peer);
                }
            }
            if (ver >= 12)
                send_hello_reject(c);
            c->dead = 1;
            return;
        }
        if (r->bad || (ver >= 12 && !has_triple)) {
            c->dead = 1;
            return;
        }
        if (C.have_node && !zero16(uuid) && memcmp(uuid, C.uuid, 16) != 0) {
            say("refused a peer of another cluster (node %" PRIu32 ", %s)", id, c->peer);
            c->dead = 1;
            return;
        }
        if (!claim_ok(id, ident)) {
            say("refused a server at %s that claims node %" PRIu32 " but is not the server that member is", c->peer,
                id);
            c->dead = 1;
            return;
        }
        if (kind != PL_KIND_META) {
            /* a data link (peerlink.h): only a member of this cluster, by its id and identity; the handshake goes on
             * on the link's own thread, and this thread never does data I/O */
            if (!pl_of_kind(kind) || !C.have_node || !id || zero16(uuid) || memcmp(uuid, C.uuid, 16) != 0 ||
                !member_ident_ok(id, ident)) {
                say("refused a data link from %s (node %" PRIu32 ", kind %u)", c->peer, id, (unsigned)kind);
                c->dead = 1;
                return;
            }
            c->handoff = 1;
            c->kind = kind;
            return;
        }
        c->id = id;
        memcpy(c->ident, ident, 16);
        tsdb_random(ns, sizeof ns);
        uint8_t zero[16] = {0};
        frame_begin(&C.fb, F_HELLO_ACK);
        put32(&C.fb, C.have_node ? C.id : 0);
        put(&C.fb, C.have_node ? C.uuid : zero, 16);
        put(&C.fb, C.ident, 16);
        put(&C.fb, ns, 32);
        memcpy(c->tr + c->trlen, C.fb.p + 5, C.fb.len - 5);
        c->trlen += C.fb.len - 5;
        hs_mac(C.secret, C.secret_len, "tsdb-cluster-s", c->tr, c->trlen, m);
        put(&C.fb, m, 32);
        frame_end(&C.fb);
        memcpy(c->tr + c->trlen, m, 32);
        c->trlen += 32;
        conn_send(c, 1);
        c->state = CS_WAIT_AUTH;
    } else if (c->state == CS_HELLO_SENT && type == F_HELLO_REJECT) {
        uint8_t pver = 0;
        struct tsdb_compat_triple pt = {0};
        char pbuild[TSDB_COMPAT_BUILD_MAX + 1] = "";
        if (parse_hello_reject(r->p, r->len, &pver, &pt, pbuild, sizeof pbuild) == 0 &&
            cl_compat_log_allow(c->want_id, c->peer)) {
            char speer[META_ADDR_MAX];
            tsdb_compat_sanitize_log(c->peer, speer, sizeof speer);
            say("peer %s (node %" PRIu32 ") refused link: peer compat %" PRIu32 " %" PRIu32 " %" PRIu32
                " (cluster version %u, build %s), this server speaks compat %" PRIu32 " %" PRIu32 " %" PRIu32
                " (cluster version %u, build %s)",
                speer, c->want_id, pt.disk, pt.meta, pt.peer, (unsigned)pver,
                pbuild[0] ? pbuild : "?", TSDB_COMPAT_DISK, TSDB_COMPAT_META, TSDB_COMPAT_PEER, (unsigned)CL_VERSION,
                TSDB_BUILD_VERSION);
        }
        c->dead = 1;
        return;
    } else if (c->state == CS_HELLO_SENT && type == F_HELLO_ACK) {
        if (r->len != 4 + 16 + 16 + 32 + 32) {
            c->dead = 1;
            return;
        }
        memcpy(c->tr + c->trlen, r->p, r->len - 32);
        c->trlen += r->len - 32;
        uint32_t id = get32(r);
        getn(r, uuid, 16);
        getn(r, ident, 16);
        getn(r, ns, 32);
        getn(r, m, 32);
        hs_mac(C.secret, C.secret_len, "tsdb-cluster-s", c->tr, c->trlen, want);
        if (r->bad || !tsdb_ct_equal(m, want, 32)) {
            say("%s does not hold this cluster's secret; dropping the link", c->peer);
            c->dead = 1;
            return;
        }
        if ((C.have_node && !zero16(uuid) && memcmp(uuid, C.uuid, 16) != 0) || (c->want_id && id != c->want_id)) {
            say("%s is node %" PRIu32 " of %s cluster, not the one expected; dropping the link", c->peer, id,
                C.have_node && !zero16(uuid) && memcmp(uuid, C.uuid, 16) ? "another" : "this");
            c->dead = 1;
            return;
        }
        if (!claim_ok(id, ident)) {
            say("%s claims node %" PRIu32 " but is not the server that member is; dropping the link", c->peer, id);
            c->dead = 1;
            return;
        }
        c->id = id;
        memcpy(c->ident, ident, 16);
        memcpy(c->tr + c->trlen, m, 32);
        c->trlen += 32;
        hs_mac(C.secret, C.secret_len, "tsdb-cluster-c", c->tr, c->trlen, m);
        frame_begin(&C.fb, F_AUTH);
        put(&C.fb, m, 32);
        frame_end(&C.fb);
        conn_send(c, 1);
        conn_ready(c);
    } else if (c->state == CS_WAIT_AUTH && type == F_AUTH) {
        getn(r, m, 32);
        hs_mac(C.secret, C.secret_len, "tsdb-cluster-c", c->tr, c->trlen, want);
        if (r->bad || !tsdb_ct_equal(m, want, 32)) {
            say("a peer at %s does not hold this cluster's secret; dropping it", c->peer[0] ? c->peer : "?");
            c->dead = 1;
            return;
        }
        conn_ready(c);
        addr_learn(c->id, c->peer);
    } else {
        c->dead = 1;
    }
}

static void on_fence(struct conn *c, struct rd *r);
static void on_volmsg(struct conn *c, struct rd *r);
static void on_volcmd(struct conn *c, struct rd *r);

static void on_frame(struct conn *c, uint8_t type, const uint8_t *p, size_t n)
{
    struct rd r = {p, n, 0, 0};
    if (c->state != CS_READY) {
        handshake(c, type, &r);
        return;
    }
    if (C.in_failstop && type != F_HB_ACK)
        return;
    switch (type) {
    case F_RAFT: on_raft(c, &r); break;
    case F_HB: on_hb(c, &r); break;
    case F_HB_ACK: on_hb_ack(c, &r); break;
    case F_WATCH: {
        uint64_t from = get64(&r);
        if (r.bad || !C.have_node)
            c->dead = 1;
        else
            serve_watch(c, from);
        break;
    }
    case F_WATCH_SNAP: on_watch_snap(c, &r); break;
    case F_WATCH_ENTRY: on_watch_entry(c, &r); break;
    case F_ADMIN: on_admin(c, &r); break;
    case F_JOIN: on_join(c, &r); break;
    case F_JOIN_REPLY: on_join_reply(c, &r); break;
    case F_PROBE: on_probe(c, &r); break;
    case F_PROBE_REPLY: on_probe_reply(c, &r); break;
    case F_FENCE: on_fence(c, &r); break;
    case F_VOLMSG: on_volmsg(c, &r); break;
    case F_VOLCMD: on_volcmd(c, &r); break;
    default: c->dead = 1; break;
    }
}

/* the socket of a data link goes to peerlink with the HELLO it sent (c->tr); this connection ends either way */
static void conn_handoff(struct conn *c)
{
    struct pl_self self = {.id = C.id};
    memcpy(self.uuid, C.uuid, 16);
    memcpy(self.ident, C.ident, 16);
    struct peerlink *pl = pl_of_kind(c->kind);
    c->handoff = 0;
    if (pl && c->rb.len == c->rb.off && peerlink_adopt_tls(pl, c->fd, c->tls, c->tr, c->trlen, &self) == 0) {
        c->fd = -1; /* the link's thread owns both fd and tls now */
        c->tls = NULL;
    }
    c->dead = 1;
}

static void conn_tls_flush(struct conn *c)
{
    if (!c->tls || c->dead)
        return;
    if (tsdb_tls_drain_wbio(c->tls) != 0) {
        c->dead = 1;
        return;
    }
    for (;;) {
        size_t len = 0;
        const uint8_t *p = tsdb_tls_enc_out_ptr(c->tls, &len);
        if (len == 0)
            return;
        ssize_t w = send(c->fd, p, len, MSG_DONTWAIT | MSG_NOSIGNAL);
        if (w > 0) {
            tsdb_tls_enc_out_advance(c->tls, (size_t)w);
            continue;
        }
        if (w < 0 && errno == EINTR)
            continue;
        if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return;
        c->dead = 1;
        return;
    }
}

static void conn_tls_step_hs(struct conn *c)
{
    if (!c->tls || c->dead || c->state != CS_TLS_HS)
        return;
    int hr = tsdb_tls_handshake(c->tls);
    conn_tls_flush(c);
    if (c->dead)
        return;
    if (hr == TSDB_TLS_OK) {
        if (c->out)
            send_hello(c);
        else
            c->state = CS_WAIT_HELLO;
    } else if (hr == TSDB_TLS_ERR) {
        c->dead = 1;
    }
}

static int conn_tls_want_read(const struct conn *c)
{
    return !c->dead && c->tls && c->state != CS_CONNECTING && tsdb_tls_has_pending_in(c->tls);
}

static void conn_start_client_hs(struct conn *c)
{
    if (C.peer_tls_cli) {
        char thost[META_ADDR_MAX];
        tsdb_tls_extract_host(c->peer, thost, sizeof thost);
        c->tls = tsdb_tls_client_conn_new(C.peer_tls_cli, thost);
        if (!c->tls) {
            c->dead = 1;
            return;
        }
        c->state = CS_TLS_HS;
        conn_tls_step_hs(c);
    } else {
        send_hello(c);
    }
}

static void conn_read(struct conn *c)
{
    size_t got_round = 0;
    if (c->tls) {
        for (;;) {
            if (c->state == CS_TLS_HS && tsdb_tls_has_pending_in(c->tls)) {
                conn_tls_step_hs(c);
                if (c->dead || c->state == CS_TLS_HS)
                    break;
            }
            if (c->state != CS_TLS_HS) {
                for (;;) {
                    int ready = c->state == CS_READY;
                    buf_reserve(&c->rb, ready ? 65536 : 2 * HS_FRAME_MAX);
                    size_t room = c->rb.cap - c->rb.len;
                    if (!ready && room > 2 * HS_FRAME_MAX)
                        room = 2 * HS_FRAME_MAX;
                    ssize_t dec = tsdb_tls_read(c->tls, c->rb.p + c->rb.len, room);
                    if (tsdb_tls_has_pending_out(c->tls))
                        conn_tls_flush(c);
                    if (dec > 0) {
                        c->rb.len += (size_t)dec;
                        got_round += (size_t)dec;
                        if (got_round >= READ_ROUND || c->state != CS_READY)
                            break;
                        continue;
                    }
                    if (dec == 0 || dec == TSDB_TLS_ERR)
                        c->dead = 1;
                    break;
                }
                if (c->dead || got_round >= READ_ROUND || (c->state != CS_READY && got_round > 0))
                    break;
            }
            size_t ecap = 0;
            uint8_t *ebuf = tsdb_tls_enc_in_buf(c->tls, &ecap);
            ssize_t got = recv(c->fd, ebuf, ecap, MSG_DONTWAIT);
            if (got < 0 && errno == EINTR)
                continue;
            if (got < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                break;
            if (got <= 0) {
                c->dead = 1;
                break;
            }
            if (tsdb_tls_feed_enc_in(c->tls, (size_t)got) != 0) {
                c->dead = 1;
                break;
            }
            if (c->state == CS_TLS_HS) {
                conn_tls_step_hs(c);
                if (c->dead || c->state == CS_TLS_HS)
                    break;
            }
        }
        if (c->state == CS_TLS_HS)
            return;
    } else {
        for (;;) {
            int ready = c->state == CS_READY;
            buf_reserve(&c->rb, ready ? 65536 : 2 * HS_FRAME_MAX);
            size_t room = c->rb.cap - c->rb.len;
            if (!ready && room > 2 * HS_FRAME_MAX)
                room = 2 * HS_FRAME_MAX;
            ssize_t got = read(c->fd, c->rb.p + c->rb.len, room);
            if (got < 0 && errno == EINTR)
                continue;
            if (got < 0 && errno == EAGAIN)
                break;
            if (got <= 0) {
                c->dead = 1;
                break;
            }
            c->rb.len += (size_t)got;
            got_round += (size_t)got;
            if (got_round >= READ_ROUND || c->state != CS_READY)
                break; /* before AUTH one read a round: the frames are checked before more is taken in */
        }
    }
    while (!c->dead && c->rb.len - c->rb.off >= 4) {
        uint32_t n = le32(c->rb.p + c->rb.off);
        int ready = c->state == CS_READY;
        if (n == 0 || n > (ready ? FRAME_MAX : HS_FRAME_MAX) || (ready && n < 1 + TAG)) {
            c->dead = 1;
            break;
        }
        if (c->rb.len - c->rb.off - 4 < n)
            break;
        const uint8_t *f = c->rb.p + c->rb.off + 4;
        if (ready) {
            uint8_t t[TAG];
            frame_tag(c->kin, c->seq_in++, f, n - TAG, t);
            if (!tsdb_ct_equal(t, f + n - TAG, TAG)) {
                say("a frame from node %" PRIu32 " (%s) does not authenticate; dropping the link", c->id,
                    c->peer[0] ? c->peer : "?");
                c->dead = 1;
                break;
            }
            /* Advance rb.off before on_frame so a noreturn fail_stop() -> fail_stop_gasp() polling this connection
             * never re-parses the in-flight frame with an already-incremented seq_in. */
            c->rb.off += 4 + (size_t)n;
            on_frame(c, f[0], f + 1, n - 1 - TAG);
        } else {
            c->rb.off += 4 + (size_t)n;
            on_frame(c, f[0], f + 1, n - 1);
        }
        if (c->handoff) {
            conn_handoff(c);
            break;
        }
    }
}

static void conn_write(struct conn *c)
{
    if (c->tls) {
        conn_tls_flush(c);
        if (c->dead || tsdb_tls_has_pending_out(c->tls))
            return;
        if (c->state == CS_TLS_HS) {
            conn_tls_step_hs(c);
            return;
        }
        while (c->wb.len > c->wb.off) {
            size_t rem = c->wb.len - c->wb.off;
            size_t chunk = rem > 65536 ? 65536 : rem;
            ssize_t w = tsdb_tls_write(c->tls, c->wb.p + c->wb.off, chunk);
            conn_tls_flush(c);
            if (c->dead)
                return;
            if (w > 0) {
                c->wb.off += (size_t)w;
                if (tsdb_tls_has_pending_out(c->tls))
                    return;
                continue;
            }
            if (w == TSDB_TLS_ERR) {
                c->dead = 1;
                return;
            }
            return;
        }
        c->wb.off = c->wb.len = 0;
        return;
    }
    while (c->wb.len > c->wb.off) {
        ssize_t w = write(c->fd, c->wb.p + c->wb.off, c->wb.len - c->wb.off);
        if (w < 0 && errno == EINTR)
            continue;
        if (w < 0 && errno == EAGAIN)
            return;
        if (w <= 0) {
            c->dead = 1;
            return;
        }
        c->wb.off += (size_t)w;
    }
    c->wb.off = c->wb.len = 0;
}

static void conn_free(struct conn *c)
{
    if (c->serial == C.watch_conn)
        C.watch_conn = 0;
    if (c->tls)
        tsdb_tls_conn_free(c->tls);
    if (c->fd >= 0)
        close(c->fd);
    buf_free(&c->rb);
    buf_free(&c->wb);
    buf_free(&c->q);
    free(c);
}

/* ------------------------------------------------------------------ periodic duties */

/* a section of a heartbeat: u16 type, u32 length, the body. A reader skips types it does not know (the peer link's
 * rule: a newer server may send more; never a rule of the metadata entries, where an unknown kind stops the server). */
static size_t sec_begin(struct buf *b, uint16_t type)
{
    put8(b, (uint8_t)type);
    put8(b, (uint8_t)(type >> 8));
    size_t at = b->len;
    put32(b, 0);
    return at;
}

static void sec_end(struct buf *b, size_t at)
{
    uint32_t n = (uint32_t)(b->len - at - 4);
    for (int i = 0; i < 4; i++)
        b->p[at + (size_t)i] = (uint8_t)(n >> (8 * i));
}

/* the free bytes of the state directory (UINT64_MAX when it cannot be told) */
static uint64_t state_free_bytes(void)
{
    struct statvfs sv;
    if (statvfs(C.metadir, &sv) != 0)
        return UINT64_MAX;
    return (uint64_t)sv.f_bavail * (uint64_t)sv.f_frsize;
}

/* R9 (D17): data directory filesystem used percentage (0..100, or 0xff on error / no data_dir). Runs on its own
 * background thread (fill_probe_main) once per second so a hung NFS mount in shared mode never blocks the cluster
 * loop (Raft, heartbeats, leases) or the serving loop; overridden by TSDB_CLUSTER_TEST fill_pct=N in tests. */
static uint8_t statvfs_fill_pct(const char *path)
{
    if (!path || !path[0])
        return 0xff;
    struct statvfs sv;
    if (statvfs(path, &sv) != 0 || sv.f_blocks == 0)
        return 0xff;
    uint64_t total = (uint64_t)sv.f_blocks;
    uint64_t bfree = (uint64_t)sv.f_bfree;
    uint64_t bavail = (uint64_t)sv.f_bavail;
    uint64_t used = bfree <= total ? total - bfree : 0;
    uint64_t denom = used + bavail;
    if (denom == 0)
        return 100;
    uint64_t pct = (uint64_t)(((__uint128_t)used * 100u) / denom);
    return (uint8_t)(pct > 100 ? 100 : pct);
}

static void *fill_probe_main(void *arg)
{
    char *path = arg;
    for (;;) {
        uint8_t pct = 0xff;
        int have_file = 0;
#ifdef TSDB_TEST_HOOKS
        if (C.fill_pct_file) {
            FILE *fp = fopen(C.fillpctfile, "r");
            if (fp) {
                unsigned v = 0;
                if (fscanf(fp, "%u", &v) == 1 && (v <= 100 || v == 255)) {
                    pct = (uint8_t)v;
                    have_file = 1;
                }
                fclose(fp);
            }
        }
#endif
        if (!have_file)
            pct = C.fill_pct_override >= 0 ? (uint8_t)C.fill_pct_override : statvfs_fill_pct(path);
        cluster_set_fill_pct(pct);
        pthread_mutex_lock(&g_fill_mu);
        if (!g_fill_stop) {
            struct timespec dl;
#ifndef __APPLE__
            clock_gettime(CLOCK_MONOTONIC, &dl);
#else
            clock_gettime(CLOCK_REALTIME, &dl);
#endif
            if (C.fill_pct_file) {
                dl.tv_nsec += 100 * 1000000L;
                if (dl.tv_nsec >= 1000000000L) {
                    dl.tv_sec += 1;
                    dl.tv_nsec -= 1000000000L;
                }
            } else {
                dl.tv_sec += 1;
            }
            pthread_cond_timedwait(&g_fill_cv, &g_fill_mu, &dl);
        }
        int stop = g_fill_stop;
        pthread_mutex_unlock(&g_fill_mu);
        if (stop)
            break;
    }
    free(path);
    return NULL;
}

/* this server's flags (item 6): a witness/coordinator holds no volumes; a node without coordinator in its role, or
 * whose state directory is nearly full, whose core was dropped or that carries a `retired` mark may not be a voter */
static uint8_t my_flags_at(uint64_t free_bytes)
{
    uint8_t f = 0;
    if (!C.no_vote && !C.retired && !C.core_dropped && free_bytes >= C.free_min)
        f |= META_MF_VOTER_OK;
    if (!C.witness)
        f |= META_MF_VOLUMES_OK;
    if (!atomic_load(&C.claim_bad))
        f |= META_MF_CLAIM_OK;
    return f;
}

static uint8_t my_flags(void) { return my_flags_at(state_free_bytes()); }

static void emit_reg_section(void *ctx, uint16_t type, const uint8_t *data, size_t len)
{
    struct buf *b = ctx;
    size_t at = sec_begin(b, type);
    put(b, data, len);
    sec_end(b, at);
}

static void put_sections(struct buf *b, uint64_t now)
{
    uint64_t free_bytes = state_free_bytes();
    size_t at = sec_begin(b, HBS_NODE);
    put8(b, my_flags_at(free_bytes));
    put8(b, (uint8_t)(C.core_dropped || C.retired));
    put8(b, (uint8_t)(!C.rb_off));
    put64(b, free_bytes);
    uint8_t hb_open = (uint8_t)(atomic_load_explicit(&g_hb_opening, memory_order_relaxed) != 0);
    uint8_t hb_fs = (uint8_t)(atomic_load_explicit(&g_hb_failstop, memory_order_relaxed) != 0);
#ifdef TSDB_TEST_HOOKS
    if (C.hb_opening_file && exists(C.hbopeningfile))
        hb_open = 1;
    if (C.hb_failstop_file && exists(C.hbfailstopfile))
        hb_fs = 1;
#endif
    put8(b, hb_open);
    put8(b, hb_fs);
    put8(b, atomic_load_explicit(&g_hb_fill_pct, memory_order_relaxed));
    sec_end(b, at);
    static struct cluster_report rep;
    memset(&rep, 0, sizeof rep);
    rep.beat_ns = now;
    if (g_reporter)
        g_reporter(g_reporter_arg, &rep);
    for (unsigned i = 0; i < C.nk_vols && rep.nvols < CLUSTER_REPORT_VOLS; i++)
        rep.vols[rep.nvols++] = C.k_vols[i];
    for (unsigned i = 0; i < C.nk_doms && rep.ndoms < CLUSTER_REPORT_DOMS; i++)
        rep.doms[rep.ndoms++] = C.k_doms[i];
    if (rep.nvols > CLUSTER_REPORT_VOLS || rep.ndoms > CLUSTER_REPORT_DOMS)
        rep.nvols = rep.ndoms = 0;
    at = sec_begin(b, HBS_VOLUMES);
    put32(b, rep.nvols);
    for (uint32_t i = 0; i < rep.nvols; i++) {
        const struct cluster_vol_report *v = &rep.vols[i];
        put32(b, v->volume);
        put8(b, v->role);
        put8(b, v->health);
        put64(b, v->epoch);
        putstr(b, v->domain);
        put64(b, v->series_len);
        put64(b, v->states_len);
        put64(b, v->fenced_age_ms);
        put64(b, v->wal_seg);
        put64(b, v->wal_off);
        put64(b, v->rid);
        put64(b, v->open_gen);
        put64(b, v->open_nonce);
    }
    /* R9 (D6): trailing per-volume fault_reason byte (ignored by older parsers, read by new ones). */
    for (uint32_t i = 0; i < rep.nvols; i++)
        put8(b, rep.vols[i].fault_reason);
    /* R13 (D14): trailing per-volume 16-byte disk store_id (ignored by older parsers, read by new ones). */
    for (uint32_t i = 0; i < rep.nvols; i++)
        put(b, rep.vols[i].store_id, 16);
    /* R9 (D13): trailing per-volume (log_start, log_end) for return-during-log-move cancel. */
    for (uint32_t i = 0; i < rep.nvols; i++) {
        put64(b, rep.vols[i].log_start);
        put64(b, rep.vols[i].log_end);
    }
    sec_end(b, at);
    at = sec_begin(b, HBS_DOMAINS);
    put32(b, rep.ndoms);
    for (uint32_t i = 0; i < rep.ndoms; i++) {
        putstr(b, rep.doms[i].name);
        put8(b, rep.doms[i].state);
    }
    sec_end(b, at);
    at = sec_begin(b, HBS_LEASE);
    put64(b, now);
    sec_end(b, at);
    if (rep.nunreach > CLUSTER_REPORT_UNREACH)
        rep.nunreach = 0;
    at = sec_begin(b, HBS_UNREACH);
    put32(b, rep.nunreach);
    for (uint32_t i = 0; i < rep.nunreach; i++) {
        put32(b, rep.unreach[i].node);
        put32(b, rep.unreach[i].age_ms);
    }
    sec_end(b, at);
    if (rep.nisr > CLUSTER_REPORT_ISR)
        rep.nisr = 0;
    at = sec_begin(b, HBS_ISR);
    put32(b, rep.nisr);
    for (uint32_t i = 0; i < rep.nisr; i++) {
        const struct cluster_isr_req *q = &rep.isr[i];
        uint32_t n = q->nisr > META_REPLICAS_MAX ? 0 : q->nisr;
        put32(b, q->volume);
        put64(b, q->epoch);
        put64(b, q->isr_version);
        put64(b, q->commit);
        put32(b, n);
        for (uint32_t k = 0; k < n; k++) {
            put32(b, q->node[k]);
            put64(b, q->rid[k]);
        }
    }
    sec_end(b, at);
    if (rep.nisr > 0) {
        at = sec_begin(b, HBS_ISR_EPOCH);
        put32(b, rep.nisr);
        for (uint32_t i = 0; i < rep.nisr; i++)
            put64(b, rep.isr[i].commit_epoch);
        sec_end(b, at);
    }
    at = sec_begin(b, HBS_STORES);
    put32(b, atomic_load_explicit(&g_chunk_stores, memory_order_relaxed));
    sec_end(b, at);
    if (rep.nfills == 0) {
        pthread_mutex_lock(&g_hb_fills_mu);
        uint32_t nf = g_hb_nfills <= CLUSTER_REPORT_FILLS ? g_hb_nfills : CLUSTER_REPORT_FILLS;
        if (nf > 0)
            memcpy(rep.fills, g_hb_fills, nf * sizeof rep.fills[0]);
        rep.nfills = nf;
        pthread_mutex_unlock(&g_hb_fills_mu);
    }
    if (rep.nfills > CLUSTER_REPORT_FILLS)
        rep.nfills = 0;
    at = sec_begin(b, HBS_FILL);
    put32(b, rep.nfills);
    for (uint32_t i = 0; i < rep.nfills; i++) {
        const struct cluster_fill_report *f = &rep.fills[i];
        put32(b, f->volume);
        put32(b, f->pos);
        put64(b, f->version);
        put64(b, f->done);
        put64(b, f->total);
        put8(b, f->whole);
    }
    sec_end(b, at);
    {
        /* cluster-thread-only scratch buffer (put_sections runs exclusively on the cluster thread) */
        static struct cluster_live_objs_report live_buf[CLUSTER_REPORT_LIVE_VOLS];
        uint32_t nl = 0;
        pthread_mutex_lock(&g_hb_live_mu);
        nl = g_hb_nlive <= CLUSTER_REPORT_LIVE_VOLS ? g_hb_nlive : CLUSTER_REPORT_LIVE_VOLS;
        if (nl > 0)
            memcpy(live_buf, g_hb_live, nl * sizeof live_buf[0]);
        pthread_mutex_unlock(&g_hb_live_mu);
        if (nl > 0) {
            at = sec_begin(b, HBS_LIVE_OBJS);
            put32(b, nl);
            for (uint32_t i = 0; i < nl; i++) {
                const struct cluster_live_objs_report *lo = &live_buf[i];
                uint32_t nsv = lo->nsv <= META_LIVE_SV_MAX ? lo->nsv : META_LIVE_SV_MAX;
                put32(b, lo->volume);
                put64(b, lo->epoch);
                put64(b, lo->stripe_version);
                put8(b, lo->overflow ? 1 : 0);
                put32(b, nsv);
                for (uint32_t k = 0; k < nsv; k++) {
                    put64(b, lo->sv[k].stripe_version);
                    put64(b, lo->sv[k].count);
                }
            }
            sec_end(b, at);
        }
    }
    creport_sec_encode_all(emit_reg_section, b);
}

static void heartbeat(uint64_t now)
{
    if (!C.have_node || atomic_load_explicit(&g_hb_failstop, memory_order_relaxed))
        return;
    users_push();
    raft_config cfg;
    if (C.r)
        cfg = *raft_get_config(C.r);
    else if (!config_of(&C.sm, &cfg))
        return;
    C.hb_ns = now;
    if (!loop_alive(now))
        return; /* the serving loop hangs: this server is not heard, not even by itself, and its lease runs out */
    uint64_t rep_applied = users_enforced_applied();
    heard_set(C.id, now, C.incarnation, rep_applied, C.adv, C.padv);
    frame_begin(&C.fb, F_HB);
    put32(&C.fb, C.id);
    put64(&C.fb, C.incarnation);
    put64(&C.fb, rep_applied);
    putstr(&C.fb, C.adv);
    putstr(&C.fb, C.padv); /* a restart may have moved it (another port, another host) */
#ifdef TSDB_TEST_HOOKS
    if (C.live_objs_test == 1) {
        struct cluster_live_objs_report lo[2];
        memset(lo, 0, sizeof lo);
        lo[0].volume = 1;
        lo[0].epoch = 1;
        lo[0].stripe_version = 9;
        lo[0].overflow = 0;
        lo[0].nsv = META_LIVE_SV_MAX;
        for (uint32_t k = 0; k < META_LIVE_SV_MAX; k++) {
            lo[0].sv[k].stripe_version = k + 1;
            lo[0].sv[k].count = (uint64_t)(k + 1) * 10;
        }
        lo[1].volume = 2;
        lo[1].epoch = 2;
        lo[1].stripe_version = 3;
        lo[1].overflow = 1;
        lo[1].nsv = 0;
        cluster_set_live_objs(lo, 2);
        C.live_objs_test = 2;
    }
#endif
    g_clock_last_seq = 0;
    put_sections(&C.fb, now);
    if (g_clock_last_seq) {
        unsigned slot = C.clock_sent_idx++ & 7u;
        C.clock_sent[slot].send_mono_ns = now;
        C.clock_sent[slot].seq = g_clock_last_seq;
    }
    {
        /* this server's own record of itself: the same sections, read back as a peer would */
        struct rd me = {C.fb.p + 4 + 1, C.fb.len - 4 - 1, 0, 0};
        (void)get32(&me), (void)get64(&me), (void)get64(&me);
        char skip[META_ADDR_MAX];
        getstr(&me, skip, sizeof skip);
        getstr(&me, skip, sizeof skip);
        heard_sections(heard_get(C.id), &me, now);
    }
    /* the Raft leader's own lease, on the terms of everyone else's (on_hb) and so only after its own report above: none
     * while it says it is the writer of a volume that another leads (it would answer reads without the new leader's
     * rows), none while a promotion away from it waits for its answer (a stuck driver never gives one, and the
     * promotion goes ahead only once its last lease has run out). Specular's D-12 and D-11. */
    if (lease_to_give(C.id, now)) {
        const struct meta_settings *s = settings();
        heard_get(C.id)->answered_ns = now;
        lease_given(now, cluster_lease_end(now, s->lease_ms, s->drift_ppm));
    }
#ifdef TSDB_TEST_HOOKS
    if (C.live_objs_test == 2) {
        struct cluster_live_objs_report chk;
        if (!cl_heard_live_objs(C.id, 1, &chk) || chk.epoch != 1 || chk.stripe_version != 9 || chk.overflow != 0 ||
            chk.nsv != META_LIVE_SV_MAX || chk.sv[0].stripe_version != 1 || chk.sv[0].count != 10 ||
            chk.sv[META_LIVE_SV_MAX - 1].stripe_version != META_LIVE_SV_MAX ||
            chk.sv[META_LIVE_SV_MAX - 1].count != (uint64_t)META_LIVE_SV_MAX * 10)
            fail_stop("live_objs_test self-check failed for volume 1");
        if (!cl_heard_live_objs(C.id, 2, &chk) || chk.epoch != 2 || chk.stripe_version != 3 || chk.overflow != 1 ||
            chk.nsv != 0)
            fail_stop("live_objs_test self-check failed for volume 2");
        if (cl_heard_live_objs(C.id, 999, &chk))
            fail_stop("live_objs_test self-check found absent volume 999");
        C.live_objs_test = 3;
    }
#endif
    frame_end(&C.fb);
    /* A core booted by a leader's message holds an empty configuration until its first install arrives; it must
     * still be heard, or the leader marks it down and removes it as a learner before the image reaches it, and a
     * member never heard is never added again. So the leader the core knows gets the heartbeat too. */
    uint32_t lead = C.r ? (uint32_t)raft_get_leader(C.r) : 0;
    for (unsigned i = 0; i < cfg.n; i++) {
        if (cfg.m[i].id == lead)
            lead = 0;
        if (cfg.m[i].learner || cfg.m[i].id == C.id)
            continue;
        struct conn *c = conn_to(cfg.m[i].id); /* builds no frame */
        if (c)
            conn_send(c, 0);
    }
    struct conn *c = lead && lead != C.id ? conn_to(lead) : NULL;
    if (c)
        conn_send(c, 0);
}

/* R9 (D5): send one last heartbeat with failstop=1 to the Raft leader this server knows (and voters) before exit 1,
 * flushing the socket immediately so the leader records META_DOWN / META_DOWN_FAILSTOP within one beat. */
static void send_failstop_beat(uint64_t now)
{
    if (!C.have_node) {
        gasp_finish();
        return;
    }
    raft_config cfg;
    int have_cfg = 0;
    if (C.r) {
        cfg = *raft_get_config(C.r);
        have_cfg = 1;
    } else if (config_of(&C.sm, &cfg)) {
        have_cfg = 1;
    }
    uint64_t rep_applied = users_enforced_applied();
    heard_set(C.id, now, C.incarnation, rep_applied, C.adv, C.padv);
    frame_begin(&C.fb, F_HB);
    put32(&C.fb, C.id);
    put64(&C.fb, C.incarnation);
    put64(&C.fb, rep_applied);
    putstr(&C.fb, C.adv);
    putstr(&C.fb, C.padv);
    g_clock_last_seq = 0;
    put_sections(&C.fb, now);
    if (g_clock_last_seq) {
        unsigned slot = C.clock_sent_idx++ & 7u;
        C.clock_sent[slot].send_mono_ns = now;
        C.clock_sent[slot].seq = g_clock_last_seq;
    }
    {
        struct rd me = {C.fb.p + 4 + 1, C.fb.len - 4 - 1, 0, 0};
        (void)get32(&me), (void)get64(&me), (void)get64(&me);
        char skip[META_ADDR_MAX];
        getstr(&me, skip, sizeof skip);
        getstr(&me, skip, sizeof skip);
        heard_sections(heard_get(C.id), &me, now);
    }
    frame_end(&C.fb);
    uint32_t lead = C.r ? (uint32_t)raft_get_leader(C.r) : C.hint_leader;
    uint32_t lead_rem = lead;
    int sent = 0;
    for (unsigned i = 0; have_cfg && i < cfg.n; i++) {
        if (cfg.m[i].id == lead_rem)
            lead_rem = 0;
        if (cfg.m[i].learner || cfg.m[i].id == C.id)
            continue;
        struct conn *c = conn_to(cfg.m[i].id);
        if (c) {
            conn_send(c, 0);
            if (!c->dead && c->state == CS_READY && c->wb.len > c->wb.off)
                conn_write(c);
            sent = 1;
        }
    }
    if (lead_rem && lead_rem != C.id) {
        struct conn *c = conn_to(lead_rem);
        if (c) {
            conn_send(c, 0);
            if (!c->dead && c->state == CS_READY && c->wb.len > c->wb.off)
                conn_write(c);
            sent = 1;
        }
    }
    if (!sent) {
        gasp_finish();
        return;
    }
    C.gasp_wait_ns = now;
    C.gasp_wait_lead = (lead && lead != C.id) ? lead : 0;
    C.gasp_wait_deadline = now + 100 * MS;
}

/* Inline fail-stop last-gasp beat for cluster-thread fail_stop() exits (e.g. Raft log sync EIO): bounded at 100 ms. */
static void fail_stop_gasp(void)
{
    pthread_mutex_lock(&g_gasp_mu);
    int run = g_gasp_running;
    pthread_mutex_unlock(&g_gasp_mu);
    if (C.in_failstop || !run || !C.have_node || C.nogasp || cl_mutant() == CLM_NOGASP)
        return;
    C.in_failstop = 1;
    atomic_store_explicit(&g_lease_ns, 0, memory_order_release);
    cluster_set_failstop(1);
    uint64_t now = iso_now_ns();
    send_failstop_beat(now);
    if (!C.gasp_wait_ns)
        return;
    struct pollfd pf[64];
    struct conn *cs[64];
    while (C.gasp_wait_ns) {
        now = iso_now_ns();
        if (now >= C.gasp_wait_deadline)
            break;
        size_t nf = 0;
        int any_tls_in = 0;
        for (size_t i = 0; i < C.nconns && nf < 64; i++) {
            struct conn *c = C.conns[i];
            if (c->dead || c->fd < 0)
                continue;
            short ev = POLLIN;
            if (c->state == CS_CONNECTING || c->wb.len > c->wb.off || (c->tls && tsdb_tls_has_pending_out(c->tls)))
                ev |= POLLOUT;
            if (conn_tls_want_read(c))
                any_tls_in = 1;
            pf[nf] = (struct pollfd){c->fd, ev, 0};
            cs[nf++] = c;
        }
        if (!nf)
            break;
        int rem = any_tls_in ? 0 : (int)((C.gasp_wait_deadline - now) / MS + 1);
        int rc = poll(pf, nf, rem > 100 ? 100 : rem);
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (rc == 0 && !any_tls_in)
            break;
        for (size_t i = 0; i < nf; i++) {
            struct conn *c = cs[i];
            short re = rc > 0 ? pf[i].revents : 0;
            if (c->dead)
                continue;
            if (c->state == CS_CONNECTING && (re & (POLLOUT | POLLERR | POLLHUP))) {
                int err = 0;
                socklen_t el = sizeof err;
                if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &el) != 0 || err) {
                    c->dead = 1;
                    continue;
                }
                conn_start_client_hs(c);
                if (c->dead)
                    continue;
            }
            if ((re & (POLLIN | POLLHUP | POLLERR)) || conn_tls_want_read(c))
                conn_read(c);
            if (!c->dead && c->state != CS_CONNECTING &&
                (c->wb.len > c->wb.off || (c->tls && tsdb_tls_has_pending_out(c->tls))))
                conn_write(c);
        }
    }
}

void cluster_failstop_beat(unsigned timeout_ms)
{
    pthread_once(&g_gasp_once, gasp_cv_init);
    pthread_mutex_lock(&g_gasp_mu);
    if (!g_gasp_running || C.nogasp || cl_mutant() == CLM_NOGASP) {
        pthread_mutex_unlock(&g_gasp_mu);
        return;
    }
    if (!timeout_ms || timeout_ms > 100)
        timeout_ms = 100;
    /* Clear our read lease at once before telling the leader we are fail-stopping. */
    atomic_store_explicit(&g_lease_ns, 0, memory_order_release);
    cluster_set_failstop(1);
    C.gasp_done = 0;
    atomic_store_explicit(&C.gasp_req, 1, memory_order_release);
    ssize_t w = write(C.stop_pipe[1], "g", 1);
    (void)w;
    struct timespec dl;
#ifndef __APPLE__
    clock_gettime(CLOCK_MONOTONIC, &dl);
#else
    clock_gettime(CLOCK_REALTIME, &dl);
#endif
    uint64_t ns = (uint64_t)dl.tv_nsec + (uint64_t)timeout_ms * 1000000ull;
    dl.tv_sec += (time_t)(ns / 1000000000ull);
    dl.tv_nsec = (long)(ns % 1000000000ull);
    while (g_gasp_running && !C.gasp_done) {
        if (pthread_cond_timedwait(&g_gasp_cv, &g_gasp_mu, &dl) == ETIMEDOUT)
            break;
    }
    pthread_mutex_unlock(&g_gasp_mu);
}

/* MEMBER_ADDR when `h` names other addresses than the record (h NULL: none), then MEMBER_STATE when state >= 0.
 * When state == META_DOWN and keep_since_ms > 0 (recording a restarting opening member's new incarnation while
 * keeping it DOWN), down_since_ms is preserved so opening_hold_s stays bounded from the original DOWN time. */
static void propose_member_r(uint32_t id, int state, uint64_t inc, uint8_t down_reason, uint64_t keep_since_ms,
                             struct heard *h, uint64_t now)
{
    struct meta_entry e;
    meta_entry_init(&e);
    char addr[META_ADDR_MAX] = "", peer[META_ADDR_MAX] = "";
    if (h) {
        /* once per node timeout: a refusal (another live member holds that peer address) is not retried hot */
        h->moved_ns = now;
        snprintf(addr, sizeof addr, "%s", h->addr);
        snprintf(peer, sizeof peer, "%s", h->peer);
        meta_op_member_addr(&e, id, inc, addr, peer);
    }
    if (state >= 0) {
        if (state == META_DOWN) {
            struct timespec wt;
            clock_gettime(CLOCK_REALTIME, &wt);
            uint64_t wms = (uint64_t)wt.tv_sec * 1000ull + (uint64_t)wt.tv_nsec / 1000000ull;
            if (!wms)
                wms = 1;
            uint64_t since_ms = keep_since_ms ? keep_since_ms : wms;
            uint64_t op_clk = wms >= since_ms ? wms : since_ms;
            meta_op_member_state(&e, id, state, inc, down_reason ? down_reason : META_DOWN_TIMEOUT, since_ms, op_clk);
        } else {
            meta_op_member_state(&e, id, state, inc, META_DOWN_NONE, 0, 0);
        }
    }
    if (propose(&e, 0, 0, id) == ISO_OK) {
        if (h)
            say("proposes node %" PRIu32 " at %s, peer %s (incarnation %" PRIu64 ")", id, addr, peer, inc);
        if (state >= 0) {
            if (state == META_DOWN)
                say("proposes node %" PRIu32 " %s (incarnation %" PRIu64 ", %s)", id, meta_member_state_name(state),
                    inc, meta_down_reason_name(down_reason ? down_reason : META_DOWN_TIMEOUT));
            else
                say("proposes node %" PRIu32 " %s (incarnation %" PRIu64 ")", id, meta_member_state_name(state), inc);
        }
    }
}

/* The earliest time (this server's clock) at which a promotion away from server `id` is safe: one lease with the drift
 * margin after the last answer that extended its lease, and never before one lease into this leadership (an earlier
 * Raft leader's answers are unknown here). For r3e-failover; member_states marks no server down before it. */
static uint64_t promote_safe_ns(uint32_t id)
{
    const struct meta_settings *s = settings();
    const struct heard *h = heard_get(id);
    uint64_t a = C.leader_since;
    if (h && h->answered_ns > a)
        a = h->answered_ns;
    return cluster_lease_safe(a, s->lease_ms, s->drift_ppm);
}

/* 1 once this Raft leader has held leadership long enough to have heard from all live members and outlast any earlier
 * leader's leases (shared by member_states and place_duty; R9 D4/r9-out). */
static int leader_settled(uint64_t now)
{
    const struct meta_settings *s = settings();
    uint64_t to = (uint64_t)s->node_timeout_ms * MS;
    uint64_t wait = cluster_lease_safe(0, s->lease_ms, s->drift_ppm);
    if (cl_mutant() == CLM_NOPROMOTEWAIT)
        wait = 0;
    /* the leases run on the members' clocks, so their wait is wall time; hearing from every live member takes
     * node_timeout of time this thread ran (a new leader stopped right after its election has heard nobody: heard_at) */
    uint64_t led = since(now, C.leader_since), ran = led;
    if (cl_mutant() != CLM_STOPSILENCE) {
        uint64_t stopped = C.stopped_ns - C.leader_stop_at;
        ran = led > stopped ? led - stopped : 0;
    }
    return led >= wait && ran >= to;
}

static void member_states(uint64_t now)
{
    const struct meta_settings *s = settings();
    uint64_t to = (uint64_t)s->node_timeout_ms * MS;
    /* A new leader does not know when the others last heard from anyone, nor the leases given before: it proposes
     * nothing but a member it hears itself coming back (DOWN, or a new incarnation: a restart, whose volumes open
     * only once the group holds that incarnation), a fresh address change (`moved`), or a fresh fail-stop beat until
     * the wait is over. A restarted volume leader resigns only then, and its restart often is what made this server
     * the Raft leader (test_cluster resign). */
    int settled = leader_settled(now);
    if (!settled && cl_mutant() == CLM_UPWAITS)
        return;
    for (uint32_t i = 0; i < C.sm.nmembers && C.r && raft_get_role(C.r) == RAFT_LEADER; i++) {
        const struct meta_member *m = &C.sm.members[i];
        if (m->state == META_DESTROYED || pend_member(m->id))
            continue;
        if (m->id == C.id && C.adv[0] && C.padv[0]) {
            /* Before the first heartbeat timer fires, a newly elected Raft leader that just restarted on a new port
             * still needs its own advertised addresses in `heard` so `comes_back` proposes MEMBER_ADDR alongside
             * MEMBER_STATE instead of advertising its old dead port until leader_settled(). */
            struct heard *sh = heard_get(C.id);
            if (!sh || !sh->addr[0] || !sh->peer[0])
                heard_set(C.id, now, C.incarnation, users_enforced_applied(), C.adv, C.padv);
        }
        uint64_t last = heard_ns(m->id, now);
        struct heard *h = heard_get(m->id);
        uint64_t inc = m->id == C.id ? C.incarnation : h ? h->inc : 0;
        int fresh = last && since(now, last) < to;
        int is_failstop = h && h->failstop && inc == m->incarnation;
        int is_opening = h && h->opening;
        int alive = fresh && !(h && h->failstop);
        int lease_safe = cl_mutant() == CLM_NOPROMOTEWAIT || now >= promote_safe_ns(m->id);
        uint32_t id = m->id;
        uint64_t minc = m->incarnation;
        int st = m->state;
        uint64_t keep_since = m->down_since_ms;
        uint8_t keep_reason = m->down_reason ? m->down_reason : META_DOWN_TIMEOUT;
        int fs = id != C.id && fresh && h && h->failstop && inc >= minc;
        /* a member that came back elsewhere (with --port 0, or on another host) is recorded there, or nobody
         * reaches it: only addresses its own heartbeat carried, of the run the record is about or a later one.
         * Never overwrite a member's client address with HOST:0 while it still holds log replicas, while still
         * allowing its peer address to update if it restarted on a new peer port. */
        struct heard moved_keep;
        struct heard *moved = NULL;
        if (fresh && !fs && h && inc >= minc && h->peer[0] && h->addr[0] &&
            (!h->moved_ns || since(now, h->moved_ns) >= to)) {
            int keep_client_addr = !meta_addr_has_client_port(h->addr) && meta_addr_has_client_port(m->addr) &&
                                   member_holds_log_replica(&C.sm, id, NULL, NULL, 0) > 0;
            const char *eff_addr = keep_client_addr ? m->addr : h->addr;
            if (strcmp(h->peer, m->peer) != 0 || strcmp(eff_addr, m->addr) != 0) {
                if (keep_client_addr) {
                    moved_keep = *h;
                    snprintf(moved_keep.addr, sizeof moved_keep.addr, "%s", m->addr);
                    moved = &moved_keep;
                } else {
                    moved = h;
                }
            }
        }
        if (st == META_OUT) {
            /* OUT is reversible (D2): a returning server with a new incarnation comes back UP immediately so its
             * vol_watch_duty sees the new incarnation and opens its volumes. */
            if (alive && inc > minc)
                propose_member_r(id, META_UP, inc, META_DOWN_NONE, 0, moved, now);
            continue;
        }
        /* A DOWN member that restarted while still opening gets its new incarnation recorded immediately (still
         * META_DOWN, preserving down_since_ms and down_reason including META_DOWN_DRAIN) so vol_watch_duty unblocks
         * volume opens while opening_hold_s stays bounded; once opening clears it returns UP (or DRAINING if down for
         * drain). A DRAINING member that restarts gets its new incarnation recorded while staying DRAINING. */
        int down_opening_inc = st == META_DOWN && alive && is_opening && inc > minc;
        int comes_back = alive && inc >= minc &&
                         ((st == META_DOWN && !is_opening) ||
                          ((st == META_UP || st == META_DRAINING) && inc > minc));
        int back_st = (st == META_DRAINING || (st == META_DOWN && m->down_reason == META_DOWN_DRAIN))
                          ? META_DRAINING
                          : META_UP;
        if (!settled && !comes_back && !down_opening_inc && !fs && !moved)
            continue;
        if (down_opening_inc)
            propose_member_r(id, META_DOWN, inc, keep_reason, keep_since, moved, now);
        else if (fs && (st == META_UP || st == META_DRAINING ||
                        (st == META_DOWN && (m->down_reason != META_DOWN_FAILSTOP || inc > minc))))
            /* R9 (D5): a fresh failstop=1 last-gasp beat marks the member DOWN/failstop immediately; promo_step
             * continues to hold volume promotions until promote_safe_ns(id) expires. */
            propose_member_r(id, META_DOWN, inc, META_DOWN_FAILSTOP, st == META_DOWN && inc == minc ? keep_since : 0,
                             NULL, now);
        else if ((st == META_UP || st == META_DRAINING) && !fresh && lease_safe)
            propose_member_r(id, META_DOWN, minc,
                             is_failstop ? META_DOWN_FAILSTOP
                                         : (st == META_DRAINING ? META_DOWN_DRAIN : META_DOWN_TIMEOUT),
                             0, NULL, now);
        else if (comes_back)
            propose_member_r(id, back_st, inc, META_DOWN_NONE, 0, moved, now);
        else if (moved)
            propose_member_r(id, -1, inc, META_DOWN_NONE, 0, moved, now);
        else if (fresh && !fs && h && h->have_flags && inc >= minc && h->flags != m->flags &&
                 (!h->flags_ns || since(now, h->flags_ns) >= to)) {
            /* the flags its heartbeat reports differ from the record (item 6): voter_ok lost to a full disk or a
             * dropped core, volumes_ok back after a repair; the record is what the placement reads */
            struct meta_entry e;
            meta_entry_init(&e);
            h->flags_ns = now;
            meta_op_member_flags(&e, id, inc, h->flags);
            if (propose(&e, 0, 0, id) == ISO_OK)
                say("proposes node %" PRIu32 " flags %u (voter_ok %d, volumes_ok %d)", id, (unsigned)h->flags,
                    !!(h->flags & META_MF_VOTER_OK), !!(h->flags & META_MF_VOLUMES_OK));
        }
    }
}

static int in_config(const raft_config *c, uint32_t id)
{
    return raft_config_find(c, id) != NULL;
}

/* A voter is replaced when it has not answered the leader's Raft traffic for voter_replace_s (the core's own progress:
 * a node whose core was dropped still heartbeats, so heartbeats prove nothing), or when its flags have said for that
 * long that it is not voter_ok or its core was dropped (item 6). Never the leader itself. */
static int voter_gone(uint32_t id, uint64_t now, uint64_t rep, uint64_t lead)
{
    if (id == C.id)
        return 0;
    raft_progress p;
    int gone;
    if (raft_get_progress(C.r, id, &p)) {
        gone = p.silence_ns >= rep;
    } else {
        uint64_t last = heard_ns(id, now);
        gone = last ? since(now, last) >= rep : lead >= rep;
    }
    const struct heard *h = heard_get(id);
    if (h && h->bad_ns && since(now, h->bad_ns) >= rep)
        gone = 1;
    return gone;
}

/* Counts distinct non-empty racks and power feeds in a voter set (packed as racks * 64 + feeds). */
static int voter_set_diversity(const struct meta_state *sm, const uint32_t *ids, unsigned n)
{
    int racks = 0, feeds = 0;
    for (unsigned i = 0; i < n; i++) {
        const struct meta_member *a = meta_member(sm, ids[i]);
        if (!a)
            continue;
        if (a->rack[0]) {
            int seen = 0;
            for (unsigned j = 0; j < i; j++) {
                const struct meta_member *b = meta_member(sm, ids[j]);
                if (b && b->rack[0] && !strcmp(a->rack, b->rack)) {
                    seen = 1;
                    break;
                }
            }
            if (!seen)
                racks++;
        }
        if (a->power_feed[0]) {
            int seen = 0;
            for (unsigned j = 0; j < i; j++) {
                const struct meta_member *b = meta_member(sm, ids[j]);
                if (b && b->power_feed[0] && !strcmp(a->power_feed, b->power_feed)) {
                    seen = 1;
                    break;
                }
            }
            if (!seen)
                feeds++;
        }
    }
    return racks * 64 + feeds;
}

static uint64_t g_swap_xfer_ns;

static void manage_voters(uint64_t now)
{
    if (raft_get_config_index(C.r) > raft_get_applied(C.r))
        return; /* one change at a time */
    if (C.no_vote && (!g_swap_xfer_ns || since(now, g_swap_xfer_ns) >= 1000 * MS)) {
        uint32_t to = 0;
        if (cl_raft_transfer_best(now, &to) == 0) {
            g_swap_xfer_ns = now;
            say("transfers leadership off non-coordinator leader to voter %" PRIu32, to);
            return;
        }
    }
    const struct meta_settings *s = settings();
    raft_config cfg = *raft_get_config(C.r);
    uint64_t to = (uint64_t)s->node_timeout_ms * MS, rep = (uint64_t)s->voter_replace_s * 1000 * MS;
    uint64_t lead = since(now, C.leader_since);
    uint32_t up = 0, up_elig = 0;
    for (uint32_t i = 0; i < C.sm.nmembers; i++) {
        const struct meta_member *m = &C.sm.members[i];
        if (m->state != META_UP)
            continue;
        up++;
        const struct heard *mh = heard_get(m->id);
        if ((m->flags & META_MF_VOTER_OK) && !(mh && mh->have_flags && !(mh->flags & META_MF_VOTER_OK)) &&
            !(mh && mh->core_dropped))
            up_elig++;
    }
    uint32_t target = meta_voter_target(s, up_elig >= 3 ? up_elig : up);
    raft_index commit = raft_get_commit(C.r);
    unsigned voters = 0, alive = 0, learners = 0;
    for (unsigned i = 0; i < cfg.n; i++) {
        uint32_t id = cfg.m[i].id;
        uint64_t last = heard_ns(id, now);
        int gone = voter_gone(id, now, rep, lead);
        if (cfg.m[i].learner) {
            learners++;
            raft_progress p;
            const struct meta_member *lm = meta_member(&C.sm, id);
            if (last && since(now, last) < to && lm && (lm->flags & META_MF_VOTER_OK) &&
                raft_get_progress(C.r, id, &p) && p.match >= commit) {
                raft_index idx;
                if (raft_change(C.r, RAFT_ADD_VOTER, id, &idx) == ISO_OK) {
                    say("promotes node %" PRIu32 " to a voter", id);
                    pump();
                    return;
                }
            } else if (gone && id != C.id) {
                raft_index idx;
                if (raft_change(C.r, RAFT_REMOVE, id, &idx) == ISO_OK) {
                    say("removes learner %" PRIu32 " (not heard for %u s)", id, s->voter_replace_s);
                    pump();
                    return;
                }
            }
            continue;
        }
        voters++;
        alive += !gone;
    }
    if (alive < target && !learners && cfg.n < RAFT_MEMBERS_MAX) {
        /* Distinct racks first, then distinct power feeds, then dedicated coordinators (item 10). */
        const struct meta_member *best = NULL;
        int best_score = -1;
        for (uint32_t i = 0; i < C.sm.nmembers; i++) {
            const struct meta_member *m = &C.sm.members[i];
            uint64_t last = heard_ns(m->id, now);
            const struct heard *mh = heard_get(m->id);
            if (m->state != META_UP || in_config(&cfg, m->id) || !last || since(now, last) >= to || !m->peer[0] ||
                !(m->flags & META_MF_VOTER_OK) || (mh && mh->have_flags && !(mh->flags & META_MF_VOTER_OK)) ||
                (mh && mh->core_dropped))
                continue; /* only a node whose state directory is local, writable and has room (item 6) */
            int new_rack = 1, new_feed = 1;
            for (unsigned j = 0; j < cfg.n; j++) {
                const struct meta_member *v = meta_member(&C.sm, cfg.m[j].id);
                if (v && m->rack[0] && !strcmp(v->rack, m->rack))
                    new_rack = 0;
                if (v && m->power_feed[0] && !strcmp(v->power_feed, m->power_feed))
                    new_feed = 0;
            }
            int is_coord = !(m->flags & META_MF_VOLUMES_OK);
            int score = new_rack * 4 + new_feed * 2 + is_coord;
            if (!best || score > best_score) {
                best = m;
                best_score = score;
            }
        }
        if (best) {
            raft_index idx;
            uint32_t id = best->id;
            if (raft_change(C.r, RAFT_ADD_LEARNER, id, &idx) == ISO_OK) {
                say("adds node %" PRIu32 " to the metadata group as a learner", id);
                pump();
            }
        }
        return;
    }
    if (alive >= target && voters == target && !learners && cfg.n < RAFT_MEMBERS_MAX) {
        /* Graceful dedicated-coordinator swap-in: only add a dedicated coordinator when replacing some current
         * data-plane voter keeps (distinct racks, distinct power feeds) at least as good as the current voter set. */
        uint32_t cur_ids[RAFT_MEMBERS_MAX];
        unsigned n_cur = 0;
        int has_data_voter = 0;
        for (unsigned i = 0; i < cfg.n; i++) {
            if (cfg.m[i].learner)
                continue;
            cur_ids[n_cur++] = cfg.m[i].id;
            const struct meta_member *v = meta_member(&C.sm, cfg.m[i].id);
            if (v && (v->flags & META_MF_VOLUMES_OK))
                has_data_voter = 1;
        }
        if (has_data_voter) {
            int cur_div = voter_set_diversity(&C.sm, cur_ids, n_cur);
            const struct meta_member *best = NULL;
            int best_div = cur_div - 1;
            for (uint32_t i = 0; i < C.sm.nmembers; i++) {
                const struct meta_member *m = &C.sm.members[i];
                uint64_t last = heard_ns(m->id, now);
                const struct heard *mh = heard_get(m->id);
                if (m->state != META_UP || in_config(&cfg, m->id) || !last || since(now, last) >= to || !m->peer[0] ||
                    !(m->flags & META_MF_VOTER_OK) || (m->flags & META_MF_VOLUMES_OK) ||
                    (mh && mh->have_flags && (!(mh->flags & META_MF_VOTER_OK) || (mh->flags & META_MF_VOLUMES_OK))) ||
                    (mh && mh->core_dropped))
                    continue;
                int cand_div = -1;
                for (unsigned vi = 0; vi < n_cur; vi++) {
                    const struct meta_member *dv = meta_member(&C.sm, cur_ids[vi]);
                    if (!dv || !(dv->flags & META_MF_VOLUMES_OK))
                        continue;
                    uint32_t trial[RAFT_MEMBERS_MAX];
                    memcpy(trial, cur_ids, n_cur * sizeof cur_ids[0]);
                    trial[vi] = m->id;
                    int d = voter_set_diversity(&C.sm, trial, n_cur);
                    if (d > cand_div)
                        cand_div = d;
                }
                if (cand_div >= cur_div && (!best || cand_div > best_div)) {
                    best = m;
                    best_div = cand_div;
                }
            }
            if (best) {
                raft_index idx;
                uint32_t id = best->id;
                if (raft_change(C.r, RAFT_ADD_LEARNER, id, &idx) == ISO_OK) {
                    say("adds dedicated coordinator %" PRIu32 " to the metadata group as a learner (swap-in)", id);
                    pump();
                }
                return;
            }
        }
    }
    if (voters > target) {
        for (unsigned i = 0; i < cfg.n; i++) {
            uint32_t id = cfg.m[i].id;
            if (cfg.m[i].learner || id == C.id || !voter_gone(id, now, rep, lead))
                continue;
            raft_index idx;
            if (raft_change(C.r, RAFT_REMOVE, id, &idx) == ISO_OK) {
                say("removes voter %" PRIu32 " (not heard for %u s)", id, s->voter_replace_s);
                pump();
            }
            return;
        }
        if (alive > target && voters == target + 1) {
            /* All voters are healthy after a dedicated-coordinator swap-in (voters == target + 1): remove a
             * data-plane voter that preserves maximum (distinct racks, distinct power feeds) across the remaining
             * voters; if only removing the leader preserves maximum diversity, transfer leadership to a healthy
             * dedicated coordinator first. Require every current voter to be UP and freshly heard so transient
             * member flaps never churn healthy voters. */
            uint32_t vids[RAFT_MEMBERS_MAX];
            unsigned nv = 0;
            int has_healthy_coord = 0, all_voters_up = 1;
            for (unsigned i = 0; i < cfg.n; i++) {
                if (cfg.m[i].learner)
                    continue;
                uint32_t vid = cfg.m[i].id;
                vids[nv++] = vid;
                const struct meta_member *v = meta_member(&C.sm, vid);
                if (!v || v->state != META_UP || voter_gone(vid, now, rep, lead) ||
                    (vid != C.id && !heard_fresh(vid, now))) {
                    all_voters_up = 0;
                    continue;
                }
                if (!(v->flags & META_MF_VOLUMES_OK))
                    has_healthy_coord = 1;
            }
            if (all_voters_up && has_healthy_coord && nv > 1) {
                int best_data_div = -1;
                int best_nonldr_div = -1;
                uint32_t victim = 0;
                for (unsigned i = 0; i < nv; i++) {
                    const struct meta_member *v = meta_member(&C.sm, vids[i]);
                    if (!v || !(v->flags & META_MF_VOLUMES_OK))
                        continue;
                    uint32_t rem[RAFT_MEMBERS_MAX];
                    unsigned nr = 0;
                    for (unsigned j = 0; j < nv; j++)
                        if (j != i)
                            rem[nr++] = vids[j];
                    int d = voter_set_diversity(&C.sm, rem, nr);
                    if (d > best_data_div)
                        best_data_div = d;
                    if (vids[i] != C.id && (!victim || d > best_nonldr_div)) {
                        victim = vids[i];
                        best_nonldr_div = d;
                    }
                }
                if (victim && best_nonldr_div >= best_data_div) {
                    raft_index idx;
                    if (raft_change(C.r, RAFT_REMOVE, victim, &idx) == ISO_OK) {
                        say("removes data-plane voter %" PRIu32 " after dedicated coordinator swap-in", victim);
                        pump();
                    }
                    return;
                }
                const struct meta_member *me = meta_member(&C.sm, C.id);
                if (me && (me->flags & META_MF_VOLUMES_OK) &&
                    (!g_swap_xfer_ns || since(now, g_swap_xfer_ns) >= 1000 * MS)) {
                    raft_id best_coord = 0;
                    raft_index best_match = 0;
                    for (unsigned i = 0; i < cfg.n; i++) {
                        raft_progress pr;
                        uint32_t id = cfg.m[i].id;
                        if (cfg.m[i].learner || id == C.id || !raft_get_progress(C.r, id, &pr) || pr.silence_ns >= to)
                            continue;
                        const struct meta_member *v = meta_member(&C.sm, id);
                        const struct heard *vh = heard_get(id);
                        if (!v || v->state != META_UP || (v->flags & META_MF_VOLUMES_OK) ||
                            !(v->flags & META_MF_VOTER_OK) || (vh && vh->core_dropped) || !heard_fresh(id, now))
                            continue;
                        if (!best_coord || pr.match > best_match || (pr.match == best_match && id < best_coord)) {
                            best_coord = id;
                            best_match = pr.match;
                        }
                    }
                    if (best_coord && raft_transfer(C.r, best_coord) == ISO_OK) {
                        g_swap_xfer_ns = now;
                        say("transfers leadership to dedicated coordinator %" PRIu32 " for swap-in",
                            (uint32_t)best_coord);
                        pump();
                    }
                    return;
                }
            }
        }
    }
}

/* Pushes shared volume records to server/shvol.c whenever the metadata copy moves.
 * Unlike replicated mode, shared mode ALSO pushes from a persisted stale copy on startup so an owner
 * can perform an M18 reserved-epoch (E+1) self-claim while quorum is away. */
static void shared_watch_duty(void)
{
    if (!g_shwatch)
        return;
    /* MUST-FIX 5: read view_state() (includes persisted meta/copy in C.cpy for restarted Raft voters when
     * quorum is unavailable) and treat copy_stale || cpy_ahead() || no-Raft-leader as stale for M18 self-claim. */
    const struct meta_state *st = view_state();
    if (!st || !st->initialised || st->mode != META_MODE_SHARED)
        return;
    int stale = (C.copy_stale || cpy_ahead() || (C.r && raft_get_leader(C.r) == 0)) ? 1 : 0;
    if (st->applied == g_shwatch_applied && stale == g_shwatch_pushed_stale)
        return;
    g_shwatch_applied = st->applied;
    g_shwatch_pushed_stale = stale;

    static struct cluster_shared_vol_rec recs[CLUSTER_REPORT_VOLS];
    uint32_t n = 0;
    for (uint32_t i = 0; i < st->nvolumes && n < CLUSTER_REPORT_VOLS; i++) {
        const struct meta_volume *v = &st->volumes[i];
        if (v->kind != META_VOL_SHARED)
            continue;
        int is_cand = 0;
        for (uint32_t k = 0; k < v->nrep; k++) {
            if (v->rep[k].node == C.id) {
                is_cand = 1;
                break;
            }
        }
        if (!is_cand)
            continue;
        struct cluster_shared_vol_rec *r = &recs[n++];
        memset(r, 0, sizeof *r);
        r->number = v->number;
        snprintf(r->name, sizeof r->name, "%s", v->name);
        memcpy(r->uuid, v->uuid, 16);
        r->st = v->st;
        r->leader = v->leader;
        r->epoch = v->epoch;
        r->highest_seen = v->highest_seen;
        r->series_reserved = v->series_reserved;
        r->states_reserved = v->states_reserved;
        r->wm_gen = v->wm_gen;
        r->dropped_before = v->dropped_before;
        r->pos = v->pos;
        const char *dkey = v->st.group[0] ? v->st.group : v->st.path;
        const struct meta_domain *md = meta_domain(st, dkey);
        r->dom_state = md ? md->state : META_DOM_NORMAL;
        r->lease_s = st->set.lease_s ? st->set.lease_s : 10;
        r->read_barrier = st->set.read_barrier;
        r->failover = st->set.failover;
        r->applied = st->applied;
        r->copy_stale = (uint8_t)stale;
    }
    g_shwatch(g_shwatch_arg, C.id, recs, n);
}

/* Prefix-aware domain match: true if reported domain `rep` equals `dkey`, equals `path`, or is a mount prefix of `path`. */
static int sh_dom_matches(const char *rep, const char *dkey, const char *path)
{
    if (!rep || !rep[0])
        return 0;
    if (dkey && dkey[0] && strcmp(rep, dkey) == 0)
        return 1;
    if (!path || !path[0])
        return 0;
    size_t n = strlen(rep);
    return strncmp(path, rep, n) == 0 && (path[n] == '\0' || path[n] == '/' || n == 1);
}

static int sh_member_dom_fault(uint32_t node_id, uint32_t vol_num, const char *dkey, const char *path)
{
    const struct heard *h = heard_get(node_id);
    if (!h)
        return 0;
    for (uint32_t j = 0; j < h->nvols; j++) {
        if (h->vols[j].v.volume == vol_num && h->vols[j].v.health == CL_HEALTH_DOMAIN_FAULT)
            return 1;
    }
    for (uint32_t d = 0; d < h->ndoms; d++) {
        if (sh_dom_matches(h->doms[d].name, dkey, path) && h->doms[d].state == CL_DOM_FAULT)
            return 1;
    }
    return 0;
}

/* Raft-leader shared-mode failover proposer (docs/design-ha-modes.md §5.5, M6, M13, M22). */
static void shared_failover_duty(uint64_t now)
{
    if (!cl_leading() || C.sm.mode != META_MODE_SHARED)
        return;
    uint64_t lease_ns = (uint64_t)(C.sm.set.lease_s ? C.sm.set.lease_s : 10) * 1000ULL * MS;
    uint64_t local_fault_ns = 10000ULL * MS; /* M6: 10 s sustained local fault before moving */
#ifdef TSDB_TEST_HOOKS
    const char *lf_env = getenv("TSDB_TEST_LOCAL_FAULT_MS");
    if (lf_env && atoi(lf_env) > 0)
        local_fault_ns = (uint64_t)atoi(lf_env) * MS;
#endif
    uint32_t proposed_this_tick = 0;

    for (uint32_t i = 0; i < C.sm.nvolumes && proposed_this_tick < 4; i++) {
        const struct meta_volume *v = &C.sm.volumes[i];
        if (v->kind != META_VOL_SHARED)
            continue;
        int recent = 0;
        for (uint32_t j = 0; j < g_sh_nlast_grant; j++) {
            if (g_sh_last_grant_vol[j] == v->number && since(now, g_sh_last_grant_ns[j]) < 500 * MS) {
                recent = 1;
                break;
            }
        }
        if (recent)
            continue;

        const char *dkey = v->st.group[0] ? v->st.group : v->st.path;
        const struct meta_domain *md = meta_domain(&C.sm, dkey);
        int in_maint = md && md->state == META_DOM_MAINTENANCE;

        /* Track M6 sustained local domain fault timer for this volume. */
        int owner_fault = sh_member_dom_fault(v->leader, v->number, dkey, v->st.path);
        uint64_t *fsince = NULL;
        for (uint32_t j = 0; j < g_sh_nfault_vol; j++) {
            if (g_sh_fault_vol[j] == v->number) {
                fsince = &g_sh_fault_since_ns[j];
                break;
            }
        }
        if (!fsince && owner_fault && g_sh_nfault_vol < CLUSTER_REPORT_VOLS) {
            g_sh_fault_vol[g_sh_nfault_vol] = v->number;
            g_sh_fault_since_ns[g_sh_nfault_vol] = now;
            fsince = &g_sh_fault_since_ns[g_sh_nfault_vol++];
        } else if (fsince) {
            if (!owner_fault)
                *fsince = 0;
            else if (*fsince == 0)
                *fsince = now;
        }

        uint8_t reason = META_GR_NONE;
        int same_ok = 0;
        const struct meta_replica *lrep = meta_replica(v, v->leader);
        if (v->highest_seen >= v->epoch) {
            reason = META_GR_REFUSED;
            same_ok = 1;
        } else if (lrep && lrep->claim_blocked && C.sm.set.failover == META_FAILOVER_LEASE) {
            /* MUST-FIX 4 & SHOULD-FIX 2: only auto-grant under failover=lease; skip if only 1 candidate. */
            if (v->nrep > 1)
                reason = META_GR_CLAIMANT;
        } else if (!in_maint && C.sm.set.failover == META_FAILOVER_LEASE) {
            uint64_t lh = heard_ns(v->leader, now);
            const struct meta_member *lm = meta_member(&C.sm, v->leader);
            if (!lm || lm->state == META_OUT || lm->state == META_DESTROYED ||
                (lh == 0 && since(now, C.leader_since) >= lease_ns) ||
                (lh > 0 && since(now, lh) >= lease_ns)) {
                reason = META_GR_UNHEARD;
            } else if (owner_fault && fsince && *fsince > 0 && since(now, *fsince) >= local_fault_ns) {
                reason = META_GR_DOMAIN;
            }
        }
        if (reason == META_GR_NONE)
            continue;

        uint32_t pick = 0;
        for (int pass = 0; pass < 2 && !pick; pass++) {
            for (uint32_t k = 0; k < v->nrep; k++) {
                uint32_t cid = v->rep[k].node;
                if (!same_ok && cid == v->leader)
                    continue;
                if (pass == 0 && v->rep[k].claim_blocked)
                    continue;
                const struct meta_member *cm = meta_member(&C.sm, cid);
                if (!cm || cm->state != META_UP)
                    continue;
                if (cid != C.id && !heard_fresh(cid, now))
                    continue;
                if (sh_member_dom_fault(cid, v->number, dkey, v->st.path))
                    continue;
                pick = cid;
                break;
            }
        }
        if (!pick)
            continue;

        uint64_t next_ep = (pick == v->leader) ? v->epoch + 1 : v->epoch + 2;
        if (v->highest_seen >= next_ep)
            next_ep = v->highest_seen + 1;
        if (next_ep + 1 >= META_EPOCH_LIMIT)
            continue;

        struct meta_grant g = {0};
        g.number = v->number;
        g.epoch = v->epoch;
        g.isr_version = v->isr_version;
        g.new_epoch = next_ep;
        g.reason = reason;
        g.leader = pick;
        g.pos = v->pos;
        const struct heard *oh = heard_get(v->leader);
        if (oh) {
            for (uint32_t j = 0; j < oh->nvols; j++) {
                if (oh->vols[j].v.volume == v->number) {
                    if (oh->vols[j].v.wal_seg > g.pos.wal_seg ||
                        (oh->vols[j].v.wal_seg == g.pos.wal_seg && oh->vols[j].v.wal_off > g.pos.wal_off)) {
                        g.pos.wal_seg = oh->vols[j].v.wal_seg;
                        g.pos.wal_off = oh->vols[j].v.wal_off;
                    }
                    if (oh->vols[j].v.series_len > g.pos.series_len)
                        g.pos.series_len = oh->vols[j].v.series_len;
                    if (oh->vols[j].v.states_len > g.pos.states_len)
                        g.pos.states_len = oh->vols[j].v.states_len;
                    break;
                }
            }
        }
        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_volume_leader(&e, &g);
        if (propose(&e, 0, 0, 0) == ISO_OK) {
            say("shared failover: volume %" PRIu32 " granted to node %" PRIu32 " at epoch %" PRIu64 " (reason %u)",
                v->number, pick, next_ep, (unsigned)reason);
            int updated = 0;
            for (uint32_t j = 0; j < g_sh_nlast_grant; j++) {
                if (g_sh_last_grant_vol[j] == v->number) {
                    g_sh_last_grant_ns[j] = now;
                    updated = 1;
                    break;
                }
            }
            if (!updated && g_sh_nlast_grant < CLUSTER_REPORT_VOLS) {
                g_sh_last_grant_vol[g_sh_nlast_grant] = v->number;
                g_sh_last_grant_ns[g_sh_nlast_grant++] = now;
            }
            proposed_this_tick++;
        }
    }
}

/* Pushes this server's replicated volume records to the volume manager whenever the metadata copy moved. */
static void vol_watch_duty(void)
{
    if (!g_vwatch || !C.sm.initialised || C.sm.applied == g_vwatch_applied)
        return;
    if (C.hold_recs && access(C.holdrecsfile, F_OK) == 0)
        return;
    /* Only a copy that holds this run's own incarnation (the leader's MEMBER_STATE up for it, committed after this
     * process started) is known to hold every REPLICA_OPEN committed before the restart: the volume manager judges a
     * directory's generation against it (an older copy of v<N> must not pass on a copy that has not seen the open it
     * predates), so nothing is pushed before. Without a quorum nothing is: the volumes stay RECOVERING. */
    const struct meta_member *me = meta_member(&C.sm, C.id);
    if (!me || me->incarnation != C.incarnation)
        return;
    /* Nor a state older than one handed out before: a member made a voter while it runs replays the log past its own
     * incarnation too (it was up long before), and only this holds what follows. */
    if (!hand_out(CLM_VOLREBUILD))
        return;
    g_vwatch_applied = C.sm.applied;
    static struct cluster_vol_rec recs[CLUSTER_REPORT_VOLS], prev[CLUSTER_REPORT_VOLS];
    static uint32_t said_over, nprev, nlast;
    uint32_t n = 0, over = 0;
    int hold = C.drop_fence && access(C.dropfencefile, F_OK) == 0, held = 0;
    if (hold) {
        memcpy(prev, recs, nlast * sizeof *recs);
        nprev = nlast;
    }
    for (uint32_t i = 0; i < C.sm.nvolumes; i++) {
        const struct meta_volume *v = &C.sm.volumes[i];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        for (uint32_t k = 0; k < v->nrep; k++) {
            if (v->rep[k].node != C.id)
                continue;
            if (n == CLUSTER_REPORT_VOLS) {
                over++;
                break;
            }
            struct cluster_vol_rec *r = &recs[n++];
            memset(r, 0, sizeof *r);
            r->number = v->number;
            snprintf(r->name, sizeof r->name, "%s", v->name);
            memcpy(r->uuid, v->uuid, 16);
            memcpy(r->cluster, C.uuid, 16);
            r->leader = v->leader;
            r->epoch = v->epoch;
            const struct meta_member *lm = meta_member(&C.sm, v->leader);
            snprintf(r->leader_addr, sizeof r->leader_addr, "%s", lm ? lm->addr : "");
            r->rid = v->rep[k].rid;
            r->open_gen = v->rep[k].open_gen;
            r->open_nonce = v->rep[k].open_nonce;
            r->nrep = v->nrep;
            r->set_version = v->set_version;
            for (uint32_t j = 0; j < v->nrep && j < META_REPLICAS_MAX; j++) {
                const struct meta_member *mm = meta_member(&C.sm, v->rep[j].node);
                r->rep[j].node = v->rep[j].node;
                r->rep[j].rid = v->rep[j].rid;
                r->rep[j].learner = v->rep[j].learner;
                r->rep[j].unanswered = v->rep[j].unanswered;
                r->rep[j].state = mm ? mm->state : META_OUT;
                r->rep[j].replaces = v->rep[j].replaces;
                uint64_t hold = mm ? mm->hold_until_ms : 0;
                if (C.sm.prepared_node == v->rep[j].node && C.sm.prepared_until_ms > hold)
                    hold = C.sm.prepared_until_ms;
                r->rep[j].hold_until_ms = hold;
                snprintf(r->rep[j].peer, sizeof r->rep[j].peer, "%s", mm ? mm->peer : "");
            }
            r->nisr = v->nisr;
            memcpy(r->isr, v->isr, sizeof r->isr);
            r->isr_version = v->isr_version;
            r->no_owner = 1;
            for (uint32_t j = 0; j < v->nisr; j++) {
                const struct meta_member *im = meta_member(&C.sm, v->isr[j]);
                if (im && (im->state == META_UP || im->state == META_DRAINING))
                    r->no_owner = 0;
            }
            r->min_isr = v->min_isr;
            r->isr_lag_ms = C.sm.set.isr_lag_ms;
            r->unanswered_ms = C.sm.set.unanswered_ms;
            r->repl_retain_mb = C.sm.set.repl_retain_mb;
            r->repl_retain_s = C.sm.set.repl_retain_s;
            r->idle_seal_ms = C.sm.set.idle_seal_ms;
            r->repl_retain_down_gb = C.sm.set.repl_retain_down_gb;
            r->young_high_pct = C.sm.set.young_high_pct;
            r->rebuild_mb_s = C.sm.set.rebuild_mb_s;
            r->rebuild_max = C.sm.set.rebuild_max;
            r->transfer_wait_ms = C.sm.set.transfer_wait_ms;
            r->leader_balance_s = C.sm.set.leader_balance_s;
            r->scrub_days = C.sm.set.scrub_days;
            r->scrub_mb_s = C.sm.set.scrub_mb_s;
            r->scrub_out_count = C.sm.set.scrub_out_count;
            r->young_warn_pct = C.sm.set.young_warn_pct;
            r->young_move_pct = C.sm.set.young_move_pct;
            r->disk_stall_s = C.sm.set.disk_stall_s;
            r->log_on_hdd = C.sm.set.log_on_hdd;
            r->redundancy = v->redundancy;
            r->ec_k = v->ec_k;
            r->ec_m = v->ec_m;
            r->nstripe = v->nstripe;
            r->stripe_version = v->stripe_version;
            r->restore_active = C.sm.restore_active;
            for (uint32_t j = 0; hold && j < nprev; j++) /* drop_fence_file: a volume this server led stays so here */
                if (prev[j].number == r->number && prev[j].leader == C.id && r->epoch > prev[j].epoch) {
                    *r = prev[j];
                    held = 1;
                }
            break;
        }
    }
    if (held)
        g_vwatch_applied = 0; /* pushed again every round until the file goes */
    nlast = n;
    if (over > said_over) /* the heartbeat's report has room for this many: the rest are never made or opened here */
        say("holds replicas of %" PRIu32 " volumes more than the %d this server makes, opens and reports; those past"
            " volume %" PRIu32 " are not opened", over, CLUSTER_REPORT_VOLS, recs[n - 1].number);
    said_over = over > said_over ? over : said_over;
    /* the copy first: the volume manager judges a push that no longer names a volume or predates a removal/reset by
     * the copy (cvolset_mgr.c's removed_here, cvolset_rec_stale, the start sweep), which must hold every entry the
     * push was made from, never the round before */
    copy_publish();
    C.pushed_ns = mono_ns();
    g_vwatch(g_vwatch_arg, C.id, recs, n);
}

/* REPLICA_OPEN (§8.5): a replica raises its directory's generation at every open and reports it; the leader commits
 * it, and the replica serves only once its copy shows the generation. Each replica's proposal is retried once a second
 * while the report stays above the record (a lost leadership or a full pipeline drops it), while a newly reported
 * generation is proposed on the next duty tick; the apply refuses a stale one. */
#define OPEN_RETRY_NS (1000 * MS)
#define OPEN_SENT_CAP (CLUSTER_REPORT_VOLS * META_REPLICAS_MAX)
struct open_sent {
    uint32_t volume, node;
    uint64_t term, rid, open_gen, open_nonce, ns;
};
static struct open_sent open_sent[OPEN_SENT_CAP];
static uint32_t nopen_sent, open_sent_rot;
static uint64_t open_sent_term;

static void propose_opens(uint64_t now)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return;
    if (C.hold_opens && access(C.holdopensfile, F_OK) == 0)
        return; /* tests: a replica that opened before the group recorded its generation is caught here */
    uint64_t term = raft_get_term(C.r);
    if (term != open_sent_term) {
        nopen_sent = 0;
        open_sent_rot = 0;
        open_sent_term = term;
    } else if (nopen_sent) {
        uint32_t dst = 0;
        for (uint32_t j = 0; j < nopen_sent; j++)
            if (open_sent[j].term == term && since(now, open_sent[j].ns) < OPEN_RETRY_NS)
                open_sent[dst++] = open_sent[j];
        nopen_sent = dst;
        if (nopen_sent < OPEN_SENT_CAP)
            open_sent_rot = 0;
    }
    static struct cluster_report own;
    int have_own = 0;
    for (uint32_t i = 0; i < C.sm.nvolumes && C.r && raft_get_role(C.r) == RAFT_LEADER && raft_get_term(C.r) == term;
         i++) {
        const struct meta_volume *v = &C.sm.volumes[i];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        for (uint32_t k = 0; k < v->nrep && C.r && raft_get_role(C.r) == RAFT_LEADER && raft_get_term(C.r) == term;
             k++) {
            const struct meta_replica *rp = &v->rep[k];
            const struct cluster_vol_report *vr = NULL;
            if (rp->node == C.id) {
                if (!have_own) {
                    memset(&own, 0, sizeof own);
                    if (g_reporter)
                        g_reporter(g_reporter_arg, &own);
                    have_own = 1;
                }
                for (uint32_t j = 0; j < own.nvols && !vr; j++)
                    if (own.vols[j].volume == v->number)
                        vr = &own.vols[j];
            } else {
                struct heard *h = heard_get(rp->node);
                for (uint32_t j = 0; h && j < h->nvols && !vr; j++)
                    if (h->vols[j].v.volume == v->number)
                        vr = &h->vols[j].v;
            }
            if (!vr || vr->rid != rp->rid || vr->open_gen <= rp->open_gen)
                continue;
            struct open_sent *s = NULL;
            for (uint32_t j = 0; j < nopen_sent && !s; j++)
                if (open_sent[j].volume == v->number && open_sent[j].node == rp->node)
                    s = &open_sent[j];
            if (s && s->term == term && s->rid == rp->rid && s->open_gen == vr->open_gen &&
                s->open_nonce == vr->open_nonce && since(now, s->ns) < OPEN_RETRY_NS)
                continue;
            struct meta_entry e;
            meta_entry_init(&e);
            meta_op_replica_open(&e, v->number, rp->node, rp->rid, vr->open_gen, vr->open_nonce);
            if (propose(&e, 0, 0, 0) == ISO_OK) {
                if (!s) {
                    if (nopen_sent < OPEN_SENT_CAP)
                        s = &open_sent[nopen_sent++];
                    else
                        s = &open_sent[open_sent_rot++ % OPEN_SENT_CAP];
                }
                *s = (struct open_sent){v->number, rp->node, term, rp->rid, vr->open_gen, vr->open_nonce, now};
                say("proposes volume %" PRIu32 " replica on node %" PRIu32 " open generation %" PRIu64, v->number,
                    rp->node, vr->open_gen);
            }
        }
    }
}

/* R13 (E47, E49, E52; r13-start): each member reports its bound disks and declared --role in HBS_DISKS (section 12).
 * The Raft leader proposes STORE_ADD for any UP store_id not yet known on any member, and MEMBER_ROLE when a member's
 * declared role differs from its committed role and its UP disks satisfy it. Throttled per (node, term) like
 * propose_opens so an unapplied proposal is not spammed on every beat. */
#define DISK_RETRY_NS (1000 * MS)
struct disk_sent {
    uint32_t node;
    uint64_t term, ns;
};
static struct disk_sent *disk_sent;
static uint32_t ndisk_sent, cap_disk_sent, disk_sent_rot;
static uint64_t disk_sent_term;

static int disk_sent_recent(uint32_t node, uint64_t term, uint64_t now)
{
    for (uint32_t j = 0; j < ndisk_sent; j++)
        if (disk_sent[j].node == node)
            return disk_sent[j].term == term && since(now, disk_sent[j].ns) < DISK_RETRY_NS;
    return 0;
}

static void disk_sent_set(uint32_t node, uint64_t term, uint64_t now)
{
    for (uint32_t j = 0; j < ndisk_sent; j++) {
        if (disk_sent[j].node == node) {
            disk_sent[j] = (struct disk_sent){node, term, now};
            return;
        }
    }
    if (ndisk_sent == cap_disk_sent) {
        uint32_t ncap = cap_disk_sent ? cap_disk_sent * 2 : 32;
        struct disk_sent *ns = realloc(disk_sent, (size_t)ncap * sizeof *ns);
        if (!ns)
            return;
        disk_sent = ns;
        cap_disk_sent = ncap;
    }
    disk_sent[ndisk_sent++] = (struct disk_sent){node, term, now};
}

static const struct meta_member *sm_store_owner(const struct meta_state *m, const uint8_t store_id[16],
                                                const struct meta_disk **disk_out)
{
    for (uint32_t i = 0; i < m->nmembers; i++) {
        const struct meta_disk *d = meta_member_disk(&m->members[i], store_id);
        if (d) {
            if (disk_out)
                *disk_out = d;
            return &m->members[i];
        }
    }
    return NULL;
}

struct sm_store_slot {
    uint32_t mi; /* UINT32_MAX: empty */
    uint32_t di;
};

struct sm_store_index {
    struct sm_store_slot *slots;
    size_t mask;
    uint64_t applied;
    int built;
};

static uint64_t cl_sid_hash(const uint8_t sid[16])
{
    uint64_t a, b;
    memcpy(&a, sid, 8);
    memcpy(&b, sid + 8, 8);
    uint64_t h = a ^ (b * 0x9e3779b97f4a7c15ull);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdull;
    h ^= h >> 33;
    return h;
}

static void sm_store_index_free(struct sm_store_index *ix)
{
    free(ix->slots);
    ix->slots = NULL;
    ix->mask = 0;
    ix->applied = 0;
    ix->built = 0;
}

static void sm_store_index_build(struct sm_store_index *ix, const struct meta_state *m)
{
    sm_store_index_free(ix);
    size_t total = 0;
    for (uint32_t i = 0; i < m->nmembers; i++) {
        uint32_t nd = m->members[i].ndisks;
        if (nd > META_DISKS_MAX)
            nd = META_DISKS_MAX;
        total += nd;
    }
    size_t cap = 16;
    while (cap < total * 2)
        cap <<= 1;
    ix->slots = malloc(cap * sizeof *ix->slots);
    if (!ix->slots)
        return;
    for (size_t i = 0; i < cap; i++)
        ix->slots[i].mi = UINT32_MAX;
    ix->mask = cap - 1;
    ix->applied = m->applied;
    ix->built = 1;
    for (uint32_t i = 0; i < m->nmembers; i++) {
        const struct meta_member *mb = &m->members[i];
        for (uint32_t d = 0; d < mb->ndisks && d < META_DISKS_MAX; d++) {
            size_t h = (size_t)cl_sid_hash(mb->disks[d].store_id) & ix->mask;
            while (ix->slots[h].mi != UINT32_MAX)
                h = (h + 1) & ix->mask;
            ix->slots[h] = (struct sm_store_slot){.mi = i, .di = d};
        }
    }
}

static const struct meta_member *sm_store_index_find(struct sm_store_index *ix, const struct meta_state *m,
                                                     const uint8_t store_id[16], const struct meta_disk **disk_out)
{
    if (!ix->built || ix->applied != m->applied)
        sm_store_index_build(ix, m);
    if (!ix->slots)
        return sm_store_owner(m, store_id, disk_out);
    size_t h = (size_t)cl_sid_hash(store_id) & ix->mask;
    while (ix->slots[h].mi != UINT32_MAX) {
        const struct meta_member *mb = &m->members[ix->slots[h].mi];
        const struct meta_disk *d = &mb->disks[ix->slots[h].di];
        if (memcmp(d->store_id, store_id, 16) == 0) {
            if (disk_out)
                *disk_out = d;
            return mb;
        }
        h = (h + 1) & ix->mask;
    }
    return NULL;
}

/* R13 (r13-dev): per-device DOWN -> OUT timer tracking on the Raft leader (mirrors R9's member timers). */
struct dev_timer {
    uint32_t node;
    uint8_t store_id[16];
    uint64_t down_since_ns;
    uint64_t hold_logged_ns;
};
static struct dev_timer *dev_timers;
static uint32_t ndev_timers, cap_dev_timers;
static uint64_t dev_timers_term;

static struct dev_timer *dev_timer_find_or_add(uint32_t node, const uint8_t sid[16], uint64_t now)
{
    for (uint32_t i = 0; i < ndev_timers; i++) {
        if (dev_timers[i].node == node && memcmp(dev_timers[i].store_id, sid, 16) == 0)
            return &dev_timers[i];
    }
    if (ndev_timers == cap_dev_timers) {
        uint32_t ncap = cap_dev_timers ? cap_dev_timers * 2 : 32;
        struct dev_timer *nt = realloc(dev_timers, (size_t)ncap * sizeof *nt);
        if (!nt)
            return NULL;
        dev_timers = nt;
        cap_dev_timers = ncap;
    }
    struct dev_timer *dt = &dev_timers[ndev_timers++];
    memset(dt, 0, sizeof *dt);
    dt->node = node;
    memcpy(dt->store_id, sid, 16);
    dt->down_since_ns = now;
    return dt;
}

static void dev_timer_clear(uint32_t node, const uint8_t sid[16])
{
    for (uint32_t i = 0; i < ndev_timers; i++) {
        if (dev_timers[i].node == node && memcmp(dev_timers[i].store_id, sid, 16) == 0) {
            dev_timers[i] = dev_timers[--ndev_timers];
            return;
        }
    }
}

/* Track in-flight STORE_STATE OUT/DESTROYED proposals on the Raft leader so propose_disks never races a DOWN -> UP
 * proposal behind an operator `disk out` or timer-triggered OUT before it applies. */
struct disk_out_inflight {
    uint32_t node;
    uint8_t store_id[16];
    uint64_t term;
};
static struct disk_out_inflight *disk_out_inflight;
static uint32_t ndisk_out_inflight, cap_disk_out_inflight;
static uint64_t disk_out_inflight_term;

static void disk_propose_state_free(void)
{
    free(disk_sent);
    disk_sent = NULL;
    ndisk_sent = cap_disk_sent = disk_sent_rot = 0;
    disk_sent_term = 0;
    free(dev_timers);
    dev_timers = NULL;
    ndev_timers = cap_dev_timers = 0;
    dev_timers_term = 0;
    free(disk_out_inflight);
    disk_out_inflight = NULL;
    ndisk_out_inflight = cap_disk_out_inflight = 0;
    disk_out_inflight_term = 0;
}

void cl_disk_out_mark(uint32_t node, const uint8_t store_id[16])
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return;
    uint64_t term = raft_get_term(C.r);
    if (term != disk_out_inflight_term) {
        ndisk_out_inflight = 0;
        disk_out_inflight_term = term;
    }
    for (uint32_t i = 0; i < ndisk_out_inflight; i++) {
        if (disk_out_inflight[i].node == node && memcmp(disk_out_inflight[i].store_id, store_id, 16) == 0) {
            disk_out_inflight[i].term = term;
            return;
        }
    }
    if (ndisk_out_inflight == cap_disk_out_inflight) {
        uint32_t ncap = cap_disk_out_inflight ? cap_disk_out_inflight * 2 : 32;
        struct disk_out_inflight *nx = realloc(disk_out_inflight, (size_t)ncap * sizeof *nx);
        if (!nx)
            return;
        disk_out_inflight = nx;
        cap_disk_out_inflight = ncap;
    }
    struct disk_out_inflight *x = &disk_out_inflight[ndisk_out_inflight++];
    x->node = node;
    memcpy(x->store_id, store_id, 16);
    x->term = term;
}

static int disk_out_inflight_has(uint32_t node, const uint8_t store_id[16], uint64_t term)
{
    if (term != disk_out_inflight_term)
        return 0;
    for (uint32_t i = 0; i < ndisk_out_inflight; i++) {
        if (disk_out_inflight[i].node == node && disk_out_inflight[i].term == term &&
            memcmp(disk_out_inflight[i].store_id, store_id, 16) == 0)
            return 1;
    }
    return 0;
}

static void disk_out_inflight_clear(uint32_t node, const uint8_t store_id[16])
{
    for (uint32_t i = 0; i < ndisk_out_inflight; i++) {
        if (disk_out_inflight[i].node == node && memcmp(disk_out_inflight[i].store_id, store_id, 16) == 0) {
            disk_out_inflight[i] = disk_out_inflight[--ndisk_out_inflight];
            return;
        }
    }
}

static void propose_disks(uint64_t now)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return;
    uint64_t term = raft_get_term(C.r);
    if (term != disk_sent_term) {
        ndisk_sent = 0;
        disk_sent_term = term;
    } else if (ndisk_sent) {
        uint32_t dst = 0;
        for (uint32_t j = 0; j < ndisk_sent; j++)
            if (disk_sent[j].term == term && since(now, disk_sent[j].ns) < DISK_RETRY_NS)
                disk_sent[dst++] = disk_sent[j];
        ndisk_sent = dst;
    }
    if (term != dev_timers_term) {
        ndev_timers = 0;
        dev_timers_term = term;
    }
    int settled = leader_settled(now);
    uint64_t wall_ms = cl_wall_ms();
    struct pout_guard pg;
    memset(&pg, 0, sizeof pg);
    if (settled) {
        uint32_t gpct = C.sm.set.out_guard_pct ? C.sm.set.out_guard_pct : 25;
        uint32_t ghold = C.sm.set.out_guard_hold_s ? C.sm.set.out_guard_hold_s : 7200;
        pout_guard_eval(&C.sm, gpct, ghold, wall_ms, &pg);
    }
    int mut_nohold = 0, mut_damagenoout = 0;
#ifdef TSDB_TEST_HOOKS
    {
        int dm = disks_mutant_env();
        mut_nohold = (dm == DISKS_MUT_DEVOUTNOHOLD);
        mut_damagenoout = (dm == DISKS_MUT_DAMAGENOOUT);
    }
#endif
    struct sm_store_index sidx = {0};
    for (uint32_t i = 0; i < C.sm.nmembers && C.r && raft_get_role(C.r) == RAFT_LEADER && raft_get_term(C.r) == term;
         i++) {
        const struct meta_member *mb = &C.sm.members[i];
        uint32_t mb_id = mb->id;
        if (mb->state >= META_OUT)
            continue;
        if (!cl_heard_fresh(mb_id, now))
            continue;
        struct heard *h = heard_get(mb_id);
        const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
        if (!hd)
            continue;
        if (disk_sent_recent(mb_id, term, now))
            continue;

        struct meta_entry e;
        meta_entry_init(&e);
        uint32_t added = 0;
        uint8_t added_ids[META_DISKS_MAX][16];
        int post_fast = 0, post_hdd = 0, post_chunk = 0;
        for (uint32_t k = 0; k < mb->ndisks && k < META_DISKS_MAX; k++) {
            const struct meta_disk *d = &mb->disks[k];
            if (d->state != META_STORE_UP)
                continue;
            if (meta_disk_class_fast(d->disk_class))
                post_fast = 1;
            else if (d->disk_class == META_DISK_HDD)
                post_hdd = 1;
            if (d->uses & META_DISK_USE_CHUNK)
                post_chunk = 1;
        }

        for (uint32_t k = 0; k < hd->ndisks && mb->ndisks + added < META_DISKS_MAX; k++) {
            const struct hbs_disk_row *r = &hd->disks[k];
            if (r->state != META_STORE_UP || r->size_bytes == 0)
                continue;
            const struct meta_disk *owned_d = NULL;
            const struct meta_member *owner = sm_store_index_find(&sidx, &C.sm, r->store_id, &owned_d);
            if (owner) {
                /* R13 r13-adopt: allow proposing STORE_ADD to transfer an adopted non-DESTROYED disk from OLD to NEW
                 * once NODE_REPLACE(OLD, NEW) has committed (owner->replaced_by == mb->id). */
                if (owner->id == mb_id || owner->replaced_by != mb_id || owner->state == META_DESTROYED ||
                    (owned_d && owned_d->state == META_STORE_DESTROYED))
                    continue;
            }
            int dup = 0;
            for (uint32_t j = 0; j < added; j++) {
                if (memcmp(added_ids[j], r->store_id, 16) == 0) {
                    dup = 1;
                    break;
                }
            }
            if (dup)
                continue;
            struct meta_disk md = {0};
            memcpy(md.store_id, r->store_id, 16);
            md.disk_class = r->disk_class;
            md.uses = r->uses;
            md.state = META_STORE_UP;
            md.size_bytes = r->size_bytes;
            md.sync_us = r->sync_us;
            meta_op_store_add(&e, mb_id, &md);
            memcpy(added_ids[added++], r->store_id, 16);
            if (meta_disk_class_fast(md.disk_class))
                post_fast = 1;
            else if (md.disk_class == META_DISK_HDD)
                post_hdd = 1;
            if (md.uses & META_DISK_USE_CHUNK)
                post_chunk = 1;
        }

        /* R13 (r13-dev): per-device DOWN/UP/OUT state transitions mirroring R9 member timers. */
        uint8_t pend_clear[META_DISKS_MAX][16];
        uint32_t npend_clear = 0;
        uint8_t pend_out_mark[META_DISKS_MAX][16];
        uint32_t npend_out_mark = 0;

        uint64_t hold_until = mb->hold_until_ms;
        if (C.sm.prepared_node == mb->id && C.sm.prepared_until_ms > hold_until)
            hold_until = C.sm.prepared_until_ms;
        int held = (!mut_nohold && hold_until > wall_ms);
        for (uint32_t k = 0; k < mb->ndisks && k < META_DISKS_MAX; k++) {
            const struct meta_disk *d = &mb->disks[k];
            if (d->state == META_STORE_DESTROYED || d->state == META_STORE_OUT) {
                dev_timer_clear(mb->id, d->store_id);
                disk_out_inflight_clear(mb->id, d->store_id);
                continue;
            }
            const struct hbs_disk_row *r = NULL;
            for (uint32_t j = 0; j < hd->ndisks; j++) {
                if (memcmp(hd->disks[j].store_id, d->store_id, 16) == 0) {
                    r = &hd->disks[j];
                    break;
                }
            }
            int is_damaged = (!mut_damagenoout && r && (r->dev_flags & HBS_DISK_DF_DAMAGED)) ? 1 : 0;
            int is_failed = (r && (r->dev_flags & HBS_DISK_DF_FAILED)) ? 1 : 0;
            int rep_down = (r && r->state == META_STORE_DOWN) ? 1 : 0;
            int rep_up = (r && r->state == META_STORE_UP && !is_damaged) ? 1 : 0;

            if (d->state == META_STORE_UP) {
                if (is_damaged && settled && !held && !pg.holding) {
                    char hex[33];
                    cl_sid_hex(d->store_id, hex);
                    meta_op_store_state(&e, mb->id, d->store_id, META_STORE_DOWN);
                    meta_op_store_state(&e, mb->id, d->store_id, META_STORE_OUT);
                    if (npend_out_mark < META_DISKS_MAX)
                        memcpy(pend_out_mark[npend_out_mark++], d->store_id, 16);
                    if (npend_clear < META_DISKS_MAX)
                        memcpy(pend_clear[npend_clear++], d->store_id, 16);
                    say("proposes node %" PRIu32 " store %s OUT immediately (reason: scrub damage > scrub_out_count)",
                        mb->id, hex);
                } else if (rep_down || is_damaged) {
                    char hex[33];
                    cl_sid_hex(d->store_id, hex);
                    meta_op_store_state(&e, mb->id, d->store_id, META_STORE_DOWN);
                    (void)dev_timer_find_or_add(mb->id, d->store_id, now);
                    say("proposes node %" PRIu32 " store %s DOWN%s", mb->id, hex,
                        is_damaged ? " (scrub damaged)" : is_failed ? " (failed)" : "");
                } else {
                    dev_timer_clear(mb->id, d->store_id);
                }
            } else if (d->state == META_STORE_DOWN) {
                if (rep_up) {
                    if (!disk_out_inflight_has(mb->id, d->store_id, term)) {
                        char hex[33];
                        cl_sid_hex(d->store_id, hex);
                        meta_op_store_state(&e, mb->id, d->store_id, META_STORE_UP);
                        if (npend_clear < META_DISKS_MAX)
                            memcpy(pend_clear[npend_clear++], d->store_id, 16);
                        say("proposes node %" PRIu32 " store %s UP (returned before OUT)", mb->id, hex);
                    }
                } else if (settled) {
                    struct dev_timer *dt = dev_timer_find_or_add(mb->id, d->store_id, now);
                    uint32_t timeout_s = is_damaged ? 0u
                                         : is_failed ? (C.sm.set.failstop_out_s ? C.sm.set.failstop_out_s : 60u)
                                                     : (C.sm.set.rebuild_after_s ? C.sm.set.rebuild_after_s : 1800u);
                    int due = is_damaged || (dt && since(now, dt->down_since_ns) >= (uint64_t)timeout_s * 1000000000ull);
                    if (due) {
                        if (held) {
                            if (dt && (dt->hold_logged_ns == 0 || since(now, dt->hold_logged_ns) >= 30000ull * MS)) {
                                char hex[33];
                                cl_sid_hex(d->store_id, hex);
                                say("node %" PRIu32 " store %s: automatic OUT held by member hold (%" PRIu64 " s left)",
                                    mb->id, hex, (uint64_t)((hold_until - wall_ms) / 1000ull));
                                dt->hold_logged_ns = now;
                            }
                        } else if (!pg.holding) {
                            char hex[33];
                            cl_sid_hex(d->store_id, hex);
                            meta_op_store_state(&e, mb->id, d->store_id, META_STORE_OUT);
                            if (npend_out_mark < META_DISKS_MAX)
                                memcpy(pend_out_mark[npend_out_mark++], d->store_id, 16);
                            if (npend_clear < META_DISKS_MAX)
                                memcpy(pend_clear[npend_clear++], d->store_id, 16);
                            say("proposes node %" PRIu32 " store %s OUT (reason: %s)", mb->id, hex,
                                is_damaged ? "scrub damage" : is_failed ? "failstop" : "timeout");
                        }
                    }
                }
            }
        }

        if (hd->role <= META_ROLE_LAST && hd->role != mb->role) {
            uint32_t post_nd = mb->ndisks + added;
            uint8_t post_cap = META_CAP_NONE;
            if (post_fast || (C.sm.set.log_on_hdd && post_hdd))
                post_cap |= META_CAP_COMPUTE;
            if (post_chunk)
                post_cap |= META_CAP_STORAGE;
            int role_ok = (post_nd == 0) || (hd->role == META_ROLE_BOTH) ||
                          (hd->role == META_ROLE_COMPUTE && (post_cap & META_CAP_COMPUTE)) ||
                          (hd->role == META_ROLE_STORAGE && (post_cap & META_CAP_STORAGE));
            if (role_ok && hd->role == META_ROLE_STORAGE) {
                /* Do not demote a member to storage-only while it still holds log replicas: a storage node serves no
                 * client gateway or FWD links, which would strand any volume led there until moved off. */
                uint32_t fvol = 0;
                char fname[META_NAME_MAX] = "";
                uint32_t nrep = member_holds_log_replica(&C.sm, mb->id, &fvol, fname, sizeof fname);
                if (nrep > 0) {
                    role_ok = 0;
                    static uint64_t refuse_term;
                    static uint32_t refuse_id[64], nrefuse, refuse_rot;
                    static uint64_t refuse_ns[64];
                    if (refuse_term != term) {
                        refuse_term = term;
                        nrefuse = 0;
                        refuse_rot = 0;
                    }
                    uint64_t *rns = NULL;
                    for (uint32_t r = 0; r < nrefuse; r++)
                        if (refuse_id[r] == mb->id)
                            rns = &refuse_ns[r];
                    if (!rns) {
                        uint32_t idx = nrefuse < 64 ? nrefuse++ : (refuse_rot++ % 64);
                        refuse_id[idx] = mb->id;
                        refuse_ns[idx] = 0;
                        rns = &refuse_ns[idx];
                    }
                    if (!*rns || since(now, *rns) >= 30000ull * MS) {
                        *rns = now;
                        say("refuses role storage for node %" PRIu32 ": still holds %" PRIu32
                            " log replica%s (e.g. volume %" PRIu32
                            " '%s'; move off with 'tsdb cluster volume move --log' first)",
                            mb->id, nrep, nrep == 1 ? "" : "s", fvol, fname);
                    }
                }
            }
            if (role_ok)
                meta_op_member_role(&e, mb->id, hd->role);
        }

        if (e.nops > 0) {
            uint32_t nops = e.nops;
            if (propose(&e, 0, 0, 0) == ISO_OK) {
                for (uint32_t j = 0; j < npend_out_mark; j++)
                    cl_disk_out_mark(mb_id, pend_out_mark[j]);
                for (uint32_t j = 0; j < npend_clear; j++)
                    dev_timer_clear(mb_id, pend_clear[j]);
                disk_sent_set(mb_id, term, now);
                say("proposes %" PRIu32 " disk/role op(s) for node %" PRIu32, nops, mb_id);
            }
        } else {
            meta_entry_free(&e);
        }
    }
    sm_store_index_free(&sidx);
}

/* ISR changes (design-cluster.md 6.1, 8.1 step 5): the leader of a replicated volume reports the change its core asks
 * for in its heartbeats (HBS_ISR) until its record moves; the Raft leader proposes ISR_CHANGE with the request's own
 * basis (epoch, ISR version), so the apply refuses one that is no longer current (META_ERR_STALE), and with the
 * leader's commit point. Only the record's leader is listened to. A request is proposed again after ISR_RETRY_NS while
 * the record has not moved (a lost leadership or a full pipeline drops a proposal). */
#define ISR_RETRY_NS (1000 * MS)
struct isr_sent {
    struct cluster_isr_req q;
    uint64_t ns;
    int replayed;
};
static struct isr_sent isr_sent[CLUSTER_REPORT_ISR];
static uint32_t nisr_sent;

static void propose_isr_one(const struct cluster_isr_req *q, uint64_t epoch, uint64_t version)
{
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_isr_change_epoch(&e, q->volume, epoch, version, q->node, q->rid, q->nisr, q->commit, q->commit_epoch);
    if (propose(&e, 0, 0, 0) == ISO_OK)
        say("proposes volume %" PRIu32 " ISR of %" PRIu32 " members (epoch %" PRIu64 ", ISR version %" PRIu64
            ", commit point %" PRIu64 " of epoch %" PRIu64 ")", q->volume, q->nisr, epoch, version, q->commit,
            q->commit_epoch);
}

static int isr_same_members(const struct cluster_isr_req *a, const struct cluster_isr_req *b)
{
    if (a->nisr != b->nisr)
        return 0;
    for (uint32_t k = 0; k < a->nisr && k < META_REPLICAS_MAX; k++)
        if (a->node[k] != b->node[k] || a->rid[k] != b->rid[k])
            return 0;
    return 1;
}

static int cut_move(const struct meta_volume *v, const struct cluster_isr_req *q, uint64_t now);
static int heard_fresh(uint32_t id, uint64_t now);

/* 1 if a remote volume leader asking to shrink the ISR is actively alive right now (CR-D-32):
 *   - connected (CS_READY, not closed/dead), not fail-stopping, and heard within a tight heartbeat window (not
 *     node_timeout_ms, which is seconds longer than a crash/hold race);
 *   - when shrinking to a lone leader (< 2) while a dropped ISR member is still heard_fresh and cut_move did not
 *     already hold and confirm the leader past CUT_HOLD_NS, require one confirming heartbeat after first seeing the
 *     request on this (epoch, isr_version) so a leader that dies right after sending its shrink heartbeat (including
 *     without a TCP FIN) does not leave the volume leaderless (NO_OWNER) with healthy followers holding every write. */
static int leader_shrink_live(const struct meta_volume *v, const struct cluster_isr_req *q, const struct heard *h,
                              uint64_t now)
{
    if (v->leader == C.id || q->nisr >= v->nisr || cl_mutant() == CLM_DEADSHRINK || cl_mutant() == CLM_NOCUTHOLD)
        return 1;
    if (!h || h->failstop || !peer_conn_ready(v->leader))
        return 0;
    const struct meta_settings *s = settings();
    uint64_t hb_ns = s->heartbeat_ms ? (uint64_t)s->heartbeat_ms * MS : 200 * MS;
    uint64_t fresh_ns = 3 * hb_ns;
    uint64_t to_ns = (uint64_t)s->node_timeout_ms * MS;
    if (to_ns && fresh_ns > to_ns)
        fresh_ns = to_ns;
    uint64_t last = heard_at(h, now);
    if (!last || since(now, last) >= fresh_ns)
        return 0;
    if (q->nisr < 2) {
        int drop_alive = 0;
        for (uint32_t i = 0; i < v->nisr && !drop_alive; i++) {
            uint32_t m = v->isr[i], kept = 0;
            for (uint32_t k = 0; k < q->nisr && k < META_REPLICAS_MAX; k++)
                kept |= q->node[k] == m;
            if (m != v->leader && !kept && heard_fresh(m, now))
                drop_alive = 1;
        }
        if (drop_alive) {
            struct vstate *vs = vs_find(v->number);
            if (vs && !(vs->cut_confirmed && vs->cut_epoch == v->epoch && vs->cut_version == v->isr_version)) {
                if (!vs->shrink_held || vs->shrink_epoch != v->epoch || vs->shrink_version != v->isr_version) {
                    vs->shrink_held = 1;
                    vs->shrink_epoch = v->epoch;
                    vs->shrink_version = v->isr_version;
                    vs->shrink_hb_ns = h->ns;
                    return 0;
                }
                if (h->ns <= vs->shrink_hb_ns)
                    return 0;
            }
        }
    }
    return 1;
}

static void propose_isr(uint64_t now)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return;
    if (C.hold_isr && access(C.holdisrfile, F_OK) == 0)
        return; /* tests: a change the metadata group has not committed must hold the commit point back */
    static struct cluster_report own;
    int have_own = 0;
    for (uint32_t i = 0; i < C.sm.nvolumes; i++) {
        const struct meta_volume *v = &C.sm.volumes[i];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        const struct cluster_isr_req *qs = NULL;
        const struct heard *lh = NULL;
        uint32_t nq = 0;
        if (v->leader == C.id) {
            if (!have_own) {
                memset(&own, 0, sizeof own);
                if (g_reporter)
                    g_reporter(g_reporter_arg, &own);
                have_own = 1;
            }
            qs = own.isr;
            nq = own.nisr > CLUSTER_REPORT_ISR ? 0 : own.nisr;
        } else {
            lh = heard_get(v->leader);
            if (lh) {
                qs = lh->isr;
                nq = lh->nisr;
            }
        }
        for (uint32_t j = 0; j < nq; j++) {
            const struct cluster_isr_req *q = &qs[j];
            if (q->volume != v->number || q->nisr == 0 || q->nisr > META_REPLICAS_MAX)
                continue;
            int nocond = cl_mutant() == CLM_SHRINKNOCOND;
            if (!nocond && (q->epoch != v->epoch || q->isr_version != v->isr_version))
                continue; /* the leader has not seen the record move yet; its next heartbeat drops it */
            if (cut_move(v, q, now))
                continue; /* the leader is the one cut off: it steps aside rather than shrink the others out */
            if (!leader_shrink_live(v, q, lh, now))
                continue; /* CR-D-32: do not commit a shrink from a dead, disconnected, or unconfirmed leader */
            struct isr_sent *s = NULL;
            for (uint32_t k = 0; k < nisr_sent && !s; k++)
                if (isr_sent[k].q.volume == q->volume && isr_sent[k].q.epoch == q->epoch &&
                    isr_sent[k].q.isr_version == q->isr_version)
                    s = &isr_sent[k];
            /* the same members on the same basis: a resend only after ISR_RETRY_NS. The commit point is left out of
             * the comparison: during a grow under writes it moves at every heartbeat, and each move would otherwise
             * be a new proposal (refused as stale, but a Raft entry each; r3d-isr review L1) */
            if (s && isr_same_members(&s->q, q) && since(now, s->ns) < ISR_RETRY_NS)
                continue;
            if (!s) {
                if (nisr_sent == CLUSTER_REPORT_ISR)
                    nisr_sent = 0; /* a cache of what went out recently, nothing more: forgetting costs a resend */
                s = &isr_sent[nisr_sent++];
            }
            s->q = *q;
            s->ns = now;
            s->replayed = 0;
            propose_isr_one(q, nocond ? v->epoch : q->epoch, nocond ? v->isr_version : q->isr_version);
        }
    }
    /* tests (isr_replay=1): a late duplicate of a request whose record has moved on since */
    for (uint32_t k = 0; C.isr_replay && k < nisr_sent; k++) {
        struct isr_sent *s = &isr_sent[k];
        const struct meta_volume *v = NULL;
        for (uint32_t i = 0; i < C.sm.nvolumes && !v; i++)
            if (C.sm.volumes[i].number == s->q.volume)
                v = &C.sm.volumes[i];
        if (!v || s->replayed || v->isr_version < s->q.isr_version + 2)
            continue;
        s->replayed = 1;
        int nocond = cl_mutant() == CLM_SHRINKNOCOND;
        say("test: replays an ISR request of volume %" PRIu32 " on ISR version %" PRIu64, s->q.volume,
            s->q.isr_version);
        propose_isr_one(&s->q, nocond ? v->epoch : s->q.epoch, nocond ? v->isr_version : s->q.isr_version);
    }
}

/* ------------------------------------------------------------------ promotion (design-cluster.md 6.2, r3e-failover)
 *
 * The Raft leader keeps, in memory, one promotion per replicated volume whose leader is gone: the record leader DOWN
 * (UNHEARD: member_states proposes timeout-DOWN only after promote_safe_ns, but a heartbeat that comes in before that is
 * applied gets a new lease, from this Raft leader or from the one before it, so promo_step waits for promote_safe_ns
 * whatever the state says; test_cluster downlease, failgasp), its heartbeat
 * reporting the volume LOCAL_FAULT (FENCED, D13: the driver stopped it and the volume answers UNAVAILABLE, never a
 * read), or its RESIGN of the record's epoch (RESIGNED: a restarted leader never resumes, `led` in REPL). It sends
 * FENCE(v, e+1) to every ISR member (resent every PROMO_RESEND_NS until it answers; this server's own through the
 * handler), and
 * proposes VOLUME_LEADER on the basis (epoch, ISR version) once every member it hears has answered, or after
 * PROMO_WAIT_NS with one answer at least. A live old leader (RESIGNED) is not passed by until it answered (its core is
 * deposed by the fence) or its lease ran out (promote_safe_ns): until then on_hb grants it no lease. The promotion
 * goes once the record moves past its basis, or after PROMO_GIVEUP_NS with no grant proposed (a new one starts on the
 * record then). One whose grant is proposed goes only when that is applied, or with the Raft term: it may commit however
 * late. No answer at all: NO_OWNER, said once (`tsdb cluster volume force-leader`).
 *
 * A move (PLANNED, design-cluster.md 6.1): the leader asks for an ISR below 2 while a member it would drop is heard
 * here and its heartbeat says it cannot reach the leader on the data links (a cut, not a slow disk). The Raft leader
 * then holds the shrink and promotes as above, the old leader's own answer not a candidate (its tail past the replicas'
 * was never committed), and the old leader not passed by until it answered or its lease ran out. A move that finds no
 * candidate within PROMO_MOVE_NS gives up for that basis, and the shrink goes ahead; one a candidate answered waits for
 * the old leader's answer or the end of its lease, past PROMO_GIVEUP_NS if need be (on_hb grants it none meanwhile:
 * dropped and started again, the promotion would let it renew its lease in between and wait for that one, test_cluster
 * oneway). A member reports a peer
 * unreachable only after a second (cvol.c UNREACH_MS), about when its leader asks to drop it, so a shrink below 2 that
 * would drop a member heard here waits up to CUT_HOLD_NS for that report: a slow disk's shrink to one copy costs that. */
#define PROMO_RESEND_NS (100 * MS)
#define PROMO_MOVE_NS (2000 * MS)
#define CUT_HOLD_NS (2000 * MS)
#define PROMO_WAIT_NS (500 * MS)
/* A planned transfer wants every live ISR member to answer the fence so none is left `unanswered` (D14); under heavy
 * load or instrumentation a live replica's REPL sync can pass PROMO_WAIT_NS (500 ms). Still strictly below
 * PROMO_MOVE_NS so a silent bystander does not drop the transfer. */
#define PROMO_TRANSFER_WAIT_NS (1500 * MS)
#define PROMO_GIVEUP_NS (5000 * MS)
#define VMSG_Q 256

struct promo {
    uint32_t vol, old;
    uint64_t epoch, version;
    uint8_t reason;
    uint32_t target;  /* a planned transfer's (promo_start_target; 0: none): preferred if its end is >= min_end */
    uint64_t min_end; /* READY's end */
    uint32_t nfenced, fenced[META_REPLICAS_MAX];
    uint8_t replied[META_REPLICAS_MAX];
    struct meta_fence_reply reply[META_REPLICAS_MAX];
    uint64_t t0, sent_ns, proposed_ns; /* proposed_ns: when its grant was proposed, 0: not yet */
    raft_index index; /* the grant's place in the Raft log; 0: none, or the test hook hold_grant_ms has the grant */
    int said;
};

static pthread_mutex_t vmsg_mu = PTHREAD_MUTEX_INITIALIZER; /* the queue of cluster_vol_msg: any thread; a leaf */
static struct cluster_vmsg vmsg_q[VMSG_Q];
static unsigned vmsg_n;
static cluster_fence_fn g_fence_fn;
static void *g_fence_arg;
static cluster_volcmd_fn g_volcmd_fn;
static void *g_volcmd_arg;
static struct promo *g_promo; /* the cluster thread's */
static size_t g_npromo, g_promo_cap;
static unsigned g_nresign; /* RESIGNs noted in the per-volume state since the last duty round */

void cluster_set_volcmd_handler(cluster_volcmd_fn fn, void *arg)
{
    g_volcmd_fn = fn;
    g_volcmd_arg = arg;
}

void cluster_set_fence_handler(cluster_fence_fn fn, void *arg)
{
    g_fence_fn = fn;
    g_fence_arg = arg;
}

/* queued; the cluster thread sends it at the top of its next round (at most a poll timeout, 50 ms, later): the reply
 * of a fence is not on any write's path */
void cluster_vol_msg(const struct cluster_vmsg *m)
{
    pthread_mutex_lock(&vmsg_mu);
    if (vmsg_n < VMSG_Q)
        vmsg_q[vmsg_n++] = *m; /* full: dropped, the proposer resends its fence and the core its RESIGN */
    pthread_mutex_unlock(&vmsg_mu);
}

static struct promo *promo_find(uint32_t vol)
{
    struct vstate *vs = vs_find(vol);
    if (vs && vs->promo && vs->promo <= g_npromo && g_promo[vs->promo - 1].vol == vol)
        return &g_promo[vs->promo - 1];
    for (size_t i = 0; i < g_npromo; i++) /* the hint is set where a promotion starts or moves; this is a belt */
        if (g_promo[i].vol == vol) {
            if (vs)
                vs->promo = (uint32_t)i + 1;
            return &g_promo[i];
        }
    return NULL;
}

static void volmsg_in(uint32_t from, const struct cluster_vmsg *m)
{
    if (m->kind == CL_VMSG_SH_ACK_DIV) {
        if (g_sh_ack_div_fn)
            g_sh_ack_div_fn(m->volume);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return;
    if (m->kind == CL_VMSG_READY) {
        if (!cl_lose_ready())
            ctr_ready(from, m);
        return;
    }
    if (m->kind == CL_VMSG_BACKUP_PIN || m->kind == CL_VMSG_BACKUP_RESULT) {
        cbackup_on_vmsg(from, m);
        return;
    }
    if (m->kind == CL_VMSG_RESTORE_DONE) {
        restore_on_vmsg(from, m);
        return;
    }
    if (m->kind >= CL_VMSG_SH_SELF && m->kind <= CL_VMSG_SH_DROP) {
        if (!cl_leading() || C.sm.mode != META_MODE_SHARED)
            return;
        const struct meta_volume *v = meta_volume(&C.sm, m->volume);
        if (!v || v->kind != META_VOL_SHARED)
            return;
        struct meta_entry e;
        meta_entry_init(&e);
        if (m->kind == CL_VMSG_SH_SELF) {
            if (v->leader == from && v->epoch + 1 == m->epoch)
                meta_op_volume_self(&e, m->volume, from, m->epoch);
        } else if (m->kind == CL_VMSG_SH_CLAIM_REFUSED) {
            if (v->epoch == m->epoch && m->last_epoch > v->highest_seen)
                meta_op_claim_refused(&e, m->volume, m->epoch, m->last_epoch);
        } else if (m->kind == CL_VMSG_SH_CLAIM_FAILED) {
            if (v->epoch == m->epoch)
                meta_op_claim_failed(&e, m->volume, m->epoch, (uint8_t)m->rid);
        } else if (m->kind == CL_VMSG_SH_RESERVE) {
            if (v->leader == from && v->epoch == m->epoch)
                meta_op_volume_reserve(&e, m->volume, m->epoch, (uint32_t)m->durable, (uint32_t)m->last_epoch, &v->pos);
        } else if (m->kind == CL_VMSG_SH_DROP) {
            if (v->leader == from && v->epoch == m->epoch)
                meta_op_volume_drop(&e, m->volume, m->epoch, m->durable, (int64_t)m->last_epoch);
        }
        if (e.nops > 0)
            (void)propose(&e, 0, 0, 0);
        else
            meta_entry_free(&e);
        return;
    }
    if (m->kind == CL_VMSG_RESIGN) {
        const struct meta_volume *v = meta_volume(&C.sm, m->volume);
        struct vstate *vs = v && v->leader == from && v->epoch == m->epoch ? vs_find(m->volume) : NULL;
        if (vs) { /* only the record's leader resigns its epoch; promote_duty checks again */
            vs->resigned = 1, vs->resign_from = from, vs->resign_epoch = m->epoch;
            g_nresign++;
        }
        return;
    }
    struct promo *p = promo_find(m->volume);
    /* only an answer to this promotion's fence: a late one to an earlier fence (the old leader's, from when it was
     * promoted) says nothing of whether it stopped at this epoch */
    if (!p || m->kind != CL_VMSG_FENCE_REPLY || (m->epoch != p->epoch + 1 && cl_mutant() != CLM_ANYEPOCH))
        return;
    for (uint32_t i = 0; i < p->nfenced; i++)
        if (p->fenced[i] == from && !p->replied[i]) {
            p->replied[i] = 1;
            p->reply[i] = (struct meta_fence_reply){from, m->rid, m->durable, m->last_epoch};
        }
}

static void vmsg_send(const struct cluster_vmsg *m, uint32_t to)
{
    if (to == C.id) {
        volmsg_in(C.id, m);
        return;
    }
    struct conn *c = conn_to(to);
    if (!c)
        return;
    frame_begin(&C.fb, F_VOLMSG);
    put8(&C.fb, m->kind);
    put32(&C.fb, m->volume);
    put64(&C.fb, m->epoch);
    put64(&C.fb, m->durable);
    put64(&C.fb, m->last_epoch);
    put64(&C.fb, m->rid);
    put64(&C.fb, m->start);
    frame_end(&C.fb);
    conn_send(c, 0);
}

static void vmsg_flush(void)
{
    struct cluster_vmsg q[VMSG_Q];
    static struct cluster_vmsg held[8]; /* tests (hold_reply_file=1), with `to` resolved */
    static unsigned nheld;
    pthread_mutex_lock(&vmsg_mu);
    unsigned n = vmsg_n;
    memcpy(q, vmsg_q, n * sizeof q[0]);
    vmsg_n = 0;
    pthread_mutex_unlock(&vmsg_mu);
    int hold = C.hold_reply && access(C.holdreplyfile, F_OK) == 0;
    for (unsigned i = 0; i < n; i++) {
        uint32_t to = q[i].to ? q[i].to : C.r ? raft_get_leader(C.r) : C.hint_leader;
        if (hold && q[i].kind == CL_VMSG_FENCE_REPLY && nheld < sizeof held / sizeof held[0]) {
            held[nheld] = q[i];
            held[nheld++].to = to;
            say("test: keeps a copy of its answer to fence %" PRIu64 " of volume %" PRIu32, q[i].epoch, q[i].volume);
        }
        vmsg_send(&q[i], to);
    }
    if (C.hold_reply && access(C.replayreplyfile, F_OK) == 0)
        for (unsigned i = 0; i < nheld; i++)
            vmsg_send(&held[i], held[i].to);
}

static void on_volmsg(struct conn *c, struct rd *r)
{
    struct cluster_vmsg m = {.kind = get8(r), .volume = get32(r)};
    m.epoch = get64(r);
    m.durable = get64(r);
    m.last_epoch = get64(r);
    m.rid = get64(r);
    m.start = get64(r);
    if (r->bad) {
        c->dead = 1;
        return;
    }
    volmsg_in(c->id, &m);
}

static void on_volcmd(struct conn *c, struct rd *r)
{
    struct cluster_volcmd m = {0}; /* one read per statement: an initializer list's order of evaluation is unspecified */
    m.kind = get8(r);
    m.volume = get32(r);
    m.epoch = get64(r);
    m.node = get32(r);
    m.arg = get64(r);
    if (m.kind == CL_VOLCMD_BACKUP)
        getstr(r, m.dir, sizeof m.dir);
    if (m.kind == CL_VOLCMD_RESTORE) {
        getn(r, m.restore_uuid, 16);
        getstr(r, m.restore_dir, sizeof m.restore_dir);
    }
    if (r->bad || r->off != r->len) {
        c->dead = 1;
        return;
    }
    if (g_volcmd_fn)
        g_volcmd_fn(g_volcmd_arg, &m, c->id);
}

int cl_volcmd_send(uint32_t node, const struct cluster_volcmd *m)
{
    if (node == C.id) {
        if (g_volcmd_fn)
            g_volcmd_fn(g_volcmd_arg, m, C.id);
        return 0;
    }
    struct conn *c = conn_to(node);
    if (!c)
        return -1;
    frame_begin(&C.fb, F_VOLCMD);
    put8(&C.fb, m->kind);
    put32(&C.fb, m->volume);
    put64(&C.fb, m->epoch);
    put32(&C.fb, m->node);
    put64(&C.fb, m->arg);
    if (m->kind == CL_VOLCMD_BACKUP)
        putstr(&C.fb, m->dir);
    if (m->kind == CL_VOLCMD_RESTORE) {
        put(&C.fb, m->restore_uuid, 16);
        putstr(&C.fb, m->restore_dir);
    }
    frame_end(&C.fb);
    conn_send(c, 0);
    return 0;
}

/* TSDB_CLUSTER_TEST volcmd_file=1 (C.volcmd_file): duplicates are harmless (the stubs say each kind once), so a file
 * with a member not connected yet is sent again whole next round */
static void volcmd_file_send(void)
{
    FILE *f = fopen(C.volcmdfile, "r");
    if (!f)
        return;
    unsigned to, kind, vol, node;
    unsigned long long epoch, arg;
    int all = 1;
    while (fscanf(f, "%u %u %u %llu %u %llu", &to, &kind, &vol, &epoch, &node, &arg) == 6) {
        struct cluster_volcmd m = {.kind = (uint8_t)kind, .volume = vol, .epoch = epoch, .node = node, .arg = arg};
        if (cl_volcmd_send(to, &m) != 0)
            all = 0;
    }
    fclose(f);
    if (all)
        unlink(C.volcmdfile);
}

static void on_fence(struct conn *c, struct rd *r)
{
    uint32_t vol = get32(r);
    uint64_t fence = get64(r);
    if (r->bad) {
        c->dead = 1;
        return;
    }
    if (C.drop_fence && access(C.dropfencefile, F_OK) == 0)
        return;
    if (atomic_load_explicit(&g_hb_failstop, memory_order_relaxed))
        return; /* fail-stopping server is exiting and must not write a fence to disk */
#ifdef TSDB_TEST_HOOKS
    if (C.hb_failstop_file && exists(C.hbfailstopfile))
        return;
#endif
    if (g_fence_fn)
        g_fence_fn(g_fence_arg, vol, fence, c->id);
}

static int promo_candidate(const struct promo *p);

/* 1: the old leader of a promotion for a failed copy (META_GR_FENCED) says now that it leads the volume. It was elected
 * and failed before it led, which its REPL knows, so a restart, or a disk that came back, lets it lead the same epoch
 * (Specular's D-46, test_cluster faultback). A failed copy answers no reads, so the promotion waits for no lease of its;
 * this one answers them, under the leases it has been given since it said so. (Its report names every volume it holds.) */
static int promo_leads_again(const struct promo *p)
{
    const struct heard *h = heard_get(p->old);
    if (!h || cl_mutant() == CLM_FAULTLEASE)
        return 0;
    for (uint32_t i = 0; i < h->nvols; i++)
        if (h->vols[i].v.volume == p->vol)
            return h->vols[i].v.role == CL_ROLE_OWNER && h->vols[i].v.health != CL_HEALTH_LOCAL_FAULT;
    return 0;
}

/* 1: the promotion need not wait for the end of the old leader's read lease, for its copy has failed and answers no
 * reads. That is so while no lease covers the volume there: one does from the first heartbeat on that said the server
 * leads it again and was given a lease (cluster_lease_covers). This Raft leader knows the heartbeats that it answered
 * itself (promo_leads_again). Of those that an earlier one answered it may know nothing, whatever it last heard and
 * whenever: the link to it may be broken, or slower than the one to its predecessor (test_cluster faultraft). So the
 * leases of its predecessors have to be over first, one lease into its leadership, as for a server it takes for down. */
static int promo_fault_passes(const struct promo *p, uint64_t now)
{
    const struct meta_settings *s = settings();
    return p->reason == META_GR_FENCED && !promo_leads_again(p) &&
           (now >= cluster_lease_safe(C.leader_since, s->lease_ms, s->drift_ppm) || cl_mutant() == CLM_FAULTEARLY);
}

/* on_hb, and heartbeat for this server: no lease for `node` while a promotion away from it waits for its answer, nor
 * while it reports itself the writer (OWNER) of a replicated volume whose record names another leader (stale reads,
 * r3e-leases F5): its driver reports OWNER only while its core leads (repld_leading), so a deposed writer that has not
 * yet heard of its fence, or a Raft leader elected after the promotion with no promotion state of its own, still gives
 * it no lease.
 * The lease is one for the whole server, so the first case holds it back only once another member answered the fence:
 * then the promotion waits for the end of that lease and takes the volume away. With nobody to promote it would go on
 * for as long as `node` does not answer, which one that has not opened the volume yet cannot, and all that time `node`
 * would serve none of the volumes that it does have open, nor could another server take them, for it is up and leads
 * them (Specular's D-34, test_cluster openlease). The promotion never relies on this: it looks at the last lease that
 * was given (promote_safe_ns), and one more before the first answer only makes it wait that much longer. */
static int promo_holds_lease(uint32_t node)
{
    const struct heard *h = heard_get(node);
    for (uint32_t i = 0; h && i < h->nvols; i++) {
        const struct cluster_vol_report *r = &h->vols[i].v;
        const struct meta_volume *v = r->role == CL_ROLE_OWNER ? meta_volume(&C.sm, r->volume) : NULL;
        if (v && v->kind == META_VOL_REPLICATED && v->leader != node && cl_mutant() != CLM_LEASESTALE &&
            !(node == C.id && cl_mutant() == CLM_OWNSTALE))
            return 1;
    }
    for (size_t i = 0; i < g_npromo && cl_mutant() != CLM_FENCELEASE; i++) {
        const struct promo *p = &g_promo[i];
        if (p->old != node || (p->reason == META_GR_FENCED && !promo_leads_again(p)) ||
            (node == C.id && cl_mutant() == CLM_OWNFENCE))
            continue;
        if (!promo_candidate(p) && cl_mutant() != CLM_LEASENOCAND)
            continue;
        for (uint32_t k = 0; k < p->nfenced; k++)
            if (p->fenced[k] == node && !p->replied[k])
                return 1;
    }
    return 0;
}

void promo_start_target(const struct meta_volume *v, uint8_t reason, uint32_t target, uint64_t min_end, uint64_t now)
{
    if (v->epoch + 1 >= META_EPOCH_LIMIT) {
        static uint32_t said = UINT32_MAX;
        if (said != v->number)
            say("volume %" PRIu32 ": cannot promote past epoch %" PRIu64 " (the limit is %llu)", v->number, v->epoch,
                (unsigned long long)META_EPOCH_LIMIT);
        said = v->number;
        return;
    }
    if (g_npromo == g_promo_cap) {
        g_promo_cap = g_promo_cap ? 2 * g_promo_cap : 8;
        g_promo = realloc(g_promo, g_promo_cap * sizeof *g_promo);
        if (!g_promo)
            oom();
    }
    struct promo *p = &g_promo[g_npromo++];
    memset(p, 0, sizeof *p);
    struct vstate *vs = vs_find(v->number);
    if (vs)
        vs->promo = (uint32_t)g_npromo;
    p->vol = v->number;
    p->old = v->leader;
    p->epoch = v->epoch;
    p->version = v->isr_version;
    p->reason = reason;
    p->target = target;
    p->min_end = min_end;
    p->t0 = now;
    for (uint32_t i = 0; i < v->nisr && i < META_REPLICAS_MAX; i++)
        p->fenced[p->nfenced++] = v->isr[i];
    say("volume %" PRIu32 ": leader %" PRIu32 " at epoch %" PRIu64 " is gone (reason %u); fences %" PRIu32
        " ISR members for epoch %" PRIu64, v->number, v->leader, v->epoch, (unsigned)reason, p->nfenced, v->epoch + 1);
}

static void promo_start(const struct meta_volume *v, uint8_t reason, uint64_t now)
{
    promo_start_target(v, reason, 0, 0, now);
}

static int heard_fresh(uint32_t id, uint64_t now)
{
    if (id == C.id)
        return 1;
    uint64_t last = heard_ns(id, now);
    return last && since(now, last) < (uint64_t)settings()->node_timeout_ms * MS;
}

static struct {
    struct meta_grant g;
    uint64_t due_ns; /* 0: none held */
} g_held;

/* its place in the Raft log, or 0: the core did not take it (it is handing its leadership over, a full log), so there is
 * nothing in the log that could still commit */
static raft_index grant_propose(const struct meta_grant *g, uint64_t took_ns)
{
    struct meta_entry e;
    raft_index at = 0;
    meta_entry_init(&e);
    meta_op_volume_leader(&e, g);
    if (propose_ex(&e, 0, 0, 0, 0, &at) == ISO_OK)
        say("proposes volume %" PRIu32 " leader %" PRIu32 " at epoch %" PRIu64 " (%" PRIu32 " of %" PRIu32
            " fenced members answered, %" PRIu64 " ms)", g->number, g->leader, g->new_epoch, g->nreplies, g->nfenced,
            (uint64_t)(took_ns / MS));
    return at;
}

/* FENCE to every ISR member that has not answered. Once the grant is proposed only the old leader's answer matters: it
 * gets no lease, for any of its volumes, until it has answered or the grant is applied. */
static void promo_fence(struct promo *p, uint64_t now)
{
    if (p->sent_ns && since(now, p->sent_ns) < PROMO_RESEND_NS)
        return;
    p->sent_ns = now;
    for (uint32_t i = 0; i < p->nfenced; i++) {
        if (p->replied[i] || (p->proposed_ns && p->fenced[i] != p->old))
            continue;
        if (p->fenced[i] == C.id) {
            if (g_fence_fn && !(C.drop_fence && access(C.dropfencefile, F_OK) == 0)) /* the test hook, as on_fence */
                g_fence_fn(g_fence_arg, p->vol, p->epoch + 1, C.id);
            continue;
        }
        struct conn *c = conn_to(p->fenced[i]);
        if (!c)
            continue;
        frame_begin(&C.fb, F_FENCE);
        put32(&C.fb, p->vol);
        put64(&C.fb, p->epoch + 1);
        frame_end(&C.fb);
        conn_send(c, 0);
    }
}

/* Routable candidate check shared by both promo_step loops: matches cluster_copy_vol_owner and no_owner. */
static int promo_routable(const struct meta_member *rm, int allow_out)
{
    return rm && (rm->state == META_UP || rm->state == META_DRAINING || (allow_out && rm->state == META_OUT));
}

/* 1: proposed (or nothing to do any more) */
static int promo_step(struct promo *p, const struct meta_volume *v, uint64_t now)
{
    promo_fence(p, now);
    if (p->proposed_ns)
        return 0;
    uint32_t nrep = 0, waiting = 0, old_ok = promo_fault_passes(p, now);
    for (uint32_t i = 0; i < p->nfenced; i++) {
        if (p->replied[i])
            nrep++;
        else if (heard_fresh(p->fenced[i], now))
            waiting++;
        if (p->fenced[i] == p->old && p->replied[i])
            old_ok = 1;
    }
    const struct meta_member *om = meta_member(&C.sm, p->old);
    /* DOWN is no proof that its lease is over: it may have been heard, and given one, after DOWN was proposed (Specular's
     * D-13), and a fail-stop's last beat says DOWN at once */
    int down_pass = om && om->state == META_DOWN &&
                    (cl_mutant() == CLM_DOWNPASS ||
                     (cl_mutant() == CLM_FAILSTOPPROMO && om->down_reason == META_DOWN_FAILSTOP));
    if (!old_ok && (!om || om->state == META_DESTROYED || down_pass || now >= promote_safe_ns(p->old) ||
                    cl_mutant() == CLM_OLDPASS))
        old_ok = 1;
    if (!nrep) {
        if (!p->said && since(now, p->t0) >= PROMO_WAIT_NS && p->reason != META_GR_PLANNED) {
            p->said = 1;
            say("volume %" PRIu32 ": NO_OWNER: no ISR member answers the fence for epoch %" PRIu64
                " (tsdb cluster volume force-leader %" PRIu32 " NODE)", p->vol, p->epoch + 1, p->vol);
        }
        return 0;
    }
    uint64_t wait_ns = p->target ? PROMO_TRANSFER_WAIT_NS : PROMO_WAIT_NS;
    if ((waiting && since(now, p->t0) < wait_ns) || !old_ok)
        return 0;
    struct meta_grant g;
    memset(&g, 0, sizeof g);
    g.number = p->vol;
    g.epoch = p->epoch;
    g.new_epoch = p->epoch + 1;
    g.isr_version = p->version;
    g.reason = p->reason;
    g.nfenced = p->nfenced;
    memcpy(g.fenced, p->fenced, sizeof g.fenced);
    uint64_t best = 0;
    g.target = p->target;
    g.min_end = p->min_end;
    /* not the failed or the cut-off one; a planned transfer (target) passes every reply, the drained old leader's
     * included, so that no member is left `unanswered` (ctr_reply_passes, D14). For an unheard leader
     * (META_GR_UNHEARD), exclude p->old while it is still unheard (!heard_fresh) so a leader whose heartbeats are cut
     * while its data/peer links stay up cannot answer F_FENCE with the highest durable end and be re-elected without
     * a lease (nor spin epochs if no other ISR member answered); once p->old is heard_fresh again (e.g. a restarted
     * sole-ISR leader), it becomes eligible immediately without waiting for DEPOSED_HOLD_NS. When any eligible
     * replying member is routable and heard (META_UP or META_DRAINING, and heard_fresh; matching
     * cluster_copy_vol_owner and no_owner, which refuse to route clients to DOWN/OUT/DESTROYED leaders), exclude
     * candidates that are not. For an OUT/DESTROYED leader under other reasons (e.g. RESIGNED), prefer another ISR
     * member if one replied, else fall back so a sole-ISR volume never wedges. */
    int other_replied = 0, live_replied = 0;
    int skip_unheard = cl_mutant() != CLM_UNHEARDOLD;
    int allow_out_live = cl_mutant() == CLM_PROMOOUTPICK;
    int skip_unheard_old = p->reason == META_GR_UNHEARD && skip_unheard && !heard_fresh(p->old, now);
    for (uint32_t i = 0; i < p->nfenced; i++)
        if (p->replied[i] && p->fenced[i] != p->old)
            other_replied = 1;
    if (!p->target && skip_unheard) {
        for (uint32_t i = 0; i < p->nfenced; i++) {
            if (!p->replied[i])
                continue;
            int excl_old = (p->reason == META_GR_FENCED || p->reason == META_GR_PLANNED || skip_unheard_old ||
                            (om && om->state >= META_OUT && other_replied)) &&
                           p->fenced[i] == p->old;
            const struct meta_member *rm = meta_member(&C.sm, p->fenced[i]);
            int rid_ok = 0;
            for (uint32_t k = 0; k < v->nrep; k++)
                if (v->rep[k].node == p->fenced[i] && p->reply[i].rid == v->rep[k].rid &&
                    meta_volume_in_isr(v, p->fenced[i])) {
                    rid_ok = 1;
                    break;
                }
            if (!excl_old && rid_ok && promo_routable(rm, allow_out_live) && heard_fresh(p->fenced[i], now))
                live_replied = 1;
        }
    }
    for (uint32_t i = 0; i < p->nfenced; i++) {
        if (!p->replied[i])
            continue;
        int pass;
        if (p->target) {
            pass = ctr_reply_passes(p->target, p->fenced[i]);
        } else {
            int excl_old = (p->reason == META_GR_FENCED || p->reason == META_GR_PLANNED || skip_unheard_old ||
                            (om && om->state >= META_OUT && other_replied)) &&
                           p->fenced[i] == p->old;
            const struct meta_member *rm = meta_member(&C.sm, p->fenced[i]);
            int live = promo_routable(rm, allow_out_live) && heard_fresh(p->fenced[i], now);
            pass = !excl_old && (!live_replied || live);
        }
        if (pass) {
            g.reply[g.nreplies++] = p->reply[i];
            if (p->reply[i].durable > best)
                best = p->reply[i].durable;
        }
    }
    int rc = meta_promote_pick(v, &g, &g.leader);
    if (rc != META_OK) {
        if (!p->said)
            say("volume %" PRIu32 ": no candidate among %" PRIu32 " fence answers (%d)", p->vol, g.nreplies, rc);
        p->said = 1;
        return 0;
    }
    uint64_t best_epoch = 0;
    for (uint32_t i = 0; i < g.nreplies; i++)
        if (g.reply[i].node == g.leader) {
            best = g.reply[i].durable;
            best_epoch = g.reply[i].last_epoch;
        }
    /* the first position the new leader writes (its EPOCH marker) is past its durable end; recorded, not a condition */
    uint64_t last = v->nhist ? v->hist[v->nhist - 1].start : 0;
    g.start = best + 1 > last + 1 ? best + 1 : last + 1;
    p->proposed_ns = now;
    if (C.hold_grant_ms && g.target && !g_held.due_ns) { /* the test hook: proposed by promote_duty later */
        g_held.g = g;
        g_held.due_ns = now + C.hold_grant_ms * MS;
        say("test: holds the grant of volume %" PRIu32 " to node %" PRIu32 " for %llu ms", p->vol, g.leader,
            C.hold_grant_ms);
    } else if (!(p->index = grant_propose(&g, since(now, p->t0)))) {
        p->proposed_ns = 0; /* no proposal: tried again at the next round */
        return 0;
    }
    struct vstate *fs = vs_find(p->vol);
    const struct meta_member *gm = meta_member(&C.sm, g.leader);
    if (fs)
        fs->down_epoch = gm && gm->state == META_DOWN ? g.new_epoch : 0; /* down_elected */
    if (fs && fs->forced && fs->forced_node == g.leader && fs->forced_epoch == p->epoch) {
        uint64_t want_epoch = v->isr_commit ? (v->isr_commit_epoch ? v->isr_commit_epoch : v->epoch) : 0;
        int holds = cl_mutant() == CLM_FORCEEPOCH ? best >= v->isr_commit
                                                  : repl_log_as_new(best_epoch, best, want_epoch, v->isr_commit);
        say("volume %" PRIu32 ": forced leader %" PRIu32 " ends at %" PRIu64 " (epoch %" PRIu64
            "), the last shrink's commit point is %" PRIu64 " (epoch %" PRIu64 "): %s",
            p->vol, g.leader, best, best_epoch, v->isr_commit, want_epoch,
            holds ? "it holds every write acknowledged before that shrink"
                  : "writes acknowledged before that shrink are lost");
    }
    return 1;
}

/* a member other than the old leader answered the fence: the promotion has someone to name and may be waiting only for
 * the old leader's answer or the end of its lease */
static int promo_candidate(const struct promo *p)
{
    for (uint32_t i = 0; i < p->nfenced; i++)
        if (p->replied[i] && p->fenced[i] != p->old)
            return 1;
    return 0;
}

/* 1: v's leader says now that its copy of v has failed. The promotion that follows need not wait for the end of its read
 * lease (promo_fault_passes: a failed copy answers no reads), so the report must be about the leadership that is taken from
 * it. The last heartbeat of a server stays here for as long as this one runs, also from an earlier time as the Raft
 * leader: since then the copy may have been made again and have been elected once more, with a lease that another Raft
 * leader gave it. Such a report is of an older epoch than the record's, or of a server that is not heard any more, which
 * is a case for the end of its lease (META_GR_UNHEARD). Specular's D-14, test_cluster oldfault, mutant oldfault. */
static int vol_reports_fault(const struct meta_volume *v, uint64_t now)
{
    const int any = cl_mutant() == CLM_OLDFAULT;
    const struct heard *h = any || heard_fresh(v->leader, now) ? heard_get(v->leader) : NULL;
    for (uint32_t j = 0; h && j < h->nvols; j++)
        if (h->vols[j].v.volume == v->number && h->vols[j].v.health == CL_HEALTH_LOCAL_FAULT &&
            (any || h->vols[j].v.epoch >= v->epoch))
            return 1;
    return 0;
}

/* 1: the shrink q is held for a move of the leadership (see the head of this section).
 * Only moves when at least two other live ISR members are being dropped (v->nisr >= 3 and alive >= 2), so the
 * destination can form a 2+ member ISR; on a 2-replica volume (e.g. ec=K+1) a broken link leaves only one
 * reachable replica either way, and moving leadership ping-pongs indefinitely. */
static int cut_move(const struct meta_volume *v, const struct cluster_isr_req *q, uint64_t now)
{
    if (q->nisr >= 2 || v->nisr < 2 || v->nrep < 3 || !v->leader || cl_mutant() == CLM_CUTSHRINKS)
        return 0;
    if (promo_find(v->number))
        return 1;
    struct vstate *vs = vs_find(v->number);
    if (!vs)
        return 0;
    if (vs->cut_failed && vs->fail_epoch == v->epoch && vs->fail_version == v->isr_version)
        return 0;
    /* Moving leadership only pays off if at least two non-leader full replicas are up and heard
     * (so they can form a 2-member ISR without the cut leader). A 2-replica volume (e.g. ec=K+1,
     * min_isr=1) or a 3-replica volume with one replica down would only ping-pong leadership. */
    uint32_t other_alive = 0;
    for (uint32_t i = 0; i < v->nrep; i++)
        if (v->rep[i].node != v->leader && !v->rep[i].learner && heard_fresh(v->rep[i].node, now))
            other_alive++;
    if (other_alive < 2) {
        vs->cut_confirmed = 0;
        return 0;
    }
    if (!vs->cut_held || vs->cut_epoch != v->epoch || vs->cut_version != v->isr_version)
        vs->cut_held = 1, vs->cut_confirmed = 0, vs->cut_epoch = v->epoch, vs->cut_version = v->isr_version,
        vs->cut_ns = now;
    uint64_t held_ns = vs->cut_ns;
    static struct cluster_report own;
    int cut = 0, alive = 0;
    for (uint32_t i = 0; i < v->nisr; i++) {
        uint32_t m = v->isr[i], kept = 0;
        for (uint32_t k = 0; k < q->nisr && k < META_REPLICAS_MAX; k++)
            kept |= q->node[k] == m;
        if (m == v->leader || kept || !heard_fresh(m, now))
            continue;
        alive++;
        if (cut)
            continue;
        const struct cluster_unreach *u = NULL;
        uint32_t nu = 0;
        if (m == C.id) {
            memset(&own, 0, sizeof own);
            if (g_reporter)
                g_reporter(g_reporter_arg, &own);
            u = own.unreach;
            nu = own.nunreach > CLUSTER_REPORT_UNREACH ? 0 : own.nunreach;
        } else {
            const struct heard *h = heard_get(m);
            if (h) {
                u = h->unreach;
                nu = h->nunreach;
            }
        }
        for (uint32_t k = 0; k < nu; k++)
            cut |= u[k].node == v->leader;
    }
    if (!alive) {
        vs->cut_confirmed = 0;
        return 0;
    }
    if (!cut) { /* a member heard here but not (yet) saying it lost the leader: its report is at most a second late */
        if (cl_mutant() == CLM_NOCUTHOLD)
            return 0;
        if (since(now, held_ns) < CUT_HOLD_NS)
            return 1;
        /* CR-D-32: never let the hold expire into a shrink to {leader} if the leader died during the hold (its
         * followers report it unreachable ~1 s + hb later). Require a fresh heartbeat received at or after the hold
         * ended and an active connection; while absent, keep holding so the followers' cut report or node_timeout
         * promotes a healthy follower instead of stranding the volume in NO_OWNER. */
        if (v->leader != C.id && cl_mutant() != CLM_DEADSHRINK) {
            const struct heard *lh = heard_get(v->leader);
            if (!lh || lh->failstop || !peer_conn_ready(v->leader) || lh->ns < held_ns + CUT_HOLD_NS)
                return 1;
        }
        vs->cut_confirmed = 1;
        return 0;
    }
    promo_start(v, META_GR_PLANNED, now);
    return promo_find(v->number) != NULL;
}

/* The record's leader is up and heard, but its driver does not lead: it answered the fence of a promotion that was then
 * given up (a PLANNED move whose candidates never answered: cut_move's "no replica to move", or a promotion lost with
 * the Raft leader that ran it). Its core holds the higher fence and waits for a record past it that nobody proposes,
 * and the volume has no writer for good (jepsen-cluster meta,classes kill, 2026-11-19: ISR version 158 to the end).
 * Once that has lasted DEPOSED_HOLD_NS with no promotion under way it counts as a resignation: the group fences
 * again and may pick the old leader itself at a new epoch. A restarted leader's own RESIGN takes far less. A leader that
 * reports PROMOTING to the record's epoch is not deposed however long its promotion takes (shipping the log, the EPOCH
 * marker's commit, a reopen of seconds on a large volume or a loaded host: review F3, test_cluster promoteslow).
 * A leader that is heard and does not name the volume at all does not lead it either: it was killed and is back before
 * the group took it for down, and its manager has not come to the volume yet (a slow disk, another volume's long
 * recovery), so nobody resigns. That counts after ABSENT_HOLD_NS, longer, because it is also what a server says of a
 * volume it has only just been given (test_cluster silentlead). A report that is full may only have had no room for it.
 * Returns for how many ms it has not led once that is long enough, else 0. *own is this server's report, gathered at
 * most once per call (the driver's state, cut_move's way). */
#define DEPOSED_HOLD_NS (3000 * MS)
#define ABSENT_HOLD_NS (10000 * MS)
static uint64_t leader_deposed(const struct meta_volume *v, uint64_t now, struct cluster_report *own, int *have_own)
{
    int role = -1, absent = 0;
    uint64_t pepoch = 0;
    if (v->leader == C.id) {
        if (!*have_own) {
            memset(own, 0, sizeof *own);
            if (g_reporter)
                g_reporter(g_reporter_arg, own);
            *have_own = 1;
        }
        for (uint32_t i = 0; i < own->nvols && i < CLUSTER_REPORT_VOLS; i++)
            if (own->vols[i].volume == v->number)
                role = own->vols[i].role, pepoch = own->vols[i].epoch;
        absent = role < 0 && g_reporter && own->nvols < CLUSTER_REPORT_VOLS;
    } else if (heard_fresh(v->leader, now)) {
        const struct heard *h = heard_get(v->leader);
        for (uint32_t i = 0; h && i < h->nvols; i++)
            if (h->vols[i].v.volume == v->number)
                role = h->vols[i].v.role, pepoch = h->vols[i].v.epoch;
        absent = role < 0 && h && h->nvols < CLUSTER_REPORT_VOLS;
    }
    if (cl_mutant() == CLM_SILENTLEAD)
        absent = 0;
    struct vstate *vs = vs_find(v->number);
    if (!vs)
        return 0;
    if (role == CL_ROLE_PROMOTING && pepoch != v->epoch)
        role = CL_ROLE_NONE; /* promoting to an older epoch: the record moved past it */
    if ((role != CL_ROLE_NONE && !absent) || cl_mutant() == CLM_DEPOSEDSTUCK) {
        vs->dep_seen = 0;
        return 0;
    }
    if (vs->dep_seen && vs->dep_leader == v->leader && vs->dep_epoch == v->epoch) {
        const uint64_t for_ns = since(now, vs->dep_ns);
        return for_ns >= (absent ? ABSENT_HOLD_NS : DEPOSED_HOLD_NS) ? for_ns / MS : 0;
    }
    vs->dep_seen = 1, vs->dep_leader = v->leader, vs->dep_epoch = v->epoch, vs->dep_ns = now;
    return 0;
}

/* 1: the member's report shows that it has the volume open and could lead it. A report names a volume from the moment
 * its directory was looked at, long before a slow open is over, with nothing wrong with it (cvol.c on_report, MV_WAIT);
 * the start of its log is there only while a driver runs it (repld_log_bounds), and a DAMAGED one's as well. DAMAGED
 * itself says nothing: the scrub reads an open volume, but what it found before a restart is loaded at the start
 * (scrubd_preload_locked) and reported from the first heartbeat on (Specular's D-44, test_cluster openspin3). */
static int report_open(const struct cluster_vol_report *r)
{
    return r->health != CL_HEALTH_LOCAL_FAULT &&
           (r->log_start || cl_mutant() == CLM_NAMEDOPEN ||
            (cl_mutant() == CLM_DAMAGEDOPEN && r->health == CL_HEALTH_DAMAGED));
}

/* 1: this Raft leader itself gave epoch v->epoch to v's leader although it was DOWN, and it is heard: a server that came
 * back and stays DOWN until its other volumes are open. It was the best there was, so electing it again would only
 * burn epochs, one every duty round, each with a Raft entry and an fsync of its REPL (Specular's D-10, test_cluster
 * openspin); it is judged like a leader that is up (leader_deposed). 0 once another ISR member that is up has the
 * volume open: clients are sent to that one, and to a DOWN leader never. One that is still opening it answers no fence,
 * so the DOWN one would be elected again until that open is over (Specular's D-35, test_cluster openspin2). */
static int down_elected(const struct meta_volume *v, uint64_t now)
{
    const struct vstate *vs = vs_find(v->number);
    if (!vs || vs->down_epoch != v->epoch || !heard_fresh(v->leader, now) || cl_mutant() == CLM_OPENSPIN)
        return 0;
    for (uint32_t i = 0; i < v->nisr; i++) {
        const struct heard *h = v->isr[i] == v->leader ? NULL : heard_get(v->isr[i]);
        if (!h || !heard_fresh(v->isr[i], now) || !promo_routable(meta_member(&C.sm, v->isr[i]), 0))
            continue;
        for (uint32_t k = 0; k < h->nvols; k++)
            if (h->vols[k].v.volume == v->number && report_open(&h->vols[k].v))
                return 0;
    }
    return 1;
}

static void promote_duty(uint64_t now)
{
    static struct cluster_report own;
    int have_own = 0;
    unsigned nres = g_nresign;
    g_nresign = 0;
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER) {
        g_npromo = 0;
        g_held.due_ns = 0; /* a held grant is a proposal lost with the leadership */
        for (uint32_t i = 0; nres && i < g_nvs; i++)
            g_vs[i].resigned = 0;
        return;
    }
    /* Promotions from an earlier term of this server (leader_duties calls this only while it leads): whether a grant of
     * theirs is in the log of this term is not known, and no lease is given before that is applied (lease_to_give). */
    static uint64_t promo_term;
    if (promo_term != raft_get_term(C.r)) {
        promo_term = raft_get_term(C.r);
        g_npromo = 0;
        g_held.due_ns = 0;
    }
    if (C.sm.restore_active)
        return; /* never promote an empty follower over rep[0] while restore-data is installing */
    if (g_held.due_ns && now >= g_held.due_ns) {
        g_held.due_ns = 0;
        const raft_index at = grant_propose(&g_held.g, 0);
        struct promo *p = promo_find(g_held.g.number);
        if (p && p->proposed_ns && !p->index && p->epoch == g_held.g.epoch) {
            p->index = at;
            if (!at)
                p->proposed_ns = 0;
        }
    }
    size_t k = 0;
    for (size_t i = 0; i < g_npromo; i++) { /* the record moved past the basis, or the proposal is lost */
        const struct promo *p = &g_promo[i];
        const struct meta_volume *v = meta_volume(&C.sm, p->vol);
        int moved = !v || v->epoch != p->epoch || v->isr_version != p->version;
        int cand = cl_mutant() != CLM_MOVEGIVEUP && promo_candidate(p);
        /* A proposed grant is in the Raft log and commits sooner or later, however slow the metadata disks are, or is
         * lost with this term. Until it is applied the promotion stays, whatever its age, and with it the lease that is
         * held back from the old leader (promo_holds_lease): without it the old leader was given another one, the grant
         * then committed, and it answered reads beside the new leader (Specular's D-40, test_cluster grantlate). */
        const int granted = !moved && p->proposed_ns && cl_mutant() != CLM_GRANTGIVEUP &&
                            !(p->target && ctr_drop_proposed());
        if (granted && p->index && C.sm.applied >= p->index) {
            say("volume %" PRIu32 ": the grant of epoch %" PRIu64 " was refused when it was applied; the promotion is "
                "dropped", p->vol, p->epoch + 1);
            if (p->target)
                ctr_promo_dropped(p->vol, p->epoch, now);
            continue;
        }
        /* a transfer's promotion with no grant proposed: ctransfer.c cancels it */
        if (!moved && p->target && (!p->proposed_ns || ctr_drop_proposed()) && since(now, p->t0) >= PROMO_MOVE_NS) {
            say("volume %" PRIu32 ": no grant to target %" PRIu32 " committed within %llu ms; the transfer's "
                "promotion is dropped", p->vol, p->target, (unsigned long long)(PROMO_MOVE_NS / MS));
            ctr_promo_dropped(p->vol, p->epoch, now);
            continue;
        }
        if (!moved && p->reason == META_GR_PLANNED && !p->proposed_ns && !cand && since(now, p->t0) >= PROMO_MOVE_NS) {
            say("volume %" PRIu32 ": no replica to move the leadership of epoch %" PRIu64 " to; the ISR shrinks",
                p->vol, p->epoch);
            struct vstate *vs = vs_find(p->vol);
            if (vs)
                vs->cut_failed = 1, vs->fail_epoch = p->epoch, vs->fail_version = p->version;
            continue;
        }
        if (!moved && (granted || since(now, p->t0) < PROMO_GIVEUP_NS ||
                       (cand && !p->proposed_ns && now < promote_safe_ns(p->old) + PROMO_GIVEUP_NS))) {
            g_promo[k++] = *p;
            struct vstate *vs = vs_find(p->vol);
            if (vs)
                vs->promo = (uint32_t)k;
        }
    }
    g_npromo = k;
    int psettled = leader_settled(now);
    for (uint32_t i = 0; i < C.sm.nvolumes; i++) {
        const struct meta_volume *v = &C.sm.volumes[i];
        if (v->kind != META_VOL_REPLICATED || !v->nhist || !v->leader)
            continue;
        struct promo *p = promo_find(v->number);
        if (!p) {
            const struct meta_member *m = meta_member(&C.sm, v->leader);
            uint8_t reason = 0;
            const int back = m && m->state == META_DOWN && down_elected(v, now);
            if (m && m->state == META_DOWN && !back)
                reason = META_GR_UNHEARD;
            else if (m && (m->state == META_DRAINING || m->state >= META_OUT) && psettled &&
                     !heard_fresh(v->leader, now) &&
                     (cl_mutant() == CLM_NOPROMOTEWAIT || now >= promote_safe_ns(v->leader)))
                reason = META_GR_UNHEARD;
            else if (vol_reports_fault(v, now))
                reason = META_GR_FENCED;
            struct vstate *vs = nres ? vs_find(v->number) : NULL;
            if (vs && vs->resigned) {
                if (!reason && vs->resign_from == v->leader && vs->resign_epoch == v->epoch)
                    reason = META_GR_RESIGNED;
                vs->resigned = 0;
            }
            uint64_t idle_ms = 0;
            if (!reason && m && (m->state == META_UP || m->state == META_DRAINING || m->state == META_OUT || back) &&
                heard_fresh(v->leader, now) && (idle_ms = leader_deposed(v, now, &own, &have_own)) != 0) {
                say("volume %" PRIu32 ": leader %" PRIu32 " of epoch %" PRIu64 " is up but has not led it for %llu ms "
                    "(deposed by a fence no promotion followed, or it has not opened it); taken as its resignation",
                    v->number, v->leader, v->epoch, (unsigned long long)idle_ms);
                reason = META_GR_RESIGNED;
            }
            if (!reason)
                continue;
            promo_start(v, reason, now);
            p = promo_find(v->number);
            if (!p)
                continue;
        }
        promo_step(p, v, now);
    }
}

#ifdef TSDB_TEST_HOOKS
/* TSDB_CLUSTER_TEST node_hold_file=1: the Raft leader proposes NODE_HOLD lines ("NODE FOR_S", 0 releases) from
 * <state-dir>/nodehold and removes the file (test_cluster outhold until r9-ops wires cnode_hold_admin). */
static void node_hold_file_propose(void)
{
    FILE *f = fopen(C.nodeholdfile, "r");
    if (!f)
        return;
    struct timespec ts;
    uint64_t wall_ms = clock_gettime(CLOCK_REALTIME, &ts) == 0
                           ? (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull
                           : 1;
    if (!wall_ms)
        wall_ms = 1;
    char line[128];
    while (fgets(line, sizeof line, f)) {
        unsigned long node = 0, for_s = 0;
        if (sscanf(line, "%lu %lu", &node, &for_s) != 2 || !node)
            continue;
        uint64_t until_ms = for_s ? wall_ms + (uint64_t)for_s * 1000ull : 0;
        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_node_hold(&e, (uint32_t)node, until_ms, wall_ms);
        (void)propose(&e, 0, 0, (uint32_t)node);
        say("nodehold node %lu for %lu s: proposed", node, for_s);
    }
    fclose(f);
    unlink(C.nodeholdfile);
}

/* TSDB_CLUSTER_TEST stripe_whole_file=1: the Raft leader proposes STRIPE_WHOLE lines ("VOL POS VER") from
 * <state-dir>/stripewhole and removes the file (test_cluster nodedrain until r9-fill/r9-whole auto-commit). */
static void stripe_whole_file_propose(void)
{
    FILE *f = fopen(C.stripewholefile, "r");
    if (!f)
        return;
    char line[128];
    while (fgets(line, sizeof line, f)) {
        unsigned long vol = 0, pos = 0;
        unsigned long long ver = 0;
        if (sscanf(line, "%lu %lu %llu", &vol, &pos, &ver) != 3)
            continue;
        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_stripe_whole(&e, (uint32_t)vol, (uint32_t)pos, (uint64_t)ver);
        (void)propose(&e, 0, 0, 0);
        say("stripewhole vol %lu pos %lu ver %llu: proposed", vol, pos, ver);
    }
    fclose(f);
    unlink(C.stripewholefile);
}
#endif

/* Signature of balancer-relevant topology/setting state on the Raft leader: changes on node add, drain, OUT,
 * UP-after-OUT, storage bring-up (chunk_stores / ndisks), balance setting toggle, or Raft term change. */
static uint64_t balance_trigger_sig(uint64_t now)
{
    uint64_t h = 14695981039346656037ull;
    uint64_t term = cl_term();
    uint64_t vals[3] = {term, (uint64_t)C.sm.set.balance, (uint64_t)C.sm.nmembers};
    for (int i = 0; i < 3; i++) {
        h ^= vals[i];
        h *= 1099511628211ull;
    }
    for (uint32_t i = 0; i < C.sm.nmembers; i++) {
        const struct meta_member *mb = &C.sm.members[i];
        uint8_t st = mb->state == META_DOWN ? META_UP : mb->state;
        uint32_t cs = cl_member_chunk_stores(mb->id);
        uint8_t ever_heard = (mb->id == C.id || heard_ns(mb->id, now) != 0) ? 1u : 0u;
        uint64_t mv = ((uint64_t)mb->id << 32) | ((uint64_t)st << 24) | ((uint64_t)(cs > 0 ? 1u : 0u) << 17) |
                      ((uint64_t)ever_heard << 16) | (uint64_t)(mb->ndisks & 0xffffu);
        h ^= mv;
        h *= 1099511628211ull;
        for (uint32_t k = 0; k < mb->ndisks && k < META_DISKS_MAX; k++) {
            uint8_t dst = mb->disks[k].state == META_STORE_DOWN ? META_STORE_UP : mb->disks[k].state;
            uint64_t dv = ((uint64_t)dst << 8) | (uint64_t)mb->disks[k].disk_class;
            h ^= dv;
            h *= 1099511628211ull;
        }
    }
    return h;
}

static void fill_place_settings(struct place_settings *ps)
{
    place_settings_default(ps);
    ps->rebuild_after_s = C.sm.set.rebuild_after_s;
    ps->opening_hold_s = C.sm.set.opening_hold_s;
    ps->failstop_out_s = C.sm.set.failstop_out_s;
    ps->out_guard_pct = C.sm.set.out_guard_pct;
    ps->out_guard_hold_s = C.sm.set.out_guard_hold_s;
    ps->repl_retain_down_gb = C.sm.set.repl_retain_down_gb;
    ps->young_move_pct = C.sm.set.young_move_pct;
    ps->young_high_pct = C.sm.set.young_high_pct;
    ps->balance_mb_s = C.sm.set.balance_mb_s;
    ps->rebuild_concurrency = C.sm.set.rebuild_concurrency;
    ps->balance = C.sm.set.balance;
}

static uint32_t apply_place_props(const struct place_out *out, uint64_t now, uint64_t wall_ms, int mutant)
{
    /* Deduplicate repeated deferral log lines per volume (pruned each tick so resolved deferrals don't linger). */
    struct defer_entry {
        uint32_t vol;
        const char *why;
    };
    static struct defer_entry defer_last[64];
    static uint32_t ndefer_last;
    struct defer_entry defer_next[64];
    uint32_t ndefer_next = 0;
    uint32_t started = 0;

    for (uint32_t i = 0; i < out->nprops && C.r && raft_get_role(C.r) == RAFT_LEADER; i++) {
        const struct place_prop *p = &out->props[i];
        if (p->kind == PLACE_PROP_MEMBER_STATE) {
            if (pend_member(p->node))
                continue;
            const struct meta_member *mb = meta_member(&C.sm, p->node);
            if (!mb)
                continue;
            if (p->state == META_DOWN) {
                /* Lease safety: never mark an UP/DRAINING member DOWN before promote_safe_ns (same rule as member_states). */
                if ((mb->state == META_UP || mb->state == META_DRAINING) && cl_mutant() != CLM_NOPROMOTEWAIT &&
                    now < promote_safe_ns(p->node))
                    continue;
                struct heard *hm = heard_get(p->node);
                if (hm && hm->inc != mb->incarnation)
                    continue;
            }
            struct meta_entry e;
            meta_entry_init(&e);
            uint64_t since_ms =
                p->state == META_DOWN ? (mb->state == META_DOWN && mb->down_since_ms ? mb->down_since_ms : wall_ms) : 0;
            uint64_t op_clk = wall_ms >= since_ms ? wall_ms : since_ms;
            meta_op_member_state(&e, p->node, p->state, p->version, p->reason, since_ms, op_clk);
            if (propose_ex(&e, 0, 0, p->node, p->state == META_OUT, NULL) == ISO_OK) {
                say("proposes node %" PRIu32 " %s (incarnation %" PRIu64 ")", p->node,
                    meta_member_state_name(p->state), p->version);
                started++;
            }
        } else if (p->kind == PLACE_PROP_REPLICA_ADD) {
            const char *why = cmove_start_auto(p->volume, p->other_node, p->node, now);
            if (!why) {
                started++;
            } else if (why != cmove_err_already_proposed) {
                int same = 0;
                for (uint32_t di = 0; di < ndefer_last; di++)
                    if (defer_last[di].vol == p->volume && defer_last[di].why == why)
                        same = 1;
                if (!same)
                    say("place: move of volume %" PRIu32 " from node %" PRIu32 " to node %" PRIu32 " deferred: %s",
                        p->volume, p->other_node, p->node, why);
                if (ndefer_next < sizeof defer_next / sizeof defer_next[0])
                    defer_next[ndefer_next++] = (struct defer_entry){.vol = p->volume, .why = why};
            }
        } else if (p->kind == PLACE_PROP_REPLICA_REMOVE) {
#ifdef TSDB_TEST_HOOKS
            if (mutant == PLACE_MUT_MOVE_SHRINKS) {
                struct meta_entry e;
                meta_entry_init(&e);
                meta_op_replica_remove(&e, p->volume, p->epoch, p->node);
                (void)propose(&e, 0, 0, 0);
            }
#else
            (void)mutant;
#endif
        } else if (p->kind == PLACE_PROP_STRIPE_SET) {
            struct meta_entry e;
            meta_entry_init(&e);
            meta_op_stripe_set(&e, p->volume, p->pos, p->node, p->reason, p->other_node, p->version);
            if (propose(&e, 0, 0, 0) == ISO_OK) {
                started++;
                if (p->is_return) {
                    say("proposes return STRIPE_SET vol %" PRIu32 " pos %" PRIu32 " node %" PRIu32 " (prev %" PRIu32
                        ") ver %" PRIu64,
                        p->volume, p->pos, p->node, p->other_node, p->version);
                    crash_point(CP_RETURN_SET);
                }
            }
        } else if (p->kind == PLACE_PROP_STRIPE_WHOLE) {
#ifdef TSDB_TEST_HOOKS
            if (C.stripe_whole_file)
                continue; /* test drives STRIPE_WHOLE explicitly via <state-dir>/stripewhole */
#endif
            struct meta_entry e;
            meta_entry_init(&e);
            meta_op_stripe_whole(&e, p->volume, p->pos, p->version);
            if (propose(&e, 0, 0, 0) == ISO_OK) {
                say("proposes STRIPE_WHOLE vol %" PRIu32 " pos %" PRIu32 " ver %" PRIu64, p->volume, p->pos, p->version);
                crash_point(CP_WHOLE_PROPOSED);
                started++;
            }
        } else if (p->kind == PLACE_PROP_GC_RELEASE) {
            /* Kicks GC directly when the Raft leader also leads `p->volume`; remote volume leaders are kicked
             * by chunkpeer_cluster's sf_watch_main when their cluster_copy updates. */
            void (*kick)(uint32_t) = atomic_load_explicit(&g_gc_kick, memory_order_acquire);
            if (kick)
                kick(p->volume);
        } else if (p->kind == PLACE_PROP_VOLUME_TRANSFER) {
            if (ctr_move_start(p->volume, p->node, now) == NULL)
                started++;
        } else if (p->kind == PLACE_PROP_MOVE_CANCEL) {
            const char *why = cmove_cancel_auto(p->volume, p->other_node, p->node, now,
                                                p->is_return                   ? "returned replica can catch up"
                                                : p->reason == META_DOWN_FAULT ? "the new node's copy has failed"
                                                                               : "the new node is out of the cluster");
            if (!why) {
                started++;
            } else if (why != cmove_err_already_proposed) {
                int same = 0;
                for (uint32_t di = 0; di < ndefer_last; di++)
                    if (defer_last[di].vol == p->volume && defer_last[di].why == why)
                        same = 1;
                if (!same)
                    say("place: cancel move of volume %" PRIu32 " from node %" PRIu32 " to node %" PRIu32
                        " deferred: %s",
                        p->volume, p->other_node, p->node, why);
                if (ndefer_next < sizeof defer_next / sizeof defer_next[0])
                    defer_next[ndefer_next++] = (struct defer_entry){.vol = p->volume, .why = why};
            }
        }
    }
    memcpy(defer_last, defer_next, ndefer_next * sizeof defer_last[0]);
    ndefer_last = ndefer_next;
    return started;
}

/* R9 (D19): CLUSTER_OP_BALANCE on the Raft leader. Body: u32 flags (0 = dry-run summary, CLUSTER_BALANCE_APPLY =
 * override 25% automatic cap and run the plan at 5% concurrency). */
static void admin_balance(struct conn *c, uint32_t reqid, struct rd *r)
{
    uint32_t flags = 0;
    if (cluster_balance_decode(r->p + r->off, r->len - r->off, &flags) != 0) {
        static const char msg[] = "balance: a body of 4 bytes is expected";
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    if (flags & ~CLUSTER_BALANCE_APPLY) {
        char msg[64];
        int n = snprintf(msg, sizeof msg, "balance: unknown flags 0x%" PRIx32, flags);
        admin_reply(c->serial, reqid, META_ERR_INVALID, msg, n > 0 ? (size_t)n : 0);
        return;
    }
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised) {
        const char *lp = leader_peer();
        admin_reply(c->serial, reqid, C.sm.initialised || C.have_node ? CLUSTER_ERR_NOTLEADER : CLUSTER_ERR_STATE,
                    lp, strlen(lp));
        return;
    }
    uint64_t now = cl_now_ns();
    if (!leader_settled(now)) {
        static const char msg[] = "balance: leader is still settling after election; retry shortly\n";
        admin_reply(c->serial, reqid, CLUSTER_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    struct timespec ts;
    uint64_t wall_ms = clock_gettime(CLOCK_REALTIME, &ts) == 0
                           ? (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull
                           : now / MS;
    uint32_t nm = 0, nf = 0, nr = 0, nvl = 0;
    struct place_fill *pf = NULL;
    struct place_member *pm = build_place_members(now, &nm, &pf, &nf);
    struct place_replace *pr = build_place_replaces(&nr);
    struct place_vol_log *vl = build_place_vol_logs(now, &nvl);
    struct place_in in = {
        .sm = &C.sm,
        .members = pm,
        .nmembers = nm,
        .fills = pf,
        .nfills = nf,
        .now_ms = wall_ms,
        .mono_ms = now / MS,
        .self_id = C.id,
        .mutant = place_mutant_env(),
        .replaces = pr,
        .nreplaces = nr,
        .vol_logs = vl,
        .nvol_logs = nvl,
        .return_cands = g_ret_cands,
        .nreturn_cands = (uint32_t)g_nret_cands,
        .bads = cmove_bads(),
    };
    fill_place_settings(&in.set);

    struct balance_summary sum;
    struct place_out out;
    place_out_init(&out);
    if (flags & CLUSTER_BALANCE_APPLY) {
        in.balance_apply = 1;
        balance_plan_ex(&in, &out, &sum);
    } else {
        balance_plan_summary(&in, &sum);
    }
    char msg[384];
    int rc = META_OK;
    uint32_t data_moves = sum.log_moves + sum.stripe_moves;
    double pct = sum.total_pos ? (100.0 * (double)(data_moves + sum.inflight_bal) / (double)sum.total_pos) : 0.0;

    if (flags & CLUSTER_BALANCE_APPLY) {
        if (sum.rebuild_busy) {
            rc = META_ERR_STATE;
            snprintf(msg, sizeof msg, "balance --apply: cannot start while a rebuild is queued or active\n");
        } else if (data_moves == 0 && sum.leader_moves == 0 && sum.inflight_bal == 0) {
            snprintf(msg, sizeof msg, "cluster is already balanced (0 moves needed across %" PRIu32 " positions)\n",
                     sum.total_pos);
        } else {
            C.balance_override = 1;
            C.balance_override_term = cl_term();
            C.balance_armed = 1;
            C.balance_cap_logged = 0;
            uint32_t started = apply_place_props(&out, now, wall_ms, in.mutant);
            snprintf(msg, sizeof msg,
                     "balance applied: %" PRIu32 " moves planned (%" PRIu32 " log, %" PRIu32 " stripe, %" PRIu32
                     " leader; %" PRIu32 " started now, capped at 5%% concurrent; %.1f%% of %" PRIu32 " positions)\n",
                     data_moves + sum.inflight_bal, sum.log_moves, sum.stripe_moves, sum.leader_moves, started, pct,
                     sum.total_pos);
            say("operator balance --apply: %" PRIu32 " moves planned (%.1f%% of %" PRIu32 " positions, %" PRIu32
                " started)",
                data_moves + sum.inflight_bal, pct, sum.total_pos, started);
        }
    } else {
        if (sum.rebuild_busy) {
            snprintf(msg, sizeof msg, "balance paused: a rebuild is queued or active (%" PRIu32 " positions)\n",
                     sum.total_pos);
        } else if (data_moves == 0 && sum.leader_moves == 0 && sum.inflight_bal == 0) {
            snprintf(msg, sizeof msg, "cluster is balanced (0 moves planned across %" PRIu32 " positions; auto=%s)\n",
                     sum.total_pos, C.sm.set.balance ? "on" : "off");
        } else if (sum.over_cap) {
            snprintf(msg, sizeof msg,
                     "balance plan: %" PRIu32 " moves (%" PRIu32 " log, %" PRIu32 " stripe, %" PRIu32
                     " leader, %" PRIu32 " in flight) across %" PRIu32
                     " positions (%.1f%% > 25%% automatic cap; auto=%s); run 'tsdb cluster balance --apply' to proceed\n",
                     data_moves + sum.inflight_bal, sum.log_moves, sum.stripe_moves, sum.leader_moves,
                     sum.inflight_bal, sum.total_pos, pct, C.sm.set.balance ? "on" : "off");
        } else {
            snprintf(msg, sizeof msg,
                     "balance plan: %" PRIu32 " moves (%" PRIu32 " log, %" PRIu32 " stripe, %" PRIu32
                     " leader, %" PRIu32 " in flight) across %" PRIu32 " positions (%.1f%% <= 25%% automatic cap; auto=%s)\n",
                     data_moves + sum.inflight_bal, sum.log_moves, sum.stripe_moves, sum.leader_moves,
                     sum.inflight_bal, sum.total_pos, pct, C.sm.set.balance ? "on" : "off");
        }
    }
    place_out_free(&out);
    admin_reply(c->serial, reqid, rc, msg, strlen(msg));
    free(vl);
    free(pr);
    free(pf);
    free(pm);
}

/* R13 (r13-dev): fast-disk OUT / class-change log replica rebuild on the Raft leader.
 * Rebuilds log replicas hosted on an OUT/DESTROYED disk (or a disk changed to HDD while fast disks exist / !log_on_hdd)
 * onto another UP fast disk of the SAME server (via planned transfer -> DROP_MEMBER -> REPLICA_RESET) when the server
 * still has another UP fast disk below young_move_pct and remaining healthy ISR >= min_isr; otherwise moves the
 * replica to another compute-capable server via cmove_start_auto (never lowering ISR below min_isr). */
static int cl_vol_store_id(uint32_t node, uint32_t vol, uint64_t now, uint8_t store_id_out[16]);

struct fast_rb_cand {
    uint32_t vol;
    uint32_t node;
    uint8_t cur_sid[16];
    int margin;
};

#define FAST_RB_SENT_MAX 128
struct fast_rb_sent {
    uint32_t vol;
    uint32_t node;
    uint64_t set_version;
    uint64_t epoch;
    uint64_t sent_ns;
    int kind; /* 1=DROP_MEMBER, 2=REPLICA_RESET, 3=MOVE */
};
static struct fast_rb_sent fast_rb_sent[FAST_RB_SENT_MAX];
static uint32_t nfast_rb_sent;
static uint64_t fast_rb_term;

static struct fast_rb_sent *fast_rb_find(uint32_t vol, uint32_t node)
{
    for (uint32_t i = 0; i < nfast_rb_sent; i++) {
        if (fast_rb_sent[i].vol == vol && fast_rb_sent[i].node == node)
            return &fast_rb_sent[i];
    }
    return NULL;
}

static struct fast_rb_sent *fast_rb_upsert(uint32_t vol, uint32_t node)
{
    struct fast_rb_sent *x = fast_rb_find(vol, node);
    if (x)
        return x;
    if (nfast_rb_sent >= FAST_RB_SENT_MAX)
        return NULL;
    x = &fast_rb_sent[nfast_rb_sent++];
    memset(x, 0, sizeof *x);
    x->vol = vol;
    x->node = node;
    return x;
}

/* True iff member `nid` has another UP fast disk (nvme/ssd, distinct from `exclude_sid`) below young_move_pct. */
static int cl_member_has_other_fast_disk(uint32_t nid, const uint8_t exclude_sid[16], uint64_t now)
{
    const struct meta_member *mb = meta_member(&C.sm, nid);
    if (!mb || mb->state != META_UP || !(mb->flags & META_MF_VOLUMES_OK))
        return 0;
    if (!cl_heard_fresh(nid, now))
        return 0;
    struct heard *h = heard_get(nid);
    const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
    uint32_t move_pct = C.sm.set.young_move_pct ? C.sm.set.young_move_pct : 80u;
    for (uint32_t k = 0; k < mb->ndisks && k < META_DISKS_MAX; k++) {
        const struct meta_disk *d = &mb->disks[k];
        if (d->state != META_STORE_UP || !meta_disk_class_fast(d->disk_class))
            continue;
        if (memcmp(d->store_id, exclude_sid, 16) == 0)
            continue;
        if (hd) {
            const struct hbs_disk_row *r = NULL;
            for (uint32_t j = 0; j < hd->ndisks; j++) {
                if (memcmp(hd->disks[j].store_id, d->store_id, 16) == 0) {
                    r = &hd->disks[j];
                    break;
                }
            }
            if (r) {
                if (r->state != META_STORE_UP)
                    continue;
                if (r->fill_flags & (HBS_DISK_F_MOVE | HBS_DISK_F_FULL))
                    continue;
                if (r->have_usage && r->young_fill_pct >= move_pct)
                    continue;
            }
        }
        return 1;
    }
    return 0;
}

static int fast_rb_cmp(const void *a, const void *b)
{
    const struct fast_rb_cand *x = a, *y = b;
    if (x->margin != y->margin)
        return x->margin < y->margin ? -1 : 1;
    if (x->vol != y->vol)
        return x->vol < y->vol ? -1 : 1;
    return x->node < y->node ? -1 : (x->node > y->node ? 1 : 0);
}

static uint32_t pick_alt_compute_node(const struct meta_volume *v, uint32_t exclude, uint64_t now)
{
    uint32_t best = 0;
    uint32_t best_holds = UINT32_MAX;
    int best_bad = 0;
    for (uint32_t i = 0; i < C.sm.nmembers; i++) {
        const struct meta_member *mb = &C.sm.members[i];
        if (mb->id == exclude || mb->state != META_UP || !(mb->flags & META_MF_VOLUMES_OK))
            continue;
        if (!cl_heard_fresh(mb->id, now))
            continue;
        if (meta_replica(v, mb->id))
            continue;
        if (!cl_member_log_ok(mb->id, now, NULL))
            continue;
        int bad = (int)place_bad_rank(cmove_bads(), v->number, mb->id, now / MS); /* as the planner (D-41) */
        if (bad == PLACE_BAD_PAUSED)
            continue;
        uint32_t holds = 0;
        for (uint32_t vi = 0; vi < C.sm.nvolumes; vi++)
            if (meta_replica(&C.sm.volumes[vi], mb->id))
                holds++;
        if (!best || bad < best_bad ||
            (bad == best_bad && (holds < best_holds || (holds == best_holds && mb->id < best)))) {
            best = mb->id;
            best_holds = holds;
            best_bad = bad;
        }
    }
    return best;
}

static void dev_fast_rebuild_duty(uint64_t now)
{
    if (!cl_leading())
        return;
    uint64_t term = cl_term();
    if (term != fast_rb_term) {
        nfast_rb_sent = 0;
        fast_rb_term = term;
    }

    /* Scan replicated volumes for replicas hosted on OUT/DESTROYED disks or class-changed HDD disks. */
    struct fast_rb_cand cands[64];
    uint32_t ncands = 0;
    for (uint32_t vi = 0; vi < C.sm.nvolumes && ncands < 64; vi++) {
        const struct meta_volume *v = &C.sm.volumes[vi];
        if (v->kind != META_VOL_REPLICATED || v->nrep == 0 || v->conv.phase != META_CONV_NONE)
            continue;
        if (ctr_running(v->number) || cl_promo_running(v->number))
            continue;
        int busy = 0;
        for (uint32_t k = 0; k < v->nrep; k++)
            if (v->rep[k].learner || v->rep[k].replaces != 0)
                busy = 1;
        if (busy)
            continue;

        for (uint32_t k = 0; k < v->nrep && ncands < 64; k++) {
            uint32_t nid = v->rep[k].node;
            const struct meta_member *mb = meta_member(&C.sm, nid);
            if (!mb || mb->state != META_UP || mb->ndisks == 0 || !cl_heard_fresh(nid, now))
                continue;
            uint8_t sid[16];
            int have_sid = cl_vol_store_id(nid, v->number, now, sid);
            const struct meta_disk *md = have_sid ? meta_member_disk(mb, sid) : NULL;
            int need = 0;
            if (md) {
                if (md->state == META_STORE_OUT || md->state == META_STORE_DESTROYED)
                    need = 1;
                else if (md->disk_class == META_DISK_HDD && (!C.sm.set.log_on_hdd || meta_member_has_fast_disk(mb)))
                    need = 1;
            } else if (!have_sid && v->rep[k].open_gen > 0 && cl_vol_health(nid, v->number, now, NULL) != 0) {
                /* After a tsdbd restart with a lost/OUT fast disk, cvolfs refuses open_gen > 0 and reports no
                 * store_id: if the member has an OUT/DESTROYED fast disk, rebuild the refused replica automatically. */
                for (uint32_t dk = 0; dk < mb->ndisks && dk < META_DISKS_MAX; dk++) {
                    const struct meta_disk *od = &mb->disks[dk];
                    if ((od->state == META_STORE_OUT || od->state == META_STORE_DESTROYED) &&
                        meta_disk_class_fast(od->disk_class)) {
                        memcpy(sid, od->store_id, 16);
                        need = 1;
                        break;
                    }
                }
            }
            if (!need)
                continue;
            int ym = (int)v->nisr - (int)v->min_isr;
            struct fast_rb_cand *c = &cands[ncands++];
            c->vol = v->number;
            c->node = nid;
            memcpy(c->cur_sid, sid, 16);
            c->margin = ym;
            break; /* at most one replica per volume per tick */
        }
    }

    /* Prune completed/obsolete fast_rb_sent entries, and send an eager nomove cancel ONLY when no R4 move is active
     * and a fresh heartbeat confirms the replica's disk no longer needs rebuild (rset's 5 s drop_nomove lease also
     * guarantees automatic cleanup on packet loss or Raft leader change). */
    uint32_t dst = 0;
    for (uint32_t i = 0; i < nfast_rb_sent; i++) {
        struct fast_rb_sent *s = &fast_rb_sent[i];
        const struct meta_volume *v = meta_volume(&C.sm, s->vol);
        if (!v || v->set_version != s->set_version)
            continue;
        int vol_moving = 0;
        for (uint32_t k = 0; k < v->nrep; k++)
            if (v->rep[k].replaces != 0)
                vol_moving = 1;
        if (vol_moving)
            continue; /* never cancel an active R4 move's leave */
        int still_cand = 0;
        for (uint32_t ci = 0; ci < ncands; ci++) {
            if (cands[ci].vol == s->vol && cands[ci].node == s->node) {
                still_cand = 1;
                break;
            }
        }
        if (!still_cand) {
            const struct meta_member *mb = meta_member(&C.sm, s->node);
            uint8_t cur_sid[16];
            int confirmed_clear = 0;
            if (mb && mb->state == META_UP && cl_heard_fresh(s->node, now) &&
                cl_vol_store_id(s->node, s->vol, now, cur_sid)) {
                const struct meta_disk *md = meta_member_disk(mb, cur_sid);
                if (md && md->state != META_STORE_OUT && md->state != META_STORE_DESTROYED &&
                    !(md->disk_class == META_DISK_HDD && (!C.sm.set.log_on_hdd || meta_member_has_fast_disk(mb))))
                    confirmed_clear = 1;
            }
            if (confirmed_clear) {
                if (s->kind == 1 && v->leader) {
                    struct cluster_volcmd cancel = {
                        .kind = CL_VOLCMD_DROP_MEMBER,
                        .volume = v->number,
                        .epoch = v->epoch,
                        .node = 0,
                        .arg = (term << 8) | 0x80u,
                    };
                    (void)cl_volcmd_send(v->leader, &cancel);
                }
                continue;
            }
            if (since(now, s->sent_ns) >= 10000ull * MS)
                continue;
        }
        fast_rb_sent[dst++] = *s;
    }
    nfast_rb_sent = dst;

    if (ncands == 0)
        return;
    if (ncands > 1)
        qsort(cands, ncands, sizeof *cands, fast_rb_cmp);

    uint32_t limit = C.sm.set.rebuild_max ? C.sm.set.rebuild_max : 2;
    uint32_t started = 0;
    /* Count all active in-flight drops, resets, and off-node moves against rebuild_max. */
    for (uint32_t i = 0; i < nfast_rb_sent; i++)
        if (fast_rb_sent[i].kind == 1 || fast_rb_sent[i].kind == 2 || fast_rb_sent[i].kind == 3)
            started++;

    for (uint32_t ci = 0; ci < ncands && cl_leading(); ci++) {
        const struct meta_volume *v = meta_volume(&C.sm, cands[ci].vol);
        if (!v)
            continue;
        uint32_t nid = cands[ci].node;
        struct fast_rb_sent *prev = fast_rb_find(v->number, nid);
        if (prev && prev->kind == 2 && prev->set_version == v->set_version && since(now, prev->sent_ns) < 10000ull * MS)
            continue; /* REPLICA_RESET already proposed for this set_version: wait for apply */
        int already_counted = (prev && (prev->kind == 1 || prev->kind == 2) && prev->set_version == v->set_version);
        if (!already_counted && started >= limit)
            continue;

        uint32_t good_isr = 0, healthy_peer = 0;
        for (uint32_t j = 0; j < v->nisr; j++) {
            uint32_t u = v->isr[j];
            if (u == nid)
                continue;
            const struct meta_member *um = meta_member(&C.sm, u);
            if (um && um->state == META_UP && cl_heard_fresh(u, now)) {
                good_isr++;
                if (!healthy_peer)
                    healthy_peer = u;
            }
        }
        int same_server_ok =
            cl_member_has_other_fast_disk(nid, cands[ci].cur_sid, now) && good_isr >= v->min_isr && healthy_peer != 0;
        if (same_server_ok) {
            if (v->leader == nid) {
                if (ctr_move_start(v->number, healthy_peer, now) == NULL) {
                    say("volume %" PRIu32 ": fast-disk rebuild transferring leader off node %" PRIu32 " to node %" PRIu32,
                        v->number, nid, healthy_peer);
                    started++;
                }
            } else if (meta_volume_in_isr(v, nid)) {
                if (v->leader) {
                    int resend_due = (!prev || prev->kind != 1 || prev->epoch != v->epoch ||
                                      since(now, prev->sent_ns) >= 1000ull * MS);
                    if (resend_due) {
                        struct cluster_volcmd cmd = {
                            .kind = CL_VOLCMD_DROP_MEMBER,
                            .volume = v->number,
                            .epoch = v->epoch,
                            .node = nid,
                            .arg = (term << 8) | 0x80u | (v->min_isr & 0x7fu),
                        };
                        if (cl_volcmd_send(v->leader, &cmd) == 0) {
                            int first = (!prev || prev->kind != 1 || prev->epoch != v->epoch);
                            struct fast_rb_sent *s = fast_rb_upsert(v->number, nid);
                            if (s) {
                                s->set_version = v->set_version;
                                s->epoch = v->epoch;
                                s->sent_ns = now;
                                s->kind = 1;
                            }
                            if (first) {
                                say("volume %" PRIu32 ": fast-disk rebuild asking leader %" PRIu32 " to drop node %" PRIu32
                                    " from ISR",
                                    v->number, v->leader, nid);
                            }
                            if (!already_counted)
                                started++;
                        }
                    }
                }
            } else {
                struct meta_entry e;
                meta_entry_init(&e);
                uint64_t rid = cset_fresh_rid(v);
                meta_op_replica_reset(&e, v->number, v->epoch, nid, rid);
                if (cl_propose(&e) == 0) {
                    struct fast_rb_sent *s = fast_rb_upsert(v->number, nid);
                    if (s) {
                        s->set_version = v->set_version;
                        s->epoch = v->epoch;
                        s->sent_ns = now;
                        s->kind = 2;
                    }
                    say("volume %" PRIu32 ": fast-disk rebuild resetting replica on node %" PRIu32 " (rid %" PRIu64
                        ") onto surviving fast disk",
                        v->number, nid, rid);
                    if (!already_counted)
                        started++;
                }
            }
        } else {
            /* No other fast disk with room on `nid`, or shrinking would drop below min_isr: move to another compute node. */
            if (prev && prev->kind == 3 && prev->set_version == v->set_version && since(now, prev->sent_ns) < 1000ull * MS)
                continue;
            uint32_t target = pick_alt_compute_node(v, nid, now);
            if (target && cmove_start_auto(v->number, nid, target, now) == NULL) {
                struct fast_rb_sent *s = fast_rb_upsert(v->number, nid);
                if (s) {
                    s->set_version = v->set_version;
                    s->epoch = v->epoch;
                    s->sent_ns = now;
                    s->kind = 3;
                }
                say("volume %" PRIu32 ": fast-disk rebuild moving replica from node %" PRIu32 " to node %" PRIu32,
                    v->number, nid, target);
                started++;
            }
        }
    }
}

/* R9 (D7): once a second on the Raft leader, run the pure planners in order — pout_plan (timers), place_plan
 * (re-placement / whole / return), balance_plan — and propose their output (one proposal per member/position at a
 * time). Waits until the Raft leader is settled (same wait as member_states) before proposing OUT or moves. */
static void place_duty(uint64_t now)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER || !C.sm.initialised || !leader_settled(now) || C.sm.restore_active)
        return;
    struct timespec ts;
    uint64_t wall_ms = clock_gettime(CLOCK_REALTIME, &ts) == 0
                           ? (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull
                           : now / MS;
    if (C.balance_override && cl_term() != C.balance_override_term) {
        C.balance_override = 0;
        C.balance_override_term = 0;
    }
    uint64_t bsig = balance_trigger_sig(now);
    if (bsig != C.balance_sig) {
        C.balance_sig = bsig;
        C.balance_armed = 1;
        C.balance_cap_logged = 0;
    }
    uint32_t nm = 0, nf = 0, nr = 0, nvl = 0;
    struct place_fill *pf = NULL;
    struct place_member *pm = build_place_members(now, &nm, &pf, &nf);
    struct place_replace *pr = build_place_replaces(&nr);
    struct place_vol_log *vl = build_place_vol_logs(now, &nvl);
    struct place_in in = {
        .sm = &C.sm,
        .members = pm,
        .nmembers = nm,
        .fills = pf,
        .nfills = nf,
        .now_ms = wall_ms,
        .mono_ms = now / MS,
        .self_id = C.id,
        .mutant = place_mutant_env(),
        .replaces = pr,
        .nreplaces = nr,
        .vol_logs = vl,
        .nvol_logs = nvl,
        .return_cands = g_ret_cands,
        .nreturn_cands = (uint32_t)g_nret_cands,
        .bads = cmove_bads(),
        .balance_apply = (uint8_t)(C.balance_override != 0),
        .balance_gate = (uint8_t)(!C.balance_armed && !C.balance_override),
    };
    fill_place_settings(&in.set);
    struct place_out out;
    place_out_init(&out);
    pout_plan(&in, &out);
    place_plan(&in, &out);
    uint32_t place_props_end = out.nprops;
    uint32_t place_logs_end = out.nlogs;

    /* Detect real rebuild triggers (drain / OUT / DOWN / replace / place_plan REPLICA_ADD or STRIPE_SET) so we arm
     * balance once they finish and clear any stale operator --apply override if a new rebuild starts. Do NOT count
     * STRIPE_WHOLE or GC_RELEASE here: those also complete balancer-originated stripe moves. */
    int has_rebuild = 0;
    for (uint32_t i = 0; i < place_props_end; i++) {
        enum place_prop_kind k = out.props[i].kind;
        if (k == PLACE_PROP_REPLICA_ADD || k == PLACE_PROP_STRIPE_SET ||
            (k == PLACE_PROP_MEMBER_STATE && out.props[i].state >= META_DOWN))
            has_rebuild = 1;
    }
    for (uint32_t i = 0; !has_rebuild && i < C.sm.nmembers; i++) {
        const struct meta_member *mb = &C.sm.members[i];
        if (mb->state == META_DRAINING || mb->replaced_by != 0)
            has_rebuild = 1;
    }
    if (has_rebuild) {
        C.balance_was_rebuilding = 1;
        C.balance_override = 0;
        C.balance_override_term = 0;
    } else if (C.balance_was_rebuilding) {
        C.balance_was_rebuilding = 0;
        C.balance_armed = 1;
        C.balance_cap_logged = 0;
        in.balance_gate = 0;
    }

    struct balance_summary bsum;
    balance_plan_ex(&in, &out, &bsum);
    for (uint32_t i = 0; i < out.nlogs; i++) {
        if (strstr(out.logs[i].msg, "guard bound passed"))
            atomic_fetch_add_explicit(&g_out_guard_passed, 1, memory_order_relaxed);
        if (i >= place_logs_end && strstr(out.logs[i].msg, "25% automatic cap")) {
            if (C.balance_cap_logged)
                continue;
            C.balance_cap_logged = 1;
        }
        say("%s", out.logs[i].msg);
    }

    /* Disarm trigger / clear override once the balancer sees a clean, balanced cluster (0 moves and 0 in flight). */
    if ((C.balance_armed || C.balance_override) && (C.sm.set.balance || C.balance_override) &&
        out.nprops == place_props_end && !has_rebuild) {
        if (!bsum.rebuild_busy && bsum.log_moves == 0 && bsum.stripe_moves == 0 && bsum.leader_moves == 0 &&
            bsum.inflight_bal == 0) {
            C.balance_armed = 0;
            C.balance_override = 0;
            C.balance_override_term = 0;
            C.balance_cap_logged = 0;
        } else if (!bsum.rebuild_busy && bsum.over_cap && !C.balance_override &&
                   in.mutant != PLACE_MUT_BALANCE_UNBOUNDED) {
            C.balance_armed = 0;
        }
    }

    (void)apply_place_props(&out, now, wall_ms, in.mutant);
    place_out_free(&out);
    free(vl);
    free(pr);
    free(pf);
    free(pm);
    cnode_duty(now);
}

static void leader_duties(uint64_t now)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER) {
        cbackup_duty(now); /* drain any completed async task and clear active leader state on step-down */
        refresh_disk_usage_totals();
        return;
    }
    if (C.init_pending && !C.sm.initialised) {
        struct meta_member first = {.id = C.id, .state = META_UP, .incarnation = C.incarnation, .flags = my_flags()};
        snprintf(first.addr, sizeof first.addr, "%s", C.adv);
        snprintf(first.peer, sizeof first.peer, "%s", C.padv);
        snprintf(first.rack, sizeof first.rack, "%s", C.rack);
        snprintf(first.power_feed, sizeof first.power_feed, "%s", C.feed);
        snprintf(first.bmc, sizeof first.bmc, "%s", C.bmc);
        memcpy(first.ident, C.ident, 16);
        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_init(&e, C.uuid, &C.init_set, &first, C.init_mode, META_LEVEL);
        C.init_pending = 0;
        propose(&e, C.init_conn, C.init_reqid, 0);
        return;
    }
    if (!C.sm.initialised)
        return;
    member_states(now);
    refresh_builds_mixed(now);
    propose_opens(now);
    propose_disks(now);
    refresh_disk_usage_totals();
    propose_isr(now);
    promote_duty(now);
    shared_failover_duty(now);
    ctr_duty(now); /* R4: transfers, moves (cluster_int.h; each checks cl_leading itself) */
    cmove_duty(now);
    credund_duty(now); /* R10 (r10-driver): redundancy conversion state machine */
    cheal_duty(now); /* R12 (D8): automatic transfer/reset for DAMAGED replicas */
    cprepare_duty(now); /* P1 (E38): rolling-upgrade node prepare drain & completion */
    cbackup_duty(now); /* P3 (E42, §14.3): Raft-leader cluster backup orchestrator */
    restore_duty(now); /* P3 (E42): disaster-recovery restore-data orchestrator */
    if (leader_settled(now))
        dev_fast_rebuild_duty(now);
    if (C.volcmd_file && cl_leading())
        volcmd_file_send();
    if (C.setop_file && cl_leading())
        cset_setop_file(C.setopfile);
#ifdef TSDB_TEST_HOOKS
    if (C.node_hold_file && cl_leading())
        node_hold_file_propose();
    if (C.stripe_whole_file && cl_leading())
        stripe_whole_file_propose();
#endif
    if (C.r && raft_get_role(C.r) == RAFT_LEADER && now >= C.next_manage) {
        C.next_manage = now + 1000 * MS;
        manage_voters(now);
        place_duty(now);
    }
}

static void watch_duty(uint64_t now)
{
    if (!C.have_node)
        return;
    cprepare_observe(&C.sm);
    refresh_builds_mixed(now);
    if (C.r) {
        raft_config cfg = *raft_get_config(C.r);
        if (cfg.n && !in_config(&cfg, C.id)) {
            if (!C.notmember_since)
                C.notmember_since = now;
            else if (since(now, C.notmember_since) >= NOTMEMBER_DROP_NS) {
                drop_core(NULL, "its own configuration no longer holds it");
                return;
            }
        } else {
            C.notmember_since = 0;
        }
    }
    /* A core booted from its files at start knows the others only from its last applied state (often none: it applies
     * nothing before a leader reaches it) and NODE's seeds, and a leader dials it at the peer address the group holds,
     * which a restart elsewhere (--port 0, another host) changed: until the group records the new one nobody reaches
     * it and it reaches nobody, so its new incarnation (its volumes open only then, a volume leader's RESIGN with them)
     * would wait for NOLEADER_PROBE_NS. The watch stream names the others' addresses. It goes on, a leader seen or not,
     * until the core's own state holds this node: a leader's message is not enough (test_cluster reseed: a learner
     * whose log a damaged install emptied heard leader 1 once, stopped watching, and was removed as a learner while its
     * empty state named nobody to answer; never dropping its core, it sat as a follower of no configuration). */
    if (C.probe_at_start && C.r) {
        raft_config own;
        if (raft_get_leader(C.r) && config_of(&C.sm, &own) && in_config(&own, C.id) &&
            !cpy_ahead() && (!C.wsm_on || !state_after(&C.wsm, &C.sm)))
            C.probe_at_start = 0;
    }
    int early = C.probe_at_start && cl_mutant() != CLM_PROBELATE;
    int want = !C.r || early || (raft_get_leader(C.r) == 0 && since(now, C.leader_seen) >= NOLEADER_PROBE_NS);
    struct conn *w = conn_by_serial(C.watch_conn);
    if (!want) {
        if (w)
            w->dead = 1;
        C.watch_conn = 0;
        if (C.wsm_on) {
            meta_free(&C.wsm);
            C.wsm_on = 0;
        }
        return;
    }
    if (w) {
        /* a voter that hangs, or is cut off from the group but not from this server, keeps its link open and sends
         * nothing new: once another voter's commit stays ahead of the stream for a node timeout, watch another */
        const struct meta_state *ws = C.r ? &C.wsm : &C.sm;
        if (C.hint_commit <= ws->applied) {
            C.watch_behind_since = 0;
        } else if (!C.watch_behind_since) {
            C.watch_behind_since = now;
        } else if (since(now, C.watch_behind_since) >= (uint64_t)settings()->node_timeout_ms * MS) {
            say("the watch stream from %s stays at %" PRIu64 " while a voter reports commit %" PRIu64
                "; watching another voter", w->peer, ws->applied, C.hint_commit);
            w->dead = 1;
            C.watch_conn = 0;
            C.watch_behind_since = 0;
            C.watch_next_try = 0;
        }
        return;
    }
    if (now < C.watch_next_try)
        return;
    C.watch_next_try = now + 1000 * MS;
    C.watch_behind_since = 0;
    if (C.r && !C.wsm_on) {
        meta_free(&C.wsm); /* the empty state cluster_start made, or a freed one */
        meta_init(&C.wsm);
        C.wsm_on = 1;
    }
    struct meta_state *st = C.r ? &C.wsm : &C.sm;
    /* where to watch: the servers in the group as the freshest known state names them, else the seeds */
    const char *cand[RAFT_MEMBERS_MAX + 16];
    unsigned n = 0;
    const struct meta_state *cs = cl_mutant() == CLM_PROBELATE ? &C.sm : peer_state();
    raft_config cfg;
    if (config_of(cs, &cfg))
        for (unsigned i = 0; i < cfg.n; i++) {
            const struct meta_member *m = meta_member(cs, cfg.m[i].id);
            if (m && m->id != C.id && m->peer[0])
                cand[n++] = m->peer;
        }
    char seeds[sizeof C.seeds];
    snprintf(seeds, sizeof seeds, "%s", C.seeds);
    if (!n)
        for (char *sv = NULL, *t = strtok_r(seeds, ",", &sv); t && n < 16; t = strtok_r(NULL, ",", &sv))
            if (strcmp(t, C.padv) != 0)
                cand[n++] = t;
    if (!n)
        return;
    struct conn *c = dial_conn(cand[C.watch_rot++ % n], 0);
    if (!c)
        return;
    c->watch_ours = 1;
    C.watch_conn = c->serial;
    frame_begin(&C.fb, F_WATCH);
    put64(&C.fb, st->applied + 1);
    frame_end(&C.fb);
    conn_send(c, 0);
}

/* NODE's seeds follow the voters' peer addresses as view_state() names them (the freshest of C.sm and C.cpy). A server
 * that restarts knows the others only from NODE until a leader reaches it (a core applies nothing before that, a
 * watcher has no stream yet): the seeds a JOIN wrote (or none, on the server that ran INIT) go stale as the group
 * changes, and a server that finds none of them is cut off for good. Hints only: a failed write keeps the old file and
 * is tried again later. */
static void seeds_refresh(uint64_t now)
{
    static uint64_t retry_ns;
    const struct meta_state *S = view_state();
    if (!C.have_node || !S->initialised || (retry_ns && now < retry_ns))
        return;
    raft_config cfg;
    if (!config_of(S, &cfg))
        return;
    char seeds[sizeof C.seeds] = "";
    for (unsigned i = 0; i < cfg.n; i++) {
        const struct meta_member *m = meta_member(S, cfg.m[i].id);
        if (!m || cfg.m[i].learner || !m->peer[0] || strlen(seeds) + strlen(m->peer) + 2 >= sizeof seeds)
            continue;
        if (seeds[0])
            strcat(seeds, ",");
        strcat(seeds, m->peer);
    }
    if (!seeds[0] || !strcmp(seeds, C.seeds))
        return;
    char old[sizeof C.seeds];
    snprintf(old, sizeof old, "%s", C.seeds);
    snprintf(C.seeds, sizeof C.seeds, "%s", seeds);
    if (node_save() != 0) {
        say("cannot write %s (the seeds stay as they were; tried again in 10 s)", C.nodefile);
        snprintf(C.seeds, sizeof C.seeds, "%s", old);
        retry_ns = now + 10000 * MS;
        return;
    }
    retry_ns = 0;
}

/* ------------------------------------------------------------------ the loop */

static void *cluster_main(void *arg)
{
    (void)arg;
    struct pollfd *pf = NULL;
    size_t pfcap = 0;
    while (!atomic_load(&C.stop)) {
        while (C.stall_loop && access(C.stallloopfile, F_OK) == 0 && !atomic_load(&C.stop))
            usleep(10000); /* tests: a stalled cluster loop (stall_loop_file) */
        uint64_t now = iso_now_ns();
        loop_check(now, now);
        dw_collect();
        vmsg_flush();
        if (C.r) {
            if (!raft_held())
                raft_tick(C.r, now);
            pump();
            if (C.r && !C.sync_since && raft_log_floor_due(C.log, raft_get_commit(C.r), now))
                sync_round();
            if (C.r)
                sync_stall_check();
        }
        copy_flush(now, 0);
        /* the copy moved while an admin op's read barrier waits for it: the users watch is told now, not at the next
         * tick (100 ms), so the barrier (cluster_users_through) passes one loop pass after the entry applied here.
         * Only then: users_push scans every user, which a loop pass per applied entry need not pay otherwise. */
        if (C.sm.applied != C.uw_seen &&
            (C.push_every_apply || atomic_load_explicit(&g_uw_want, memory_order_relaxed) > C.uw_at))
            users_push();
        if (C.push_every_apply) { /* tests: the 100 ms duty falls into this pass, wherever a replay stands */
            vol_watch_duty();
            shared_watch_duty();
        }
        if (atomic_exchange_explicit(&C.gasp_req, 0, memory_order_acq_rel))
            send_failstop_beat(now);
        if (C.gasp_wait_ns && now >= C.gasp_wait_deadline)
            gasp_finish();
        if (now >= C.next_hb || (now >= C.next_duty && atomic_exchange(&g_beat_soon, 0)) ||
            (atomic_load(&g_beat_now) && since(now, C.hb_ns) >= BEAT_NOW_NS)) {
            atomic_store(&g_beat_now, 0); /* before the report is taken: what comes after it asks for another one */
            uint32_t hb = settings()->heartbeat_ms;
            C.next_hb = now + (uint64_t)(hb < 10 ? 10 : hb) * MS;
            heartbeat(now);
        }
        if (now >= C.next_duty) {
            C.next_duty = now + 100 * MS;
            leader_duties(now);
            watch_duty(now);
            vol_watch_duty();
            shared_watch_duty();
            settings_watch_duty();
            users_duty(now);
            seeds_refresh(now);
            if (atomic_load(&C.copy_drive) && !C.sync_since && C.r && raft_get_role(C.r) == RAFT_LEADER &&
                C.sm.initialised) {
                struct meta_entry e; /* copy_hold: an entry that changes nothing, one more applied batch */
                meta_entry_init(&e);
                meta_op_settings(&e, settings(), C.sm.settings_version);
                (void)propose(&e, 0, 0, 0);
            }
            for (size_t i = 0; i < C.nconns; i++) {
                struct conn *c = C.conns[i];
                if ((c->state != CS_READY && since(now, c->opened_ns) > HANDSHAKE_NS) ||
                    (c->join && since(now, c->opened_ns) > JOIN_NS))
                    c->dead = 1;
            }
            cluster_metrics_publish(now);
            if (atomic_load_explicit(&g_ui_hb_on, memory_order_acquire) &&
                (!g_ui_hb_cur || now >= g_ui_hb_next_ns)) {
                cluster_ui_hb_publish(now);
                g_ui_hb_next_ns = now + 250 * MS;
            }
        }
        if (!C.copy_lag_ns || since(mono_ns(), C.pushed_ns) >= C.copy_lag_ns)
            copy_publish(); /* whatever moved the copy since the last round: an apply, an install, the watch stream */
        size_t n0 = C.nconns;
        if (pfcap < n0 + 3) {
            pfcap = (n0 + 3) * 2;
            pf = realloc(pf, pfcap * sizeof *pf);
            if (!pf)
                oom();
        }
        pf[0] = (struct pollfd){C.lfd, POLLIN, 0};
        pf[1] = (struct pollfd){C.stop_pipe[0], POLLIN, 0};
        pf[2] = (struct pollfd){C.dw_pipe[0], POLLIN, 0};
        int any_tls_in = 0;
        for (size_t i = 0; i < n0; i++) {
            struct conn *c = C.conns[i];
            short ev = POLLIN;
            if (c->state == CS_CONNECTING || c->wb.len > c->wb.off || (c->tls && tsdb_tls_has_pending_out(c->tls)))
                ev |= POLLOUT;
            if (conn_tls_want_read(c))
                any_tls_in = 1;
            pf[i + 3] = (struct pollfd){c->fd, ev, 0};
        }
        int timeout = any_tls_in ? 0 : 50;
        if (C.r && timeout > 0) {
            uint64_t d = raft_next_deadline(C.r);
            if (d != UINT64_MAX)
                timeout = d <= now ? 0 : (d - now) / MS + 1 < 50 ? (int)((d - now) / MS + 1) : 50;
        }
        if (atomic_load(&g_beat_now)) { /* set after this: its byte in the pipe ends the poll */
            uint64_t ago = since(now, C.hb_ns);
            int rem = ago >= BEAT_NOW_NS ? 0 : (int)((BEAT_NOW_NS - ago) / MS + 1);
            if (rem < timeout)
                timeout = rem;
        }
        if (C.gasp_wait_ns) {
            int rem = C.gasp_wait_deadline <= now ? 0 : (int)((C.gasp_wait_deadline - now) / MS + 1);
            if (rem < timeout)
                timeout = rem;
        }
        uint64_t pt = iso_now_ns();
        loop_check(pt, pt + (uint64_t)timeout * MS);
        int rc = poll(pf, n0 + 3, timeout);
        if (rc < 0 && errno != EINTR)
            fail_stop("poll: %s", strerror(errno));
        pt = iso_now_ns();
        loop_check(pt, pt); /* a stop in the poll is counted before conn_read records what came meanwhile */
        if (rc > 0 && (pf[1].revents & POLLIN)) {
            char drain[32];
            while (read(C.stop_pipe[0], drain, sizeof drain) > 0)
                ;
        }
        async_reply_drain();
        if (rc > 0 && (pf[0].revents & POLLIN)) {
            for (int k = 0; k < 64 && C.nconns < MAX_CONNS; k++) {
                int fd = accept4(C.lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (fd < 0)
                    break;
                int one = 1;
                setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
                conn_new(fd, 0);
            }
        }
        for (size_t i = 0; i < n0; i++) {
            struct conn *c = C.conns[i];
            short re = rc > 0 ? pf[i + 3].revents : 0;
            if (c->dead)
                continue;
            if (c->state == CS_CONNECTING && (re & (POLLOUT | POLLERR | POLLHUP))) {
                int err = 0;
                socklen_t el = sizeof err;
                if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &el) != 0 || err) {
                    c->dead = 1;
                    continue;
                }
                conn_start_client_hs(c);
                if (c->dead)
                    continue;
            }
            if ((re & (POLLIN | POLLHUP | POLLERR)) || conn_tls_want_read(c))
                conn_read(c);
        }
        /* everything queued this round goes out now; then the dead links go */
        for (size_t i = 0; i < C.nconns; i++) {
            struct conn *c = C.conns[i];
            if (!c->dead && c->state != CS_CONNECTING &&
                (c->wb.len > c->wb.off || (c->tls && tsdb_tls_has_pending_out(c->tls))))
                conn_write(c);
        }
        for (size_t i = 0; i < C.nconns; i++) {
            struct conn *c = C.conns[i];
            if (c->dead && c->join) {
                c->join = 0;
                admin_reply(c->join_cli, c->join_reqid, CLUSTER_ERR_UNREACHABLE, NULL, 0);
            }
        }
        size_t k = 0;
        for (size_t i = 0; i < C.nconns; i++) {
            if (C.conns[i]->dead)
                conn_free(C.conns[i]);
            else
                C.conns[k++] = C.conns[i];
        }
        C.nconns = k;
    }
    gasp_finish();
    copy_flush(iso_now_ns(), 1);
    free(pf);
    return NULL;
}

int cluster_start(const struct cluster_cfg *cfg)
{
    memset(&C, 0, sizeof C);
    nopen_sent = 0;
    open_sent_rot = 0;
    open_sent_term = 0;
    ndisk_sent = 0;
    disk_sent_rot = 0;
    disk_sent_term = 0;
    atomic_store(&g_users_ok, cl_mutant() == CLM_CAUGHTUPEARLY);
    atomic_store_explicit(&g_hb_failstop, 0, memory_order_relaxed);
    atomic_store_explicit(&g_hb_fill_pct, 0xff, memory_order_relaxed);
    atomic_store_explicit(&g_young_high_pct, 0, memory_order_relaxed);
    atomic_store_explicit(&g_self_full, 0, memory_order_relaxed);
    g_set_seen = 0;
    g_set_ver = 0;
    memset(&g_set_last, 0, sizeof g_set_last);
    pthread_mutex_lock(&g_sw_mu);
    for (int i = 0; i < CLUSTER_SETTINGS_WATCH_MAX; i++)
        g_sw[i].seen_ver = 0;
    pthread_mutex_unlock(&g_sw_mu);
    atomic_store_explicit(&g_fill_override_active, 0, memory_order_relaxed);
    pthread_mutex_lock(&g_disk_tot_mu);
    g_disk_tot_valid = 0;
    memset(g_disk_tot, 0, sizeof g_disk_tot);
    pthread_mutex_unlock(&g_disk_tot_mu);
    creport_section_unregister(HBS_BUILD);
    member_builds_clear();
    atomic_store_explicit(&g_cluster_version, 0, memory_order_release);
    atomic_store_explicit(&g_builds_mixed, 0, memory_order_release);
    atomic_store_explicit(&g_builds_mixed_since_ns, 0, memory_order_release);
#ifdef TSDB_TEST_BUMP
    g_test_bump_logged = 0;
#endif
    if (cfg->witness)
        atomic_store_explicit(&g_hb_opening, 0, memory_order_relaxed);
    if (cfg->secret_len < CLUSTER_SECRET_MIN || cfg->secret_len > CLUSTER_SECRET_MAX) {
        fprintf(stderr, "tsdbd: cluster: the secret must have %d to %d bytes\n", CLUSTER_SECRET_MIN,
                CLUSTER_SECRET_MAX);
        return -1;
    }
    if (!cfg->peer_advertise || !cfg->peer_advertise[0] || strlen(cfg->peer_advertise) >= META_ADDR_MAX ||
        strlen(cfg->advertise) >= META_ADDR_MAX || strlen(cfg->rack) >= META_RACK_MAX ||
        strlen(cfg->power_feed) >= META_FEED_MAX || strlen(cfg->bmc) >= META_BMC_MAX || !cfg->state_dir ||
        !cfg->state_dir[0] || strlen(cfg->state_dir) >= sizeof C.metadir ||
        (cfg->data_dir && strlen(cfg->data_dir) >= sizeof C.dir)) {
        fprintf(stderr, "tsdbd: cluster: an address, the rack, the power feed, the BMC, the state directory or the "
                        "data directory is missing or too long\n");
        return -1;
    }
    if (cfg->data_dir && cfg->data_dir[0])
        snprintf(C.dir, sizeof C.dir, "%s", cfg->data_dir);
    snprintf(C.adv, sizeof C.adv, "%s", cfg->advertise);
    snprintf(C.padv, sizeof C.padv, "%s", cfg->peer_advertise);
    snprintf(C.rack, sizeof C.rack, "%s", cfg->rack);
    snprintf(C.feed, sizeof C.feed, "%s", cfg->power_feed);
    snprintf(C.bmc, sizeof C.bmc, "%s", cfg->bmc);
    C.witness = cfg->witness != 0;
    C.no_vote = cfg->no_vote != 0;
    C.loop_gated = cfg->loop_gated != 0;
    C.rb_off = cfg->read_barrier_off != 0;
    g_shwatch_applied = UINT64_MAX;
    g_shwatch_pushed_stale = -1;
    g_sh_nlast_grant = 0;
    g_sh_nfault_vol = 0;
    C.peer_tls_srv = cfg->peer_tls_srv;
    C.peer_tls_cli = cfg->peer_tls_cli;
    if (cfg->peer_tls_cli)
        cluster_set_admin_tls(cfg->peer_tls_cli);
    memcpy(C.secret, cfg->secret, cfg->secret_len);
    C.secret_len = cfg->secret_len;
    snprintf(C.metadir, sizeof C.metadir, "%s", cfg->state_dir);
    snprintf(C.logdir, sizeof C.logdir, "%s/raft", C.metadir);
    snprintf(C.nodefile, sizeof C.nodefile, "%s/NODE", C.metadir);
    snprintf(C.snapfile, sizeof C.snapfile, "%s/snapshot", C.metadir);
    snprintf(C.identfile, sizeof C.identfile, "%s/IDENT", C.metadir);
    snprintf(C.pendfile, sizeof C.pendfile, "%s/snapshot.install", C.metadir);
    snprintf(C.copyfile, sizeof C.copyfile, "%s/copy", C.metadir);
    snprintf(C.retiredfile, sizeof C.retiredfile, "%s/retired", C.metadir);
    snprintf(C.stallfile, sizeof C.stallfile, "%s/stall", C.metadir);
    snprintf(C.holdopensfile, sizeof C.holdopensfile, "%s/holdopens", C.metadir);
    snprintf(C.holdraftfile, sizeof C.holdraftfile, "%s/holdraft", C.metadir);
    snprintf(C.holdtermfile, sizeof C.holdtermfile, "%s/holdterm", C.metadir);
    snprintf(C.holdapplyfile, sizeof C.holdapplyfile, "%s/holdapply", C.metadir);
    snprintf(C.holdcopyfile, sizeof C.holdcopyfile, "%s/holdcopy", C.metadir);
    snprintf(C.holdrecsfile, sizeof C.holdrecsfile, "%s/holdrecs", C.metadir);
    snprintf(C.faildirsyncfile, sizeof C.faildirsyncfile, "%s/faildirsync", C.metadir);
    snprintf(C.stallloopfile, sizeof C.stallloopfile, "%s/stallloop", C.metadir);
    snprintf(C.holdusersfile, sizeof C.holdusersfile, "%s/holdusers", C.metadir);
    snprintf(C.holdisrfile, sizeof C.holdisrfile, "%s/holdisr", C.metadir);
    snprintf(C.dropfencefile, sizeof C.dropfencefile, "%s/dropfence", C.metadir);
    snprintf(C.voltracefile, sizeof C.voltracefile, "%s/voltrace", C.metadir);
    snprintf(C.drophbfile, sizeof C.drophbfile, "%s/drophb", C.metadir);
    snprintf(C.losereadyfile, sizeof C.losereadyfile, "%s/loseready", C.metadir);
    snprintf(C.holdreplyfile, sizeof C.holdreplyfile, "%s/holdreply", C.metadir);
    snprintf(C.replayreplyfile, sizeof C.replayreplyfile, "%s/replayreply", C.metadir);
    snprintf(C.volcmdfile, sizeof C.volcmdfile, "%s/volcmd", C.metadir);
    snprintf(C.setopfile, sizeof C.setopfile, "%s/setop", C.metadir);
    snprintf(C.hbopeningfile, sizeof C.hbopeningfile, "%s/hbopening", C.metadir);
    snprintf(C.hbfailstopfile, sizeof C.hbfailstopfile, "%s/hbfailstop", C.metadir);
    snprintf(C.nodeholdfile, sizeof C.nodeholdfile, "%s/nodehold", C.metadir);
    snprintf(C.stripewholefile, sizeof C.stripewholefile, "%s/stripewhole", C.metadir);
    snprintf(C.failfile, sizeof C.failfile, "%s/failsync", C.metadir);
    snprintf(C.fillpctfile, sizeof C.fillpctfile, "%s/fillpct", C.metadir);
    test_knobs();
#ifdef TSDB_TEST_HOOKS
    snprintf(C.clockdelayfile, sizeof C.clockdelayfile, "%s/clockdelay", C.metadir);
    pthread_mutex_lock(&g_vm_mu);
    g_vm_on = C.versions_mixed_file;
    snprintf(g_vm_file, sizeof g_vm_file, "%s/versionsmixed", C.metadir);
    pthread_mutex_unlock(&g_vm_mu);
#endif
    atomic_store_explicit(&g_fill_override_active, (C.fill_pct_override >= 0 || C.fill_pct_file) ? 1 : 0,
                          memory_order_release);
    if (C.fill_pct_override >= 0)
        cluster_set_fill_pct((uint8_t)C.fill_pct_override);
    if (C.users_probe)
        cluster_set_users_watch(users_probe_watch, NULL);
    meta_init(&C.sm);
    meta_init(&C.wsm);
    /* Validate meta/NODE, metadata snapshots/copy, and raft/ versions strictly read-only BEFORE mkdir, fchmod,
     * ident_load(), node_save(), or raft_log_open() can create or modify any file in --state-dir. */
    {
        char verr[2048];
        if (cluster_check_state_versions(C.metadir, verr, sizeof verr) != 0) {
            fprintf(stderr, "tsdbd: cluster: %s\n", verr);
            return -1;
        }
    }
    if (mkdir(C.metadir, 0700) != 0 && errno != EEXIST) {
        fprintf(stderr, "tsdbd: cluster: cannot make %s: %s\n", C.metadir, strerror(errno));
        return -1;
    }
    /* The parent of the state directory is made durable: a new directory's name lives there, and one that is there already may
     * have been made by a process that died before this. */
    if (ondisk_parent(C.metadir, "parent@state") != 0)
        return -1;
    /* The state directory and its snapshots carry every cluster user's SCRAM verifiers (salt, stored_key, server_key),
     * so they get the same owner-only mode as standalone USERS (0700 / 0600); tighten existing files on reopen. */
    {
        int dfd = open(C.metadir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        struct stat st;
        if (dfd < 0 || fstat(dfd, &st) != 0) {
            fprintf(stderr, "tsdbd: cluster: cannot open %s: %s\n", C.metadir, strerror(errno));
            if (dfd >= 0)
                close(dfd);
            return -1;
        }
        if (st.st_mode & 077) {
            if (fchmod(dfd, 0700) != 0) {
                fprintf(stderr, "tsdbd: cluster: %s has mode %03o (accessible to group or others) and cannot be set to "
                                "0700: %s\n",
                        C.metadir, (unsigned)(st.st_mode & 0777), strerror(errno));
                close(dfd);
                return -1;
            }
            fprintf(stderr, "tsdbd: cluster: %s had mode %03o: set to 0700\n", C.metadir,
                    (unsigned)(st.st_mode & 0777));
        }
        close(dfd);
        const char *const files[] = {C.identfile, C.nodefile, C.snapfile, C.pendfile, C.copyfile, C.retiredfile};
        for (size_t i = 0; i < sizeof files / sizeof files[0]; i++) {
            int fd = open(files[i], O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
            if (fd < 0) {
                if (errno == ENOENT)
                    continue;
                fprintf(stderr, "tsdbd: cluster: cannot open %s: %s\n", files[i], strerror(errno));
                return -1;
            }
            if (fstat(fd, &st) != 0) {
                fprintf(stderr, "tsdbd: cluster: cannot stat %s: %s\n", files[i], strerror(errno));
                close(fd);
                return -1;
            }
            if (S_ISREG(st.st_mode) && (st.st_mode & 077)) {
                if (fchmod(fd, 0600) != 0) {
                    fprintf(stderr, "tsdbd: cluster: %s has mode %03o (readable by others) and cannot be set to 0600: "
                                    "%s\n",
                            files[i], (unsigned)(st.st_mode & 0777), strerror(errno));
                    close(fd);
                    return -1;
                }
                fprintf(stderr, "tsdbd: cluster: %s had mode %03o: set to 0600\n", files[i],
                        (unsigned)(st.st_mode & 0777));
            }
            close(fd);
        }
    }
#ifdef __linux__
    {
        /* M11: the Raft log lives on a local disk only. A pool rollback reverts a log on NFS together with the volumes,
         * and a hung sync on a hard mount freezes the leader for a whole outage. */
        struct statfs sf;
        if (statfs(C.metadir, &sf) == 0 && (sf.f_type == 0x6969 /* NFS */ || sf.f_type == 0xFF534D42 /* CIFS */)) {
            fprintf(stderr, "tsdbd: cluster: --state-dir %s is on a network file system: the Raft log must be on a "
                            "local disk (design-ha-modes.md M11)\n", C.metadir);
            return -1;
        }
    }
#endif
    iso_log_quiet = getenv("TSDB_CLUSTER_RAFT_LOG") == NULL; /* the core's INFO and WARN lines, on request */
    char err[2048];
    if (ident_load(err, sizeof err) != 0) {
        fprintf(stderr, "tsdbd: cluster: %s\n", err);
        return -1;
    }
    int got = node_load(err, sizeof err);
    if (got < 0) {
        fprintf(stderr, "tsdbd: cluster: %s\n", err);
        return -1;
    }
    if (got) {
        /* metadata of another snapshot version (a cluster made by another preview build) is refused before anything
         * reads its log or NODE is written again, with the line that names both versions; a log without either image
         * names them at its first entry (meta_entry_older, apply_entry) */
        if (image_other_version(C.snapfile, err, sizeof err) || image_other_version(C.copyfile, err, sizeof err)) {
            fprintf(stderr, "tsdbd: cluster: %s\n", err);
            return -1;
        }
        if (image_level_above(C.snapfile, err, sizeof err) || image_level_above(C.copyfile, err, sizeof err) ||
            image_level_above(C.pendfile, err, sizeof err)) {
            fprintf(stderr, "tsdbd: cluster: %s\n", err);
            return -1;
        }
        C.have_node = 1;
        C.incarnation++;
        if (node_save() != 0) {
            fprintf(stderr, "tsdbd: cluster: cannot write %s: %s\n", C.nodefile, strerror(errno));
            return -1;
        }
        if (exists(C.retiredfile)) {
            /* a fault of the Raft log ended this identity's voter role (item 3): no core from these files, ever */
            C.retired = C.core_dropped = 1;
            fprintf(stderr, "tsdbd: cluster: %s exists: this node does not boot a Raft core (clear the state "
                            "directory and node add it as a new member to make it a voter again)\n",
                    C.retiredfile);
        } else if (exists(C.snapfile) || exists(C.logdir)) {
            if (core_boot(err, sizeof err) != 0) {
                fprintf(stderr, "tsdbd: cluster: cannot start the Raft core: %s\n", err);
                return -1;
            }
            C.probe_at_start = 1;
        }
        if (exists(C.copyfile)) {
            /* the copy of the last run, served stale until a watch stream (or, for a voter, its core) confirms it
             * (item 8) */
            uint8_t *img = NULL;
            size_t n = 0;
            struct meta_state t;
            meta_init(&t);
            if (load_image(C.copyfile, &t, &img, &n, err, sizeof err) != 0) {
                fprintf(stderr, "tsdbd: cluster: %s\n", err);
                return -1;
            }
            free(img);
            C.copy_applied = t.applied;
            C.copy_gen = t.restore_gen;
            if (!C.r) {
                meta_free(&C.sm);
                C.sm = t;
                C.copy_stale = 1;
            } else if (state_after(&t, &C.sm)) {
                C.cpy = t; /* a voter: its core has applied less since the restart than it had */
                C.cpy_on = 1;
            } else {
                meta_free(&t);
            }
        }
    }
    /* Synchronous pre-thread startup check: refuse --role storage before starting any cluster threads or sending any
     * heartbeats if the persisted metadata state still lists this member as a log replica. */
    if (cfg->refuse_log_replicas && C.have_node) {
        int allow_test = 0;
#ifdef TSDB_TEST_HOOKS
        const char *ct = getenv("TSDB_CLUSTER_TEST");
        allow_test = ct && strstr(ct, "allow_storage_start=1") != NULL;
#endif
        uint32_t fvol = 0;
        char fname[META_NAME_MAX] = "";
        uint32_t nrep = allow_test ? 0 : member_holds_log_replica(view_state(), C.id, &fvol, fname, sizeof fname);
        if (nrep > 0) {
            fprintf(stderr,
                    "tsdbd: --role storage refused: this member still holds %" PRIu32
                    " log replica%s (e.g. volume %" PRIu32 " '%s'); move log replicas off first with "
                    "'tsdb cluster volume move --log' before restarting with --role storage\n",
                    nrep, nrep == 1 ? "" : "s", fvol, fname);
            if (C.r) {
                raft_free(C.r);
                C.r = NULL;
            }
            if (C.log) {
                raft_log_close(C.log);
                C.log = NULL;
            }
            meta_free(&C.sm);
            meta_free(&C.wsm);
            if (C.cpy_on) {
                meta_free(&C.cpy);
                C.cpy_on = 0;
            }
            close(cfg->peer_fd);
            return -1;
        }
    }
    C.lfd = cfg->peer_fd;
    if (pipe2(C.stop_pipe, O_CLOEXEC | O_NONBLOCK) != 0) {
        fprintf(stderr, "tsdbd: cluster: pipe: %s\n", strerror(errno));
        return -1;
    }
    int fl = fcntl(C.lfd, F_GETFL);
    fcntl(C.lfd, F_SETFL, fl | O_NONBLOCK);
    /* said before the thread starts: from then on C belongs to it (an INIT may already be changing it) */
    if (C.have_node) {
        fprintf(stderr, "tsdbd: cluster: node %" PRIu32 ", incarnation %" PRIu64 ", %s\n", C.id, C.incarnation,
                C.r ? "in the metadata group" : "following a watch stream");
        if (C.no_vote && C.r) {
            const raft_member *rm = raft_config_find(raft_get_config(C.r), C.id);
            if (rm && !rm->learner)
                fprintf(stderr,
                        "tsdbd: cluster: warning: node %" PRIu32
                        " started without the coordinator role (voter_ok=0) while still in the Raft voter config; "
                        "add ',coordinator' to --role if this node should keep voting\n",
                        C.id);
        }
    } else
        fprintf(stderr, "tsdbd: cluster: in no cluster yet (tsdb cluster init, or node add from a member)\n");
    if (dw_start() != 0) {
        fprintf(stderr, "tsdbd: cluster: cannot start the disk worker\n");
        return -1;
    }
    pthread_once(&g_gasp_once, gasp_cv_init);
    pthread_mutex_lock(&g_gasp_mu);
    C.gasp_done = 0;
    g_gasp_running = 1;
    pthread_mutex_unlock(&g_gasp_mu);
    pthread_mutex_lock(&g_async_mu);
    g_async_running = 1;
    pthread_mutex_unlock(&g_async_mu);
    (void)creport_progress_register();
    (void)disks_creport_register(); /* decode HBS_DISKS on every member, witnesses included (for leader propose_disks) */
    (void)creport_section(HBS_BUILD, hbs_build_encode, hbs_build_decode, hbs_build_free, hbs_build_format);
    g_clock_seq = 0;
    g_clock_last_seq = 0;
    clock_peers_clear();
    if (!C.no_hbs_clock)
        (void)creport_section(HBS_CLOCK, clock_sec_encode, clock_sec_decode, clock_sec_free, NULL);
    cheal_start();
    cbackup_start();
    /* Capture committed disks from the freshest persisted state (view_state: max of snapshot and copy) synchronously
     * before cluster_start returns so disks_start() sees STORE_ADD/STORE_CLASS/DESTROYED immediately on restart. */
    init_disks_capture(view_state(), C.have_node ? C.id : 0);
    atomic_store_explicit(&g_cluster_version, meta_cluster_version(view_state()), memory_order_release);
    if (pthread_create(&C.th, NULL, cluster_main, NULL) != 0) {
        cbackup_stop();
        cheal_stop();
        creport_section_unregister(HBS_CLOCK);
        pthread_mutex_lock(&g_gasp_mu);
        g_gasp_running = 0;
        pthread_mutex_unlock(&g_gasp_mu);
        fprintf(stderr, "tsdbd: cluster: cannot start its thread\n");
        return -1;
    }
    C.running = 1;
#ifdef TSDB_TEST_HOOKS
    creport_test_init(C.metadir);
#endif
    if ((C.dir[0] && C.fill_pct_override < 0) || C.fill_pct_file) {
        pthread_once(&g_fill_once, fill_cv_init);
        pthread_mutex_lock(&g_fill_mu);
        g_fill_stop = 0;
        pthread_mutex_unlock(&g_fill_mu);
        char *fdir = strdup(C.dir[0] ? C.dir : "");
        if (fdir && pthread_create(&C.fill_th, NULL, fill_probe_main, fdir) == 0)
            C.fill_th_on = 1;
        else
            free(fdir);
    }
    if (C.copy_hold && pthread_create(&C.copy_hold_th, NULL, cc_hold_main, (void *)(uintptr_t)C.copy_hold) != 0)
        C.copy_hold = 0;
    if (C.copy_probe && pthread_create(&C.copy_probe_th, NULL, copy_probe_main, NULL) != 0)
        C.copy_probe = 0;
    return 0;
}

static int g_vh_valid;

void cluster_stop(void)
{
    if (!C.running)
        return;
    if (C.peer_tls_cli)
        cluster_set_admin_tls(NULL);
    pthread_mutex_lock(&g_gasp_mu);
    g_gasp_running = 0;
    pthread_cond_broadcast(&g_gasp_cv);
    pthread_mutex_unlock(&g_gasp_mu);
    atomic_store(&C.stop, 1);
    ssize_t w = write(C.stop_pipe[1], "x", 1);
    (void)w;
    pthread_join(C.th, NULL);
    cbackup_quit_role();
    cbackup_stop();
    restore_stop();
    cheal_stop();
    cprepare_reset();
    g_vh_valid = 0;
    if (C.fill_th_on) {
        pthread_mutex_lock(&g_fill_mu);
        g_fill_stop = 1;
        pthread_cond_broadcast(&g_fill_cv);
        pthread_mutex_unlock(&g_fill_mu);
        pthread_join(C.fill_th, NULL);
        C.fill_th_on = 0;
    }
    atomic_store_explicit(&g_hb_opening, 0, memory_order_relaxed);
    atomic_store_explicit(&g_hb_failstop, 0, memory_order_relaxed);
    atomic_store_explicit(&g_hb_fill_pct, 0xff, memory_order_relaxed);
    atomic_store_explicit(&g_young_high_pct, 0, memory_order_relaxed);
    atomic_store_explicit(&g_self_full, 0, memory_order_relaxed);
    g_set_seen = 0;
    g_set_ver = 0;
    memset(&g_set_last, 0, sizeof g_set_last);
    pthread_mutex_lock(&g_sw_mu);
    for (int i = 0; i < CLUSTER_SETTINGS_WATCH_MAX; i++)
        g_sw[i].seen_ver = 0;
    pthread_mutex_unlock(&g_sw_mu);
    atomic_store_explicit(&g_fill_override_active, 0, memory_order_relaxed);
    pthread_mutex_lock(&g_disk_tot_mu);
    g_disk_tot_valid = 0;
    memset(g_disk_tot, 0, sizeof g_disk_tot);
    pthread_mutex_unlock(&g_disk_tot_mu);
    creport_section_unregister(HBS_BUILD);
    member_builds_clear();
    atomic_store_explicit(&g_cluster_version, 0, memory_order_release);
    atomic_store_explicit(&g_builds_mixed, 0, memory_order_release);
    atomic_store_explicit(&g_builds_mixed_since_ns, 0, memory_order_release);
#ifdef TSDB_TEST_BUMP
    g_test_bump_logged = 0;
#endif
    if (C.copy_hold)
        pthread_join(C.copy_hold_th, NULL);
    if (C.copy_probe)
        pthread_join(C.copy_probe_th, NULL);
    cc_clear(); /* readers that hold one keep it until they put it */
    dw_stop_thread();
    C.running = 0;
    for (size_t i = 0; i < C.nconns; i++)
        conn_free(C.conns[i]);
    free(C.conns);
    held_drop(); /* hold_apply_file: a batch still held at the stop */
    if (C.r)
        raft_free(C.r);
    if (C.log)
        raft_log_close(C.log);
    meta_free(&C.sm);
    meta_free(&C.wsm);
    if (C.cpy_on)
        meta_free(&C.cpy);
    init_disks_capture(NULL, 0);
    disk_propose_state_free();
    ring_reset();
    free(C.snap);
    for (size_t i = 0; i < C.nheard; i++) {
        free(C.heard[i].vols);
        free(C.heard[i].doms);
        free(C.heard[i].fills);
        free(C.heard[i].live_objs);
        creport_heard_clear(&C.heard[i].ext);
    }
    free(C.heard);
    free(C.div_acked);
    C.div_acked = NULL;
    C.ndiv_acked = C.div_acked_cap = 0;
    pthread_mutex_lock(&g_cm_mu);
    memset(&g_cm_snap, 0, sizeof g_cm_snap);
    g_cm_lease_until = 0;
    g_cm_valid = 0;
    pthread_mutex_unlock(&g_cm_mu);
    cluster_ui_hb_clear();
    g_swap_xfer_ns = 0;
    free(C.addrs);
    for (size_t i = 0; i < C.npend; i++) {
        free(C.pend[i].user);
        free(C.pend[i].text);
    }
    free(C.pend);
    free(C.pend_text);
    buf_free(&C.fb);
    pthread_mutex_lock(&g_async_mu);
    g_async_running = 0;
    struct cl_async_reply *ar = g_async_head;
    g_async_head = g_async_tail = NULL;
    pthread_mutex_unlock(&g_async_mu);
    while (ar) {
        struct cl_async_reply *nx = ar->next;
        free(ar->text);
        free(ar);
        ar = nx;
    }
    close(C.lfd);
    close(C.stop_pipe[0]);
    close(C.stop_pipe[1]);
    creport_section_unregister(HBS_CLOCK);
    clock_peers_clear();
    cluster_set_fills(NULL, 0);
    ret_cands_clear();
#ifdef TSDB_TEST_HOOKS
    pthread_mutex_lock(&g_vm_mu);
    g_vm_on = 0;
    g_vm_file[0] = '\0';
    pthread_mutex_unlock(&g_vm_mu);
#endif
}

/* ------------------------------------------------------------------ cluster_int.h (R4's files) */

void cl_say(const char *fmt, ...)
{
    char b[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(b, sizeof b, fmt, ap);
    va_end(ap);
    say("%s", b);
}

uint64_t cl_now_ns(void) { return mono_ns(); }

uint32_t cl_self(void) { return C.id; }

int cl_leading(void) { return C.r && raft_get_role(C.r) == RAFT_LEADER && C.sm.initialised; }

uint64_t cl_term(void) { return C.r ? (uint64_t)raft_get_term(C.r) : 0; }
int cl_term_applied(void) { return C.r && C.sm.applied_term == raft_get_term(C.r); }

uint64_t cl_leader_age_ns(uint64_t now) { return cl_leading() ? since(now, C.leader_since) : 0; }

uint32_t cl_lease_ms(void) { return settings()->lease_ms; }

int cl_promo_running(uint32_t vol) { return promo_find(vol) != NULL; }
int cl_lose_ready(void) { return C.lose_ready && access(C.losereadyfile, F_OK) == 0; }

const char *cl_leader_peer(void) { return leader_peer(); }

uint32_t cl_leader_id(void) { return C.r ? (uint32_t)raft_get_leader(C.r) : C.hint_leader; }

int cl_member_opening(uint32_t id)
{
    if (C.have_node && id == C.id)
        return atomic_load_explicit(&g_hb_opening, memory_order_relaxed) != 0;
    const struct heard *h = heard_get(id);
    return h && h->opening != 0;
}

int cl_raft_transfer_best(uint64_t now, uint32_t *to_out)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return -1;
    const raft_config *cfg = raft_get_config(C.r);
    raft_id best = 0;
    raft_index best_match = 0;
    for (unsigned i = 0; cfg && i < cfg->n; i++) {
        raft_progress pr;
        if (cfg->m[i].learner || cfg->m[i].id == C.id || !raft_get_progress(C.r, cfg->m[i].id, &pr))
            continue;
        uint32_t vid = (uint32_t)cfg->m[i].id;
        const struct meta_member *mb = meta_member(&C.sm, vid);
        const struct heard *vh = heard_get(vid);
        if (!mb || mb->state != META_UP || !(mb->flags & META_MF_VOTER_OK) ||
            (vh && vh->have_flags && !(vh->flags & META_MF_VOTER_OK)) || (vh && vh->core_dropped) ||
            !heard_fresh(vid, now))
            continue;
        if (!best || pr.match > best_match || (pr.match == best_match && cfg->m[i].id < best)) {
            best = cfg->m[i].id;
            best_match = pr.match;
        }
    }
    if (!best)
        return -1;
    iso_err rc = raft_transfer(C.r, best);
    if (rc == ISO_ERR_BUSY)
        return 1;
    if (rc != ISO_OK)
        return -1;
    pump();
    if (to_out)
        *to_out = (uint32_t)best;
    return 0;
}

int cl_raft_quorum_without(uint32_t node, uint64_t now, char *why, size_t wn)
{
    if (!C.r || raft_get_role(C.r) != RAFT_LEADER)
        return 0;
    const raft_config *cfg = raft_get_config(C.r);
    unsigned nvoters = 0, live = 0;
    int node_is_voter = 0;
    uint32_t down = 0;
    uint64_t to = (uint64_t)settings()->node_timeout_ms * MS;
    for (unsigned i = 0; cfg && i < cfg->n; i++) {
        if (cfg->m[i].learner)
            continue;
        uint32_t vid = (uint32_t)cfg->m[i].id;
        nvoters++;
        if (vid == node) {
            node_is_voter = 1;
            continue;
        }
        int ok = 0;
        if (vid == C.id) {
            ok = 1;
        } else {
            /* A voter counts as live by the core's own progress too: a node whose core was dropped still heartbeats.
             * last_heard_ns != 0: silence_ns of a voter that never answered THIS leader runs from the election, so
             * after a failover it is small for a dead old leader, whose last heartbeat is still fresh in `heard`. */
            raft_progress pr;
            const struct meta_member *mb = meta_member(&C.sm, vid);
            const struct heard *vh = heard_get(vid);
            ok = mb && mb->state == META_UP && (mb->flags & META_MF_VOTER_OK) && !(vh && vh->core_dropped) &&
                 heard_fresh(vid, now) && raft_get_progress(C.r, vid, &pr) &&
                 (pr.last_heard_ns != 0 || cl_mutant() == CLM_PREPARENOHEARD) && pr.silence_ns < to;
        }
        if (ok)
            live++;
        else if (!down)
            down = vid;
    }
    if (!node_is_voter)
        return 0;
    if (live < nvoters / 2 + 1) {
        if (down)
            snprintf(why, wn,
                     "the metadata group would have %u of %u voters without node %" PRIu32 " (voter %" PRIu32
                     " is down or not heard)",
                     live, nvoters, node, down);
        else
            snprintf(why, wn, "the metadata group has only %u voter%s: without node %" PRIu32 " it has no majority",
                     nvoters, nvoters == 1 ? "" : "s", node);
        return -1;
    }
    return 0;
}

const struct meta_state *cl_meta(void) { return &C.sm; }

const char *cl_state_dir(void) { return C.metadir; }

int cl_leader_settled(uint64_t now) { return leader_settled(now); }

static const struct cluster_report *cl_own_report(uint64_t now)
{
    static struct cluster_report own;
    static uint64_t own_now;
    if (!g_vh_valid || own_now != now) {
        memset(&own, 0, sizeof own);
        if (g_reporter)
            g_reporter(g_reporter_arg, &own);
        own_now = now;
        g_vh_valid = 1;
    }
    return &own;
}

int cl_vol_role(uint32_t node, uint32_t vol, uint64_t now)
{
    if (node == C.id) {
        const struct cluster_report *own = cl_own_report(now);
        for (uint32_t j = 0; j < own->nvols && j < CLUSTER_REPORT_VOLS; j++)
            if (own->vols[j].volume == vol)
                return (int)own->vols[j].role;
        return -1;
    }
    if (!heard_fresh(node, now))
        return -1;
    const struct heard *h = heard_get(node);
    for (uint32_t j = 0; h && j < h->nvols; j++)
        if (h->vols[j].v.volume == vol)
            return (int)h->vols[j].v.role;
    return -1;
}

uint64_t cl_member_incarnation(uint32_t node)
{
    if (node == C.id)
        return C.incarnation;
    const struct heard *h = heard_get(node);
    if (h && h->inc)
        return h->inc;
    const struct meta_member *m = meta_member(&C.sm, node);
    return m ? m->incarnation : 0;
}

#ifdef TSDB_TEST_HOOKS
void cl_set_uuid_mutant(const uint8_t uuid[16])
{
    if (!uuid)
        return;
    pthread_mutex_lock(&self_mu);
    memcpy(C.uuid, uuid, 16);
    pthread_mutex_unlock(&self_mu);
    (void)node_save();
}
#endif

int cl_vol_health(uint32_t node, uint32_t vol, uint64_t now, uint64_t *rid_out)
{
    if (rid_out)
        *rid_out = 0;
    if (node == C.id) {
        const struct cluster_report *own = cl_own_report(now);
        for (uint32_t j = 0; j < own->nvols && j < CLUSTER_REPORT_VOLS; j++) {
            if (own->vols[j].volume == vol) {
                if (rid_out)
                    *rid_out = own->vols[j].rid;
                return (int)own->vols[j].health;
            }
        }
        return -1;
    }
    if (!heard_fresh(node, now))
        return -1;
    const struct heard *h = heard_get(node);
    for (uint32_t j = 0; h && j < h->nvols; j++) {
        if (h->vols[j].v.volume == vol) {
            if (rid_out)
                *rid_out = h->vols[j].v.rid;
            return (int)h->vols[j].v.health;
        }
    }
    return -1;
}

uint64_t cl_vol_fault_s(uint32_t node, uint32_t vol, uint64_t now)
{
    if (node != C.id && !heard_fresh(node, now))
        return 0;
    const struct heard *h = heard_get(node); /* this server's own report is there as well (heard_sections) */
    for (uint32_t j = 0; h && j < h->nvols; j++)
        if (h->vols[j].v.volume == vol && h->vols[j].v.health == CL_HEALTH_LOCAL_FAULT && h->vols[j].fault_ns)
            return since(now, h->vols[j].fault_ns) / (1000 * MS);
    return 0;
}

int cl_copy_good(const struct meta_volume *v, uint32_t node, int out_too, uint64_t now)
{
    const struct meta_member *mb = meta_member(&C.sm, node);
    const struct meta_replica *rp = meta_replica(v, node);
    uint64_t rid = 0;
    if (!mb || !rp || !meta_volume_in_isr(v, node) ||
        (mb->state != META_UP && mb->state != META_DRAINING && !(out_too && mb->state == META_OUT)))
        return 0;
    return cl_vol_health(node, v->number, now, &rid) == CL_HEALTH_OK && (!rid || !rp->rid || rid == rp->rid);
}

static int cl_vol_store_id(uint32_t node, uint32_t vol, uint64_t now, uint8_t store_id_out[16])
{
    static struct cluster_report own;
    static uint64_t own_now;
    static int own_valid;
    memset(store_id_out, 0, 16);
    if (node == C.id) {
        if (!own_valid || own_now != now) {
            memset(&own, 0, sizeof own);
            if (g_reporter)
                g_reporter(g_reporter_arg, &own);
            own_now = now;
            own_valid = 1;
        }
        for (uint32_t j = 0; j < own.nvols && j < CLUSTER_REPORT_VOLS; j++) {
            if (own.vols[j].volume == vol) {
                int nz = 0;
                for (int b = 0; b < 16; b++)
                    nz |= own.vols[j].store_id[b];
                if (!nz)
                    return 0;
                memcpy(store_id_out, own.vols[j].store_id, 16);
                return 1;
            }
        }
        return 0;
    }
    if (!heard_fresh(node, now))
        return 0;
    const struct heard *h = heard_get(node);
    for (uint32_t j = 0; h && j < h->nvols; j++) {
        if (h->vols[j].v.volume == vol) {
            int nz = 0;
            for (int b = 0; b < 16; b++)
                nz |= h->vols[j].v.store_id[b];
            if (!nz)
                return 0;
            memcpy(store_id_out, h->vols[j].v.store_id, 16);
            return 1;
        }
    }
    return 0;
}

int cl_heard_fresh(uint32_t id, uint64_t now) { return heard_fresh(id, now); }

/* Whether NODE, heard fresh, still reports STORE as being emptied locally (1) or has not yet reported it as OUT (2),
 * which is the moment right after `disk out`: the node takes the new state from the metadata a heartbeat later. A
 * node that is not heard, or reports no such store, has nothing to drain that the leader could know of. */
int cl_disk_drain_busy(uint32_t node, const uint8_t store_id[16], uint64_t now)
{
    if (!heard_fresh(node, now))
        return 0;
    struct heard *h = heard_get(node);
    const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
    if (!hd)
        return 0;
    for (uint32_t j = 0; j < hd->ndisks; j++) {
        if (memcmp(hd->disks[j].store_id, store_id, 16) != 0)
            continue;
        if (hd->disks[j].state != META_STORE_OUT)
            return 2;
        return (hd->disks[j].dev_flags & HBS_DISK_DF_DRAINING) ? 1 : 0;
    }
    return 0;
}

const struct meta_state *cl_view_meta(void) { return view_state(); }

void cl_self_build_info(struct cluster_build_info *out)
{
    if (!out)
        return;
    memset(out, 0, sizeof *out);
    out->triple[0] = TSDB_COMPAT_DISK;
    out->triple[1] = TSDB_COMPAT_META;
    out->triple[2] = TSDB_COMPAT_PEER;
    out->max_level = (uint32_t)META_LEVEL;
    out->rules_mask = 0;
    out->incarnation = C.incarnation;
    snprintf(out->build, sizeof out->build, "%.*s", CLUSTER_BUILD_MAX, CLUSTER_SELF_BUILD);
}

uint64_t cl_heard_age_ms(uint32_t id, uint64_t now)
{
    if (C.have_node && id == C.id)
        return 0;
    uint64_t last = heard_at(heard_get(id), now);
    if (!last)
        return UINT64_MAX;
    return since(now, last) / MS;
}

int cl_propose(struct meta_entry *e) { return propose(e, 0, 0, 0) == ISO_OK ? 0 : CLUSTER_ERR_RETRY; }

int cl_propose_reply(struct meta_entry *e, uint64_t conn, uint32_t reqid, uint32_t member, const char *ok_text)
{
    free(C.pend_text);
    C.pend_text = NULL;
    if (ok_text && *ok_text) {
        C.pend_text = strdup(ok_text);
        if (!C.pend_text)
            oom();
    }
    iso_err rc = propose(e, conn, reqid, member);
    if (C.pend_text) {
        free(C.pend_text);
        C.pend_text = NULL;
    }
    return rc == ISO_OK ? 0 : CLUSTER_ERR_RETRY;
}

uint64_t cl_wall_ms(void)
{
    struct timespec ts;
    uint64_t ms = clock_gettime(CLOCK_REALTIME, &ts) == 0
                      ? (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull
                      : 1;
    return ms ? ms : 1;
}

int cl_pend_member(uint32_t id) { return pend_member(id); }

uint32_t cl_member_chunk_stores(uint32_t id)
{
    if (id == C.id)
        return atomic_load_explicit(&g_chunk_stores, memory_order_relaxed);
    struct heard *h = heard_get(id);
    return h && h->have_stores ? h->chunk_stores : 0;
}

uint32_t cl_member_adopt_info(uint32_t id, uint32_t *chunk_stores_out)
{
    if (chunk_stores_out)
        *chunk_stores_out = 0;
    if (id == C.id)
        return disks_adopt_info(chunk_stores_out);
    struct heard *h = heard_get(id);
    const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
    if (!hd || hd->adopt_old == 0)
        return 0;
    if (chunk_stores_out)
        *chunk_stores_out = hd->adopt_chunk_stores;
    return hd->adopt_old;
}

int cl_member_adopt_pending(const struct meta_state *sm, uint32_t old_node, uint32_t new_node, uint64_t now)
{
    if (!sm || !old_node || !new_node)
        return 0;
    if (cl_member_adopt_info(new_node, NULL) == old_node)
        return 1;
    const struct meta_member *old_mb = meta_member(sm, old_node);
    if (!old_mb || old_mb->ndisks == 0 || old_mb->state == META_DESTROYED)
        return 0;
    /* Wait for a fresh heartbeat from new_node (e.g. right after Raft failover) when OLD owns disks, so an adopting
     * replacement's HBS_DISKS is never missed while old_node already holds zero positions. */
    if (!cl_heard_fresh(new_node, now))
        return 1;
    if (new_node == C.id) {
        for (uint32_t k = 0; k < old_mb->ndisks && k < META_DISKS_MAX; k++) {
            const struct meta_disk *od = &old_mb->disks[k];
            if (od->state != META_STORE_DESTROYED && disks_has_up_store(od->store_id))
                return 1;
        }
        return 0;
    }
    struct heard *h = heard_get(new_node);
    const struct hbs_disks *hd = h ? creport_heard_get(&h->ext, HBS_DISKS) : NULL;
    if (!hd)
        return 0;
    for (uint32_t k = 0; k < hd->ndisks; k++) {
        const struct hbs_disk_row *r = &hd->disks[k];
        if (r->state != META_STORE_UP)
            continue;
        const struct meta_disk *od = meta_member_disk(old_mb, r->store_id);
        if (od && od->state != META_STORE_DESTROYED)
            return 1;
    }
    return 0;
}

static int cl_member_place_ok(uint32_t node, uint64_t now, int is_stripe, const char **why_out)
{
    const struct meta_member *mb = meta_member(&C.sm, node);
    if (!mb) {
        if (why_out)
            *why_out = "unknown member";
        return 0;
    }
    uint32_t nm = 0;
    struct place_member *pm = build_place_members(now, &nm, NULL, NULL);
    struct place_in in = {
        .sm = &C.sm,
        .members = pm,
        .nmembers = nm,
        .mono_ms = now / MS,
        .self_id = C.id,
        .mutant = place_mutant_env(),
    };
    place_settings_default(&in.set);
    in.set.young_move_pct = C.sm.set.young_move_pct;
    in.set.young_high_pct = C.sm.set.young_high_pct;
    int ok = is_stripe ? place_member_stripe_ok(&in, mb, 0, why_out) : place_member_log_ok(&in, mb, 0, why_out);
    free(pm);
    return ok;
}

int cl_member_log_ok(uint32_t node, uint64_t now, const char **why_out)
{
    return cl_member_place_ok(node, now, 0, why_out);
}

int cl_member_stripe_ok(uint32_t node, uint64_t now, const char **why_out)
{
    return cl_member_place_ok(node, now, 1, why_out);
}

int cl_heard_live_objs(uint32_t node, uint32_t volume, struct cluster_live_objs_report *out)
{
    struct heard *h = heard_get(node);
    if (!h)
        return 0;
    for (uint32_t i = 0; i < h->nlive_objs; i++) {
        if (h->live_objs[i].volume == volume) {
            if (out)
                *out = h->live_objs[i];
            return 1;
        }
    }
    return 0;
}

void cl_admin_reply(uint64_t conn, uint32_t reqid, int32_t rc, const void *body, size_t len)
{
    admin_reply(conn, reqid, rc, body, len);
}

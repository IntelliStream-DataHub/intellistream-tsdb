/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The chunk server (docs/design-cluster-data.md §5.7, E14, E26, E27; R8 D9-D11; R13 E47): this member's chunk stores
 * (`<disk>/chunks/` selected by server/disks.[ch], a chunk_backend of them) served to the other members over a peerlink
 * of its own, as the forwarding
 * links have theirs (fwd_cluster.c), with two kinds:
 *
 *   PL_KIND_CHUNK   requests and their answers (frames CS_T_REQ, CS_T_RESP below);
 *   PL_KIND_CHUNKB  puts, as bulk files under this peerlink's own rate cap (`--chunk-rate-mb-s`): a settle never
 *                   competes with replication's BULK cap, and replication never with it.
 *
 * A put is a bulk file whose meta (struct cs_put_meta) names the chunk (volume, vuuid, oid, position, geometry) and the
 * writer's epoch, and whose bytes are the position's sums table (8 bytes a cell, little endian) followed by its cells.
 * The sums come first so that the receiver checks each cell against its sum as it arrives (E26) and never stages an
 * unchecked chunk; they are not in the meta because the meta is bounded (PL_META_MAX) and a position may have more
 * cells than fit. The receiver raises the volume's fence to the put's epoch, durably, or refuses below it (FENCED),
 * writes the chunk into the store chunk_be_place names (tmp, fsync, rename, directory fsync) and only then answers
 * CS_OP_PUT on the CHUNK link with the chunk's sum: xxh64 of the sums table, which the sender compares with its own.
 * A put that was not answered may or may not be there (whole, never torn); putting it again is harmless.
 *
 * Every request carries the requester's epoch of the volume and raises the fence first (E14). An "unsure" store (one
 * EPOCH slot damaged, chunkstore.c) is never raised from a request: only from the metadata copy's epoch of that volume
 * while the copy is caught up (D9), through the hook chunksrv_epoch_source; until then puts and deletes of the volume
 * are refused (CHUNK_ERR_EPOCH_UNSURE), reads and lists go on.
 *
 * Every length on the wire is bounded before anything is allocated, and a frame that does not parse ends the link
 * (plink_reset): a member of this version never sends one, so it is damage or a bug, and nothing is guessed.
 *
 * A store whose write or sync fails is failed in place (chunk_store_failed: it acknowledges nothing more) and reads as
 * DOWN in chunksrv_stores; tsdbd goes on (E57's per-disk rule).
 *
 * The server half (chunksrv_handle, chunksrv_put_*) takes its frames from any transport, so tests/test_chunksrv.c
 * drives it with a fake link; chunksrv_listen puts it on a peerlink, and the client half (chunksrv_call,
 * chunksrv_put_remote) uses the same peerlink to reach other members.
 */
#ifndef TSDB_CHUNKSRV_H
#define TSDB_CHUNKSRV_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "../src/chunk.h"
#include "../src/chunkscrub.h"

/* R12 (r12-chunk): custom heartbeat section registered via creport_section() carrying per-store chunk scrub counts,
 * UTC-day damage counts, and oldest unscrubbed age. */
#define CREPORT_SEC_CHUNKSCRUB 11

struct peerlink;
struct plink;

/* ---------------------------------------------------------------- wire (exported for the tests and the fuzzer) */
enum { CS_T_REQ = 1, CS_T_RESP = 2 }; /* driver frame types on a CHUNK / CHUNKR link */
enum {
    CS_OP_READ = 1,
    CS_OP_SUMS = 2,
    CS_OP_LIST = 3,
    CS_OP_DEL = 4,
    CS_OP_EPOCH = 5,
    CS_OP_PUT = 6,     /* answers only */
    CS_OP_OBJLIST = 7,    /* R9 (D11): paged list of committed .ec object records with stripe_version < max_version */
    CS_OP_REOPEN = 8,     /* R9 (D11): notify a log replica to eccache_reopen(volume, oid) after a chunk fill */
    CS_OP_GCPENDING = 9,  /* R9 (D15): list oids on leader's committed MK_GC pending-delete list (and kick GC) */
    CS_OP_RECONCILE = 10, /* R9 (D15): nudge a stripe holder to run reconcile for (volume, pos, stripe_version) */
    CS_OP_DAMAGED = 11,   /* R12 (E25, D5): storage server reports a damaged chunk to the volume's leader */
    CS_OP_DEL_REL = 12,   /* R9 (D12): release delete carrying stripe_ver (off); refused if receiver holds/fills pos */
};

#define CS_READ_MAX (4u << 20)        /* bytes of one CS_OP_READ */
#define CS_SUMS_MAX 65536u            /* sums of one CS_OP_SUMS */
#define CS_LIST_MAX 4096u             /* entries of one CS_OP_LIST */
#define CS_LIST_ENTRY 52u             /* oid 16, pos 2, size 8, epoch 8, vuuid 16, status 1, store 1 */
#define CS_GCPENDING_MAX 4096u        /* entries of one CS_OP_GCPENDING */
#define CS_OBJLIST_MAX 1024u          /* entries of one CS_OP_OBJLIST */
#define CS_OBJLIST_BYTES_MAX (4u << 20) /* payload byte budget of one CS_OP_OBJLIST page */
#define CS_OBJLIST_HDR 21u            /* vuuid 16, u32 n, u8 more */
#define CS_OBJLIST_ENTRY_HDR 60u      /* oid 16, k 2, m 2, cell 4, len 8, positions 4, epoch 8, sver 8, nsums 8 */
#define CS_PUT_MAGIC 0x54505343u    /* "CSPT" (v1: 74 bytes, flags == 0) */
#define CS_PUT_MAGIC_V2 0x32505343u /* "CSP2" (v2: 86 bytes, flags + hdr_epoch) */
/* magic 4, volume 4, epoch 8, vuuid 16, oid 16, pos 2, k 2, m 2, cell 4, len 8, then xxh64 of those 66 bytes (v1);
 * v2 adds u32 flags, u64 hdr_epoch before the trailing xxh64 (78 + 8 = 86 bytes). The data links carry no frame check
 * by default (`--peer-check none`), and the receiver raises a durable fence from the epoch here, so the meta checks
 * itself (as a request does, below). */
#define CS_PUT_META_LEN 74u
#define CS_PUT_META_V2_LEN 86u
#define CS_PUT_META_MAX CS_PUT_META_V2_LEN
#define CS_PUT_F_REPLACE 1u /* R12 (E14, §5.9): replace damaged chunk at hdr_epoch under fence epoch + read-back */
#define CS_CHECK_LEN 8u     /* the xxh64 that ends a request and a put meta */

/* A request: [u64 rid][u8 op][u32 volume][u64 epoch] and the op's body:
 *   READ   vuuid 16, oid 16, u16 pos, u64 off, u32 len (1 .. CS_READ_MAX)
 *   SUMS   vuuid 16, oid 16, u16 pos, u64 first, u32 count (1 .. CS_SUMS_MAX)
 *   LIST   u8 has_cursor, oid 16, u16 pos (the last entry seen), u32 max (1 .. CS_LIST_MAX)
 *   DEL    vuuid 16, oid 16, u16 pos
 *   EPOCH  nothing
 * and an xxh64 of all of that (CS_CHECK_LEN): a request's epoch raises a store's fence durably, so a flipped bit there
 * must never be acted on. An answer is matched to the pending call by rid AND op; one whose op is not its call's ends
 * the link (neither call takes it). */
struct cs_req {
    uint64_t rid;
    uint8_t op;
    uint32_t volume;
    uint64_t epoch;
    uint8_t vuuid[16], oid[16];
    uint16_t pos;
    uint64_t off;       /* READ: offset in the cell area; SUMS: first cell */
    uint32_t len;       /* READ: bytes; SUMS: count; LIST: max */
    uint64_t bad_cells; /* DAMAGED: bad cell bitmap (bit i < 63, bit 63 sticky for >= 63; 0 = structural/IO) */
    bool has_cursor;
};
/* An answer: [u64 rid][u8 op][i32 rc] and, when rc is 0, the op's body:
 *   READ   the bytes
 *   SUMS   u64 epoch, u16 k, u16 m, u32 cell, u64 len (the chunk's header), u64 ncells, u32 n, n x u64
 *   LIST   u32 n, u8 more, n entries of CS_LIST_ENTRY bytes
 *   DEL    nothing
 *   EPOCH  u64 the fence now, u8 unsure
 *   PUT    u64 the chunk's sum (rid is the bulk file's id)
 * rc is 0, a TSDB_ERR_* or a CHUNK_ERR_* code; chunksrv_st names it as CHUNK_ST_* for a read. */
struct cs_resp {
    uint64_t rid;
    uint8_t op;
    int32_t rc;
    const uint8_t *body;
    size_t body_len;
};
struct cs_put_meta {
    uint32_t volume;
    uint64_t epoch; /* fence epoch (and header epoch when flags == 0) */
    uint8_t vuuid[16], oid[16];
    uint16_t pos;
    chunk_geom g;
    uint32_t flags;     /* 0 (v1) or CS_PUT_F_REPLACE (v2) */
    uint64_t hdr_epoch; /* v2: chunk header's writer epoch (0 for v1) */
};

size_t cs_req_encode(const struct cs_req *r, uint8_t *out, size_t cap); /* bytes written, 0 if cap is too small */
int cs_req_decode(const uint8_t *p, size_t n, struct cs_req *r);         /* 0, or -1 for a malformed frame */
int cs_resp_decode(const uint8_t *p, size_t n, struct cs_resp *r);       /* 0 or -1 (the body is checked per op) */
/* An answer is rid 8, op 1, rc 4, an xxh64 check 8, then the body; this writes the check of the n bytes at p (an answer
 * built whole; tests and fuzz seeds build theirs with it). */
void cs_resp_seal(uint8_t *p, size_t n);
size_t cs_put_meta_encode(const struct cs_put_meta *m, uint8_t *out); /* CS_PUT_META_LEN (v1) or CS_PUT_META_V2_LEN */
int cs_put_meta_decode(const uint8_t *p, size_t n, struct cs_put_meta *m); /* 0, or -1 (a geometry that cannot be too) */
uint64_t cs_put_total(const struct cs_put_meta *m);                       /* the file's bytes: sums, then cells */
uint64_t cs_sums_hash(const uint64_t *sums, uint64_t n);                  /* xxh64 of the table, little endian */
/* PUT_OK's body: xxh64 of the put meta as the receiver decoded it, then cs_sums_hash of its sums (8 bytes, little
 * endian), so a put whose identity changed on the way is never taken as the sender's (the sender compares) */
uint64_t cs_put_answer_hash_len(const uint8_t *meta, size_t meta_len, uint64_t sums_hash);
uint64_t cs_put_answer_hash(const uint8_t meta[CS_PUT_META_LEN], uint64_t sums_hash);
int chunksrv_st(int rc); /* CHUNK_ST_* of an answer's rc: OK, ABSENT, DAMAGED, IOERR, DOWN (-1: none of those) */

/* ---------------------------------------------------------------- the server */
struct chunksrv;

/* Opens the stores at paths[0..n) (each its own chunk_store_open: the flock makes this process their one owner). A
 * store that is missing, damaged or failing is DOWN, logged and not fatal; another owner holding one (BUSY) or a path
 * named twice fails the open. NULL with a line in err. */
struct chunksrv *chunksrv_open(const char *const *paths, int n, char *err, size_t errlen);
/* Like chunksrv_open, with optional per-store dedupe preference ranks `prefs[0..n)` and initial `draining[0..n)`
 * flags (R13 r13-lmove: draining stores stay readable/deletable while new puts skip them). */
struct chunksrv *chunksrv_open_ex(const char *const *paths, const int *prefs, const bool *draining, int n, char *err,
                                  size_t errlen);
/* Set per-store disk classes (DISK_CLASS_*) before chunksrv_listen to scale per-store worker counts and queue bytes. */
void chunksrv_set_store_classes(struct chunksrv *cs, const int *classes, int n);
/* Actual worker count of store `store_idx`'s spool while listening (0 if out of range or not listening). */
int chunksrv_spool_workers(const struct chunksrv *cs, int store_idx);
/* Actual rebuild read worker count (PL_KIND_CHUNKR) while listening (0 if not listening). */
int chunksrv_rworkers(const struct chunksrv *cs);
/* Actual remote put worker count (PL_KIND_CHUNKB) while listening (0 if not listening). */
int chunksrv_pworkers(const struct chunksrv *cs);
/* Invalidate cached verified chunk_rd handles belonging to `store_idx` (or all stores when `store_idx < 0`). */
void chunksrv_rdcache_invalidate_store(struct chunksrv *cs, int store_idx);
/* Invalidate cached verified chunk_rd handle for a single chunk (e.g. after local chunk_move). */
void chunksrv_rdcache_invalidate_chunk(struct chunksrv *cs, uint32_t volume, const uint8_t oid[16], uint16_t pos);
/* Invalidate all cached verified chunk_rd handles for an object across positions (e.g. after local sfill/repair). */
void chunksrv_rdcache_invalidate_obj(struct chunksrv *cs, uint32_t volume, const uint8_t oid[16]);
/* Snapshot of the bounded LRU verified-FD read cache counters. */
void chunksrv_rdcache_stats(const struct chunksrv *cs, uint64_t *hits, uint64_t *misses, uint64_t *evictions,
                            size_t *entries);
/* (close) false: a disk hangs, so its workers, the backend and the links were left running until the process ends. */
bool chunksrv_close(struct chunksrv *cs); /* after chunksrv_unlisten */
/* D11: every store that is open must name this cluster and node in its META; one that names another one, or none,
 * is refused with a line naming both (a disk moved between members or clusters): -1. */
int chunksrv_check_owner(struct chunksrv *cs, const uint8_t cluster[16], uint32_t node, char *err, size_t errlen);
/* Stores by state: up (open and not failed) and n. Logs each store's state when `log`. */
int chunksrv_stores(struct chunksrv *cs, int *up, bool log);
/* Store path, CHUNK_STORE_* state, and live 16-byte store_id (zeroed when not UP) for index `idx`. 0 or -1. */
int chunksrv_store_info(struct chunksrv *cs, int idx, char *path_out, size_t path_cap, int *state_out,
                        uint8_t id_out[16]);
chunk_backend *chunksrv_backend(struct chunksrv *cs);

/* One committed .ec object record returned by CS_OP_OBJLIST (R9 D11). */
struct cs_objlist_item {
    uint8_t oid[16];
    chunk_geom g;
    uint32_t positions;
    uint64_t writer_epoch;
    uint64_t stripe_version;
    uint64_t nsums;
    uint64_t *sums; /* nsums entries, malloc'ed */
};
int cs_objlist_resp_decode(const uint8_t *body, size_t body_len, uint8_t vuuid_out[16],
                           struct cs_objlist_item **items_out, uint32_t *n_out, bool *more_out);
void cs_objlist_items_free(struct cs_objlist_item *items, uint32_t n);

/* D9: the authoritative epoch of a volume, for an unsure store: 1 with *epoch set while the metadata copy is caught
 * up (cluster_copy_caught_up) and holds the volume, else 0. r8f sets it; without one an unsure store stays refused. */
typedef int (*chunksrv_epoch_fn)(void *arg, uint32_t volume, uint64_t *epoch);
void chunksrv_epoch_source(struct chunksrv *cs, chunksrv_epoch_fn fn, void *arg);
/* R9 (D11): server-side handler for CS_OP_OBJLIST (served by the volume's lease-holding leader). */
typedef int (*chunksrv_objlist_fn)(void *arg, uint32_t volume, uint64_t max_version, bool has_cursor,
                                   const uint8_t cursor_oid[16], uint32_t max_entries, size_t max_bytes,
                                   uint8_t vuuid_out[16], struct cs_objlist_item **items_out, uint32_t *n_out,
                                   bool *more_out);
void chunksrv_set_objlist(struct chunksrv *cs, chunksrv_objlist_fn fn, void *arg);
/* R9 (D11, r9-whole): server-side handler for CS_OP_REOPEN (notes filled on `peer` and calls eccache_reopen). */
typedef void (*chunksrv_reopen_fn)(void *arg, uint32_t peer, uint32_t volume, const uint8_t oid[16]);
void chunksrv_set_reopen(struct chunksrv *cs, chunksrv_reopen_fn fn, void *arg);
/* R9 (D15): server-side handler for CS_OP_GCPENDING (returns leader's committed MK_GC pending oids and kicks GC). */
typedef int (*chunksrv_gcpending_fn)(void *arg, uint32_t volume, uint8_t (**oids_out)[16], uint32_t *n_out,
                                     bool *truncated_out);
void chunksrv_set_gcpending(struct chunksrv *cs, chunksrv_gcpending_fn fn, void *arg);
/* R9 (D15): server-side handler for CS_OP_RECONCILE (triggers reconciliation of (volume, pos, stripe_version)). */
typedef void (*chunksrv_reconcile_fn)(void *arg, uint32_t volume, uint32_t pos, uint64_t stripe_version);
void chunksrv_set_reconcile(struct chunksrv *cs, chunksrv_reconcile_fn fn, void *arg);
/* R9 (D18): optional send-side byte pacer for CS_OP_READ responses served over PL_KIND_CHUNKR (kind 8). */
typedef void (*chunksrv_read_pace_fn)(void *arg, uint32_t volume, size_t bytes);
void chunksrv_set_read_pacer(struct chunksrv *cs, chunksrv_read_pace_fn fn, void *arg);
/* R12 (E25, D5): server-side handler for CS_OP_DAMAGED on the volume's leader. Returns 0 when acknowledged (including
 * unknown/retired objects left for E14 orphan GC) or negative TSDB_ERR_* (e.g. TSDB_ERR_UNAVAILABLE if not leader). */
typedef int (*chunksrv_damaged_fn)(void *arg, uint32_t peer, uint32_t volume, const uint8_t oid[16], uint16_t pos,
                                   uint64_t bad_cells);
void chunksrv_set_damaged(struct chunksrv *cs, chunksrv_damaged_fn fn, void *arg);

/* R9 (D12, r9-whole): server-side guard for CS_OP_DEL_REL (fails closed with TSDB_ERR_UNAVAILABLE when unset);
 * returns 0 to allow delete, or a negative TSDB_ERR_* (TSDB_ERR_UNAVAILABLE if copy lags, TSDB_ERR_LOCKED if
 * receiver holds/fills pos or is prev of a filling pos). chunksrv_rel_barrier serializes sfill start against
 * in-flight CS_OP_DEL_REL on the same (volume, pos) so a concurrent fill cannot race a guard-approved delete. */
typedef int (*chunksrv_rel_guard_fn)(void *arg, uint32_t volume, unsigned pos, uint64_t stripe_ver);
void chunksrv_set_rel_guard(struct chunksrv *cs, chunksrv_rel_guard_fn fn, void *arg);
void chunksrv_rel_barrier(struct chunksrv *cs, uint32_t volume, unsigned pos);

/* R13 (r13-fault, E57, D16): callback invoked when a local chunk store hits EIO or ENOSPC on a write/sync/delete
 * and is marked DOWN_IOERR (off chunksrv locks). */
typedef void (*chunksrv_store_fault_fn)(void *arg, int store_idx, int err_code);
void chunksrv_set_store_fault(struct chunksrv *cs, chunksrv_store_fault_fn fn, void *arg);

/* R13 (r13-fill, E53, §15.4): optional per-store put admission hook. Returns 1 if store_idx may accept this put
 * (is_rebuild=0: below cluster fill mark and shared-disk young reserve; is_rebuild=1: below 95%), else 0 (soft
 * refusal with CHUNK_ERR_FULL without marking the store DOWN). */
typedef int (*chunksrv_put_allow_fn)(void *arg, int store_idx, int is_rebuild);
void chunksrv_set_put_allow(struct chunksrv *cs, chunksrv_put_allow_fn fn, void *arg);

/* Optional per-store iostat telemetry callbacks (lock-free, NULL when disabled). */
enum {
    CS_IO_ACTIVE_READ = 0,
    CS_IO_ACTIVE_WRITE = 1,
    CS_IO_QUEUED_READ = 2,
    CS_IO_QUEUED_WRITE = 3,
};
struct chunksrv_iostat_cb {
    void (*on_read)(void *arg, int store_idx, uint64_t bytes, uint64_t wait_ns);
    void (*on_write)(void *arg, int store_idx, uint64_t bytes, uint64_t wait_ns);
    void (*on_sync)(void *arg, int store_idx, uint64_t wait_ns);
    int (*on_depth_enter)(void *arg, int store_idx, int kind);
    void (*on_depth_leave)(void *arg, int token, int kind);
};
void chunksrv_set_iostat(struct chunksrv *cs, const struct chunksrv_iostat_cb *cb, void *arg);

/* Per-store chunk scrub lifecycle on a chunksrv instance (R12, r12-chunk). */
struct chunksrv_scrub_cfg {
    uint32_t scrub_days;
    uint32_t scrub_mb_s;
    uint32_t scrub_out_count;
    uint32_t pass_interval_ms;
    uint32_t put_burst_conc; /* 0: default 2 concurrent puts */
    uint64_t put_burst_bps;  /* 0: default 16 MiB/s put burst threshold */
    chunk_scrub_report_fn on_damage;
    chunk_scrub_out_fn on_out;
    void *ctx;
};
int chunksrv_scrub_start(struct chunksrv *cs, const struct chunksrv_scrub_cfg *cfg);
void chunksrv_scrub_update_cfg(struct chunksrv *cs, uint32_t scrub_days, uint32_t scrub_mb_s, uint32_t scrub_out_count);
void chunksrv_scrub_reconcile(struct chunksrv *cs);
void chunksrv_scrub_stop(struct chunksrv *cs);
int chunksrv_scrub_stats(struct chunksrv *cs, int store_idx, chunk_scrub_stats *out);
void chunksrv_scrub_pause_all(struct chunksrv *cs, int delta);

/* One answer frame (a CS_T_RESP payload) to the requester. */
typedef void (*cs_reply_fn)(void *arg, const uint8_t *p, size_t n);
/* A CHUNK request frame from member `peer`: answered through `reply` before it returns. -1: malformed (no answer; the
 * link that brought it is ended). Blocks on the stores: call it from a worker, never from a link's thread. */
int chunksrv_handle(struct chunksrv *cs, uint32_t peer, const uint8_t *p, size_t n, cs_reply_fn reply, void *arg);

/* A put arriving (the CHUNKB bulk callbacks call these). begin: the file's meta and length; a refusal is answered
 * through `reply` (CS_OP_PUT with the reason) and returns it (< 0). data: the bytes in order; < 0 ends the put (also
 * answered). end: status 0 commits it and answers (blocks on a sync: from a worker), anything else drops it. */
struct cs_put;
int chunksrv_put_begin(struct chunksrv *cs, uint32_t peer, uint64_t file, const void *meta, size_t meta_len,
                       uint64_t total, cs_reply_fn reply, void *arg, struct cs_put **out);
int chunksrv_put_data(struct cs_put *p, uint64_t off, const void *d, size_t n);
void chunksrv_put_end(struct cs_put *p, int status);

struct chunksrv_stats {
    uint64_t requests, malformed, puts_ok, puts_refused, put_bytes, reads, read_bytes, fenced, unsure_refused,
        source_raises, answer_mismatch, damaged_reports;
};
void chunksrv_get_stats(struct chunksrv *cs, struct chunksrv_stats *st);

/* ---------------------------------------------------------------- on a peerlink */
struct chunksrv_net_cfg {
    uint32_t self_id;
    uint8_t uuid[16], ident[16];
    const uint8_t *secret;
    size_t secret_len;
    char advertise[128];
    uint64_t rate;  /* bytes/s of this peerlink's puts, all links (0: PL_RATE_UNLIMITED) */
    int workers;    /* 0: 4 */
    uint32_t dead_ms, ping_ms; /* 0: the peerlink's defaults */
};
/* Makes the peerlink (kinds CHUNK and CHUNKB) and its workers on cs. A member with no store opens cs with no paths and
 * still calls others (every request it gets is answered TSDB_ERR_UNAVAILABLE). */
int chunksrv_listen(struct chunksrv *cs, const struct chunksrv_net_cfg *cfg);
struct peerlink *chunksrv_peerlink(struct chunksrv *cs);
/* Monotonic counter incremented whenever any PL_KIND_CHUNK link (dialed or accepted) comes up (0 if cs == NULL);
 * callers inspect chunksrv_peer_link_gen() so only dialed link generation changes trigger a reopen. */
uint64_t chunksrv_link_up_seq(struct chunksrv *cs);
/* Current PL_KIND_CHUNK connection generation to `peer` while its dialed link is up, or 0 if down/unknown. */
uint64_t chunksrv_peer_link_gen(struct chunksrv *cs, uint32_t peer);
/* Stops the workers and the links (no call of the client half may be running); chunksrv_close does it too. */
void chunksrv_unlisten(struct chunksrv *cs);
/* Abort in-flight and future outbound chunk RPCs/puts immediately on shutdown without closing or freeing `cs`.
 * The abort lasts until the next chunksrv_listen(). */
void chunksrv_abort_calls(struct chunksrv *cs);
/* Where member `id` is (its peer address); a changed address is redialed. */
int chunksrv_set_peer(struct chunksrv *cs, uint32_t id, const char *addr);
/* Every peer not in ids (members that left) is retired: its links end and dial no more (plink_stop), calls to it are
 * TSDB_ERR_UNAVAILABLE, and chunksrv_set_peer does not bring it back. */
void chunksrv_keep_peers(struct chunksrv *cs, const uint32_t *ids, size_t n);
void chunksrv_set_rate(struct chunksrv *cs, uint64_t bytes_per_s);

/* The client half. A request to member `peer`: 0 with *rc and the answer's body (malloc'ed, *body may be NULL when
 * empty), or TSDB_ERR_UNAVAILABLE (no link, or no answer within timeout_ms). */
int chunksrv_call(struct chunksrv *cs, uint32_t peer, const struct cs_req *r, int timeout_ms, int32_t *rc,
                  uint8_t **body, size_t *body_len);
/* In-process call to this server's own chunksrv handler (when the target peer is self). */
int chunksrv_call_self(struct chunksrv *cs, uint32_t self, const struct cs_req *r, int32_t *rc, uint8_t **body,
                       size_t *body_len);
/* Like chunksrv_call, selecting the peerlink kind (PL_KIND_CHUNK for foreground/OBJLIST/REOPEN, PL_KIND_CHUNKR for
 * rebuild reads). */
int chunksrv_call_kind(struct chunksrv *cs, uint32_t peer, int kind, const struct cs_req *r, int timeout_ms,
                       int32_t *rc, uint8_t **body, size_t *body_len);
/* Puts a chunk on member `peer`: fd[base, base + cs_put_total) holds its sums table and cells (the staged put; the
 * fd is dup'ed, the caller may close it at return). 0 once the peer answered PUT_OK with the same sum; else its
 * refusal (CHUNK_ERR_FENCED, CORRUPT for a cell that failed its sum, ...), TSDB_ERR_IO for a sum that differs, or
 * TSDB_ERR_UNAVAILABLE (no answer: the chunk may or may not be there). */
int chunksrv_put_remote(struct chunksrv *cs, uint32_t peer, const struct cs_put_meta *m, int fd, uint64_t base,
                        uint64_t sum, int timeout_ms);
/* Stages a put in an unlinked temporary file under dir: sums then cells. The fd, or a negative TSDB_ERR_*. */
int chunksrv_stage(const char *dir, const chunk_geom *g, unsigned pos, const void *cells, const uint64_t *sums);

/* The erasure-coded tier's settings (design-cluster-data.md E5, E10, E26, §5.8): tsdbd parses its --ec-* options into
 * g_ec_cfg (server/tsdbd.c), which the tier's attach takes (R8). */
struct chunksrv_ec_cfg {
    uint32_t settle_grace_s;    /* E5: a key's end this far in the past before it settles (3,600) */
    uint32_t settle_keep_s;     /* E26: a settle's retired parts are kept this long (86,400) */
    uint32_t settle_force_s;    /* E5: a settle forces a flush of its rows after this long (3,600) */
    uint32_t settle_wait_max_s; /* E10: a settle waits this long for a whole stripe group, then goes degraded (7,200) */
    uint32_t settle_workers;    /* concurrent background settle worker threads per tier (4; 1..32) */
    uint64_t cache_bytes;       /* the decoded-granule cache; 0: a tenth of the RAM */
};
extern struct chunksrv_ec_cfg g_ec_cfg;

#define CHUNKSRV_DIRS_MAX 64 /* one chunk store per --disk (E27, E47) */
/* ---------------------------------------------------------------- tsdbd's instance (chunksrv_cluster.c) */
/* Opens the stores (a store held by another process refuses the start; one that is missing, damaged or failing is
 * DOWN), checks their owner when this server's node is known (-1 with the line in err: tsdbd refuses to start) and
 * starts the thread that puts the server on the cluster's peer port once it is a member. After cluster_start. */
int chunksrv_cluster_start(const char *const *paths, int n, uint64_t rate, char *err, size_t errlen);
int chunksrv_cluster_start_ex(const char *const *paths, const int *prefs, const bool *draining, int n, uint64_t rate,
                              char *err, size_t errlen);
int chunksrv_cluster_start_ex2(const char *const *paths, const int *prefs, const bool *draining, const int *classes,
                               int n, uint64_t rate, char *err, size_t errlen);
void chunksrv_cluster_abort_calls(void);  /* wake outbound chunk calls before stopping sfill/drain/cvol workers */
void chunksrv_cluster_stop(void);         /* after cluster_stop: no socket is handed to the links any more */
bool chunksrv_cluster_free(void); /* once tsdbd's workers are joined; as chunksrv_close */
struct chunksrv *chunksrv_cluster(void);  /* NULL until it serves */
/* chunksrv_cluster() for a caller that is not one of tsdbd's workers (the engines' threads): held until
 * chunksrv_cluster_release, which chunksrv_cluster_free waits for; NULL (nothing held) until it serves and once freed */
struct chunksrv *chunksrv_cluster_hold(void);
void chunksrv_cluster_release(void);
int chunksrv_cluster_closes(void); /* how many times chunksrv_cluster_free closed it (a test hook's check) */

/* ---------------------------------------------------------------- test hooks (tests/test_chunksrv.c --mutant) */
enum {
    CS_MUT_NONE = 0,
    CS_MUT_NOFENCE = 1,    /* chunknofence: a put or delete is made at the store's own epoch, not the request's */
    CS_MUT_SELFRAISE = 2,  /* chunkselfraise: an unsure store is raised from a request's epoch */
    CS_MUT_PUTOKEARLY = 3, /* putokearly: PUT_OK goes out before the chunk is synced and named */
    CS_MUT_NOCELLCHECK = 4, /* nocellcheck: cells are taken without checking them against their sums */
    CS_MUT_STOREFOREIGN = 5, /* storeforeign: a store's cluster and node are not checked */
    CS_MUT_NOMETACHECK = 6,  /* nometacheck: a put meta's check is not compared */
    CS_MUT_SUMSONLY = 7,     /* sumsonly: PUT_OK's hash covers the sums only, not the meta */
    CS_MUT_NOREQCHECK = 8,   /* noreqcheck: a request's check is not compared */
    CS_MUT_NOOPMATCH = 9,    /* noopmatch: an answer goes to the call of its rid whatever its op */
    CS_MUT_NORESPCHECK = 10, /* norespcheck: an answer's check is not compared */
    CS_MUT_NOGIVEUP = 11,    /* nogiveup: a call or a put waits on although its caller's work was given up (cur_abandon) */
    CS_MUT_LISTNOGRACE = 12, /* listnograce: a clean-up's listing or delete waits its whole timeout for a dead link */
};
extern int chunksrv_mutant;
extern _Atomic int chunksrv_test_put_delay_ms; /* tests: the first cell of every put waits this long (a slow disk) */
extern _Atomic int chunksrv_test_put_delay_peak; /* tests: peak simultaneous puts inside chunksrv_test_put_delay_ms */
extern _Atomic int chunksrv_test_eio_store; /* tests: >=0 injects TSDB_ERR_IO on put_begin for that store (-1: off) */
extern _Atomic int chunksrv_test_spool_hold_store; /* tests: >=0 holds that store's spool workers (-1: off) */
int chunksrv_mutant_parse(const char *name); /* CS_MUT_* or -1 */
/* tests: XOR `mask` into byte `off` of the next frame received of kind `where` (CS_FLIP_*), on the receive side, before
 * it is decoded; with `rehash` its check is computed again over the changed bytes (a flip the check would miss) */
enum { CS_FLIP_NONE = 0, CS_FLIP_META = 1, CS_FLIP_REQ = 2, CS_FLIP_RESP = 3 };
void chunksrv_test_flip(int where, uint32_t off, uint8_t mask, bool rehash);

#endif

/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's cluster thread (docs/design-cluster.md §2, step 1 of §14): the metadata group's Raft core, the watch stream
 * of the servers that are not in the group, heartbeats, and the admin ops of `tsdb cluster`. See cluster.c.
 */
#ifndef TSDBD_CLUSTER_H
#define TSDBD_CLUSTER_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "creport.h"
#include "meta.h"

#define CLUSTER_SECRET_MIN 16
#define CLUSTER_SECRET_MAX 1024

struct tsdb_tls_ctx;

struct cluster_cfg {
    const char *state_dir;      /* tsdbd's --state-dir: the cluster's files (NODE, IDENT, raft/, snapshot, copy,
                                 * retired). A local file system, never --dir (NFS in shared mode); made when
                                 * missing (its parent must exist) */
    const char *data_dir;       /* tsdbd's --dir (NULL for a witness): data-dir filesystem fill % in HBS_NODE (D17) */
    int peer_fd;                /* bound and listening; cluster_start takes it over */
    const char *advertise;      /* the client address others reach this server at, host:port */
    const char *peer_advertise; /* the peer address, host:port */
    const char *rack;           /* "" when not given */
    const char *power_feed;     /* "" when not given (--power-feed) */
    const char *bmc;            /* "" when not given (--bmc) */
    int witness;                /* --witness / --role coordinator: no volumes (volumes_ok 0), a voter candidate only */
    int no_vote;                /* 1 when --role omits coordinator: never sets META_MF_VOTER_OK and refuses init */
    int read_barrier_off;       /* --read-barrier off: this node runs without it; its heartbeat says so */
    const uint8_t *secret;      /* the cluster secret (every member and the CLI hold the same bytes) */
    size_t secret_len;
    int loop_gated;             /* 1: heartbeats only while the serving loop stamps (cluster_loop_stamp); 0: witness
                                 * and storage-only nodes, which run no client serving loop */
    int refuse_log_replicas;    /* 1 (--role storage): refuse cluster_start synchronously before starting threads or
                                 * heartbeats if the persisted metadata state still lists this member as a log replica */
    struct tsdb_tls_ctx *peer_tls_srv; /* optional server TLS/mTLS context for accepted peer-port connections */
    struct tsdb_tls_ctx *peer_tls_cli; /* optional client TLS/mTLS context for dialed peer-port connections */
};

/* Reads <dir>/meta/NODE (a new incarnation, synced) and starts the thread. 0, or -1 with a line on stderr. */
int cluster_start(const struct cluster_cfg *cfg);
void cluster_stop(void);
/* Client TLS context used by cluster_admin() (NULL: plaintext TCP unless cluster_start set peer_tls_cli). */
void cluster_set_admin_tls(struct tsdb_tls_ctx *cli_ctx);

/* ---- the admin ops (`tsdb cluster ...`), sent to a server's peer address */

enum cluster_admin_op {
    CLUSTER_OP_INIT = 1,     /* body: struct meta_settings (META_SETTINGS_WORDS u32) and the mode (u32); on a server in
                              * no cluster */
    CLUSTER_OP_NODE_ADD = 2, /* body: the new server's peer address; on the Raft leader */
    CLUSTER_OP_STATUS = 3,   /* no body; on any server */
    CLUSTER_OP_VOLUME_ADD = 4, /* body: u16 name length, the name, u32 replicas (0: the cluster's replication); on the
                                * Raft leader, which picks the number, uuid, servers and rids. Reply: u32 number */
    /* USER_PUT, USER_DEL: body u16 name length, the name, u64 version (DEL: 0), u32 wait_ms, u32 blob length, the
     * blob (DEL: none); on the Raft leader. Answered once applied there: the operation's result, and when it is
     * META_OK the body u64 index, u32 uid, u32 n, n x {u32 member, u64 applied} (the members below the index after
     * wait_ms, cluster_user_propose) */
    CLUSTER_OP_USER_PUT = 5,
    CLUSTER_OP_USER_DEL = 6,
    /* USER_GET: body u16 name length, the name; on any server, from its copy. Reply: u64 version, u32 uid, the blob
     * (META_ERR_NOTFOUND without a body). An empty name lists: u32 n, n x {u16 name length, the name, u32 uid, u64
     * version} */
    CLUSTER_OP_USER_GET = 7,
    CLUSTER_OP_VOLUME_FORCE = 8, /* body: u32 volume, u32 node; on the Raft leader. While no ISR member of the volume
                                  * is up (NO_OWNER), puts the replica on `node` into its ISR, so that the next
                                  * promotion fences it and picks it: an unclean election (design-cluster.md 6.2).
                                  * Reply: text for the operator (the proposal is made; the promotion follows) */
    /* USER_SYNC: body u32 wait_ms; on the Raft leader, while it holds its check-quorum lease (no other leader can
     * exist, and its commit index covers every committed entry). The read barrier of an admin op that changes
     * nothing (cluster_user_sync). Reply as USER_PUT's with uid 0: u64 index (the leader's commit index), u32 0,
     * u32 n, n x {u32 member, u64 applied} (the members below the index after wait_ms). CLUSTER_ERR_STATE: a leader
     * without the lease (a new one, or one cut off): try again. */
    CLUSTER_OP_USER_SYNC = 9,
    /* R4 (design-cluster-data.md §6.2; R4 plan D10, D13, D14), on the Raft leader; server/ctransfer.c, cmove.c and
     * cset.c. Reply: text for the operator. TRANSFER: body u32 volume, u32 node
     * (the new leader, an ISR member). MOVE: body u32 volume, u32 from, u32 to, u32 flags (CLUSTER_MOVE_LOG,
     * CLUSTER_MOVE_CANCEL, CLUSTER_MOVE_FORCE). RESET: body u32 volume, u32 node (neither leader nor in the ISR). */
    CLUSTER_OP_VOLUME_TRANSFER = 10,
    CLUSTER_OP_VOLUME_MOVE = 11,
    CLUSTER_OP_REPLICA_RESET = 12,
    CLUSTER_OP_VOLUME_GC_RESUME = 13, /* R8: u32 volume; GC_RESUME of an erasure-coded volume (E14) */
    /* R8: VOLUME_ADD's body then u8 k, u8 m (cluster_volume_add_ec_encode): an erasure-coded volume. An op of its own,
     * so that a server that predates it refuses it (unknown op) instead of adding a replicas volume */
    CLUSTER_OP_VOLUME_ADD_EC = 14,
    /* R9 (R9 plan D22; server/cnode.c): operator node and stripe-position ops on the Raft leader. Reply: text.
     * NODE_HOLD: u32 node, u32 for_s, u32 flags (CLUSTER_HOLD_RELEASE). NODE_OUT/DRAIN/DESTROYED: u32 node.
     * NODE_REPLACE: u32 old_node, u32 new_node. VOLUME_MOVE_POS: u32 volume, u32 pos, u32 to. */
    CLUSTER_OP_NODE_HOLD = 15,
    CLUSTER_OP_NODE_OUT = 16,
    CLUSTER_OP_NODE_DRAIN = 17,
    CLUSTER_OP_NODE_REPLACE = 18,
    CLUSTER_OP_NODE_DESTROYED = 19,
    CLUSTER_OP_VOLUME_MOVE_POS = 20,
    /* R14 (D25): body u64 expected_version + META_SETTINGS_WORDS u32 (cluster_settings_set_encode); on Raft leader. */
    CLUSTER_OP_SETTINGS = 21,
    /* R9 (D19, r9-balance): body u32 flags (0 = dry-run plan summary, CLUSTER_BALANCE_APPLY = override 25% cap). */
    CLUSTER_OP_BALANCE = 22,
    /* R13 (D19, r13-dev; server/cnode.c): per-disk operator ops on the Raft leader. Reply: text.
     * DISK_OUT / DISK_REPLACE: u32 node, u8 store_id[16] (20 bytes).
     * DISK_CLASS: u32 node, u8 store_id[16], u8 disk_class (21 bytes). */
    CLUSTER_OP_DISK_OUT = 23,
    CLUSTER_OP_DISK_REPLACE = 24,
    CLUSTER_OP_DISK_CLASS = 25,
    /* R10 (E2, §6.4, D26; server/credund.c): volume redundancy change on the Raft leader. Reply: text.
     * Body (16 bytes): u32 volume, u8 redundancy, u8 ec_k, u8 ec_m, u8 pad(0), u32 replicas, u32 flags. */
    CLUSTER_OP_VOLUME_REDUNDANCY = 26,
    /* R14 (E15, §5.8, D26; r14-salvage) & P3 (p3-salvage, §14.3, D21): body u32 volume, u32 flags
     * (CLUSTER_SALVAGE_FORCE, CLUSTER_SALVAGE_FROM_BACKUP) plus optional backup dir and cluster UUID when
     * CLUSTER_SALVAGE_FROM_BACKUP is set; runs on the volume leader (or Raft leader when the whole log group is
     * destroyed). Reply: text for the operator. */
    CLUSTER_OP_VOLUME_SALVAGE = 27,
    /* P1 (E37, E38, §14.1; server/cupgrade.c): rolling upgrade status and finish.
     * UPGRADE_STATUS: empty body; returns recorded triple, cluster version, mixed-builds duration, prepared state,
     * and per-member build/triple/level/rules/heartbeat table (cupgrade_status_decode).
     * UPGRADE_FINISH: u32 nwithout + nwithout x u32 node_id (or empty body for 0); on Raft leader, raises cluster
     * version via META_OP_CLUSTER_VERSION once every non-OUT/non-DESTROYED member reports max_level >= target. */
    CLUSTER_OP_UPGRADE_STATUS = 28,
    CLUSTER_OP_UPGRADE_FINISH = 29,
    /* P1 (E38, §14.1 step 3; server/cprepare.c): prepare one server at a time for rolling upgrade (or --cancel).
     * Body (28 bytes, cprepare_req_encode): u32 node_id, u32 for_s, u32 flags, u32 triple[3], u32 target_level. */
    CLUSTER_OP_NODE_PREPARE = 30,
    /* P3 (E42, §14.3; server/cbackup.c): physical cluster backup trigger and status poll on the Raft leader. */
    CLUSTER_OP_BACKUP = 31,
    CLUSTER_OP_BACKUP_STATUS = 32,
    CLUSTER_OP_RESTORE = 33,
    CLUSTER_OP_RESTORE_STATUS = 34,
    /* abort the running backup on the Raft leader (META_OP_BACKUP_ABORT: pins cleared, no last_backup_* change);
     * no body; the reply body is a line of text. META_ERR_STATE when no backup runs. */
    CLUSTER_OP_BACKUP_ABORT = 35,
    /* Shared NFS mode (docs/design-ha-modes.md §5.4–§8, N2–N7) */
    CLUSTER_OP_VOLUME_ADD_SHARED = 36,     /* name, ncandidates, path, export, fstype, group -> u32 number */
    CLUSTER_OP_DOMAIN_STATE = 37,          /* domain name, u8 state (META_DOM_*) -> text */
    CLUSTER_OP_VOLUME_RELOCATE = 38,       /* u32 volume, export -> text */
    CLUSTER_OP_VOLUME_ACK_DIVERGENCE = 39, /* u32 volume -> text */
    CLUSTER_OP_VOLUME_MOVE_SHARED = 40,    /* u32 volume, u32 target, u32 dead_old (0=planned), who -> text */
};
/* CLUSTER_OP_VOLUME_MOVE's flags; FORCE goes with CANCEL: the ISR may fall below min_isr for it */
enum { CLUSTER_MOVE_LOG = 1, CLUSTER_MOVE_CANCEL = 2, CLUSTER_MOVE_FORCE = 4 };
enum { CLUSTER_HOLD_RELEASE = 1 };                      /* CLUSTER_OP_NODE_HOLD's flags */
enum { CLUSTER_DRAIN_CANCEL = 1 };                      /* CLUSTER_OP_NODE_DRAIN's flags */
enum { CLUSTER_BALANCE_APPLY = 1 };                     /* CLUSTER_OP_BALANCE's flags */
enum { CLUSTER_REDUND_CANCEL = 1 };                     /* CLUSTER_OP_VOLUME_REDUNDANCY's flags */
enum { CLUSTER_SALVAGE_FORCE = 1, CLUSTER_SALVAGE_FROM_BACKUP = 2 }; /* CLUSTER_OP_VOLUME_SALVAGE's flags */

/* Results beside meta.h's META_ERR_* (an op's own result travels as that) */
enum cluster_err {
    CLUSTER_ERR_NOTLEADER = -100, /* the body is the leader's peer address ("" when none is known) */
    CLUSTER_ERR_EXISTS = -101,    /* INIT on a server that already is in a cluster */
    CLUSTER_ERR_UNREACHABLE = -102, /* NODE_ADD: the new server did not answer */
    CLUSTER_ERR_REFUSED = -103,   /* NODE_ADD: the new server belongs to another cluster or has another id */
    CLUSTER_ERR_RETRY = -104,     /* the entry's outcome is unknown here (a snapshot replaced it, a new leader) */
    CLUSTER_ERR_STATE = -105,     /* not now (the server is in no cluster) */
    CLUSTER_ERR_FEW = -106,       /* VOLUME_ADD: fewer live members that take volumes than replicas */
};
const char *cluster_strerror(int rc);

/* The STATUS reply: this server's view, then the metadata image (meta_snapshot_encode; empty when it has none). */
enum cluster_mode { CLUSTER_MODE_NONE = 0, CLUSTER_MODE_CORE = 1, CLUSTER_MODE_WATCH = 2 };
/* ---- what a server reports in its heartbeat besides its address: sections (docs/design-ha-modes.md §7.1 item 1) */

/* PROMOTING: named the record's leader, its driver not the writer yet (the EPOCH marker's commit, the reopen); the
 * report's epoch is then the epoch it promotes to */
enum cluster_vol_role { CL_ROLE_NONE = 0, CL_ROLE_OWNER = 1, CL_ROLE_RELEASING = 2, CL_ROLE_PROMOTING = 3 };
enum cluster_vol_health {
    CL_HEALTH_OK = 0,
    CL_HEALTH_LOCAL_FAULT = 1,
    CL_HEALTH_DOMAIN_FAULT = 2,
    CL_HEALTH_DAMAGED = 3, /* R12 (D7): young part or .ec file damage found by scrub */
    CL_HEALTH_RECOVERING = 4, /* R4: installing a snapshot or waiting for its post-install reopen */
};
/* R9 (D6): why a volume is reported CL_HEALTH_LOCAL_FAULT in HBS_VOLUMES. */
enum cluster_fault_reason {
    CL_FAULT_NONE = 0,         /* healthy, or older sender without reason byte */
    CL_FAULT_FAILSTOP = 1,     /* replication driver fail-stopped the volume on engine error or DIVERGED */
    CL_FAULT_CORRUPT_OPEN = 2, /* volume open failed with TSDB_ERR_CORRUPT (damaged part, WAL, META or REPL) */
    CL_FAULT_REFUSED = 3,      /* volume refused at prepare/open for another reason (missing/stale REPL, I/O) */
};
const char *cluster_fault_reason_name(uint8_t r);
enum cluster_dom_state { CL_DOM_OK = 0, CL_DOM_SLOW = 1, CL_DOM_FAULT = 2 };
#define CLUSTER_REPORT_VOLS 256
#define CLUSTER_REPORT_DOMS 64

struct cluster_vol_report { /* a volume this server owns */
    uint32_t volume;
    uint8_t role;         /* enum cluster_vol_role */
    uint8_t health;       /* enum cluster_vol_health: why it is not well, when it is not */
    uint8_t fault_reason; /* enum cluster_fault_reason: why health == CL_HEALTH_LOCAL_FAULT (R9, D6) */
    uint64_t epoch;
    char domain[META_DOMAIN_MAX]; /* the storage domain its files live on ("" when unknown) */
    uint64_t series_len, states_len;   /* the dictionaries' lengths */
    uint64_t fenced_age_ms;            /* age of the oldest fenced call still outstanding (the stuck-release rule) */
    uint64_t wal_seg, wal_off;         /* positions as the owner last made them durable */
    uint64_t rid, open_gen;            /* replicated: the directory's replica instance and the generation its last
                                        * open saved (§8.5); the leader proposes REPLICA_OPEN for a higher one */
    uint64_t open_nonce;               /* that open's random draw, recorded with the generation */
    uint8_t store_id[16];              /* R13 (D14): disk store_id holding v<N> (all zeros when unknown) */
    uint64_t log_start, log_end;       /* R9 (r9-return, D13): retained WAL log_start (>= 1) and durable log_end; 0 while
                                        * no driver runs the volume (not open yet, an install, a failure). A DAMAGED
                                        * copy has them too: they say nothing of its health */
};
struct cluster_dom_report {
    char name[META_DOMAIN_MAX];
    uint8_t state; /* enum cluster_dom_state */
};
#define CLUSTER_REPORT_UNREACH 64
struct cluster_unreach { /* a server this one shares a volume with and has not heard on any data link for age_ms */
    uint32_t node;
    uint32_t age_ms;
};
#define CLUSTER_REPORT_ISR 32
/* A replicated volume led here asks the metadata group for an ISR change (design-cluster.md 6.1, 8.1 step 5; the core's
 * REPL_M_ISR_REQ): the new ISR as (node, rid) pairs, holding the leader, on the basis (epoch, isr_version) of the record
 * it saw, and the leader's commit point. The Raft leader proposes ISR_CHANGE (meta_op_isr_change) with exactly that
 * basis, so a request that is no longer current is refused at the apply. */
struct cluster_isr_req {
    uint32_t volume;
    uint64_t epoch, isr_version, commit, commit_epoch;
    uint32_t nisr;
    uint32_t node[META_REPLICAS_MAX];
    uint64_t rid[META_REPLICAS_MAX];
};
#define CLUSTER_REPORT_FILLS 256
/* R9 (D10, D11): per-position stripe fill progress reported in HBS_FILL (skippable heartbeat section). */
struct cluster_fill_report {
    uint32_t volume;
    uint32_t pos;
    uint64_t version; /* stripe_version this fill is for */
    uint64_t done;    /* objects filled so far */
    uint64_t total;   /* objects to fill */
    uint8_t whole;    /* 1 once every object below version is held and verified */
};
#define CLUSTER_REPORT_LIVE_VOLS 256
/* R10 (D26, D28): per-led-volume live EC object counts per stripe_version reported in HBS_LIVE_OBJS
 * (skippable heartbeat section). */
struct cluster_live_objs_report {
    uint32_t volume;
    uint64_t epoch;
    uint64_t stripe_version;
    uint8_t overflow; /* 1: leader had > META_LIVE_SV_MAX distinct nonzero stripe_versions */
    uint32_t nsv;     /* 0..META_LIVE_SV_MAX, ascending by stripe_version */
    struct meta_live_sv sv[META_LIVE_SV_MAX];
};
struct cluster_report {
    uint64_t beat_ns; /* for the reporter: when the heartbeat that this report goes into was built, on the clock of
                       * cluster_lease_covers; 0: it goes into none */
    uint32_t nvols, ndoms, nunreach, nisr, nfills;
    struct cluster_vol_report vols[CLUSTER_REPORT_VOLS];
    struct cluster_dom_report doms[CLUSTER_REPORT_DOMS];
    struct cluster_unreach unreach[CLUSTER_REPORT_UNREACH];
    struct cluster_isr_req isr[CLUSTER_REPORT_ISR];
    struct cluster_fill_report fills[CLUSTER_REPORT_FILLS];
};
/* A volume led here has a new request for the metadata group (any thread, an atomic store): the cluster thread sends
 * its next heartbeat within a duty round (100 ms) instead of after heartbeat_ms, so an ISR change waits that long. */
void cluster_beat_soon(void);
/* The same without the wait (any thread, no engine lock is taken): this server has begun to lead a volume, whose reads
 * wait until a heartbeat that says so has earned a lease (cluster_lease_covers). Sent at once, or 20 ms after the last
 * heartbeat, so that hundreds of volumes that begin together share a few. */
void cluster_beat_now(void);
/* TSDB_CLUSTER_TEST vol_trace=1 (tests only): the path of <state-dir>/voltrace, else NULL. The volume leader's driver
 * appends its ISR requests there with the core's reason (repld.c), beside the applied records (cmove_trace), so a test
 * tells a move's shrink (leave) from one for lag (drop). */
const char *cluster_vol_trace_path(void);
/* Fills `out` (zeroed) from what this server runs; called from the cluster thread once per heartbeat, so it must not
 * block. Without one (set before cluster_start) the server reports no volumes and no domains. */
typedef void (*cluster_report_fn)(void *arg, struct cluster_report *out);
void cluster_set_reporter(cluster_report_fn fn, void *arg);
/* The volume manager's claim health (any thread): 0 while claims of volumes granted to this node fail for reasons of
 * its own (the state disk, the storage), 1 once they work again. It goes into the heartbeat's flags (claim_ok), and
 * the leader lifts a CLAIM_FAILED bar only on the 0 -> 1 change. */
void cluster_set_claim_ok(int ok);

/* ---- liveness and leases (design-cluster.md §6.1, §7.1; DECISION D8 of r3-scope/PLAN.md) */
/* The serving loop's stamp: tsdbd's request loop calls it every round and every tick (any thread, an atomic store of
 * the monotonic clock). With cfg.loop_gated the cluster thread sends no heartbeat while the stamp is older than
 * CLUSTER_LOOP_STALE_MS, so a server whose loop hangs is marked down although its cluster thread runs. */
#define CLUSTER_LOOP_STALE_MS 2500 /* the loop ticks once a second when idle */
void cluster_loop_stamp(void);
/* 1 while this server holds a read lease (a Raft leader's HB_ACK extended it into the future of the cluster thread's
 * clock, CLOCK_BOOTTIME); 0 outside a cluster, so callers ask only about cluster volumes. Any thread, no lock. A volume led here is answered only while it holds (§7.1). */
int cluster_lease_valid(void);
/* 1 while this server holds a read lease and has earned one with a heartbeat built at beat_ns or later. A lease says that
 * no other server has been made the leader of what this server's heartbeat said it leads: the Raft leader refuses one to
 * a server that says it leads a volume which its record or a promotion gives to another. It says nothing of a volume that
 * this server began to lead after that heartbeat. So a volume counts as led under the lease only from the first
 * heartbeat on that said so (cluster_report.beat_ns; test_cluster leadlate, faultback). beat_ns 0: 0. */
int cluster_lease_covers(uint64_t beat_ns);
/* A request that was admitted under the lease checks again once its snapshot is taken (§7.1: an answer from a snapshot
 * taken after the lease ended, by a process paused in between, is a stale read): cluster_lease_gen() at admission,
 * cluster_lease_still(gen) later is 1 only while the lease holds and has not lapsed in between (a lease that ended
 * and was granted again bumps the gen). */
uint64_t cluster_lease_gen(void);
int cluster_lease_still(uint64_t gen);
/* The lease arithmetic (exported for the tests): a lease granted on a heartbeat sent at send_ns lasts until
 * send_ns + lease_ms * (1 - drift); a promotion away from a server is safe lease_ms * (1 + drift) after the Raft
 * leader's last answer to it (both on the clocks named, monotonic, ns). */
uint64_t cluster_lease_end(uint64_t send_ns, uint32_t lease_ms, uint32_t drift_ppm);
uint64_t cluster_lease_safe(uint64_t answer_ns, uint32_t lease_ms, uint32_t drift_ppm);

/* ---- data links (server/peerlink.h): the acceptor hands a data link's socket to this peerlink after the HELLO (a
 * member of this cluster, by id and identity); NULL (the default) refuses them. Any thread. Shutdown: cluster_set_peerlink(NULL),
 * then cluster_stop() (no hand-off is under way after it), and only then peerlink_free. */
struct peerlink;
void cluster_set_peerlink(struct peerlink *pl);
/* The acceptor's table, one peerlink per link kind (PL_KIND_*): a data link's HELLO of kind k goes to the peerlink
 * registered for k, and a kind without one (or at or above CLUSTER_PL_KINDS) is refused with a line.
 * cluster_set_peerlink(pl) is this for PL_KIND_LOG and PL_KIND_BULK. Any thread; each kind's pointer follows the
 * shutdown order above. -1 for PL_KIND_META (the cluster thread's own) or a kind out of range, else 0. */
#define CLUSTER_PL_KINDS 9
int cluster_set_peerlink_kind(int kind, struct peerlink *pl);

/* Promotion (design-cluster.md 6.2, r3e-failover). The Raft leader sends FENCE(v, fence) to the reachable ISR members of
 * a volume whose leader is gone; the cluster thread hands it to the handler (repld_fence), whose core saves the fence
 * before it answers. The answer, and a restarted leader's RESIGN, go back through cluster_vol_msg (any thread: queued
 * and sent by the cluster thread, to `to`, or the Raft leader when 0). */
/* READY (R4 plan D14): a volume leader's planned transfer drained; `epoch` its epoch, `durable` the end every write it
 * admitted lies below and the target acknowledged durable, `rid` the target node (server/ctransfer.c's ctr_ready). */
enum {
    CL_VMSG_FENCE_REPLY = 1,
    CL_VMSG_RESIGN = 2,
    CL_VMSG_READY = 3,
    CL_VMSG_BACKUP_PIN = 4,    /* P3: volume leader took cut at P (durable), requests BACKUP_PIN for backup_id (epoch) */
    CL_VMSG_BACKUP_RESULT = 5, /* P3: volume backup finished for backup_id (epoch): start=rc, rid=copied, last_epoch=skipped */
    CL_VMSG_RESTORE_DONE = 6,  /* P3: rep[0] finished restore_install_vol */
    /* Shared NFS mode member -> Raft leader proposals (docs/design-ha-modes.md §5.4–§5.5) */
    CL_VMSG_SH_SELF = 7,          /* VOLUME_SELF(volume, from, epoch) */
    CL_VMSG_SH_CLAIM_REFUSED = 8, /* CLAIM_REFUSED(volume, epoch, highest_seen=last_epoch) */
    CL_VMSG_SH_CLAIM_FAILED = 9,  /* CLAIM_FAILED(volume, epoch, reason=rid) */
    CL_VMSG_SH_RESERVE = 10,      /* VOLUME_RESERVE(volume, epoch, series=durable, states=last_epoch) */
    CL_VMSG_SH_DROP = 11,         /* VOLUME_DROP(volume, epoch, wm_gen=durable, dropped_before=last_epoch) */
    CL_VMSG_SH_ACK_DIV = 12,      /* Raft leader -> candidate: clear DIVERGED on volume (per-volume ack-divergence) */
};
struct cluster_vmsg {
    uint8_t kind;
    uint32_t volume;
    uint64_t epoch; /* FENCE_REPLY: the fence answered; RESIGN: the epoch resigned; READY: the leader's epoch */
    uint64_t durable, last_epoch, rid, start;
    uint32_t to;
};
void cluster_vol_msg(const struct cluster_vmsg *m);
typedef void (*cluster_fence_fn)(void *arg, uint32_t volume, uint64_t fence, uint32_t from);
void cluster_set_fence_handler(cluster_fence_fn fn, void *arg);
/* VOLCMD (R4): the Raft leader's command to a volume's member, frame F_VOLCMD {u8 kind, u32 volume, u64 epoch, u32 node,
 * u64 arg}: TRANSFER (to the volume leader: drain and report READY for a transfer to `node`), DROP_MEMBER (a move's
 * shrink of `node`, or a non-move R13 fast-disk rebuild shrink when bit 0x80 is set in `arg`:
 * `arg = (raft_term << 8) | (nomove ? 0x80 : 0) | (min_isr & 0x7f)`; senders keep `min_isr < 128`), CANCEL (a transfer is off: admit again). Handed to the handler (repld_volcmd) by the cluster
 * thread; sent by server/ctransfer.c and cmove.c (cluster_int.h cl_volcmd_send). The frame carries no Raft term: `from`
 * (the connection's member, or this server for its own) is all a receiver knows of the sender, and a deposed Raft
 * leader's TRANSFER or CANCEL at the volume's current epoch looks like the new one's. The receiving track (r4-transfer,
 * r4-move) must check `from` against the Raft leader it knows, or carry the term or a transfer id in `arg`. */
/* CL_VOLCMD_BACKUP's `arg` is the backup id; this top bit says "copy again whatever you answered before": the Raft
 * leader that found the volume's files gone from the target (a delete swept them in the failover gap) sets it on every
 * command of every attempt until that attempt's PIN (any node may hold an answer of before), and the worker drops its
 * cached "copied" answer for (volume, backup) instead of repeating it. */
#define CL_VOLCMD_BACKUP_FRESH (1ULL << 63)
enum {
    CL_VOLCMD_TRANSFER = 1,
    CL_VOLCMD_DROP_MEMBER = 2,
    CL_VOLCMD_CANCEL = 3,
    CL_VOLCMD_CONV_WORK = 4,
    CL_VOLCMD_BACKUP = 5,  /* P3: Raft leader -> volume leader: start physical backup `arg` into `dir` */
    CL_VOLCMD_RESTORE = 6, /* P3: Raft leader -> rep[0]: restore volume from backup */
};
/* R10 (E38): returns 1 while cluster members run mixed versions during a rolling upgrade (pauses conversions before
 * the next key; returns 0 until P1 rolling-upgrade version tracking lands, or when test hook overrides). */
int cluster_versions_mixed(void);
struct cluster_volcmd {
    uint8_t kind;
    uint32_t volume;
    uint64_t epoch; /* the volume's epoch the command is for (RESTORE: backup_id) */
    uint32_t node;
    uint64_t arg;                          /* RESTORE: rep[0] rid */
    char dir[META_BACKUP_DIR_MAX];         /* CL_VOLCMD_BACKUP only */
    uint8_t restore_uuid[16];              /* CL_VOLCMD_RESTORE: source cluster UUID */
    char restore_dir[META_BACKUP_DIR_MAX]; /* CL_VOLCMD_RESTORE: backup target directory */
};
typedef void (*cluster_volcmd_fn)(void *arg, const struct cluster_volcmd *c, uint32_t from);
void cluster_set_volcmd_handler(cluster_volcmd_fn fn, void *arg);
/* What a peerlink needs to dial and answer as this server (any thread, after cluster_start). 0, or -1 while this
 * server is in no cluster yet (id 0). */
struct cluster_self {
    int have_node;
    uint32_t id;
    uint8_t uuid[16], ident[16];
    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t secret_len;
    char advertise[128]; /* the peer address this server advertises */
};
int cluster_self(struct cluster_self *out);
/* This server's cluster and member id alone: false while it is in none (any thread, after cluster_start). */
bool cluster_self_id(uint8_t uuid[16], uint32_t *id);
/* Read-only peek of <state_dir>/NODE before cluster_start() (used by disks_prepare() to refuse foreign disks before
 * tsdb_open). Returns 1 if NODE exists with valid (cluster, node), 0 otherwise. */
int cluster_peek_node(const char *state_dir, uint8_t uuid_out[16], uint32_t *id_out);

/* ---- this server's replicated volumes as its metadata copy holds them (server/cvol.c) */
struct cluster_vol_rec {
    uint32_t number;
    char name[META_NAME_MAX];
    uint8_t uuid[16], cluster[16];
    uint32_t leader; /* the record's leader (rep[0] at VOLUME_ADD): the writer */
    uint64_t epoch;
    char leader_addr[META_ADDR_MAX]; /* its client address as the member list holds it ("" unknown): MOVED names it */
    uint64_t rid, open_gen; /* this server's replica: its instance and the last REPLICA_OPEN generation committed */
    uint64_t open_nonce;    /* and the nonce committed with it */
    /* replication (server/repld.c): the replicas in record order (the node index of the core, src/repl.h, is the
     * position here), with the peer address of each server as the member list holds it */
    uint32_t nrep;
    uint64_t set_version; /* the version of rep[]: an index into it means a node only together with it (meta.h, D8) */
    struct cluster_vol_rep {
        uint32_t node;
        uint64_t rid;
        uint8_t learner;
        uint8_t unanswered; /* kept in the ISR by the last promotion without a fence reply (meta.h; repl.h unanswered) */
        uint8_t state;      /* enum meta_member_state (R9 E29: retention for DOWN/held members) */
        uint32_t replaces;  /* a learner: the member it moves in for (0: none); that one's REMOVE gives it its
                             * slot (D10) */
        uint64_t hold_until_ms; /* proposer's wall clock (ms) until which automatic OUT is held; 0: no hold */
        char peer[META_ADDR_MAX];
    } rep[META_REPLICAS_MAX];
    uint32_t nisr;
    uint32_t isr[META_REPLICAS_MAX]; /* node ids */
    uint64_t isr_version;
    uint32_t min_isr, isr_lag_ms, unanswered_ms;
    uint8_t no_owner; /* no ISR member is up in the group's view: UNAVAILABLE(NO_OWNER), not MOVED to a dead leader */
    uint32_t repl_retain_mb, repl_retain_s, idle_seal_ms; /* the settings (meta.h) */
    uint32_t repl_retain_down_gb; /* R9 E29: per-server WAL retention budget for DOWN/held members, GB (meta.h) */
    uint32_t young_high_pct;      /* R9 E30: data dir fill % at which a member enters FULL (meta.h) */
    uint32_t rebuild_mb_s, rebuild_max, transfer_wait_ms, leader_balance_s; /* R4's settings (meta.h, D16) */
    uint32_t scrub_days, scrub_mb_s, scrub_out_count; /* R12/R13 scrub settings (meta.h, D2) */
    uint32_t young_warn_pct, young_move_pct, disk_stall_s; /* R13 fast-disk marks and probe stall (meta.h, D13) */
    uint8_t log_on_hdd; /* R13 E50: 1 grants HDD-only members compute cap (placer still prefers fast members) */
    /* R10 (r10-driver): volume redundancy and stripe metadata for tier attach / conversion handling */
    uint8_t redundancy, ec_k, ec_m;
    uint32_t nstripe;
    uint64_t stripe_version;
    uint8_t restore_active; /* P3 (E42): 1 between RESTORE_BEGIN and RESTORE_END */
    uint64_t push; /* cvol.c: the number of the push it came with, from 1; two of its threads hand records on, and a
                    * driver never goes back to an older one (repld_update) */
};
/* Called on the cluster thread after the metadata copy changed, once the copy holds this run's incarnation (so it
 * holds every REPLICA_OPEN committed before this start), with every replicated volume that names this server (`self`)
 * as a replica, ascending by number (at most CLUSTER_REPORT_VOLS; past that a line is logged); it must copy what it
 * keeps and not block. A volume that is no longer in the list was taken from this server and its v<N> is deleted, so
 * the lists are of states that never go back (as the copy below). */
typedef void (*cluster_vol_watch_fn)(void *arg, uint32_t self, const struct cluster_vol_rec *v, uint32_t n);
void cluster_set_volume_watch(cluster_vol_watch_fn fn, void *arg);

/* Shared NFS mode volume record pushed to server/shvol.c whenever the metadata copy moves (including from the
 * persisted stale copy on startup for M18 reserved-epoch self-claim). */
struct cluster_shared_vol_rec {
    uint32_t number;
    char name[META_NAME_MAX];
    uint8_t uuid[16];
    struct meta_storage st;
    uint32_t leader;
    uint64_t epoch;
    uint64_t highest_seen;
    uint32_t series_reserved, states_reserved;
    uint64_t wm_gen;
    int64_t dropped_before;
    struct meta_positions pos;
    uint8_t dom_state; /* enum meta_domain_state */
    uint32_t lease_s;
    uint8_t read_barrier;
    uint8_t failover;
    uint64_t applied;
    uint8_t copy_stale;
};
typedef void (*cluster_shared_watch_fn)(void *arg, uint32_t self, const struct cluster_shared_vol_rec *v, uint32_t n);
void cluster_set_shared_watch(cluster_shared_watch_fn fn, void *arg);
/* Optional callback invoked when CLUSTER_OP_VOLUME_ACK_DIVERGENCE succeeds (clears local in-memory diverged state). */
void cluster_set_shared_ack_div_fn(void (*fn)(uint32_t vol));
int cluster_shared_mode(void);

/* R14 (D25): settings watch called on the cluster thread once settings are initialised and on every settings_version
 * change (must not block). Safe to register before or after cluster_start(). Returns 0, or -1 if table is full. */
typedef void (*cluster_settings_watch_fn)(void *arg, uint64_t version, const struct meta_settings *s);
int cluster_add_settings_watch(cluster_settings_watch_fn fn, void *arg);
void cluster_del_settings_watch(cluster_settings_watch_fn fn, void *arg);

/* ---- the whole metadata copy as one snapshot (S2-1: TOPOLOGY, STATUS, MOVED; s2e's routing, r3e, R8 read it)
 * The cluster thread builds a new snapshot after every applied batch, snapshot install and copy swap (whatever moved
 * `applied`, its term or the restore generation) and publishes it by an atomic pointer swap. cluster_copy_get() (any
 * thread, no lock, never blocks) returns the current one with a reference, NULL before this server holds an
 * initialised copy or after cluster_stop; every get is paired with one cluster_copy_put(). A snapshot never changes
 * and lives until its last reference goes; holding one does not hold the cluster thread up (it is only memory). It is
 * as stale as any copy: leaders check epochs (design-cluster.md 2.4), but within a process it never goes back, except
 * for a restore of the group (a higher restore generation): while a member made a voter builds its state again from the
 * Raft log, the last snapshot stays (hand_out, cluster.c). A get and a put each write two shared counters
 * (cache lines every reader shares): a hot path (s2e's per-request routing) keeps a snapshot per thread and gets a new
 * one only when cluster_copy_builds() moved, so that per request it only reads a shared line.
 * Member states (to settle in S3/s2e, nothing proposes them yet): TOPOLOGY's alive and cluster_vol_owner take META_UP
 * only, so a DRAINING leader would show alive 0 and its volumes NO_OWNER; OUT members stay in the copy for good (a
 * new member may reuse an OUT member's peer address), so TOPOLOGY's nodes and STATUS's peers list them. */
struct cluster_copy_member {
    uint32_t id;
    uint32_t replaced_by;     /* R9/R13: non-zero while node replace OLD NEW is active on this member */
    uint8_t state;            /* enum meta_member_state */
    uint8_t flags;            /* enum meta_member_flags */
    uint8_t role;             /* enum meta_role (R13, E20, E49) */
    uint8_t capability;       /* enum meta_cap bitmask (R13, E49) */
    uint8_t down_reason;      /* enum meta_down_reason (META_DOWN_NONE unless state == META_DOWN) */
    uint64_t incarnation;
    uint64_t down_since_ms;   /* proposer wall clock ms when marked DOWN (0 unless state == META_DOWN) */
    uint64_t hold_until_ms;   /* proposer wall clock ms until which automatic OUT is held (0: none) */
    char addr[META_ADDR_MAX]; /* the client address, host:port */
    char peer[META_ADDR_MAX]; /* the peer address */
    char rack[META_RACK_MAX]; /* failure domain / rack ("" if none) */
    char power_feed[META_FEED_MAX]; /* failure domain / power feed ("" if none) */
    uint32_t ndisks;
    struct meta_disk disks[META_DISKS_MAX]; /* committed disks (R13, E52) */
};
struct cluster_copy_vol {
    uint32_t number;
    char name[META_NAME_MAX]; /* what clients name it by (tsdbc_series_at's path) */
    uint8_t kind;             /* enum meta_vol_kind */
    uint32_t leader; /* the record's leader (writer, shared: owner); 0: none */
    uint64_t epoch;
    uint32_t nrep;
    struct cluster_copy_rep {
        uint32_t node;
        uint8_t learner;
        uint32_t replaces; /* non-zero while replacing another replica during VOLUME_MOVE (D10) */
        uint64_t rid;      /* replica identity (used by cvolset_rec_stale to skip stale watch pushes) */
    } rep[META_REPLICAS_MAX]; /* in record order */
    uint32_t nisr;
    uint32_t isr[META_REPLICAS_MAX]; /* node ids, ascending */
    uint32_t min_isr;
    /* R8: an erasure-coded volume's (redundancy META_RED_EC) k + m, its stripe group (position -> node) and version,
     * and whether its orphan collection is suspended (E14); a replicas volume has 0 in all of them */
    uint8_t redundancy, ec_k, ec_m, gc_suspended;
    uint32_t nstripe;
    uint32_t stripe[META_STRIPE_MAX];
    struct meta_stripe_pos stripe_pos[META_STRIPE_MAX]; /* R9 (D9, D10): per-position WHOLE/FILLING + prev */
    uint64_t stripe_version;
    struct meta_conv conv; /* R10 (D26): active redundancy conversion record (phase == META_CONV_NONE when idle) */
    uint8_t mixed_redundancy, mixed_k, mixed_m; /* R10 (D29): leftover EC geometry after a cancelled REENCODE */
    uint64_t mixed_sv_lo, mixed_sv_hi;
    /* P3 (E42, §14.3): active backup pin replicated in metadata copy */
    uint64_t backup_pin_id;
    uint64_t backup_pin_pos;
    uint64_t backup_pin_expires_ms;
};
struct cluster_copy {
    uint64_t applied, applied_term, restore_gen, settings_version;
    uint32_t self; /* this server's member id (0: none yet) */
    uint32_t nmembers, nvolumes;
    uint32_t rebuild_mb_s;        /* R9/R13: rebuild rate, MB/s (default 200) */
    uint32_t balance_mb_s;        /* R9/R13: balancer & local chunk move rate, MB/s (0: = rebuild_mb_s, meta.h:240) */
    uint32_t rebuild_concurrency; /* R9 (D11, D23): objects in flight per server */
    uint32_t scrub_days, scrub_mb_s, scrub_out_count; /* R12/R13 scrub settings (D2) */
    uint32_t young_warn_pct, young_move_pct, young_high_pct, disk_stall_s; /* R13 fast-disk marks & stall (D13) */
    uint8_t log_on_hdd; /* R13 E50: 1 grants HDD-only members compute cap (placer still prefers fast members) */
    uint64_t backup_id;       /* P3: active backup id (0: none) */
    uint64_t last_backup_id;  /* P3: last completed backup id (0: none) */
    uint64_t last_backup_ms;  /* P3: completed_ms of last completed backup (0: none) */
    uint32_t triple[3];       /* P1/U1: recorded compat triple {disk, meta, peer} */
    const struct cluster_copy_member *members; /* ascending by id */
    const struct cluster_copy_vol *volumes;    /* ascending by number */
};
const struct cluster_copy *cluster_copy_get(void);
void cluster_copy_put(const struct cluster_copy *c);
/* P3 (E42, §14.3): lock-free ecgc_pinned_fn callback checking whether `volume` holds an active backup pin. */
bool cluster_volume_backup_pinned(void *ctx, uint32_t volume);
/* how many snapshots this process has published: unchanged means a snapshot held since is still the current one */
unsigned long cluster_copy_builds(void);
/* Tests only (test_cluster ccstress), with no cluster running in the process: snapshots are swapped in while one reader
 * stands still inside cluster_copy_get, then `publishes` more while `readers` threads loop get/put; 0 when no swap
 * waited for the reader, all were published within `ms` and every reader saw what it held intact, else -1. why: a line
 * either way (counts, the longest swap). */
int cluster_copy_stress(unsigned readers, unsigned long publishes, unsigned ms, char *why, size_t wn);
const struct cluster_copy_member *cluster_copy_member(const struct cluster_copy *c, uint32_t id); /* NULL: none */
/* True when member `m` acts as a client gateway (accepts client connections and forwarding): role is compute or both,
 * not a witness (META_MF_VOLUMES_OK), and advertises a non-zero client port. Storage-only nodes (--role storage) and
 * witnesses serve internal cluster traffic only. */
static inline bool cluster_member_is_gateway(const struct cluster_copy_member *m)
{
    if (!m || !(m->flags & META_MF_VOLUMES_OK) || m->role == META_ROLE_STORAGE)
        return false;
    return meta_addr_has_client_port(m->addr) != 0;
}
/* R13 (E49, E52): copy member `node`'s committed disks, declared role and computed capability from the published
 * metadata copy (any thread, lock-free via cluster_copy_get). Returns the count copied into `out[0..cap)` (capped at
 * `cap`), or -1 if no copy is published or `node` is unknown. `out` may be NULL when only metadata pointers are read.
 * Note: a member with 0 registered disks reports capability == META_CAP_NONE; check `*total_out == 0` when treating
 * unregistered (pre-r13-start) members as unrestricted. */
int cluster_member_disks(uint32_t node, struct meta_disk *out, uint32_t cap, uint32_t *total_out, uint8_t *role_out,
                         uint8_t *cap_out);
/* R13 (r13-start): read-only access to the freshest persisted metadata state loaded synchronously by cluster_start()
 * (max of Raft snapshot and persisted copy), so disks_start() sees committed STORE_ADD/STORE_CLASS/DESTROYED on
 * restart even before a voter catches up with the leader. */
int cluster_initial_disk_lookup(const uint8_t store_id[16], uint32_t *node_out, struct meta_disk *disk_out);
uint32_t cluster_initial_self_disks(struct meta_disk *out, uint32_t cap);
const struct cluster_copy_vol *cluster_copy_vol(const struct cluster_copy *c, uint32_t number);    /* NULL: none */
/* the volume named `name` (n bytes, no NUL needed), NULL: none (s2e routes series ops that name a volume by it) */
const struct cluster_copy_vol *cluster_copy_vol_named(const struct cluster_copy *c, const char *name, size_t n);
/* The role of member `node` in volume v as TOPOLOGY says it (TSDB_ROLE_*, D9: no new role before S3): the leader
 * OWNER, a replica in the ISR STANDBY, any other replica (a learner too) FOLLOWER, anyone else NONE. */
int cluster_copy_role(const struct cluster_copy_vol *v, uint32_t node);
/* R13 (r13-place; E51, §15.3): 1 if EC volume `v`'s active stripe group spans more than one chunk disk class. */
int cluster_copy_stripe_mixed(const struct cluster_copy *c, const struct cluster_copy_vol *v);
/* Where requests for volume `vol` go, from the current snapshot: 1 when it has a leader whose member is UP and is
 * another server, 2 when that leader is this server (the snapshot's self), with its id, the epoch and its client
 * address in addr, cap bytes; 0 when there is none (no copy, no such volume, no leader, or the leader is not UP).
 * Never turn a 2 into MOVED: the client would follow it back here until its retry budget ran out. Any thread; never call it on the cluster thread's own path (vol_watch_duty and the like
 * read C.sm directly). */
/* Same as cluster_vol_owner, using a snapshot the caller already holds (c may be NULL). */
int cluster_copy_vol_owner(const struct cluster_copy *c, uint32_t vol, uint32_t *node, uint64_t *epoch, char *addr,
                           size_t cap);
int cluster_vol_owner(uint32_t vol, uint32_t *node, uint64_t *epoch, char *addr, size_t cap);

/* ---- users and grants in the metadata group (design-cluster.md C22, design-ha-modes.md :916; S2-1) */
struct cluster_user_rec {
    const char *name;    /* at most USER_NAME_MAX bytes */
    uint32_t uid;        /* assigned by the state machine, never reused */
    uint64_t version;    /* the index of the entry that last put the user: what a conditional put names */
    const uint8_t *blob; /* META_USER_UID_LEN bytes of uid (little-endian), then the user's compacted USERS records */
    uint32_t len;
};
/* The group stores any blob a holder of the cluster secret puts under a name (meta.c checks only the uid): a consumer
 * decodes it (user_blob_decode), refuses one that does not decode, and checks that the user it holds has the record's
 * name, before it lets anyone log in with it.
 * Called on the cluster thread with every user of the metadata copy, ascending by name, and the applied index the
 * list is at, after the copy changed its users (an entry or a snapshot) and once when a callback is set while the copy
 * has any. The records point into the copy and are valid during the call only: it must copy what it keeps and not
 * block. It returns 0, or non-zero when it could not take the list (out of memory): the list is pushed again on the
 * next tick (100 ms) until it is taken. NULL stops the calls. Any thread. */
typedef int (*cluster_users_fn)(void *arg, const struct cluster_user_rec *u, uint32_t n, uint64_t applied);
void cluster_set_users_watch(cluster_users_fn fn, void *arg);

/* The catch-up barrier (D-S2): 0 from cluster_start until this server has heard a Raft leader's commit index in this
 * run (an HB_ACK from the leader it names that grants the lease, so that leader holds the check-quorum lease; the leader
 * itself: its commit index once an entry of its own term is committed) and its copy has applied up to it; 1 from then on, also while it is cut off later (a member cut off
 * keeps the users it has until it hears the group, ha-modes :916). Logins wait for it, so a restarted server never
 * accepts a user whose drop committed while it was down. Any thread. */
int cluster_users_caught_up(void);
/* R8 (D9): 1 while copy `c` (cluster_copy_get) has applied the Raft leader's commit index heard last (from a heartbeat
 * ack that grants the lease, or on the leader its own) and the lease of that heartbeat still holds (counted from its
 * send time, at most 2 s): no other leader can have committed past what `c` shows. A chunk store that opened unsure is
 * raised to a volume's epoch taken from `c` only then. The caller reads the clock itself, so a stalled cluster thread
 * makes it 0, never a stale 1. 0 for NULL. Any thread. */
int cluster_copy_caught_up_at(const struct cluster_copy *c);
/* the same for the copy published now (a get and a put around cluster_copy_caught_up_at) */
int cluster_copy_caught_up(void);
/* the number of chunk stores UP on this server (chunksrv_cluster.c), sent in every heartbeat (HBS_STORES): the
 * proposer of an erasure-coded volume picks its stripe group among the members that report one or more */
void cluster_set_chunk_stores(uint32_t n);
/* R9 (D5, D17; filled by r9-hb): HBS_NODE fields sent in every heartbeat. Any thread. */
void cluster_set_opening(int opening);
void cluster_set_failstop(int failstop);
void cluster_set_fill_pct(uint8_t pct);
/* R9 (E30, D17): lock-free getters for this server's data-dir fill %, cluster young_high_pct, and FULL hysteresis
 * state (enters at fill_pct >= young_high_pct, clears only at fill_pct < young_high_pct - 2). Any thread. */
uint8_t cluster_get_fill_pct(void);
uint32_t cluster_young_high_pct(void);
int cluster_self_full(void);
/* 1 when TSDB_CLUSTER_TEST fill_pct=N or fill_pct_file=1 override is active (preserves r9-full single-dir tests). */
int cluster_fill_override_active(void);

/* R13 (r13-fill, E53, §15.4): Raft-leader aggregated disk usage totals per class across all heard members. */
struct cluster_disk_class_totals {
    uint32_t disks;
    uint32_t warn_disks;
    uint32_t move_disks;
    uint32_t full_disks;
    uint64_t size_bytes;
    uint64_t young_data_bytes;
    uint64_t retained_bytes;
    uint64_t retired_bytes;
    uint64_t local_bytes;
    uint64_t index_bytes;
    uint64_t chunk_bytes;
};
/* Returns 1 if this server is the Raft leader and filled `out[0..META_DISK_CLASS_LAST]`, else 0. Thread-safe. */
int cluster_disk_usage_totals(struct cluster_disk_class_totals out[META_DISK_CLASS_LAST + 1]);
/* R9 (D10, D11; filled by r9-fill): HBS_FILL entries published by sfill for the heartbeat path. Any thread. */
void cluster_set_fills(const struct cluster_fill_report *fills, uint32_t nfills);
/* R10 (D26, D28): HBS_LIVE_OBJS entries published by volume leaders for the heartbeat path. Any thread. */
void cluster_set_live_objs(const struct cluster_live_objs_report *live, uint32_t nlive);
/* R9 (r9-whole): register a callback for place_duty to kick volume EC GC on PLACE_PROP_GC_RELEASE. */
void cluster_set_gc_kick(void (*fn)(uint32_t volume));
/* R9 (D5): before tsdbd exits 1 on fail-stop, ask the cluster thread to send one last heartbeat with failstop=1 to the
 * Raft leader it knows and wait at most timeout_ms (capped at 100 ms). Safe no-op when the cluster thread is not
 * running. */
void cluster_failstop_beat(unsigned timeout_ms);
/* The applied index through which the users watch has every change of the group's users (the index of the copy when
 * the watch was last given, or found to have, its users): a forwarded request's owner refuses it with UNAVAILABLE while
 * this is below the index the entry node's users were at (fwdreq.h), so a user added a moment ago is retried, never
 * refused AUTH. 0 until the first push. Any thread. */
uint64_t cluster_users_through(void);

enum { CLUSTER_USER_PUT = 1, CLUSTER_USER_DEL = 2 };
#define CLUSTER_LAGGARDS_MAX 64
struct cluster_laggard {
    uint32_t id;      /* a member (not OUT) */
    uint64_t applied; /* the applied index its last heartbeat reported; 0: not heard */
};
/* Proposes USER_PUT (`blob`, `len`: META_USER_UID_LEN bytes, which the state machine overwrites with the uid, then
 * the records; conditional on `version`, 0 to create) or USER_DEL (blob, len and version unused) through the Raft
 * leader (this server, or the leader it knows, over the admin link with the cluster secret). Returns once the entry
 * is committed and applied on the leader and every member has reported an applied index at or above it, or wait_ms
 * after that: *index is the entry's index, *uid the user's, lag[0 .. *nlag) the members still below it (at most
 * CLUSTER_LAGGARDS_MAX). Result: META_OK, a META_ERR_* of the operation (STALE, EXISTS, NOTFOUND, INVALID, RANGE), or
 * a CLUSTER_ERR_* (NOTLEADER when no leader is known, RETRY when the outcome is unknown: read the user again before
 * deciding). `actor` (NULL: the operator) and `actor_version`: the user whose rights allowed the change, as the
 * caller's copy holds them; the op is then STALE unless the actor still has that version (meta_op_user_put_as).
 * Blocks: never on the cluster thread. */
int cluster_user_propose(int op, const char *name, const void *blob, uint32_t len, uint64_t version,
                         const char *actor, uint64_t actor_version, int wait_ms, uint64_t *index, uint32_t *uid,
                         struct cluster_laggard *lag, uint32_t *nlag);
/* The read barrier of the users (A32): the Raft leader's commit index, taken while it holds its lease, in *index once
 * every member has reported an applied index at or above it, or wait_ms after that (lag, nlag: as
 * cluster_user_propose's). The caller then waits until cluster_users_through() reaches *index: its copy then holds
 * every change acknowledged before the call. Result: META_OK, CLUSTER_ERR_NOTLEADER (no leader known),
 * CLUSTER_ERR_STATE (a leader without its lease yet), CLUSTER_ERR_RETRY (no answer). Blocks: never on the cluster
 * thread. */
int cluster_user_sync(int wait_ms, uint64_t *index, struct cluster_laggard *lag, uint32_t *nlag);

struct cluster_vol_status {
    struct cluster_vol_report v;
    uint64_t local_fault_s; /* how long the owner has reported a fault of this volume's domain, without a break */
    uint64_t fault_ns;      /* inside the server: when that fault began, on its own clock; 0 none */
};
struct cluster_heard {
    uint32_t id;
    uint64_t ago_ms; /* UINT64_MAX: never */
    uint64_t incarnation;
    uint8_t flags;       /* enum meta_member_flags as the member reported them */
    uint8_t core_dropped;
    uint8_t read_barrier; /* 1: the node runs with the read barrier */
    uint8_t opening;      /* R9 (D5): HBS_NODE 1 while initial startup volume opens are in progress */
    uint8_t failstop;     /* R9 (D5): HBS_NODE 1 on a fail-stop last-gasp heartbeat */
    uint8_t fill_pct;     /* R9 (D17): HBS_NODE data-dir fill % (0..100, or 0xff unknown) */
    uint64_t state_free;  /* free bytes of its state directory */
    uint32_t nvols, ndoms;
    struct cluster_vol_status *vols;
    struct cluster_dom_report *doms;
    uint32_t nunreach; /* the servers its heartbeat says it cannot reach on the data links */
    struct cluster_unreach unreach[CLUSTER_REPORT_UNREACH];
    uint64_t answered_ms; /* on the Raft leader: since its last lease-granting HB_ACK to it (UINT64_MAX: none) */
    int64_t lease_left_ms; /* the server's own entry: how long its lease still runs (< 0: expired) */
    char *sections;        /* formatted registered heartbeat sections (creport.h); NULL when none */
    uint32_t nfills;
    struct cluster_fill_report *fills;
    /* R14 (r14-progress, D23): latest HBS_PROGRESS per member from STATUS appended block (stalled computed on leader). */
    uint32_t nprogress_vols;
    struct creport_vol_progress *progress_vols;
    uint32_t nprogress_stores;
    struct creport_store_progress *progress_stores;
    uint32_t nlive_objs;
    struct cluster_live_objs_report *live_objs;
};
struct cluster_status {
    uint32_t self;
    uint8_t mode, role; /* role: raft_role (0 follower, 1 pre-candidate, 2 candidate, 3 leader) */
    uint8_t stale;      /* 1: the image is this member's persisted copy of an earlier run, or the state it served
                         * before its core started, not yet confirmed by its core or a stream */
    uint64_t term, commit, applied;
    uint32_t leader;
    uint32_t nheard;
    struct cluster_heard *heard;
    uint8_t users_caught_up; /* cluster_users_caught_up() on that server */
    /* planned leader transfers (R4 D14, D15): enum cluster_tr_count; the Raft leader's side counts only on the one that
     * ran them (a transfer's state lives in memory), the volume leaders' side on every member */
    uint32_t ntr;
    uint64_t tr[16];
    char moves[8192]; /* the Raft leader's moves running, a line each with its step and age (cmove_status) */
    char links[1024]; /* the answering server's peer data links up, per kind and frame check (peerlink_links_status) */
    uint64_t wall_ms; /* server wall clock (ms) when STATUS was built (for down age, hold left, OUT deadline, guard) */
    const uint8_t *image;
    size_t image_len;
};
enum cluster_tr_count {
    CL_TR_STARTED,   /* the Raft leader: transfers it sent TRANSFER for (an operator's and the balance's) */
    CL_TR_DONE,      /* the new leader was the target */
    CL_TR_TIMEDOUT,  /* no READY within transfer_wait_ms + 1 s: CANCEL */
    CL_TR_CANCELLED, /* CANCEL for another reason (a refused promotion, a lost epoch) */
    CL_TR_FALLBACK,  /* the targeted promotion was dropped after READY: a failover by another name */
    CL_TR_BALANCE,   /* of those started, by leader balance */
    CL_TR_DRAIN_TIMEDOUT, /* the volume leaders here: drains that gave up before READY */
    CL_TR_BLIND,     /* records admitted after READY's hard cap (10 x transfer_wait_ms); they may be cut */
    CL_TR_READY,     /* READYs sent */
    CL_TR_CUTS,      /* replica log cuts that removed records here (REPL_A_TRUNCATE below the log's end) */
    CL_TR_MV_STARTED,   /* the Raft leader: replica moves it proposed the REPLICA_ADD of (cmove.c) */
    CL_TR_MV_DONE,      /* moves it ended with the REMOVE of the replaced member */
    CL_TR_MV_CANCELLED, /* moves it ended with the REMOVE of the learner (`--cancel`) */
    CL_TR_N
};
/* The volume leaders' counters (CL_TR_DRAIN_TIMEDOUT and on) come from tsdbd's driver; without one they read 0. */
typedef void (*cluster_drv_counts_fn)(uint64_t out[CL_TR_N]);
void cluster_set_drv_counts(cluster_drv_counts_fn fn);
/* R9 (D4, r9-out): count of times automatic OUT proceeded past the mass-OUT guard bound. Any thread. */
uint64_t cluster_out_guard_passed(void);
/* Lock-free/short-lock cluster metrics snapshot published by the cluster thread for server/metrics.c (R14 D22). */
#define CLUSTER_RAFT_MEMBERS_MAX 16
struct cluster_metrics_snap {
    uint64_t raft_term;
    uint8_t mode;              /* enum cluster_mode */
    uint8_t raft_role;         /* 0 follower, 1 pre-candidate, 2 candidate, 3 leader */
    uint8_t raft_leader;       /* 1 if this server is currently the Raft leader, else 0 */
    uint8_t raft_quorum;       /* 1 if metadata quorum holds from this server's view, else 0 */
    uint32_t raft_leader_id;   /* known Raft leader node id (0 if unknown) */
    uint64_t raft_commit;
    uint64_t raft_applied;
    uint64_t raft_commit_lag;  /* commit > applied ? commit - applied : 0 */
    uint32_t nvoters;
    uint32_t voters[CLUSTER_RAFT_MEMBERS_MAX];
    uint32_t nlearners;
    uint32_t learners[CLUSTER_RAFT_MEMBERS_MAX];
    uint64_t tr[CL_TR_N];      /* transfer and move counters (Raft leader's side) */
    uint64_t out_guard_passed; /* cluster_out_guard_passed() */
};
void cluster_metrics_get(struct cluster_metrics_snap *out);

/* Leaf-locked cluster-wide heartbeat & per-disk health snapshot for the gateway monitoring UI (server/cluster_ui.c).
 * Published periodically on the cluster thread; readers get an immutable refcounted view via cluster_ui_hb_get()
 * and release it via cluster_ui_hb_free() with zero cluster locks held. */
struct cluster_ui_disk_hb {
    uint8_t store_id[16];
    uint8_t disk_class; /* enum meta_disk_class */
    uint8_t uses;       /* enum meta_disk_uses bitmask */
    uint8_t state;      /* enum meta_store_state */
    uint8_t have_usage;
    uint8_t fill_flags; /* HBS_DISK_F_* */
    uint8_t dev_flags;  /* HBS_DISK_DF_* */
    uint8_t young_fill_pct;
    uint8_t chunk_fill_pct;
    uint64_t size_bytes;
    uint64_t sync_us;
    uint64_t young_bytes;
    uint64_t chunk_bytes;
    uint64_t retained_bytes;
    uint64_t retired_bytes;
    uint64_t local_bytes;
    uint64_t index_bytes;
    uint8_t have_iostat; /* 1 when HBS_IOSTAT counters were heard for this disk */
    uint64_t read_ops;
    uint64_t write_ops;
    uint64_t sync_ops;
    uint64_t read_bytes;
    uint64_t write_bytes;
    uint64_t read_wait_ns;
    uint64_t write_wait_ns;
    uint64_t sync_wait_ns;
    uint32_t active_reads;
    uint32_t active_writes;
    uint32_t queued_reads;
    uint32_t queued_writes;
};
struct cluster_ui_member_hb {
    uint32_t id;
    uint64_t heard_age_ms; /* UINT64_MAX: never heard */
    uint8_t opening;
    uint8_t failstop;
    uint8_t fill_pct; /* 0..100, or 0xff unknown */
    uint8_t allow_shared_device;
    uint8_t drain_no_space;
    uint32_t class_mismatches;
    uint32_t chunk_stores;
    uint32_t ndisks;
    const struct cluster_ui_disk_hb *disks; /* points into snap's flat disk array, or NULL */
};
struct cluster_ui_hb_snap {
    uint8_t scope; /* 0: none, 1: self_only (watcher), 2: cluster (voter: leader or follower) */
    uint32_t nmembers;
    const struct cluster_ui_member_hb *members;
};
void cluster_ui_hb_enable(void);
const struct cluster_ui_hb_snap *cluster_ui_hb_get(void);
void cluster_ui_hb_free(const struct cluster_ui_hb_snap *snap);

/* P4 (p4-clock): per-peer wall-clock offset estimate (peer wall clock minus local wall clock, corrected by RTT/2,
 * minimum-RTT sample over the last 60 s). Thread-safe; returns entries written (ascending by peer id, excluding self). */
struct cluster_peer_clock {
    uint32_t peer;
    int64_t offset_ns;
    uint64_t rtt_ns;
};
size_t cluster_peer_clock_offsets(struct cluster_peer_clock *out, size_t cap);
/* Parses a STATUS body; `image` points into it, `heard` is allocated (cluster_status_free). 0 or -1. */
int cluster_status_parse(const uint8_t *body, size_t len, struct cluster_status *st);
void cluster_status_free(struct cluster_status *st);

/* One admin request to `addr` (host:port, the server's peer address): connects, authenticates with the secret, sends
 * the op and waits up to timeout_ms for the reply. Returns 0 with the op's result in *rc and its body in *reply
 * (malloc'ed; the caller frees it), -2 on compatibility triple/version mismatch (with both triples/versions in err),
 * or -1 with a sentence in err. */
int cluster_admin(const char *addr, const uint8_t *secret, size_t secret_len, int op, const void *req,
                  size_t req_len, int timeout_ms, int *rc, uint8_t **reply, size_t *reply_len, char *err,
                  size_t errn);

/* P1 (E37, §14.1): custom heartbeat section HBS_BUILD = 13 registered via creport_section() carrying each member's
 * compat triple, supported max_level, rules_mask, and build id. */
#define HBS_BUILD 13
#define CLUSTER_BUILD_MAX 128

struct cluster_build_info {
    uint32_t triple[3];                /* {disk, meta, peer} */
    uint32_t max_level;                /* META_LEVEL supported by this member */
    uint32_t rules_mask;               /* behaviour rules mask */
    uint64_t incarnation;              /* member incarnation the heartbeat came in */
    char build[CLUSTER_BUILD_MAX + 1]; /* NUL-terminated build string */
};

/* Latest decoded HBS_BUILD heard from member `node_id` (any thread, thread-safe).
 * Returns 1 and fills *out (when non-NULL) if heard, 0 otherwise. */
int cluster_member_build(uint32_t node_id, struct cluster_build_info *out);
/* P1 (E37, E38, §14.1): committed cluster version (0 before initialised or after stop). Any thread. */
uint32_t cluster_version(void);
/* P1 (E38): 1 while >= 2 distinct non-empty build strings are reported among UP members via HBS_BUILD, else 0. */
int cluster_builds_mixed(void);
/* P1 (E38): monotonic seconds since UP members' builds became mixed (0.0 when homogeneous). Any thread. */
double cluster_builds_mixed_seconds(void);

/* The secret file: its bytes, without one trailing newline; CLUSTER_SECRET_MIN bytes at least. A regular file that
 * neither its group nor others may read or write (it is full control of the metadata), else refused. 0 or -1 with
 * err. */
int cluster_read_secret(const char *path, uint8_t *out, size_t cap, size_t *len, char *err, size_t errn);

/* `tsdb cluster secret FILE`: a new secret (32 random bytes, hex) in a new file of mode 0600, synced. 0 or -1 with
 * err; an existing file is never overwritten. */
int cluster_make_secret(const char *path, char *err, size_t errn);

/* HMAC-SHA256 over the concatenation of n parts (the handshake and the frame tags use it; exported for the tests). */
void cluster_hmac_parts(const uint8_t *key, size_t klen, int n, const void *const *part, const size_t *len,
                        uint8_t out[32]);

/* The VOLUME_ADD body (at most 2 + META_NAME_MAX + 4 bytes). */
size_t cluster_volume_add_encode(const char *name, uint32_t replicas, uint8_t *out);
/* the body of CLUSTER_OP_VOLUME_ADD_EC: the same with k + m of an erasure-coded volume (R8; replicas 0: m + 1) */
size_t cluster_volume_add_ec_encode(const char *name, uint32_t replicas, uint8_t k, uint8_t m, uint8_t *out);
size_t cluster_volume_force_encode(uint32_t volume, uint32_t node, uint8_t *out); /* 8 bytes */
/* The bodies of VOLUME_TRANSFER and REPLICA_RESET (8 bytes, as VOLUME_FORCE's) and VOLUME_MOVE (16 bytes); the
 * decoders take exactly that many bytes (0, else -1). */
size_t cluster_volume_move_encode(uint32_t volume, uint32_t from, uint32_t to, uint32_t flags, uint8_t *out);
int cluster_volume_move_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *from, uint32_t *to,
                               uint32_t *flags);
int cluster_volume_force_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *node);
/* R9 admin op bodies (D22): NODE_OUT/DRAIN/DESTROYED (4 bytes), NODE_HOLD (12 bytes), NODE_REPLACE (8 bytes),
 * VOLUME_MOVE_POS (12 bytes); decoders accept exact lengths only (0, else -1). */
size_t cluster_node_op_encode(uint32_t node, uint8_t *out);
int cluster_node_op_decode(const uint8_t *p, size_t n, uint32_t *node);
/* NODE_DRAIN: 4 bytes (flags=0) or 8 bytes (node, flags); backward-safe decoder accepts both. */
size_t cluster_node_drain_encode(uint32_t node, uint32_t flags, uint8_t *out);
int cluster_node_drain_decode(const uint8_t *p, size_t n, uint32_t *node, uint32_t *flags);
size_t cluster_node_hold_encode(uint32_t node, uint32_t for_s, uint32_t flags, uint8_t *out);
int cluster_node_hold_decode(const uint8_t *p, size_t n, uint32_t *node, uint32_t *for_s, uint32_t *flags);
size_t cluster_node_replace_encode(uint32_t old_node, uint32_t new_node, uint8_t *out);
int cluster_node_replace_decode(const uint8_t *p, size_t n, uint32_t *old_node, uint32_t *new_node);
/* NODE_REPLACE --cancel: 12-byte body (old_node, 0, CLUSTER_REPLACE_CANCEL); decoder accepts 8 bytes (start) or 12 bytes. */
enum { CLUSTER_REPLACE_CANCEL = 1 };
size_t cluster_node_replace_cancel_encode(uint32_t old_node, uint8_t *out);
int cluster_node_replace_decode_ex(const uint8_t *p, size_t n, uint32_t *old_node, uint32_t *new_node, uint32_t *flags);
size_t cluster_volume_move_pos_encode(uint32_t volume, uint32_t pos, uint32_t to, uint8_t *out);
int cluster_volume_move_pos_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *pos, uint32_t *to);
/* R9 (D19): CLUSTER_OP_BALANCE body (4 bytes: u32 flags). */
size_t cluster_balance_encode(uint32_t flags, uint8_t *out);
int cluster_balance_decode(const uint8_t *p, size_t n, uint32_t *flags);
/* R13 (D19, r13-dev): DISK_OUT/DISK_REPLACE (20 bytes: u32 node + store_id[16]) and DISK_CLASS (21 bytes: + u8 cls). */
size_t cluster_disk_op_encode(uint32_t node, const uint8_t store_id[16], uint8_t *out);
int cluster_disk_op_decode(const uint8_t *p, size_t n, uint32_t *node, uint8_t store_id[16]);
/* DISK_REPLACE's body is DISK_OUT's, plus an optional u32 flags (24 bytes): CLUSTER_DISK_REPLACE_FORCE replaces an OUT store
 * whose node still reports a local drain; without the flags word (20 bytes) it is refused until the drain is done. */
enum { CLUSTER_DISK_REPLACE_FORCE = 1 };
size_t cluster_disk_replace_encode(uint32_t node, const uint8_t store_id[16], uint32_t flags, uint8_t *out);
int cluster_disk_replace_decode(const uint8_t *p, size_t n, uint32_t *node, uint8_t store_id[16], uint32_t *flags);
size_t cluster_disk_class_encode(uint32_t node, const uint8_t store_id[16], uint8_t disk_class, uint8_t *out);
int cluster_disk_class_decode(const uint8_t *p, size_t n, uint32_t *node, uint8_t store_id[16], uint8_t *disk_class);
/* R10 (r10-driver; E2, §6.4, D26): VOLUME_REDUNDANCY body (16 bytes). */
size_t cluster_volume_redundancy_encode(uint32_t volume, const struct meta_redundancy_target *target, uint32_t flags,
                                        uint8_t *out);
int cluster_volume_redundancy_decode(const uint8_t *p, size_t n, uint32_t *volume,
                                     struct meta_redundancy_target *target, uint32_t *flags);

/* R14 (E15, §5.8, D26) & P3 (p3-salvage, §14.3, D21): CLUSTER_OP_VOLUME_SALVAGE body:
 *   - legacy (8 bytes): u32 volume, u32 flags (when !(flags & CLUSTER_SALVAGE_FROM_BACKUP))
 *   - extended (27 + dir_len bytes): u32 volume, u32 flags, u16 dir_len, u8 dir[dir_len], u8 has_uuid, u8 uuid[16]. */
struct cluster_salvage_req {
    uint32_t volume;
    uint32_t flags;
    char backup_dir[META_BACKUP_DIR_MAX];
    uint8_t has_uuid;
    uint8_t cluster_uuid[16];
};
size_t cluster_volume_salvage_encode(uint32_t volume, uint32_t flags, uint8_t *out);
int cluster_volume_salvage_decode(const uint8_t *p, size_t n, uint32_t *volume, uint32_t *flags);
size_t cluster_volume_salvage_encode_ex(const struct cluster_salvage_req *req, uint8_t *out, size_t cap);
int cluster_volume_salvage_decode_ex(const uint8_t *p, size_t n, struct cluster_salvage_req *out);
/* Handler registered by cvol.c for CLUSTER_OP_VOLUME_SALVAGE on the volume leader (must not block the cluster thread;
 * invokes `done(cb_arg, rc, text)` from a worker thread when complete). */
typedef void (*cluster_salvage_done_fn)(void *cb_arg, int32_t rc, const char *text);
typedef void (*cluster_salvage_fn)(void *arg, const struct cluster_salvage_req *req, cluster_salvage_done_fn done,
                                   void *cb_arg);
void cluster_set_salvage_handler(cluster_salvage_fn fn, void *arg);

/* The INIT body for `s` and the deployment's mode, an enum meta_mode (4 * (META_SETTINGS_WORDS + 1) bytes). */
size_t cluster_settings_encode(const struct meta_settings *s, int mode, uint8_t *out);
/* The SETTINGS body: u64 expected_version + META_SETTINGS_WORDS u32 (8 + 4 * META_SETTINGS_WORDS bytes). */
size_t cluster_settings_set_encode(uint64_t expected_version, const struct meta_settings *s, uint8_t *out);
int cluster_settings_set_decode(const uint8_t *p, size_t n, uint64_t *expected_version, struct meta_settings *s);

/* Shared NFS mode admin op encoders (CLUSTER_OP_VOLUME_ADD_SHARED .. CLUSTER_OP_VOLUME_MOVE_SHARED). */
size_t cluster_volume_add_shared_encode(const char *name, uint32_t ncandidates, const char *path, const char *exp,
                                        const char *fstype, const char *group, uint8_t *out, size_t cap);
/* Same as above with explicit requested volume number (0 = auto-assign; non-zero for `tsdb cluster adopt`). */
size_t cluster_volume_add_shared_encode_num(const char *name, uint32_t ncandidates, const char *path, const char *exp,
                                            const char *fstype, const char *group, uint32_t want_num, uint8_t *out,
                                            size_t cap);
size_t cluster_domain_state_encode(const char *domain, uint8_t state, uint8_t *out, size_t cap);
size_t cluster_volume_relocate_encode(uint32_t volume, const char *exp, uint8_t *out, size_t cap);
size_t cluster_volume_ack_div_encode(uint32_t volume, uint8_t *out);
size_t cluster_volume_move_shared_encode(uint32_t volume, uint32_t target, uint32_t dead_old, const char *who,
                                         uint8_t *out, size_t cap);

#endif

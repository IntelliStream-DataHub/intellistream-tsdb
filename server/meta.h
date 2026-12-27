/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The cluster's metadata state machine (docs/design-cluster.md §2): what the Raft group agrees on. Sans-IO and
 * deterministic: an entry's bytes go in (meta_apply), the state changes the same way on every server, and a snapshot
 * (meta_snapshot_encode / meta_snapshot_decode) carries the whole state between servers and to disk.
 *
 * It holds the cluster (uuid, settings), the members, the volumes with their replicas, leader, epoch, in-sync set
 * (ISR) and epoch history, the 65,536 name slots and their earlier homes, and the users (design-auth.md's records,
 * opaque here). It never holds rows, positions, parts or series.
 *
 * An entry is a list of operations, each applied on its own and in order, with its own result: an operation that
 * does not hold (a stale epoch, a name in use) changes nothing and the ones after it still apply. That is what makes
 * one failover entry for many volumes safe without an all-or-nothing rule: every volume operation is conditional on
 * the volume's current epoch (and ISR version), so a proposer with a stale view changes nothing (§6.3, C11).
 *
 * Two kinds of volume (design-ha-modes.md §5.4), one deployment mode (INIT, never changed): a replicated volume has
 * replicas that each hold a copy and an in-sync set; a shared volume lives on storage every candidate sees, so its
 * "ISR" is always every candidate and no copy can fall behind. The rules the state enforces (and meta_check_step
 * checks from the outside, in the simulator), keyed on the volume's kind:
 *   - a replicated volume's epoch only rises, by one per new leader, and the new leader was in the ISR the old epoch
 *     had (C12); the promotion's leader and ISR are the result of repl_meta_promote over the fence replies the entry
 *     carries, the function the replication simulator uses;
 *   - a shared volume's epoch only rises too, but the owner holds epoch + 1 reserved: a grant to another node goes
 *     to epoch + 2 or higher, a node that claims its own reserved epoch records it with VOLUME_SELF, and every
 *     epoch stays below 2^24 - 1 with its reservation (ha.md §2.4). The reservation is implicit: always epoch + 1,
 *     held by the recorded leader. It needs no field, so it cannot drift from `leader`;
 *   - the ISR changes only by an operation that names the volume's current epoch and ISR version, always holds the
 *     leader, never holds a server that is not one of the volume's replicas, and names each member's replica
 *     instance (rid), which must be the one the record holds; a shared volume's ISR is not changed by ISR_CHANGE;
 *   - a learner becomes a full replica only by joining the ISR; an ISR member added had been a replica;
 *   - the replica set (rep[]: nodes, instances, order) changes only by REPLICA_ADD, REPLICA_REMOVE and REPLICA_RESET,
 *     each of which raises set_version by one; rids are unique in a volume; a replicated volume has at most one move
 *     (a learner whose `replaces` names a current member); the REMOVE that ends a move puts the learner into the
 *     removed member's slot and keeps the order of the rest (so moving rep[0] keeps the preferred leader's slot); a
 *     RESET member is a learner of a new instance with open generation 0; a grant's target was in the ISR;
 *   - reservations of ids, watermarks, open generations, the restore generation and the highest epoch seen never go
 *     down; reservations and drops name the volume's epoch exactly, so every one of epoch E is committed before any
 *     grant above E (§5.4);
 *   - a name slot changes home only through a committed freeze of its old home (SLOT_FREEZE under the epoch the old
 *     home had then): SLOT_MOVE_PENDING, SLOT_FREEZE, SLOT_MOVE (or SLOT_MOVE_CANCEL);
 *   - member ids, volume numbers and volume names are never reused;
 *   - an erasure-coded volume (redundancy EC, k + m; design-cluster-data.md E1, E3, E9) has a stripe group of exactly
 *     k + m distinct nodes that the proposer picked (never apply: heartbeats are not replicated state) and VOLUME_ADD
 *     carries; a position changes only by STRIPE_SET, conditional on the group's `stripe_version`, which it raises by
 *     one (positions are never renumbered, E9); `gc_suspended` (orphan collection off, E14 and §5.7) is set by
 *     GC_SUSPEND, which force-leader proposes before its ISR_CHANGE, and by RESTORE on every EC volume, and cleared
 *     only by GC_RESUME (`tsdb cluster volume gc resume`), which raises `gc_gen`; an EC volume's min_isr is at least
 *     min(m, replicas) (E24, E35) and every volume's at most its replicas. The chunk epoch of an EC volume is its
 *     epoch (R8 D9): chunk stores fence puts and deletes by it, and there is no other counter.
 * Positions an entry carries (grants, reservations) are reports: they are copied, never compared with anything, and
 * have no "never down" rule (a lower one after a pool rollback is exactly the signal for DIVERGED).
 *
 * **No clocks in apply.** "A grant after lease_s", "a new incarnation that has not claimed its volumes again within
 * 3 x lease_s" and every other decision about time are the proposer's (cluster.c). The state machine enforces epochs,
 * owners, kinds, blocks and attestations (the attestation's own time is written by the proposer and only recorded),
 * and this checker likewise judges nothing about time: a leader that grants too early is not caught here.
 *
 * An entry that does not decode is not a refusal but a fault: every server must apply the same bytes the same way,
 * so a build that does not understand an entry stops (META_ERR_FORMAT) rather than skip it, and an operation body is
 * consumed exactly. The format freezes at 1.0: after it, a new field is a new operation kind, never trailing bytes on
 * an old one, and `enum meta_op_kind` is never renumbered. INIT and the snapshot carry a `level` (META_LEVEL) so that
 * a later rolling upgrade can hold new operation kinds back until every member reports it supports them; until that
 * exists, servers of mixed versions are not supported and a cluster is re-initialised, not upgraded.
 * (Heartbeat sections in cluster.c are peer-link wire, not replicated state: unknown sections may be skipped there.)
 */
#ifndef TSDB_META_H
#define TSDB_META_H

#include <stddef.h>
#include <stdint.h>

#if (defined(TSDB_TEST_BUMP) || defined(TSDB_TEST_BUMP_FORMAT_DISK) || defined(TSDB_TEST_BUMP_FORMAT_META) || \
     defined(TSDB_TEST_BUMP_FORMAT_PEER)) &&                                                                  \
    (!defined(TSDB_TEST_HOOKS) || defined(RELEASE) || defined(TSDB_RELEASE))
#error "TSDB_TEST_BUMP* must not be enabled in release builds (requires TSDB_TEST_HOOKS)"
#endif

#define META_LEVEL 1 /* the operation level this build applies (INIT and the snapshot carry the cluster's) */
#if defined(TSDB_TEST_LEVEL2) || defined(TSDB_TEST_BUMP)
#if !defined(TSDB_TEST_HOOKS) || defined(RELEASE) || defined(TSDB_RELEASE)
#error "TSDB_TEST_LEVEL2/TSDB_TEST_BUMP requires TSDB_TEST_HOOKS (never allowed in release builds)"
#endif
enum { META_LEVEL_BUMPED = META_LEVEL + 1 };
#undef META_LEVEL
# define META_LEVEL META_LEVEL_BUMPED
#endif
#define META_ADDR_MAX 128
#define META_RACK_MAX 64
#define META_NAME_MAX 64
#define META_FEED_MAX 64  /* a power feed's name */
#define META_BMC_MAX 128  /* a BMC address */
#define META_PATH_MAX 256 /* a shared volume's mount path and export */
#define META_BACKUP_DIR_MAX 256 /* a backup target directory path (P3, E42) */
#define META_BACKUP_REASON_MAX 128 /* a backup abort reason (P3, E42) */
#define META_FSTYPE_MAX 16
#define META_GROUP_MAX 64 /* a server group (the takeover cap) */
#define META_DOMAIN_MAX 64
#define META_REPLICAS_MAX 7 /* replication 4 plus learners during a move */
#define META_DISKS_MAX 64   /* disks registered on one member (E52) */
#define META_EC_K_MAX 16    /* an erasure-coded volume's data positions (E1) */
#define META_EC_M_MAX 4     /* and its parity positions */
#define META_STRIPE_MAX (META_EC_K_MAX + META_EC_M_MAX) /* positions of a stripe group */
/* lower bounds of settings the replication driver acts on (r3d-isr review M5): below 500 ms a live member of an idle
 * volume, heard every 100 ms (repld's idle heartbeat), would leave its ISR between two heartbeats and grow back, an
 * endless churn through the metadata group; an idle seal below 100 ms flushes after nearly every write batch */
#define META_ISR_LAG_MIN_MS 500
#define META_IDLE_SEAL_MIN_MS 100
#define META_SLOTS 65536
#define META_NONE 0xffffffffu /* no volume (a slot without a home) */
#define META_VOLUME_MAX 65534 /* series64: the volume field of an id is volume + 1 below 65,536 */
/* A user's record (design-cluster.md C22; S2-1): its compacted USERS records (server/users.h), opaque to meta.c but for
 * the first 4 bytes, the uid (little-endian), which the state machine assigns and writes. Names as USERS allows them:
 * USER_NAME_MAX (128) bytes and the NUL. META_NAME_MAX stays 64: volumes and an attestation's `who` use it. */
#define META_USER_BLOB_MAX (1u << 20)
#define META_USER_NAME_MAX 129
#define META_USER_UID_LEN 4 /* the blob's head: the uid */
/* All users together (blob and name with its NUL, meta_users_bytes): a put past it is META_ERR_RANGE. The snapshot
 * image carries every blob and travels as one peer frame (FRAME_MAX, 16 MiB: a Raft SNAPSHOT, STATUS, the watch
 * stream), so the users keep half of it and the rest of the state the other half. */
#define META_USERS_BYTES_MAX (8u << 20)
#define META_OPS_MAX 1024 /* operations in one entry */
/* Every volume's epoch stays below this (DECISION D10 of r3-scope: one bound, the engine's): a replicated volume's
 * new leader begins segment epoch << 40, and replica_epoch_begin refuses an epoch at or above 2^22 (src/replica.c),
 * so the metadata group never commits a promotion the engine would refuse. A shared volume's epoch and the epoch
 * reserved after it stay below it too (ha.md §2.4 asked only for u24 in block numbers). */
#define META_EPOCH_LIMIT (1ull << 22)

enum meta_err {
    META_OK = 0,
    META_ERR_FORMAT = -1,   /* the bytes do not decode: a fault, never a refusal */
    META_ERR_EXISTS = -2,   /* the id, number or name is taken */
    META_ERR_NOTFOUND = -3, /* no such member, volume or user */
    META_ERR_STALE = -4,    /* the epoch, ISR version, generation or reservation named is not current */
    META_ERR_INVALID = -5,  /* the change would break a rule above */
    META_ERR_STATE = -6,    /* not now: the cluster is (not) initialised */
    META_ERR_RANGE = -7,    /* a shared volume's epoch space (below 2^24 - 1, reservation included) is used up; uids are
                             * used up, or a user put would pass META_USERS_BYTES_MAX */
    META_ERR_ATTEST = -8,   /* the deployment's failover mode needs an attestation this grant does not carry */
    META_ERR_BLOCKED = -9,  /* the grant goes to a node a CLAIM_FAILED barred, while another candidate is not */
    META_ERR_LEVEL = -10,   /* cluster version is above what this build supports (see meta_need_level) */
};
const char *meta_strerror(int rc);

/* The deployment's mode, set once by INIT; a volume's kind must equal it. */
enum meta_mode { META_MODE_NONE = 0, META_MODE_REPLICATED = 1, META_MODE_SHARED = 2 };
enum meta_vol_kind { META_VOL_REPLICATED = 1, META_VOL_SHARED = 2 };
/* SETTINGS.failover: how a shared volume moves off a node that is no longer heard (design-ha-modes.md M22). */
enum meta_failover { META_FAILOVER_LEASE = 0, META_FAILOVER_ATTESTED = 1, META_FAILOVER_BMC = 2 };

enum meta_member_state { META_UP = 0, META_DOWN = 1, META_DRAINING = 2, META_OUT = 3, META_DESTROYED = 4 };
const char *meta_member_state_name(int s);
/* Why a member is DOWN (R9, D3, D5): carried in MEMBER_STATE so every Raft leader computes the same timers. */
enum meta_down_reason {
    META_DOWN_NONE = 0,     /* not DOWN */
    META_DOWN_TIMEOUT = 1,  /* unheard for node_timeout_ms */
    META_DOWN_FAILSTOP = 2, /* fail-stop last beat (D5) */
    META_DOWN_FAULT = 3,    /* local fault */
    META_DOWN_DRAIN = 4,    /* down for drain */
    META_DOWN_LAST = META_DOWN_DRAIN,
};
const char *meta_down_reason_name(int r);
/* Why a rolling-upgrade node prepare ended (P1, E38). */
enum meta_prepare_end_reason {
    META_PREP_END_DONE = 0,    /* member rejoined and is back in every ISR and stripe group */
    META_PREP_END_CANCEL = 1,  /* operator cancelled prepare */
    META_PREP_END_EXPIRED = 2, /* proposer saw until_ms pass */
    META_PREP_END_LAST = META_PREP_END_EXPIRED,
};
const char *meta_prepare_end_reason_name(int r);
#define META_HOLD_MAX_MS 86400000ull /* 24 h: longest operator hold against automatic OUT (D3, E12) */
/* A member's flags (MEMBER_ADD, then MEMBER_FLAGS from heartbeats): may it be a voter, may it hold volumes, can it
 * claim a volume it was granted. A witness has volumes_ok = 0; a node whose disk filled has voter_ok = 0; a node whose
 * claims failed (CLAIM_FAILED's reasons: the state disk, the storage) reports claim_ok = 0 until it is well again. */
enum meta_member_flags { META_MF_VOTER_OK = 1, META_MF_VOLUMES_OK = 2, META_MF_CLAIM_OK = 4, META_MF_ALL = 7 };

/* Disk hardware class (R13, E47, E48, E52; values match src/disk.h's disk_class). */
enum meta_disk_class {
    META_DISK_NONE = 0,
    META_DISK_NVME = 1,
    META_DISK_SSD = 2,
    META_DISK_HDD = 3,
    META_DISK_CLASS_LAST = META_DISK_HDD,
};
const char *meta_disk_class_name(int c);
static inline int meta_disk_class_fast(int c) { return c == META_DISK_NVME || c == META_DISK_SSD; }

/* Uses assigned to a disk (R13, E48, E52). */
enum meta_disk_uses {
    META_DISK_USE_LOG = 1,
    META_DISK_USE_CHUNK = 2,
    META_DISK_USE_ALL = 3,
};

/* Device / store states (R13, E27, E52): UP -> DOWN -> OUT -> DESTROYED (OUT only from DOWN; DESTROYED is final). */
enum meta_store_state {
    META_STORE_UP = 0,
    META_STORE_DOWN = 1,
    META_STORE_OUT = 2,
    META_STORE_DESTROYED = 3,
    META_STORE_STATE_LAST = META_STORE_DESTROYED,
};
const char *meta_store_state_name(int s);

/* Declared server role (R13, E20, E49): BOTH is 0 (default: whatever the UP disks allow). */
enum meta_role {
    META_ROLE_BOTH = 0,
    META_ROLE_COMPUTE = 1,
    META_ROLE_STORAGE = 2,
    META_ROLE_LAST = META_ROLE_STORAGE,
};
const char *meta_role_name(int r);

/* Computed capability bitmask updated at apply from UP disks and log_on_hdd (R13, E49). */
enum meta_cap {
    META_CAP_NONE = 0,
    META_CAP_COMPUTE = 1,
    META_CAP_STORAGE = 2,
    META_CAP_BOTH = 3,
};
const char *meta_cap_name(uint8_t cap);

struct meta_disk {
    uint8_t store_id[16]; /* random 16-byte store id, unique across the cluster, never all-zero */
    uint8_t disk_class;   /* enum meta_disk_class: META_DISK_NVME..META_DISK_HDD */
    uint8_t uses;         /* bitmask of enum meta_disk_uses (non-zero) */
    uint8_t state;        /* enum meta_store_state: UP, DOWN, OUT, DESTROYED */
    uint64_t size_bytes;  /* disk capacity in bytes (> 0) */
    uint64_t sync_us;     /* measured fdatasync p50 latency in microseconds */
};

struct meta_settings {
    uint32_t replication;        /* replicas per volume (3) */
    uint32_t min_isr;            /* default per volume (1, D1) */
    uint32_t node_timeout_ms;    /* a server is down after this long without a heartbeat (3000) */
    uint32_t heartbeat_ms;       /* heartbeat period (500) */
    uint32_t isr_lag_ms;         /* a replica this far behind leaves the ISR (1000) */
    uint32_t rebuild_after_s;    /* a server down this long is marked out and rebuilt elsewhere (1800, D4/D23) */
    uint32_t voter_replace_s;    /* a voter down this long is replaced (600) */
    uint32_t voters;             /* the Raft group's size at most (5) */
    uint32_t volumes_per_server; /* led per server at init (16) */
    uint8_t failover;            /* enum meta_failover (lease) */
    uint8_t read_barrier;        /* 1: owners answer reads only behind a fenced write (M24; a node may override) */
    uint32_t lease_s;            /* the shared volumes' lease (10); the proposer's clock, never apply's */
    /* Replicated volumes (R3; design-cluster.md §4-§8): read only by the cluster layer, never by apply */
    uint32_t lease_ms;           /* a replicated leader's read lease after each heartbeat answer (2000, §7.1) */
    uint32_t drift_ppm;          /* the clock drift every lease is shortened by (500) */
    uint32_t unanswered_ms;      /* an `unanswered` ISR member kept by a promotion is dropped after this (1000, §6.2) */
    uint32_t commit_interval_ms; /* the commit point travels within this without records to carry it (5, §4.2) */
    uint32_t repl_retain_mb;     /* WAL kept for a lagging replica, MB (4096, §8.2) */
    uint32_t repl_retain_s;      /* and for at most this long (1800) */
    uint32_t idle_seal_ms;       /* an idle leader seals its last segment after this (1000, item 13) */
    /* Replica set changes (R4; ../design-cluster-data.md §6, the plan's D14-D16): read only by the cluster layer */
    uint32_t rebuild_mb_s;       /* a snapshot's send rate per link, MB/s (200, >= 1) */
    uint32_t rebuild_max;        /* snapshots sent and received per server at once (2, 1..16) */
    uint32_t transfer_wait_ms;   /* a planned transfer's drain before READY (2000, 100..60000) */
    uint32_t leader_balance_s;   /* leadership goes back to rep[0] once it is up and in sync this long (0: off, the
                                  * default until the owner decides, D15; else 1..86400) */
    /* Failure handling, rebuilds, backpressure and balancer (R9; D23): read only by the cluster layer */
    uint32_t opening_hold_s;      /* hold from OUT while a server reports opening (3600, <= 86400) */
    uint32_t failstop_out_s;      /* fast path to OUT after a fail-stop beat or replica fault (60, >= 1) */
    uint32_t out_guard_pct;       /* mass-OUT guard threshold, % of non-OUT members DOWN (25, 1..100) */
    uint32_t out_guard_hold_s;    /* upper bound of the mass-OUT guard before OUT proceeds (7200, 1..86400) */
    uint32_t repl_retain_down_gb; /* per-server WAL retention budget for DOWN/held members, GB (64) */
    uint32_t young_high_pct;      /* data dir fill % at which a member reports FULL (90, 10..99) */
    uint32_t balance_mb_s;        /* balancer move rate, MB/s (0: = rebuild_mb_s) */
    uint32_t rebuild_concurrency; /* EC objects filled in flight per server (4, 1..64) */
    /* Scrub and device classes (R12/R13; D2, D13, E25, E50, E53, E57) */
    uint32_t scrub_days;          /* scrub every chunk and young part every N days (14, 1..365) */
    uint32_t scrub_mb_s;          /* scrub pace per disk, MB/s (50, >= 1) */
    uint32_t scrub_out_count;     /* damaged chunks per store per UTC day before OUT (8, >= 1) */
    uint8_t log_on_hdd;           /* 1: HDD-only members get compute cap (placer still prefers fast members); 0: off */
    uint32_t young_warn_pct;      /* fast disk fill % warning alert (75, 1..98, <= young_move_pct) */
    uint32_t young_move_pct;      /* fast disk fill % move-off / no-new-placement mark (80, 1..98, < young_high_pct) */
    uint32_t disk_stall_s;        /* disk probe stall before DOWN, s (10, 1..3600) */
    uint8_t balance;              /* R9 D19: 1 = automatic balancer on (default), 0 = off */
};
#define META_SETTINGS_WORDS 39 /* the words of the INIT body before the mode (cluster_settings_encode) */
void meta_settings_default(struct meta_settings *s);

/* Metadata descriptor and validation helpers for cluster settings (R14, D25). */
enum meta_setting_type {
    META_SET_U32 = 0,
    META_SET_BOOL = 1,
    META_SET_FAILOVER = 2,
};
struct meta_setting_info {
    const char *name;
    uint8_t type;       /* enum meta_setting_type */
    uint8_t live;       /* 1: changeable live via META_OP_SETTINGS (D25); 0: init-only */
    uint32_t min_val;
    uint32_t max_val;
    const char *reason; /* non-NULL when live == 0: D25 reason it is init-only */
};
size_t meta_settings_count(void);
const struct meta_setting_info *meta_settings_info(size_t i);
int meta_settings_find(const char *name); /* index in 0..count-1 (accepts "voters_max" alias), or -1 */
uint32_t meta_settings_get(const struct meta_settings *s, size_t i);
void meta_settings_set(struct meta_settings *s, size_t i, uint32_t v);
int meta_settings_valid(const struct meta_settings *s);
int meta_settings_valid_why(const struct meta_settings *s, char *why, size_t wn);
/* 1 if no init-only setting differs between cur and next (D25); else 0 with D25 reason in why. */
int meta_settings_live_ok(const struct meta_settings *cur, const struct meta_settings *next, char *why, size_t wn);
/* Formats changed keys ("k a->b, ..."); returns count of keys that differ between old_s and new_s. */
int meta_settings_diff_fmt(const struct meta_settings *old_s, const struct meta_settings *new_s, char *buf, size_t cap);

struct meta_member {
    uint32_t id;
    uint8_t state; /* enum meta_member_state */
    uint64_t incarnation;
    char addr[META_ADDR_MAX]; /* the client address, host:port */
    char peer[META_ADDR_MAX]; /* the peer address, host:port */
    char rack[META_RACK_MAX];
    char power_feed[META_FEED_MAX]; /* the feed beside the rack ("" when not given) */
    char bmc[META_BMC_MAX];         /* the BMC address ("" when not given) */
    uint8_t flags;                  /* enum meta_member_flags */
    uint8_t ident[16]; /* the server's own random identity (meta/IDENT): one id is one server; zero: not known */
    /* R9 (snapshot version 7; D2, D3, D4): durable inputs for timers and holds */
    uint64_t down_since_ms; /* proposer's wall clock (ms) when marked DOWN; 0 unless state == META_DOWN */
    uint8_t down_reason;    /* enum meta_down_reason; META_DOWN_NONE unless state == META_DOWN */
    uint64_t down_clock_ms; /* op_clock_ms of the MEMBER_STATE down (checker witness); 0 unless state == META_DOWN */
    uint64_t hold_until_ms; /* proposer's wall clock (ms) until which automatic OUT is held; 0: no hold */
    uint64_t hold_clock_ms; /* op_clock_ms of the NODE_HOLD (checker witness); 0 when hold_until_ms == 0 */
    uint32_t replaced_by;   /* R9 (snapshot version 8; D22): node replace OLD NEW target (0: none) */
    /* R13 (snapshot version 10; E20, E49, E52): declared role, computed capability and registered disks */
    uint8_t role;       /* enum meta_role (default 0 = META_ROLE_BOTH: whatever UP disks allow) */
    uint8_t capability; /* enum meta_cap bitmask, computed at apply from UP disks and log_on_hdd */
    uint32_t ndisks;
    struct meta_disk disks[META_DISKS_MAX];
};

/* True when a member's advertised client address ("HOST:PORT" or "[IPv6]:PORT") carries a valid non-zero TCP port
 * (1..65535). Storage-only nodes (--role storage) and witnesses advertise "HOST:0". */
static inline int meta_addr_has_client_port(const char *addr)
{
    if (!addr || !addr[0])
        return 0;
    const char *col = NULL;
    for (const char *p = addr; *p; p++)
        if (*p == ':')
            col = p;
    if (!col || col[1] < '1' || col[1] > '9')
        return 0;
    unsigned long port = 0;
    for (const char *p = col + 1; *p; p++) {
        if (*p < '0' || *p > '9')
            return 0;
        port = port * 10 + (unsigned long)(*p - '0');
        if (port > 65535)
            return 0;
    }
    return port >= 1 && port <= 65535;
}

struct meta_replica {
    uint32_t node;
    uint8_t learner;
    uint8_t unanswered;    /* the last promotion kept it in the ISR without a fence reply (§7.1 item 16) */
    uint8_t claim_blocked; /* shared: a CLAIM_FAILED barred it from grants until its flags say it is well again */
    uint64_t rid;          /* the replica instance (replicated: new for every fresh directory; shared: 0) */
    uint64_t open_gen;     /* the last REPLICA_OPEN generation */
    uint64_t open_nonce;   /* that open's draw: two opens of copies of one directory can save the same generation,
                            * and the replica serves only under a record of its own open (gen and nonce, §8.5) */
    uint32_t replaces;     /* replicated: the member this one is moving in for (REPLICA_ADD's `replaces`; 0: none).
                            * The REMOVE of that member ends the move and puts this replica into its slot (D10) */
};

struct meta_epoch {
    uint64_t epoch, start; /* the epoch and the first position its leader wrote (§6.2, C14) */
};

/* What the owner reported at its last durable points: reports, never conditions (head comment). */
struct meta_positions {
    uint64_t wal_seg, wal_off;       /* the WAL at the last wal_durable */
    uint64_t ledger_gen, ledger_off; /* the ledger's checkpoint generation and the offset after its last record */
    uint64_t series_len, states_len, classes_len, retention_len;
};

struct meta_storage { /* a shared volume's storage */
    char path[META_PATH_MAX];     /* the mount path every candidate uses */
    char export[META_PATH_MAX];   /* server:/export */
    char fstype[META_FSTYPE_MAX]; /* "nfs4", ... */
    char group[META_GROUP_MAX];   /* the server group (the takeover cap) */
};

/* A volume's redundancy (E1): copies on its replicas, or settled parts erasure coded k + m across its stripe group
 * while its young data stays on its replicas, the log group (E3). */
enum meta_redundancy { META_RED_REPLICAS = 0, META_RED_EC = 1 };

/* Per-position state of an EC volume's stripe group (R9, D9, D10). */
enum meta_stripe_state { META_STRIPE_WHOLE = 0, META_STRIPE_FILLING = 1 };
const char *meta_stripe_state_name(int s);

struct meta_stripe_pos {
    uint8_t state;        /* enum meta_stripe_state: WHOLE or FILLING */
    uint32_t prev;        /* previous holder node id (0: none; copy source / return candidate while filling, D9/D13) */
    uint64_t set_ver;     /* stripe_version that set this position (1 at VOLUME_ADD, new stripe_version on STRIPE_SET) */
    uint64_t retired_ver; /* R10 (D26, D28): 0 while active; else first stripe_version that no longer names this pos */
};

/* Redundancy conversion phases on a replicated volume (R10, E2, §6.4, D26). */
enum meta_conv_phase {
    META_CONV_NONE = 0,     /* no conversion running */
    META_CONV_GROW = 1,     /* step 1: grow log group to target_replicas in ISR */
    META_CONV_RECORD = 2,   /* step 2: record target redundancy, min_isr (E24), and new stripe group */
    META_CONV_REENCODE = 3, /* step 3: re-encode old objects (or MK_UNSETTLE for ec -> replicas) */
    META_CONV_DROP = 4,     /* step 4: drop retired stripe positions via STRIPE_SET once live count == 0 */
    META_CONV_SHRINK = 5,   /* step 5: drop excess log replicas down to target_replicas */
    META_CONV_LAST = META_CONV_SHRINK,
};
const char *meta_conv_phase_name(int phase);

/* Target redundancy of META_OP_VOLUME_REDUNDANCY (E1, E2, D26). */
struct meta_redundancy_target {
    uint8_t redundancy; /* enum meta_redundancy */
    uint8_t ec_k;       /* EC: 1..META_EC_K_MAX; REPLICAS: 0 */
    uint8_t ec_m;       /* EC: 1..META_EC_M_MAX; REPLICAS: 0 */
    uint32_t replicas;  /* REPLICAS: 1..META_REPLICAS_MAX (0 -> cluster replication); EC: ec_m + 1 (0 -> ec_m + 1) */
};

/* Active conversion state persisted on a volume (snapshot version 9; D26). */
struct meta_conv {
    uint8_t phase;               /* enum meta_conv_phase (0: none) */
    uint8_t target_redundancy;   /* enum meta_redundancy */
    uint8_t target_k, target_m;  /* EC target geometry (0 for REPLICAS) */
    uint32_t target_replicas;    /* target log group size (m + 1 for EC, replicas for REPLICAS) */
    uint64_t new_stripe_version; /* 0 until RECORD -> REENCODE, then the stripe_version of the new geometry */
    uint8_t orig_redundancy;     /* redundancy before RECORD (for --cancel during REENCODE, margins, shrink floor) */
    uint8_t orig_k, orig_m;
    uint32_t orig_replicas;
    uint32_t orig_min_isr;       /* operator's min_isr before RECORD (restored verbatim on --cancel in REENCODE) */
};

/* Bounded vector of live EC object counts per stripe_version reported by a volume leader (D26, D28). */
#define META_LIVE_SV_MAX 8
struct meta_live_sv {
    uint64_t stripe_version;
    uint64_t count;
};

struct meta_volume {
    uint32_t number;
    char name[META_NAME_MAX];
    uint8_t uuid[16];
    uint8_t kind; /* enum meta_vol_kind: equals the deployment's mode */
    struct meta_storage st; /* shared volumes; empty for replicated ones */
    uint32_t min_isr;
    uint32_t nrep;
    struct meta_replica rep[META_REPLICAS_MAX]; /* rep[0] is the preferred leader; the candidates of a shared volume */
    uint64_t set_version; /* the replica set's version: 1 at VOLUME_ADD, + 1 by every applied REPLICA_ADD,
                           * REPLICA_REMOVE and REPLICA_RESET and by nothing else (a node's index in rep[] means
                           * something only together with it, D8) */
    uint32_t leader; /* shared: the owner; epoch + 1 is reserved for it */
    uint64_t epoch;
    uint32_t nisr;
    uint32_t isr[META_REPLICAS_MAX]; /* node ids, ascending; shared: every candidate */
    uint64_t isr_version;
    uint64_t isr_commit;       /* a shrink's commit point, when the leader gave one (item 22); 0: none */
    uint64_t isr_commit_epoch; /* the epoch of isr_commit (CR-5, snapshot version 15); 0 when isr_commit == 0 */
    uint64_t highest_seen;  /* shared: the highest epoch a CLAIM_REFUSED reported; never goes down */
    uint32_t series_reserved, states_reserved; /* shared: ids below these are the owner's to assign (M12) */
    uint64_t wm_gen;        /* shared: the drop watermark's generation */
    int64_t dropped_before; /* shared: the drop watermark, ms */
    struct meta_positions pos;
    uint32_t nhist; /* replicated volumes only: a shared volume's `start` means nothing and is not kept */
    struct meta_epoch *hist;
    uint32_t grant_target;  /* replicated: the target of the grant that made `epoch` (a planned transfer's; 0: none) */
    uint64_t grant_min_end; /* and the end the target had to hold (the old leader's READY end) */
    /* erasure coding (R8; R9 fill states in snapshot version 7). Replicas: redundancy META_RED_REPLICAS and the rest 0. */
    uint8_t redundancy;                         /* enum meta_redundancy */
    uint8_t ec_k, ec_m;                         /* EC: 1 <= k <= META_EC_K_MAX, 1 <= m <= META_EC_M_MAX */
    uint32_t nstripe;                           /* EC: k + m */
    uint32_t stripe[META_STRIPE_MAX];           /* EC: position -> node, distinct; never renumbered (E9) */
    struct meta_stripe_pos stripe_pos[META_STRIPE_MAX]; /* EC (R9): per-position fill state, prev holder, set_ver */
    uint64_t stripe_version;                    /* EC: 1 at VOLUME_ADD, + 1 by every applied STRIPE_SET and by nothing else */
    uint64_t stripe_whole_gen;                  /* EC (R9): + 1 by every applied STRIPE_WHOLE (checker witness) */
    uint64_t stripe_whole_ver;                  /* EC (R9): version named by the last STRIPE_WHOLE (checker witness) */
    uint8_t gc_suspended;                       /* EC: orphan collection is off until GC_RESUME (E14) */
    uint64_t gc_gen;                            /* EC: + 1 by every applied GC_RESUME (the checker's witness of a resume) */
    /* R10 (snapshot version 9; E2, §6.4, D26, D28): redundancy conversion record and live-object counts */
    struct meta_conv conv;
    uint64_t conv_cancel_gen;                     /* + 1 by every applied VOLUME_CONV_CANCEL (checker witness) */
    /* Leftover EC geometry from a cancelled REENCODE (D29): meta_vol_margins keeps taking the minimum over this
     * geometry until a current-epoch VOLUME_LIVE_OBJS proves 0 live objects in [mixed_sv_lo .. mixed_sv_hi]. */
    uint8_t mixed_redundancy;                     /* META_RED_EC while leftover objects may exist, else 0 */
    uint8_t mixed_k, mixed_m;
    uint64_t mixed_sv_lo, mixed_sv_hi;
    uint64_t live_epoch;                          /* volume epoch the live_sv report was made under (0: unknown) */
    uint64_t live_sv_at;                          /* volume stripe_version when live_sv was reported (0: unknown) */
    uint8_t live_overflow;                        /* 1: leader had > META_LIVE_SV_MAX nonzero versions (drop refused) */
    uint32_t nlive_sv;                            /* 0..META_LIVE_SV_MAX, ascending by stripe_version */
    struct meta_live_sv live_sv[META_LIVE_SV_MAX];
    /* P3 (snapshot version 14; E42, §14.3): active backup pin on this volume */
    uint64_t backup_pin_id;         /* 0: not pinned; else id of the running backup holding the pin */
    uint64_t backup_pin_pos;        /* committed log position P pinned for the backup */
    uint64_t backup_pin_expires_ms; /* proposer's expiry timestamp (ms; recorded, never judged by apply) */
};

struct meta_slot_move {
    uint32_t slot, home;     /* the home the slot had before a move */
    uint64_t from_index;     /* the metadata index from which `home` was the slot's home (§5.7) */
};

/* A move in flight (SLOT_MOVE_PENDING .. SLOT_MOVE or SLOT_MOVE_CANCEL), sparse: a slot without one has no record. */
struct meta_slot_pending {
    uint32_t slot, from, to;
    uint64_t freeze_epoch; /* the epoch `from`'s owner committed its freeze under; 0: not frozen yet */
};

/* Runs of slots whose home has been that since one metadata index (sparse: a handful of runs). */
struct meta_since_run {
    uint32_t first, count;
    uint64_t index;
};

/* A storage domain's state in the metadata (§5.4): the others live in heartbeats. */
enum meta_domain_state { META_DOM_NORMAL = 0, META_DOM_MAINTENANCE = 1, META_DOM_ROLLED_BACK = 2 };
struct meta_domain {
    char name[META_DOMAIN_MAX];
    uint8_t state;
};

/* A user. `uid` is assigned at apply when the name is new (max_uid + 1) and kept by every later put; uids are never
 * reused, also after a drop. `version` is the index of the entry that last put the user (unique across drops, so a
 * put conditional on it cannot hit a user dropped and made again). The blob is shared between copies of the state
 * (meta_copy) and never changed in place: a put replaces it. */
struct meta_user {
    char name[META_USER_NAME_MAX];
    uint32_t uid;
    uint64_t version;
    uint32_t len;
    uint8_t *blob; /* len >= META_USER_UID_LEN bytes, the uid first */
};

/* The Raft configuration as the state machine last applied it (a CONFIG entry or a snapshot), in the core's wire
 * form (raft_config_encode), so meta.c need not know Raft. */
#define META_CONFIG_MAX 128

struct meta_state {
    uint64_t applied, applied_term;
    uint32_t config_len;
    uint8_t config[META_CONFIG_MAX];
    int initialised;
    uint8_t uuid[16];
    uint8_t mode;       /* enum meta_mode, set once by INIT */
    uint32_t level;     /* the cluster version in force (INIT, raised by CLUSTER_VERSION; never lowers, E37) */
    uint32_t triple[3]; /* compat triple recorded at INIT: {disk, meta, peer} (E37; changes only by META_OP_COMPAT after a window) */
    /* P1 (snapshot version 13; E38): at most one member prepared for rolling upgrade at a time */
    uint32_t prepared_node;      /* 0 when none; else id of the prepared member */
    uint64_t prepared_until_ms;  /* proposer's wall clock (ms) until which prepare holds (recorded, never judged) */
    uint32_t prepared_triple[3]; /* target build's compat triple {disk, meta, peer} */
    uint32_t prepared_by;        /* node id that proposed the prepare */
    uint64_t restore_gen; /* raised by `tsdb cluster restore`; never goes down */
    struct meta_settings set;
    uint64_t settings_version; /* 0 before INIT, 1 at INIT, +1 on every applied META_OP_SETTINGS (R14 D25 CAS) */
    uint32_t next_member; /* ids are never reused */
    uint32_t nmembers, members_cap;
    struct meta_member *members; /* ascending by id */
    uint32_t next_volume;
    uint32_t nvolumes, volumes_cap;
    struct meta_volume *volumes; /* ascending by number */
    uint32_t ndomains, domains_cap;
    struct meta_domain *domains; /* ascending by name */
    const uint32_t *slot_home;   /* META_SLOTS entries (COW refcounted; mutate via meta_slot_home_mut) */
    uint32_t nsince, since_cap;
    struct meta_since_run *since; /* ascending by first; every slot with a home is in one run */
    uint32_t nmoves, moves_cap;
    struct meta_slot_move *moves;
    uint32_t npend, pend_cap;
    struct meta_slot_pending *pend; /* ascending by slot */
    uint32_t nusers, users_cap;
    struct meta_user *users; /* ascending by name */
    uint32_t max_uid;        /* the highest uid ever assigned; never goes down */
    /* P3 (snapshot version 14; E42, §14.3): active backup, last completed backup, and restore-data state */
    uint64_t backup_id;                 /* 0 when no backup is running */
    char backup_dir[META_BACKUP_DIR_MAX];
    uint64_t backup_started_ms;         /* proposer's wall clock (ms) when backup started (recorded, never judged) */
    uint32_t nbackup_vols;              /* target volume count (0 when !backup_id) */
    uint32_t *backup_vols;              /* ascending volume numbers named by the running backup */
    uint64_t last_backup_id;            /* id of the last completed backup (0: none) */
    uint64_t last_backup_ms;            /* completed_ms of the last completed backup (0: none) */
    uint8_t restore_active;             /* 1 between RESTORE_BEGIN and RESTORE_END */
    uint8_t restored_from_uuid[16];     /* source cluster UUID recorded by RESTORE_BEGIN (permanent) */
    uint64_t restored_from_id;          /* source backup id recorded by RESTORE_BEGIN (permanent; 0: never restored) */
    /* Local process metadata (NOT replicated, NOT in snapshots, NOT in meta_hash): */
    uint32_t max_level;  /* highest cluster version this process applies (default META_LEVEL) */
    uint32_t need_level; /* set when meta_apply or meta_snapshot_decode returns META_ERR_LEVEL */
};

void meta_init(struct meta_state *m);
void meta_free(struct meta_state *m);

/* P1 (E37, E38): cluster version, recorded compat triple {disk, meta, peer}, and prepared-member accessors. */
uint32_t meta_cluster_version(const struct meta_state *m);
void meta_triple(const struct meta_state *m, uint32_t out[3]);
/* Returns 1 if a member is currently prepared, 0 otherwise. Non-NULL outputs are filled (zeroed when 0). */
int meta_prepared(const struct meta_state *m, uint32_t *node, uint64_t *until_ms, uint32_t out_triple[3]);
/* This build's own compat triple: {FORMAT_VERSION, META_SNAP_VERSION, PL_CL_VERSION}. */
void meta_build_triple(uint32_t out[3]);
/* Configure the highest cluster version this state machine accepts (0 resets to META_LEVEL; for mixed-level tests). */
void meta_set_max_level(struct meta_state *m, uint32_t max_level);
/* Required cluster version recorded by the last META_ERR_LEVEL failure (0 if none). */
uint32_t meta_need_level(const struct meta_state *m);
/* Pure proposer-side check for CLUSTER_VERSION (E37): 1 if every non-OUT/non-DESTROYED member (other than a DOWN
 * `without_node`) reports max_level >= target, target > m->level, and target <= max_level; else 0 with reason. */
int meta_cluster_version_can_raise(const struct meta_state *m, uint32_t target, uint32_t without_node,
                                   uint32_t (*member_max_level)(const void *ctx, uint32_t node_id), const void *ctx,
                                   char *why, size_t wn);
/* P3 (E42, §14.3): backup pin, active/last backup, and restore-from accessors. */
int meta_volume_pinned(const struct meta_state *m, uint32_t vol);
int meta_backup_running(const struct meta_state *m, uint64_t *id_out);
int meta_last_backup(const struct meta_state *m, uint64_t *id_out, uint64_t *ms_out);
int meta_restored_from(const struct meta_state *m, uint8_t uuid_out[16], uint64_t *id_out);

const struct meta_member *meta_member(const struct meta_state *m, uint32_t id);
const struct meta_disk *meta_member_disk(const struct meta_member *mb, const uint8_t store_id[16]);
uint8_t meta_member_effective_cap(const struct meta_member *mb);
int meta_member_has_fast_disk(const struct meta_member *mb);
const struct meta_volume *meta_volume(const struct meta_state *m, uint32_t number);
const struct meta_domain *meta_domain(const struct meta_state *m, const char *name);
const struct meta_replica *meta_replica(const struct meta_volume *v, uint32_t node);
const struct meta_slot_pending *meta_slot_pending(const struct meta_state *m, uint32_t slot);
/* The index from which slot `s`'s current home has been its home (0 when it has none). */
uint64_t meta_slot_since(const struct meta_state *m, uint32_t s);
int meta_volume_in_isr(const struct meta_volume *v, uint32_t node);
/* A shared volume's reserved epoch: held by the recorded leader. */
static inline uint64_t meta_reserved_epoch(const struct meta_volume *v) { return v->epoch + 1; }

/* ---- operations: a builder appends them to an entry */

/* Never renumbered (the format freezes at 1.0); new kinds go at the end. */
enum meta_op_kind {
    META_OP_INIT = 1,         /* uuid, settings, the first member, the mode, the level */
    META_OP_MEMBER_ADD,       /* a new server: id, addresses, rack, power feed, BMC, flags, incarnation */
    META_OP_MEMBER_STATE,     /* up, down, draining, out (with the incarnation the leader saw) */
    META_OP_SETTINGS,         /* the cluster's settings, whole */
    META_OP_VOLUME_ADD,       /* number, name, uuid, kind, storage, min ISR, replicas (with rids): epoch 1, leader rep[0] */
    META_OP_VOLUME_LEADER,    /* a grant or promotion, see struct meta_grant */
    META_OP_ISR_CHANGE,       /* if epoch == e and isr_version == v: a new ISR (holding the leader) of (node, rid) pairs */
    META_OP_REPLICA_ADD,      /* if epoch == e: a learner (replicated) or a candidate (shared) on node N, instance rid */
    META_OP_REPLICA_REMOVE,   /* if epoch == e: node N, neither the leader nor (replicated) in the ISR */
    META_OP_SLOT_HOME,        /* slots [first, first + count) without a home get home volume V */
    META_OP_USER_PUT,         /* a user's record, by name */
    META_OP_USER_DEL,         /* a user, by name */
    META_OP_MEMBER_ADDR,      /* a server's addresses as its run `incarnation` advertises them (a restart moved it) */
    META_OP_MEMBER_FLAGS,     /* a member's flags, as its run `incarnation` reports them; claim_ok 0 -> 1 clears its blocks */
    META_OP_VOLUME_SELF,      /* shared: if leader == W and epoch + 1 == E: W's own claim of its reserved epoch E */
    META_OP_VOLUME_RESERVE,   /* shared: if epoch == E: ids reserved (absolute, never lower), the positions reported */
    META_OP_VOLUME_DROP,      /* shared: if epoch == E: the drop watermark (generation and ms, never lower) */
    META_OP_CLAIM_REFUSED,    /* shared: if epoch == E: the highest epoch the claimant saw on storage */
    META_OP_CLAIM_FAILED,     /* shared: if epoch == E: the claimant (the leader) cannot claim for its own reasons */
    META_OP_VOLUME_RELOCATE,  /* shared: if epoch == E: the export the volume's storage now has (the operator's) */
    META_OP_DOMAIN_STATE,     /* a storage domain: normal, maintenance, rolled back */
    META_OP_SLOT_MOVE_PENDING, /* slot s moves from home A to B: A's owner is to freeze it (§5.7) */
    META_OP_SLOT_FREEZE,      /* if A's epoch == E_A and the move is pending: A froze slot s under E_A */
    META_OP_SLOT_MOVE,        /* a frozen slot's home becomes B (the old one joins its chain) */
    META_OP_SLOT_MOVE_CANCEL, /* a pending move is dropped (frozen or not: a frozen slot stays frozen on A's side
                                 until A's owner learns of this, which is the cluster layer's) */
    META_OP_REPLICA_OPEN,     /* replicated: replica (node, rid) opened generation gen, above the recorded one */
    META_OP_RESTORE,          /* the restore generation (`tsdb cluster restore`), above the recorded one */
    META_OP_NAME_GROUP,       /* reserved for S4's prefix groups (design-ha-modes.md M23): refused until built */
    META_OP_REPLICA_RESET,    /* replicated: if epoch == e: member N, neither the leader nor in the ISR, gets a new
                               * instance rid (a learner, open generation 0): its lost directory is made again (D13) */
    /* R8 (snapshot version 6), erasure-coded volumes only (else META_ERR_INVALID): */
    META_OP_STRIPE_SET,       /* if stripe_version == v: position p of the stripe group goes to node N (a known member
                               * neither out nor destroyed, holding no other position), with fill state and prev */
    META_OP_GC_SUSPEND,       /* orphan collection off (force-leader proposes it before its ISR_CHANGE); idempotent,
                               * and not counted by the one-touch-per-entry rule (it only ever sets a flag) */
    META_OP_GC_RESUME,        /* orphan collection on again (`tsdb cluster volume gc resume`), gc_gen + 1 */
    /* R9 (snapshot version 7-8): member holds, stripe fill whole barrier, and node replace intent */
    META_OP_NODE_HOLD,        /* hold member id against automatic OUT until until_ms (0: release), bounded by op_clock_ms */
    META_OP_STRIPE_WHOLE,     /* EC: if stripe_version == v and pos is filling: mark pos whole (D10) */
    META_OP_NODE_REPLACE,     /* set/clear member replaced_by (new_node; 0 clears), persisted for Raft failover (D22) */
    /* R10 (snapshot version 9; E2, §6.4, D26, D28): redundancy conversion record and live-object counts */
    META_OP_VOLUME_REDUNDANCY,  /* if epoch == e: start conversion to target (phase GROW, new_stripe_version 0) */
    META_OP_VOLUME_CONV_STEP,   /* conditional on conv.phase == from_phase: step to to_phase (RECORD sets target+min_isr) */
    META_OP_VOLUME_CONV_CANCEL, /* cancel conversion before DROP (GROW, RECORD or REENCODE) */
    META_OP_VOLUME_LIVE_OBJS,   /* if epoch == e and stripe_version == sv: leader's live object counts per stripe_version */
    /* R13 (snapshot version 10; E20, E49, E52): member disks, classes, store states and roles */
    META_OP_STORE_ADD,          /* register a disk on `node` (refused if store_id is known on any member) */
    META_OP_STORE_CLASS,        /* change a disk's class (nvme/ssd/hdd) on `node` and recompute capability */
    META_OP_STORE_STATE,        /* change a disk's state (UP/DOWN/OUT/DESTROYED; OUT only from DOWN; DESTROYED final) */
    META_OP_MEMBER_ROLE,        /* set member's declared role (both/compute/storage); refused if disks cannot satisfy */
    /* P1 (snapshot version 13; E37, E38): cluster version and rolling-upgrade node prepare state */
    META_OP_CLUSTER_VERSION,    /* raise cluster version to v (> m->level; > max_level -> META_ERR_LEVEL) */
    META_OP_NODE_PREPARE,       /* mark one member prepared for rolling upgrade until until_ms */
    META_OP_NODE_PREPARE_END,   /* clear prepared state for the currently prepared member */
    /* P3 (snapshot version 14; E42, §14.3): physical backup pins and disaster-recovery restore-data */
    META_OP_BACKUP_START,       /* start one backup (id, dir, target volumes[], started_ms); at most one running */
    META_OP_BACKUP_PIN,         /* pin a volume named by the running backup id at log position P until expires_ms */
    META_OP_BACKUP_UNPIN,       /* clear a volume's backup pin only if pinned by matching id */
    META_OP_BACKUP_DONE,        /* finish running backup id, clear its pins, record last_backup_id and last_backup_ms */
    META_OP_BACKUP_ABORT,       /* abort running backup id and clear its pins (leaves last_backup_* unchanged) */
    META_OP_RESTORE_BEGIN,      /* begin restore-data on an empty cluster (nvolumes == 0); records restored_from_* */
    META_OP_VOLUME_RESTORE,     /* restore a volume with its given number while restore_active == 1; sets gc_suspended */
    META_OP_RESTORE_END,        /* finish restore-data (restore_active = 0; keeps restored_from_* permanently) */
    META_OP_COMPAT,             /* record the compat triple every member runs after a maintenance window (E39) */
    META_OP_LAST = META_OP_COMPAT,
};

/* Why a volume got a new leader (grant reasons of §5.5, in its order; 7 is the replicated mode's RESIGN). */
enum meta_grant_reason {
    META_GR_NONE = 0,
    META_GR_UNHEARD = 1,   /* the owner was not heard for lease_s */
    META_GR_DOMAIN = 2,    /* the owner's domain is down and another candidate's is up */
    META_GR_PLANNED = 3,   /* an operator or the balancer moved it */
    META_GR_FENCED = 4,    /* the owner reported FENCED, or came back new and has not claimed again */
    META_GR_REFUSED = 5,   /* a claimant reported CLAIM_REFUSED */
    META_GR_CLAIMANT = 6,  /* the granted claimant did not come up, or reported CLAIM_FAILED */
    META_GR_RESIGNED = 7,  /* the leader resigned (REPL_M_RESIGN) */
    META_GR_LAST = META_GR_RESIGNED,
};

/* What a grant of a shared volume away from a node that is not heard needs under failover = attested or bmc. */
enum meta_attest_kind { META_ATT_NONE = 0, META_ATT_OPERATOR = 1, META_ATT_BMC = 2 };
struct meta_attest {
    uint8_t kind;               /* enum meta_attest_kind */
    char who[META_NAME_MAX];    /* the operator, or the BMC's address */
    uint64_t ms;                /* the proposer's clock at the attestation (recorded, never judged) */
    uint64_t incarnation;       /* bmc: the incarnation of the old owner that was powered off */
};

struct meta_fence_reply { /* a replica's answer to a fence (design-cluster.md §6.2) */
    uint32_t node;
    uint64_t rid, durable, last_epoch;
};

/* VOLUME_LEADER. `epoch` is the volume's epoch the proposer saw (and, for a replicated volume, `isr_version` the
 * basis the fences went out for); a stale one changes nothing.
 *   replicated: new_epoch == epoch + 1; `leader` must be what repl_meta_promote picks from the replies of the
 *     `fenced` set, the new ISR and `unanswered` are its result, `start` is above the history's last start.
 *   shared: the ISR stays every candidate; a grant to another node needs new_epoch >= epoch + 2 and above
 *     highest_seen, a grant to the leader itself above max(epoch, highest_seen); new_epoch + 1 stays below
 *     META_EPOCH_LIMIT (else META_ERR_RANGE); `leader` is a candidate no CLAIM_FAILED bars (unless all are barred);
 *     with failover != lease, every grant that moves the volume to another node needs an attestation (operator, or
 *     for bmc a power-off of the owner's incarnation or later) whatever its reason, except PLANNED (the owner's
 *     release) and REFUSED (the claimant never held the lock); RESIGNED is refused (META_ERR_INVALID: the replicated
 *     mode's reason). */
struct meta_grant {
    uint32_t number;
    uint64_t epoch, new_epoch, isr_version;
    uint8_t reason; /* enum meta_grant_reason */
    uint32_t leader;
    uint64_t start;
    struct meta_positions pos;
    struct meta_attest att;
    /* a planned transfer (replicated, reason PLANNED only; D14): the ISR member it goes to (0: none) and the durable
     * end that member must hold (the old leader's READY end) */
    uint32_t target;
    uint64_t min_end;
    uint32_t nfenced;
    uint32_t fenced[META_REPLICAS_MAX];
    uint32_t nreplies;
    struct meta_fence_reply reply[META_REPLICAS_MAX];
};

/* VOLUME_ADD's content. For a shared volume: st filled, rid all 0; for a replicated one st empty, rid nonzero. */
struct meta_volume_add {
    uint32_t number;
    char name[META_NAME_MAX];
    uint8_t uuid[16];
    uint8_t kind;
    struct meta_storage st;
    uint32_t min_isr;
    uint32_t n;
    uint32_t nodes[META_REPLICAS_MAX];
    uint64_t rid[META_REPLICAS_MAX];
    /* EC (redundancy META_RED_EC): k, m and the stripe group the proposer picked (nstripe == k + m) */
    uint8_t redundancy, ec_k, ec_m;
    uint32_t nstripe;
    uint32_t stripe[META_STRIPE_MAX];
};
/* The min_isr a new volume gets (E24, E35): m for EC (no more than its n replicas), the cluster's min_isr (no more
 * than n) for replicas. */
uint32_t meta_volume_min_isr(uint8_t redundancy, uint8_t ec_m, uint32_t n, uint32_t cluster_min_isr);

struct meta_entry {
    uint8_t *buf;
    size_t len, cap;
    uint32_t nops;
};

void meta_entry_init(struct meta_entry *e);
void meta_entry_free(struct meta_entry *e);
/* The entry's bytes are e->buf[0, e->len) once meta_entry_finish has written the count. */
void meta_entry_finish(struct meta_entry *e);

void meta_op_init(struct meta_entry *e, const uint8_t uuid[16], const struct meta_settings *s,
                  const struct meta_member *first, int mode, uint32_t level);
/* Same as meta_op_init, recording an explicit compat triple {disk, meta, peer} instead of this build's default. */
void meta_op_init_triple(struct meta_entry *e, const uint8_t uuid[16], const struct meta_settings *s,
                         const struct meta_member *first, int mode, uint32_t level, const uint32_t triple[3]);
void meta_op_member_add(struct meta_entry *e, const struct meta_member *mb);
/* `reason`, `since_ms`, `op_clock_ms`: for state == META_DOWN, reason in META_DOWN_TIMEOUT..META_DOWN_LAST and
 * 1 <= since_ms <= op_clock_ms; for other states, reason == META_DOWN_NONE and since_ms == 0. OUT -> UP requires a
 * new incarnation (inc > recorded); DESTROYED is allowed only from OUT and is final. */
void meta_op_member_state(struct meta_entry *e, uint32_t id, int state, uint64_t incarnation, uint8_t reason,
                          uint64_t since_ms, uint64_t op_clock_ms);
/* Hold member `id` against automatic OUT until `until_ms` (0: release); refused if until_ms - op_clock_ms exceeds
 * META_HOLD_MAX_MS, until_ms < op_clock_ms, op_clock_ms == 0 (for until_ms > 0), or the member is OUT or DESTROYED. */
void meta_op_node_hold(struct meta_entry *e, uint32_t id, uint64_t until_ms, uint64_t op_clock_ms);
/* Record or clear `node replace OLD NEW` intent (new_node == 0 clears). Refused if old_node is unknown or DESTROYED,
 * or (when new_node != 0) new_node == old_node, unknown, or OUT/DESTROYED. */
void meta_op_node_replace(struct meta_entry *e, uint32_t old_node, uint32_t new_node);
/* Refused as STALE for an incarnation below the member's, EXISTS for a peer address another live member has. */
void meta_op_member_addr(struct meta_entry *e, uint32_t id, uint64_t incarnation, const char *addr,
                         const char *peer);
/* STALE for an incarnation below the member's. claim_ok 0 -> 1 (the record's flag before, this one after) clears the
 * member's CLAIM_FAILED blocks; no other change of flags does. */
void meta_op_member_flags(struct meta_entry *e, uint32_t id, uint64_t incarnation, uint8_t flags);
/* Proposed whole, conditional on expected_version == m->settings_version (CAS; else META_ERR_STALE) and only changing
 * D25 live-changeable keys within valid ranges (else META_ERR_INVALID). Raises settings_version by 1. */
void meta_op_settings(struct meta_entry *e, const struct meta_settings *s, uint64_t expected_version);
void meta_op_volume_add(struct meta_entry *e, const struct meta_volume_add *a);
void meta_op_volume_leader(struct meta_entry *e, const struct meta_grant *g);
/* The leader a replicated VOLUME_LEADER with g's basis, fences and replies must name (repl_meta_promote over v);
 * g->leader is not read. META_OK, META_ERR_STALE (the basis is not v's) or META_ERR_INVALID (no candidate). */
int meta_promote_pick(const struct meta_volume *v, const struct meta_grant *g, uint32_t *leader);
/* `rid` parallel to `isr`; `commit` the leader's commit point (0: none; kept when given) and `commit_epoch` its epoch
 * (0: defaults to `v->epoch` at apply when `commit` is nonzero). */
void meta_op_isr_change(struct meta_entry *e, uint32_t number, uint64_t epoch, uint64_t isr_version,
                        const uint32_t *isr, const uint64_t *rid, uint32_t nisr, uint64_t commit);
void meta_op_isr_change_epoch(struct meta_entry *e, uint32_t number, uint64_t epoch, uint64_t isr_version,
                              const uint32_t *isr, const uint64_t *rid, uint32_t nisr, uint64_t commit,
                              uint64_t commit_epoch);
/* `replaces` (replicated; 0: none): the member the new learner moves in for. One move per volume (a second while one
 * is pending: META_ERR_EXISTS); the replaced member must be a member and not itself moving in for another. A REMOVE
 * of the learner cancels the move; the REMOVE of the replaced member ends it, the learner taking its slot in rep[]. */
void meta_op_replica_add(struct meta_entry *e, uint32_t number, uint64_t epoch, uint32_t node, uint64_t rid,
                         uint32_t replaces);
void meta_op_replica_remove(struct meta_entry *e, uint32_t number, uint64_t epoch, uint32_t node);
void meta_op_replica_reset(struct meta_entry *e, uint32_t number, uint64_t epoch, uint32_t node, uint64_t rid);
void meta_op_slot_home(struct meta_entry *e, uint32_t first, uint32_t count, uint32_t volume);
/* USER_PUT, conditional on `version`: 0 makes the user (EXISTS when the name is taken; the uid is max_uid + 1,
 * RANGE once uids are used up, or when the users would take more than META_USERS_BYTES_MAX), anything else must be the user's version (NOTFOUND when it does not exist, STALE when
 * another put came between). The blob's first META_USER_UID_LEN bytes are overwritten with the uid (INVALID when it
 * is shorter, or the name is empty). */
void meta_op_user_put(struct meta_entry *e, const char *name, uint64_t version, const void *blob, uint32_t len);
void meta_op_user_del(struct meta_entry *e, const char *name);
/* The same with an actor guard (actor NULL or "": none): the op is STALE unless the user `actor` exists with exactly
 * `actor_version`, so a change checked against an actor's rights on a lagging copy never outlives the actor's
 * demotion or drop (a USER_DEL of a name that does not exist stays NOTFOUND). */
void meta_op_user_put_as(struct meta_entry *e, const char *name, uint64_t version, const void *blob, uint32_t len,
                         const char *actor, uint64_t actor_version);
void meta_op_user_del_as(struct meta_entry *e, const char *name, const char *actor, uint64_t actor_version);
const struct meta_user *meta_user(const struct meta_state *m, const char *name);
uint64_t meta_users_bytes(const struct meta_state *m); /* what META_USERS_BYTES_MAX limits */
void meta_op_volume_self(struct meta_entry *e, uint32_t number, uint32_t node, uint64_t new_epoch);
void meta_op_volume_reserve(struct meta_entry *e, uint32_t number, uint64_t epoch, uint32_t series_reserved,
                            uint32_t states_reserved, const struct meta_positions *pos);
void meta_op_volume_drop(struct meta_entry *e, uint32_t number, uint64_t epoch, uint64_t wm_gen,
                         int64_t dropped_before);
void meta_op_claim_refused(struct meta_entry *e, uint32_t number, uint64_t epoch, uint64_t highest_seen);
void meta_op_claim_failed(struct meta_entry *e, uint32_t number, uint64_t epoch, uint8_t reason);
void meta_op_volume_relocate(struct meta_entry *e, uint32_t number, uint64_t epoch, const char *export_path);
void meta_op_domain_state(struct meta_entry *e, const char *name, int state);
void meta_op_slot_move_pending(struct meta_entry *e, uint32_t slot, uint32_t from, uint32_t to);
void meta_op_slot_freeze(struct meta_entry *e, uint32_t slot, uint32_t from, uint64_t from_epoch);
void meta_op_slot_move(struct meta_entry *e, uint32_t slot, uint32_t to);
void meta_op_slot_move_cancel(struct meta_entry *e, uint32_t slot);
void meta_op_replica_open(struct meta_entry *e, uint32_t number, uint32_t node, uint64_t rid, uint64_t gen,
                          uint64_t nonce);
void meta_op_restore(struct meta_entry *e, uint64_t gen);
void meta_op_name_group(struct meta_entry *e); /* reserved: an empty body; applies as INVALID */
void meta_op_stripe_set(struct meta_entry *e, uint32_t number, uint32_t pos, uint32_t node, uint8_t state,
                        uint32_t prev, uint64_t stripe_version);
/* Convenience wrapper for STRIPE_SET dropping retired positions [new_nstripe .. v->nstripe - 1] (node == 0; D28). */
static inline void meta_op_stripe_drop(struct meta_entry *e, uint32_t number, uint32_t new_nstripe,
                                       uint64_t stripe_version)
{
    meta_op_stripe_set(e, number, new_nstripe, 0, META_STRIPE_WHOLE, 0, stripe_version);
}
void meta_op_stripe_whole(struct meta_entry *e, uint32_t number, uint32_t pos, uint64_t stripe_version);
void meta_op_gc_suspend(struct meta_entry *e, uint32_t number);
void meta_op_gc_resume(struct meta_entry *e, uint32_t number);
/* R10 (E2, §6.4, D26, D28): redundancy conversion ops and leader live-object reports */
void meta_op_volume_redundancy(struct meta_entry *e, uint32_t number, const struct meta_redundancy_target *target,
                               uint64_t epoch);
void meta_op_volume_conv_step(struct meta_entry *e, uint32_t number, uint8_t from_phase, uint8_t to_phase,
                              const uint32_t *stripe, uint32_t nstripe);
void meta_op_volume_conv_cancel(struct meta_entry *e, uint32_t number);
void meta_op_volume_live_objs(struct meta_entry *e, uint32_t number, uint64_t epoch, uint64_t stripe_version,
                              uint8_t overflow, const struct meta_live_sv *sv, uint32_t nsv);
/* R13 (E20, E49, E52): disk registration, class change, state transitions, and member role */
void meta_op_store_add(struct meta_entry *e, uint32_t node, const struct meta_disk *disk);
void meta_op_store_class(struct meta_entry *e, uint32_t node, const uint8_t store_id[16], uint8_t disk_class);
void meta_op_store_state(struct meta_entry *e, uint32_t node, const uint8_t store_id[16], uint8_t state);
void meta_op_member_role(struct meta_entry *e, uint32_t node, uint8_t role);
/* P1 (E37, E38): raise cluster version; mark/clear the one prepared member for rolling upgrade */
void meta_op_cluster_version(struct meta_entry *e, uint32_t level);
/* `upgrade finish` after a window: the recorded triple becomes the one every member runs; clears any prepared member */
void meta_op_compat(struct meta_entry *e, const uint32_t triple[3]);
void meta_op_node_prepare(struct meta_entry *e, uint32_t node_id, uint64_t until_ms, const uint32_t triple[3],
                          uint32_t by_node);
void meta_op_node_prepare_end(struct meta_entry *e, uint32_t node_id, uint8_t reason);
/* P3 (E42, §14.3): backup lifecycle, per-volume pins, and restore-data into an empty cluster.
 * BACKUP_START refuses if restore is active, a backup is already running, id == 0 or id == last_backup_id, dir is
 * empty/invalid, or any volume is unknown/duplicated.
 * BACKUP_PIN requires expires_ms > 0 and an active backup matching id that names volume; if volume is already pinned,
 * an idempotent retry/renewal with the same (id, pos) and expires_ms >= recorded is accepted, else META_ERR_EXISTS. */
void meta_op_backup_start(struct meta_entry *e, uint64_t id, const char *dir, const uint32_t *volumes,
                          uint32_t nvolumes, uint64_t started_ms);
void meta_op_backup_pin(struct meta_entry *e, uint32_t volume, uint64_t id, uint64_t pos, uint64_t expires_ms);
void meta_op_backup_unpin(struct meta_entry *e, uint32_t volume, uint64_t id);
void meta_op_backup_done(struct meta_entry *e, uint64_t id, uint64_t completed_ms);
void meta_op_backup_abort(struct meta_entry *e, uint64_t id, const char *reason);
void meta_op_restore_begin(struct meta_entry *e, const uint8_t from_uuid[16], uint64_t backup_id, uint32_t next_volume);
void meta_op_volume_restore(struct meta_entry *e, const struct meta_volume_add *a);
void meta_op_restore_end(struct meta_entry *e);
/* force-leader's operations for replicated volume v (design-cluster.md 6.2, design-cluster-data.md §5.7): for an EC
 * volume GC_SUSPEND first, then the ISR_CHANGE of v's basis that adds `node` (with its instance) to the ISR. */
void meta_op_volume_force(struct meta_entry *e, const struct meta_volume *v, uint32_t node);

/* Apply a committed entry at `index` (`term`). Each operation's result goes to res[i] for i < nres (pass NULL, 0 to
 * ignore them). Returns META_OK, META_ERR_FORMAT for bytes that do not decode, or META_ERR_LEVEL when an entry raises
 * the cluster version above this build's max_level (recording the required version in meta_need_level(m)): both leave
 * the state unchanged and the caller stops. */
int meta_apply(struct meta_state *m, uint64_t index, uint64_t term, const void *data, size_t len, int *res,
               uint32_t nres);
/* Returns 1 if the encoded entry contains any operation whose kind bit (1ull << kind) is set in `op_mask`, else 0. */
int meta_entry_has_op_mask(const void *data, size_t len, uint64_t op_mask);
/* A Raft entry that is not a command (the no-op, a configuration: `config` in raft_config's wire form) still moves
 * the applied index; a configuration is kept for snapshots. */
void meta_apply_other(struct meta_state *m, uint64_t index, uint64_t term, const void *config, size_t config_len);

/* The whole state as bytes (checksummed): what a snapshot file, a Raft SNAPSHOT, a member's persisted copy in
 * --state-dir and the watch stream carry (one format). The caller frees *out. */
int meta_snapshot_encode(const struct meta_state *m, uint8_t **out, size_t *len);
/* The snapshot format (meta.c has its history). Until 1.0 a change of the state's layout bumps it, and an image of
 * another version is refused (a window upgrade, E39/E40). */
#define META_SNAP_VERSION 15
#ifdef TSDB_TEST_BUMP_FORMAT_META
enum { META_SNAP_VERSION_BUMPED = META_SNAP_VERSION + 1 };
#undef META_SNAP_VERSION
# define META_SNAP_VERSION META_SNAP_VERSION_BUMPED
#endif
/* 1 when the entry is one of a build of metadata snapshot version 14 or older (its magic): meta_apply says
 * META_ERR_FORMAT for it, and the caller names both versions. */
int meta_entry_older(const void *data, size_t len);
/* Replaces `m` with the image; META_ERR_FORMAT (and `m` unchanged) when it does not verify or is not META_SNAP_VERSION;
 * META_ERR_LEVEL (and `m` unchanged, meta_need_level(m) set) when the image's cluster version is above max_level. */
int meta_snapshot_decode(struct meta_state *m, const void *buf, size_t len);
/* The version an image says it is (its checksum verified), 0 when it is no image: a caller that met META_ERR_FORMAT
 * names it beside META_SNAP_VERSION. */
uint32_t meta_snapshot_version(const void *buf, size_t len);
/* The cluster version (level) a verified META_SNAP_VERSION image carries, or 0 if not a valid current-version image. */
uint32_t meta_snapshot_level(const void *buf, size_t len);
/* A 64-bit hash of everything the state holds but the applied index and term: equal states, equal hashes. */
uint64_t meta_hash(const struct meta_state *m);

/* The Raft group's size for `servers` servers that are up and not out: 5 from 5 servers on (at most s->voters),
 * 3 from 3, else 1 (a group of 2 would need both). */
uint32_t meta_voter_target(const struct meta_settings *s, uint32_t servers);

/* Optional live-view overlay for meta_vol_margins (NULL: judge from m->members[].state alone, where UP and DRAINING
 * are live and DOWN, OUT and DESTROYED are missing). When given, live(ctx, node) returns non-zero if `node` is
 * currently reachable; a member already DOWN, OUT or DESTROYED in `m` still counts as missing. */
struct meta_liveness {
    int (*live)(const void *ctx, uint32_t node);
    const void *ctx;
};
/* Pure volume margins for place.c and margins.c (no I/O, no locks, no clock):
 *   young:   ISR size - min_isr for replicated/EC volumes (how many more ISR losses before writes block, D8;
 *            0 for META_VOL_SHARED which holds no replicated copies; note margins.c's display survivability is nisr - 1)
 *   settled: (EC only; 0 for replicas) fewest positions beyond k, counting filling positions as missing for objects
 *            below their set_ver and DOWN/OUT/DESTROYED/unlive holders as missing. */
void meta_vol_margins(const struct meta_state *m, const struct meta_volume *v, const struct meta_liveness *liveness,
                      int *young, int *settled);

/* The checker of the simulator and the tests: does `next` follow from `prev` by the rules in the head comment?
 * `prev` is the state at a lower applied index on the same history. Returns 0, or -1 with a sentence in `why`. */
int meta_check_step(const struct meta_state *prev, const struct meta_state *next, char *why, size_t n);

/* A deep copy (the simulator keeps the states of a history). */
void meta_copy(struct meta_state *dst, const struct meta_state *src);
/* Detaches slot_home for writing (copy-on-write when shared with another copy of the state). */
uint32_t *meta_slot_home_mut(struct meta_state *m);

#endif

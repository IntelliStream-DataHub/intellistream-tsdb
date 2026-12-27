/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The replication driver's internals (server/repld.c), shared with the files that R4's tracks fill: rsnap.c (snapshot
 * requests, transfer and install), rset.c (replica set changes), rtransfer.c (planned leader transfer). Moved out of
 * repld.c unchanged: struct rvol and its parts, the global G, the inbox kinds and the few helpers those files call.
 * Everything here keeps repld.c's rules: rv->mu below buf_lock (jr_ops.admit takes it), never held across I/O by
 * anything but the paths repld.c documents; G.mu a leaf around the volume and link tables.
 */
#ifndef TSDB_REPLD_INT_H
#define TSDB_REPLD_INT_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#include "cluster.h"
#include "replwire.h"
#include "../src/internal.h"
#include "../src/repl.h"
#include "../src/replfile.h"

struct rin;
struct rsnap; /* server/rsnap.c (r4-xferlink, r4-xferinst): a snapshot asked for, sent or received */
struct rset;  /* server/rset.c (r4-setchg, r4-move): a replica set change in progress */
struct rtr;   /* server/rtransfer.c (r4-transfer): a planned leader transfer in progress */

#define TICK_MS 5
#define COMMIT_STALL_MS 5000 /* the writer says what holds its commit point once it has not moved for this long */
#define SPILL_BYTES (16u << 20) /* a bulk file above this is received into a file, not memory (r3d review M3) */
#define INBOX_BYTES (64u << 20) /* a volume's inbox of peer frames: past it the link waits, then drops (M3) */
#define INBOX_WAIT_MS 500       /* how long a link's thread waits for room (well below a link's dead_ms) */
#define IDLE_HEARTBEAT_MS 100 /* an idle volume's empty APPEND per peer (r3d review L1: was every tick) */
_Static_assert(META_ISR_LAG_MIN_MS >= 5 * IDLE_HEARTBEAT_MS, "a live idle member must be heard well within isr_lag_ms");
#define NOW_EVERY_MS 1000 /* a leader's NOW markers (design-cluster.md 5.4): its replicas' retention clock lags by at most this */
#define RESEND_MS 50
#define LOST_MS 500 /* a peer's acknowledged end standing still this long with the cursor ahead: what was sent is lost */
#define FETCH_LATE_MS 5000 /* fetchlate (tests) */
#define SYNC_PAUSE_MS 4000 /* syncpause (tests) */
#define READ_CAP (4u << 20)
#define SLOW_READ_MS 10  /* slowread (tests): longer than a tick */
#define SLOW_TICK_MS 20  /* slowtick (tests): a catch-up step that long, at every tick it runs */
#define LATE_TICK_MS 6   /* latetick (tests): every tick of a writer that much longer: the thread is never current */
#define TICK_BACKLOG_MS 1000 /* the core's clock catches up at most this much of wall time (vol_main) */
#define STALL_MS 250 /* a tick wait that returns this late: the process was stopped (SIGSTOP, a VM pause), not busy */
#define SLOW_ACK_MS 100  /* slowack (tests) */
#define SLOW_ACK_RING 512

enum { M_REPLICA = 0, M_PROMOTING, M_WRITER, M_DEAD };
/* the inbox's kinds: IN_MSG and IN_FETCH are peer frames (bounded by inbox_bytes), the rest local. IN_SNAP: a snapshot's
 * control frame or bulk event, posted by rsnap.c from the kind-5 link's callbacks and handled by rsnap_in on the
 * volume's thread; IN_CMD: a VOLCMD of the Raft leader (struct cluster_volcmd, cluster_set_volcmd_handler) */
enum { IN_MSG = 1, IN_FETCH, IN_META, IN_WAKE, IN_FENCE, IN_SNAP, IN_CMD };

struct item {
    struct item *next;
    int kind;
    uint32_t node;
    size_t n;
    uint8_t data[];
};

struct rpeer {
    uint64_t sent;     /* the last position whose records went out to it (a WAL record end) */
    uint64_t want;     /* the core wants it to have up to here */
    uint64_t sent_ms;  /* when `sent` last moved forward */
    uint64_t bulk_n;   /* TSDB_REPLD_TEST=bulkframe: APPENDs sent to it */
    uint64_t acked;    /* the `durable` of its last ACK in this run: a replica's durable end stops below a COMMIT
                        * marker whose file it has not staged, so the segment that holds the marker, and with it the
                        * link the file is fetched from, stays (its `written` passes the marker: replicate) */
    uint64_t gen;      /* the log link's connection the cursor was moved on */
    uint64_t wrote, wrote_ms; /* the `written` of its last ACK, and when that last changed */
    uint64_t ahead_ms; /* since when `sent` is past `wrote` (0: it is not): what was sent since has not arrived */
    int heard;
    int was_down;      /* R9 E29: saw this peer META_DOWN; cleared on META_OUT/META_DESTROYED or META_UP + in ISR */
    int full;          /* R9 E30: last ACK from this peer carried RW_ACK_FULL */
    int damaged;       /* R12 D7: last ACK from this peer carried RW_ACK_DAMAGED (asks to leave ISR) */
    uint64_t full_probe_ms; /* last empty heartbeat probe sent while non-ISR peer's catch-up is paused for FULL */
    uint64_t heard_ms; /* when a message of this volume last came from it (repld_unreachable) */
    uint64_t acked_ms; /* when its last ACK came (the stalesent fault takes a peer heard from since the file) */
    int rderr;         /* the last error of a catch-up read for it, and when it was said (never silent, not a flood) */
    uint64_t rderr_ms;
};

struct rvol {
    uint32_t number;
    char disk_root[PATH_MAX]; /* R13 (D14): parent disk directory holding v<N> and its R4 siblings */
    char dir[4200];
    pthread_mutex_t mu; /* the core, the index, the cursors, the inbox; below buf_lock (jr_ops.admit takes it) */
    pthread_cond_t cv;
    pthread_t th;
    int started, stop, mode, failed, set_changed, floor_clamped;
    int div_rebuild; /* failed as DIVERGED on a replica: rebuilt by a snapshot (rsnap_rebuild on the failed thread) */
    int demote_failed; /* demote() failed after freeing old core: out-of-ISR replica rebuilds by snapshot */
    struct repl *core;
    struct replfile *rf;
    struct replfile_state st;
    struct cluster_vol_rec rec;
    int self, nnodes;
    uint64_t epoch; /* the core's, cached for the bytes path */
    struct rpeer peer[REPL_MAX_NODES];
    uint64_t open_ms; /* when its driver started: a peer never heard counts as unheard since then */
    uint64_t resumed_ms; /* when its thread came back from a stall (STALL_MS): peers count as unheard since then */
    uint64_t loop_ms;    /* when its thread last woke or looped (repld_unreachable) */
    struct item *in_head, *in_tail;
    size_t in_bytes;         /* of peer frames in the inbox (bounded: inbox_bytes) */
    pthread_cond_t in_space; /* a link's thread waits here for room */
    int in_waiters, in_full; /* in_full: the bound was hit and said, until the inbox empties */
    /* the index: starts of the WAL records from the log start, ascending; idx_end the last position indexed */
    uint64_t *idx;
    size_t nidx, cidx;
    uint64_t idx_end, log_start;
    uint64_t trace_ms;
    struct repl_epoch *hist; /* the epochs of the log, from the one in force below its start: every one of them, however
                              * many (REPL has room for REPLFILE_MAX_HIST: floor_told) */
    uint32_t nhist, chist;
    /* the message being handled */
    struct rw_msg cur;
    struct repl_rec *recs;
    uint32_t *lens;
    uint32_t crec;
    uint64_t *coff; /* byte offset of each record of cur */
    const char *bad_said[16]; /* the (type, reason) pairs msg_refused said a drop of: the first of each is said */
    int bad_said_t[16];
    int nbad_said;
    uint64_t bad_msgs; /* peer messages msg_refused dropped (a flipped bit: the links carry no check by default) */
    uint64_t flip_n;   /* TSDB_REPLD_TEST=flipin: APPENDs with records seen */
    uint64_t ck_drops; /* peer messages whose driver check failed (replwire.h RW_E_CHECK), dropped */
    uint64_t raw_n;    /* TSDB_REPLD_TEST=flipraw: messages of the hook's kind seen */
    uint64_t raw_m;    /* flipraw=desc: APPENDs of two records or more seen */
    uint64_t raw_true; /* flipraw=ack: the durable end the last flipped ACK carried before its flip */
    uint64_t raw_said; /* flipraw: the fields whose first flip was said (bits) */
    int sync_wanted;
    uint64_t synced_rep; /* the writer: the last durable end handed to repl_synced */
    int rec_short;       /* isr_short_locked of `rec`, counted in G.nshort (rec_set) */
    int isr_full;        /* isr_full_locked of `rec` + peer[].full, counted in G.nfull_isr (full_sync_locked) */
    int full_said;       /* writer logged FULL backpressure active (cleared once FULL clears) */
    int full_pause_said; /* non-ISR replica logged catch-up pause for FULL (cleared once resumed) */
    int dmg_leave_said;  /* R12 D7: damaged follower logged its ISR-leave request */
    int dmg_minisr_said; /* R12 D7: damaged follower logged staying in ISR at min_isr */
    int dmg_below_said;  /* R12 D7: leader logged letting damaged followers join an ISR below min_isr */
    _Atomic uint64_t full_refusals; /* R9 E30: writes refused with TSDB_WHY_FULL on this volume */
    int sync_said;       /* noclock's line, once */
    uint64_t sync_late;  /* synclate: a report op_synced held back for the next tick (0: none) */
    unsigned sync_n;     /* synclate: the reports op_synced has had */
    uint64_t cstall_at, cstall_ms; /* the writer: the commit point and since when it has not moved with writes above it */
    int cstall_said;
    uint64_t epoch_pos;  /* M_PROMOTING: the EPOCH marker's position */
    uint64_t led_beat_ns; /* the writer: when the first heartbeat was built that says it leads `led_beat_epoch` (0: none
                           * yet, or the last one said that the copy failed): repld_led */
    uint64_t led_beat_epoch;
    uint64_t fetch_ms;
    uint64_t fetch_wait_until; /* do_sync back-off while waiting for a missing COMMIT/COLD file (cleared by IN_WAKE/write) */
    char fetch_name[RW_NAME_MAX + 1];
    uint64_t fetch_late_ms;                 /* fetchlate (tests): when fetch_late_name was found missing */
    uint64_t sync_pause_end;                /* syncpause (tests): a replica's syncs wait until then */
    uint64_t cu_next;                       /* a late tick runs a catch-up step only from then on (vol_main) */
    int sync_paused;                        /* syncpause: a SYNC waits for sync_pause_end */
    char fetch_late_name[RW_NAME_MAX + 1]; /* and with fetchhold (tests): the name last said to be withheld */
    struct jr_ops ops;
    /* the ISR change the core asked the metadata group for (REPL_M_ISR_REQ), reported in this server's heartbeats
     * (repld_isr_requests) while the record still is the request's basis */
    int isr_want;
    struct repl_vmeta isr_req;
    uint64_t resigned; /* the epoch a RESIGN was said for */
    uint64_t nofence_said; /* tests (nofencereply): the epoch whose withheld fence answer was said */
    uint32_t fence_from; /* the Raft leader whose FENCE the core is answering (its reply goes there) */
    /* min_isr after the append: a write admitted while the ISR was large enough, whose commit point is reached only
     * after a shrink below min_isr, is not acknowledged (the core's REPLY waits the same way, but the writer's waiters
     * go by APPLY): the engine is told of the commit point at once (eng_leader_commit_held) and may answer up to it
     * only when the ISR is back at min_isr; until then the position is kept here */
    uint64_t held_commit;
    uint64_t core_epoch, core_isr_version; /* the record that the core was last given (IN_META); `rec` may be newer */
    uint64_t rec_push; /* the push of the newest record taken (struct cluster_vol_rec push) */
    uint64_t hold_pos; /* TSDB_REPLD_TEST=applyhold: the highest APPLY position held back (0: none) */
    int short_said;
    int snap_said; /* the SNAPSHOT notice was said */
    /* slowack (tests): the durable ends of its last ACKs and when they were sent; the one it reported last */
    uint64_t sa_ms[SLOW_ACK_RING], sa_dur[SLOW_ACK_RING], sa_last;
    uint64_t sa_n;
    /* R4's state, each owned by its file (NULL: nothing in progress); under mu like the rest */
    struct rsnap *snap; /* rsnap.c */
    struct rset *set;   /* rset.c */
    struct rtr *tr;     /* rtransfer.c */
    /* R9 E29: per-volume state for DOWN/held WAL retention within the server budget (server/retain.c) */
    uint64_t ret_check_ms;                  /* last monotonic ms periodic retention refresh ran */
    uint64_t ret_excess;                    /* last measured in-memory excess bytes above normal caps */
    uint64_t ret_last_capb, ret_last_capms; /* last caps applied to the engine */
    int ret_caps_set;
    int ret_active; /* 1: currently extending retention for a DOWN/held member */
    int ret_dirty;  /* 1: member state/hold/budget changed; refresh on volume thread */
    uint32_t ret_evicted_ids[META_REPLICAS_MAX];
    uint32_t ret_evicted_n;
    /* references, under G.mu: one for the listing in G.vols and one for each vol_find not yet vol_put. The driver
     * repld_close_end unlists is freed by the last vol_put (vol_free), once no link thread, worker, the cluster
     * thread or the snapshot worker still holds it */
    unsigned refs;
};

enum {
    RM_NONE,
    RM_COMMITBYLEADER,
    RM_ACKBEFORESYNC,
    RM_FLOORNOTSAVED,
    RM_NODEPOSE,
    RM_NOQUIESCE,
    RM_NOFASTPATH,
    RM_FLOORNOTTOLD,
    RM_HBNOCLAMP,
    RM_UNSUREIGNORED,
    RM_ADMITNOCHECK,
    RM_NOCURSORUP,
    RM_COMMITPASTREMOVED,
    RM_NOMINISR,
    RM_ACKBELOWMINISR,
    RM_SHIPPERFILE,
    RM_NOCAP,
    RM_NOSEAL,
    RM_NOSPILL,
    RM_NOINBOXBOUND,
    RM_KEEPIGNORESPEERS,
    RM_NOLOGSTARTCHECK,
    RM_STOPNODEPOSE,
    RM_LATECLOCK,
    RM_SYNCBYREP,
    RM_INBOXWAITALL,
    RM_SHIPNOISR,
    RM_KEEPWRITTEN,
    RM_FASTRIDE,
    RM_NOJOINHOLD,
    RM_KEEPUNANSWERED, /* unanswered_ticks 0: a member a promotion kept unanswered goes only by the lag rule */
    RM_FENCENOSYNC,    /* a SAVE that raises the fence skipped: the FENCE_REPLY goes out, the fence not in REPL */
    RM_INBOXSTARVE,
    RM_OPENNOHOLD,
    RM_PROMOTENONE, /* a driver promoting reports role NONE: a slow promotion is taken for deposed (F3) */
    RM_TICKSTRETCH,
    RM_STEPCURRENTONLY,
    RM_STALLCATCHUP,
    RM_DEMOTESTALEIDX, /* the index rebuilt over what a deposed writer's engine pushed after demote cleared it */
    RM_DIVERGEISR,     /* a DIVERGED volume is not stopped: no LOCAL_FAULT, it stays in the ISR (r8i, D8) */
    RM_SETKEEPOLD,     /* rset.c: a driver keeps the replica set it opened with (a learner never joins) */
    RM_SETNOVERSION,   /* rset.c: a peer message of any set version reaches the driver */
    RM_SETDRVNOREMAP,  /* rset.c: the core is remapped at a set change, the driver's cursors are not */
    RM_SETNEXTSTALE,   /* rset.c: a newer record that came while the queue drained is applied with the old maps */
    RM_SETOLDOFNODE,   /* rset.c: old_of by node alone: a reset member keeps its old index's ack (test_cluster resetlost) */
    RM_SNAPNOVERIFY,    /* rsnap.c: a received file is not compared with SNAPMAN's xxh64 */
    RM_SNAPSAMELINK,    /* rsnap.c: a snapshot's files go on kind 2, the COMMITs' link (D7) */
    RM_SNAPNOSPACECHECK, /* rsnap.c: the receiver takes a snapshot whatever its free space (D5) */
    RM_SNAPSRCPROMOTING, /* rsnap.c: a source serves a request while M_PROMOTING (D2) */
    RM_SNAPNODONEBITS,   /* rsnap.c: no per-file done bits: a file begun again after a lost DONE is counted twice */
    RM_SNAPSHAREDMAX,    /* rsnap.c: rebuild_max counts sources and receivers together */
    RM_SNAPMAKEDOWN,     /* rsnap.c: the source's link-down timer runs during the make */
    RM_SNAPNOWAITDONE,   /* rsnap.c: a source waits for the receiver's DONE 0 for up to 6 hours */
    RM_SNAPNOSTALE,      /* rsnap.c: a request of another set version or epoch is served */
    RM_SNAPNOSTALL,      /* rsnap.c: a receiver that hears nothing waits on */
    RM_SNAPNOSRCDOWN,    /* rsnap.c: a source whose receiver's link stays down is not released */
    RM_SNAPNOSRCMAX,     /* rsnap.c: a source serves past rebuild_max */
    RM_SNAPINSTALLSTALE, /* rsnap.c: a snapshot with P at or below the receiver's log end is installed */
    RM_SNAPSTALEKEEP,    /* snapinst.c: the old REPL is read before the driver stopped (D6) */
    RM_SNAPKEEPDIVERGED, /* snapinst.c: the old directory's DIVERGED is carried into the installed one */
    RM_SNAPSETNODEFER,   /* rsnap.c: an install does not set rv->snap: a set change applies between its check and close */
    RM_SNAPCLOSEKEEP,    /* rsnap.c: a closed volume's snapshot jobs are left (a receiver's v<N>.snap stays) */
    RM_SETKEEPLEAVE,     /* rset.c: a set with no move keeps the core's leaving member (r4-move review F4) */
    RM_SNAPDROPAFTER,    /* snapinst_run.c: a copy not installed is left for w_drop, after the volume went back (F1) */
    RM_SNAPNOENDAFTER,   /* snapinst_run.c: P is not compared with the log end the closed driver left */
    RM_SNAPNOFENCE,      /* rsnap.c, snapinst_run.c: a copy of an epoch below the receiver's fence is installed */
    RM_SNAPDIVLOGEND,    /* repld.c: a DIVERGED rebuild wants a P above the log end it replaces, as a running replica does */
    RM_SNAPNOLEFTOVERS,  /* snapinst.c: what an install left at a crash is not finished or undone at prepare */
    RM_NOMSGCHECK,       /* repld.c: a peer message is handed to the core unchecked (msg_refused: metadata-only types,
                          * an ACK beyond the log, records unlike their descriptors) */
    RM_BULKFRAMES,       /* repld.c: a driver frame on a kind-2 (bulk) link is taken as on the LOG link */
    RM_NOMETAREFUSE,     /* repld.c: msg_refused lets a metadata-only type (FENCE, META, ...) from a peer reach the core */
    RM_METAFENCEONLY,    /* repld.c: msg_refused refuses only a FENCE from a peer (FENCE_REPLY, META, ISR_REQ, RESIGN pass) */
    RM_NOEPOCHBOUND,     /* repld.c: a peer message's epochs are not bounded by the highest this member knows */
    RM_NODESCEPOCH,      /* repld.c: an APPEND's descriptor epochs are not checked against prev_epoch and its epoch */
    RM_NODESCCMP,        /* repld.c: a record is not compared with its descriptor's position and span */
    RM_CHECKLATE,        /* repld.c: a message reaches msg_refused and the core before its driver check is verified;
                          * checknocmp and checkshort are replwire.c's (rw_mutant) */
    RM_DOWNNOCAP,        /* r9-retain: ignores the repl_retain_down_gb server budget (downbudget) */
    RM_KEEPAFTEROUT,     /* r9-retain: keeps extending retention even after a member is META_OUT (holdkeep) */
    RM_FULLAFTERADMIT,   /* r9-full: refuses FULL after WAL append/commit instead of before (full) */
    RM_YOUNGLB,          /* r12-young: damaged follower leaves ISR even when (nisr - 1) < min_isr (youngscrub) */
    RM_SHIPDEAD,         /* bulk_out queues part files to a non-ISR replica whose link is down (shipdown) */
    RM_SNAPDIVOLD,       /* repld.c: a DIVERGED replica takes a copy older than what it acknowledged (divergeack) */
    RM_SNAPDEADEPOCH,    /* rsnap.c: a DIVERGED replica asks with the epoch it stopped in, not the record's (divergeack) */
    RM_SNAPNOHELD,       /* repld.c: a commit point held below min_isr is not told to the snapshot's cut (divergeheld) */
    RM_SNAPSTOPNOSTALL,  /* rsnap.c: a replica that has stopped waits for ever for a source that stalls (divergeheld) */
    RM_SNAPSETFROZEN,    /* rset.c: a replica that has stopped asks with the replica set it stopped with (divergeset) */
    RM_STOPFENCEMUTE,    /* rsnap.c: a stopped replica fenced above its leader's epoch asks for copies (divergefence) */
    RM_REFUSEDFENCEMUTE, /* rsnap.c: so does a replica that was refused at its open (refusedfence) */
    RM_MINISRKEPT,       /* repld.c: the core keeps the min_isr the volume had when it was opened (minisrconv) */
    RM_STAMPDEPOSED,     /* a leader whose core has already followed a newer epoch sends its writer's bytes under that
                          * epoch until the demote (lateappend) */
    RM_APPENDANYLEADER,  /* an APPEND is taken from any member that sends it, not from the record's leader only
                          * (lateappend) */
    RM_HELDANYLEADER,    /* a write held below min_isr is answered once ANY record names enough members, also one that
                          * names another leader (forceheld) */
    RM_HELDANYMEMBER,    /* a write held below min_isr is answered once the record's ISR is large enough, whether or not
                          * its members have the write (forcedown) */
    RM_HELDNORECHECK,    /* held answers are looked at again at a META only, not when a member's ACK comes
                          * (forceback) */
    RM_HELDEARLY,        /* ... and also before the core has the record that lets them go: the client is told OK and its
                          * next write is refused; naps in between (minisr) */
    RM_SETNODEPOSE,      /* rset.c: a replaced leader applies a set change of a later epoch without stepping down first
                          * (setcutoff) */
    RM_HISTDROP,         /* the oldest epoch is forgotten once there are as many as REPL stores (manyepochs) */
    RM_PROMOTEKEEPUNSTAGED, /* CR-3: promotion keeps an undurable/unstaged COMMIT or COLD tail, staying PROMOTING */
    RM_IDXOOMIGNORE,     /* CR-D-28: failed realloc in idx_push returns silently, merging records and cutting acked rows */
    RM_PROMOTEFAILEDWRITER, /* CR-D-25: promotion sets M_WRITER without checking rv->failed after engine swap */
    RM_ACKSTALEPEER,     /* CR-D-27: handle() updates rv->peer[] from rejected/stale ACKs and promotion keeps old peers */
    RM_IDXREADIGNORE,    /* CR-D-28: index_log() swallows replica_read() I/O/OOM/corrupt errors, leaving a partial index */
    RM_SNAPREFUSEDOLD    /* rsnap.c + snapinst_run.c: a refused-at-open copy (no driver) skips the on-disk log-end
                          * check and installs a snapshot older than what it acknowledged under the same rid (CR-4) */
};

enum { FI_REC = 1, FI_EPOCH, FI_DESC }; /* TSDB_REPLD_TEST=flipin[=epoch|desc] (repld.c flip_received) */
enum { FR_ACK = 1, FR_HEAD, FR_DESC };  /* TSDB_REPLD_TEST=flipraw=ack|head|desc (repld.c flip_raw) */

struct repld_node {
    uint32_t node;
    char addr[META_ADDR_MAX];
    struct plink *log, *bulk;
    struct plink *snap; /* kind 5 (PL_KIND_SNAP): dialed by rsnap.c when it needs one (NULL until then) */
};

struct repld_g {
    uint32_t isr_rot; /* (atomic) where repld_isr_requests starts its next report */
    int nshort; /* (atomic) the volumes whose record has an ISR below min_isr: 0, and repld_isr_short asks nothing more */
    int nfull_isr; /* (atomic) volumes with a FULL ISR peer: 0 (+ !cluster_self_full) is repld_full's zero-lock fast path */
    _Atomic uint64_t full_refusals_total; /* R9 E30: process-wide FULL refusal count across all volumes */
    pthread_mutex_t mu;
    tsdb *t;
    char dir[4096];
    struct peerlink *pl;
    uint32_t self;
    struct repld_node *nodes;
    uint32_t nn, nodes_cap;
    struct rvol *vols[CLUSTER_REPORT_VOLS];
    uint32_t nvols;
    uint64_t link_gen; /* bumped on every links_up() so repld_prune_links() restarts/skips on concurrent add */
    uint32_t opening;  /* active repld_open/repld_update between links_up() and listing/rset_change() */
    int prune_needed;  /* deferred repld_prune_links() requested while opening > 0 */
    uint64_t fileno;
    int mutant; /* RM_*: tests only */
    uint64_t spill_bytes; /* a bulk file larger than this is received into a spill file (TSDB_REPLD_TEST=spill: 64 KiB) */
    int spill_said;
    size_t inbox_bytes; /* INBOX_BYTES (TSDB_REPLD_TEST=smallinbox: 256 KiB) */
    int flip_in;        /* TSDB_REPLD_TEST=flipin[=epoch|desc] (FI_*): a field of every 8th APPEND received is flipped */
    int flip_raw;       /* TSDB_REPLD_TEST=flipraw=ack|head|desc (FR_*): a bit of a received message flipped on the
                         * wire bytes, before the decode and its driver check */
    int meta_in;        /* TSDB_REPLD_TEST=metain: every 8th APPEND received has its type flipped into a metadata-only
                         * type in turn, its epoch one above the leader's */
    int bulk_frame;     /* TSDB_REPLD_TEST=bulkframe: every 16th APPEND is also sent on the peer's bulk link */
    int cut_links;      /* TSDB_REPLD_TEST=cutlinks: a message of any volume from node N is dropped as it arrives while
                         * <dir>/cutfrom.N exists (test_cluster cut) */
    int apply_hold;     /* TSDB_REPLD_TEST=applyhold: a follower's applier waits while <dir>/applyhold exists */
    int stall_inbox;    /* TSDB_REPLD_TEST=stallinbox: no peer frame is handled while <dir>/stallinbox exists (a
                           stalled disk's stand-in), until repld_stop (test_cluster stallstop) */
    int drop_bulk; /* TSDB_REPLD_TEST=dropbulk (a fault, tests only): the first bulk file received is not staged */
    int promote_wait; /* TSDB_REPLD_TEST=promotewait (tests only): 1 s between the promotion's swap and M_WRITER */
    int promote_slow; /* TSDB_REPLD_TEST=promoteslow (tests only): 5 s before the promotion's swap, a slow reopen, and 1 s in it */
    int promote_swap_hold; /* TSDB_REPLD_TEST=promoteswaphold (tests only): holds inside promote_fn while <dir>/promoteswaphold exists */
    int idx_oom;      /* TSDB_REPLD_TEST=idxoom (tests only): fails idx_push realloc at cidx == 1024 when <dir>/idxoom exists */
    int idx_read_fail; /* TSDB_REPLD_TEST=idxreadfail (tests only): fails index_log replica_read with TSDB_ERR_IO when <dir>/idxreadfail exists */
    int fail_demote;  /* TSDB_REPLD_TEST=faildemote (tests only): force one demote() to fail when <dir>/faildemote exists */
    int open_slow;    /* TSDB_REPLD_TEST=openslow (tests only): 3 s between the engine's open and the manager's MV_OPEN */
    int late_wal; /* TSDB_REPLD_TEST=latewal (tests only): repld_stop leaves its writers in place and waits 2.5 s after
                   * freeing the links, and a stopped driver admits records whatever its lease, so the engine's NOW
                   * markers reach the WAL hooks of a stopped driver (op_bytes says so once) */
    union { _Atomic int said_late; uint64_t said_late_word_; }; /* latewal's line, once; alone in its 8-byte word: tests/check_atomic_words.py */
    int late_bytes;   /* TSDB_REPLD_TEST=latebytes: the writer's first rows record written while <dir>/latebytes exists
                       * is held in op_bytes (written, not yet indexed or shipped) until a demote has begun (deposetail) */
    union { _Atomic int late_bytes_done; uint64_t late_bytes_done_word_; }; /* alone in its 8-byte word: tests/check_atomic_words.py */
    int late_append;  /* TSDB_REPLD_TEST=lateappend: the writer's first rows record written while <dir>/lateappend
                       * exists is held in op_bytes until the core follows a newer epoch, and the demote until op_bytes
                       * is through (lateappend) */
    int old_sender;   /* TSDB_REPLD_TEST=oldsender: such a record is sent all the same, as versions before the check did */
    uint64_t late_append_epoch; /* the epoch the held record was written in (rv->mu) */
    union { _Atomic int late_append_at; uint64_t late_append_at_word_; }; /* 1 held, 2 through; alone in its 8-byte
                                                                           * word: tests/check_atomic_words.py */
    int sync_by_hook; /* TSDB_REPLD_TEST=syncbyhook: a writer's SYNC compares what op_synced reported, not the engine */
    int fetch_late;   /* TSDB_REPLD_TEST=fetchlate: a replica's first FETCH of a name waits FETCH_LATE_MS */
    int fetch_hold;   /* TSDB_REPLD_TEST=fetchhold: a replica sends no FETCH while <dir>/fetchhold exists, and says so
                       * once per name (test_cluster replicate) */
    int demote_hold;  /* TSDB_REPLD_TEST=demotehold: a deposed writer goes on as one, its engine not closed, while
                       * <dir>/demotehold exists (test_cluster ecgc: what its workers still send must be fenced) */
    int promote_hold; /* TSDB_REPLD_TEST=promotehold: the promotion's reopen waits while <dir>/promotehold exists */
    int no_fetch;     /* TSDB_REPLD_TEST=nofetch: a replica sends no FETCH and says once per name that it withholds it */
    int snap_dial;    /* TSDB_REPLD_TEST=snapdial: the driver also dials every peer's kind 5 (PL_KIND_SNAP) and sends one
                       * frame when it comes up (test_cluster volcmd: the acceptor's row and rsnap_frame) */
    int sync_pause;   /* TSDB_REPLD_TEST=syncpause: a replica's SYNCs wait SYNC_PAUSE_MS after its core's open, so its
                       * ACKs carry the durable end the core opened with that long (reopenhold) */
    int sync_hold;    /* TSDB_REPLD_TEST=synchold: a replica's SYNCs wait while <dir>/synchold exists (drvcheck-ack) */
    int tick_stall;   /* TSDB_REPLD_TEST=tickstall: vol_main holds inside the tick branch while <dir>/tickstall exists (jointpause) */
    _Atomic uint64_t bulk_ck_drops; /* bulk file metas whose driver check failed (RW_E_CHECK), dropped */
    int sync_late;    /* TSDB_REPLD_TEST=synclate: every other report of op_synced reaches the core only at the next
                       * tick, so the report after it covers records written behind the SYNC in flight (writersync) */
    int no_clock; /* TSDB_REPLD_TEST=noclock (tests only): a leader writes no NOW markers and seals nothing idle, so
                   * only the clients' writes move its WAL (writersync), and says once when a SYNC finds the WAL
                   * durable past the core's durable end */
    int trace; /* TSDB_REPLD_TRACE (debugging): the core's and the cursors' state every 2 s */
    int stale_sent;   /* TSDB_REPLD_TEST=stalesent (tests only): once <dir>/stalesent exists, one peer's cursor goes to 0 */
    uint64_t stale_seen_ms; /* when the fault first found the file */
    int admit_hold;   /* TSDB_REPLD_TEST=admithold (tests only): admit_held() */
    int skip_pos;     /* TSDB_REPLD_TEST=skippos (tests only): once <dir>/skippos exists, one admit takes a position more */
    int snap_ask; /* TSDB_REPLD_TEST=snapask (tests only): while <dir>/snapask exists a replica asks for a snapshot */
    int plant_diverge; /* TSDB_REPLD_TEST=plantdiverge (tests only): <dir>/diverge.<volume> makes that volume DIVERGED
                        * (ec_diverge, EC_DIV_TEST) at the driver's next tick, and is removed */
    int no_fence_reply; /* TSDB_REPLD_TEST=nofencereply (tests only): no FENCE_REPLY leaves while <dir>/nofencereply
                         * exists (the fence is saved; a member that dies before its answer is out) */
    int slow_read;    /* TSDB_REPLD_TEST=slowread: every catch-up read takes SLOW_READ_MS more (a slow disk, NFS) */
    int slow_tick;    /* TSDB_REPLD_TEST=slowtick: a writer's catch-up step takes SLOW_TICK_MS at every tick it runs,
                       * lagging peer or not (tickwall) */
    int late_tick;    /* TSDB_REPLD_TEST=latetick: every tick of a writer takes LATE_TICK_MS more, so its ticks are always
                       * late (a volume thread that cannot keep up: TSan, a full inbox) (rejoinlate) */
    int drain_hold;   /* TSDB_REPLD_TEST=drainhold: while <dir>/drainhold exists a drain never ends in READY (rtransfer.c;
                         test_cluster transferraftdrain: a drain the Raft leader's kill leaves behind) */
    int slow_ack;     /* TSDB_REPLD_TEST=slowack: a replica's ACK reports the durable end it had SLOW_ACK_MS ago (a far
                       * replica: what it reports trails the leader's end even while it keeps up) */
    int steady_send;  /* TSDB_REPLD_TEST=steadysend: while <dir>/steadysend exists the last send to a peer is never old
                       * enough for a resync by RESEND_MS alone, as under writes that never pause (rejoin) */
    int steady_commit; /* TSDB_REPLD_TEST=steadycommit: while <dir>/steadycommit exists a learner's ACK never reaches the
                       * commit point unless that is held for it, as under writes that never pause (rejoinsteady) */
    int set_drain_wait; /* TSDB_REPLD_TEST=setdrainwait: pauses a volume's first set-change drain in this process for
                         * up to 10 s, until a record of another set version comes (rset.c; test_cluster setnext) */
    int set_stale;    /* TSDB_REPLD_TEST=setstale: while <dir>/setstale exists, a set change is not applied (rset.c) */
    int keep_all;     /* TSDB_REPLD_TEST=keepall: a writer's keep bound stays 0, every segment kept (a learner fills from
                       * 1); <dir>/keepoff lifts it */
    struct rin *ins; /* bulk files being received */
};

/* The names below are short in the driver's files (repld.c and the R4 files that include this header) and prefixed
 * in the binary: tsdbd links cluster.c, chunksrv_cluster.c, fwd_cluster.c and crashpt.c, each with a static `say` or
 * `G` of its own, and an external one in another file must never bind to the driver's. */
#define G rd_G
#define say rd_say
#define vol_find rd_vol_find
#define vol_put rd_vol_put
#define post rd_post
#define save_repl rd_save_repl
#define rec_set rd_rec_set
#define drain rd_drain
#define vol_fail rd_vol_fail
#define log_end_of rd_log_end_of

extern struct repld_g G;

/* one line on stderr, "tsdbd: replication: ..." */
void say(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
/* the driver of volume `number` with a reference, or NULL (G.mu taken inside); every non-NULL answer is given back with
 * vol_put once the caller is done with it */
struct rvol *vol_find(uint32_t number);
/* gives back vol_find's reference (rv->mu not held: the last one frees rv); NULL is ignored */
void vol_put(struct rvol *rv);
/* queues an item of kind IN_* for the volume's thread (any thread, rv->mu not held); a peer kind past the inbox's bound
 * waits, then is dropped (the protocol sends again) */
void post(struct rvol *rv, int kind, uint32_t node, const void *p, size_t n);
/* REPL saved with the core's fence, led and floor, the driver's log start and epoch history (rv->mu held; let go of
 * for the write) */
int save_repl(struct rvol *rv, uint64_t fence, uint64_t led, uint64_t floor);
void rd_tell_fence(const struct cluster_vol_rec *rec, uint64_t fence, pthread_mutex_t *held);
/* rv->rec = *r with G.nshort kept (rv->mu held, or the volume not yet listed) */
void rec_set(struct rvol *rv, const struct cluster_vol_rec *r);
/* carries out the core's queued actions (rv->mu held, the volume's thread; let go of around an APPLY or a SAVE) */
void drain(struct rvol *rv);
/* the volume stops: reported LOCAL_FAULT, quiesced (rv->mu held) */
void vol_fail(struct rvol *rv, const char *why);
/* what a snapshot that is to replace the volume's log is compared with (rv->mu held; repld_end_refuses) */
struct repld_end; /* repld.h */
void log_end_of(const struct rvol *rv, struct repld_end *e);

/* Internal helper (repld.c -> rsnap.c): ensure peerlink and peer entry exist for all replicas in `r`. */
int repld_ensure_links(const struct cluster_vol_rec *r);

#endif

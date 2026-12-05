/* SPDX-License-Identifier: AGPL-3.0-only */
/* Shared internals of the chunkstore, split across cs_dev / cs_log / cs_ckpt / cs_recover / cs_gc.
 * Not a public header: nothing outside src/chunkstore includes it.
 */
#ifndef ISO_CHUNKSTORE_CS_INTERNAL_H
#define ISO_CHUNKSTORE_CS_INTERNAL_H

#include <pthread.h>
#include <stdatomic.h>

#include "chunkstore/cs.h"
#include "chunkstore/cs_defect.h"
#include "chunkstore/cs_index.h"
#include "chunkstore/cs_segtab.h"
#include "chunkstore/cs_validate.h"

/* Write a checkpoint after this much has been appended, so a mount never has to replay more than
 * roughly this many bytes of log. */
#define CS_CKPT_INTERVAL_BYTES (4ULL * ISO_GIB)

/* How far past the highest epoch any segment header holds a record the full scan takes may carry
 * (17i-6b-iv, #226). Only an open that crashed before it rolled or wrote a checkpoint writes an
 * epoch no header holds, so 2^24 is that many such opens in a row -- months of a crash loop that
 * never filled a segment -- and a record past it is not a record of this log: bytes shaped like
 * one, stale where a segment's writing ended or forged past damage, which could otherwise push
 * the count of the open after the scan to its end. */
#define CS_SCAN_EPOCH_REACH (1U << 24)

/* The words of what a collector's call of cs_free_unnamed that freed nothing went by (review of 28i,
 * L5): see `unnamed_none`. */
#define CS_UNNAMED_KEY 4u

/* The bounds of one of the collector's holds when `cs_open_opts` leaves them 0 (plan 28m, #290):
 * records walked, bytes of records read, and time held -- the first reached ends it, at a record
 * boundary. On a disk, ten milliseconds is a few seeks; a request on the device waits for at most
 * one hold. */
#define CS_GC_BATCH_RECORDS 64u
#define CS_GC_BATCH_BYTES (1ull << 20)
#define CS_GC_HOLD_NS (10ull * 1000000ull)

/* How long a begin that found no segment worth collecting is believed without a change to the
 * segment table (#340, review R6). The scan is O(segments) under the device lock -- 16 ms at a
 * million slots, 30 at two, measured on the fleet -- and the tick and the idle wake ask once a
 * second each; this is only the net under a change `cs_segtab.gen` misses, so it is long beside
 * them. A miss costs a collection this late, never data. */
#define CS_GC_NONE_RECHECK_NS (30ull * 1000000000ull)

/* How far past the highest `first_wseq` any segment header holds a record the full scan takes may
 * carry its sequence (17i-6b-v, #228). A record, a padding record and a segment-close each take one
 * sequence and at least one block after their segment's header was written with the next one, so
 * the device writes none more than a segment's blocks past its own header's -- two segments' since
 * a segment is opened ahead of need (plan 3b z0): its header takes the sequence while the head
 * before it still fills, and when no newer one can be opened after the roll into it, its own
 * records follow. Under this reach for every segment of 2^31 blocks or fewer (8 TiB at 4 KiB, past
 * any zone or segment a device is formatted with); the larger ones CS_MAX_SEGMENT_BLOCKS still lets
 * a superblock name would need 2^32 records written to pass it. A record a crash stranded behind
 * a header a later open wrote is the unsynced records of one open more. Bytes
 * shaped like a record past it -- stale where a segment's writing ended, or forged -- would raise
 * the sequence the open after the scan writes from to the end of its space, and wrap it. */
#define CS_SCAN_WSEQ_REACH (1ULL << 32)

/* The distinct places (segments) a read error window remembers (plan 28h, W2). A disk failing
 * everywhere names more within the window than this holds, and every error past them counts. */
#define CS_ERROR_PLACES 32u

/* The extents of a failed read the probe re-reads (plan 28h, W1): a 1 MiB shard's record and the
 * extents it straddles at 128 KiB, so one candidate covers the read that failed. */
#define CS_UNREADABLE_EXTENTS 16u

/* The day the retirement rate is judged over (plan 28h, P1m-22), in hourly buckets: a day so the
 * node's line is a rate like the leader's damage tally, hours so a burst ages out within the hour
 * after its day. */
#define CS_RETIRED_HOURS 24u
#define CS_RETIRED_HOUR_NS (3600ull * 1000000000ull)


/* ------------------------------------------------------------------ the collection in progress
 *
 * A collection is a sequence of bounded steps (plan 28m, #290): it used to hold the device lock for
 * a whole victim segment, on the node's home loop. What it has to remember between two of its
 * holds lives here, in the device, under `dev->lock`; the batch's records and buffer, which the
 * checks outside the lock read, belong to whoever holds `gc_lock`. */

/* One header the scan read without the device lock (plan 28m, cg2 addendum, #562): what the plan
 * hold asks the index about. */
typedef struct {
	cs_chunk_id id;
	uint64_t block;        /* where the record starts */
	uint64_t next;         /* where the walk goes on after it, past the victim's holes */
	uint32_t payload_len;  /* the header's */
	uint8_t rec_type;      /* the header's, CS_REC_* */
} cs_gc_seen;

/* One live record a plan hold took, read and checked outside the lock, and copied -- or dropped,
 * or passed over -- in the append hold after it. */
typedef struct {
	cs_chunk_id id;
	uint64_t block;
	uint32_t len;      /* the index's, as a GET's */
	size_t off;        /* where its padded record starts in the batch buffer */
	uint8_t verdict;   /* CS_GC_REC_*, from the checks outside the lock */
	cs_rec_header hdr; /* the record's own header, once it validates */
} cs_gc_rec;

enum {
	CS_GC_REC_COPY = 0,     /* what a read would serve: copied forward */
	CS_GC_REC_HDR_BAD,      /* a header that does not validate */
	CS_GC_REC_NOT_IT,       /* another chunk, length or record type than the index names */
	CS_GC_REC_DIGEST,       /* its payload fails its digest */
};

/* Where a collection is: walking the victim, copying what the index sweep found (#213), or
 * recording the free. */
typedef enum { CS_GC_WALK = 0, CS_GC_SWEEP, CS_GC_FINISH } cs_gc_phase;

typedef struct {
	bool active;            /* a victim is being collected */
	cs_gc_phase phase;
	uint64_t victim;
	uint64_t victim_seq;    /* its incarnation, checked at every hold */
	uint64_t live_before;
	uint64_t used_blocks;
	uint64_t used_end;      /* the first block past what the victim holds */
	cs_holes holes;         /* the extents its own header names (#213): read by the first scan
				 * without the device lock (`holes_read`), under `gc_lock` alone */
	uint64_t cursor;        /* where the walk goes on */
	bool walked;            /* the walk has ended, at `walked_to`, on `stopped_by` */
	uint64_t walked_to;
	iso_err stopped_by;
	/* The index sweep's records, and how many have been taken. */
	cs_gc_rec *sweep;
	size_t sweep_n, sweep_at;
	size_t copied;
	uint64_t copied_bytes;
	/* The segments the head has rolled into since it began -- by its copies or by anyone's
	 * record, since the copies go on in whichever it is. Once there is one, a put counts the
	 * victim, which the collection's free gives back, as free (`cs_free_for_puts`). */
	uint64_t taken;

	/* The batch: under `gc_lock` (planned under `dev->lock` too, read into and checked outside
	 * it). */
	cs_gc_rec *recs;
	size_t n_recs, cap_recs;
	uint8_t *buf;
	size_t buf_used, buf_bytes;

	/* The scan (#562): the headers read from `cursor` without the device lock, for the plan hold
	 * that follows to take. Under `gc_lock` alone: only the stepping collector reads or writes
	 * any of it. `scan_ended` says the scan reached the walk's end -- the segment's end, or the
	 * header at `scan_end_at` that did not validate or that the disk refused (`scan_rc`).
	 * `hdr_buf` is one block, aligned for direct IO, the scan's own: never `dev->iobuf`, which
	 * is the device lock's. */
	cs_gc_seen *scan;
	size_t n_scan, cap_scan;
	bool scan_ended;
	iso_err scan_rc;
	uint64_t scan_end_at;
	uint8_t *hdr_buf;
	/* A record header the disk refused to a scan: its block `refused_at`, the refusal
	 * `refused_rc` and the read's time `refused_ns`, kept for the rest of the collection so that
	 * a later scan ends there without asking the disk again; `refused_unnoted` until the plan
	 * hold after the read notes it, which it does whether or not its batch reaches the block
	 * (cg2 review R6: a batch cut by its bytes before the block used to drop the note, and the
	 * next scan read the bad block a second time). */
	bool refused;
	bool refused_unnoted;
	uint64_t refused_at;
	iso_err refused_rc;
	uint64_t refused_ns;
	/* The victim's header, read by the first scan for its holes (scan_holes, #562): whether it
	 * has been, and a read the disk refused (`holes_rc`, the read's time `holes_refused_ns`),
	 * noted in the plan hold after it. `holes_none` is the begin's answer, from the zone table
	 * under the lock, that the victim's zone is OFFLINE or EMPTY: its header is not read. */
	bool holes_read;
	bool holes_none;
	iso_err holes_rc;
	uint64_t holes_refused_ns;

	/* A record of the batch the disk refused (`fetch_rc`, the record `fetch_failed`, the read's
	 * time `fetch_refused_ns`), found outside the lock and reported in the hold after it. */
	iso_err fetch_rc;
	size_t fetch_failed;
	uint64_t fetch_refused_ns;

	/* What the reads outside the lock read and how long they were busy, noted in the device's
	 * read rate at the next hold, since the rate is written under the lock (as the scrub's). */
	uint64_t io_bytes, io_ns;
} cs_gc_state;

/*
 * **Debug builds only**: where a node kills itself so a tier-2 scenario can cut the power at a
 * point of the store's own sequence (plan 3b-4, z2). `ISO_TEST_ZONED_CUT_AT` is read once, at a
 * writable open (cs_test_cut_at_env); the kill is a SIGKILL, so nothing is flushed on the way
 * out and the zoned wrap's `flushed` pointers stay where the last flush left them. The harness
 * then records a cut on the dead node's sidecars (`cs_tool zoned-cut`) and restarts it without
 * the variable. Each kill logs, just before it, the byte offsets the cut needs.
 */
#define ISO_TEST_ZONED_CUT_AT_ENV "ISO_TEST_ZONED_CUT_AT"

typedef enum {
	CS_TEST_CUT_NONE = 0,
	CS_TEST_CUT_ROLL,       /* "roll": after a roll's SEGCLOSE lands, its successor opened */
	CS_TEST_CUT_MID_RECORD, /* "mid-record": after a chunk record's write, before it returns */
} cs_test_cut_at;

bool cs_test_cut_at_parse(const char *s, cs_test_cut_at *out);
iso_err cs_test_cut_at_env(cs_test_cut_at *out, char *err, size_t errsize);

/* The reset gate's sweep and release (cs_zreset.c). */
typedef struct cs_zmaint cs_zmaint;
/* A chunk of a READONLY or OFFLINE zone that owes the scrub's bad path a report (cs_zonebad.c). */
typedef struct {
	cs_chunk_id id;
	uint64_t block; /* the record's first block, as the index has it */
} cs_zone_report;

struct cs_device {
	cs_io *io;
	cs_geom geom;
	cs_superblock sb;
	/* From the open's options, or forced by past_index (#422) or by a replay -- or a rebuild's
	 * scan, #1235 -- that ended at a read the disk refused (stats.log_read_stop, #1233);
	 * set before the open writes anything,
	 * and fixed for the open after that. */
	bool read_only;
	/* More blocks than the index can name (#422): set by cs_open before anything is loaded,
	 * which opens it read-only. */
	bool past_index;
	/* The superblock came from the backup copy (#595): set by cs_open, fixed for the open. */
	bool sb_from_backup;
	/* Which open of the device this is (17i-6b-vi, #230): drawn at random when it is opened,
	 * never 0, fixed for its life. A node names it in every answer to a put or a sync, so a
	 * caller can tell a sync answered by the open that kept its copies from one answered after
	 * the node opened the device again. */
	uint64_t open_id;

	cs_index index;
	cs_segtab segtab;
	/* Per-segment in-flight concurrent direct reader count (cs_read_range_direct). Incremented
	 * under dev->lock after cs_index_get succeeds and decremented lock-free after pread; drained
	 * before any segment is discarded, zone-reset, or rewritten. */
	_Atomic uint32_t *seg_readers;

	/* What a host-managed drive said of its zones at open, kept since (plan 3b-4-z7a,
	 * cs_zonetab.h); empty on any other device. Under `lock`, as the segment table that reads it.
	 * Freed after the segment table, which points into it. */
	cs_zonetab zones;
	/* cs_zonebad.c. `zones_watched`: the open has applied the zones' conditions, so one found
	 * bad from here on is quarantined at once. `zone_reports`: the queue cs_scrub_step drains,
	 * [at, n) of an array of `cap`, grown under dev->lock and freed at close; lost in a crash,
	 * which the file's NOTES answer. `walk_cut_in_bad_zone`: this open's walk ended at a read
	 * that failed in such a zone (open path only; cs_reconcile.c then roots the fresh head in a
	 * full checkpoint). `head_root_owed`: the head was moved out of such a zone and the root
	 * that names it is not down, so no record may land there yet (head_leave_bad_zone); under
	 * `lock`. */
	bool zones_watched;
	bool walk_cut_in_bad_zone;
	bool head_root_owed;
	cs_zone_report *zone_reports;
	size_t zone_reports_at;
	size_t zone_reports_n;
	size_t zone_reports_cap;

	/* The head of the log: where the next record goes. `head_next_block` is absolute, not
	 * relative to the segment, because every other block number in the format is too. */
	uint64_t head_seg;
	uint64_t head_seg_seq;
	uint64_t head_next_block;
	/* The zones the store is appending to now (plan 3b-4-z10), on every device: segments, on
	 * one with no zones. Under `lock`, by cs_zone_appending and cs_zone_left; its peak since the
	 * open is `stats.zones_open_peak`. The segment opened ahead of need counts from its header
	 * (cs_open_ahead) until it is dropped or the roll takes it, when it goes on as the head: its
	 * zone is open on the drive from that header on, and the trace of a run says so. So this is
	 * the head, plus the ahead while `ahead_valid`, plus a checkpoint's one payload segment while
	 * it is written. Not the drive's open count: a zone rolled away from below its end stays
	 * implicitly open there until the drive closes it, and is not counted here. */
	uint32_t zones_open;

	uint64_t next_wseq;     /* the sequence the next record will carry */
	uint64_t durable_wseq;  /* everything at or below this has been fsynced */
	/* Where the head's synced records end: every record of incarnation `head_synced_seq` below
	 * `head_synced_block` is on the platter. The scrub walks the head to there and no further
	 * (#394); set by cs_sync from the head as the flush found it, and by the open. */
	uint64_t head_synced_block;
	uint64_t head_synced_seq;
	uint64_t next_seg_seq;  /* incarnation for the next segment opened */
	/* How many times this open moved the head off an incarnation below CS_FIRST_SEG_SEQ_FLOOR
	 * (#701, cs_leave_legacy_incarnations): 1 on the first writable open of a device
	 * formatted before #700's fix, 0 on every open after it. Written by the open only. */
	uint32_t legacy_head_rolls;

	/* Flush generations (plan 3b z0, 3b-4-z0d): `flush_gen` is raised as a counted flush
	 * begins (cs_flush_begin) and `flush_inflight` counts the counted flushes begun and not yet
	 * ended (cs_flush_end), both under `lock`. A write that completed under `lock` while
	 * `flush_gen` was g is on the platter once `flush_ok_gen` > g.
	 *
	 * **The rule is overlap, not order.** A flush that answers OK is no proof while another
	 * flush that ran beside it may have failed: the drive dropped what its cache held at that
	 * failure, and a flush that found nothing dirty answers OK (#517). The block layer issues
	 * two flushes in either order, so a lower generation proves nothing about the device's
	 * order either. So `flush_ok_gen` is raised only when `flush_inflight` falls to zero with
	 * no counted flush failed (`flush_broken`, sticky) on a device not failed -- and then to
	 * `flush_gen`, every flush begun having answered OK and nothing beside them having failed.
	 * A let-go flush that failed is not seen until its thread retakes `lock`; until then it is
	 * in flight, which is what keeps every flush that overlapped it from proving anything
	 * (#843). `flush_cv` (with `lock`) is broadcast at every end, for cs_sync, which
	 * waits for the flushes beside its own to end before it takes its OK as proof.
	 *
	 * Counted: cs_sync's flush, the roll's under `lock`, and every flush the collector makes
	 * with the device let go (gc_flush_let_go, gc_checkpoint, gc_unroot,
	 * gc_ckpt_reopen_ahead, gc_intent_ensure). The flushes made under `lock` elsewhere (a checkpoint, the free of
	 * unnamed segments, the close) are not counted: they begin and end in one hold, so no
	 * other holder ever sees them in flight, and a failure among them fail-stops the device in
	 * that same hold. XXX the parole flush (cs_quarantine.c) is made without `lock` and is not
	 * counted, and a failure of it neither fails the device nor sets `flush_broken` (#518): a
	 * later OK flush can then prove a header the drive dropped at it. Its fix makes that flush
	 * counted, or fail-stops the device on it. */
	uint64_t flush_gen;
	uint64_t flush_ok_gen;
	uint32_t flush_inflight;
	bool flush_broken;
	pthread_cond_t flush_cv;

	/* The segment opened ahead of need (plan 3b z0): its header written, the segment still FREE
	 * in the table (segtab.held), so a checkpoint records it free and a crash leaves an orphan
	 * header that nothing names. The next roll moves the head into it, and needs no flush under
	 * `lock` when `flush_ok_gen` > `ahead_gen` -- the group commit's flush has already put the
	 * header on the platter. `ahead_hdr` is the header as written; the roll compares its stamped
	 * holes with the quarantine's current ones. Any open of the segment by another path drops
	 * it (cs_open_segment), so a valid ahead's header is always the one on the device. All
	 * under `lock`; not persisted. */
	bool ahead_valid;
	uint64_t ahead_seg;
	uint64_t ahead_gen;
	cs_seg_header ahead_hdr;

	/* Record epochs (17i-6b-iii, #223), on a device with CS_FEAT_INCOMPAT_EPOCH (`epochs`).
	 * `epoch` is what this open stamps on every record and segment header it writes: one more
	 * than the highest the device holds, taken by a writable open -- 0 on a read-only one, and
	 * on a device without the bit, whose records all carry 0. No record is written while
	 * `epoch_pending`: until the root that copies `root_loaded` with it is down, or, after a
	 * full scan (no root loaded), the head's header that carries it is flushed (cs_epoch_ready).
	 * `epoch_max` is the highest epoch the open's walk met, the root's included; `walk_floor`
	 * is replay's: a record below it was written before the head last moved back over it.
	 * `epoch_cap` is the highest a record past the loaded root's head can carry -- the root's
	 * epoch and two more, since only the open after the root's, and after a root that rotted
	 * the one after that, can have written past it -- so bytes that look like a record with a
	 * higher one are not a record of this log, and cannot push the count to its end. After a
	 * full scan `epoch_max` is the highest any segment header or any record the scan took
	 * holds (17i-6b-iv), the records' at most CS_SCAN_EPOCH_REACH past the headers'. */
	bool epochs;
	bool epoch_pending;
	/* A record of `epoch` is in the log: set by cs_log_append once one has been written, read by
	 * cs_log_mark_epoch (plan 3b-9, #1132). Under dev->lock. */
	bool epoch_marked;
	uint32_t epoch;
	uint32_t epoch_max;
	uint32_t walk_floor;
	uint32_t epoch_cap;
	bool have_root_loaded;
	cs_ckpt_root root_loaded;
	/* What this open spent where (plan 2x-ix1 e, bd1 review N7): the checkpoint's entries put
	 * into the index, the whole load (payload read included) and the puts alone; then the
	 * replay -- the segments it walked, the log sequence numbers it advanced over (records
	 * applied, stepped over or dropped) and how long. Zero for a phase this open did not run; a
	 * full scan runs neither. Written by cs_open, cs_ckpt_load and cs_replay before the device
	 * is shared, read after: by the open's log line, the tests and the benches. */
	uint64_t open_load_entries;
	uint64_t open_load_ns;
	uint64_t open_load_index_ns;
	uint64_t open_replay_segments;
	uint64_t open_replay_records;
	uint64_t open_replay_ns;

	/* The bridges (plan 3b-4-z6a, #398). `bridge` is the list every root this open writes for
	 * its epoch carries: the loaded root's, and one more for each zone the open abandoned
	 * because its write pointer stood above the head (cs_reconcile_head). A full checkpoint
	 * empties it. `slot_bridged` says whether root slot A ([0]) or B ([1]) holds a valid root
	 * with a bridge in it: set at load from both, and at every root write; once both are false
	 * CS_FEAT_INCOMPAT_BRIDGE is cleared from the superblock. Open path and owning loop only. */
	uint32_t n_bridge;
	cs_bridge_entry bridge[CS_BRIDGE_MAX];
	bool slot_bridged[2];

	/* The collector's intent list (plan 3b-4-z6a, #1281; cs_gc_intent.c), each entry a
	 * victim a root may still name. `gci` is at or below what is durable: an entry goes in as it
	 * is written, and goes out here first, the next write making that durable. `gci_root[i]` is
	 * `ckpt_seq` when entry i was last known to be needed; an entry leaves once no root slot can
	 * be that old. `gci_gen` is the newest generation seen or written, whose parity picks the
	 * slot. `gci_pin` is the running collection's entry, which stays whatever root lands (its
	 * copies lie past that root too), valid while `gci_pinned`. Device lock; `gc_lock` makes the
	 * collector the only writer. */
	uint32_t gci_n;
	cs_gc_intent_entry gci[CS_GC_INTENT_MAX];
	uint64_t gci_root[CS_GC_INTENT_MAX];
	uint64_t gci_gen;
	cs_gc_intent_entry gci_pin;
	bool gci_pinned;

	/* Whether root slot A ([0]) or B ([1]) holds a valid root with a held zone in its segment
	 * table (plan 3b-4-z5): as `slot_bridged`, for CS_FEAT_INCOMPAT_HELD. */
	bool slot_held[2];

	/* What the sweep and the release of held zones are doing (cs_zreset.c): the scrub thread's
	 * alone, or `cs_tool rebuild`'s, which has no scrub; NULL until the first step. */
	cs_zmaint *zmaint;

	uint64_t ckpt_seq;
	/* The root slot cleared last after cs_ckpt_load fell back to the scan, 0 for none: the one
	 * holding the newest root header that validated when its payload did not (#553), or the one
	 * that could not be read beside a root that validated (#593). Cleared by
	 * cs_ckpt_clear_unloaded once both slots are zero on the platter. Written only by the open. */
	uint64_t roots_unloaded;
	/* The least `epoch_max` a full scan may leave, 0 for none: after a root slot that could not
	 * be read (#593), one past the epoch of the root that could, for the slot that would
	 * not read may hold the next open's (#227), and that open's records the scan may not meet.
	 * Set by cs_ckpt_load, applied by cs_open after cs_rebuild. Written only by the open. */
	uint32_t epoch_floor;
	uint64_t bytes_since_ckpt;
	/* The last checkpoint asked for was refused for needing more segments than one may take
	 * (P1-01); cleared by the next that lands. */
	bool ckpt_too_big;
	/* The last checkpoint asked for found no memory for its payload; cleared by the next that
	 * lands (said once per run of refusals). */
	bool ckpt_nomem;
	/* Where the live checkpoint's replay begins (#214, plan 26s): the head segment's incarnation
	 * when it was written. Replay walks from there through every segment opened since, so a
	 * segment whose `seg_seq` is at least this is in that walk and must not be freed until a
	 * newer checkpoint has moved past it. `ckpt_live` is false after a full rebuild, which has no
	 * checkpoint and walks nothing. */
	bool ckpt_live;
	uint64_t ckpt_head_seq;
	uint64_t ckpt_first_block; /* the payload of the live checkpoint, so it can be freed */
	uint64_t ckpt_blocks;
	/* The live payload's segments, in payload order (P1-01: a payload spans as many as it needs,
	 * listed at its head); owned, `ckpt_seg_count` of them, NULL when there are none. */
	uint64_t *ckpt_segs;
	uint32_t ckpt_seg_count;
	/* Test seam: the most segments a checkpoint may take, 0 for the format's own cap. */
	uint64_t ckpt_max_segs;
	/* Test seam: the checkpoint payload's allocation fails as if the host had no memory. */
	bool ckpt_alloc_fail;
	/* The collector's checkpoint is in flight (#341): its payload written and every field of its
	 * root fixed, the device let go for a flush -- or, when none could be written, both roots
	 * written zero and the device let go for their flush. No other root goes down until it lands:
	 * `cs_sync`'s interval checkpoint skips, and `cs_ckpt_write` waits on `ckpt_cv` (with
	 * `lock`), which the land and every failure that ends the flight broadcast. */
	bool ckpt_inflight;
	pthread_cond_t ckpt_cv;
	/* The segments the flight gives back whichever way it ends (#341, review R1): the old
	 * payload's at its land, its own payload's if it fails -- the fewer of the two. Its payload is
	 * taken out of the reserve when it replaces one of as many segments, the old one given back
	 * only after its root's flush; the put line counts these free meanwhile (`cs_free_for_puts`),
	 * as it did when the two were one hold. 0 outside a flight. */
	uint64_t ckpt_owed;

	/* Scrub resumes across mounts rather than restarting: the cursor is in the checkpoint. */
	uint64_t scrub_seg;
	uint64_t scrub_block;
	/* The incarnation of `scrub_seg` that `scrub_block` points into, or 0 before the walk has
	 * looked (a fresh mount adopts whatever the segment is). Not persisted. The scrubber lets go
	 * of the lock after every record (plan 17i-6b), and between two holds GC can collect the
	 * segment the cursor is in and the allocator reopen it full of other records: a block number
	 * that was a record boundary in one incarnation is the middle of a payload in the next. */
	uint64_t scrub_seg_seq;
	/* The retired extents of the segment the scrub walks, read from that segment's own header
	 * when the walk first stands in an incarnation of it (#213): the walk steps over exactly
	 * the extents its writer stepped over, as replay does, instead of ending its walk at the
	 * first.
	 * `scrub_holes_seq` is the incarnation they were read for, 0 for none: an incarnation is
	 * the device's own counter, so it names the segment too. Not persisted. */
	cs_holes scrub_holes;
	uint64_t scrub_holes_seq;
	/* `scrub_block` is a place to look from, not a record: the walk met a header that did not
	 * validate and looks past it for the next record the index names (#212). Not persisted.
	 * `scrub_resync_counted`: a read error was counted for this look already -- the header's own
	 * read, or a batch past it -- so the rest of one patch of bad media counts no more. */
	bool scrub_resync;
	bool scrub_resync_counted;
	/* How many more record headers the walk reads alone, not with a window that would hold
	 * little more than a large record's head (review G4 of #1240): set by a record larger
	 * than a read window (cs_scrub.c, CS_SCRUB_ALONE_AFTER_BIG), counted down by each record
	 * one could hold. A hint, not data: it decides only how much is read. Under the device
	 * lock; not persisted. */
	unsigned scrub_header_alone;
	uint64_t scrub_pass;
	/* When the last full pass finished, on the wall clock, or 0 if none has. "Overdue" can
	 * only mean a length of time since something happened, and counting passes says how many
	 * but never when. Zero is not "long ago": it is a device whose first pass has not come
	 * round yet, which is ordinary on a disk that was formatted this morning. Kept in the
	 * checkpoint root with the pass count, so a restart does not read it as never (c-g). */
	uint64_t scrub_last_pass_ns;
	/* When this device's SCRUB_OVERDUE clock began, on the wall clock (plan 28-ck3 b): set at
	 * the first open that read 0 from the root, kept in the root, never moved. Written only by
	 * the open, before any thread but the opener can see the device. */
	uint64_t scrub_since_ns;

	/* Retired weak regions, in the order they were retired. Which segments they are is also in
	 * the segment table, as a flag, because that is what the allocator asks on every allocation;
	 * these entries carry the rest -- when, why, and how many paroles it has failed -- which is
	 * asked once a month and by an operator. Persisted in the checkpoint. */
	cs_quarantine_entry *quarantine;
	uint32_t n_quarantine;
	uint32_t quarantine_cap;
	/* New retirements -- entries cs_quarantine_block appended, never ones learned from a header
	 * or a checkpoint -- per hour of the last CS_RETIRED_HOURS on the monotonic clock, the newest
	 * bucket counting hour `retired_hour_at` (iso_now_ns() / CS_RETIRED_HOUR_NS). In memory only:
	 * a restart starts the day again, and the leader's mark is what keeps a judged device out
	 * across one (plan 28h, P1m-22). Under the device lock. */
	uint32_t retired_hour[CS_RETIRED_HOURS];
	uint64_t retired_hour_at;

	/* Chunks an orphan sweep trashed rather than deleted (plan 28z-v, cs_trash.c): a dense array
	 * for the walk and the checkpoint, and `trash_ix` from id to its slot (`len` of the index
	 * entry is the slot number, `blk` the trashed record). An entry holds only while the index
	 * names its block: every change to the index of a trashed id but the collector's relocation
	 * (which moves the entry with it) drops it. `trash_gen` counts changes and `trash_saved_gen`
	 * is the one the last checkpoint holds. The collector thread walks the table a bounded
	 * piece a step from `trash_cursor` (a cycle), `trash_cycle_min` the earliest expiry the
	 * cycle has seen; `trash_next_ns` is when the next step has anything to do -- at once
	 * while a cycle is part done, else the earliest expiry -- so a quiet table costs one test. */
	cs_trash_entry64 *trash; /* the wide form on every device: a narrow one's blocks fit it */
	/* Parallel to `trash`, slot for slot and `trash_cap` long: nonzero once the scrub has
	 * reported the entry's record damaged (#547), after which the scrub passes over it. In
	 * memory only -- the checkpoint saves `trash` alone -- so a remount reports each once more. */
	uint8_t *trash_told;
	uint32_t n_trash;
	uint32_t trash_cap;
	cs_index trash_ix;
	uint64_t trash_bytes;
	uint64_t trash_gen;
	uint64_t trash_saved_gen;
	uint64_t trash_next_ns;
	uint64_t trash_ckpt_at_ns; /* monotonic: when the collector last saved the table */
	uint64_t trash_cycle_min;
	uint32_t trash_cursor;
	uint32_t trash_walk; /* entries looked at a step: CS_TRASH_WALK (a test sets fewer) */
	/* Where the leader's next CHUNK_TRASH_DUE ask starts (plan 28z-vii): its own cursor, so
	 * entries kept round after round do not starve the rest, and approximate (a dropped slot
	 * takes the last entry), which only delays a question. */
	uint32_t trash_ask_cursor;
	/* Due entries (plan 28z-vii): how many the walk's current cycle has seen, and what the device
	 * reports -- the last whole cycle's count, less what was freed since. */
	uint64_t trash_cycle_due;
	uint64_t trash_due;
	/* The restore mark (stats.trash_restored) the last checkpoint holds, and how soon after the
	 * last save a changed mark is saved: CS_TRASH_MARK_SAVE_NS (a test sets 0). */
	uint64_t trash_restored_saved;
	uint64_t trash_mark_save_ns;

	/* The retirement grid, in blocks, and the holes of the segment currently being appended to.
	 * The head's holes are cached because the append path consults them on every record; they
	 * are whatever its header was stamped with when it was opened, which is why an extent
	 * retired since then rolls the log rather than trying to take effect here. */
	uint32_t extent_blocks;
	cs_holes head_holes;

	/* Until when, on the monotonic clock, the collector passes over the segments it flagged
	 * CS_SEG_F_GC_DEFERRED after a read of one was refused (review of #213); 0 when none is.
	 * Every deferral ends at once, a read-error window after the latest. Not persisted. */
	uint64_t gc_deferred_until_ns;

	/* The collector is copying a victim out, or recording its free (#317, plan 28i): the one
	 * writer a roll lets into the last free segment. Anything else that would roll there --
	 * a tombstone, a padding record, the quarantine moving the head -- is refused, so a crash
	 * never finds the device with nothing free that the collector did not take. */
	bool collecting;
	/* The collector last found the device below its line and no segment worth collecting
	 * (#340); said once as it starts and once as it ends. `cs_stat` reports it while the
	 * device is still below its line. */
	bool gc_live_full;
	/* The last begin's scan found no victim (#340, review R6): `segtab.gen` then and when, on the
	 * monotonic clock (0: none remembered). A begin skips the scan while the generation is the
	 * same and `gc_none_recheck_ns` (CS_GC_NONE_RECHECK_NS, a test may shorten it) has not gone
	 * by. Under the device lock, written only by gc_begin. */
	uint64_t gc_none_gen;
	uint64_t gc_none_ns;
	uint64_t gc_none_recheck_ns;

	/* The collection in progress, between its holds (plan 28m), and the bounds of one hold:
	 * records walked, bytes read, and time held, the first reached ending it
	 * (`cs_open_opts`). */
	cs_gc_state gc;
	uint32_t gc_batch_records;
	uint64_t gc_batch_bytes;
	uint64_t gc_hold_ns;
	/* A test's seam in the reset gate's maintenance, called with the device lock let go, so it may
	 * put, delete and roll: `stage` 0 between the sweep's read of `seg` and its look at the slot,
	 * 1 before a release of `seg` ends. NULL but in tests, and in every build, as gc_test_between
	 * is. */
	void (*zone_test_seam)(cs_device *dev, void *user, int stage, uint64_t seg);
	void *zone_test_user;
	/* A test's seam between a batch's read and check -- after its plan hold -- and its append
	 * hold: called with the device lock let go and `gc_lock` held, so it may put, repair and
	 * delete. NULL but in tests, and in every build, as the fault wrapper is, so the release
	 * suite runs the race tests too. */
	void (*gc_test_between)(cs_device *dev, void *user);
	/* The same between a walk's scan of its headers and the plan hold that asks the index about
	 * them (#562): called with the lock let go and `gc_lock` held, after every scan. */
	void (*gc_test_scanned)(cs_device *dev, void *user);
	/* The same at the finish, called with the lock let go and `gc_lock` held, `stage` 0 before
	 * the copies' flush, 1 between the segment-free record and its flush, 2 after it and before
	 * the segment's header is voided (review of 28m, F1). */
	void (*gc_test_finish)(cs_device *dev, void *user, int stage);
	/* The same in the begin's checkpoint (#341): `stage` 0 after its payload is written and
	 * before the payload's flush, 1 after its root is written and before the root's flush.
	 * When no checkpoint can be written (gc_unroot, #423): 2 in the stale root's gap, 3 in the
	 * live root's. And 4 before the flush of the collector's intent list (gc_intent_ensure,
	 * plan 3b-4-z6a). NOTE: a hook keys on these numbers, so a new let-go takes a new one. */
	void (*gc_test_ckpt)(cs_device *dev, void *user, int stage);
	void *gc_test_user;

	/* The open's walk -- replay or the full scan -- met a chunk the index could not hold (at its
	 * `max_index_bytes`, or out of memory): the index then does not name every live chunk on
	 * the platter, so nothing is freed for the index naming nothing in it (#317, plan 28i). */
	bool index_short;

	/* The last call of cs_free_unnamed walked the index and freed nothing, and what it went by
	 * -- the index's changes, the deletes waiting, the deferrals -- was `unnamed_none_key`
	 * (review of 28i, L5): a log with nothing free and nothing to free is asked every tick, and
	 * each walk holds the device lock over every index entry. Until something there moves the
	 * answer is the same, and is given without the walk. And how many walks there have been, for
	 * the tests. */
	bool unnamed_none;
	uint64_t unnamed_none_key[CS_UNNAMED_KEY];
	uint64_t unnamed_walks;

	/* Regions that have been slow, which is a suspicion rather than a verdict. Fixed size and
	 * never persisted: re-learning a candidate costs one slow read, and a device that came up
	 * already suspecting something it has not checked would be worse than one that starts
	 * fresh. */
	cs_slow_region slow[CS_SLOW_CANDIDATES];
	uint32_t n_slow;
	uint32_t slow_probe_after;
	uint32_t slow_probe_reads;
	uint64_t quarantine_retest_ns; /* how long a retired region waits for its re-test; 0 never */

	/* Counters and thread state, none of which is persisted -- they describe this mount. */
	uint64_t scrub_bytes;
	uint64_t scrub_chunks;
	uint64_t scrub_bad_chunks;
	uint64_t scrub_rate;
	cs_scrub_opts scrub_opts;
	pthread_t scrub_tid;
	bool scrub_running;
	bool scrub_stop;

	/* The collector's thread (plan 28m): asleep until kicked, or a second has gone by. `gc_wake`
	 * guards the three flags and the options; `gc_stop` is read between two steps of a
	 * collection, without it. */
	pthread_t gc_tid;
	pthread_mutex_t gc_wake;
	pthread_cond_t gc_wake_cv;
	bool gc_running;
	bool gc_kicked;
	union { atomic_bool gc_stop; uint64_t gc_stop_word_; };
	cs_gc_opts gc_opts;

	/* Fail-stop. A write that returns EIO stops all further writes: continuing would append to
	 * a device that is not reliably storing anything, and the cluster is better served by the
	 * device being marked down so recovery starts. Reads continue, because the data already
	 * written is still worth serving. */
	bool failed;
	iso_err fail_reason;
	/* A fail-stop the probe has not judged yet (plan 28-lc1 item 3, P3-06): set by cs_fail when
	 * the first cause was neither the probe's own nor the read-error rate (whose trip reads
	 * block 0 afresh, so it is a media failure as it is given; AP47 review R7-1),
	 * cleared by the next probe that decides -- the
	 * superblock answering as this device (the media refused the write) or two probes failing
	 * running, or another drive at the path (the device is absent). Written under `lock`;
	 * read without it by cs_verdict_pending, from the home loop, so atomic, and alone in its 8-byte
	 * word (tests/check_atomic_words.py). */
	union { _Atomic bool verdict_pending; uint64_t verdict_pending_word_; };
	uint32_t read_errors;         /* OS-level read failures in the current window */
	uint32_t probe_failures_run;  /* liveness probes failed in a row (#48) */
	/* When cs_dev_still_there last read this device's own superblock back (iso_now_ns; 0
	 * never), under `lock`: an I/O error within CS_STILL_THERE_NS of it is taken as the
	 * medium's without reading block 0 again (plan 28-rcv2 j). */
	uint64_t sb_seen_ns;
	uint32_t read_errors_to_fail; /* fail-stop at this many within the window; 0 never */
	uint64_t read_error_window_ns;
	uint64_t read_error_window_start_ns;
	/* The segments a read error has counted in this window (plan 28h, W2): the fail-stop counts
	 * places, not reads, so the same weak spot met by every scrub pass is one error, not one per
	 * pass. Emptied with the window; past CS_ERROR_PLACES every error counts, as before. */
	uint64_t err_places[CS_ERROR_PLACES];
	uint32_t n_err_places;
	uint64_t slow_io_ns;          /* an operation past this is recorded; 0 never */

	/* The host filesystem under a file (#206; cs.h has the rule). `on_file` is set at open when
	 * the backend answers `room`, `keep_blocks` from CS_FEAT_COMPAT_PREALLOCATED. The rest is the
	 * last reading of the room -- a measurement's, or a host-full device's cs_host_room_short
	 * probe -- what has been appended since it, and the host-full state. */
	bool on_file;
	bool keep_blocks;
	cs_test_cut_at test_cut_at; /* debug builds: set at a writable open, read under dev->lock */
	bool host_full;
	uint64_t host_avail;
	uint64_t host_total;
	uint64_t host_grow; /* the part of the file not yet allocated, at the last reading */
	uint64_t host_written;
	uint64_t host_refused_ns; /* when the filesystem last refused a write; 0 never */
	/* A probe or a measurement of this host-full episode saw the room under `cs_host_line_out`, so
	 * the room is what holds the device full and a free's gain shows in it (#377). Cleared when
	 * host-full ends. Under the device lock. */
	bool host_short_seen;
	/* Deletes whose tombstone was refused for room, to be written once there is (cs.h,
	 * cs_host_check). Grown as needed up to CS_DELETES_KEPT_MAX. */
	cs_chunk_id *dels_kept;
	uint32_t n_dels_kept;
	uint32_t dels_kept_cap;

	/* Taken through cs_dev_lock, never pthread_mutex_lock directly, so that every wait on it is
	 * counted (`stats.lock_waits` and its neighbours, plan 17i-6b). */
	pthread_mutex_t lock;
	/* Threads asleep in cs_dev_lock right now, and how many such waits have ended with the lock:
	 * what background work reads between two of its holds to let a reader that is already
	 * waiting go first (cs_dev_lock_after_waiters). Atomic because they are read without it. */
	_Atomic uint32_t lock_waiting;
	_Atomic uint64_t lock_served;
	/* Whether a thread holds `lock` right now: set by the holder once it has the lock
	 * (cs_dev_lock, cs_dev_trylock, cs_dev_cond_wait), cleared by it in cs_dev_unlock before it
	 * lets go, so only the holder ever writes it. Read relaxed and without the lock by a client
	 * loop deciding whether its own gateway's read of this device would queue behind somebody
	 * (cs_read_would_wait, plan 28-d15-3a): whatever the holder is doing -- a read, a write, a
	 * checkpoint's or a log append's fdatasync, index work -- the read would wait for all of it.
	 * A stale value costs one read served on the other side, never a wrong answer.
	 * NOTE: that holds only while every taking, letting go and wait on `lock` goes through those
	 * helpers; one raw pthread_cond_wait left the mark wrong for a whole hold (#1032). The unit
	 * test cs_dev_lock_is_taken_and_waited_on_only_through_its_helpers holds src/ to it. */
	_Atomic bool lock_held;
	/* Reads `cs_get` served, and their bytes: counted once the digest has passed, which is after
	 * the lock is let go (plan 17i-6b), so they are atomics rather than `stats` fields -- taking
	 * the lock a second time only to count would make a reader wait out somebody else's read
	 * for a counter. `cs_stat` adds them in. */
	_Atomic uint64_t gets_served;
	_Atomic uint64_t bytes_served;
	/* Held across the whole of `cs_sync`, and `dev->lock` is not held across the flush inside
	 * it (plan 20c, 92-b). Two jobs: one flush in flight per device -- which is what group
	 * commit wants anyway -- and a single writer for the backend's own counters, since the
	 * flush may be issued from a thread that is not the one doing the puts. Always taken
	 * before `lock`, never after. */
	pthread_mutex_t flush_lock;
	/* One collector steps at a time (plan 28m): the thread, the open, `cs_tool`, a test. Held
	 * across a step's holds and the checks between them -- the batch it owns is read outside
	 * `lock` -- so it is taken before `lock`, never inside it, and never with `flush_lock`. */
	pthread_mutex_t gc_lock;

	/* One aligned scratch buffer, sized to the largest record. O_DIRECT needs block alignment
	 * and a per-call allocation on the hot path would show up in profiles. */
	uint8_t *iobuf;
	size_t iobuf_bytes;

	cs_stats stats;

	/* The defect map (plan 28x): the byte ranges this drive was seen to fail or be slow on,
	 * under `lock`. `ident` is the device as it is now; `defects_learned` the drive the map was
	 * learned on, which a writable open makes `ident` (a map from another drive is set aside)
	 * and a read-only one keeps, so the export can refuse it. `defects_dirty` until a
	 * checkpoint holds a change an export or a verdict reads (a mere hit waits for the next
	 * regular checkpoint), or a retirement whose own checkpoint failed (plan 28-rcv2 j);
	 * `defects_saved_ns` (monotonic) paces those to one a minute, or to CS_DEFECT_SAVE_DUTY
	 * times what the last one took (`defects_save_took_ns`) if longer.
	 * `defects_new` counts places first seen, or made worse, since the open, which is what the
	 * node turns into events. `defects_save_now`: a read fail-stop's map, saved at the next
	 * unlock. `defects_save_warned`: the refusal of a save was logged. */
	cs_defect_map defects;
	/* Client reads and writes, timed from the lock taken to the I/O done, for the p99 an
	 * operator reads beside the defects. Under `lock`. */
	cs_lat_hist lat_read;
	cs_lat_hist lat_write;
	/* When a chunk read last took cs_read_slow_line_ns of its bytes or longer (iso_now_ns() at
	 * its end; 0 for never). Every read through get_record marks it -- a CHUNK_GET, the other
	 * callers of cs_get and cs_get_view, the trash restore's read -- since each is the drive
	 * reading as a client's read would. What a client loop reads, without the lock, to decide whether its own gateway's read
	 * of this device goes to the device's worker (cs_read_would_wait, plan 28-d15-3a). Written
	 * under `lock` by whichever thread read, read relaxed from any thread: a stale value costs one
	 * read served on the wrong side, never a wrong answer. */
	_Atomic uint64_t read_slow_at;
	cs_dev_identity ident;
	cs_dev_identity defects_learned;
	bool defects_dirty;
	bool defects_save_now;
	bool defects_save_warned;
	uint64_t defects_saved_ns;
	uint64_t defects_save_took_ns;
	uint64_t defects_new;
	/* The fail-stop came from the read-error rate, not a write: the device still writes, and
	 * its map -- the one an operator exports -- is still checkpointed. */
	bool failed_by_reads;
	bool open_done;

	/* What the last cs_stat made under the lock said (plan 28p, #327), which cs_stat_nowait
	 * answers while the lock is held: the node's tick and heartbeat read a device through it,
	 * and must never wait out a read stuck in the drive's error recovery. NOTE: on a slow disk
	 * with reads queued the lock can stay busy for minutes, so this can be that old; the
	 * retirement figures are refreshed where they change (cs_stat_publish, #1333) and the failed
	 * bit where it is set (cs_fail, #1411). Under `stat_lock`,
	 * which is held for the copy alone, never over I/O and never while taking `lock`. */
	pthread_mutex_t stat_lock;
	cs_stats stat_last;
	cs_scrub_status scrub_status_last; /* the same, for cs_scrub_get_status_nowait */
};

/* The free segments a put goes by at the put line (`cs_segtab_reserve`): the allocator's, and --
 * once the head has rolled into one of them since the collection in progress began, whether its
 * copies rolled it or another writer's record did -- the victim, which the collection's free gives
 * back at its end (plan 28m). A collection was one hold, so no put ever saw a segment taken before
 * the victim came back; between its batches every put would, and a device just below its
 * collector's line -- where a small one sits a segment above its put line -- refused puts for the
 * length of every collection during which the head rolled ("a device the segment was placed on is
 * full", 507). Whoever rolled it, the copies still to come go into that segment, as into one they
 * took themselves. One segment however many were taken, because the victim is all a collection
 * gives back; and only at the put line: a roll is
 * still held to the allocator's own count (28i, `cs_roll_segment`), so the last free segment
 * stays the collector's -- a put that took it would leave the copies still to come only what
 * the put left of it. And the segments a checkpoint in flight gives back (`ckpt_owed`, #341): the
 * collector's begin lets the device go between its payload's allocation and the old payload's
 * release, and a put in that gap, a segment above the put line, was refused (507) where it had
 * waited out the one hold and been taken. Never both at once: a begin's flight ends before its
 * collection is active, so `gc.taken` is 0 in it. The device lock must be held. */
static inline uint64_t cs_free_for_puts(const cs_device *dev)
{
	return cs_segtab_allocatable(&dev->segtab) + (dev->gc.taken ? 1 : 0) + dev->ckpt_owed;
}

/* ------------------------------------------------------------------ shared helpers */

/* Take `dev->lock`, counting the wait when it was held (plan 17i-6b). An uncontended acquisition is
 * one trylock, as a plain lock is; a contended one adds two clock reads to a sleep. The count, the
 * total and the longest wait go into `dev->stats` -- written by the thread that now holds the lock,
 * so they need nothing more than the lock itself, and `cs_stat` reads them under it. */
void cs_dev_lock(cs_device *dev);

void cs_defect_save_failstop(cs_device *dev);

static inline void cs_dev_unlock(cs_device *dev)
{
	/* The defect map of a device the read-error rate just fail-stopped, saved before anyone else
	 * has the lock (plan 28x, after review): at the first point the device is as consistent as a
	 * checkpoint needs -- any point another thread could take the lock is -- and not inside the
	 * read that tripped it, which may be holding the device's buffer. A crash after the fail-stop
	 * still finds the extents that caused it. */
	if (__builtin_expect(dev->defects_save_now, 0))
		cs_defect_save_failstop(dev);
	atomic_store_explicit(&dev->lock_held, false, memory_order_relaxed);
	pthread_mutex_unlock(&dev->lock);
}

static inline void cs_seg_drain_readers(cs_device *dev, uint64_t seg)
{
	if (!dev->seg_readers || seg >= dev->segtab.count)
		return;
	while (atomic_load_explicit(&dev->seg_readers[seg], memory_order_acquire) > 0) {
		struct timespec ts = { 0, 50000 }; /* 50 us */
		nanosleep(&ts, NULL);
	}
}

/* `dev->lock` if nobody holds it, marked held as cs_dev_lock marks it; false, and nothing
 * changed, when somebody does. For the readers that must not wait (cs_stat_nowait and its kind),
 * so no wait is counted. Let go with cs_dev_unlock. */
static inline bool cs_dev_trylock(cs_device *dev)
{
	if (pthread_mutex_trylock(&dev->lock) != 0)
		return false;
	atomic_store_explicit(&dev->lock_held, true, memory_order_relaxed);
	return true;
}

/* pthread_cond_wait on `cv` with `dev->lock`, which the caller holds: the lock is let go for the
 * wait, so `lock_held` says so for its length -- a client read arriving meanwhile would not queue
 * behind this thread. Held again on return. */
static inline void cs_dev_cond_wait(cs_device *dev, pthread_cond_t *cv)
{
	atomic_store_explicit(&dev->lock_held, false, memory_order_relaxed);
	pthread_cond_wait(cv, &dev->lock);
	atomic_store_explicit(&dev->lock_held, true, memory_order_relaxed);
}

/* cs_dev_lock for background work taking the lock back between two of its holds (the scrubber,
 * plan 17i-6b): whoever was already asleep on the lock when it was let go has it first.
 *
 * Letting go is not enough on its own. A mutex is not fair: the thread that just unlocked it and
 * comes straight back -- the scrubber, a few microseconds of digest later -- takes it again before
 * the reader it woke has been scheduled, and on a disk where each of its holds is a seek and the
 * gap between them is the digest of a 4 KiB record, a reader can sleep through a whole step of
 * them. So it waits, briefly and without the lock, until as many waits have ended as there were
 * waiters, and then competes like anyone else. Bounded by `max_ns` -- CS_HANDOFF_MAX_NS, for the
 * scrubber -- so a waiter that cannot be served (another holder with a long hold) costs it a
 * millisecond, not a stall. True when as many waits had ended as there were waiters when it
 * looked (the waits it counts are anyone's: one that began after it looked and ended first counts
 * as well), false when it waited out its bound: which of the two ended the wait, a fact a test can
 * ask for without timing anything (#233). */
#define CS_HANDOFF_MAX_NS (1000ull * 1000ull)
bool cs_dev_lock_after_waiters(cs_device *dev, uint64_t max_ns);

/* The calling thread's own read buffer, at least `bytes` long and aligned to `align` (a power of
 * two: the device's block, which O_DIRECT needs). For the bytes that are read under the device lock
 * and verified after it is let go (plan 17i-6b): `dev->iobuf` is the device's, and the next holder
 * of the lock overwrites it. Grows to the largest record its thread has read and is freed when the
 * thread exits. Valid until the same thread's next call. */
uint8_t *cs_thread_buf(size_t bytes, size_t align);

/* Grow the scratch buffer to at least `bytes`, block-aligned. */
iso_err cs_iobuf_reserve(cs_device *dev, size_t bytes);

/* Mark the device failed and record why, in what cs_stat_nowait answers too (#1411). */
void cs_fail(cs_device *dev, iso_err reason, const char *what);

/* The zone table after a reset (`rc` its result) or a failed write at byte `off` (plan
 * 3b-4-z7a): EMPTY after a reset the drive acknowledged, re-reported otherwise. Nothing on a
 * device without a table. Caller holds dev->lock. */
void cs_zone_after_reset(cs_device *dev, uint64_t off, iso_err rc);

/* Index a chunk record met at `block` of segment `seg_no`, the older copy's accounting moved. */
void cs_apply_chunk(cs_device *dev, const cs_rec_header *h, uint64_t block, uint64_t seg_no);

/* Who asks the reset gate (cs_zreset.c), for its messages. */
typedef enum {
	CS_ZRESET_OPEN,     /* cs_open_segment, of a segment the allocator handed it */
	CS_ZRESET_COLLECT,  /* the collector, of a victim it has emptied */
	CS_ZRESET_CKPT,     /* a checkpoint, of the payload it retires */
	CS_ZRESET_SWEEP,    /* the background sweep of FREE zones that are not EMPTY */
	CS_ZRESET_RELEASE,  /* the release of a held zone in which nothing counts */
	CS_ZRESET_WHY_MAX
} cs_zreset_why;

/* The one reset of a zone on a host-managed device: ISO_ERR_BUSY for a hold (cs_zreset.c). */
iso_err cs_zone_reset(cs_device *dev, uint64_t seg, cs_zreset_why why);
/* cs_zone_reset of a freed segment the release adopted, `adopted_used` its blocks (cs_zreset.c). */
iso_err cs_zone_reset_freed(cs_device *dev, uint64_t seg, cs_zreset_why why, uint32_t adopted_used);
/* A format's reset, of a device nothing has opened: unconditional. */
iso_err cs_zone_reset_format(cs_io *io, const cs_geom *g, uint64_t seg);
/* The full scan met a header it cannot take in FREE segment `seg`: hold the zone if it holds more. */
bool cs_zone_hold_scanned(cs_device *dev, uint64_t seg, const char *what);
/* One bounded step of sweep and release, the scrub's: bytes read. Device lock not held. */
uint64_t cs_zone_maintain(cs_device *dev, uint64_t budget_bytes);
/* Every held zone that can be, now, for `cs_tool rebuild`: how many stay held. */
iso_err cs_zone_rebuild(cs_device *dev, uint64_t *held, char *err, size_t errsize);
/* Free the release's state; the scrub has stopped. */
void cs_zone_release_free(cs_device *dev);
/* Make CS_FEAT_INCOMPAT_HELD durable before a root that holds a zone (cs_reconcile.c). */
iso_err cs_held_bit_set(cs_device *dev);
/* Drop CS_FEAT_INCOMPAT_HELD once neither root slot holds a zone (cs_reconcile.c). */
iso_err cs_held_bit_clear(cs_device *dev);
void cs_zone_after_failed_write(cs_device *dev, uint64_t off);

/* How long a superblock read back as this device's answers cs_dev_still_there. */
#define CS_STILL_THERE_NS (1000ull * 1000000ull)

/* Whether the device that just refused an I/O is still at its path: one read of block 0 (plan
 * 28-rcv2 j, #1873). Caller holds dev->lock. Full contract at the definition (cs_dev.c). */
bool cs_dev_still_there(cs_device *dev);

/* A write failed with `rc`. When it is ISO_ERR_FULL -- the filesystem under a file is out of room,
 * not the disk broken (#206) -- the device turns host-full, the refusal is counted and logged once
 * for the episode, and `len` bytes from block `block` (what the write covered, 0 for nothing) are
 * released on a file that was not preallocated, giving back what a partial write took and leaving
 * the range reading as zeroes, as it did before the attempt. Returns true then, and false for any
 * other error, which the caller fail-stops on as before. The device lock must be held. */
bool cs_host_refused(cs_device *dev, iso_err rc, uint64_t block, uint64_t len, const char *what);

/* The room a file-backed device keeps on its filesystem for tombstones and the collector: one
 * segment. */
uint64_t cs_host_reserve(const cs_device *dev);

/* The room under which a measurement turns a file-backed device host-full: its reserve, or less
 * when the file has less than a reserve still to allocate. A file allocated whole (`--preallocate`,
 * or by an operator) needs no room from its filesystem for its writes on one that overwrites in
 * place, so its line is 0 and only a write the filesystem refuses turns it; a file with less left
 * to allocate than its filesystem has free cannot outgrow it (review of #206). */
uint64_t cs_host_line(const cs_device *dev);

/* Within this many reserves of the line, a put measures the filesystem again rather than trusting
 * the tick's measurement: devices sharing one take each other's room between ticks, and the reserve
 * is only kept if each sees the room as it is. */
#define CS_HOST_NEAR 4u

/* Measure the filesystem's room and move in or out of host-full on it. The device lock must be
 * held; `cs_host_check` is the locked form. */
void cs_host_measure(cs_device *dev, uint64_t now_ns);

/* The room at which a measurement takes a host-full device out again. */
uint64_t cs_host_line_out(const cs_device *dev);

/* Whether a host-full device's filesystem is still short of the room that would end host-full,
 * probed now (#377): what a bare free past its safe segments, and a collection for the host's
 * sake, go on for. True when the room cannot be measured, and until a probe or a measurement of
 * this host-full episode has seen it short -- a refusal the free space does not show (a quota, a
 * thin volume) says nothing about what a free gives back. A reading of the room, as a
 * measurement's; sets `host_short_seen`. The device lock must be held. */
bool cs_host_room_short(cs_device *dev);

/* An OS-level read failure of [off, off + bytes): counted, and at `read_errors_to_fail` of them
 * within the window the device fail-stops as it would on a write EIO. Not for digest mismatches,
 * which are bitrot, not a dying disk. The device lock must be held.
 *
 * A failure counts once per place (plan 28h, W2): not when the range is on a retired extent or in
 * a retired segment (a known weak spot read again), nor when its segment already counted in this
 * window. A range that cannot be placed (`bytes` 0), one the probe table could not take, and any
 * failure while the retirement list is full count every time. Whatever it counts, the range
 * becomes a probe candidate (W1), so the spot is retired even when no client ever reads it.
 * `took_ns` is how long the failed read took, 0 when not known. */
void cs_note_read_error(cs_device *dev, iso_err reason, const char *what, uint64_t off,
			uint64_t bytes, uint64_t took_ns);

/* Put [off, off+bytes) on the defect map for `why` (plan 28x). Observation only: nothing is
 * retired and no rate is counted. `took_ns` is how long the I/O took, 0 when untimed. The device
 * lock must be held. */
void cs_defect_note(cs_device *dev, cs_defect_reason why, uint64_t off, uint64_t bytes,
		    uint64_t took_ns);

/* Checkpoint a map that grew, at most once every CS_DEFECT_SAVE_NS -- or every CS_DEFECT_SAVE_DUTY
 * times what the last such checkpoint took, if that is longer, so a big index never spends more
 * than one part in CS_DEFECT_SAVE_DUTY of the device's time on it -- and on a device the read-error
 * rate fail-stopped too. Takes the device lock; the maintenance thread calls it each tick. */
void cs_defect_save_due(cs_device *dev, uint64_t now_ns);

/* One turn of the maintenance thread (cs_scrub.c): a scrub step bounded in bytes and time, a
 * probe, a parole, a defect save. Returns the ns to rest before the next turn: 0 after a step its
 * time bound cut short. Call without the device lock. */
uint64_t cs_scrub_tick(cs_device *dev, uint64_t elapsed_ns, uint64_t *verified);
#define CS_DEFECT_SAVE_NS (60ull * 1000000000ull)
#define CS_DEFECT_SAVE_DUTY 100u

/* The same, with the device lock held and no pacing: what the flush path and close use. */
void cs_defect_save_locked(cs_device *dev, uint64_t now_ns, bool paced);

/* Make [block, block + nblocks) a probe candidate because a read of it failed (plan 28h, W1). The
 * range is cut to its first segment and CS_UNREADABLE_EXTENTS extents; it widens a failed range
 * of its segment's that one probe can read with it, and takes a slot of its own otherwise.
 * Displaces a slow-only candidate when the table is full; returns false when every slot already
 * holds an unreadable one and none is its segment's, or the range is in the reserved area. The
 * device lock must be held. */
bool cs_note_unreadable_region(cs_device *dev, uint64_t block, uint64_t nblocks);

/* Whether any of [block, block + nblocks) is retired, as an extent or as part of a segment retired
 * whole. The device lock must be held. */
bool cs_quarantine_covers_locked(const cs_device *dev, uint64_t block, uint64_t nblocks);

/* Count one new retirement at `now_ns`, and how many there were in the CS_RETIRED_HOURS ending at
 * `now_ns` (plan 28h, P1m-22). Both age the buckets out first. The device lock must be held. */
void cs_retired_note(cs_device *dev, uint64_t now_ns);
uint32_t cs_retired_day(cs_device *dev, uint64_t now_ns);
/* Refresh what cs_stat_nowait answers after the retirements change (#1333). Device lock held. */
void cs_stat_publish(cs_device *dev);

/* Time one operation against `slow_io_ns` and count it if it was slow. `started_ns` is from
 * iso_now_ns() at the top of the call; the device lock must be held.
 *
 * `block` is where the operation was working, so a slow one can name the region it suspects; 0
 * means the caller does not know, which is the case for an operation that failed before it reached
 * the platter. Block 0 is the superblock and never a record, so it doubles as "nowhere". */
void cs_note_latency(cs_device *dev, uint64_t started_ns, uint64_t block, uint64_t bytes,
		     const char *what);

/* Record a region as slow. Called by cs_note_latency; separate so the probe path can be tested
 * without having to make a real read take a second. The device lock must be held. */
void cs_note_slow_region(cs_device *dev, uint64_t block, uint64_t took_ns);

/* Make this open's record epoch durable before its first write to the log (17i-6b-iii): the root
 * that copies the loaded one with the new epoch, or after a full scan the head's header, flushed.
 * A no-op once done, and on a device without epochs. The device lock must be held. */
iso_err cs_epoch_ready(cs_device *dev);

/* The root of cs_epoch_ready: `root_loaded` again, `ckpt_seq` one on and `epoch` this open's, into
 * the slot the live root is not in, flushed. Defined in cs_ckpt.c. */
iso_err cs_ckpt_write_epoch(cs_device *dev);

/* The random incarnation a new format's log starts at (#700). Defined in cs_dev.c. */
uint64_t cs_format_first_seg_seq(void);

/* Write a segment header and mark the segment open in the table. */
iso_err cs_open_segment(cs_device *dev, uint64_t seg_no, cs_seg_type type, uint64_t *seg_seq_out);
void cs_zone_appending(cs_device *dev);
void cs_zone_left(cs_device *dev);

/* Move the head of the log to a fresh segment, leaving a SEGCLOSE behind so replay can follow the
 * chain. `need_blocks` is what the next record requires, so a segment too small to hold it is
 * refused rather than rolled into. Called by the append path when a record does not fit, and by
 * the quarantine when the region being retired is the one being appended to.
 *
 * The device lock must be held. */
iso_err cs_roll_segment(cs_device *dev, uint64_t need_blocks);
void cs_open_ahead(cs_device *dev);
void cs_drop_ahead(cs_device *dev);

/* A counted flush begins (plan 3b z0); caller holds dev->lock. Returns its generation. */
static inline uint64_t cs_flush_begin(cs_device *dev)
{
	dev->flush_inflight++;
	return ++dev->flush_gen;
}

/*
 * cs_flush_end
 *		A counted flush answered `rc`; caller holds dev->lock again.
 *
 * Raises `flush_ok_gen` to `flush_gen` when this was the last counted flush in flight and no
 * counted flush has failed on a device not failed (the overlap rule at the fields). A failed one
 * sets `flush_broken` for good: the caller fail-stops the device in this same hold, as every
 * failed counted flush does, and the flag makes the rule hold whatever that caller does.
 * Wakes cs_sync's wait on `flush_cv` either way.
 */
static inline void cs_flush_end(cs_device *dev, uint64_t gen, iso_err rc)
{
	(void)gen;
	dev->flush_inflight--;
	if (rc != ISO_OK)
		dev->flush_broken = true;
	/* `!failed` is defence in depth (z0 review F4): every reader of `flush_ok_gen` -- cs_sync,
	 * the roll -- refuses a failed device before it asks. */
	if (dev->flush_inflight == 0 && !dev->flush_broken && !dev->failed)
		dev->flush_ok_gen = dev->flush_gen;
	pthread_cond_broadcast(&dev->flush_cv);
}

/* Roll the head into the FREE segment `seg_no` (tests only; see cs_log.c). Lock held. */
iso_err cs_roll_segment_to(cs_device *dev, uint64_t seg_no);

/* ------------------------------------------------------------------ trash (cs_trash.c, plan 28z-v) */

/* The collector's share of the trash a step: at most CS_TRASH_WALK entries looked at -- a week of
 * sweeps can trash millions, and the walk holds the device lock -- and at most CS_TRASH_STEPS
 * steps a wake while a cycle is part done (64 Ki entries a second). It frees nothing (plan
 * 28z-vii): it drops entries the index disagrees with and counts the due ones, and a cycle that
 * found some due starts the next no sooner than CS_TRASH_RECOUNT_NS. A changed table is saved at
 * most this often: an entry added since the last save is lost by a crash, which leaves its chunk
 * live, so the window costs a re-sweep, never a chunk. */
#define CS_TRASH_WALK 4096u
#define CS_TRASH_STEPS 16u
#define CS_TRASH_RECOUNT_NS (60ull * 1000000000ull)
#define CS_TRASH_SAVE_NS (3600ull * 1000000000ull)
/* A changed restore mark is saved sooner: it is what holds the expiry across a restart, and a
 * read that restores hundreds of chunks still costs one checkpoint. */
#define CS_TRASH_MARK_SAVE_NS (60ull * 1000000000ull)

/* The trash (cs_trash.c, which holds each function's contract). */
void cs_trash_init(cs_device *dev);
void cs_trash_free(cs_device *dev);
void cs_trash_clear(cs_device *dev); /* every entry dropped (a full scan) */
void cs_trash_mark_restore(cs_device *dev); /* a restore: hold the rest */
void cs_trash_forget(cs_device *dev, const cs_chunk_id *id); /* the record is changing */
void cs_trash_moved(cs_device *dev, const cs_chunk_id *id, uint64_t old_blk, uint64_t new_blk);
bool cs_trash_has(const cs_device *dev, const cs_chunk_id *id, uint64_t blk);
bool cs_trash_told(const cs_device *dev, const cs_chunk_id *id, uint64_t blk); /* #547 */
void cs_trash_note_told(cs_device *dev, const cs_chunk_id *id, uint64_t blk);
uint32_t cs_trash_save(const cs_device *dev, void *out, uint32_t max); /* checkpoint tail */
void cs_trash_load(cs_device *dev, const cs_trash_entry64 *e); /* from a checkpoint */
void cs_trash_prune(cs_device *dev); /* after replay */
size_t cs_trash_add_locked(cs_device *dev, const cs_chunk_id *ids, const uint64_t *blocks,
			   size_t n, uint64_t now_ns, uint64_t grace_ns, size_t *moved);
void cs_trash_walk_locked(cs_device *dev, uint64_t now_ns);
size_t cs_trash_ask_locked(cs_device *dev, uint64_t now_ns, cs_trash_due_entry *out, size_t max);
bool cs_trash_is_due(const cs_device *dev, const cs_chunk_id *id, uint64_t blk, uint64_t now_ns);

/* ------------------------------------------------------------------ quarantine (cs_quarantine.c) */

/* Take a checkpointed entry into the in-memory list and flag its segment. Used only by the
 * checkpoint loader; everything else goes through the public API. Invalid entries are refused. */
void cs_quarantine_load(cs_device *dev, const cs_quarantine_entry *e);

/* Copy the list into a buffer for the checkpoint payload; returns how many were written. */
uint32_t cs_quarantine_save(const cs_device *dev, void *out, uint32_t max);

/* Drop every entry, for the rebuild path that has no checkpoint to load them from. */
void cs_quarantine_clear(cs_device *dev);

/* The retired extents of one segment, as the walks step over them. Built from the in-memory list,
 * which is what a segment header is stamped from when it is opened. Returns false when the segment
 * has more holes than a header can name, which retires the segment whole instead. */
bool cs_quarantine_holes(const cs_device *dev, uint64_t seg_no, cs_holes *out);

/* The same, read back from a segment header: what replay and the rebuild scan use, so a walk steps
 * over exactly the holes the writer stepped over -- even with no checkpoint to load. */
void cs_holes_from_header(cs_holes *out, const cs_seg_header *h, const cs_geom *g, uint64_t seg_no);

/* The same, read from the segment's own header on the device: one block read, for a walk over a
 * closed segment -- the collector's and the scrub's (#213) -- which must step over exactly the
 * extents its writer stepped over. Not `cs_quarantine_holes`: an extent retired after the segment
 * was opened is on that list and not in the header, and records do lie there. False, with no
 * holes, when the header cannot be read, does not validate, or is of another incarnation than
 * `seg_seq`; such a walk stops at the first hole, and the collector's index sweep answers for what
 * it did not reach. Uses `dev->iobuf`; the device lock must be held. */
bool cs_seg_holes_read(cs_device *dev, uint64_t seg_no, uint64_t seg_seq, cs_holes *out);
/* The validating half of cs_seg_holes_read, over a segment's first block somebody has already read
 * -- the scrub, which reads it with the device lock let go (plan 28p). */
bool cs_seg_holes_parse(const cs_device *dev, uint64_t seg_no, uint64_t seg_seq, const void *blk,
			cs_holes *out);

/* Take a segment header's holes into the in-memory list, for a rebuild that has no checkpoint.
 * Entries learned this way carry the segment header's word for when and why, which is nothing --
 * so they are dated now and marked as found by a scan. */
void cs_quarantine_learn(cs_device *dev, const cs_seg_header *h, uint64_t seg_no);

/* Stamp a segment header with the retired extents inside it. */
void cs_quarantine_stamp(const cs_device *dev, uint64_t seg_no, cs_seg_header *h);

/* Blocks retired on this device, which is what capacity and the health thresholds count. */
uint64_t cs_quarantine_blocks(const cs_device *dev);

/* Append one record. `payload` may be NULL when `payload_len` is 0. The header's wseq and seg_seq
 * are filled in here; everything else comes from `hdr`. On return `*block` holds where it went.
 *
 * Rolls to a new segment, writing a SEGCLOSE first, when the record does not fit. Returns
 * ISO_ERR_FULL when there is no segment to roll into.
 */
iso_err cs_log_append(cs_device *dev, cs_rec_header *hdr, const void *payload,
		      uint32_t payload_len, uint64_t *block);
/* cs_log_append, with `tail_len` bytes of `tail` written into the record's padding right after
 * the payload (a sub-block table, plan 2055 mf13); they must fit it. */
iso_err cs_log_append_tail(cs_device *dev, cs_rec_header *hdr, const void *payload,
			   uint32_t payload_len, const void *tail, size_t tail_len,
			   uint64_t *block);
/* Zero-copy variant: `frame` is block-size aligned, `frame + CS_REC_HDR_SIZE` already holds
 * `payload_len` bytes, and `frame` has at least `cs_rec_blocks(payload_len, bs) * bs` bytes. */
iso_err cs_log_append_framed(cs_device *dev, cs_rec_header *hdr, uint8_t *frame,
			     uint32_t payload_len, uint64_t *block);

/* Put one record of this open's epoch in the log unless one is there (plan 3b-9, #1132). */
iso_err cs_log_mark_epoch(cs_device *dev);

/* Read and validate the record header at `block`. */
iso_err cs_parse_rec_header(cs_device *dev, uint64_t block, const void *blockbuf,
			    cs_rec_header *out, uint64_t expect_seg_seq);
iso_err cs_read_rec_header(cs_device *dev, uint64_t block, cs_rec_header *out,
			   uint64_t expect_seg_seq);

/* Replay the log from the checkpoint's head position, rebuilding the index and the segment table.
 * Stops at the first gap in the write sequence: everything after it was never durable. */
iso_err cs_replay(cs_device *dev, char *err, size_t errsize);

/* The bytes replay reads at a time, from the record it is at (plan 3b-4-z8-a): 4 MiB. A variable
 * so a test can make records straddle a small window; rounded down to whole blocks, at least one. */
extern size_t cs_replay_window_bytes;

/* Scan every segment on the device, ignoring the checkpoint (contract at the definition). */
iso_err cs_rebuild(cs_device *dev, char *err, size_t errsize);

/* Load the newer valid checkpoint root and the state it points at. Returns ISO_ERR_NOTFOUND when
 * neither root is usable, which sends the caller to cs_rebuild. */
iso_err cs_ckpt_load(cs_device *dev, char *err, size_t errsize);

/* On a device past CS_MAX_TOTAL_BLOCKS, after cs_ckpt_load: drop the entries an older build wrapped
 * past 2^32 blocks; returns how many (#422). */
uint64_t cs_ckpt_drop_wrapped(cs_device *dev);

/* Open the log's head in a fresh segment when the device has none, as a rebuild leaves it; nothing
 * when it has one. ISO_ERR_FULL when no segment is free or the filesystem refused the header (the
 * device is then host-full, #206) -- and, but for the collector, when one segment or none is free:
 * the last is the collector's (#317, plan 28i), as it is to a roll (cs_roll_segment). The device
 * lock must be held. */
iso_err cs_open_head(cs_device *dev);

/* The same for the open's own head, which may take the last free segment: the open then collects
 * one before anything is served (#317, plan 28i). */
iso_err cs_open_head_at_open(cs_device *dev);

/* After replay, on a host-managed device: the head against its zone's write pointer -- go on, go
 * on in a fresh EMPTY zone behind a bridge root, or refuse (cs_reconcile.c, plan 3b-4-z6a). */
iso_err cs_reconcile_head(cs_device *dev);
/* The collector's intent list (cs_gc_intent.c, plan 3b-4-z6a, #1281). */
void cs_gc_intent_load(cs_device *dev);
bool cs_gc_intent_listed(const cs_device *dev, uint64_t seg, uint64_t seg_seq);
iso_err cs_gc_intent_write(cs_device *dev, uint64_t seg, uint64_t seg_seq);
void cs_gc_intent_pin(cs_device *dev, uint64_t seg, uint64_t seg_seq);
void cs_gc_intent_retire(cs_device *dev);
void cs_gc_intent_check(cs_device *dev);

/* cs_zonebad.c: what is read of a host-managed zone, and the zones the drive gave up on. */
uint64_t cs_zone_read_end(cs_device *dev, uint64_t seg_no);
bool cs_zone_nothing_to_read(cs_device *dev, uint64_t seg_no);
bool cs_zone_has_pointer(cs_device *dev, uint64_t seg_no);
void cs_zones_bad_open(cs_device *dev);
bool cs_zone_gave_up(cs_device *dev, uint64_t seg_no);
bool cs_zone_read_failed(cs_device *dev, uint64_t off);
void cs_zone_write_failed(cs_device *dev, uint64_t off);
bool cs_zone_reports_take(cs_device *dev, cs_zone_report *out);
/* Drop CS_FEAT_INCOMPAT_BRIDGE once neither root slot holds a bridge (cs_reconcile.c). */
iso_err cs_bridge_bit_clear(cs_device *dev);

/* Write a checkpoint: payload into fresh CKPT segments, then the root slot flip. One that replaces
 * a checkpoint of as many segments may be written out of the reserve, since it gives them back; one
 * that replaces none must leave the reserve (cs_ckpt.c says why). */
iso_err cs_ckpt_write(cs_device *dev);

/* The same, for the collector (#214, plan 26s): one that replaces none must leave a segment beyond
 * the reserve, so it never refuses a put -- and one that replaces as many is counted free for puts
 * while it is in flight (`ckpt_owed`, #341). A checkpoint that would need more segments than one
 * may take is refused (ISO_ERR_TOOBIG) before anything is written, whoever asks (P1-01).
 * Entered and left with `dev->lock` held; while the collector's checkpoint is in flight it waits
 * on `ckpt_cv`, which lets the lock go and takes it back, so a caller must not rely on state it
 * read under the lock before the call (#341, review R9). */
iso_err cs_ckpt_write_ex(cs_device *dev, bool for_gc);

/* The free segments a checkpoint of `need` segments needs when the live one holds `have`, with the
 * device's `reserve` (cs_segtab_reserve); and whether one of the index as it stands is too big to
 * write (P1-01). */
uint64_t cs_ckpt_room_needed(uint64_t need, uint64_t have, uint64_t reserve, bool for_gc);
bool cs_ckpt_too_big_now(const cs_device *dev);
/* Whether a full checkpoint could be written after `spend` more free segments are taken. */
bool cs_ckpt_room_for(const cs_device *dev, uint64_t spend);

/* How long cs_free_unnamed frees: while nothing is free (HEAD, #317), while the collector would run
 * (LINE, `cs_segtab_should_gc`), or while the filesystem holding the device is full (HOST, #374):
 * every segment older than all that stay, and past those only while a fresh probe of the room says
 * it is short of ending host-full (#377, cs_host_room_short). UNROOT is HOST on a device that may
 * still be on replay (#375): the walk runs there too, and the checkpoint is given up only when it
 * found something to free. */
typedef enum {
	CS_UNNAMED_HEAD = 0,
	CS_UNNAMED_LINE = 1,
	CS_UNNAMED_HOST = 2,
	CS_UNNAMED_UNROOT = 3,
} cs_unnamed_want;

/* A checkpoint in three holds (#341). `cs_ckpt_prepare` writes the payload and fixes every field of
 * the root -- the head, the write and segment sequences, the counts: the state the payload is of --
 * and sets `ckpt_inflight`; `cs_ckpt_root_write` writes the root once the payload's flush is made
 * (`frc` its result); `cs_ckpt_land` moves the device onto the new checkpoint once the root's flush
 * is made. The caller may let the device go between them: what is written meanwhile is in the log
 * past the root's head, and replay reapplies it. A step that fails ends the flight -- the payload's
 * segments back, the old checkpoint standing -- and a failed flush fail-stops the device; the one
 * error after the root has landed is the land's bridge-bit clear (see cs_ckpt_land). With
 * `for_gc` the open's epoch is made durable first, so that no write in a gap writes a root. */
typedef struct {
	cs_ckpt_root root;
	uint64_t *segs; /* the payload's, in payload order; owned until the land or the give-back */
	uint64_t n_segs;
	uint64_t since; /* `bytes_since_ckpt` at the prepare: what the root covers */
	/* The trash as the prepare saw it (plan 28z-v): `trash_gen` is the table's generation then,
	 * `trash_whole` whether every entry fitted the payload, `restored` the restore mark the root
	 * carries. The land records them as what is durable, so a trash that changed in a gap is
	 * still owed to the next checkpoint. */
	uint64_t trash_gen;
	uint64_t restored;
	bool trash_whole;
	/* Taken by cs_ckpt_write_after_read_fail: a device the read-error rate fail-stopped may still
	 * write this one (plan 28x), and the root's write must not refuse it. */
	bool after_read_fail;
	/* `defects_dirty` as the prepare found it, which it cleared: put back if the flight fails. */
	bool defects_were_dirty;
} cs_ckpt_flight;
iso_err cs_ckpt_prepare(cs_device *dev, bool for_gc, cs_ckpt_flight *f);
iso_err cs_ckpt_root_write(cs_device *dev, cs_ckpt_flight *f, iso_err frc);
iso_err cs_ckpt_land(cs_device *dev, cs_ckpt_flight *f, iso_err frc);

/* The same on a device the read-error rate fail-stopped (plan 28x), which every other checkpoint
 * refuses: its writes never failed, and its defect map is the one an operator exports. */
iso_err cs_ckpt_write_after_read_fail(cs_device *dev);

/* Free, without copying anything, the data segments the index names no chunk in -- or, with `kept`,
 * none but chunks whose delete waits for room to write its tombstone -- oldest first (#317, plan
 * 28i), for as long as `want` says. Each goes as a collected victim goes -- its header zeroed, its blocks discarded -- and
 * with `kept` the chunks it held leave the index with their kept deletes, done. Never the head,
 * nor a segment the collector holds or has deferred (#213), nor anything once the open's walk met
 * a chunk the index could not hold (`index_short`). Only off replay: with no checkpoint the next
 * open scans, and a segment-free record, which needs a head, would serve no replay. With
 * CS_UNNAMED_UNROOT a device on replay is walked too, and taken off it (both roots zeroed, flushed)
 * only when the walk found a segment to free (#375); a root write refused, or a flush failed (the
 * device then fail-stopped), frees nothing. Every free follows one flush (#376).
 * Returns how many it freed. The device lock must be held, or the device not yet shared. */
uint64_t cs_free_unnamed(cs_device *dev, bool kept, cs_unnamed_want want);

/* Whether a call of cs_free_unnamed could free something its last empty walk did not find: false
 * only while nothing it went by has moved since a walk that freed nothing (`unnamed_none`). */
bool cs_unnamed_may_free(const cs_device *dev);

/* Take the device off replay (#214): zero both checkpoint roots and flush, so the next open scans
 * every segment (cs_rebuild) rather than replaying a walk the collector is about to break, and give
 * the payload's segments back. What a scan costs is a slower mount and deleted chunks that may come
 * back until orphan collection -- never a live one. For the collector when no checkpoint can be
 * written and no older segment is worth collecting; the next checkpoint -- a flush's every 4 GiB, a
 * close's -- puts the device back on replay. */
iso_err cs_ckpt_invalidate(cs_device *dev);
/* The same, saying `why` (#374: a full filesystem refused a collection's writes). */
iso_err cs_ckpt_invalidate_for(cs_device *dev, const char *why);
/* The same in three holds (#341), for the collector, which lets the device go for each flush
 * between them: cs_ckpt_unroot_write (the epoch, then the stale root zero; sets `ckpt_inflight`),
 * a flush, cs_ckpt_unroot_live (the live root zero), a flush, cs_ckpt_unroot_land (off replay, the
 * payload given back). The flush between the two roots is what keeps a power cut from leaving the
 * stale root alone (#423). Each says at its definition what its failures leave. The device lock
 * must be held for each. */
iso_err cs_ckpt_unroot_write(cs_device *dev);
iso_err cs_ckpt_unroot_live(cs_device *dev, iso_err frc);
iso_err cs_ckpt_unroot_land(cs_device *dev, iso_err frc, const char *why);
/* After a full scan that replaced a checkpoint whose payload failed (#553): both roots zero,
 * the older first, each flushed, before the open writes or frees anything. */
iso_err cs_ckpt_clear_unloaded(cs_device *dev);

/* The collector's part of a device's setup and teardown (plan 28m), in cs_gc.c: its locks made, and
 * its thread stopped, its collection dropped and its locks gone. A collection dropped half way
 * leaves copies the index names and a victim still holding what was not copied -- what a crash
 * between two batches leaves, which loses nothing. */
void cs_gc_init(cs_device *dev);
void cs_gc_fini(cs_device *dev);

#endif /* ISO_CHUNKSTORE_CS_INTERNAL_H */

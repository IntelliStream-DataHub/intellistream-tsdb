/* SPDX-License-Identifier: AGPL-3.0-only */
/* The chunkstore: one block device, holding chunks addressed by 16-byte ids.
 *
 * This is the whole storage-node data path. Above it sits the binary protocol handler that turns
 * CHUNK_PUT and CHUNK_GET into these calls; below it is nothing but the device.
 *
 * The model is an append-only log of large segments (plan section 3). A put appends a record and
 * updates an in-memory index; a delete appends a tombstone; space comes back when garbage
 * collection evacuates a segment's surviving records and frees the whole thing. There is no
 * allocator and no in-place update, so every write is sequential and the device's own
 * read-modify-write behaviour is never triggered.
 *
 * Durability is explicit. cs_put() makes a chunk *visible* -- a later cs_get() returns it -- but
 * not yet durable. cs_sync() makes every put issued before it durable, and returns the write
 * sequence that is now safe. That split is what allows group commit: a storage node handling
 * twenty concurrent shard writes issues twenty puts and one fsync, rather than twenty of each.
 * A caller that acknowledges a client before calling cs_sync() has promised something the device
 * has not.
 *
 * Integrity is not optional. Every record carries the blake3 of its payload, cs_get() verifies it
 * before returning, and a mismatch is reported as ISO_ERR_CORRUPT rather than passed upward as
 * data. That is the bottom layer of the three described in section 9a.
 *
 * Thread safety: every function takes the device's lock. Concurrent puts and gets are safe; the
 * lock is held across the IO, which is why the production path drives this from a worker's own
 * io_uring rather than blocking a shared thread. It is not held across a read's digest: `cs_get`
 * and the scrub hash what they read after letting go of it (plan 17i-6b), and `cs_stat` reports
 * how long callers have waited for it.
 */
#ifndef ISO_CHUNKSTORE_CS_H
#define ISO_CHUNKSTORE_CS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "chunkstore/cs_defect.h"
#include "chunkstore/cs_format.h"
#include "chunkstore/cs_io.h"
#include "codec/compress.h"
#include "common/uuid.h"
#include "crypto/hash.h"

typedef struct cs_device cs_device;

/* ------------------------------------------------------------------ formatting */

typedef struct {
	iso_uuid cluster_uuid;
	iso_uuid node_uuid;
	iso_uuid dev_uuid;      /* nil to generate one */

	/* 0 means "ask the device": cs_io_probe reports its physical sector and the block size
	 * follows from that, so an operator never has to supply it (plan section 0a). */
	uint32_t block_size;

	uint64_t segment_bytes; /* 0 selects CS_DEFAULT_SEGMENT_BYTES */
	uint32_t max_chunk_bytes; /* 0 selects a segment-derived default */

	/* Refuse a layout whose largest chunk (the max_chunk_bytes it would record) is smaller than
	 * this; 0 asks for no floor. The operator's formatter sets the largest shard a pool can
	 * make, so a device is never cut into segments too small to hold what a pool will write
	 * to it; the fixtures that cut small segments to fill a device fast leave it 0. */
	uint32_t min_chunk_bytes;
	const char *label;

	/* Refuse to format a device that already holds a formatted chunkstore. Overwriting one by
	 * accident destroys every chunk on it, so it takes an explicit decision. */
	bool force;

	/* Asked under `force` before a superblock of this same cluster (`cluster_uuid`) is erased:
	 * isod asks the metadata leader whether the map still counts the device (plan 28h, 4086,
	 * P1-26). Its refusal is the format's, with `err` its words. NULL means there is nobody to
	 * ask -- cs_tool and the unit tests -- and `force` alone decides. */
	iso_err (*ask)(void *arg, const cs_superblock *sb, char *err, size_t errsize);
	void *ask_arg;

	/* A file only: allocate all of it before formatting, refusing with the sizes when its
	 * filesystem cannot hold it, and record CS_FEAT_COMPAT_PREALLOCATED (#206). Refused on a
	 * block device, which has nothing to allocate. */
	bool preallocate;

	/* Hold a record's block number in 64 bits (CS_FEAT_INCOMPAT_INDEX64, plan #422-b), so the
	 * device may have up to CS_MAX_TOTAL_BLOCKS_INDEX64 blocks rather than CS_MAX_TOTAL_BLOCKS.
	 * Only a caller that knows every build which may open the device reads it sets this: the
	 * builds before it refuse the device. */
	bool index64;

	/* Hold block numbers in 64 bits only where 32 do not reach: the device is formatted with
	 * index64 when its blocks at the chosen block size pass CS_MAX_TOTAL_BLOCKS, and narrow
	 * otherwise, so a device a build before could read is still formatted the way it reads
	 * (plan #422-b). `isod device init` sets it when the cluster has index64 on. */
	bool index64_past_index;

	/* Appended, after a space, to the refusal of a device past CS_MAX_TOTAL_BLOCKS formatted
	 * without index64, so the caller can name the fixes only it knows of (borrowed for the
	 * call; NULL adds nothing). */
	const char *past_index_hint;

	/* NOTE: tests only. Format past CS_MAX_TOTAL_BLOCKS as builds before #422 did, which is the
	 * only way to make the device an older build left behind; such a device opens read-only.
	 * Nothing outside tests/ sets it. */
	bool past_index_for_tests;
	/* The device's path, for the refusals a format makes over what the device already holds
	 * (#408, #409): they name it and the exact override. NULL says "this device". cs_format
	 * sets it from its own argument. */
	const char *path;

	/* Make every refusal a format would make and write nothing: `isod device init` asks this
	 * of every device before it formats the first, so one wrong path leaves all untouched. */
	bool check_only;
} cs_format_opts;

void cs_format_opts_defaults(cs_format_opts *o);

/* The smallest segment, in bytes, whose largest chunk is at least `chunk_bytes` at `block_size`
 * (the segment's payload less the record header and the close reserve). What the refusal of
 * `min_chunk_bytes` names as the way out. */
uint64_t cs_segment_bytes_for_chunk(uint32_t chunk_bytes, uint32_t block_size);

/*
 * cs_format
 *	  Format the device at `path`.
 *
 *	  It is opened once, read-write (a block device exclusively, so one that is mounted, in a
 *	  volume or served by an isod is refused with EBUSY's reason), and everything decided is read
 *	  through that descriptor.  Refused with ISO_ERR_EXISTS, and nothing written, unless
 *	  `opts->force`: a superblock of this product, or a foreign signature in the first or last MiB
 *	  (cs_sig_find).  Under `force`, a superblock of this cluster is put to `opts->ask` first.
 *	  `err` receives an operator-readable reason, naming the fix, on failure.
 */
iso_err cs_format(const char *path, const cs_format_opts *opts, char *err, size_t errsize);

/* Format a device that is already open, borrowing `io`. Exists so that a wrapper -- the zoned
 * simulator, fault injection -- can be formatted through, which is how the host-managed paths are
 * tested on a machine with no shingled drive in it. `opts->block_size` must be set. */
iso_err cs_format_io(cs_io *io, const cs_format_opts *opts, char *err, size_t errsize);

/* Refuse a host-managed geometry this build cannot run on: zones below their size, an active-zone
 * limit (cs_dev.c; the format and the open both ask). */
iso_err cs_zoned_geometry_check(const cs_io *io, char *err, size_t errsize);

/* What is on a device, without opening it: for `isoctl device ls` and for refusing to reformat
 * something in use. */
typedef struct {
	bool formatted;
	cs_superblock sb;       /* valid only when `formatted` */
	/* With `formatted`: `sb` is the backup copy, block 0 having failed (#595); an open
	 * would take the same copy. */
	bool sb_from_backup;
	/* With `formatted`: a checkpoint root validates in one of its two slots. A format writes root
	 * A before block 0's superblock, which it writes last (#595), so a superblock with no
	 * root is a device that lost both roots, which only an open's full scan reads -- or one an
	 * older build was formatting, which wrote the superblock first (review of #322, plan 28o). */
	bool rooted;
	uint64_t device_size;
	uint32_t physical_sector;
	uint32_t logical_sector;
	bool is_block_device;
	bool rotational;
} cs_probe_info;

iso_err cs_probe(const char *path, cs_probe_info *out, char *err, size_t errsize);

/* Turn record epochs on for a device formatted before them (17i-6b-iii, #223): set
 * CS_FEAT_INCOMPAT_EPOCH in its superblock -- the backup copy first, flushed, then block 0,
 * flushed -- so its next writable open takes one and every one after another. Nothing else on the
 * device is touched. Run with the device closed (its node stopped); after it, a build before 17i-6b-iii
 * refuses to open the device. `*changed` is false for a device that had them already, which is
 * not an error. */
iso_err cs_upgrade(const char *path, bool *changed, char *err, size_t errsize);

/* The same through an open backend, as cs_format_io is. */
iso_err cs_upgrade_io(cs_io *io, bool *changed, char *err, size_t errsize);

/* ------------------------------------------------------------------ open and close */

/* Which IO backend to use. The interface is the same either way; what differs is the per-operation
 * cost, which bench_chunkstore measures rather than assumes (plan section 13a). */
typedef enum {
	CS_IO_SYNC = 0, /* pread and pwrite */
	CS_IO_URING,    /* a ring, with the file and a bounce buffer registered */
} cs_io_backend;

typedef struct {
	bool read_only;
	/* NOTE: tests only. Open a device of more blocks than the index can name read-write, as
	 * builds before #422 did, to write what such a build wrote; nothing else sets it. */
	bool past_index_writable_for_tests;
	bool direct;             /* O_DIRECT asked for; a host-managed drive is direct regardless */
	cs_io_backend backend;
	iso_uuid cluster_uuid;   /* nil skips the check; otherwise a foreign device is refused */
	uint64_t max_index_bytes; /* 0 for unbounded; see section 3 on index memory */

	/* OS-level read failures (EIO, a short read inside the device: not digest mismatches,
	 * which are bitrot and counted apart) after which the device fail-stops as it does on a
	 * write EIO.
	 *
	 * A *rate*, not a total: `read_errors_to_fail` of them within `read_error_window_ns`. A
	 * disk that returns one bad sector a month for three years has done nothing wrong -- the
	 * reference disk for this project has a thousand recovered read errors over 2.9 PB and is
	 * in perfect health -- and a lifetime count would eventually condemn it for that. Errors
	 * arriving faster than a window is a disk that is going, which is what ZFS's fault
	 * management engine calls a soft error rate and judges the same way. 0 never fail-stops. */
	uint32_t read_errors_to_fail; /* default 8 */
	uint64_t read_error_window_ns; /* default 10 minutes */

	/* A single chunk read or write slower than this is counted (`slow_ios`). Not a verdict on
	 * the drive: a weak sector the firmware has to retry is slow and common, and a disk with a
	 * few of them serves the rest of its platter for years. It is a pointer at a *region* worth
	 * retiring, which is what the quarantine does with it, and a number an operator should see
	 * rising. 0 disables. */
	uint64_t slow_io_ns; /* default 1s */

	/* How much is retired when a region turns out to be weak. A power-of-two multiple of the
	 * block size; 0 selects 128 KiB. Recorded in every segment header this device opens, so
	 * changing it does not change the meaning of what is already retired. */
	uint64_t extent_bytes;

	/* How a suspicion becomes a verdict. A region that has been slow `slow_probe_after` times
	 * is re-read `slow_probe_reads` times when the maintenance thread gets to it; over
	 * `slow_io_ns` on a majority of those is weak media, anything less was a busy queue.
	 *
	 * One slow operation is a queue, not a sector, which is why the first default is 2. A
	 * majority rather than any-one is what stops a single unlucky probe retiring an extent.
	 * `slow_probe_after` 0 turns probing off and leaves the counters. */
	uint32_t slow_probe_after; /* default 2 */
	uint32_t slow_probe_reads; /* default 5 */

	/* How long a retired region waits before it is re-tested. Drives move weak sectors to
	 * spares on their own, and once one has, the region is backed by good media and is fine
	 * again -- nothing above the drive can see that happen, so the only way to find out is to
	 * ask. A month is long enough that the asking costs nothing and short enough that capacity
	 * comes back while it still matters. Nanoseconds rather than days so a test can set a
	 * millisecond; 0 turns parole off, which means a retirement is permanent. */
	uint64_t quarantine_retest_ns; /* default 30 days */

	/* Skip replaying the log after the checkpoint. Only for tools that want to inspect the
	 * checkpointed state exactly as it was. */
	bool no_replay;

	/* The bounds of one of the collector's holds of the device lock (plan 28m, #290): it ends
	 * at the first of this many records walked, this many bytes of records read, or this long
	 * held, at a record boundary. 0 for each selects 64 records, 1 MiB and 10 ms -- on a disk
	 * a hold is a few seeks, and a request on the device waits for at most one. Tests set them
	 * low to put a boundary where they want one. */
	uint32_t gc_batch_records;
	uint64_t gc_batch_bytes;
	uint64_t gc_hold_ns;
} cs_open_opts;

void cs_open_opts_defaults(cs_open_opts *o);

iso_err cs_open(const char *path, const cs_open_opts *opts, cs_device **out, char *err,
		size_t errsize);

/* Open a device through an already-open backend, taking ownership of `io`: cs_close closes it.
 * The counterpart to cs_format_io, and the way the zoned paths are reached from a test. */
iso_err cs_open_io(cs_io *io, const cs_open_opts *opts, cs_device **out, char *err,
		   size_t errsize);

/* Flushes, writes a final checkpoint, and releases everything. A flush that fails writes no
 * checkpoint -- one would claim what the flush did not make durable -- and fail-stops the device
 * (#438, minor 65). Returns ISO_OK when the device closed healthy, else the reason it is failed:
 * the flush's error, a checkpoint write error (which fails the device), or the reason of a device
 * that had already failed before the close -- a caller that reported that failure when it
 * happened tells the two apart with cs_failed() before the close. A checkpoint refused without
 * failing the device (no room, too big, no memory) is deferred to the next open's replay and is
 * not an error. Everything is released whatever is returned. */
iso_err cs_close(cs_device *dev);

/* Releases the device without writing anything -- no flush, no checkpoint: what a killed process
 * leaves. The daemon calls it for one thing: a device it opened and then refused as one it already
 * holds under another path, whose close would write a checkpoint under the live handle's records
 * (review of #322, plan 28o). Tests use it to stop a device at an arbitrary point and reopen it,
 * the only way to reach the replay and rebuild paths, as cs_close always checkpoints first. */
void cs_abandon(cs_device *dev);

/* ------------------------------------------------------------------ chunk operations */

/* Store a chunk.
 *
 * `hash` is the blake3 of the bytes being stored, which the caller has usually already computed;
 * passing NULL makes the store compute it.
 *
 * Idempotent on content: putting an id that is already present with the *same* hash succeeds
 * without writing anything, which makes a retried CHUNK_PUT free. Putting the same id with a
 * different hash returns ISO_ERR_EXISTS rather than overwriting, because chunk ids are content
 * addresses in all but name and two different payloads under one id means something upstream is
 * broken.
 *
 * Returns ISO_ERR_FULL when only the GC reserve remains, ISO_ERR_TOOBIG past max_chunk_bytes,
 * and ISO_ERR_CORRUPT, writing nothing, when the payload is over one sub-block and does not hash
 * to `hash` -- proven by building its table (plan mf13) or, where the record's padding cannot hold
 * one, by a plain hash (#709): the bytes were damaged on their way here or the digest is
 * wrong, and a record written from them would fail every whole read. cs_repair refuses the same
 * way. A payload of one sub-block or less is not hashed, and is stored as sent.
 *
 * `*wseq`, when not NULL and the put succeeds, is the write sequence of the record that holds the
 * chunk -- the one this put appended, or for a duplicate the one already there. It is the number a
 * caller tracking durability waits for `cs_sync` to reach. It is answered here, under the lock the
 * put took, because asking `cs_stat` afterwards names whatever the device wrote last, which with a
 * second writer on the device is somebody else's record (plan 17i-0).
 */
iso_err cs_put(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
	       const iso_hash *hash, iso_compress_codec codec, int level, uint32_t ulen,
	       uint64_t *wseq);

/* Store a chunk over one that is already there and known to be wrong (plan section 9a, step 5d).
 *
 * Repair is not a put. A put is idempotent on content, and rot in a payload leaves the record's
 * header valid and still naming the hash the chunk was written with -- so putting the correct
 * bytes back matches that hash, counts a duplicate, and writes nothing, leaving the damage in
 * place and reporting success. This always appends a fresh record and re-points the index,
 * whatever is there: the caller has read the old copy, found it bad, and reconstructed the bytes
 * from parity or a mirror. The old record becomes dead space the GC reclaims.
 *
 * Only the recovery worker should call this. Anything else that means "write this chunk" wants
 * cs_put, whose conflict check is what catches a broken writer. `*wseq` is the new record's, as
 * for cs_put.
 */
iso_err cs_repair(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
		  const iso_hash *hash, iso_compress_codec codec, int level, uint32_t ulen,
		  uint64_t *wseq);

/* Like cs_repair (uncompressed), preserving the full record BLAKE3 digest in the record header
 * for GC/scrub/replay, but skipping the second BLAKE3 pass that builds a sub-block table for
 * callers (such as tsdb) that read ranges via cs_read_range_direct() with their own checksums. */
iso_err cs_repair_nosubtab(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
			   const iso_hash *hash, uint64_t *wseq);

/* Zero-copy framed variant of cs_repair_nosubtab: `frame` is block-size aligned,
 * `frame + CS_REC_HDR_SIZE` already holds `len` bytes of payload, and `frame` has at least
 * `((CS_REC_HDR_SIZE + len + bs - 1) & ~(bs - 1))` bytes. Writes directly via O_DIRECT with zero
 * payload memcpy. */
iso_err cs_repair_nosubtab_framed(cs_device *dev, const cs_chunk_id *id, uint8_t *frame,
				  uint32_t len, const iso_hash *hash, uint64_t *wseq);

/* A small system record (at most CS_SYSTEM_MAX bytes) of the embedding program -- a fence, a name, a disk's
 * metadata -- written like cs_repair but past the two refusals a put meets (the host file system's line and the
 * put line, the free-segment reserve), as a tombstone passes them: such a record is what lets a full store go on
 * freeing space (a fence raised before a delete), and the few bytes of it are bounded by CS_SYSTEM_MAX. It still
 * keeps the last segment for the collector (cs_log_append): FULL then only when the device has none left. */
#define CS_SYSTEM_MAX 4096u
iso_err cs_repair_system(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len, uint64_t *wseq);

/* A record of up to max_chunk_bytes of the embedding program's own bookkeeping that a store holds for its restart (a
 * part of its catalog, 72 bytes a chunk): written like cs_repair but past the put line only, so that a store that has
 * reached the line (the one with the most chunks) still saves it at a clean close. The host file system's refusal
 * stands, and the last segment stays the collector's (cs_log_append): FULL when the device has none left. */
iso_err cs_repair_catalog(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len, uint64_t *wseq);

/* Read a chunk into `buf`, verifying its digest before returning.
 *
 * `*len` is the buffer size on entry and the chunk length on return. ISO_ERR_RANGE means the
 * buffer was too small, and `*len` then holds the size required. ISO_ERR_CORRUPT means the record
 * is damaged: the caller treats the shard as an erasure and reports it (section 9a).
 *
 * The device lock is held for the index lookup and the read only; the digest and the copy into
 * `buf` run after it is let go, on bytes read into the calling thread's own buffer (plan 17i-6b).
 * The read is the moment the answer is taken at: a delete, a collection or a repair that comes
 * after it does not change the bytes already read, and a digest mismatch is always rot in the
 * record the index named at that moment, never a race with one of them.
 */
iso_err cs_get(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len);

/* Size and metadata of a chunk without reading its payload. */
typedef struct {
	uint32_t len;
	uint32_t ulen;
	uint8_t codec;
	int8_t level;
	iso_hash hash;
	uint64_t written_ns;
	uint64_t block;
	uint64_t wseq; /* the record's write sequence: durable once cs_sync has reached it */
	bool trashed;  /* an orphan sweep trashed it (plan 28z-v); a read says so, a stat too */
	bool retable;  /* a ranged read found the payload right and its sub-block table not: the
			* caller passes `block` to cs_retable once it has answered (plan mf13) */
} cs_chunk_info;
/* As `cs_get`, and also hands back what the record's header said -- which it has just read and
 * validated anyway. A caller that wants both (the storage server answering a CHUNK_GET wants the
 * payload and the codec, length and digest to describe it) would otherwise call `cs_stat_chunk`
 * first and pay a second read of the same block for the same header. `info` may be NULL, and on
 * ISO_ERR_RANGE `*len` carries the size needed, exactly as `cs_get` does. When the device refused
 * the read (ISO_ERR_IO), `info->block` says where the record lies and the rest of it is zero. */
iso_err cs_get_info(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len,
		    cs_chunk_info *info);

/* As `cs_get_info`, without the BLAKE3 of the payload: for a reader that checks what it is given
 * end to end and has said so (a CHUNK_GET with ISO_CHUNK_GET_F_READER_VERIFIES, PLAN 17i-6a (b)).
 * Everything else is as `cs_get_info` -- the read under the lock, the header validated (its own
 * crc), its id and length cross-checked against the index -- so a record the index does not name,
 * or whose header is damaged, is still ISO_ERR_CORRUPT. What it does not find is rot in the
 * payload: those bytes come back as they lie, and `info->hash` is the digest the record was
 * written with, which is what binds them to the chunk the caller asked for. A caller that cannot
 * check the bytes itself must not use this. */
iso_err cs_get_info_unverified(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len,
			       cs_chunk_info *info);

/* As `cs_get_info` (`verify`) or `cs_get_info_unverified`, with the payload left where it was read
 * rather than copied into a buffer of the caller's (plan 17i-6a (e)): on ISO_OK `*payload` points at
 * `info->len` bytes in the calling thread's own read buffer, valid until that thread next reads a
 * record from any device -- a caller copies what it keeps before then, and once, into wherever it
 * is going (the storage server: into the frame that answers a CHUNK_GET). Nothing else differs:
 * the same read under the lock, the same checks, the same errors, and no ISO_ERR_RANGE, since no
 * buffer of the caller's has to hold it. `info` is required: it is where the length is. */
iso_err cs_get_view(cs_device *dev, const cs_chunk_id *id, bool verify, const uint8_t **payload,
		    cs_chunk_info *info);

/* Payload bytes [off, off + len) of a chunk, verified, reading only the blocks they need when the
 * record carries a sub-block table (plan 2055 mf13); the whole record otherwise. `*view` points at
 * byte `off`; ISO_ERR_RANGE (with `info->len`) for a range past the payload. The contract is at
 * the definition in cs_dev.c. */
iso_err cs_get_range_view(cs_device *dev, const cs_chunk_id *id, uint32_t off, uint32_t len,
			  const uint8_t **view, cs_chunk_info *info);

/* Lock-free concurrent range read into caller-supplied `dst` for callers that verify end-to-end
 * payload integrity themselves (such as tsdb's chunk_ftr / per-cell xxh64 / granule CRC32C).
 * Holds dev->lock only for the in-memory index lookup and segment reader pin, then issues a single
 * aligned pread for [off, off + len) without serializing concurrent readers or re-reading header
 * and footer blocks. */
iso_err cs_read_range_direct(cs_device *dev, const cs_chunk_id *id, uint32_t off, uint32_t len,
			     void *dst, cs_chunk_info *info);

/* Zero-copy variant of cs_read_range_direct: points `*view_out` directly into this thread's
 * aligned scratch buffer (valid until the thread's next chunkstore read). */
iso_err cs_read_range_view_direct(cs_device *dev, const cs_chunk_id *id, uint32_t off,
				  uint32_t len, const uint8_t **view_out, cs_chunk_info *info);

/* Rewrite the record a ranged read found with a bad sub-block table (`info->retable`), if the
 * index still names `block` and no sweep trashed it. Contract at the definition in cs_dev.c. */
iso_err cs_retable(cs_device *dev, const cs_chunk_id *id, uint64_t block);

iso_err cs_stat_chunk(cs_device *dev, const cs_chunk_id *id, cs_chunk_info *out);

bool cs_exists(cs_device *dev, const cs_chunk_id *id);

/* Delete. Returns ISO_ERR_NOTFOUND when absent, which is not an error to most callers: a delete
 * replayed after the chunk is already gone is the normal case. */
iso_err cs_delete(cs_device *dev, const cs_chunk_id *id);

/* Delete many, batched into as few tombstone records as the block size allows. Returns the number
 * actually removed in `*removed`; ids that were already absent are skipped silently. */
iso_err cs_delete_batch(cs_device *dev, const cs_chunk_id *ids, size_t n, size_t *removed);

/* The chunk store's wall clock: what a record's `written_ns` and a trash entry's `trashed_ns` are
 * stamped with, and what a trash entry's due time is read on (plan 28z-vii addendum). */
uint64_t cs_clock_ns(void);

/* **Debug builds only** (a release build ignores it): every device in this process reads its clock
 * `ns` behind the system's from now on -- a storage node whose clock is behind the metadata
 * leader's, which is how tier 2's `ISO_TEST_CS_CLOCK_BEHIND_MS` (storage/server.h) puts one there.
 * Only the chunk store's clock moves: the node's heartbeats, its metadata role and its gateway
 * still read the system's. */
void cs_test_set_clock_behind(uint64_t ns);
/* Format at incarnation 1, as builds before #700's fix did (debug builds only). */
void cs_test_set_legacy_first_seg_seq(bool on);

/* The trash (plan 28z-v): an orphan sweep's delete, delayed. A trashed chunk stays where it is --
 * indexed, readable, its space used -- until `grace_ns` has gone by on this node's wall clock, and
 * the collector thread then deletes it as cs_delete would. Each id is trashed only while the
 * index still names `blocks[i]`, the record the sweep's listing saw: a copy written since (a
 * rebuild's or a repair's, #343) is the chunk, not the orphan, and is counted in `*moved`.
 * Already trashed, or absent: neither counted. The table is in memory and in the next checkpoint;
 * a crash before one leaves the chunks it held live, never deleted. */
iso_err cs_trash(cs_device *dev, const cs_chunk_id *ids, const uint64_t *blocks, size_t n,
		 uint64_t grace_ns, size_t *trashed, size_t *moved);

/* Whether `id` is trashed now. */
bool cs_trashed(cs_device *dev, const cs_chunk_id *id);

/* `id` was trashed and something has read it, so a manifest names it and the sweep was wrong:
 * rewrite it as a new record (the bytes as they lie, codec and digest kept) and make that durable,
 * which ends its entry for good -- a restore that only dropped the entry would come back from the
 * checkpoint after a crash and expire. `*was` says whether it was trashed. A rewrite that fails (a
 * full device) drops the entry and writes a checkpoint without it instead; ISO_OK only once one of
 * the two is durable. */
iso_err cs_trash_restore(cs_device *dev, const cs_chunk_id *id, bool *was);

/* Every entry dropped, and answered only once a checkpoint without them is durable -- twice, so
 * the other root slot no longer holds them either. `*dropped` counts them. A device that cannot
 * write one answers why, and the table is saved again by the collector thread. */
iso_err cs_untrash(cs_device *dev, size_t *dropped);

/* One trash step (the collector thread's, each wake): look at a bounded piece of the table,
 * drop the entries whose block is no longer the index's and count those whose time is up at
 * `now_ns` (wall clock) -- the device's `trash_due` -- and save a changed table at most every
 * `save_every_ns` (a changed restore mark at most every minute). It deletes nothing: since plan
 * 28z-vii a due entry is freed only by the metadata leader's confirmation (cs_trash_decide).
 * Nothing is counted while the restore mark is set. `*again` (may be NULL) says whether another
 * step at `now_ns` has more to do. */
iso_err cs_trash_step(cs_device *dev, uint64_t now_ns, uint64_t save_every_ns, bool *again);

/* One due trash entry as cs_trash_due lists it (plan 28z-vii): the record it was trashed at,
 * which a confirmation must name, its payload length and when it was trashed (this node's wall
 * clock -- later than the write, so a judge that takes it for the write time errs young). */
typedef struct {
	cs_chunk_id id;
	uint64_t blk;
	uint32_t len;
	uint64_t trashed_ns;
} cs_trash_due_entry;

/* Up to `max` entries whose grace is over at `now_ns` (wall clock), into `out`, `*n` how many:
 * the questions the metadata leader answers before any of them is freed (plan 28z-vii). A
 * bounded walk that goes on where the last ask stopped, so entries the leader keeps round after
 * round do not fill every answer. Lists only entries the index still names at their block, and
 * changes nothing. Nothing while the restore mark is set (`*held`, which may be NULL, says so):
 * a sweep proven wrong frees nothing more until `cs_untrash`. ISO_ERR_PERM on a read-only
 * device, the fail reason on a failed one. */
iso_err cs_trash_due(cs_device *dev, uint64_t now_ns, cs_trash_due_entry *out, size_t max,
		     size_t *n, bool *held);

/* What the metadata leader decided for a due entry (plan 28z-vii). */
typedef enum {
	CS_TRASH_KEEP = 0,    /* not proven an orphan: ask again later */
	CS_TRASH_FREE = 1,    /* both witnesses say orphan */
	CS_TRASH_RESTORE = 2, /* a witness says live: the sweep was wrong */
} cs_trash_verdict_kind;

typedef struct {
	cs_chunk_id id;
	uint64_t blk;    /* the block cs_trash_due listed */
	uint8_t verdict; /* cs_trash_verdict_kind */
} cs_trash_verdict;

/* Apply the leader's verdicts. Every RESTORE first, as cs_trash_restore (rewritten and durable,
 * and the restore mark set, which holds the rest of the device's trash -- this call's FREEs
 * too). Then, under one hold of the device lock, a FREE deletes its chunk only while all of
 * these hold: the index names `blk` for the id, its entry is at that block, the entry is due by
 * `now_ns` (the caller passes this node's own clock, never the leader's), and no restore mark is
 * set. So a repeated, stale or deposed leader's confirmation frees nothing it should not. A
 * delete the filesystem has no room for waits like any (cs_host_check). `*freed` and
 * `*restored` (either may be NULL) count what was done; KEEP does nothing. Returns the first
 * restore's error, else the device's refusal of the deletes. */
iso_err cs_trash_decide(cs_device *dev, uint64_t now_ns, const cs_trash_verdict *v, size_t n,
			size_t *freed, size_t *restored);

/* Make every put issued before this call durable. Returns the write sequence now on the platter:
 * everything at or below it will survive a power loss.
 *
 * Three things a caller has to know (plan 20c, 92-b):
 *
 * - **A put that lands while this is running is not covered by it.** What the flush will cover is
 *   read before it starts, so a concurrent put has to wait for the *next* call. Acknowledging a
 *   client on this call's word when its put arrived mid-flush would promise what the device was
 *   never asked to keep.
 * - **The device's lock is not held across the flush**, so puts to the same device proceed while
 *   it runs. Held, every put would wait out every flush -- on the loop, once flushes are regular.
 * - **One flush is in flight per device**: a second caller waits for the first to finish rather
 *   than issuing another. This may therefore be called from a thread other than the one doing
 *   the puts, which is what lets the storage service group-commit without blocking its loop. */
iso_err cs_sync(cs_device *dev, uint64_t *durable_wseq);
/* Group-commit variant: returns immediately if `target_wseq` (> 0) is already covered by
 * `dev->durable_wseq` (no redundant flush), otherwise flushes and waits like cs_sync(). */
iso_err cs_sync_to(cs_device *dev, uint64_t target_wseq, uint64_t *durable_wseq);

/* ------------------------------------------------------------------ iteration
 *
 * Walks the live chunks. Used by GC to find what a segment still holds, and by `T_LIST` during
 * orphan collection. The callback must not call back into the device.
 */
typedef bool (*cs_iter_fn)(void *user, const cs_chunk_id *id, const cs_chunk_info *info);

/* Returns the number of chunks visited. A callback returning false stops the walk. */
uint64_t cs_iterate(cs_device *dev, cs_iter_fn fn, void *user);
/* The same walk from the index alone: `info` carries `len` and `block` only (cs_iterate reads each record's header
 * for the rest, a random read per chunk). */
uint64_t cs_iterate_index(cs_device *dev, cs_iter_fn fn, void *user);

/* ------------------------------------------------------------------ resumable listing
 *
 * What `cs_iterate` cannot do: hand out one page and be asked for the next one later, from another
 * process, after a leader failover. Orphan collection (plan section 9, step 5e) walks a whole
 * device in pages and must resume, so the walk is by *physical* order -- segments, and the records
 * inside them -- with an absolute block number as the cursor.
 *
 * Physical order also answers the question the index cannot. The record header carries
 * `written_ns`, and the age of a chunk is the whole of the orphan decision: a chunk with no
 * manifest that was written a minute ago is a PUT in flight, and the same chunk a day later is
 * garbage. The metadata service has no way to tell those apart; the disk does.
 *
 * Only records the index still points at are listed. An append-only log keeps the superseded copy
 * of a repaired or evacuated chunk until its segment is collected, and that dead record carries
 * the same id as the live one -- listing it would have a caller delete an id whose live copy is
 * elsewhere on this very device.
 */
typedef struct {
	cs_chunk_id id;
	uint64_t block;
	uint64_t written_ns;
	uint32_t len;
} cs_list_entry;

/* Fill at most `max` entries with the live chunks at or after `after_block` (0 for the beginning).
 * `*n` receives how many were written and `*next_block` where to continue; `*more` is false once
 * the walk has reached the end of the device. */
iso_err cs_list(cs_device *dev, uint64_t after_block, cs_list_entry *out, unsigned max,
		unsigned *n, uint64_t *next_block, bool *more);

/* ------------------------------------------------------------------ maintenance */

/* Write a checkpoint so the next mount replays less of the log. Happens automatically every
 * `ckpt_interval_bytes` and at close; this forces one. */
iso_err cs_checkpoint(cs_device *dev);

/* Collect one segment: evacuate its live records and free it. Returns ISO_ERR_NOTFOUND when
 * nothing is worth collecting. `*freed_bytes` receives the space reclaimed.
 *
 * Frees only a segment it has emptied (#213): a live record its walk did not reach is found through
 * the index, and one a read would not serve is dropped as damaged (`gc_damaged`). Returns
 * ISO_ERR_CORRUPT, freeing nothing, when the victim's live count is still above zero after that:
 * the segment is kept, logged, counted in `gc_held_segments`, and not chosen again on this mount,
 * so the next call collects another. A read the disk refuses returns its error, the segment
 * kept and passed over until the read-error window has gone by.
 *
 * With nothing free and off replay (#317, plan 28i), a segment the index names no live chunk in --
 * or none but chunks whose delete is waiting for room -- is freed first without a copy, those
 * chunks and their deletes with it; a device that has no head as well has nowhere to copy to, and
 * returns ISO_ERR_FULL having read nothing. */
iso_err cs_gc_run(cs_device *dev, uint64_t *freed_bytes);

/* True when free segments have fallen below the trigger and GC should run -- or when the device is
 * host-full and holds a segment worth collecting for its filesystem (#206). */
bool cs_gc_needed(cs_device *dev);

/* One bounded piece of a collection (plan 28m, #290): the collection in progress taken one batch
 * further, or one begun when none is. `cs_gc_run` is these steps to the end.
 *
 * A collection used to hold the device lock for a whole victim segment -- every record's header
 * read, every live one read, hashed and copied -- and the node ran it on its home loop. A step holds
 * it for a batch: the records it walks and reads are bounded by `gc_batch_records`,
 * `gc_batch_bytes` and `gc_hold_ns` (cs_open_opts), their headers and digests are checked with the
 * lock let go, and the lock is taken back, after whoever was waiting for it, to copy them. A
 * record is copied only if the index still names that chunk at that block: a put, a repair or a
 * delete that moved it meanwhile wins, and it is passed over (`gc_raced`). Copies are ordinary
 * appends and the victim is freed only after a flush covers them all, so a crash between two steps
 * loses nothing, as one inside the old single hold did not.
 *
 * `*done` is true when this step ended the collection -- the victim freed (ISO_OK, `*freed_bytes`
 * what came back), a bare free of a device with nothing free (28i), or any error `cs_gc_run`
 * returns; false when there is more to do (ISO_OK). One collector steps at a time: a second waits. */
iso_err cs_gc_step(cs_device *dev, bool *done, uint64_t *freed_bytes);

/* What a collector thread says after each collection it ends: `rc` and `freed_bytes` as
 * `cs_gc_run` would have returned them. On the collector's thread, without the device lock: it
 * must not call back into the device. */
typedef void (*cs_gc_done_fn)(void *user, iso_err rc, uint64_t freed_bytes);

typedef struct {
	cs_gc_done_fn on_done;
	void *user;
	/* How long it sleeps unkicked before it asks the device whether it needs it; 0 for a second.
	 * The storage server kicks it every tick, so this only matters to a collector nobody kicks. */
	uint64_t idle_ns;
	/* What `top -H` calls the thread (at most 15 characters); empty leaves the starter's. The
	 * storage server says `isod-gc<N>`. */
	char thread_name[16];
} cs_gc_opts;

/* The device's collector on a thread of its own (plan 28m, #290), so that no loop waits out a
 * collection: asleep until kicked (`cs_gc_kick`) or `idle_ns` has gone by, it then collects one
 * segment if the device needs it (`cs_gc_needed`), step by step -- and another at once when it was
 * kicked again meanwhile. ISO_ERR_BUSY if one runs already; ISO_ERR_INTERNAL, errno saying why,
 * if the thread could not be made. `cs_gc_stop` ends it between two steps and joins it; a
 * collection it leaves half done -- which loses nothing -- is taken up by the next step anyone
 * takes, or dropped at close. cs_close and cs_abandon stop it too. */
iso_err cs_gc_start(cs_device *dev, const cs_gc_opts *opts);
void cs_gc_stop(cs_device *dev);
void cs_gc_kick(cs_device *dev);
/* cs_gc_needed when the device lock is free at once; false, to be asked again, when it is held
 * (plan 28p): the tick's question, which must not wait on a device. A fail-stopped device needs
 * no collection: it takes no writes. */
bool cs_gc_needed_nowait(cs_device *dev);

/* ------------------------------------------------------------------ the host filesystem (#206)
 *
 * A device that is a file takes its host's space as it fills, and a full filesystem is not a broken
 * disk. A write the filesystem refuses (ENOSPC, EDQUOT: ISO_ERR_FULL) leaves the device up and
 * **host-full**: new chunks are refused with ISO_ERR_FULL without a write, reads are served, and
 * tombstones and the collector go on writing into the **host reserve** -- the filesystem's last
 * segment of room, which the device keeps for them by turning host-full when a measurement finds
 * less than that free. A device whose filesystem has two reserves free again, and has refused
 * nothing for CS_HOST_RETRY_NS, takes new chunks again. A flush that fails still fail-stops: the
 * bytes it covered may be gone. A file allocated whole needs no room for its writes, and only a
 * refused write turns it (cs_host_line, review of #206).
 *
 * **A delete refused for room is kept, not lost** (review of #206). When a delete's tombstone
 * cannot be written -- the filesystem under a file has no room left, not even the reserve another
 * writer took, or the device has no segment left but the collector's last one (#317) -- `cs_delete`
 * answers ISO_ERR_FULL and the device
 * keeps the id, in memory, to write once there is room: the metadata service sends a delete once
 * and does not wait for its answer, so without this the chunk would stay until the orphan sweep, a
 * day later. A put of the same id cancels a kept delete, as it would have followed it. At most
 * CS_DELETES_KEPT_MAX are kept per device, and none survives a restart: past either, the orphan
 * sweep is what removes the chunk.
 *
 * Measure the filesystem's room now and move in or out of host-full on it; then write the
 * tombstones of the deletes kept, when there is room for them. The storage tick calls this for
 * every device; a block device has no filesystem and is never measured full. */
void cs_host_check(cs_device *dev);

/* cs_host_check when the device lock is free at once, and true; nothing, and false, when it is held
 * -- the next tick measures it (plan 28p). The tick's form: a node's tick must never wait on one of
 * its devices. */
bool cs_host_check_nowait(cs_device *dev);

#define CS_DELETES_KEPT_MAX 8192u

/* How long after the filesystem last refused a write a measurement may take a device out of
 * host-full: a refusal `statvfs` cannot see (EDQUOT, a thin volume) would otherwise cost a write a
 * tick. */
#define CS_HOST_RETRY_NS (5ull * 1000000000ull)

/* ------------------------------------------------------------------ quarantine
 *
 * Retiring a weak region instead of a disk (plan section 3).
 *
 * A sector the firmware has to retry several times is slow, is common, and sits on drives that
 * serve the rest of their platter for years. Condemning the disk for it would rebuild terabytes
 * across the network to avoid a few kilobytes. So the region is retired instead: nothing is placed
 * there again, anything live in it leaves by the ordinary collection path, and the data moves a few
 * centimetres rather than between machines.
 *
 * The region is a 128 KiB extent (`cs_open_opts.extent_bytes`). Wide enough to cover a small defect
 * cluster with margin, and small enough that a disk collecting a few dozen weak sectors a year --
 * an ordinary, healthy disk -- loses nothing that matters.
 *
 * Where it is written down is the segment header, which is what lets a walk step over it: both the
 * chain replay follows and the full rebuild scan read that header already. So the list survives a
 * remount, travels with the disk, and is re-learned from the platter even when both checkpoint
 * roots are gone. It is also in the checkpoint, which is what makes it durable the moment it is
 * decided rather than when the segment is next opened.
 */

typedef enum {
	CS_QUARANTINE_SLOW = 1,     /* still slow after a rewrite: the media is weak, not busy */
	CS_QUARANTINE_IO_ERROR = 2, /* the region could not be read or written at all */
	CS_QUARANTINE_REASON_MAX = 3,
} cs_quarantine_reason;

/* Retire the extent containing `block`.
 *
 * Takes a block rather than an extent because every caller has one: a slow operation, a read that
 * failed, a scrub that could not verify. Which extent that is, is this layer's business.
 *
 * Idempotent -- retiring an extent already retired changes nothing and succeeds -- and safe to call
 * on the segment currently being appended to, whose header was stamped before the extent was
 * suspect: the log rolls to a fresh segment, and the abandoned tail comes back at the next
 * collection. A checkpoint is written before returning, so the decision is durable rather than
 * waiting on the next one; when that checkpoint fails, the minute's defect save writes it again
 * until one lands (plan 28-rcv2 j).
 *
 * Returns ISO_ERR_IO, retiring nothing, for CS_QUARANTINE_IO_ERROR on a device that no longer
 * reads its own superblock (cs_dev_still_there): a drive missing from its path, now fail-stopped
 * as absent, whose refusals say nothing of its medium (#1873).
 *
 * Returns ISO_ERR_FULL past CS_MAX_QUARANTINE extents, which is a disk to replace: the refusal is
 * counted (`quarantine_refused`), and its node reports the device DOWN for it (plan 28h, P1m-22). A
 * new entry is counted in the day's retirements (`retired_day`); one already retired is not.
 */
iso_err cs_quarantine_block(cs_device *dev, uint64_t block, cs_quarantine_reason why);

/* Zero the day's retirements and the refused count -- the figures a node judges shedding by --
 * while the cluster's verdict holds the device (plan 28h, 4098). The retirement list is kept. */
void cs_shedding_restart(cs_device *dev);

/* Return an extent to service, because a re-probe found it healthy -- the drive reallocated the
 * weak sector to a spare, and the LBA is now backed by good media. `first_block` is the extent's,
 * as `cs_quarantine_list` reports it. ISO_ERR_NOTFOUND if it was not retired. */
iso_err cs_quarantine_release(cs_device *dev, uint64_t first_block);

/* Record that an extent failed parole: another strike, and the clock restarts. */
iso_err cs_quarantine_strike(cs_device *dev, uint64_t first_block);

typedef struct {
	uint64_t first_block;   /* the extent, and where to aim a probe */
	uint64_t blocks;
	uint64_t bytes;         /* capacity retired with it */
	uint64_t seg_no;        /* the segment it falls in */
	uint64_t worst_block;   /* the block whose slowness retired it */
	uint64_t since_ns;
	uint64_t probed_ns;     /* 0 when parole has never run */
	uint32_t strikes;
	uint8_t reason;         /* cs_quarantine_reason */
	bool settled;           /* the segment's header names it, so nothing live can be on it */
} cs_quarantine_info;

/* The regions on this device, newest last. Returns how many were written to `out`. */
size_t cs_quarantine_list(cs_device *dev, cs_quarantine_info *out, size_t max);
size_t cs_quarantine_count(cs_device *dev);

/* True when this block's region is retired, which is what a caller asks before probing it. */
bool cs_quarantined(cs_device *dev, uint64_t block);

/* ------------------------------------------------------------------ the defect map (plan 28x)
 *
 * What the drive was seen to get wrong, for the operator and for the export: see cs_defect.h. */
typedef struct {
	uint32_t sector;         /* the map's granularity */
	uint32_t n;              /* extents, healed ones included */
	uint64_t coalesced;
	cs_dev_identity learned; /* the drive the map was learned on */
	cs_dev_identity now;     /* the device as it was opened */
} cs_defects_info;

/* The map's head, and up to `max` of its extents into `out` (sorted by offset). Returns how many
 * were written. Either pointer may be NULL. */
size_t cs_defects_get(cs_device *dev, cs_defects_info *info, cs_defect_entry *out, size_t max);

/* The map and the retired regions as one export document (cs_defect.h), naming the device
 * `device`. The arrays are allocated into `doc` and freed by cs_defects_doc_free. With `nowait`
 * and the device lock held -- a read stuck in a drive's error recovery -- nothing is taken and
 * ISO_ERR_BUSY is returned: the node's home loop must not wait on a drive (plan 28p). */
iso_err cs_defects_doc(cs_device *dev, const char *device, bool nowait, cs_defect_doc *doc);
void cs_defects_doc_free(cs_defect_doc *doc);

/* ------------------------------------------------------------------ suspicion
 *
 * A slow operation is not a verdict. Regions that have been slow are recorded here, and the
 * maintenance thread re-reads them when it gets to them; only a region that is still slow when
 * nothing else is happening to the disk is retired.
 *
 * The table is small, fixed, and not persisted. A candidate is a suspicion, and re-learning one
 * costs a single slow read -- whereas writing suspicions to the platter would mean a device that
 * comes up already believing something it has not checked.
 */
#define CS_SLOW_CANDIDATES 32u

typedef struct {
	uint64_t seg_no;
	uint64_t block;      /* the worst block seen in the region: what a probe re-reads */
	uint64_t slow_ops;   /* operations over slow_io_ns that landed here */
	uint64_t worst_ns;
	uint64_t first_ns;   /* monotonic, so an operator can see a rate rather than a total */
	uint64_t last_ns;
	/* A read here failed outright (plan 28h, W1): the blocks it covered, which the probe re-reads
	 * an extent at a time with nothing else waiting, retiring every extent that fails again. An
	 * EIO is evidence by itself, so such a candidate is due at once, however few slow operations
	 * it has. 0 blocks: slow only. */
	uint64_t bad_block;
	uint32_t bad_blocks;
} cs_slow_region;

size_t cs_slow_regions(cs_device *dev, cs_slow_region *out, size_t max);

/* Re-read up to `max_regions` candidates that have been slow often enough to be worth testing, and
 * retire the ones that are still slow with nothing else going on.
 *
 * Bounded and synchronous, like cs_scrub_step: the maintenance thread calls it on the same timer,
 * and a test calls it directly rather than waiting on a thread. `*retired` receives how many
 * regions the probe condemned, which is normally zero.
 */
iso_err cs_probe_step(cs_device *dev, unsigned max_regions, unsigned *retired);

/* ------------------------------------------------------------------ parole
 *
 * A retirement that is never revisited is a slow leak of capacity. Drives move weak sectors to
 * spares by themselves -- the reference disk's 36 reassigned sectors are exactly that -- and once
 * one has, the region is backed by good media again. Nothing above the drive can see it happen, so
 * the only way to find out is to go and ask.
 *
 * Re-test up to `max_regions` retired regions that are due (contract at the definition,
 * cs_quarantine.c).
 */
iso_err cs_parole_step(cs_device *dev, unsigned max_regions, unsigned *released);

/* ------------------------------------------------------------------ scrub
 *
 * Bitrot is silent: a drive returns the block it has, and only a checksum notices that the block
 * is not the one that was written. Scrub is what finds that before a reader does -- it walks the
 * device continuously, verifying every chunk against the digest stored beside it, and reports
 * what it finds so recovery can rebuild the shard from parity (plan section 9a).
 *
 * It is rate limited because it competes with client IO for the same spindle, and its cursor is
 * persisted in the checkpoint so a restart resumes rather than starting the pass again -- on a
 * 4 TB device at 32 MiB/s a full pass takes a day and a half, and losing that progress on every
 * restart would mean never completing one.
 */

/* Called for each chunk that fails verification. `why` is ISO_ERR_CORRUPT for a digest mismatch
 * or ISO_ERR_IO when the block could not be read at all.
 *
 * Invoked on the scrubbing thread without the device lock (plan 17i-6b), but between two of the
 * scrubber's own holds of it: it must not call back into the device, and should return quickly;
 * the real implementation queues a CHUNK_BAD report and returns. */
typedef void (*cs_scrub_bad_fn)(void *user, const cs_chunk_id *id, uint64_t block, iso_err why);

typedef struct {
	uint64_t rate_bytes_per_sec; /* 0 means unlimited; the default is 32 MiB/s */
	/* The longest one cs_scrub_step runs, in ns: it starts no read past it (#519), and digests
	 * what the window it read already holds.
	 * 0, the default, bounds a step by its bytes alone; the background thread then bounds it
	 * at two ticks (400 ms), so a disk whose reads take seconds still gives the probe that
	 * shares the thread its turn, and runs the next step at once after one the bound cut. */
	uint64_t step_max_ns;
	cs_scrub_bad_fn on_bad;
	void *user;
	/* How many more reports `on_bad` can take now, or NULL for no limit. Asked before the reports
	 * of a bad zone, which can be far more than a queue holds and arrive all at once (cs_zonebad.c);
	 * what does not fit waits for the next step. On the scrubbing thread, as `on_bad` is. */
	unsigned (*bad_room)(void *user);
	/* What `top -H` calls the background thread (at most 15 characters); empty leaves it the
	 * name of the thread that started it. The storage server says `isod-scrub<N>`. */
	char thread_name[16];
} cs_scrub_opts;

void cs_scrub_opts_defaults(cs_scrub_opts *o);

/* Verify up to `budget_bytes` starting from the persisted cursor, advancing it, and for no longer
 * than `opts->step_max_ns` when that is set (at least one turn of the walk, whatever the bound).
 *
 * Synchronous and bounded, so the caller decides when scrubbing happens: the maintenance thread
 * calls it on a timer at the configured rate, and tests drive it directly, which makes the whole
 * thing deterministic rather than dependent on a background thread's timing.
 *
 * The budget paces the bytes, not the device lock: the lock is held for one record at a time --
 * its header and its read -- and the digest is computed after it is let go (plan 17i-6b), so a
 * client read waits for at most one record's read, however large the step.
 *
 * Returns ISO_OK and sets `*verified` to the bytes it asked of the disk, which the budget bounds
 * to within the one record that runs past it (a window's span is charged whole, the records it
 * holds then cost nothing more; review G4 of #1240). A pass that reaches the end of the
 * device wraps to the beginning and increments the pass counter, and the step ends there: the next
 * pass begins with the next step.
 */
iso_err cs_scrub_step(cs_device *dev, const cs_scrub_opts *opts, uint64_t budget_bytes,
		      uint64_t *verified);

/* The bytes one tick of the background thread may verify: `rate` (bytes a second; 0 = unpaced,
 * 16 MiB a tick) times the time since the last tick, that time capped at two ticks (200 ms each)
 * so a stalled thread does not burst; at least one block. */
uint64_t cs_scrub_budget(uint64_t rate, uint64_t elapsed_ns, uint32_t block_size);

/* Start and stop the background thread that calls cs_scrub_step on a timer. */
iso_err cs_scrub_start(cs_device *dev, const cs_scrub_opts *opts);
void cs_scrub_stop(cs_device *dev);
void cs_scrub_set_rate(cs_device *dev, uint64_t bytes_per_sec);

typedef struct {
	bool running;
	uint64_t pass;             /* completed full passes */
	uint64_t last_pass_ns;     /* when the last one finished (wall clock); 0 if none has */
	uint64_t since_ns;         /* when the SCRUB_OVERDUE clock began (wall clock, kept; 28-ck3) */
	uint64_t cursor_seg;       /* where the next step will resume */
	double progress;           /* 0..1 through the current pass */
	uint64_t bytes_verified;   /* since this device was opened */
	uint64_t chunks_verified;
	uint64_t bad_chunks;
	uint64_t rate_bytes_per_sec;
} cs_scrub_status;

void cs_scrub_get_status(cs_device *dev, cs_scrub_status *out);

/* cs_scrub_get_status without waiting on the device (plan 28p), as cs_stat_nowait is: the last
 * status a look under the lock left when the lock is held, and false then. */
bool cs_scrub_get_status_nowait(cs_device *dev, cs_scrub_status *out);

/* ------------------------------------------------------------------ statistics */

typedef struct {
	iso_uuid dev_uuid;
	uint32_t block_size;
	uint64_t total_bytes;      /* usable capacity */
	uint64_t live_bytes;       /* still referenced */
	uint64_t free_bytes;       /* writable without collecting first */
	uint64_t chunks;
	uint64_t index_bytes;

	uint64_t segments;
	uint64_t segments_free;
	/* Zones the reset gate holds, which may hold records and are not allocatable (plan
	 * 3b-4-z5); always 0 off a host-managed device. */
	uint64_t zones_held;
	uint64_t segments_data;
	uint64_t segments_quarantined; /* whole segments retired: only when one has too many holes */
	uint64_t regions_quarantined;  /* retired extents, which is the ordinary case */
	uint64_t quarantined_bytes;    /* capacity this device no longer has, counting both */
	/* What the node judges a shedding disk on, its size no part of it (plan 28h, P1m-22): new
	 * retirements in the last 24 hours on this open's clock (a restart starts the day again);
	 * weak spots refused since the open because the list held CS_MAX_QUARANTINE entries; and
	 * whether it holds that many now. */
	uint32_t retired_day;
	uint64_t quarantine_refused;
	bool quarantine_full;
	double utilisation;        /* live / stored; low means GC has work */

	uint64_t puts, gets, deletes;
	uint64_t bytes_written, bytes_read;
	uint64_t put_duplicates;   /* idempotent puts that wrote nothing */
	uint64_t repairs;          /* chunks rewritten over a copy known to be bad (step 5d) */
	uint64_t slow_ios;         /* operations slower than slow_io_ns (step 5i) */
	uint64_t slow_io_worst_ns; /* the worst one seen, so a report can say how bad */
	uint64_t corrupt_reads;    /* digest mismatches found by cs_get */
	/* The verified ranged read (plan 2055 mf13), all under dev->lock. `range_reads`: ranges
	 * read by a record's sub-block table, only the sub-blocks they cover read and hashed --
	 * counted when the table is found, or found damaged, so the ones whose check then fails
	 * are in `range_fallbacks` as well and the two differ by the ranges served by a table.
	 * `range_whole`: ranges read whole because the record has no table (too little padding,
	 * one sub-block, written before mf13 or moved by an older build), or because the record is
	 * three blocks or less or the range is half the payload or more -- not damage.
	 * `range_fallbacks`: ranges whose table check failed, re-read whole with the full verify;
	 * of those, `subtab_bad` found the table wrong and the record right (it is rewritten),
	 * and the rest are damage counted in `corrupt_reads` by the whole read. `subtab_unproven`:
	 * writes refused with ISO_ERR_CORRUPT because their bytes did not reduce to the hash the
	 * writer sent, by their table's pass or, without room for a table, by a plain hash
	 * (nothing written; the review of mf13, F4, #709). */
	uint64_t range_reads, range_whole, range_fallbacks, subtab_bad, subtab_unproven;
	/* Device reads, as the device sees them -- NOT `gets`, which counts `cs_get` calls, and not
	 * the RPC counter, which counts requests. One CHUNK_GET has cost three of these: a
	 * `cs_stat_chunk` header pread, the same header pread again inside `cs_get`, and the
	 * record. Production is O_DIRECT, so nothing merges them. The three are what task #90's
	 * first step removes, and a counter is what lets a test say so. */
	uint64_t device_reads;
	/* The bytes those reads asked for. A ranged read that reads only the blocks its range
	 * covers (plan 2055 mf13) is told from one that reads the whole record by this, not by
	 * `device_reads`, which counts both the same. */
	uint64_t device_bytes_read;
	/* And the other two the device sees, for the same reason (#92-a). `device_writes` is
	 * appends, so it is what tells a put that wrote from one that was a duplicate. The one
	 * that matters is `device_flushes`: it is the count of `cs_sync` calls that reached the
	 * device, and the promise a 200 makes rests on it. A write path where this is zero is a
	 * write path that has acknowledged what the device has not been asked to keep, and until
	 * it was counted nothing said so out loud (section 20c). It is also the multiplier 92-b is
	 * measured by -- flushes per put, the column M14-c took from 1.00 to 0.03 for the log. */
	uint64_t device_writes;
	uint64_t device_flushes;
	uint64_t io_errors;
	/* The same, by direction (plan 27m, 12): refused reads, and refused writes, flushes and
	 * discards. Their sum is `io_errors`. */
	uint64_t read_errors;
	uint64_t write_errors;
	uint64_t probe_failures;   /* liveness probes that did not answer (section 3, #48) */
	uint64_t gc_runs, gc_bytes_moved, gc_segments_freed;
	/* What the collector met beside the ordinary (#213). `gc_index_sweeps`: collections whose
	 * walk of the victim left live bytes behind -- a record header that does not validate ends
	 * the walk -- so the index was swept for what it named there. `gc_damaged`: live records it
	 * would not copy because a read would not serve them (header, chunk, length or digest
	 * wrong); they leave the index and are counted in `corrupt_reads` too. `gc_held_segments`:
	 * segments it left alone because their live count was not zero once the index named nothing
	 * more in them, the latest being `gc_held_seg` with `gc_held_bytes` still counted live. */
	uint64_t gc_index_sweeps;
	uint64_t gc_damaged;
	uint64_t gc_held_segments;
	uint64_t gc_held_seg;
	uint64_t gc_held_bytes;
	/* How the collector shared the device (plan 28m): the holds of the device lock its steps
	 * took, the longest of them, and the live records it read and then passed over because a
	 * put, a repair or a delete had moved them before it could copy them. */
	uint64_t gc_holds;
	uint64_t gc_hold_max_ns;
	uint64_t gc_raced;
	/* The holds that are not a batch's (review of 28m): the begin of a collection -- the
	 * checkpoint before a victim in the replay walk, two flushes and the index written; the
	 * unnamed-chunk walk -- and the index sweep, when one took more than twice a batch's hold.
	 * Counted here and not in `gc_holds`, so that
	 * `gc_hold_max_ns` is the longest of the holds that are bounded (a batch's reads and
	 * appends, the finish's three) and these are the ones that are not. */
	uint64_t gc_long_holds;
	uint64_t gc_long_hold_max_ns;
	/* The same bounded holds with each one's longest single read of the victim taken out
	 * (#562): `gc_hold_rest_max_ns` the longest hold less its longest single read, and
	 * `gc_hold_read_max_ns` the longest single read a hold waited on. No hold reads the victim
	 * since the collector reads it with the device let go (plan 28m, cg2 addendum), so nothing
	 * measures a read in a hold any more: the read is always 0 and the rest is `gc_hold_max_ns`.
	 * They are kept only so that the series an operator's scrapers read stay. NOTE: a read put
	 * back in a hold would show in `gc_hold_max_ns` alone, not here. */
	uint64_t gc_hold_rest_max_ns;
	uint64_t gc_hold_read_max_ns;
	/* The begins that found no victim without scanning for one, the segment table unchanged
	 * since the last scan that found none (review R6). */
	uint64_t gc_scans_skipped;
	/* What the open's walk of the log -- replay, or the rebuild's scan -- met (#221, plan
	 * 17i-6b-ii). `log_damaged`: records it stepped over as damaged, the log going on past them,
	 * so the chunks in them read as missing here (counted in `corrupt_reads` too);
	 * `log_damaged_block` the latest one's block. `log_damage_stop_block`: non-zero when the walk
	 * ended at a damaged record it could not step over, that record's block -- anything written
	 * after it is not in the index. A torn payload at the end of the log is the ordinary crash
	 * and is neither. */
	uint64_t log_damaged;
	uint64_t log_damaged_block;
	uint64_t log_damage_stop_block;
	/* Replay's walk ended where a read failed and nothing readable past it continued the log
	 * (#1233, plan 17i-6b-viii): a disk that will not read a block cannot say whether an
	 * acknowledged record is in it, so the open is read-only -- nothing is appended over it --
	 * and the next open, whose reads may succeed, walks it again. Set by replay or by the
	 * rebuild's scan, never cleared within the open. A payload that reads and fails its digest
	 * is the ordinary torn tail and does not set it. The scan sets it when a segment ends at a
	 * refused payload, at a refused record header or a look past a damaged header that would
	 * not read with a record of the segment past the block (scan_refused_end), when a
	 * segment's header stops reading between its two passes (#1235, plan 17i-6b-ix),
	 * or when more than one segment header refuses (CS_SCAN_REFUSED_HEADERS, #1255):
	 * read-only, its shortened index is not checkpointed, and the next open scans
	 * again. The node's one use of it is to report no free bytes; no health reason says it
	 * (#1250), so the open's log line is where an operator finds it. */
	bool log_read_stop;
	/* 1 once this open's walk -- replay, or the rebuild's scan -- dropped a record that may have
	 * been acknowledged: a step over damage, a stop, or a lost write seen past the end (P1m-13).
	 * The node then asks the metadata leader to reconcile the device (the report's
	 * `reconcile_open`, plan 17i-6b-ii). Never cleared within the open: a scan that follows a
	 * replay does not make what the replay dropped any less worth checking. */
	uint64_t log_reconcile;
	/* The block replay's log ended at with a record of the next sequence past it -- a lost
	 * write, or two writes a power cut reordered (P1m-13) -- or 0. Not taken; written once by
	 * replay, read by tests and the open's report. */
	uint64_t log_lost_write;
	/* The log's head against its zone's write pointer at open, on a host-managed device (plan
	 * 3b-4-z6a, #398; cs_reconcile_head). `head_refused` is a cs_head_refusal: why the open
	 * left the device read-only or fail-stopped there, CS_HEAD_OK when it did not.
	 * `head_lost_blocks`: under CS_HEAD_LOST_FLUSHED, how many blocks the root had flushed past
	 * the pointer. `head_bridges`: zones this open abandoned for a fresh head, 0 or 1.
	 * `zones_bad`: zones retired because the drive calls them READONLY or OFFLINE
	 * (cs_zonebad.c). */
	uint8_t head_refused;
	uint64_t head_lost_blocks;
	uint64_t head_bridges;
	/* The collector's intent list (plan 3b-4-z6a, #1281; cs_gc_intent.c). `gc_intents`:
	 * writes of the list, each with a flush, this open. `gc_intent_lost`: chunks the open's
	 * check took out of the index because a collection freed them and their copies are gone,
	 * written once by the open. */
	uint64_t gc_intents;
	uint64_t gc_intent_lost;
	uint64_t zones_bad;
	/* The most zones (segments, off a zoned device) this open has appended to at once: the
	 * head's, its successor's during a roll, a checkpoint's one payload zone at a time (plan
	 * 3b-4-z10). Written under the device lock by cs_zone_appending. */
	uint32_t zones_open_peak;
	uint64_t checkpoints;

	/* The device lock's waits (plan 17i-6b): acquisitions that found it held, the time they
	 * slept for it in all, and the longest. Every reader, writer, the scrubber, GC and the stat
	 * calls share one lock a device, so time spent here is time a loop was asleep rather than
	 * serving -- it was 13.6% of every client loop at GET 1 MiB c32 before 17i-6b. */
	uint64_t lock_waits;
	uint64_t lock_wait_ns;
	uint64_t lock_wait_max_ns;

	uint64_t wseq_next;
	uint64_t wseq_durable;

	/* What this device has been observed to do, rather than what its class suggests or what
	 * somebody typed (plan section 15a). Zero means nobody has asked it to do enough work to
	 * tell -- which is a different answer from "slow", and has to stay a different answer.
	 * `rate_samples` is how many seconds of real work are behind the two numbers. */
	uint64_t read_bytes_per_sec;
	uint64_t write_bytes_per_sec;
	uint64_t rate_samples;

	bool failed;               /* fail-stop: a write returned EIO, or reads kept failing */
	/* The fail-stop's first cause was the device going missing, not refusing data (plan 28h,
	 * 4085, item 5; review B2): its superblock probe failed twice running, or another drive
	 * answers at its path, or -- before an I/O error was taken for the medium's -- one read of
	 * block 0 by cs_dev_still_there found no superblock of its own (plan 28-rcv2 j). A link, expander or enclosure reset, a pulled cable, a path
	 * re-enumerated after a hot-plug -- the data may be whole, so its node does not report it
	 * fail-stopped, only DOWN, and the plain timer and readmission apply. */
	bool failed_absent;
	/* The fail-stop's cause is not judged yet (plan 28-lc1 item 3): it was not the probe's,
	 * and no probe since has said whether the device is there. Its node reports it DOWN and
	 * waits for the probe before it says F_FAILED. */
	bool verdict_pending;
	/* CS_FEAT_INCOMPAT_EPOCH (17i-6b-iii): false for a device formatted before records carried
	 * epochs, which keeps #223 until `cs_tool upgrade` turns them on -- what the health page's
	 * DEVICE_NO_RECORD_EPOCHS says. */
	bool record_epochs;

	/* The host filesystem under a file-backed device (#206). `host_known` is false for a block
	 * device and the rest is then zero. `host_avail_bytes` and `host_total_bytes` are the last
	 * measurement; `host_reserve_bytes` the room kept for tombstones and the collector. */
	bool host_known;
	bool host_full;            /* new chunks refused for want of room on the filesystem */
	bool host_preallocated;    /* CS_FEAT_COMPAT_PREALLOCATED: never punches a hole */
	uint64_t host_avail_bytes;
	uint64_t host_total_bytes;
	uint64_t host_reserve_bytes;
	/* The part of the file not yet allocated -- the most its writes can still take from the
	 * filesystem, 0 for a file allocated whole; the room under which a measurement turns the
	 * device host-full (the reserve, or the first figure when it is less); and the most new data
	 * the device can take with its filesystem counted, `free_bytes` capped (review of #206). */
	uint64_t host_grow_bytes;
	uint64_t host_line_bytes;
	uint64_t host_room_bytes;
	uint64_t host_refused;     /* new chunks refused while host-full */
	uint64_t host_nospc;       /* writes the filesystem refused (ENOSPC, EDQUOT) */
	/* Segment rolls (plan 3b z0): how many moved the head into the segment opened ahead of
	 * need, and how many flushed under the device lock because no flush had yet covered the
	 * successor's header -- the stall the ahead segment is there to avoid. Of those flushes,
	 * `roll_flushes_uncovered` found an ahead segment whose header no flush had yet covered
	 * (two rolls with no counted flush between); the rest found none open. `ahead_drops` counts
	 * ahead segments forgotten without a roll into them: taken by another open, or an extent
	 * retired in them since. Together they say which a stall in a collector hold was. */
	uint64_t rolls_ahead;
	uint64_t roll_flushes;
	uint64_t roll_flushes_uncovered;
	uint64_t ahead_drops;
	/* Group commits whose flush answered OK while a flush the collector made with the device
	 * let go was still in flight, and which waited for that one to end before taking their
	 * OK as proof (#843): each is a put acknowledged up to one collector flush later. */
	uint64_t sync_overlap_waits;
	/* Deletes whose tombstone could not be written for want of room, kept to be written once
	 * there is (cs_host_check): how many were kept, how many wait now, and how many could not be
	 * kept -- past CS_DELETES_KEPT_MAX -- and are left to the orphan sweep. */
	uint64_t deletes_deferred;
	uint64_t deletes_waiting;
	uint64_t deletes_unkept;
	/* No head and no segment free on a writable device (#317, plan 28i): every segment holds a
	 * chunk the index names, so new chunks are refused and deletes wait until the collector
	 * frees a segment whose every chunk is waiting for its delete. And how many segments were
	 * freed without a copy -- holding no live chunk, or none but deletes that waited -- at open
	 * or by a collector with nothing free. */
	bool log_full;
	uint64_t segments_freed_bare;
	/* No checkpoint can be written: its payload needs more segments than one may take (P1-01:
	 * as many as its list names from one segment), so every open replays the log since the
	 * last one, or scans the device. Today's format refuses a geometry that reaches it; one
	 * formatted before 28h-a can (64 KiB segments on more than about 80 GB). Said from the
	 * open on, by the counts, and after any refusal until a checkpoint lands. */
	bool ckpt_too_big;
	/* The trash (plan 28z-v): chunks and payload bytes trashed now, still using their space;
	 * the restore mark -- how many a read or a writer restored since the table last emptied,
	 * each one a sweep that was wrong; while it is not 0 nothing expires, and it survives a
	 * restart once a checkpoint holds it -- and how many expired. */
	uint64_t trash_chunks;
	uint64_t trash_bytes;
	uint64_t trash_restored;
	uint64_t trash_expired;
	/* The device has more blocks than the index can name (#422): an older build formatted it
	 * past CS_MAX_TOTAL_BLOCKS, so it opened read-only. `records_past_index` counts the chunk
	 * records its replay or its scan found past the line and left out of the index, and the
	 * checkpoint entries that did not match the record at their block (cs_ckpt_drop_wrapped),
	 * since the open. Both set by cs_open and never after. */
	bool past_index;
	uint64_t records_past_index;
	/* Block 0 could not be read, or failed its checks, and the device opened from the backup copy
	 * of its superblock (#595). Set by cs_open for the open's life, whether or not its
	 * rewrite of block 0 worked: block 0 failed once, so the drive deserves a look. */
	bool sb_from_backup;
	/* Below its collection line with no segment worth collecting (#340): every closed segment's
	 * live records fill more than seven eighths of it, so a collection would copy a segment to
	 * free one, and none is made. The device takes puts until its put line, as any other; what
	 * makes room is deleting data or adding devices. */
	bool gc_live_full;

	/* The defect map (plan 28x): extents not healed and their bytes, by worst reason, the
	 * healed ones kept as history, merges the cap forced, the latest sighting (wall clock, 0
	 * for none), places first seen since the open (what the node turns into events), and the
	 * granularity. `parity_reads` are client reads the device refused with an I/O error: each
	 * one a read the cluster served from parity instead. `slow_candidates` are the regions the
	 * probe has yet to judge and `quarantine_strikes` the paroles retired regions have failed. */
	uint64_t defects;
	uint64_t defect_bytes;
	uint64_t defects_unreadable;
	uint64_t defects_write_failed;
	uint64_t defects_slow;
	uint64_t defects_healed;
	uint64_t defects_coalesced;
	uint64_t defect_last_ns;
	uint64_t defects_new; /* places new or made worse since the open: the events' count */
	uint64_t defects_day; /* the rate: places not healed and first seen in the last 24 hours,
			       * and sightings that made a known place worse in them */
	uint32_t defect_sector;
	uint32_t slow_candidates;
	uint64_t parity_reads;
	uint64_t quarantine_strikes;
	/* Client reads and writes over the last five to ten minutes: the 99th percentile, in
	 * microseconds, never under the truth; 0 with none timed. */
	uint32_t read_p99_us;
	uint32_t write_p99_us;
	/* The reads and writes those two figures were taken over (saturated at UINT32_MAX). */
	uint32_t read_samples;
	uint32_t write_samples;
	/* Entries whose grace is over, waiting for the metadata leader's confirmation (plan 28z-vii):
	 * the collector's last whole walk, less what was freed since; 0 while the restore mark holds.
	 * `trash_expired` counts the confirmed frees. */
	uint64_t trash_due;
	/* The zoned model the device was formatted for (cs_zoned_model, the superblock's
	 * `zoned_model`): what the leader groups devices by when it judges their speed (plan
	 * 28-d15-3). */
	uint8_t zoned_model;
} cs_stats;

/* Why an open refused to write at the head of a host-managed device's log (cs_stats.head_refused,
 * plan 3b-4-z6a). */
typedef enum {
	CS_HEAD_OK = 0,
	/* Read-only: the walk stopped at a damaged record below the pointer, or ended in a bridged
	 * segment at another block than the bridge's. */
	CS_HEAD_DAMAGE_STOP = 1,
	/* Read-only: the pointer stood above the head and no zone was EMPTY for a fresh one, or the
	 * bridge list was full and no full checkpoint would find room beside one. */
	CS_HEAD_NO_EMPTY_ZONE = 2,
	/* Fail-stopped: the pointer is below where the loaded root had flushed the log to. */
	CS_HEAD_LOST_FLUSHED = 3,
	/* Fail-stopped: the walk read records above the zone's write pointer. */
	CS_HEAD_ABOVE_POINTER = 4,
} cs_head_refusal;

void cs_stat(cs_device *dev, cs_stats *out);

/* cs_stat for a caller that must never wait on the device (plan 28p, #327): the node's home loop,
 * whose tick and heartbeat a read stuck in the drive's error recovery would otherwise stop. With
 * the device lock free at once, the figures as cs_stat gives them, and true; with it held, the
 * figures the last look under the lock left, and false. NOTE: that look can be minutes old on a
 * slow disk with reads queued, since a client read holds the lock across the read; the figures a
 * node takes the disk out by -- the failed bit (#1411), its retirements and a refused spot
 * (#1333) -- are kept current by the change that makes them instead. The rest are as old as the
 * last look, and so is the day's retirement count's ageing, which happens only at a look or a
 * retirement (an old count errs toward shedding). */
bool cs_stat_nowait(cs_device *dev, cs_stats *out);

/* How long the device's oldest outstanding read, write or flush has been running, on iso_now_ns()
 * at `now`; 0 when nothing is outstanding. Read without the lock, from any thread: the one fact
 * about a device stuck in a read that its node can learn without waiting for the read (plan 28p). */
uint64_t cs_busy_ns(cs_device *dev, uint64_t now);

/* What a client loop counts as a read that holds it (plan 28-d15-3a): twice a healthy hard disk's
 * random read, a hundred times a healthy flash one's. It is the whole line for an operation
 * outstanding now (cs_read_would_wait), whose size nobody there knows. */
#define CS_READ_SLOW_NS (20ull * 1000000ull)
/* A chunk read that took cs_read_slow_line_ns of its bytes or longer marks its device slow, and a
 * marked device is read off the loop until none has for CS_READ_SLOW_HOLD_NS. */
#define CS_READ_SLOW_HOLD_NS (10ull * 1000000000ull)
/* The transfer rate the mark's line allows on top of CS_READ_SLOW_NS: half a healthy hard disk's
 * inner tracks (about 100 MB/s). A 2 MiB shard read from a healthy disk (8-15 ms of seek and
 * rotation, 10-21 ms of transfer) then stays under its line (62 ms), and only a disk about twice
 * as slow as a healthy one marks itself (review F1 of plan 28-d15-3a). */
#define CS_READ_SLOW_BYTES_PER_S (50ull * 1000000ull)

/*
 * cs_read_slow_line_ns
 *		How long a read of `bytes` (as read from the drive, padding included) may take before it
 *		marks its device slow: CS_READ_SLOW_NS plus the bytes at CS_READ_SLOW_BYTES_PER_S.
 */
static inline uint64_t cs_read_slow_line_ns(uint64_t bytes)
{
	return CS_READ_SLOW_NS + bytes * (1000000000ull / CS_READ_SLOW_BYTES_PER_S);
}

/* What a client read of a device begun now would meet (cs_read_would_wait, plan 28-d15-3a). */
typedef enum {
	CS_READ_NOW = 0,   /* nobody holds the device and it has not been slow: read it inline */
	CS_READ_CONTENDED, /* somebody holds the device lock: the read queues behind that holder */
	CS_READ_SLOW,      /* the drive is in a slow patch, or a client read of it just was slow */
} cs_read_wait;

/* What a client read of `dev` begun at `now` (iso_now_ns()) would meet. Without the lock, from
 * any thread; the full contract is at the definition. */
cs_read_wait cs_read_would_wait(cs_device *dev, uint64_t now);

/* A device that has fail-stopped refuses all writes. It stays readable, because the data already
 * on it is still worth serving while recovery rebuilds elsewhere. */
bool cs_failed(const cs_device *dev);

/* Ask the device whether it is still there (plan section 3, #48): one read of the superblock
 * through the same backend everything else uses. A device nobody reads or writes -- most of a
 * large fleet, most of the time -- would otherwise be noticed only by the scrub, which walks
 * closed segments and may have none to walk. Two failed probes running fail-stop the device with
 * the reason; a read that comes back with a superblock that is not this device's -- another
 * drive on the same path -- fail-stops it at once. Returns the read's error, ISO_ERR_CORRUPT for
 * a foreign superblock, and ISO_OK for a device that answered as itself. Counted apart from the
 * read-error rate, so a probe is never mistaken for rot.
 *
 * A device that fail-stopped for another cause -- a refused write, which a drive pulled from its
 * bus answers before anything reads it -- waits for this probe's verdict (plan 28-lc1 item 3,
 * P3-06; it overturns review B2's "the first cause decides"): answering as itself, the media
 * refused the write and the verdict pending is cleared; two failures running, or another drive's
 * superblock, and it is `failed_absent`. A fail-stop already judged is only counted. Takes the
 * device lock after the read, never during it. */
iso_err cs_probe_alive(cs_device *dev);

/* Whether `dev` fail-stopped for a cause the probe has not judged yet (plan 28-lc1 item 3). Reads
 * one atomic flag and never waits on the device, so the home loop may ask it every tick. */
bool cs_verdict_pending(const cs_device *dev);

const iso_uuid *cs_dev_uuid(const cs_device *dev);

/* Which open of the device this is (17i-6b-vi, #230): a number drawn at random when the device was
 * opened, never 0 and the same for as long as it stays open; the next open of the same device draws
 * another. Not durable and not the record epoch: it says only whether two answers came from one
 * open, which a node opening each device once in its life makes "from one run of the node". */
uint64_t cs_dev_open_id(const cs_device *dev);
uint32_t cs_block_size(const cs_device *dev);
uint32_t cs_max_chunk_bytes(const cs_device *dev);

/* The IO backend, so tests can arm fault injection on an open device. */
cs_io *cs_dev_io(cs_device *dev);

/* Move the log's head into the first FREE segment that starts at or past block `line` (a seam for
 * tests; see cs_log.c). Takes the device lock. */
iso_err cs_head_past_block(cs_device *dev, uint64_t line, uint64_t *seg_no, uint64_t *first_blk);

#endif /* ISO_CHUNKSTORE_CS_H */

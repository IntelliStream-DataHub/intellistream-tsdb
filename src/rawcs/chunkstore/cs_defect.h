/* SPDX-License-Identifier: AGPL-3.0-only */
/* The defect map (plan 28x): what a drive was seen to do wrong, as byte ranges.
 *
 * Two layers. This header's map is pure list arithmetic -- round an observation out to the sector,
 * merge it, keep the list bounded -- plus the drive's identity, so all of it can be tested without
 * a device. The chunkstore keeps one map per device, feeds it from every I/O that failed or was
 * slow, and checkpoints it (cs_internal.h); the export renders it (cs_defect_export.c).
 *
 * The map is observation only. Recording an extent retires nothing and counts toward no fail-stop:
 * those are the quarantine's and the read-error rate's decisions, and this list is what an operator
 * reads and what a device-mapper table skips when the drive is used without us.
 */
#ifndef ISO_CS_DEFECT_H
#define ISO_CS_DEFECT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "chunkstore/cs_format.h"
#include "common/strbuf.h"
#include "common/util.h"

/* Why a byte range is on the map. Ordered by severity, most severe first: an extent that met two of
 * them is reported as the lower number, with every reason it met in `seen`. */
typedef enum {
	CS_DEFECT_UNREADABLE = 1,   /* a read the drive refused */
	CS_DEFECT_WRITE_FAILED = 2, /* a write the drive refused */
	CS_DEFECT_SLOW = 3,         /* an operation over slow_io_ns */
	CS_DEFECT_REASON_MAX = 4,
} cs_defect_reason;

/* Parole returned the region around it to service: the drive reallocated the sector. Kept as
 * history, not counted among the bad extents, and still exported -- a sector that was weak once costs
 * one margin to skip. A new observation clears it. */
#define CS_DEFECT_F_HEALED 0x01u

const char *cs_defect_reason_name(unsigned reason);

/* A sector the map can be merged to: a power of two from 512 bytes to 64 KiB. */
bool cs_defect_sector_ok(uint32_t sector);

#define CS_DEFECT_GROWTH_HOURS 24u
#define CS_DEFECT_HOUR_NS (3600ull * 1000000000ull)

typedef struct {
	cs_defect_entry *e; /* sorted by offset, disjoint, never touching */
	uint32_t n;
	uint32_t alloc;
	uint32_t sector;    /* every extent is rounded out to it */
	uint64_t dev_bytes; /* every extent lies below it */
	uint64_t coalesced; /* merges the cap forced */
	/* Sightings that made a known place worse -- widened it, joined neighbours through it, raised
	 * its reason or found a healed one bad again -- by the wall-clock hour they came in, for the
	 * last CS_DEFECT_GROWTH_HOURS (plan 28x, after review: a scratch that spreads is one extent, and
	 * counting only new extents never saw it). In memory only: an open starts the window empty,
	 * and a place that goes on spreading fills it again. */
	uint32_t grew[CS_DEFECT_GROWTH_HOURS];
	uint64_t grew_hour; /* the hour (wall clock / 1 h) the newest bucket counts */
} cs_defect_map;

void cs_defect_map_init(cs_defect_map *m, uint32_t sector, uint64_t dev_bytes);
void cs_defect_map_free(cs_defect_map *m);
/* Empty, keeping the sector and size. */
void cs_defect_map_clear(cs_defect_map *m);

/* [off, off+len) rounded out to `sector` and clipped to `dev_bytes`. False when nothing of it lies
 * on the device. The end of a device that is not a whole number of sectors is its last byte. */
bool cs_defect_round(uint64_t off, uint64_t len, uint32_t sector, uint64_t dev_bytes,
		     uint64_t *out_off, uint64_t *out_len);

typedef enum {
	CS_DEFECT_IGNORED = 0, /* nothing of the range lies on the device */
	CS_DEFECT_NEW,         /* a place the map did not hold: worth an event */
	CS_DEFECT_GREW,        /* an extent widened, neighbours joined through it, its reason got
				* worse, or a healed one is bad again: what an export or a verdict
				* reads changed, and the growth window counts it */
	CS_DEFECT_AGAIN,       /* inside an extent already known and no worse: a hit, which changes
				* only its hits, last seen and worst latency */
} cs_defect_added;

/* Record that [off, off+len) met `why`, at wall clock `now_ns`, taking `took_ns` (0 when the
 * operation was not timed). Overlapping or touching extents merge: hits add, the worst reason and
 * latency win, first and last seen widen, and a healed extent is bad again. Past CS_MAX_DEFECTS the
 * two closest neighbours are coalesced into one covering both. */
cs_defect_added cs_defect_add(cs_defect_map *m, uint64_t off, uint64_t len, cs_defect_reason why,
			      uint64_t now_ns, uint64_t took_ns);

/* Mark every extent that lies wholly inside [off, off+len) healed. One that reaches past it -- the
 * cap coalesced it across regions -- stays bad: the count errs on the side of the drive's history.
 * Returns how many changed. */
unsigned cs_defect_heal(cs_defect_map *m, uint64_t off, uint64_t len);

/* The same for the extents only ever seen slow (`seen` is the SLOW bit alone): a region the probe
 * re-read clean was a busy queue, not the media (plan 28x, after review). */
unsigned cs_defect_heal_slow(cs_defect_map *m, uint64_t off, uint64_t len);

/* Whether `n` entries are a map this build may render: within the cap, each one non-empty, on
 * `sector` boundaries, inside `dev_bytes` without overflow, of a known reason, sorted and disjoint.
 * The message names the first entry that is not. */
iso_err cs_defect_check(const cs_defect_entry *e, uint32_t n, uint32_t sector, uint64_t dev_bytes,
			char *err, size_t errsize);

/* A head and the entries after it, as a checkpoint holds them, into `m` (whose sector and size are
 * then the head's). `n_root` is the root's count, which the head must repeat. On any refusal `m` is
 * left empty and the message says why. */
iso_err cs_defect_load(cs_defect_map *m, const cs_defect_head *h, const cs_defect_entry *e,
		       uint32_t n_root, char *err, size_t errsize);

typedef struct {
	uint64_t extents; /* not healed */
	uint64_t bytes;   /* of those */
	uint64_t healed;
	uint64_t by_reason[CS_DEFECT_REASON_MAX]; /* extents not healed, by their worst reason */
	uint64_t last_ns; /* the latest `last_ns` of any extent; 0 for an empty map */
} cs_defect_totals;

void cs_defect_totals_of(const cs_defect_map *m, cs_defect_totals *out);

/* Extents not healed whose first sighting is at or after `since_ns`: the numerator of the rate that
 * says a drive is shedding media (a count never does). */
uint64_t cs_defect_new_since(const cs_defect_map *m, uint64_t since_ns);

/* Sightings that made a known place worse in the CS_DEFECT_GROWTH_HOURS up to `now_ns` (to the
 * hour), as `grew` counts them. */
uint64_t cs_defect_grown_day(const cs_defect_map *m, uint64_t now_ns);

/* The drive's rate (plan 28x): places new in the last 24 hours plus the sightings that made a known
 * place worse in them. What health judges a drive by, never its count. */
uint64_t cs_defect_day(const cs_defect_map *m, uint64_t now_ns);

/* ------------------------------------------------------------------ latency beside it
 *
 * "Worked around without any performance impact" is a claim until it is a number: the device's
 * read and write p99, reported next to its defects. A histogram of four buckets an octave (a
 * quantile is read to within a quarter of itself) over two rotating windows, so the figure is the
 * last five to ten minutes' and not the lifetime's. */
#define CS_LAT_BUCKETS 128u
#define CS_LAT_WINDOW_NS (300ull * 1000000000ull)

typedef struct {
	uint64_t cur[CS_LAT_BUCKETS];
	uint64_t prev[CS_LAT_BUCKETS];
	uint64_t cur_n, prev_n;
	uint64_t window_ns; /* monotonic start of `cur`; 0 before the first note */
} cs_lat_hist;

void cs_lat_note(cs_lat_hist *h, uint64_t took_ns, uint64_t now_ns);

/* The `q` quantile (0 < q <= 1) of the two windows, in microseconds -- the upper bound of its
 * bucket, so never under the truth -- or 0 with nothing noted in them. */
uint64_t cs_lat_quantile_us(cs_lat_hist *h, double q, uint64_t now_ns);

/* How many operations the two windows cs_lat_quantile_us reads hold: what its figure stands on.
 * Below 100 a p99 is the window's maximum, one slow operation (plan 28-d15-3, the review's F2). */
uint64_t cs_lat_count(cs_lat_hist *h, uint64_t now_ns);

/* ------------------------------------------------------------------ the drive's identity
 *
 * A map belongs to the platter it was learned on, not to the data a `dd` would copy. wwn and serial
 * are the physical disk's (a partition's parent), read from sysfs; loop, dm and file devices have
 * neither, and only their size can say they changed. */
typedef struct {
	char wwn[48];
	char serial[24];
	uint64_t size;       /* bytes */
	uint64_t part_start; /* a partition's first byte on its disk */
	uint32_t physical;   /* sectors; 0 for a file */
	uint32_t logical;
	bool block_device;
} cs_dev_identity;

/* wwn, serial and partition start of block device `major:minor`, from `sysfs_root` ("/sys" but for
 * a test). Absent files leave fields empty; false only when the device has no sysfs node at all. */
bool cs_identity_sysfs(const char *sysfs_root, unsigned major, unsigned minor, cs_dev_identity *out);
/* wwn and serial of the whole disk whose sysfs directory is `disk_dir`; absent files leave fields as
 * they were. */
void cs_identity_of_disk_dir(const char *disk_dir, cs_dev_identity *out);

/* Everything above for an open descriptor: sizes and sectors by ioctl, the rest from /sys. A
 * regular file is size only. */
iso_err cs_identity_of_fd(int fd, cs_dev_identity *out);

/* False when `now` is known to be another drive than `learned` describes, with `why` naming what
 * differs: a size (a regular file may have grown), a wwn or serial both sides have, or a partition
 * start both sides have (0 is a whole disk, or one sysfs could not say). What an open sets a map
 * aside for -- only on proof, since setting it aside forgets it. */
bool cs_identity_same(const cs_dev_identity *learned, const cs_dev_identity *now, char *why,
		      size_t whysize);

/* True when `now` is shown to be that drive: cs_identity_same, the same partition start, and every
 * wwn or serial the map was learned with present again. What an export needs before it skips the
 * map's offsets on `now` (plan 28x, after review): a drive that cannot say who it is does not get
 * another's table unforced. */
bool cs_identity_confirms(const cs_dev_identity *learned, const cs_dev_identity *now, char *why,
			  size_t whysize);

/* The identity a head records, and back. */
void cs_identity_to_head(const cs_dev_identity *id, cs_defect_head *h);
void cs_identity_from_head(const cs_defect_head *h, cs_dev_identity *id);

/* ------------------------------------------------------------------ export (cs_defect_export.c)
 *
 * One set of emitters for every way the map leaves a node: `cs_tool defects` on a device that is not
 * open, and `/admin/defects` on a running node. Each takes the whole picture as a document, so the
 * two cannot render it differently. */

/* A region the quarantine retired, as bytes: skipped by the export beside the extents, because a
 * rebuild that lost both checkpoint roots re-learns these from the platter and not the map. */
typedef struct {
	uint64_t offset, length;
	uint8_t reason;   /* cs_quarantine_reason */
	uint64_t since_ns;
	uint32_t strikes;
} cs_defect_span;

typedef struct {
	const char *device;        /* as the table names it */
	cs_dev_identity now;       /* the device being exported */
	cs_dev_identity learned;   /* the drive the map was learned on */
	uint32_t sector;           /* the map's */
	uint64_t coalesced;
	const cs_defect_entry *e;
	uint32_t n;
	const cs_defect_span *retired;
	uint32_t n_retired;
} cs_defect_doc;

/* Everything above as one JSON object, newline-terminated. */
void cs_defect_json(const cs_defect_doc *d, iso_strbuf *out);

/* The e2fsprogs bad-block list for `block`-byte blocks (`mke2fs -l`, `e2fsck -l`): every block an
 * extent or retired region touches, ascending, one decimal a line. Refused when a number would not
 * fit the 32 bits e2fsprogs keeps them in, naming the block size that would, and when the list
 * would hold more than CS_BADBLOCKS_MAX blocks (a coalesced map's extents can be terabytes; dmsetup
 * skips them as ranges). */
#define CS_BADBLOCKS_MAX (1u << 20)
iso_err cs_defect_badblocks(const cs_defect_doc *d, uint32_t block, iso_strbuf *out, char *err,
			    size_t errsize);

typedef struct {
	uint64_t margin; /* widened by this each side; default 1 MiB */
	uint64_t align;  /* rounded out to this; default 1 MiB, a multiple of 512 and the sector */
	bool force;      /* an empty map, or another drive's, all the same */
} cs_dm_opts;

void cs_dm_opts_defaults(cs_dm_opts *o);

typedef struct {
	uint64_t usable_bytes;
	uint64_t skipped_bytes;
	uint32_t segments;
	uint32_t skipped_ranges;
	char sha256[65]; /* of the table's lines that are not comments */
} cs_dm_result;

/* A `dmsetup create` table of dm-linear segments covering the whole device but the extents and the
 * retired regions, each widened by the margin, rounded out to the alignment and coalesced; the tail
 * past the last whole alignment unit is dropped. Comment lines carry the identity, the counts, the
 * usable size and the checksum. Refused, unless forced, for an empty map ("nothing to skip") and
 * for a device that is not the drive the map was learned on; always for options it cannot honour
 * and for a map that would leave nothing usable. */
iso_err cs_defect_dmsetup(const cs_defect_doc *d, const cs_dm_opts *o, iso_strbuf *out,
			  cs_dm_result *res, char *err, size_t errsize);

#endif

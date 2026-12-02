/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_io_cut.c
 *	  A conventional drive's power cut over any other backend: what a flush made
 *	  durable, and what a cut keeps, loses or tears of everything since.
 *
 * INTERFACE ROUTINES
 *		cs_io_cut_wrap		- wrap a backend so its unflushed writes can be cut
 *		cs_io_cut_now		- cut the power now, applying the cut to the inner backend
 *		cs_io_cut_pending	- the writes and discards a cut would choose from
 *		cs_io_cut_is_off	- whether the power has been cut
 *
 * NOTES
 *	  The crash model is the zoned wrapper's (cs_io_zoned.c, plan 3b z1a) without
 *	  the zones (plan 13e). A drive has a volatile cache: a write it acknowledged
 *	  survives a power cut only once a flush covered it, and what a cut keeps of the
 *	  rest is the drive's choice. A conventional drive destages in no promised order,
 *	  so any subset of the unflushed writes may survive -- a later one kept and an
 *	  earlier one lost is exactly the shape of #376, a segment's free on the platter
 *	  and the copies out of it not -- and a write larger than the drive's atomic unit
 *	  may survive in part. A discard (a hole punch on a file) is an event like a
 *	  write: a cut that loses it brings the old bytes back.
 *
 *	  The log. Every write and discard since the last flush is kept in memory, in
 *	  order, with the bytes it replaced (read from the inner backend before the event
 *	  is made) and, for a write, the bytes it wrote. A cut powers the wrapper off and
 *	  then undoes every event in reverse, which restores the bytes as the last flush
 *	  left them, and redoes the kept ones in order: each sector ends with its old or
 *	  one of its new contents, never anything else, which is all a drive promises. A
 *	  torn write keeps a seeded subset of its cut units; the rest keep what the cut
 *	  left there of the events before it, which is not always its pre-image (#1145).
 *
 *	  A flush retires only what was logged before it began. It notes the log's
 *	  length under the lock, runs the inner flush without it, and on success drops
 *	  that prefix: a write that lands while the inner flush runs may or may not be on
 *	  the media, so it stays cuttable. That is the rule a caller acknowledging writes
 *	  on a flush's word depends on (plan 20c, 92-b), and the `in_flush` hook is how a
 *	  test puts a write in that window. A flush that fails retires nothing; a drive
 *	  whose flushes lie (`flushes_lie`) answers ISO_OK and retires nothing.
 *
 *	  After the cut nothing lands: every write, discard and flush fails with
 *	  ISO_ERR_IO, so nothing the store does after the cut can be acknowledged, and
 *	  a flush the cut was made inside (from `before_flush` or `in_flush`) fails too.
 *	  Reads still work, so a store that fail-stops can still be abandoned; a test
 *	  reopens the inner backend's image to see what the drive kept.
 *
 *	  Concurrency. The store writes on its loop while a flush thread flushes, so the
 *	  log and the power state are under `lock`. A write holds it across its pre-image
 *	  read and the inner write, so the two are one event; the hooks run without it
 *	  (a hook may cut, which takes it).
 *
 *	  What is deliberately left out. This is not a refactor of cs_io_zoned.c: that
 *	  wrapper keeps its journal in files beside the image, flocked, so tier 2 can cut
 *	  the files of a process that has already died; this one lives and dies with the
 *	  test process and costs no syscalls of its own beyond the pre-image reads. Writes
 *	  reordered or torn by anything but a cut, a drive that corrupts a sector it was
 *	  not writing, and a cut inside a single cut unit are not modelled. The wrapper is
 *	  not mappable (no `fd`), as the fault wrapper is not: a mapping would read past it.
 *
 *-------------------------------------------------------------------------
 */
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

#include "chunkstore/cs_io.h"
#include "common/log.h"
#include "common/rng.h"

typedef struct {
	bool discard;  /* a discard: `new` is NULL and redoing it discards the inner range */
	uint64_t off;
	uint64_t len;
	uint8_t *old;  /* the bytes the event replaced */
	uint8_t *new;  /* a write's bytes */
} cut_event;

typedef struct {
	cs_io base;
	cs_io *inner;
	cs_io_cut_opts opts;
	uint32_t unit; /* the cut unit, bytes */

	pthread_mutex_t lock;
	bool off;           /* under lock: the power is cut */
	cut_event *ev;      /* under lock: the events no flush has covered yet, oldest first */
	size_t n_ev, cap_ev;
	/*
	 * Under lock: how many events have ever left the front of `ev`, retired by a flush or
	 * applied by the cut. Event k of `ev` is event number `retired + k` of the drive's life, so
	 * a flush names what it covers by a number that stays true while an overlapping flush
	 * retires part of it (#1128).
	 */
	uint64_t retired;
} cut_io;

static void event_free(cut_event *e)
{
	free(e->old);
	free(e->new);
}

/* Log an event. Caller holds c->lock. `old` and `new` pass to the log. */
static void log_event(cut_io *c, bool discard, uint64_t off, uint64_t len, uint8_t *old,
		      uint8_t *new)
{
	if (c->n_ev == c->cap_ev) {
		c->cap_ev = c->cap_ev ? c->cap_ev * 2 : 64;
		c->ev = iso_xrealloc(c->ev, c->cap_ev * sizeof *c->ev);
	}
	c->ev[c->n_ev++] = (cut_event){ .discard = discard, .off = off, .len = len, .old = old,
					.new = new };
}

static iso_err cut_read(cs_io *base, void *buf, size_t len, uint64_t off)
{
	cut_io *c = (cut_io *)base;
	pthread_mutex_lock(&c->lock);
	iso_err rc = c->inner->ops->read(c->inner, buf, len, off);
	pthread_mutex_unlock(&c->lock);
	CS_IO_COUNT(base->reads, 1);
	CS_IO_COUNT(base->bytes_read, len);
	return rc;
}

/*
 * A medium read stays one down to the backend (#355), so a scrub or a probe of a device under a
 * cut wrapper reads what the inner backend's direct descriptor reads, as through every other
 * wrapper (src/chunkstore/README, "Reads that must reach the medium"). It changes nothing, so it
 * logs no event.
 */
static iso_err cut_read_medium(cs_io *base, void *buf, size_t len, uint64_t off)
{
	cut_io *c = (cut_io *)base;
	pthread_mutex_lock(&c->lock);
	iso_err rc = cs_io_inner_read(c->inner, true, buf, len, off);
	pthread_mutex_unlock(&c->lock);
	CS_IO_COUNT(base->reads, 1);
	CS_IO_COUNT(base->bytes_read, len);
	return rc;
}

static iso_err cut_write(cs_io *base, const void *buf, size_t len, uint64_t off)
{
	cut_io *c = (cut_io *)base;
	pthread_mutex_lock(&c->lock);
	if (c->off) {
		pthread_mutex_unlock(&c->lock);
		CS_IO_ERR(base, true);
		return ISO_ERR_IO;
	}
	/* The pre-image first: once the write is made it is gone. A pre-image that cannot be read
	 * fails the write rather than log an event no cut could undo. */
	uint8_t *old = iso_xmalloc(len ? len : 1);
	iso_err rc = c->inner->ops->read(c->inner, old, len, off);
	if (rc == ISO_OK)
		rc = c->inner->ops->write(c->inner, buf, len, off);
	if (rc == ISO_OK) {
		uint8_t *copy = iso_xmalloc(len ? len : 1);
		memcpy(copy, buf, len);
		log_event(c, false, off, len, old, copy);
	} else {
		free(old);
	}
	pthread_mutex_unlock(&c->lock);
	CS_IO_COUNT(base->writes, 1);
	CS_IO_COUNT(base->bytes_written, len);
	if (rc != ISO_OK)
		CS_IO_ERR(base, true);
	return rc;
}

static iso_err cut_discard(cs_io *base, uint64_t off, uint64_t len)
{
	cut_io *c = (cut_io *)base;
	pthread_mutex_lock(&c->lock);
	if (c->off) {
		pthread_mutex_unlock(&c->lock);
		CS_IO_ERR(base, true);
		return ISO_ERR_IO;
	}
	uint8_t *old = iso_xmalloc(len ? (size_t)len : 1);
	iso_err rc = c->inner->ops->read(c->inner, old, (size_t)len, off);
	if (rc == ISO_OK)
		rc = cs_io_discard(c->inner, off, len);
	/* A backend that cannot discard changed nothing, so there is nothing to log. */
	if (rc == ISO_OK)
		log_event(c, true, off, len, old, NULL);
	else
		free(old);
	pthread_mutex_unlock(&c->lock);
	return rc;
}

/*
 * cut_flush
 *		Flush the inner backend, then retire what was logged before the flush began.
 *
 * `before_flush` runs first, then the log's length is noted, then `in_flush`, then the inner
 * flush without the lock. Only the noted prefix is retired, and only on success: an event logged
 * while the inner flush ran stays cuttable. A cut made by either hook or while the inner flush
 * ran fails the flush, so nothing is acknowledged on its word. A flush on a drive already cut
 * fails before `in_flush` and before the inner flush: a dead drive runs no part of a flush.
 */
static iso_err cut_flush(cs_io *base)
{
	cut_io *c = (cut_io *)base;
	CS_IO_COUNT(base->flushes, 1);

	if (c->opts.before_flush)
		c->opts.before_flush(base, c->opts.hook_arg);

	pthread_mutex_lock(&c->lock);
	if (c->off) {
		pthread_mutex_unlock(&c->lock);
		CS_IO_ERR(base, true);
		return ISO_ERR_IO;
	}
	/* The number of the first event this flush does not cover. */
	uint64_t covers_to = c->retired + c->n_ev;
	pthread_mutex_unlock(&c->lock);

	if (c->opts.in_flush)
		c->opts.in_flush(base, c->opts.hook_arg);

	iso_err rc = cs_io_flush(c->inner);

	pthread_mutex_lock(&c->lock);
	if (c->off) {
		rc = ISO_ERR_IO;
	} else if (rc == ISO_OK && !c->opts.flushes_lie) {
		/*
		 * Flushes overlap (cs_io.h): one that began later may have finished first and
		 * retired this one's events and some written after this one began. Counting from
		 * the front by a length noted at the start would then retire events no flush
		 * covered (#1128), so the cover is a number in the drive's whole sequence.
		 */
		size_t drop = 0;
		if (covers_to > c->retired)
			drop = (size_t)ISO_MIN(covers_to - c->retired, (uint64_t)c->n_ev);
		for (size_t i = 0; i < drop; i++)
			event_free(&c->ev[i]);
		memmove(c->ev, c->ev + drop, (c->n_ev - drop) * sizeof *c->ev);
		c->n_ev -= drop;
		c->retired += drop;
	}
	pthread_mutex_unlock(&c->lock);
	if (rc != ISO_OK)
		CS_IO_ERR(base, true);
	return rc;
}

/* Write the bytes of `e` back as the event found them. */
static iso_err undo_event(cut_io *c, const cut_event *e)
{
	return c->inner->ops->write(c->inner, e->old, (size_t)e->len, e->off);
}

/* Redo `e` whole, or (`torn`, a write of more than one unit) a subset of its units drawn from
 * `rng`, at least one kept and one lost so a tear is never a whole write in disguise. */
static iso_err redo_event(cut_io *c, const cut_event *e, bool torn, iso_rng *rng)
{
	if (e->discard)
		return cs_io_discard(c->inner, e->off, e->len);
	if (!torn)
		return c->inner->ops->write(c->inner, e->new, (size_t)e->len, e->off);
	/*
	 * The torn image: what the drive holds here now, with a subset of units from the new,
	 * written in one aligned write since the inner backend takes only whole blocks.
	 *
	 * NOTE: the base is read from the inner backend, not taken from e->old. The pre-image holds
	 * every earlier unflushed write to the range whatever the cut chose for it, so a tear built
	 * on it could never leave the flushed bytes beside this write's: the state a drive leaves
	 * when it destaged part of a later write and none of an earlier one (#1145).
	 * cs_io_zoned.c's conv_redo gets the same by patching only the kept sectors.
	 */
	uint64_t units = e->len / c->unit;
	uint64_t keep_one = iso_rng_below(rng, units);
	uint64_t lose_one = (keep_one + 1 + iso_rng_below(rng, units - 1)) % units;
	uint8_t *img = iso_xmalloc((size_t)e->len);
	iso_err rc = c->inner->ops->read(c->inner, img, (size_t)e->len, e->off);
	if (rc != ISO_OK) {
		free(img);
		return rc;
	}
	for (uint64_t u = 0; u < units; u++) {
		bool keep = u == keep_one || (u != lose_one && iso_rng_chance(rng, 0.5));
		if (keep)
			memcpy(img + u * c->unit, e->new + u * c->unit, c->unit);
	}
	rc = c->inner->ops->write(c->inner, img, (size_t)e->len, e->off);
	free(img);
	return rc;
}

/*
 * cs_io_cut_now
 *		Cut the power: from now on nothing lands, and the inner backend holds what the drive kept.
 *
 * Every event since the last flush is undone in reverse and the kept ones are redone in order,
 * as `cut` chooses. The inner backend is not flushed here; the test reopening it reads the bytes
 * through the same page cache. Safe from either hook and from any thread. Returns ISO_ERR_BUSY
 * when the power is already off, ISO_ERR_INVAL for a NAMED index past the log (nothing is
 * applied then, and the power stays on), or the first error of an inner write or of the read a
 * tear builds on (the device is off and its bytes undefined: the test has failed). `res`, when
 * not NULL, says what was chosen.
 */
iso_err cs_io_cut_now(cs_io *base, const cs_cut *cut, cs_cut_result *res)
{
	ISO_ASSERT(base->ops->read == cut_read);
	cut_io *c = (cut_io *)base;
	cs_cut_result r = { 0 };
	pthread_mutex_lock(&c->lock);
	if (c->off) {
		pthread_mutex_unlock(&c->lock);
		return ISO_ERR_BUSY;
	}
	size_t n = c->n_ev;
	/* 0 lost, 1 kept, 2 torn */
	uint8_t *fate = iso_xcalloc(n ? n : 1, 1);
	iso_rng rng;
	iso_rng_seed(&rng, cut->seed);
	if (cut->mode == CS_CUT_NAMED) {
		for (size_t k = 0; k < cut->keep_count; k++) {
			if (cut->keep[k] >= n) {
				pthread_mutex_unlock(&c->lock);
				free(fate);
				return ISO_ERR_INVAL;
			}
			fate[cut->keep[k]] = 1;
		}
	} else if (cut->mode == CS_CUT_SUBSET) {
		/* How much of the window the drive had destaged is itself drawn, so a seed set
		 * reaches cuts that keep almost nothing and ones that keep almost everything. */
		double p = (double)(1 + iso_rng_below(&rng, 7)) / 8.0;
		for (size_t i = 0; i < n; i++) {
			const cut_event *e = &c->ev[i];
			bool tearable = !e->discard && e->len / c->unit > 1;
			if (tearable && iso_rng_chance(&rng, 0.25))
				fate[i] = 2;
			else
				fate[i] = iso_rng_chance(&rng, p) ? 1 : 0;
		}
	}
	c->off = true;

	iso_err rc = ISO_OK;
	for (size_t i = n; i-- > 0 && rc == ISO_OK;)
		rc = undo_event(c, &c->ev[i]);
	for (size_t i = 0; i < n && rc == ISO_OK; i++) {
		r.events++;
		if (fate[i] == 0) {
			r.lost++;
			r.discards_lost += c->ev[i].discard;
			continue;
		}
		if (fate[i] == 2)
			r.torn++;
		else
			r.kept++;
		rc = redo_event(c, &c->ev[i], fate[i] == 2, &rng);
	}
	for (size_t i = 0; i < n; i++)
		event_free(&c->ev[i]);
	c->n_ev = 0;
	c->retired += n;
	pthread_mutex_unlock(&c->lock);
	free(fate);
	if (rc != ISO_OK)
		LOG_WARN("cut: the inner backend failed while applying the cut: %s",
			 iso_strerr(rc));
	if (res)
		*res = r;
	return rc;
}

/*
 * cs_io_cut_pending
 *		How many writes and discards no flush has covered: what a cut now may lose.
 *
 * Index k of a CS_CUT_NAMED keep list names the k-th of these, oldest first. Takes the
 * wrapper's lock, so any thread may ask; the answer is stale as soon as another thread writes or
 * a flush finishes. 0 after a cut. `base` must be a cs_io_cut_wrap handle.
 */
uint64_t cs_io_cut_pending(cs_io *base)
{
	ISO_ASSERT(base->ops->read == cut_read);
	cut_io *c = (cut_io *)base;
	pthread_mutex_lock(&c->lock);
	uint64_t n = c->n_ev;
	pthread_mutex_unlock(&c->lock);
	return n;
}

/*
 * cs_io_cut_is_off
 *		Whether the power has been cut: true from cs_io_cut_now's start for the handle's life.
 *
 * Once true, writes, discards and flushes fail with ISO_ERR_IO and reads still answer. Takes the
 * wrapper's lock. `base` must be a cs_io_cut_wrap handle.
 */
bool cs_io_cut_is_off(cs_io *base)
{
	ISO_ASSERT(base->ops->read == cut_read);
	cut_io *c = (cut_io *)base;
	pthread_mutex_lock(&c->lock);
	bool off = c->off;
	pthread_mutex_unlock(&c->lock);
	return off;
}

static iso_err cut_zone_wp(cs_io *base, uint64_t off, uint64_t *wp)
{
	return cs_io_zone_wp(((cut_io *)base)->inner, off, wp);
}

static iso_err cut_room(cs_io *base, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	return cs_io_room(((cut_io *)base)->inner, avail, total, grow);
}

static uint64_t cut_size(cs_io *base)
{
	return cs_io_size(((cut_io *)base)->inner);
}

static void cut_close(cs_io *base)
{
	cut_io *c = (cut_io *)base;
	for (size_t i = 0; i < c->n_ev; i++)
		event_free(&c->ev[i]);
	free(c->ev);
	pthread_mutex_destroy(&c->lock);
	cs_io_close(c->inner);
	free(c);
}

static const cs_io_ops cut_ops = {
	.name = "cut",
	.read = cut_read,
	.read_medium = cut_read_medium,
	.write = cut_write,
	.flush = cut_flush,
	.discard = cut_discard,
	.zone_wp = cut_zone_wp,
	.room = cut_room,
	.size = cut_size,
	.close = cut_close,
};

/*
 * cs_io_cut_wrap
 *		Wrap `inner` so a test can cut the power over it.
 *
 * Takes ownership of `inner`: closing the wrapper closes it. A zoned inner backend is refused
 * (NULL, `inner` closed): its sequential zones are cs_io_zoned's business, whose cut keeps a
 * prefix per zone, and an undo that rewrote below a write pointer would break the drive's rule.
 * A `cut_sector` that is not a power of two at most the block size is refused the same way.
 */
cs_io *cs_io_cut_wrap(cs_io *inner, const cs_io_cut_opts *opts)
{
	cs_io_cut_opts o = opts ? *opts : (cs_io_cut_opts){ 0 };
	uint32_t unit = o.cut_sector ? o.cut_sector : inner->block_size;
	if (inner->zoned != CS_ZONED_NONE || unit == 0 || (unit & (unit - 1)) != 0 ||
	    unit > inner->block_size) {
		LOG_ERR("cut: refused: %s", inner->zoned != CS_ZONED_NONE
						      ? "a zoned backend takes cs_io_zoned_wrap"
						      : "cut_sector must be a power of two at most "
							"the block size");
		cs_io_close(inner);
		return NULL;
	}
	cut_io *c = iso_xcalloc(1, sizeof *c);
	c->base.ops = &cut_ops;
	c->base.block_size = inner->block_size;
	c->base.read_only = inner->read_only;
	c->inner = inner;
	c->opts = o;
	c->unit = unit;
	pthread_mutex_init(&c->lock, NULL);
	return &c->base;
}

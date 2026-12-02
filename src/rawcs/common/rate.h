/* SPDX-License-Identifier: AGPL-3.0-only */
/* A rate that is measured rather than configured (plan section 15a).
 *
 * The same small piece of arithmetic serves two different questions, and the difference between
 * them is the whole reason this has two entry points rather than one:
 *
 *   `iso_rate_note_busy` divides bytes by the time actually spent *doing* the work. That is an
 *   estimate of **capacity**: a disk that moved 8 MiB during a second in which it was asked for
 *   8 MiB is not a disk that can only do 8 MiB/s. It is only sound where the work is serialised,
 *   so the busy spans cannot overlap and be counted twice.
 *
 *   `iso_rate_note_wall` divides bytes by wall time. That is **achieved throughput** and it is a
 *   lower bound on what the path can do -- a link nobody is pushing looks slow, and honestly so.
 *   It is the right measure where "busy" is not observable, which for a socket it is not.
 *
 * Both keep the peak of the last two half-windows, which is a sliding maximum in constant state: a
 * path that was fast five minutes ago is still a path that can go that fast, and one that has
 * slowed for good stops being credited for what it used to do.
 *
 * What it refuses to believe matters as much as what it measures. A bucket counts only when there
 * was enough work in it to mean anything; extrapolating a gigabyte a second from one 4 KiB read
 * that hit a cache is exactly the confident nonsense a measured value exists to replace. Something
 * nobody has asked to do anything has *no* rate and says so -- `samples == 0`, which is a
 * different answer from slow and has to stay one. And anything past the ceiling is a device or a
 * link lying rather than being fast, because a measurement that can run away takes the cluster
 * with it.
 *
 * The clock is the caller's. A rate that can only be exercised by waiting out real seconds is a
 * rate nobody writes a test for.
 */
#ifndef ISO_COMMON_RATE_H
#define ISO_COMMON_RATE_H

#include <stdint.h>

#define ISO_RATE_BUCKET_NS (1000ull * 1000000ull)        /* one second of wall clock */
#define ISO_RATE_HALF_WINDOW_NS (300ull * 1000000000ull) /* five minutes */
#define ISO_RATE_MIN_BYTES (256u << 10)
#define ISO_RATE_MIN_BUSY_NS (10ull * 1000000ull)
#define ISO_RATE_MAX (100ull << 30) /* 100 GiB/s: past here it is lying, not fast */

typedef struct {
	uint64_t bucket_start_ns;
	uint64_t bucket_bytes;
	uint64_t bucket_busy_ns;
	uint64_t half_start_ns;
	uint64_t peak_now;  /* best bytes/s seen in this half-window */
	uint64_t peak_prev; /* and in the one before it */
	uint64_t samples;   /* buckets that carried enough work to believe */
	uint64_t busy_ns;   /* total time spent working, for anyone asking how much evidence there is */
	uint64_t bytes;     /* and the total bytes noted, busy or wall, for the same */
} iso_rate;

/* Close the bucket that has just run out, if it earned a place. `span_ns` is what the bytes are
 * divided by: busy time or wall time, whichever the caller measured. */
static inline void iso_rate__close(iso_rate *r, uint64_t span_ns, uint64_t now)
{
	if (r->bucket_bytes >= ISO_RATE_MIN_BYTES && span_ns >= ISO_RATE_MIN_BUSY_NS) {
		uint64_t rate = r->bucket_bytes * 1000000000ull / span_ns;
		if (rate > ISO_RATE_MAX)
			rate = ISO_RATE_MAX;
		if (rate > r->peak_now)
			r->peak_now = rate;
		r->samples++;
	}
	r->bucket_bytes = 0;
	r->bucket_busy_ns = 0;
	r->bucket_start_ns = now;

	if (now - r->half_start_ns >= ISO_RATE_HALF_WINDOW_NS) {
		r->peak_prev = r->peak_now;
		r->peak_now = 0;
		r->half_start_ns = now;
	}
}

static inline void iso_rate__start(iso_rate *r, uint64_t now)
{
	if (!r->bucket_start_ns) {
		r->bucket_start_ns = now;
		r->half_start_ns = now;
	}
}

/* Capacity: bytes over the time spent moving them. Only where the work is serialised. */
static inline void iso_rate_note_busy(iso_rate *r, uint64_t bytes, uint64_t busy_ns, uint64_t now)
{
	iso_rate__start(r, now);
	r->bucket_bytes += bytes;
	r->bytes += bytes;
	r->bucket_busy_ns += busy_ns;
	r->busy_ns += busy_ns;
	if (now - r->bucket_start_ns >= ISO_RATE_BUCKET_NS)
		iso_rate__close(r, r->bucket_busy_ns, now);
}

/* Achieved throughput: bytes over wall time. A lower bound on what the path can do. */
static inline void iso_rate_note_wall(iso_rate *r, uint64_t bytes, uint64_t now)
{
	iso_rate__start(r, now);
	r->bucket_bytes += bytes;
	r->bytes += bytes;
	uint64_t span = now - r->bucket_start_ns;
	if (span >= ISO_RATE_BUCKET_NS)
		iso_rate__close(r, span, now);
}

/* The rate in force, or 0 when nothing has asked for enough work to tell. */
static inline uint64_t iso_rate_peak(const iso_rate *r)
{
	return r->peak_now > r->peak_prev ? r->peak_now : r->peak_prev;
}

#endif /* ISO_COMMON_RATE_H */

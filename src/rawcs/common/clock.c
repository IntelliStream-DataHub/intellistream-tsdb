/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/clock.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/timex.h>
#include <time.h>

#include <stdlib.h>

#ifdef ISO_DEBUG
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>
#endif

#include "common/util.h"

static uint64_t process_start_ns;

static inline uint64_t ts_to_ns(const struct timespec *ts)
{
	return (uint64_t)ts->tv_sec * ISO_NS_PER_SEC + (uint64_t)ts->tv_nsec;
}

#ifdef ISO_DEBUG
/* ---- the clock seams (plan 28y, section 7): a debug build's, read from the environment once,
 * at load (and again by `iso_clock_test_reload`); off, each costs one relaxed load. ----
 *
 * ISO_TEST_CLOCK_OFFSET_FILE: a file holding a signed number of milliseconds added to the wall
 * clock, re-read every 100 ms, so a scenario steps one node's clock mid-run; no file, no offset.
 *
 * ISO_TEST_CLOCK_STOP_FILE: while the file exists the monotonic clock stands still, as it does
 * across a host's suspend; afterwards it runs at real time minus the span it stood, never
 * backwards. CLOCK_BOOTTIME is untouched, as a suspend leaves it. Looked for every 10 ms.
 *
 * ISO_TEST_CLOCK_PAUSE_FILE: while the file exists both the monotonic clock and CLOCK_BOOTTIME
 * stand still, as a hypervisor's `stop` leaves a guest, and the wall clock runs on. A guest's own
 * wall clock stands still too and is not caught up on `cont` (measured under QEMU/KVM, the review
 * of plan 28y section 8d, R1); what the seam shows is the pause followed by a step of the wall
 * clock to the true time -- the guest agent's `guest-set-time` (`virsh domtime --sync`) or a time
 * daemon's step -- the one case section 8d can see. So `realtime - boottime` jumps by the pause.
 * Looked for every 10 ms, like the stop file.
 *
 * NOTE: the two holds add up. A scenario uses one or the other; with both files present at once
 * the monotonic clock would lose the overlap twice. */
static char seam_offset_file[512];
static atomic_bool seam_offset_on;
static atomic_llong seam_offset_ns;
static atomic_ullong seam_offset_read_at;

/*
 * A held clock: the span a seam file has existed, measured on the real monotonic clock and again
 * on the real CLOCK_BOOTTIME. All of every hold's fields are under seam_hold_lock.
 *
 * NOTE: the BOOTTIME pair is not the monotonic pair re-based. A held BOOTTIME must read the same
 * nanosecond every time, and `boot - (real - began)` with `boot` and `real` read at two moments
 * moves by the gap between the two reads (tens of ns, more on a loaded host), so a held clock
 * ran forwards and a test asserting it stood still failed under the parallel debug suite. Each
 * clock is measured against a mark taken on itself: `began_boot - span_boot` is constant.
 */
typedef struct seam_hold {
	char file[512];
	atomic_bool on;	     /* a file is named; read without the lock on every clock read */
	uint64_t began;	     /* real monotonic when the current hold began; 0 = running */
	uint64_t span;	     /* every finished hold's length, on the monotonic clock */
	uint64_t began_boot; /* real CLOCK_BOOTTIME when the current hold began (began != 0) */
	uint64_t span_boot;  /* every finished hold's length, on CLOCK_BOOTTIME */
	uint64_t checked;    /* real monotonic of the last look for the file */
} seam_hold;

static pthread_mutex_t seam_hold_lock = PTHREAD_MUTEX_INITIALIZER;
static seam_hold seam_stop, seam_pause;
static uint64_t seam_mono_last; /* the last values handed out: neither clock runs backwards */
static uint64_t seam_boot_last;

static uint64_t raw_monotonic(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts_to_ns(&ts);
}

static uint64_t raw_boottime(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_BOOTTIME, &ts);
	return ts_to_ns(&ts);
}

void iso_clock_test_reload(void)
{
	const char *o = getenv(ISO_TEST_CLOCK_OFFSET_ENV);
	const char *st = getenv(ISO_TEST_CLOCK_STOP_ENV);
	const char *pa = getenv(ISO_TEST_CLOCK_PAUSE_ENV);
	iso_strlcpy(seam_offset_file, o ? o : "", sizeof seam_offset_file);
	atomic_store(&seam_offset_ns, 0);
	atomic_store(&seam_offset_read_at, 0);
	pthread_mutex_lock(&seam_hold_lock);
	iso_strlcpy(seam_stop.file, st ? st : "", sizeof seam_stop.file);
	iso_strlcpy(seam_pause.file, pa ? pa : "", sizeof seam_pause.file);
	seam_stop.began = seam_stop.span = seam_stop.checked = 0;
	seam_pause.began = seam_pause.span = seam_pause.checked = 0;
	seam_stop.began_boot = seam_stop.span_boot = 0;
	seam_pause.began_boot = seam_pause.span_boot = 0;
	seam_mono_last = seam_boot_last = 0;
	pthread_mutex_unlock(&seam_hold_lock);
	atomic_store(&seam_offset_on, seam_offset_file[0] != 0);
	atomic_store(&seam_stop.on, seam_stop.file[0] != 0);
	atomic_store(&seam_pause.on, seam_pause.file[0] != 0);
}

bool iso_clock_test_seams(void)
{
	return atomic_load_explicit(&seam_offset_on, memory_order_relaxed) ||
	       atomic_load_explicit(&seam_stop.on, memory_order_relaxed) ||
	       atomic_load_explicit(&seam_pause.on, memory_order_relaxed);
}

static int64_t seam_offset(void)
{
	uint64_t now = raw_monotonic();
	unsigned long long at = atomic_load(&seam_offset_read_at);
	if ((at == 0 || now - at >= 100 * ISO_NS_PER_MS) &&
	    atomic_compare_exchange_strong(&seam_offset_read_at, &at, now)) {
		long long ms = 0;
		FILE *f = fopen(seam_offset_file, "r");
		if (f) {
			if (fscanf(f, "%lld", &ms) != 1)
				ms = 0;
			fclose(f);
		}
		atomic_store(&seam_offset_ns, ms * (long long)ISO_NS_PER_MS);
	}
	return (int64_t)atomic_load(&seam_offset_ns);
}

/*
 * seam_held
 *		How long a hold has held its clock in all, up to `real` (the real monotonic clock).
 *
 * Caller holds seam_hold_lock. Looks for the file at most every 10 ms, so a hold begins and ends
 * within that of the file's creation and removal. 0 for a hold whose seam is off. Also keeps the
 * hold's marks on CLOCK_BOOTTIME (began_boot, span_boot), which seam_boottime reads.
 */
static uint64_t seam_held(seam_hold *h, uint64_t real)
{
	if (!atomic_load_explicit(&h->on, memory_order_relaxed))
		return 0;
	if (h->checked == 0 || real - h->checked >= 10 * ISO_NS_PER_MS) {
		h->checked = real;
		bool held = access(h->file, F_OK) == 0;
		if (held && !h->began) {
			h->began = real;
			h->began_boot = raw_boottime();
		} else if (!held && h->began) {
			h->span += real - h->began;
			h->span_boot += raw_boottime() - h->began_boot;
			h->began = 0;
		}
	}
	return h->span + (h->began ? real - h->began : 0);
}

/* The seamed monotonic clock: real less every stop and pause, never backwards. */
static uint64_t seam_monotonic(uint64_t real)
{
	pthread_mutex_lock(&seam_hold_lock);
	uint64_t v = real - seam_held(&seam_stop, real) - seam_held(&seam_pause, real);
	if (v < seam_mono_last)
		v = seam_mono_last;
	seam_mono_last = v;
	pthread_mutex_unlock(&seam_hold_lock);
	return v;
}

/* The seamed CLOCK_BOOTTIME: real less every pause (a stop is a suspend, which BOOTTIME counts). */
static uint64_t seam_boottime(uint64_t boot)
{
	uint64_t real = raw_monotonic();
	pthread_mutex_lock(&seam_hold_lock);
	(void)seam_held(&seam_pause, real);
	uint64_t held = seam_pause.span_boot;
	if (seam_pause.began)
		held += boot > seam_pause.began_boot ? boot - seam_pause.began_boot : 0;
	uint64_t v = boot - held;
	if (v < seam_boot_last)
		v = seam_boot_last;
	seam_boot_last = v;
	pthread_mutex_unlock(&seam_hold_lock);
	return v;
}
#endif

uint64_t iso_now_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
#ifdef ISO_DEBUG
	if (atomic_load_explicit(&seam_stop.on, memory_order_relaxed) ||
	    atomic_load_explicit(&seam_pause.on, memory_order_relaxed))
		return seam_monotonic(ts_to_ns(&ts));
#endif
	return ts_to_ns(&ts);
}

uint64_t iso_boottime_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_BOOTTIME, &ts);
#ifdef ISO_DEBUG
	if (atomic_load_explicit(&seam_pause.on, memory_order_relaxed))
		return seam_boottime(ts_to_ns(&ts));
#endif
	return ts_to_ns(&ts);
}

uint64_t iso_now_coarse_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
	return ts_to_ns(&ts);
}

uint64_t iso_realtime_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_REALTIME, &ts);
#ifdef ISO_DEBUG
	if (atomic_load_explicit(&seam_offset_on, memory_order_relaxed))
		return (uint64_t)((int64_t)ts_to_ns(&ts) + seam_offset());
#endif
	return ts_to_ns(&ts);
}

void iso_sleep_ns(uint64_t ns)
{
	struct timespec req = {
		.tv_sec = (time_t)(ns / ISO_NS_PER_SEC),
		.tv_nsec = (long)(ns % ISO_NS_PER_SEC),
	};
	struct timespec rem;
	while (nanosleep(&req, &rem) < 0 && errno == EINTR)
		req = rem;
}

char *iso_fmt_duration(char *buf, size_t bufsize, uint64_t ns)
{
	if (ns < ISO_NS_PER_US)
		snprintf(buf, bufsize, "%lluns", (unsigned long long)ns);
	else if (ns < ISO_NS_PER_MS)
		snprintf(buf, bufsize, "%.1fus", (double)ns / (double)ISO_NS_PER_US);
	else if (ns < ISO_NS_PER_SEC)
		snprintf(buf, bufsize, "%.1fms", (double)ns / (double)ISO_NS_PER_MS);
	else if (ns < 60 * ISO_NS_PER_SEC)
		snprintf(buf, bufsize, "%.2fs", (double)ns / (double)ISO_NS_PER_SEC);
	else {
		uint64_t secs = ns / ISO_NS_PER_SEC;
		if (secs < 3600)
			snprintf(buf, bufsize, "%llum%llus", (unsigned long long)(secs / 60),
				 (unsigned long long)(secs % 60));
		else if (secs < 86400)
			snprintf(buf, bufsize, "%lluh%llum", (unsigned long long)(secs / 3600),
				 (unsigned long long)(secs % 3600 / 60));
		else
			snprintf(buf, bufsize, "%llud%lluh", (unsigned long long)(secs / 86400),
				 (unsigned long long)(secs % 86400 / 3600));
	}
	return buf;
}

#ifdef ISO_DEBUG
/* ISO_TEST_CLOCK_SYNC_FILE's answer, when the variable names a file that exists. */
static bool seam_sync(iso_clock_sync *out)
{
	const char *path = getenv(ISO_TEST_CLOCK_SYNC_ENV);
	FILE *f = path && *path ? fopen(path, "r") : NULL;
	if (!f)
		return false;
	*out = (iso_clock_sync){ .read = true };
	char word[64];
	while (fscanf(f, "%63s", word) == 1) {
		char *eq = strchr(word, '=');
		if (!eq)
			continue;
		*eq = 0;
		long long v = strtoll(eq + 1, NULL, 0);
		if (strcmp(word, "state") == 0)
			out->state = (int)v;
		else if (strcmp(word, "status") == 0)
			out->status = (int)v;
		else if (strcmp(word, "maxerror_us") == 0)
			out->maxerror_us = v < 0 ? 0 : (uint64_t)v;
		else if (strcmp(word, "esterror_us") == 0)
			out->esterror_us = v < 0 ? 0 : (uint64_t)v;
	}
	fclose(f);
	return true;
}
#endif

void iso_clock_sync_read(iso_clock_sync *out)
{
#ifdef ISO_DEBUG
	if (seam_sync(out))
		return;
#endif
	struct timex tx;
	memset(&tx, 0, sizeof tx); /* modes = 0: read only */
	int state = adjtimex(&tx);
	if (state < 0) {
		*out = (iso_clock_sync){ .err = errno };
		return;
	}
	*out = (iso_clock_sync){ .read = true,
				 .state = state,
				 .status = tx.status,
				 .maxerror_us = tx.maxerror < 0 ? 0 : (uint64_t)tx.maxerror,
				 .esterror_us = tx.esterror < 0 ? 0 : (uint64_t)tx.esterror };
}

bool iso_clock_sync_judge(const iso_clock_sync *s, uint64_t max_error_ms, char *why,
			  size_t why_size)
{
	if (!s->read) {
		snprintf(why, why_size, "the kernel's clock state could not be read (adjtimex: %s)",
			 strerror(s->err));
		return true;
	}
	if (s->status & STA_UNSYNC) {
		snprintf(why, why_size, "the kernel says the clock is not synchronised (STA_UNSYNC)");
		return false;
	}
	if (s->state == TIME_ERROR) {
		snprintf(why, why_size, "the kernel says the clock is in error (TIME_ERROR)");
		return false;
	}
	if (s->maxerror_us > max_error_ms * 1000ull) {
		snprintf(why, why_size,
			 "the kernel bounds the clock's error at %llu ms, above the %llu ms allowed "
			 "([mds] clock_max_error_ms)",
			 (unsigned long long)(s->maxerror_us / 1000),
			 (unsigned long long)max_error_ms);
		return false;
	}
	snprintf(why, why_size, "synchronised (maxerror %llu ms, esterror %llu ms)",
		 (unsigned long long)(s->maxerror_us / 1000),
		 (unsigned long long)(s->esterror_us / 1000));
	return true;
}

static int i64_order(const void *a, const void *b)
{
	int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
	return (x > y) - (x < y);
}

static uint64_t i64_size(int64_t x)
{
	return x < 0 ? -(uint64_t)x : (uint64_t)x;
}

int64_t iso_clock_median(int64_t *v, unsigned n)
{
	if (n < 3)
		return 0;
	qsort(v, n, sizeof *v, i64_order);
	if (n & 1)
		return v[n / 2];
	int64_t lo = v[n / 2 - 1], hi = v[n / 2];
	return i64_size(hi) < i64_size(lo) ? hi : lo;
}

void iso_clock_estimate_set(iso_clock_estimate *e, int64_t skew_ns, uint64_t rtbt_ns)
{
	e->known = true;
	e->skew_ns = skew_ns;
	e->rtbt_ns = rtbt_ns;
}

int64_t iso_clock_estimate_now(const iso_clock_estimate *e, uint64_t rtbt_now)
{
	if (!e->known)
		return 0;
	/* Unsigned: a skew read from a peer's bytes is any 64 bits, and a signed sum could overflow. */
	return (int64_t)((uint64_t)e->skew_ns + (rtbt_now - e->rtbt_ns));
}

bool iso_clock_guard_judge(const iso_clock_estimate *e, uint64_t rtbt_now, uint64_t bound_ns,
			   char *why, size_t why_size)
{
	if (why_size)
		why[0] = '\0';
	int64_t est = iso_clock_estimate_now(e, rtbt_now);
	if (i64_size(est) <= bound_ns)
		return false;
	snprintf(why, why_size,
		 "its clock is %llu s %s the cluster's median clock, past the guard's bound of "
		 "%llu s",
		 (unsigned long long)(i64_size(est) / ISO_NS_PER_SEC), est > 0 ? "ahead of" : "behind",
		 (unsigned long long)(bound_ns / ISO_NS_PER_SEC));
	return true;
}

/*
 * iso_clock_fence_judge
 *		Say whether a storage node's clock lets it take chunk writes.
 *
 * Unknown until the estimate has been measured once, and past when it is more than `bound_ns`
 * from the cluster's clock either way; at the bound it is still open, as MDS_CLOCK_SKEW is still a
 * WARN there. The estimate is carried forward on `realtime - boottime`, so a step of this node's
 * wall clock closes the fence on the next judgement, not on the next heartbeat ack. Pure: the
 * caller publishes the verdict.
 */
iso_clock_fence iso_clock_fence_judge(const iso_clock_estimate *e, uint64_t rtbt_now,
				      uint64_t bound_ns, int64_t *est_ns)
{
	*est_ns = iso_clock_estimate_now(e, rtbt_now);
	if (!e->known)
		return ISO_CLOCK_FENCE_UNKNOWN;
	return i64_size(*est_ns) > bound_ns ? ISO_CLOCK_FENCE_PAST : ISO_CLOCK_FENCE_OPEN;
}

/*
 * iso_clock_rtbt_ns
 *		The wall clock's distance from CLOCK_BOOTTIME, now, and that BOOTTIME.
 *
 * The two clocks are read one after the other, so a thread preempted between the reads would see
 * a jump that never was -- under ASan on a loaded host, more than the 25 ms a jump must exceed.
 * BOOTTIME is read on both sides of the wall clock and the pair is taken when they are less than
 * 1 ms apart; after four tries the last pair is taken anyway, the caller's slack being the rest.
 * Any thread.
 */
int64_t iso_clock_rtbt_ns(uint64_t *boot_ns)
{
	uint64_t b1 = 0, r = 0, b2 = 0;
	for (unsigned tries = 0; tries < 4; tries++) {
		b1 = iso_boottime_ns();
		r = iso_realtime_ns();
		b2 = iso_boottime_ns();
		if (b2 - b1 < ISO_NS_PER_MS)
			break;
	}
	*boot_ns = b2;
	return (int64_t)(r - b2);
}

/*
 * iso_clock_jumped
 *		Say whether the wall clock jumped against CLOCK_BOOTTIME between two samples.
 *
 * Only a step of the wall clock moves `realtime - boottime`: clock_settime, adjtimex's
 * ADJ_SETOFFSET, a leap second. A slew changes the rate the two clocks share, and a host's suspend
 * adds its length to both. A hypervisor's pause stops BOOTTIME and the wall clock alike in the
 * guest, and kvmclock does not catch the wall clock up on `cont` (measured, the review of section
 * 8d, R1), so a pause shows here only when something steps the guest's wall clock after it: the
 * guest agent's `guest-set-time`, or a time daemon allowed to step at any time. The slack, 25 ms
 * plus 1/8 of the BOOTTIME elapsed, absorbs a preemption between the reads of the two clocks; no
 * slew can reach it. Pure (plan 28y, section 8d).
 */
bool iso_clock_jumped(int64_t rtbt_then, uint64_t boot_then, int64_t rtbt_now, uint64_t boot_now)
{
	uint64_t elapsed = boot_now > boot_then ? boot_now - boot_then : 0;
	uint64_t slack = ISO_CLOCK_JUMP_SLACK_NS + elapsed / 8;
	int64_t d = rtbt_now - rtbt_then;
	uint64_t mag = d < 0 ? 0 - (uint64_t)d : (uint64_t)d;
	return mag > slack;
}

uint64_t iso_process_start_ns(void)
{
	return process_start_ns;
}

/*
 * iso_cpu_process_ns, iso_cpu_thread_ns
 *		CPU time used by the process, or by the calling thread.
 *
 * The kernel's CPU-time clocks, rather than a parse of /proc/self/stat: they count in nanoseconds
 * rather than in clock ticks, need no text parsed out of a line whose second field is a command
 * name of any bytes, and are one system call. Never on a hot path: the Raft view reads them once
 * per operator read (plan 12b), and a rate is formed by the page from two reads.
 */
static uint64_t cpu_clock_ns(clockid_t id)
{
	struct timespec ts;
	if (clock_gettime(id, &ts) != 0)
		return 0;
	return ts_to_ns(&ts);
}

uint64_t iso_cpu_process_ns(void)
{
	return cpu_clock_ns(CLOCK_PROCESS_CPUTIME_ID);
}

uint64_t iso_cpu_thread_ns(void)
{
	return cpu_clock_ns(CLOCK_THREAD_CPUTIME_ID);
}

__attribute__((constructor)) static void clock_init(void)
{
#ifdef ISO_DEBUG
	iso_clock_test_reload();
#endif
	process_start_ns = iso_now_ns();
}

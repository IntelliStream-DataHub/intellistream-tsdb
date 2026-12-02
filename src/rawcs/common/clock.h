/* SPDX-License-Identifier: AGPL-3.0-only */
/* Time sources.
 *
 * Every timeout, timer and duration in the daemon is measured on CLOCK_MONOTONIC, which no step of
 * the wall clock moves. CLOCK_REALTIME is used for values that are stored, compared across nodes
 * or shown to humans (command stamps, mtime, log timestamps), and every node is required to run an
 * NTP client (plan 28y, README "Operating requirements"). The one exception is the metadata group's
 * raft clock and the lease reads that rest on it: those run on CLOCK_BOOTTIME, which keeps counting
 * while the host is suspended, where MONOTONIC stops (plan 28y, section 5). A hypervisor's pause
 * of a guest stops both, and is outside the lease's proof.
 */
#ifndef ISO_COMMON_CLOCK_H
#define ISO_COMMON_CLOCK_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define ISO_NS_PER_US 1000ULL
#define ISO_NS_PER_MS 1000000ULL
#define ISO_NS_PER_SEC 1000000000ULL

/* Monotonic nanoseconds since an arbitrary epoch. Never goes backwards and no step moves it; the
 * time daemon does slew its rate (by up to 83333 ppm under chrony), and it stops while the host is
 * suspended. */
uint64_t iso_now_ns(void);

/* CLOCK_BOOTTIME: as iso_now_ns(), slewed the same way, but it counts the time the host spent
 * suspended. What the metadata group's raft core and its lease run on (plan 28y): a lease measured
 * on a clock that stops in a suspend would outlive the leader's term. */
uint64_t iso_boottime_ns(void);

/* Like iso_now_ns() but reads CLOCK_MONOTONIC_COARSE: ~1 ms resolution for a fraction of the
 * cost. Use for bookkeeping that does not need precision (rate limiter buckets, log throttles). */
uint64_t iso_now_coarse_ns(void);

/* Wall-clock nanoseconds since the Unix epoch. For stored timestamps and display only. */
uint64_t iso_realtime_ns(void);

/* Sleep at least `ns`, restarting across signals. */
void iso_sleep_ns(uint64_t ns);

/* Milliseconds remaining until `deadline_ns`, clamped at 0. Handy for poll-style timeouts. */
static inline uint64_t iso_deadline_ms(uint64_t now_ns, uint64_t deadline_ns)
{
	return deadline_ns > now_ns ? (deadline_ns - now_ns) / ISO_NS_PER_MS : 0;
}

/* True when `deadline_ns` has passed. Written as a subtraction so it stays correct if the
 * monotonic clock ever wraps. */
static inline bool iso_deadline_passed(uint64_t now_ns, uint64_t deadline_ns)
{
	return (int64_t)(now_ns - deadline_ns) >= 0;
}

/* Format `ns` as a short human duration ("1.5s", "250ms", "3m20s") into `buf`; returns `buf`. */
char *iso_fmt_duration(char *buf, size_t bufsize, uint64_t ns);

/* Nanosecond timestamp of the process start, captured by a constructor. Used for uptime. */
uint64_t iso_process_start_ns(void);

/* CPU time, in nanoseconds, that this whole process has used (CLOCK_PROCESS_CPUTIME_ID): every
 * thread's user and system time. Any thread may call it. 0 if the clock will not answer. */
uint64_t iso_cpu_process_ns(void);

/* CPU time, in nanoseconds, that the CALLING thread has used (CLOCK_THREAD_CPUTIME_ID). To read
 * another loop's thread, run the call on that loop -- which is how the Raft view reads the
 * metadata worker's (plan 12b). 0 if the clock will not answer. */
uint64_t iso_cpu_thread_ns(void);

/* What the kernel says of the wall clock's synchronisation (plan 28y, section 2): `adjtimex()` with
 * `modes = 0`, which changes nothing and needs no privilege or NTP daemon of a particular make. */
typedef struct {
	bool read;	      /* false: the call failed, `err` is its errno and nothing else is set */
	int err;
	int state;	      /* TIME_OK (0) .. TIME_ERROR (5) */
	int status;	      /* the STA_* bits */
	uint64_t maxerror_us; /* the kernel's bound on the clock's error */
	uint64_t esterror_us; /* and its estimate of it */
} iso_clock_sync;

/* Read it. In a debug build, ISO_TEST_CLOCK_SYNC_FILE naming a file that exists answers instead:
 * `state=N status=N maxerror_us=N esterror_us=N` (any of them missing is 0; numbers in C syntax, so
 * `status=0x40` works). */
void iso_clock_sync_read(iso_clock_sync *out);

/* Whether the clock counts as synchronised: false for STA_UNSYNC, for state TIME_ERROR or for a
 * maxerror above `max_error_ms`, the first of them in `why`. A read that failed says nothing either
 * way and counts as synchronised, `why` naming the failure: an unknown is not a refusal to lead. */
bool iso_clock_sync_judge(const iso_clock_sync *s, uint64_t max_error_ms, char *why,
			  size_t why_size);

/* The cluster's clock as a leader sees it (plan 28y, section 4): the median of `n` clocks, each an
 * offset from this one (a node's wall clock minus this clock's; the caller counts its own as one
 * of them, at 0). With an even count it is the middle value nearer 0 (the lower on a tie), and
 * with fewer than three clocks it is 0: two clocks cannot say which of them is wrong. Sorts `v`. */
int64_t iso_clock_median(int64_t *v, unsigned n);

/* The clock guard's estimate of this clock against the cluster's median (plan 28y, section 4): the
 * last skew measured (this clock minus the median's; a follower's from a heartbeat ack, a leader's
 * from its own median) with `realtime - boottime` at the measurement, so that this node's own
 * steps since -- a `date`, an NTP step -- move it at once. Never aged out. */
typedef struct {
	bool known;
	int64_t skew_ns;
	uint64_t rtbt_ns;
} iso_clock_estimate;

void iso_clock_estimate_set(iso_clock_estimate *e, int64_t skew_ns, uint64_t rtbt_ns);
/* The skew now, `rtbt_now` being `realtime - boottime` read now. 0 when nothing was measured. */
int64_t iso_clock_estimate_now(const iso_clock_estimate *e, uint64_t rtbt_now);

/* The guard's verdict: refused when the estimate now is more than `bound_ns` either way -- on
 * disagreement with the cluster's clock, and never on the kernel's word alone (the user's decision
 * of 2026-10-19: clocks that drift together through an NTP outage still agree, and a lone voter
 * has nobody to disagree with); the reason in `why` (empty when not refused). */
bool iso_clock_guard_judge(const iso_clock_estimate *e, uint64_t rtbt_now, uint64_t bound_ns,
			   char *why, size_t why_size);

/* The storage fence (plan 28y, section 8c): whether this node may take chunk writes, judged on the
 * guard's estimate against `bound_ns` (iso_clock_skew_err_ns, the bound MDS_CLOCK_SKEW is an ERR
 * past). OPEN is 0, so a service no node set is open. */
typedef enum {
	ISO_CLOCK_FENCE_OPEN = 0,
	ISO_CLOCK_FENCE_UNKNOWN, /* nothing measured since this process started */
	ISO_CLOCK_FENCE_PAST,    /* the estimate is more than the bound either way */
} iso_clock_fence;

/* The fence's verdict, and the estimate now in `*est_ns` (0 when unknown). */
iso_clock_fence iso_clock_fence_judge(const iso_clock_estimate *e, uint64_t rtbt_now,
				      uint64_t bound_ns, int64_t *est_ns);

/* `CLOCK_REALTIME - CLOCK_BOOTTIME` now, read between two BOOTTIME reads less than 1 ms apart, and
 * that BOOTTIME in `*boot_ns` (plan 28y, section 8d). */
int64_t iso_clock_rtbt_ns(uint64_t *boot_ns);
/* The slack a jump must exceed: 25 ms, plus 1/8 of the BOOTTIME elapsed (read jitter; no slew
 * moves the difference). */
#define ISO_CLOCK_JUMP_SLACK_NS (25ull * 1000000ull)
bool iso_clock_jumped(int64_t rtbt_then, uint64_t boot_then, int64_t rtbt_now, uint64_t boot_now);

/* The clock seams of a debug build (plan 28y, sections 7 and 8d): a file-driven wall-clock offset,
 * a file-driven stop of the monotonic clock (a suspend) and a file-driven pause of the monotonic
 * clock and CLOCK_BOOTTIME (a hypervisor's pause), read from the environment at load. Never in a
 * release build's behaviour. */
#define ISO_TEST_CLOCK_OFFSET_ENV "ISO_TEST_CLOCK_OFFSET_FILE"
#define ISO_TEST_CLOCK_STOP_ENV "ISO_TEST_CLOCK_STOP_FILE"
#define ISO_TEST_CLOCK_PAUSE_ENV "ISO_TEST_CLOCK_PAUSE_FILE"
#define ISO_TEST_CLOCK_SYNC_ENV "ISO_TEST_CLOCK_SYNC_FILE"
#ifdef ISO_DEBUG
/* Read the three variables again (a unit test sets them after load), and start both seams afresh. */
void iso_clock_test_reload(void);
/* Whether either seam is on. */
bool iso_clock_test_seams(void);
#endif

#endif /* ISO_COMMON_CLOCK_H */

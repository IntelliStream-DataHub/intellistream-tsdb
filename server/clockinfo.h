/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Local kernel clock synchronization status and peer wall-clock offset estimation (v0.11.0 P4, p4-clock).
 *
 *   1. clockinfo_read(): strictly read-only adjtimex(tx.modes = 0) on Linux; clean no-op shim on macOS.
 *   2. HBS_CLOCK (section 14): registered via creport_section() so older peers skip it without bumping PL_CL_VERSION.
 *   3. clock_est_*: pure per-peer clock-offset estimator retaining the minimum-RTT sample over a 60 s sliding window.
 *
 * Invariant: wall-clock values and peer clock offsets never enter meta_apply() or the Raft core (meta.h).
 */
#ifndef TSDBD_CLOCKINFO_H
#define TSDBD_CLOCKINFO_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

/* Heartbeat section ID registered via creport_section() (1..9 built-in, 10 HBS_PROGRESS, 11 CREPORT_SEC_CHUNKSCRUB,
 * 12 HBS_DISKS, 13 HBS_BUILD). */
#define HBS_CLOCK 14
#define HBS_CLOCK_PAYLOAD_LEN 16u /* u64 wall_ns + u64 seq, little-endian */

#define CLOCK_EST_WINDOW_NS (60ull * 1000000000ull) /* 60 s min-RTT sliding window */
#define CLOCK_EST_CAP 128u                          /* monotone deque capacity per peer */

/* Local kernel clock synchronization info (read-only adjtimex on Linux). */
struct clock_local_info {
    int available;      /* 1 when read succeeded (Linux), 0 when unavailable (macOS or syscall error) */
    int unsynchronized; /* 1 when STA_UNSYNC or TIME_ERROR is set, else 0 */
    double max_error_s; /* maximum error bound in seconds (tx.maxerror * 1e-6) */
};

/* Strictly read-only kernel clock status (adjtimex(&tx) with tx.modes = 0; never modifies kernel clock state).
 * Returns 0 if available (even when unsynchronized), -1 if unavailable. */
int clockinfo_read(struct clock_local_info *out);

/* Current CLOCK_REALTIME in nanoseconds. In test builds (TSDB_TEST_HOOKS) when TSDB_CLUSTER_TEST is also set,
 * adds signed milliseconds from TSDB_TEST_CLOCK_SKEW_MS. */
uint64_t clockinfo_wall_ns(void);

/* Decoded HBS_CLOCK heartbeat section payload. */
struct hbs_clock {
    uint64_t wall_ns; /* sender's CLOCK_REALTIME in ns */
    uint64_t seq;     /* sender's heartbeat sequence token */
};

/* Encode/decode HBS_CLOCK payload (16 bytes LE). Encode returns 16 or -1; decode returns 0 or -1. */
ssize_t clockinfo_hbs_encode(uint64_t wall_ns, uint64_t seq, uint8_t *buf, size_t cap);
int clockinfo_hbs_decode(const uint8_t *data, size_t len, struct hbs_clock *out);

/* Pure peer clock-offset estimator: retains the minimum-RTT sample over the last CLOCK_EST_WINDOW_NS (60 s). */
struct clock_est_sample {
    uint64_t mono_ns;
    uint64_t rtt_ns;
    int64_t offset_ns; /* peer wall clock minus local wall clock, corrected by rtt / 2 */
};

struct clock_est {
    struct clock_est_sample q[CLOCK_EST_CAP];
    uint32_t head;
    uint32_t count;
    struct clock_est_sample latest;
    int have_latest;
};

void clock_est_init(struct clock_est *e);

/* Signed peer-minus-local offset in nanoseconds: (send_wall_ns - recv_wall_ns) + rtt_ns / 2.
 * Overflow-free across the full uint64_t timestamp range (clamped to [INT64_MIN, INT64_MAX]). */
int64_t clock_est_offset_ns(uint64_t send_wall_ns, uint64_t recv_wall_ns, uint64_t rtt_ns);

/* Record a new round-trip clock sample at monotonic timestamp now_mono_ns. */
void clock_est_add(struct clock_est *e, uint64_t send_wall_ns, uint64_t recv_wall_ns, uint64_t rtt_ns,
                   uint64_t now_mono_ns);

/* Read the best (minimum-RTT) unexpired estimate at now_mono_ns.
 * Returns 1 if a fresh estimate (age <= 60 s) exists and fills non-NULL outputs, else 0. */
int clock_est_get(const struct clock_est *e, uint64_t now_mono_ns, int64_t *offset_ns_out, uint64_t *rtt_ns_out);

#ifdef TSDB_TEST_HOOKS
enum clockinfo_mutant {
    CLOCK_MUT_NONE = 0,
    CLOCK_MUT_SIGN = 1,  /* clocksign: negates computed peer clock offset sign */
    CLOCK_MUT_NORTT = 2, /* clocknortt: returns newest sample instead of minimum-RTT sample in 60 s window */
};
void clockinfo_set_mutant(int mut);
void clockinfo_test_reset(void);
#endif

#endif /* TSDBD_CLOCKINFO_H */

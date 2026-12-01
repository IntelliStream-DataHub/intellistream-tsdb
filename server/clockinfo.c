/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Local kernel clock synchronization status and peer wall-clock offset estimator (v0.11.0 P4, p4-clock).
 */
#define _GNU_SOURCE
#include "clockinfo.h"

#include <limits.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#ifndef __APPLE__
#include <sys/timex.h>
#endif

/* ------------------------------------------------------------------ mutants & test hooks */

#ifdef TSDB_TEST_HOOKS
static atomic_int g_clock_mut = -1;

static int clock_mutant(void)
{
    int v = atomic_load_explicit(&g_clock_mut, memory_order_relaxed);
    if (v >= 0)
        return v;
    const char *e = getenv("TSDB_CLOCK_MUTANT");
    if (!e || !*e)
        e = getenv("TSDB_CLUSTER_MUTANT");
    v = CLOCK_MUT_NONE;
    if (e && strcmp(e, "clocksign") == 0)
        v = CLOCK_MUT_SIGN;
    else if (e && strcmp(e, "clocknortt") == 0)
        v = CLOCK_MUT_NORTT;
    atomic_store_explicit(&g_clock_mut, v, memory_order_relaxed);
    return v;
}

void clockinfo_set_mutant(int mut) { atomic_store_explicit(&g_clock_mut, mut, memory_order_relaxed); }

static atomic_int g_skew_loaded = 0;
static atomic_llong g_skew_ms = 0;

static int64_t clock_test_skew_ms(void)
{
    if (!atomic_load_explicit(&g_skew_loaded, memory_order_acquire)) {
        long long v = 0;
        const char *ct = getenv("TSDB_CLUSTER_TEST");
        if (ct && *ct) {
            const char *sk = getenv("TSDB_TEST_CLOCK_SKEW_MS");
            if (sk && *sk) {
                char *end = NULL;
                long long parsed = strtoll(sk, &end, 10);
                if (end && end != sk && *end == '\0')
                    v = parsed;
            }
        }
        atomic_store_explicit(&g_skew_ms, v, memory_order_relaxed);
        atomic_store_explicit(&g_skew_loaded, 1, memory_order_release);
    }
    return (int64_t)atomic_load_explicit(&g_skew_ms, memory_order_relaxed);
}

void clockinfo_test_reset(void)
{
    atomic_store_explicit(&g_skew_loaded, 0, memory_order_release);
}
#endif

/* ------------------------------------------------------------------ local kernel clock status */

#ifdef __APPLE__
int clockinfo_read(struct clock_local_info *out)
{
    if (!out)
        return -1;
    memset(out, 0, sizeof *out);
    return -1;
}
#else
int clockinfo_read(struct clock_local_info *out)
{
    if (!out)
        return -1;
    memset(out, 0, sizeof *out);
    struct timex tx;
    memset(&tx, 0, sizeof tx);
    tx.modes = 0; /* strictly read-only: never pass any ADJ_* flag */
    int rc = adjtimex(&tx);
    if (rc < 0)
        return -1;
    out->available = 1;
    out->unsynchronized = (rc == TIME_ERROR || (tx.status & STA_UNSYNC) != 0) ? 1 : 0;
    out->max_error_s = tx.maxerror > 0 ? (double)tx.maxerror * 1e-6 : 0.0;
    return 0;
}
#endif

uint64_t clockinfo_wall_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    uint64_t ns = (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
#ifdef TSDB_TEST_HOOKS
    int64_t skew_ms = clock_test_skew_ms();
    if (skew_ms > 0) {
        uint64_t u = (uint64_t)skew_ms;
        uint64_t add = (u > UINT64_MAX / 1000000ull) ? UINT64_MAX : u * 1000000ull;
        ns = (ns > UINT64_MAX - add) ? UINT64_MAX : ns + add;
    } else if (skew_ms < 0) {
        uint64_t u = (uint64_t)(-(skew_ms + 1)) + 1ull;
        uint64_t sub = (u > UINT64_MAX / 1000000ull) ? UINT64_MAX : u * 1000000ull;
        ns = (ns < sub) ? 0 : ns - sub;
    }
#endif
    return ns;
}

/* ------------------------------------------------------------------ HBS_CLOCK wire encoding */

static void put_le64(uint8_t *p, uint64_t v)
{
    for (unsigned i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (i * 8));
}

static uint64_t get_le64(const uint8_t *p)
{
    uint64_t v = 0;
    for (unsigned i = 0; i < 8; i++)
        v |= (uint64_t)p[i] << (i * 8);
    return v;
}

ssize_t clockinfo_hbs_encode(uint64_t wall_ns, uint64_t seq, uint8_t *buf, size_t cap)
{
    if (!buf || cap < HBS_CLOCK_PAYLOAD_LEN)
        return -1;
    put_le64(buf, wall_ns);
    put_le64(buf + 8, seq);
    return (ssize_t)HBS_CLOCK_PAYLOAD_LEN;
}

int clockinfo_hbs_decode(const uint8_t *data, size_t len, struct hbs_clock *out)
{
    if (!data || !out || len != HBS_CLOCK_PAYLOAD_LEN)
        return -1;
    out->wall_ns = get_le64(data);
    out->seq = get_le64(data + 8);
    return 0;
}

/* ------------------------------------------------------------------ peer clock-offset estimator */

void clock_est_init(struct clock_est *e)
{
    if (e)
        memset(e, 0, sizeof *e);
}

int64_t clock_est_offset_ns(uint64_t send_wall_ns, uint64_t recv_wall_ns, uint64_t rtt_ns)
{
    uint64_t half = rtt_ns / 2;
    uint64_t sum = send_wall_ns + half;
    int carry = sum < send_wall_ns ? 1 : 0;
    int64_t off;
    if (carry) {
        /* Exact value = 2^64 + sum - recv_wall_ns. */
        if (sum >= recv_wall_ns) {
            off = INT64_MAX;
        } else {
            uint64_t gap = recv_wall_ns - sum; /* >= 1 */
            uint64_t mag = (UINT64_MAX - gap) + 1ull;
            off = mag > (uint64_t)INT64_MAX ? INT64_MAX : (int64_t)mag;
        }
    } else if (sum >= recv_wall_ns) {
        uint64_t diff = sum - recv_wall_ns;
        off = diff > (uint64_t)INT64_MAX ? INT64_MAX : (int64_t)diff;
    } else {
        uint64_t diff = recv_wall_ns - sum;
        if (diff >= (uint64_t)INT64_MAX + 1ull)
            off = INT64_MIN;
        else
            off = -(int64_t)diff;
    }
#ifdef TSDB_TEST_HOOKS
    if (clock_mutant() == CLOCK_MUT_SIGN)
        off = (off == INT64_MIN) ? INT64_MAX : -off;
#endif
    return off;
}

static int est_expired(uint64_t sample_mono_ns, uint64_t now_mono_ns)
{
    /* Unsigned subtraction handles uint64_t wraparound and also rejects backwards queries (> 60 s). */
    return (now_mono_ns - sample_mono_ns) > CLOCK_EST_WINDOW_NS;
}

void clock_est_add(struct clock_est *e, uint64_t send_wall_ns, uint64_t recv_wall_ns, uint64_t rtt_ns,
                   uint64_t now_mono_ns)
{
    if (!e)
        return;
    struct clock_est_sample s = {
        .mono_ns = now_mono_ns,
        .rtt_ns = rtt_ns,
        .offset_ns = clock_est_offset_ns(send_wall_ns, recv_wall_ns, rtt_ns),
    };
    e->latest = s;
    e->have_latest = 1;

    /* 1. Expire stale entries from the front of the monotone deque. */
    while (e->count > 0 && est_expired(e->q[e->head].mono_ns, now_mono_ns)) {
        e->head = (e->head + 1u) % CLOCK_EST_CAP;
        e->count--;
    }

    /* 2. Pop from the back any older entry with RTT >= the new sample's RTT: the new sample is both
     *    fresher and at least as tight, so those older entries can never become the window minimum. */
    while (e->count > 0) {
        uint32_t tail = (e->head + e->count - 1u) % CLOCK_EST_CAP;
        if (e->q[tail].rtt_ns >= s.rtt_ns)
            e->count--;
        else
            break;
    }

    /* 3. Push the new sample. If full (only possible when strictly increasing RTTs fill CLOCK_EST_CAP),
     *    replace the highest-RTT tail so the minimum-RTT front entries stay intact and the latest survives. */
    if (e->count == CLOCK_EST_CAP) {
        uint32_t tail = (e->head + e->count - 1u) % CLOCK_EST_CAP;
        e->q[tail] = s;
    } else {
        uint32_t slot = (e->head + e->count) % CLOCK_EST_CAP;
        e->q[slot] = s;
        e->count++;
    }
}

int clock_est_get(const struct clock_est *e, uint64_t now_mono_ns, int64_t *offset_ns_out, uint64_t *rtt_ns_out)
{
    if (!e)
        return 0;
#ifdef TSDB_TEST_HOOKS
    if (clock_mutant() == CLOCK_MUT_NORTT) {
        if (!e->have_latest || est_expired(e->latest.mono_ns, now_mono_ns))
            return 0;
        if (offset_ns_out)
            *offset_ns_out = e->latest.offset_ns;
        if (rtt_ns_out)
            *rtt_ns_out = e->latest.rtt_ns;
        return 1;
    }
#endif
    for (uint32_t i = 0; i < e->count; i++) {
        uint32_t idx = (e->head + i) % CLOCK_EST_CAP;
        if (!est_expired(e->q[idx].mono_ns, now_mono_ns)) {
            if (offset_ns_out)
                *offset_ns_out = e->q[idx].offset_ns;
            if (rtt_ns_out)
                *rtt_ns_out = e->q[idx].rtt_ns;
            return 1;
        }
    }
    return 0;
}

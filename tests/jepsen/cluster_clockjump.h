/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * P6 clockjump Jepsen nemesis (docs/design-cluster-data.md §10.3, design-cluster.md §13.2).
 *
 * Included by jepsen_cluster.c after cluster_backup.h; uses its node table, pick_node(), hold_ms(),
 * ju_fault(), effect_seen, and /metrics HTTP scraping.
 *
 * Injects five clock-fault modes via libclockjump.so's lock-free shared-memory control block (no root):
 *   0. Wall-clock backward jump (CLOCK_REALTIME / gettimeofday / time): -5 s, -60 s, -3600 s, or -86400 s.
 *   1. Boottime forward jump (CLOCK_BOOTTIME): +6 s or +12 s (exceeds default 2 s read lease & Raft check-quorum).
 *   2. Wall-clock forward jump: +5 s, +60 s, +3600 s, or +86400 s.
 *   3. Boottime rate skew: +-400 ppm (within drift_ppm=500) or +-150000 ppm (+-15%, beyond drift_ppm).
 *   4. Dual-node simultaneous opposite wall jumps (+3600 s / -3600 s) + leader boottime jump (+8 s).
 *
 * CLOCK_BOOTTIME is kept strictly non-decreasing (positive rate drift is folded into boot_off_ns on heal),
 * matching real Linux suspend/resume and clocksource drift; CLOCK_MONOTONIC is untouched so condition
 * variables and timerfds never stall.
 *
 * Every round verifies via SHM atomic counters that the target tsdbd actually executed warped clock calls
 * (catching `--mutant noclockjump`, which writes zero offsets). During wall-jump rounds, a live peer's
 * `/metrics` is also scraped to verify clock gauges remain finite and well-formed.
 */
#ifndef JEPSEN_CLUSTER_CLOCKJUMP_H
#define JEPSEN_CLUSTER_CLOCKJUMP_H

#include "clockjump_ctl.h"
#include <math.h>

static unsigned cj_rounds;
static unsigned cj_wall_rounds, cj_boot_rounds;
static unsigned cj_wall_back, cj_wall_fwd, cj_boot_jumps, cj_skew_rounds, cj_dual_rounds;
static unsigned cj_wall_seen, cj_boot_seen;
static unsigned cj_metrics_ok, cj_metrics_bad;

static void cj_init_nodes(void)
{
    if (!use_clockjump)
        return;
    for (int i = 0; i < nn; i++) {
        snprintf(nodes[i].cjctl, sizeof nodes[i].cjctl, "%s/n%d.clockjump", rundir, i);
        nodes[i].cjshm = clockjump_ctl_create(nodes[i].cjctl);
        if (!nodes[i].cjshm)
            die(2, "clockjump: cannot create control shm %s: %s", nodes[i].cjctl, strerror(errno));
        nodes[i].cj_boot_off_ns = 0;
    }
}

static void cj_cleanup_nodes(void)
{
    for (int i = 0; i < MAXN; i++) {
        if (nodes[i].cjshm) {
            clockjump_ctl_set(nodes[i].cjshm, 0, nodes[i].cj_boot_off_ns, 0, 0);
            clockjump_ctl_destroy(nodes[i].cjshm, nodes[i].cjctl);
            nodes[i].cjshm = NULL;
        }
    }
}

/* Scrape one live peer's /metrics and verify all clock gauges are finite (no NaN/Inf/corrupt formatting). */
static void cj_check_peer_metrics(int skip_node)
{
    int peer = -1;
    pid_t pid = 0;
    int mport = 0;
    for (int step = 0; step < nn; step++) {
        int i = (skip_node + 1 + step) % nn;
        if (i == skip_node || nodes[i].dead_for_good || node_paused(i))
            continue;
        pthread_mutex_lock(&tbl_mu);
        pid = nodes[i].pid;
        mport = nodes[i].mport;
        pthread_mutex_unlock(&tbl_mu);
        if (pid > 0 && mport > 0) {
            peer = i;
            break;
        }
    }
    if (peer < 0)
        return;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return;
    struct timeval tv = {1, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)mport)};
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    static const char rq[] = "GET /metrics HTTP/1.0\r\n\r\n";
    if (connect(fd, (struct sockaddr *)&a, sizeof a) != 0 || !th_owns_port(pid, mport)) {
        close(fd);
        return;
    }
    for (size_t off = 0; off < sizeof rq - 1;) {
        ssize_t w = write(fd, rq + off, sizeof rq - 1 - off);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            close(fd);
            return;
        }
        off += (size_t)w;
    }

    char chunk[4096], line[512];
    size_t ln = 0;
    int skipping = 0, got_clock_metric = 0, bad = 0;
    for (;;) {
        ssize_t r = read(fd, chunk, sizeof chunk);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (r == 0)
            break;
        for (ssize_t k = 0; k < r; k++) {
            if (chunk[k] != '\n') {
                if (ln + 1 < sizeof line)
                    line[ln++] = chunk[k];
                else
                    skipping = 1;
                continue;
            }
            line[ln] = 0;
            if (!skipping && line[0] && line[0] != '#') {
                int is_off = strncmp(line, "tsdb_cluster_peer_clock_offset_seconds{", 39) == 0;
                int is_err = strncmp(line, "tsdb_clock_max_error_seconds ", 29) == 0;
                int is_uns = strncmp(line, "tsdb_clock_unsynchronized ", 26) == 0;
                if (is_off || is_err || is_uns) {
                    const char *sp = strrchr(line, ' ');
                    if (!sp || !sp[1]) {
                        bad = 1;
                    } else {
                        char *end = NULL;
                        double val = strtod(sp + 1, &end);
                        if (end == sp + 1 || !isfinite(val))
                            bad = 1;
                        else if (is_uns && val != 0.0 && val != 1.0)
                            bad = 1;
                        else if (is_err && val < 0.0)
                            bad = 1;
                        else
                            got_clock_metric = 1;
                    }
                }
            }
            ln = 0;
            skipping = 0;
        }
    }
    close(fd);
    if (bad) {
        cj_metrics_bad++;
        ev("clockjump: peer %d reported malformed/non-finite clock metric", peer);
    } else if (got_clock_metric) {
        cj_metrics_ok++;
    }
}

static int cj_pick_other_live(int avoid)
{
    int cand[MAXN], nc = 0;
    for (int i = 0; i < nn; i++) {
        if (i == avoid || nodes[i].dead_for_good || node_paused(i))
            continue;
        pid_t pid = 0;
        node_snap(i, &pid, NULL, NULL);
        if (pid > 0 && nodes[i].cjshm)
            cand[nc++] = i;
    }
    return nc ? cand[rnd() % (uint64_t)nc] : -1;
}

static void nem_clockjump(void)
{
    int i = pick_node(1);
    if (i < 0 || !nodes[i].cjshm)
        die(2, "clockjump: node %d has no control shm (was --clockjump passed?)", i);

    int planted_noop = !strcmp(mutant, "noclockjump");
    /* First 4 rounds cover all four core fault classes deterministically so short runs (25-30 s) test every mode. */
    unsigned mode = cj_rounds < 4 ? cj_rounds : (unsigned)(rnd() % 5);
    cj_rounds++;
    ju_fault(i);

    static const int64_t wall_mag_s[] = {5, 60, 3600, 86400};
    static const int64_t boot_mag_s[] = {6, 12};
    static const int64_t skew_ppm[] = {400, -400, 150000, -150000};
    const int64_t NS = 1000000000LL;

    struct clockjump_shm *shm = nodes[i].cjshm;
    uint64_t w0 = atomic_load_explicit(&shm->wall_calls, memory_order_relaxed);
    uint64_t b0 = atomic_load_explicit(&shm->boot_calls, memory_order_relaxed);
    int hold_ms_hi = hold_hi(3500);
    int hold_dur = (int)rnd_range(hold_ms_hi < 1500 ? hold_ms_hi : 1500, hold_ms_hi);

    if (mode == 0 || mode == 2) {
        /* Wall-clock backward (0) or forward (2) jump. */
        int64_t mag = wall_mag_s[rnd() % 4] * NS;
        int64_t off = (mode == 0) ? -mag : mag;
        if (off > 0) /* the retention clock of the node's tsdbd may now run ahead until real time is there (soak rows check) */
            soak_clock_ceiling_raise(off / NS * 1000);
        cj_wall_rounds++;
        if (mode == 0)
            cj_wall_back++;
        else
            cj_wall_fwd++;
        if (!planted_noop)
            clockjump_ctl_set(shm, off, nodes[i].cj_boot_off_ns, 0, 0);
        ev("clockjump: node %d wall %+" PRId64 " s for %d ms", i, off / NS, hold_dur);
        hold_ms(hold_dur);
        cj_check_peer_metrics(i);
        uint64_t w1 = atomic_load_explicit(&shm->wall_calls, memory_order_relaxed);
        if (w1 > w0) {
            cj_wall_seen++;
            effect_seen = 1;
        }
        clockjump_ctl_set(shm, 0, nodes[i].cj_boot_off_ns, 0, 0);
    } else if (mode == 1) {
        /* Boottime forward jump (VM suspend/resume past read lease & Raft election timeout). */
        int64_t jump_ns = boot_mag_s[rnd() % 2] * NS;
        cj_boot_rounds++;
        cj_boot_jumps++;
        if (!planted_noop) {
            int64_t next_off = nodes[i].cj_boot_off_ns + jump_ns;
            if (next_off > CLOCKJUMP_MAX_BOOT_OFF_NS)
                next_off = CLOCKJUMP_MAX_BOOT_OFF_NS;
            nodes[i].cj_boot_off_ns = next_off;
            clockjump_ctl_set(shm, 0, nodes[i].cj_boot_off_ns, 0, 0);
        }
        ev("clockjump: node %d boottime +%" PRId64 " s (total +%" PRId64 " s) for %d ms", i, jump_ns / NS,
           nodes[i].cj_boot_off_ns / NS, hold_dur);
        hold_ms(hold_dur);
        uint64_t b1 = atomic_load_explicit(&shm->boot_calls, memory_order_relaxed);
        if (b1 > b0) {
            cj_boot_seen++;
            effect_seen = 1;
        }
    } else if (mode == 3) {
        /* Boottime rate skew (fast or slow, within and beyond drift_ppm). */
        int64_t rate = skew_ppm[rnd() % 4];
        int64_t anchor = clockjump_real_boottime_ns();
        cj_boot_rounds++;
        cj_skew_rounds++;
        if (!planted_noop)
            clockjump_ctl_set(shm, 0, nodes[i].cj_boot_off_ns, anchor, rate);
        ev("clockjump: node %d boottime skew %+" PRId64 " ppm for %d ms", i, rate, hold_dur);
        hold_ms(hold_dur);
        uint64_t b1 = atomic_load_explicit(&shm->boot_calls, memory_order_relaxed);
        if (b1 > b0) {
            cj_boot_seen++;
            effect_seen = 1;
        }
        if (!planted_noop) {
            /* Fold accumulated positive drift into boot_off_ns so CLOCK_BOOTTIME resumes smoothly at 1.0x. */
            int64_t real_now = clockjump_real_boottime_ns();
            int64_t elapsed = real_now - anchor;
            if (elapsed > 0 && rate > 0) {
                int64_t drift = (int64_t)(((__int128)elapsed * (__int128)rate) / 1000000);
                if (nodes[i].cj_boot_off_ns <= CLOCKJUMP_MAX_BOOT_OFF_NS - drift)
                    nodes[i].cj_boot_off_ns += drift;
                else
                    nodes[i].cj_boot_off_ns = CLOCKJUMP_MAX_BOOT_OFF_NS;
            }
            clockjump_ctl_set(shm, 0, nodes[i].cj_boot_off_ns, 0, 0);
        }
    } else {
        /* Dual-node simultaneous opposite wall jumps + boottime forward jump on primary target. */
        int j = cj_pick_other_live(i);
        int64_t boot_add = 8LL * NS;
        cj_dual_rounds++;
        cj_wall_rounds++;
        cj_boot_rounds++;
        uint64_t jw0 = (j >= 0 && nodes[j].cjshm)
                           ? atomic_load_explicit(&nodes[j].cjshm->wall_calls, memory_order_relaxed)
                           : 0;
        if (!planted_noop) {
            int64_t next_off = nodes[i].cj_boot_off_ns + boot_add;
            if (next_off > CLOCKJUMP_MAX_BOOT_OFF_NS)
                next_off = CLOCKJUMP_MAX_BOOT_OFF_NS;
            nodes[i].cj_boot_off_ns = next_off;
            clockjump_ctl_set(shm, -3600LL * NS, nodes[i].cj_boot_off_ns, 0, 0);
            if (j >= 0 && nodes[j].cjshm) {
                ju_fault(j);
                clockjump_ctl_set(nodes[j].cjshm, +3600LL * NS, nodes[j].cj_boot_off_ns, 0, 0);
                soak_clock_ceiling_raise(3600000);
            }
        }
        ev("clockjump: dual node %d (wall -3600s, boot +8s) + node %d (wall +3600s) for %d ms", i, j, hold_dur);
        hold_ms(hold_dur);
        cj_check_peer_metrics(i);
        uint64_t w1 = atomic_load_explicit(&shm->wall_calls, memory_order_relaxed);
        uint64_t b1 = atomic_load_explicit(&shm->boot_calls, memory_order_relaxed);
        uint64_t jw1 = (j >= 0 && nodes[j].cjshm)
                           ? atomic_load_explicit(&nodes[j].cjshm->wall_calls, memory_order_relaxed)
                           : 0;
        if (w1 > w0 || jw1 > jw0)
            cj_wall_seen++;
        if (b1 > b0)
            cj_boot_seen++;
        if ((w1 > w0 || jw1 > jw0) && b1 > b0)
            effect_seen = 1;
        clockjump_ctl_set(shm, 0, nodes[i].cj_boot_off_ns, 0, 0);
        if (j >= 0 && nodes[j].cjshm)
            clockjump_ctl_set(nodes[j].cjshm, 0, nodes[j].cj_boot_off_ns, 0, 0);
    }
}

static int cj_end_check(void)
{
    if (!(nemeses & N_CLOCKJUMP))
        return 0;
    printf("clockjump: %u rounds (wall back %u, wall fwd %u, boot jump %u, rate skew %u, dual %u; "
           "observed wall %u/%u, boot %u/%u; metrics ok %u, bad %u)\n",
           cj_rounds, cj_wall_back, cj_wall_fwd, cj_boot_jumps, cj_skew_rounds, cj_dual_rounds,
           cj_wall_seen, cj_wall_rounds, cj_boot_seen, cj_boot_rounds, cj_metrics_ok, cj_metrics_bad);
    int bad = 0;
    if (cj_wall_rounds > 0 && cj_wall_seen == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: clockjump ran %u wall-jump round(s) and 0 warped wall calls were observed\n",
                cj_wall_rounds);
        bad = 1;
    }
    if (cj_boot_rounds > 0 && cj_boot_seen == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: clockjump ran %u boottime round(s) and 0 warped boottime calls were observed\n",
                cj_boot_rounds);
        bad = 1;
    }
    if (cj_metrics_bad > 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: clockjump observed %u malformed/non-finite clock /metrics scrape(s)\n",
                cj_metrics_bad);
        bad = 1;
    }
    return bad;
}

#endif /* JEPSEN_CLUSTER_CLOCKJUMP_H */
